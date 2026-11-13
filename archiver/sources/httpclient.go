package sources

import (
	"context"
	"fmt"
	"io"
	"log"
	"math"
	"net/http"
	"strconv"
	"time"

	"golang.org/x/time/rate"
)

// HTTPClient wraps http.Client with rate limiting and exponential backoff.
type HTTPClient struct {
	client   *http.Client
	limiter  *rate.Limiter
	maxRetry int
	source   string    // label written to the error log, e.g. "commoncrawl"
	errLog   *ErrorLog // may be nil
	statsDB  *StatsDB  // may be nil
}

// NewHTTPClient creates a client that issues at most rps requests per second.
func NewHTTPClient(rps float64, maxRetry int) *HTTPClient {
	return &HTTPClient{
		client: &http.Client{
			Timeout: 60 * time.Second,
			Transport: &http.Transport{
				MaxIdleConnsPerHost: 20,
				IdleConnTimeout:     90 * time.Second,
			},
		},
		limiter:  rate.NewLimiter(rate.Limit(rps), int(math.Max(1, rps))),
		maxRetry: maxRetry,
	}
}

// NewNoRedirectClient creates a client that does NOT follow redirects (used for Memento TimeGate).
func NewNoRedirectClient(rps float64) *HTTPClient {
	c := NewHTTPClient(rps, 3)
	c.client.CheckRedirect = func(req *http.Request, via []*http.Request) error {
		return http.ErrUseLastResponse
	}
	return c
}

// WithErrorLog attaches a source label and error log to the client (fluent).
func (c *HTTPClient) WithErrorLog(source string, errLog *ErrorLog) *HTTPClient {
	c.source = source
	c.errLog = errLog
	return c
}

// WithStatsDB attaches a StatsDB to the client (fluent).
func (c *HTTPClient) WithStatsDB(db *StatsDB) *HTTPClient {
	c.statsDB = db
	return c
}

// Get performs a GET with rate limiting and exponential backoff retry.
// Respects the Retry-After response header when present.
// Every failure is written to c.errLog (if set).
func (c *HTTPClient) Get(ctx context.Context, url string, headers map[string]string) (*http.Response, error) {
	var lastErr error
	var overrideWait time.Duration // set from Retry-After header

	for attempt := 0; attempt <= c.maxRetry; attempt++ {
		if attempt > 0 {
			wait := overrideWait
			if wait <= 0 {
				// Exponential backoff: 2, 4, 8, 16, 32 s
				wait = time.Duration(math.Pow(2, float64(attempt))) * time.Second
			}
			overrideWait = 0
			log.Printf("[http] waiting %s before retry %d/%d for %s",
				wait.Round(time.Second), attempt, c.maxRetry, url)
			select {
			case <-time.After(wait):
			case <-ctx.Done():
				return nil, ctx.Err()
			}
		}

		// If a previous attempt failed with a TLS error, there's no point retrying
		// the same URL — the certificate won't change between attempts. Exit early
		// so callers can fall back to HTTP (or give up) without the backoff delay.
		if attempt > 0 && isTLSError(lastErr) {
			c.statsDB.RecordError(c.source, url, 0, attempt, lastErr.Error())
			return nil, fmt.Errorf("after %d attempts: %w", attempt, lastErr)
		}

		if err := c.limiter.Wait(ctx); err != nil {
			return nil, err
		}

		req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
		if err != nil {
			return nil, err
		}
		req.Header.Set("User-Agent", "warc-archiver/1.0 (github.com/user/warc-archiver)")
		for k, v := range headers {
			req.Header.Set(k, v)
		}

		resp, err := c.client.Do(req)
		if err != nil {
			lastErr = err
			isFinal := attempt >= c.maxRetry || isTLSError(err)
			log.Printf("[http] attempt %d/%d failed (%s): %v",
				attempt+1, c.maxRetry+1, url, err)
			c.errLog.Record(HTTPErrorEvent{
				Time:        time.Now().UTC(),
				Source:      c.source,
				URL:         url,
				Status:      0,
				Attempt:     attempt + 1,
				MaxAttempts: c.maxRetry + 1,
				Error:       err.Error(),
				Final:       isFinal,
			})
			if isTLSError(err) {
				c.statsDB.RecordError(c.source, url, 0, attempt+1, err.Error())
				return nil, fmt.Errorf("TLS error: %w", err)
			}
			continue
		}

		// A replayed memento carries the ORIGIN's status code, not the archive's.
		// A 500 here means the site itself answered 500 when it was crawled --
		// that is archived content we want, not an infrastructure failure.
		// Retrying is futile (the capture never changes) and discarding it loses
		// a valid record, so return it as a success.
		if isReplayedMemento(resp) && resp.StatusCode >= 500 {
			c.statsDB.RecordSuccess(c.source, url, resp.StatusCode, attempt+1)
			return resp, nil
		}

		// Retry on 429 Too Many Requests or any 5xx server error.
		if resp.StatusCode == 429 || resp.StatusCode >= 500 {
			// Honour Retry-After if the server sent one (integer seconds or HTTP-date).
			if ra := resp.Header.Get("Retry-After"); ra != "" {
				if secs, err := strconv.Atoi(ra); err == nil && secs > 0 {
					overrideWait = time.Duration(secs) * time.Second
				} else if t, err := http.ParseTime(ra); err == nil {
					overrideWait = time.Until(t)
				}
			}
			// 503 from IA often means a multi-minute block; enforce a 30s minimum.
			if resp.StatusCode == 503 && overrideWait < 30*time.Second {
				overrideWait = 30 * time.Second
			}
			io.Copy(io.Discard, resp.Body)
			resp.Body.Close()
			lastErr = fmt.Errorf("HTTP %d", resp.StatusCode)
			isFinal := attempt >= c.maxRetry
			log.Printf("[http] attempt %d/%d got %d (%s)",
				attempt+1, c.maxRetry+1, resp.StatusCode, url)
			c.errLog.Record(HTTPErrorEvent{
				Time:        time.Now().UTC(),
				Source:      c.source,
				URL:         url,
				Status:      resp.StatusCode,
				Attempt:     attempt + 1,
				MaxAttempts: c.maxRetry + 1,
				Error:       fmt.Sprintf("HTTP %d", resp.StatusCode),
				Final:       isFinal,
			})
			continue
		}

		c.statsDB.RecordSuccess(c.source, url, resp.StatusCode, attempt+1)
		return resp, nil
	}
	c.statsDB.RecordError(c.source, url, 0, c.maxRetry+1, lastErr.Error())
	return nil, fmt.Errorf("after %d attempts: %w", c.maxRetry+1, lastErr)
}

// isReplayedMemento reports whether a response is an archived capture replayed
// by a web archive, as opposed to an error produced by the archive itself.
//
// Both headers are set by the replay layer only once it has located and served
// a capture: Memento-Datetime is required by RFC 7089 for a memento, and
// X-Archive-Src names the WARC the record came from. When either is present the
// HTTP status belongs to the origin server at crawl time, so a 5xx is real
// archived content rather than a transient failure worth retrying.
//
// Genuine archive-side errors (overload, throttling, an unplayable record) carry
// neither header and still follow the normal retry path.
func isReplayedMemento(resp *http.Response) bool {
	return resp.Header.Get("Memento-Datetime") != "" ||
		resp.Header.Get("X-Archive-Src") != ""
}

// GetRange performs a range GET request.
func (c *HTTPClient) GetRange(ctx context.Context, url string, offset, length int64) (*http.Response, error) {
	return c.Get(ctx, url, map[string]string{
		"Range": fmt.Sprintf("bytes=%d-%d", offset, offset+length-1),
	})
}

// ReadAll reads and closes resp.Body.
func ReadAll(resp *http.Response) ([]byte, error) {
	defer resp.Body.Close()
	return io.ReadAll(io.LimitReader(resp.Body, 50*1024*1024)) // 50 MB cap
}
