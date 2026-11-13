// Package polite provides an HTTP client for crawling other people's websites
// politely: strictly rate limited, exponential backoff with jitter on 429, 5xx
// and network errors, Retry-After honoured, rate halved after a 429, and a
// small robots.txt matcher.
package polite

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log"
	"math"
	"math/rand"
	"net"
	"net/http"
	"net/url"
	"regexp"
	"strconv"
	"strings"
	"syscall"
	"time"

	"golang.org/x/time/rate"
)

// Client issues requests one at a time, at most RPS per second.
type Client struct {
	HTTP       *http.Client
	UserAgent  string
	MaxRetries int
	limiter    *rate.Limiter
	Requests   int // number of requests sent, including retries
}

// New returns a client that does not follow redirects (callers decide) and
// sends at most rps requests per second.
func New(rps float64, maxRetries int, userAgent string) *Client {
	return &Client{
		HTTP: &http.Client{
			Timeout:       60 * time.Second,
			CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
		},
		UserAgent:  userAgent,
		MaxRetries: maxRetries,
		limiter:    rate.NewLimiter(rate.Limit(rps), 1),
	}
}

// Do sends the request built by newReq, retrying with backoff. newReq is
// called once per attempt so request bodies can be recreated. The returned
// body is fully read (capped at 100 MB) and the response body is closed.
func (c *Client) Do(ctx context.Context, newReq func(context.Context) (*http.Request, error)) (*http.Response, []byte, error) {
	var lastErr error
	for attempt := 0; attempt <= c.MaxRetries; attempt++ {
		if err := c.limiter.Wait(ctx); err != nil {
			return nil, nil, err
		}
		req, err := newReq(ctx)
		if err != nil {
			return nil, nil, err
		}
		if req.Header.Get("User-Agent") == "" {
			req.Header.Set("User-Agent", c.UserAgent)
		}
		c.Requests++
		resp, err := c.HTTP.Do(req)

		var retryAfter time.Duration
		switch {
		case err != nil:
			if ctx.Err() != nil {
				return nil, nil, ctx.Err()
			}
			if !isTransient(err) {
				return nil, nil, err
			}
			lastErr = err
		case resp.StatusCode == http.StatusTooManyRequests || resp.StatusCode >= 500:
			retryAfter = parseRetryAfter(resp.Header.Get("Retry-After"))
			io.Copy(io.Discard, resp.Body)
			resp.Body.Close()
			lastErr = fmt.Errorf("HTTP %d", resp.StatusCode)
			if resp.StatusCode == http.StatusTooManyRequests {
				if l := c.limiter.Limit() / 2; l >= 0.05 {
					c.limiter.SetLimit(l)
					log.Printf("429 erhalten: Rate auf %.2f req/s reduziert", float64(l))
				}
			}
		default:
			body, err := io.ReadAll(io.LimitReader(resp.Body, 100<<20))
			resp.Body.Close()
			if err == nil {
				return resp, body, nil
			}
			lastErr = err
		}

		if attempt == c.MaxRetries {
			break
		}
		wait := Backoff(attempt)
		if retryAfter > wait {
			wait = retryAfter
		}
		log.Printf("  %s %s: %v; neuer Versuch %d/%d in %s",
			req.Method, req.URL, lastErr, attempt+1, c.MaxRetries, wait.Round(time.Second))
		select {
		case <-time.After(wait):
		case <-ctx.Done():
			return nil, nil, ctx.Err()
		}
	}
	return nil, nil, fmt.Errorf("nach %d Versuchen: %w", c.MaxRetries+1, lastErr)
}

// Get is Do for a plain GET.
func (c *Client) Get(ctx context.Context, u string) (*http.Response, []byte, error) {
	return c.Do(ctx, func(ctx context.Context) (*http.Request, error) {
		return http.NewRequestWithContext(ctx, http.MethodGet, u, nil)
	})
}

// Backoff returns 2s, 4s, 8s, ... capped at 5 minutes, with +-25% jitter.
func Backoff(attempt int) time.Duration {
	d := 2 * time.Second * time.Duration(math.Pow(2, float64(attempt)))
	if d > 5*time.Minute {
		d = 5 * time.Minute
	}
	return time.Duration(float64(d) * (0.75 + rand.Float64()*0.5))
}

func parseRetryAfter(v string) time.Duration {
	var d time.Duration
	if secs, err := strconv.Atoi(strings.TrimSpace(v)); err == nil {
		d = time.Duration(secs) * time.Second
	} else if t, err := http.ParseTime(v); err == nil {
		d = time.Until(t)
	}
	return min(d, 30*time.Minute)
}

func isTransient(err error) bool {
	var ne net.Error
	if errors.As(err, &ne) {
		return true
	}
	return errors.Is(err, io.ErrUnexpectedEOF) || errors.Is(err, io.EOF) ||
		errors.Is(err, syscall.ECONNRESET) || errors.Is(err, syscall.ECONNREFUSED)
}

// ---------------------------------------------------------------------------
// robots.txt: the "User-agent: *" group, Allow/Disallow with * and $,
// longest match wins, Allow wins ties.

type robotsRule struct {
	allow bool
	re    *regexp.Regexp
	n     int
}

// Robots answers whether a URL may be fetched. The zero value allows all.
type Robots struct{ rules []robotsRule }

// FetchRobots loads base+"/robots.txt". Missing or unreadable means allow all.
func (c *Client) FetchRobots(ctx context.Context, base string) *Robots {
	r := &Robots{}
	resp, body, err := c.Get(ctx, strings.TrimSuffix(base, "/")+"/robots.txt")
	if err != nil || resp.StatusCode != http.StatusOK {
		log.Printf("robots.txt nicht verfuegbar (%v); keine Einschraenkungen", err)
		return r
	}
	active := false
	for _, line := range strings.Split(string(body), "\n") {
		if i := strings.IndexByte(line, '#'); i >= 0 {
			line = line[:i]
		}
		k, v, ok := strings.Cut(line, ":")
		if !ok {
			continue
		}
		k, v = strings.ToLower(strings.TrimSpace(k)), strings.TrimSpace(v)
		switch k {
		case "user-agent":
			active = v == "*"
		case "allow", "disallow":
			if !active || v == "" {
				continue
			}
			pat := strings.ReplaceAll(regexp.QuoteMeta(v), `\*`, ".*")
			if strings.HasSuffix(pat, `\$`) {
				pat = strings.TrimSuffix(pat, `\$`) + "$"
			}
			r.rules = append(r.rules, robotsRule{k == "allow", regexp.MustCompile("^" + pat), len(v)})
		}
	}
	log.Printf("robots.txt: %d Regeln", len(r.rules))
	return r
}

// Allowed reports whether u may be fetched.
func (r *Robots) Allowed(u string) bool {
	pu, err := url.Parse(u)
	if err != nil {
		return false
	}
	p := pu.EscapedPath()
	if pu.RawQuery != "" {
		p += "?" + pu.RawQuery
	}
	best, allow := -1, true
	for _, rule := range r.rules {
		if !rule.re.MatchString(p) {
			continue
		}
		if rule.n > best {
			best, allow = rule.n, rule.allow
		} else if rule.n == best && rule.allow {
			allow = true
		}
	}
	return allow
}
