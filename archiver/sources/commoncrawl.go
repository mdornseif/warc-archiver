package sources

import (
	"bufio"
	"bytes"
	"compress/gzip"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"time"
)

const (
	// Latest Common Crawl index – update this to the most recent crawl ID.
	// Full list: https://index.commoncrawl.org/collinfo.json
	ccDefaultIndex = "CC-MAIN-2024-10"
	ccIndexBase    = "https://index.commoncrawl.org/"
	ccS3Base       = "https://data.commoncrawl.org/"
)

// ccIndexEntry is one result line from the CC CDX API.
type ccIndexEntry struct {
	URL        string `json:"url"`
	Timestamp  string `json:"timestamp"`
	Filename   string `json:"filename"`
	Offset     int64  `json:"offset,string"`
	Length     int64  `json:"length,string"`
	Status     string `json:"status"`
	MIME       string `json:"mime"`
	Digest     string `json:"digest"`
	CrawlID    string `json:"-"` // populated after parsing, not from JSON
}

// CommonCrawl fetches records directly from Common Crawl WARC files via Range requests.
type CommonCrawl struct {
	opts    Options
	client  *HTTPClient
	indexes []string // crawl IDs to search
	logger  *log.Logger
}

// NewCommonCrawl creates a new CommonCrawl source.
func NewCommonCrawl(opts Options) *CommonCrawl {
	return &CommonCrawl{
		opts:    opts,
		client:  NewHTTPClient(1, 5).WithErrorLog("commoncrawl", opts.ErrorLog).WithStatsDB(opts.StatsDB),
		indexes: []string{ccDefaultIndex},
		logger:  log.Default(),
	}
}

// Fetch implements Source.
func (cc *CommonCrawl) Fetch(ctx context.Context, targets []string, out chan<- *Record) error {
	jobs := make(chan string, len(targets)*len(cc.indexes))

	// Enqueue (index, query) pairs
	for _, t := range targets {
		for _, idx := range cc.indexes {
			jobs <- idx + "|" + t
		}
	}
	close(jobs)

	var wg sync.WaitGroup
	for w := 0; w < cc.opts.Workers; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for job := range jobs {
				parts := strings.SplitN(job, "|", 2)
				idx, query := parts[0], parts[1]
				if err := cc.fetchIndex(ctx, idx, query, out); err != nil && ctx.Err() == nil {
					cc.logger.Printf("[commoncrawl] index error for %s: %v", query, err)
				}
			}
		}()
	}
	wg.Wait()
	return nil
}

// fetchIndex queries one CC index for a URL/domain and streams matching WARC blocks.
func (cc *CommonCrawl) fetchIndex(ctx context.Context, crawlID, query string, out chan<- *Record) error {
	searchURL := cc.buildIndexURL(crawlID, query)
	cc.logger.Printf("[commoncrawl] querying index %s for %q", crawlID, query)
	if cc.opts.Verbose {
		cc.logger.Printf("[commoncrawl]   CDX URL: %s", searchURL)
	}

	resp, err := cc.client.Get(ctx, searchURL, nil)
	if err != nil {
		return fmt.Errorf("CDX request failed: %w", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode == 404 {
		cc.logger.Printf("[commoncrawl] no results in %s for %q", crawlID, query)
		return nil
	}
	if resp.StatusCode != 200 {
		return fmt.Errorf("CDX API returned HTTP %d", resp.StatusCode)
	}

	scanner := bufio.NewScanner(resp.Body)
	scanner.Buffer(make([]byte, 1024*1024), 1024*1024)

	var total, skipped, downloaded int
	for scanner.Scan() {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		line := scanner.Bytes()
		if len(line) == 0 {
			continue
		}

		var entry ccIndexEntry
		if err := json.Unmarshal(line, &entry); err != nil {
			cc.logger.Printf("[commoncrawl] skipping malformed CDX line: %v", err)
			continue
		}
		entry.CrawlID = crawlID
		total++

		// Apply time filter
		if !cc.inTimeRange(entry.Timestamp) {
			skipped++
			if cc.opts.Verbose {
				cc.logger.Printf("[commoncrawl]   skip (out of range) %s @ %s", entry.URL, entry.Timestamp)
			}
			continue
		}

		if cc.opts.Verbose {
			cc.logger.Printf("[commoncrawl]   CDX entry #%d: [%s] %s  mime=%s  warc=%s +%d/%d",
				total, entry.Timestamp, entry.URL, entry.MIME,
				entry.Filename, entry.Offset, entry.Length)
		}

		rec, err := cc.downloadWARCBlock(ctx, entry)
		if err != nil {
			cc.logger.Printf("[commoncrawl] download error for %s: %v", entry.URL, err)
			continue
		}
		if rec != nil {
			downloaded++
			select {
			case out <- rec:
			case <-ctx.Done():
				return ctx.Err()
			}
		}
	}

	if err := scanner.Err(); err != nil {
		return err
	}

	cc.logger.Printf("[commoncrawl] index %s for %q: %d CDX entries, %d skipped (time filter), %d downloaded",
		crawlID, query, total, skipped, downloaded)
	return nil
}

// downloadWARCBlock fetches a single WARC response record via Range request.
func (cc *CommonCrawl) downloadWARCBlock(ctx context.Context, entry ccIndexEntry) (*Record, error) {
	warcURL := ccS3Base + entry.Filename
	if cc.opts.Verbose {
		cc.logger.Printf("[commoncrawl]   fetching WARC block: %s (offset=%d length=%d)",
			entry.Filename, entry.Offset, entry.Length)
	}

	resp, err := cc.client.GetRange(ctx, warcURL, entry.Offset, entry.Length)
	if err != nil {
		return nil, fmt.Errorf("range request to %s: %w", warcURL, err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != 206 && resp.StatusCode != 200 {
		return nil, fmt.Errorf("range request returned HTTP %d for %s", resp.StatusCode, warcURL)
	}

	// The block is gzip-compressed WARC
	gz, err := gzip.NewReader(resp.Body)
	if err != nil {
		return nil, fmt.Errorf("gzip open: %w", err)
	}
	defer gz.Close()

	raw, err := io.ReadAll(io.LimitReader(gz, 50*1024*1024))
	if err != nil {
		return nil, fmt.Errorf("reading gzip body: %w", err)
	}

	if cc.opts.Verbose {
		cc.logger.Printf("[commoncrawl]   decompressed %d bytes for %s", len(raw), entry.URL)
	}

	// Extract HTTP response block from the WARC record
	httpBlock := extractHTTPBlock(raw)
	if len(httpBlock) == 0 {
		return nil, fmt.Errorf("empty HTTP block after extraction from WARC for %s", entry.URL)
	}

	t, _ := parseCCTimestamp(entry.Timestamp)
	statusCode, _ := strconv.Atoi(entry.Status)

	return &Record{
		TargetURI:     entry.URL,
		WarcDate:      t,
		Source:        "commoncrawl:" + entry.CrawlID,
		StatusCode:    statusCode,
		RawResponse:   httpBlock,
		PayloadDigest: entry.Digest,
		MimeType:      entry.MIME,
	}, nil
}

// buildIndexURL constructs the CC CDX API URL.
func (cc *CommonCrawl) buildIndexURL(crawlID, query string) string {
	base := ccIndexBase + crawlID + "-index"
	q := url.Values{}

	if cc.opts.IsDomain {
		// matchType=domain covers all URLs on the domain and its subdomains.
		// The url parameter is just the bare domain; no path wildcard needed.
		q.Set("url", query)
		q.Set("matchType", "domain")
	} else {
		q.Set("url", query)
		q.Set("matchType", "exact")
	}
	q.Set("output", "json")
	q.Set("fl", "url,timestamp,filename,offset,length,status,mime,digest")

	if !cc.opts.From.IsZero() {
		q.Set("from", cc.opts.From.Format("20060102150405"))
	}
	if !cc.opts.To.IsZero() {
		q.Set("to", cc.opts.To.Format("20060102150405"))
	}

	return base + "?" + q.Encode()
}

// inTimeRange checks the CC timestamp (YYYYMMDDhhmmss) against the configured range.
func (cc *CommonCrawl) inTimeRange(ts string) bool {
	t, err := parseCCTimestamp(ts)
	if err != nil {
		return true // don't filter on parse error
	}
	if !cc.opts.From.IsZero() && t.Before(cc.opts.From) {
		return false
	}
	if !cc.opts.To.IsZero() && t.After(cc.opts.To) {
		return false
	}
	return true
}

// parseCCTimestamp parses a CC "YYYYMMDDhhmmss" timestamp.
func parseCCTimestamp(ts string) (time.Time, error) {
	return time.Parse("20060102150405", ts)
}

// extractHTTPBlock extracts the HTTP response block from a raw WARC record.
// A WARC record looks like:
//   WARC/1.0\r\n
//   WARC headers...\r\n
//   \r\n
//   HTTP/1.1 200 OK\r\n    ← HTTP block starts here
//   ...body
func extractHTTPBlock(raw []byte) []byte {
	// Find the blank line separating WARC headers from the HTTP payload
	sep := []byte("\r\n\r\n")
	idx := bytes.Index(raw, sep)
	if idx == -1 {
		// Try Unix line endings
		sep = []byte("\n\n")
		idx = bytes.Index(raw, sep)
	}
	if idx == -1 {
		return raw
	}
	return raw[idx+len(sep):]
}

// WithIndexes sets the list of CC crawl IDs to search.
func (cc *CommonCrawl) WithIndexes(ids []string) *CommonCrawl {
	cc.indexes = ids
	return cc
}

// FetchAvailableIndexes retrieves the list of available CC crawl IDs from collinfo.json.
func (cc *CommonCrawl) FetchAvailableIndexes(ctx context.Context) ([]string, error) {
	resp, err := cc.client.Get(ctx, ccIndexBase+"collinfo.json", nil)
	if err != nil {
		return nil, err
	}
	body, err := ReadAll(resp)
	if err != nil {
		return nil, err
	}

	var colls []struct {
		ID string `json:"id"`
	}
	if err := json.Unmarshal(body, &colls); err != nil {
		return nil, err
	}

	ids := make([]string, len(colls))
	for i, c := range colls {
		ids[i] = c.ID
	}
	return ids, nil
}

// parseHTTPStatus tries to extract HTTP status from raw response bytes.
func parseHTTPStatus(raw []byte) int {
	lines := bytes.SplitN(raw, []byte("\n"), 2)
	if len(lines) == 0 {
		return 0
	}
	parts := strings.Fields(string(lines[0]))
	if len(parts) < 2 {
		return 0
	}
	code, _ := strconv.Atoi(parts[1])
	return code
}

// parseHTTPHeaders parses raw HTTP response headers into http.Header.
func parseHTTPHeaders(raw []byte) http.Header {
	h := http.Header{}
	headerEnd := bytes.Index(raw, []byte("\r\n\r\n"))
	if headerEnd == -1 {
		return h
	}
	lines := bytes.Split(raw[:headerEnd], []byte("\r\n"))
	for _, line := range lines[1:] { // skip status line
		parts := bytes.SplitN(line, []byte(":"), 2)
		if len(parts) == 2 {
			h.Add(strings.TrimSpace(string(parts[0])), strings.TrimSpace(string(parts[1])))
		}
	}
	return h
}
