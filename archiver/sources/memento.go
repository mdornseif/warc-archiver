package sources

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"time"
)

// Memento TimeGate endpoints tried (in order) when CDX enumeration fails.
var mementoTimeGates = []string{
	// "https://timetravel.mementoweb.org/timegate/", // Aggregator – appears permanently offline as of 2025
	"https://web.archive.org/web/", // Internet Archive directly
	"https://arquivo.pt/wayback/",  // Portuguese Web Archive
	// UK Web Archive removed: serves a "400 Redirect" HTML stub, no public API.
}

// cdxFormat identifies the response encoding of a CDX endpoint. The two are
// wire-incompatible even though both are requested with output=json.
type cdxFormat int

const (
	// cdxJSONArray is the classic IA CDX server format: a single JSON array of
	// arrays whose first element is the header row.
	//   [["timestamp","original","digest"],["2024...","http://...","ABC"]]
	cdxJSONArray cdxFormat = iota
	// cdxJSONLines is the pywb/OpenWayback CDXJ format: newline-delimited JSON
	// objects, no header row, served as text/x-ndjson.
	//   {"timestamp": "1996...", "url": "http://...", "digest": "ABC"}
	cdxJSONLines
)

// cdxArchive describes a web archive exposing a CDX query API.
type cdxArchive struct {
	name        string // human-readable label used in log output
	endpoint    string // CDX API base URL
	uriTemplate string // Sprintf template for the URI-M: first %s=timestamp, second %s=original
	format      cdxFormat
	// urlField is the name this endpoint uses for the original URL in the
	// `fl` field list. IA calls it "original", pywb calls it "url"; asking for
	// the wrong one silently omits the column from the response.
	urlField string
}

// defaultCDXArchives lists archives queried IN PARALLEL for domain CDX lookups.
// Archives listed first have their unique entries preferred after deduplication.
//
// The UK Web Archive (webarchive.org.uk) is deliberately absent: it runs no
// public CDX API. Every path under /wayback/ answers 200 with a
// "400 Redirect" HTML stub regardless of query or User-Agent, which is what
// used to surface as a confusing `JSON parse: invalid character '<'` error.
// Its holdings are largely reading-room-only, so there is nothing to fetch
// remotely even when a URL is present.
var defaultCDXArchives = []cdxArchive{
	{
		name:        "arquivo.pt",
		endpoint:    "https://arquivo.pt/wayback/cdx",
		uriTemplate: "https://arquivo.pt/wayback/%s/%s",
		format:      cdxJSONLines,
		urlField:    "url",
	},
	{
		name:        "web.archive.org",
		endpoint:    "https://web.archive.org/cdx/search/cdx",
		uriTemplate: "https://web.archive.org/web/%sid_/%s",
		format:      cdxJSONArray,
		urlField:    "original",
	},
}

// mementoEntry is one entry from a TimeMap or CDX response.
type mementoEntry struct {
	URI      string    // URI-M (archive URL)
	Datetime time.Time // Memento-Datetime
	Original string    // URI-R (original URL)
	Digest   string    // payload digest for cross-archive deduplication
}

// Memento source fetches archived versions via the Memento Protocol (RFC 7089).
type Memento struct {
	opts        Options
	client      *HTTPClient // follows redirects – for downloading the actual memento
	tgClient    *HTTPClient // NO redirect – for querying the TimeGate
	logger      *log.Logger
	timeGates   []string
	cdxArchives []cdxArchive
}

// NewMemento creates a new Memento source.
func NewMemento(opts Options) *Memento {
	return &Memento{
		opts:        opts,
		client:      NewHTTPClient(0.5, 8).WithErrorLog("memento", opts.ErrorLog).WithStatsDB(opts.StatsDB),
		tgClient:    NewNoRedirectClient(0.5).WithErrorLog("memento:timegate", opts.ErrorLog).WithStatsDB(opts.StatsDB),
		logger:      log.Default(),
		timeGates:   mementoTimeGates,
		cdxArchives: defaultCDXArchives,
	}
}

// Fetch implements Source.
func (m *Memento) Fetch(ctx context.Context, targets []string, out chan<- *Record) error {
	jobs := make(chan string, len(targets))
	for _, t := range targets {
		jobs <- t
	}
	close(jobs)

	var wg sync.WaitGroup
	for w := 0; w < m.opts.Workers; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for target := range jobs {
				if err := m.fetchTarget(ctx, target, out); err != nil && ctx.Err() == nil {
					m.logger.Printf("[memento] error for %s: %v", target, err)
				}
			}
		}()
	}
	wg.Wait()
	return nil
}

// fetchTarget enumerates then downloads all mementos for one target.
func (m *Memento) fetchTarget(ctx context.Context, target string, out chan<- *Record) error {
	m.logger.Printf("[memento] enumerating snapshots for %s", target)

	mementos, err := m.fetchTimeMap(ctx, target)
	if err != nil {
		m.logger.Printf("[memento] timemap error for %s: %v – falling back to timegate", target, err)
		return m.fetchViaTimeGate(ctx, target, out)
	}
	if len(mementos) == 0 {
		m.logger.Printf("[memento] no snapshots found for %s", target)
		return nil
	}
	m.logger.Printf("[memento] found %d snapshots for %s – downloading", len(mementos), target)

	mJobs := make(chan mementoEntry, len(mementos))
	for _, me := range mementos {
		if m.inTimeRange(me.Datetime) {
			mJobs <- me
		}
	}
	close(mJobs)

	var wg sync.WaitGroup
	for w := 0; w < m.opts.Workers; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for me := range mJobs {
				if ctx.Err() != nil {
					return
				}
				rec, err := m.downloadMemento(ctx, me, target)
				if err != nil {
					m.logger.Printf("[memento] download error %s: %v", me.URI, err)
					continue
				}
				if rec != nil {
					select {
					case out <- rec:
					case <-ctx.Done():
						return
					}
				}
			}
		}()
	}
	wg.Wait()
	return nil
}

// fetchTimeMap enumerates mementos for targetURL.
//
// Domain/prefix mode: queries all cdxArchives IN PARALLEL and merges results,
// deduplicating by (original URL + digest) so each unique page version
// is downloaded exactly once regardless of which archive holds it.
//
// Single-URL mode: uses the IA JSON TimeMap endpoint directly.
func (m *Memento) fetchTimeMap(ctx context.Context, targetURL string) ([]mementoEntry, error) {
	if m.opts.IsDomain {
		return m.fetchMultiArchiveCDX(ctx, targetURL, "domain")
	}
	if m.opts.IsPrefix {
		return m.fetchMultiArchiveCDX(ctx, targetURL, "prefix")
	}

	// Single-URL: same CDX path as domain mode, with matchType=exact.
	//
	// This used to query IA's /timemap/json/ endpoint, which was wrong twice
	// over: the path is missing the /web/ segment (404 + HTML page), and even
	// at the correct path that endpoint ignores collapse=digest and answers
	// with a bare "[]". Both failures were silent -- enumeration "succeeded"
	// with zero snapshots and the code fell back to a single TimeGate hit, so
	// -url mode captured one snapshot instead of the full history.
	// The CDX API honours collapse, from/to and fl, and covers every
	// configured archive rather than only IA.
	return m.fetchMultiArchiveCDX(ctx, targetURL, "exact")
}

// fetchMultiArchiveCDX queries all configured CDX archives in parallel using
// the given matchType ("domain" or "prefix"), then merges results deduplicating
// by (original+digest).
func (m *Memento) fetchMultiArchiveCDX(ctx context.Context, query, matchType string) ([]mementoEntry, error) {
	type result struct {
		archive string
		entries []mementoEntry
		err     error
	}

	ch := make(chan result, len(m.cdxArchives))

	for _, arch := range m.cdxArchives {
		arch := arch // capture
		go func() {
			q := url.Values{}
			q.Set("url", query)
			q.Set("matchType", matchType)
			q.Set("output", "json")
			// Field names differ per implementation; see cdxArchive.urlField.
			q.Set("fl", "timestamp,"+arch.urlField+",digest")
			q.Set("collapse", "digest")
			if !m.opts.From.IsZero() {
				q.Set("from", m.opts.From.Format("20060102150405"))
			}
			if !m.opts.To.IsZero() {
				q.Set("to", m.opts.To.Format("20060102150405"))
			}
			cdxURL := arch.endpoint + "?" + q.Encode()
			m.logger.Printf("[memento] querying %s CDX (%s) for %s", arch.name, matchType, query)
			entries, err := m.queryCDXFormat(ctx, cdxURL, arch.uriTemplate, arch.format)
			ch <- result{archive: arch.name, entries: entries, err: err}
		}()
	}

	seen := map[string]struct{}{} // key: original+"|"+digest
	var all []mementoEntry

	for range m.cdxArchives {
		r := <-ch
		if r.err != nil {
			m.logger.Printf("[memento] %s CDX error: %v", r.archive, r.err)
			continue
		}
		added := 0
		for _, e := range r.entries {
			key := e.Original + "|" + e.Digest
			if _, dup := seen[key]; !dup {
				seen[key] = struct{}{}
				all = append(all, e)
				added++
			}
		}
		m.logger.Printf("[memento] %s: %d snapshots (%d unique after dedup) for %s",
			r.archive, len(r.entries), added, query)
	}
	return all, nil
}

// queryCDX fetches a CDX/TimeMap JSON endpoint and returns mementoEntries.
// uriTemplate is a Sprintf pattern with two %s: timestamp then original URL.
// The header row is inspected dynamically so this works for both IA's
// timemap/json format (urlkey,timestamp,original,...) and CDX API format
// (timestamp,original,digest).
func (m *Memento) queryCDX(ctx context.Context, cdxURL, uriTemplate string) ([]mementoEntry, error) {
	return m.queryCDXFormat(ctx, cdxURL, uriTemplate, cdxJSONArray)
}

// queryCDXFormat is queryCDX with an explicit response format.
func (m *Memento) queryCDXFormat(ctx context.Context, cdxURL, uriTemplate string, format cdxFormat) ([]mementoEntry, error) {
	resp, err := m.client.Get(ctx, cdxURL, nil)
	if err != nil {
		return nil, err
	}
	body, err := ReadAll(resp)
	if err != nil {
		return nil, err
	}

	// An HTML body here means the endpoint answered with an error/redirect page
	// rather than CDX data — a 404, a moved API path, or a block page. Report
	// that plainly instead of letting the JSON decoder complain about '<'.
	if looksLikeHTML(body) {
		return nil, fmt.Errorf("endpoint returned HTML, not CDX data (HTTP %d, %s) — API path may have moved or the archive has no public CDX API",
			resp.StatusCode, resp.Header.Get("Content-Type"))
	}

	if format == cdxJSONLines {
		return parseCDXJ(body, uriTemplate)
	}

	var rows [][]string
	if err := json.Unmarshal(body, &rows); err != nil {
		return nil, fmt.Errorf("JSON parse: %w", err)
	}
	if len(rows) == 0 {
		return nil, nil
	}

	// Locate required columns from the header row.
	tsIdx, origIdx, digestIdx := -1, -1, -1
	for i, h := range rows[0] {
		switch h {
		case "timestamp":
			tsIdx = i
		case "original":
			origIdx = i
		case "digest":
			digestIdx = i
		}
	}
	if tsIdx == -1 || origIdx == -1 {
		return nil, fmt.Errorf("CDX response missing required columns; header: %v", rows[0])
	}

	var entries []mementoEntry
	for _, row := range rows[1:] {
		if len(row) <= tsIdx || len(row) <= origIdx {
			continue
		}
		ts, orig := row[tsIdx], row[origIdx]
		t, err := time.Parse("20060102150405", ts)
		if err != nil {
			continue
		}
		digest := ""
		if digestIdx >= 0 && len(row) > digestIdx {
			digest = row[digestIdx]
		}
		uriM := fmt.Sprintf(uriTemplate, ts, orig)
		entries = append(entries, mementoEntry{
			URI:      uriM,
			Datetime: t,
			Original: orig,
			Digest:   digest,
		})
	}
	return entries, nil
}

// looksLikeHTML reports whether a response body is an HTML document rather than
// the expected CDX payload. Archives commonly answer a bad API path with a
// styled 404 or a redirect stub, sometimes even under HTTP 200.
func looksLikeHTML(body []byte) bool {
	s := strings.TrimSpace(string(body))
	if len(s) > 512 {
		s = s[:512]
	}
	l := strings.ToLower(s)
	return strings.HasPrefix(l, "<!doctype html") ||
		strings.HasPrefix(l, "<html") ||
		strings.HasPrefix(l, "<script") ||
		strings.HasPrefix(l, "<link") ||
		strings.HasPrefix(l, "<?xml")
}

// parseCDXJ parses the pywb/OpenWayback CDXJ format: newline-delimited JSON
// objects with no header row. Field names vary between deployments, so both
// the pywb spelling ("url") and the IA spelling ("original") are accepted.
// Malformed lines are skipped rather than failing the whole query — a single
// bad record should not discard thousands of good ones.
func parseCDXJ(body []byte, uriTemplate string) ([]mementoEntry, error) {
	var entries []mementoEntry
	var skipped int

	for _, line := range strings.Split(string(body), "\n") {
		line = strings.TrimSpace(line)
		if line == "" {
			continue
		}
		var rec map[string]interface{}
		if err := json.Unmarshal([]byte(line), &rec); err != nil {
			skipped++
			continue
		}

		str := func(keys ...string) string {
			for _, k := range keys {
				if v, ok := rec[k].(string); ok && v != "" {
					return v
				}
			}
			return ""
		}

		ts := str("timestamp")
		orig := str("url", "original")
		if ts == "" || orig == "" {
			skipped++
			continue
		}
		t, err := time.Parse("20060102150405", ts)
		if err != nil {
			skipped++
			continue
		}

		entries = append(entries, mementoEntry{
			URI:      fmt.Sprintf(uriTemplate, ts, orig),
			Datetime: t,
			Original: orig,
			Digest:   str("digest"),
		})
	}

	// Content arrived but nothing was usable — the caller should hear about it
	// rather than silently recording zero snapshots.
	if len(entries) == 0 && skipped > 0 {
		return nil, fmt.Errorf("CDXJ response had %d lines, none parseable", skipped)
	}
	return entries, nil
}

// fetchViaTimeGate does a single TimeGate query per archive (fallback when CDX fails).
func (m *Memento) fetchViaTimeGate(ctx context.Context, targetURL string, out chan<- *Record) error {
	dt := time.Now()
	if !m.opts.From.IsZero() && !m.opts.To.IsZero() {
		dt = m.opts.From.Add(m.opts.To.Sub(m.opts.From) / 2)
	} else if !m.opts.From.IsZero() {
		dt = m.opts.From
	}

	for _, tg := range m.timeGates {
		tgURL := tg + targetURL
		m.logger.Printf("[memento] trying timegate %s", tgURL)
		resp, err := m.tgClient.Get(ctx, tgURL, map[string]string{
			"Accept-Datetime": dt.UTC().Format(http.TimeFormat),
		})
		if err != nil {
			m.logger.Printf("[memento] timegate error %s: %v", tgURL, err)
			continue
		}
		if resp.StatusCode != 302 && resp.StatusCode != 301 && resp.StatusCode != 200 {
			m.logger.Printf("[memento] timegate %s returned HTTP %d", tgURL, resp.StatusCode)
			resp.Body.Close()
			continue
		}

		uriM := resp.Header.Get("Location")
		mementoDateStr := resp.Header.Get("Memento-Datetime")
		resp.Body.Close()

		if uriM == "" && resp.StatusCode == 200 {
			uriM = tgURL
		}
		if uriM == "" {
			continue
		}

		mDt, _ := http.ParseTime(mementoDateStr)
		if mDt.IsZero() {
			mDt = dt
		}

		me := mementoEntry{URI: uriM, Datetime: mDt, Original: targetURL}
		rec, err := m.downloadMemento(ctx, me, targetURL)
		if err != nil {
			m.logger.Printf("[memento] timegate download error: %v", err)
			continue
		}
		if rec != nil {
			select {
			case out <- rec:
			case <-ctx.Done():
				return ctx.Err()
			}
		}
		return nil
	}
	return nil
}

// downloadMemento downloads one URI-M and returns a Record with the original URI-R.
func (m *Memento) downloadMemento(ctx context.Context, me mementoEntry, originalURL string) (*Record, error) {
	rawURI := toRawMementoURI(me.URI)

	resp, err := m.client.Get(ctx, rawURI, nil)
	if err != nil {
		return nil, err
	}

	if mdStr := resp.Header.Get("Memento-Datetime"); mdStr != "" {
		if t, err := http.ParseTime(mdStr); err == nil {
			me.Datetime = t
		}
	}

	targetURI := originalURL
	if me.Original != "" {
		targetURI = me.Original
	}

	body, err := ReadAll(resp)
	if err != nil {
		return nil, err
	}

	source := "memento"
	if u, err := url.Parse(me.URI); err == nil {
		source = "memento:" + u.Host
	}

	return &Record{
		TargetURI:       targetURI,
		WarcDate:        me.Datetime,
		Source:          source,
		Via:             me.URI,
		StatusCode:      resp.StatusCode,
		ResponseHeaders: resp.Header.Clone(),
		Body:            body,
	}, nil
}

// toRawMementoURI inserts the "id_" modifier into an IA URI to suppress banner injection.
// Non-IA URIs are returned unchanged.
func toRawMementoURI(uri string) string {
	if !strings.Contains(uri, "web.archive.org/web/") {
		return uri
	}
	parts := strings.SplitN(uri, "web.archive.org/web/", 2)
	if len(parts) != 2 {
		return uri
	}
	rest := parts[1]
	slashIdx := strings.Index(rest, "/")
	if slashIdx == -1 {
		return uri
	}
	timestamp := rest[:slashIdx]
	if strings.HasSuffix(timestamp, "id_") {
		return uri
	}
	return parts[0] + "web.archive.org/web/" + timestamp + "id_" + rest[slashIdx:]
}

// inTimeRange checks whether t falls within the configured range.
func (m *Memento) inTimeRange(t time.Time) bool {
	if !m.opts.From.IsZero() && t.Before(m.opts.From) {
		return false
	}
	if !m.opts.To.IsZero() && t.After(m.opts.To) {
		return false
	}
	return true
}
