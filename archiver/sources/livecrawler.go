package sources

import (
	"context"
	"crypto/sha256"
	"crypto/tls"
	"fmt"
	"io"
	"log"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"time"

	"golang.org/x/net/html"
)

// isTLSError reports whether err looks like a TLS-level failure.
func isTLSError(err error) bool {
	s := err.Error()
	return strings.Contains(s, "tls:") ||
		strings.Contains(s, "x509:") ||
		strings.Contains(s, "certificate")
}

// LiveCrawler crawls URLs directly (live web), used as fallback when archives have no copy.
type LiveCrawler struct {
	opts     Options
	client   *HTTPClient
	logger   *log.Logger
	prefixes []string // in IsPrefix mode: normalised seed URLs used to filter discovered links
}

// NewLiveCrawler creates a new LiveCrawler source.
func NewLiveCrawler(opts Options) *LiveCrawler {
	client := NewHTTPClient(1, 3).WithErrorLog("live", opts.ErrorLog).WithStatsDB(opts.StatsDB)
	// Many sites (especially on shared hosting like Kasserver) have TLS certificate
	// mismatches but serve content correctly over HTTPS. Skip verification so we
	// can still capture the content via HTTPS without falling back to plain HTTP.
	if tr, ok := client.client.Transport.(*http.Transport); ok {
		tr.TLSClientConfig = &tls.Config{InsecureSkipVerify: true}
	} else {
		client.client.Transport = &http.Transport{
			TLSClientConfig: &tls.Config{InsecureSkipVerify: true},
		}
	}
	return &LiveCrawler{
		opts:   opts,
		client: client,
		logger: log.Default(),
	}
}

// Fetch implements Source.
func (lc *LiveCrawler) Fetch(ctx context.Context, targets []string, out chan<- *Record) error {
	visited := &sync.Map{}
	jobs := make(chan string, 1024)

	// pending tracks the number of jobs enqueued but not yet fully processed.
	// The closer goroutine waits for pending to reach zero before closing jobs.
	var pending sync.WaitGroup

	// Seed jobs and record normalised prefixes for IsPrefix mode.
	for _, t := range targets {
		u, err := normaliseTarget(t)
		if err != nil {
			lc.logger.Printf("[live] invalid URL %s: %v", t, err)
			continue
		}
		if lc.opts.IsPrefix {
			lc.prefixes = append(lc.prefixes, u)
		}
		pending.Add(1)
		jobs <- u
	}

	// Close jobs once all pending work (seeds + discovered links) is done.
	go func() {
		pending.Wait()
		close(jobs)
	}()

	// Worker pool
	var wg sync.WaitGroup
	for w := 0; w < lc.opts.Workers; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				select {
				case <-ctx.Done():
					return
				case u, ok := <-jobs:
					if !ok {
						return
					}
					func() {
						defer pending.Done()
						if _, loaded := visited.LoadOrStore(u, struct{}{}); loaded {
							return // already visited
						}
						links, err := lc.crawlURL(ctx, u, out)
						if err != nil && ctx.Err() == nil {
							lc.logger.Printf("[live] error %s: %v", u, err)
						}
						// Enqueue discovered links (domain or prefix mode)
						if lc.opts.IsDomain || lc.opts.IsPrefix {
							for _, link := range links {
								select {
								case jobs <- link:
									pending.Add(1)
								default:
									// channel full – drop
								}
							}
						}
					}()
				}
			}
		}()
	}

	wg.Wait()
	return nil
}

// crawlURL fetches one URL, writes a record, and returns discovered links.
func (lc *LiveCrawler) crawlURL(ctx context.Context, rawURL string, out chan<- *Record) ([]string, error) {
	resp, err := lc.client.Get(ctx, rawURL, nil)
	if err != nil {
		// If HTTPS fails with a TLS error, fall back to plain HTTP.
		if strings.HasPrefix(rawURL, "https://") && isTLSError(err) {
			httpURL := "http://" + strings.TrimPrefix(rawURL, "https://")
			lc.logger.Printf("[live] TLS error for %s, retrying over HTTP", rawURL)
			resp, err = lc.client.Get(ctx, httpURL, nil)
		}
		if err != nil {
			return nil, err
		}
	}

	// Read body
	bodyBytes, err := io.ReadAll(io.LimitReader(resp.Body, 50*1024*1024))
	resp.Body.Close()
	if err != nil {
		return nil, err
	}

	// Compute payload digest
	sum := sha256.Sum256(bodyBytes)
	digest := fmt.Sprintf("sha256:%x", sum)

	rec := &Record{
		TargetURI:       rawURL,
		WarcDate:        time.Now().UTC(),
		Source:          "live",
		StatusCode:      resp.StatusCode,
		ResponseHeaders: resp.Header.Clone(),
		Body:            bodyBytes,
		PayloadDigest:   digest,
		MimeType:        resp.Header.Get("Content-Type"),
	}

	select {
	case out <- rec:
	case <-ctx.Done():
		return nil, ctx.Err()
	}

	// Extract links for domain or prefix crawl
	var links []string
	if isHTML(resp.Header) {
		if lc.opts.IsDomain {
			links = extractLinks(rawURL, bodyBytes)
			links = filterSameDomain(rawURL, links)
		} else if lc.opts.IsPrefix {
			links = extractLinks(rawURL, bodyBytes)
			links = filterSamePrefix(lc.prefixes, links)
		}
	}
	return links, nil
}

// normaliseTarget ensures the target has an https:// scheme.
func normaliseTarget(t string) (string, error) {
	if !strings.HasPrefix(t, "http://") && !strings.HasPrefix(t, "https://") {
		t = "https://" + t
	}
	u, err := url.Parse(t)
	if err != nil {
		return "", err
	}
	return u.String(), nil
}

// isHTML returns true if the Content-Type is HTML.
func isHTML(h http.Header) bool {
	ct := h.Get("Content-Type")
	return strings.Contains(ct, "text/html")
}

// extractLinks parses HTML and returns all href/src links.
func extractLinks(base string, body []byte) []string {
	baseURL, err := url.Parse(base)
	if err != nil {
		return nil
	}

	doc, err := html.Parse(strings.NewReader(string(body)))
	if err != nil {
		return nil
	}

	var links []string
	var traverse func(*html.Node)
	traverse = func(n *html.Node) {
		if n.Type == html.ElementNode {
			var attr string
			switch n.Data {
			case "a", "link":
				attr = "href"
			case "img", "script":
				attr = "src"
			}
			if attr != "" {
				for _, a := range n.Attr {
					if a.Key == attr && a.Val != "" {
						if u, err := baseURL.Parse(a.Val); err == nil {
							links = append(links, u.String())
						}
					}
				}
			}
		}
		for c := n.FirstChild; c != nil; c = c.NextSibling {
			traverse(c)
		}
	}
	traverse(doc)
	return links
}

// filterSameDomain keeps only links on the same host as the base URL.
// Query strings are preserved: obstsorten.php?sorte=315 and obstsorten.php?sorte=316
// are treated as distinct URLs.
func filterSameDomain(base string, links []string) []string {
	baseURL, err := url.Parse(base)
	if err != nil {
		return nil
	}
	baseDomain := hostname(baseURL.Host)

	var result []string
	seen := map[string]bool{}
	for _, link := range links {
		u, err := url.Parse(link)
		if err != nil {
			continue
		}
		if u.Scheme != "http" && u.Scheme != "https" {
			continue
		}
		if hostname(u.Host) != baseDomain {
			continue
		}
		// Include query string in dedup key so different sorten aren't collapsed.
		key := u.Scheme + "://" + u.Host + u.Path
		if u.RawQuery != "" {
			key += "?" + u.RawQuery
		}
		if !seen[key] {
			seen[key] = true
			result = append(result, link)
		}
	}
	return result
}

// filterSamePrefix keeps only links whose scheme+host+path start with one of the given prefixes.
// Query strings are preserved so different param values aren't collapsed.
func filterSamePrefix(prefixes []string, links []string) []string {
	var result []string
	seen := map[string]bool{}
	for _, link := range links {
		u, err := url.Parse(link)
		if err != nil || (u.Scheme != "http" && u.Scheme != "https") {
			continue
		}
		// Include query string in dedup key.
		key := u.Scheme + "://" + u.Host + u.Path
		if u.RawQuery != "" {
			key += "?" + u.RawQuery
		}
		for _, prefix := range prefixes {
			if strings.HasPrefix(key, prefix) && !seen[key] {
				seen[key] = true
				result = append(result, link)
				break
			}
		}
	}
	return result
}

// hostname strips the port from a host:port string.
func hostname(host string) string {
	if idx := strings.LastIndex(host, ":"); idx != -1 {
		return host[:idx]
	}
	return host
}
