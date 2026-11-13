// Command streuobst-crawl crawls streuobst-lueneburg.de politely (all requests
// go through archiver/polite: 1 req/s, sequential, exponential backoff with
// jitter, Retry-After, robots.txt) and writes a WARC file. It handles the site's POST-based navigation for the
// fruit variety database (obstsorten.php), which the generic live crawler can't
// follow because the detail pages are loaded via JavaScript/POST.
package main

import (
	"context"
	"crypto/sha256"
	"crypto/tls"
	"fmt"
	"log"
	"net/http"
	"os"
	"regexp"
	"strings"
	"sync"
	"time"

	"github.com/user/warc-archiver/archiver/polite"
	"github.com/user/warc-archiver/archiver/sources"
	"github.com/user/warc-archiver/archiver/warc"
)

const (
	baseURL    = "http://streuobst-lueneburg.de"
	outputFile = "streuobst-lueneburg-full.warc.gz"
	rps        = 1.0 // one request per second — sehr höflich
	userAgent  = "warc-archiver-streuobst/1.0 (archive bot; polite)"
)

func main() {
	log.SetFlags(log.Ltime)
	log.Printf("Starte Crawl von %s → %s", baseURL, outputFile)

	f, err := os.Create(outputFile)
	if err != nil {
		log.Fatalf("Kann Ausgabe nicht erstellen: %v", err)
	}
	defer f.Close()

	// Seekable WARC: archiver/warc compresses every record as its own gzip member.
	ww, err := warc.NewWriter(f)
	if err != nil {
		log.Fatalf("WARC: %v", err)
	}
	defer ww.Close()
	hostname, _ := os.Hostname()
	if err := ww.WriteWarcInfo(warc.WarcInfoData{Filename: outputFile, Software: "streuobst-crawl/1.0", Hostname: hostname}); err != nil {
		log.Fatalf("warcinfo: %v", err)
	}

	pc := polite.New(rps, 6, userAgent)
	pc.HTTP.Transport = &http.Transport{
		TLSClientConfig: &tls.Config{InsecureSkipVerify: true},
	}
	pc.HTTP.CheckRedirect = nil // follow redirects, as before
	ctx := context.Background()
	robots := pc.FetchRobots(ctx, baseURL)

	// do sends one request through the polite client. body may be empty.
	do := func(method, url, body, contentType string) (*http.Response, []byte, error) {
		if !robots.Allowed(url) {
			return nil, nil, fmt.Errorf("robots.txt verbietet %s", url)
		}
		return pc.Do(ctx, func(ctx context.Context) (*http.Request, error) {
			req, err := http.NewRequestWithContext(ctx, method, url, strings.NewReader(body))
			if err != nil {
				return nil, err
			}
			if contentType != "" {
				req.Header.Set("Content-Type", contentType)
			}
			return req, nil
		})
	}

	var seen sync.Map
	var mu sync.Mutex
	pageCount := 0

	fetch := func(method, url string) {
		resp, raw, err := do(method, url, "", "")
		if err != nil {
			log.Printf("Fetch-Error %s: %v", url, err)
			return
		}

		digest := fmt.Sprintf("sha256:%x", sha256.Sum256(raw))
		key := url + "|" + digest
		if _, loaded := seen.LoadOrStore(key, struct{}{}); loaded {
			log.Printf("  Duplikat: %s", url)
			return
		}

		writeRecord(ww, url, resp.StatusCode, resp.Header, raw, digest)

		mu.Lock()
		pageCount++
		mu.Unlock()
		log.Printf("u2713 %s (%d bytes)", url, len(raw))
	}

	// ---- Phase 1: GET pages ----
	for _, p := range []string{
		"/", "/index.php", "/streuobstsorten.php", "/obstsorten.php",
		"/literatur.php", "/exkursionen.php", "/termine.php",
		"/links.php", "/mitgliedschaft.php", "/login.php",
		"/datenschutz.php", "/impressum.php",
	} {
		fetch("GET", baseURL+p)
	}

	// ---- Phase 2: Fetch sorten detail pages via POST ----
	// The server returns 0 bytes for GET URLs with ?sorte=N, and it ignores query
	// params on POST too. So we fetch via POST to the plain URL, but set the
	// WARC-Target-URI to include ?sorte=ID so each variety is distinguishable.
	_, body, err := do("GET", baseURL+"/obstsorten.php", "", "")
	if err != nil {
		log.Fatalf("Kann Übersichtsseite nicht laden: %v", err)
	}

	re := regexp.MustCompile(`setThema\((\d+)`)
	matches := re.FindAllStringSubmatch(string(body), -1)
	seenIDs := make(map[string]bool)
	var sortenIDs []string
	for _, m := range matches {
		if !seenIDs[m[1]] {
			seenIDs[m[1]] = true
			sortenIDs = append(sortenIDs, m[1])
		}
	}
	log.Printf("Gefundene Sorten-IDs: %d", len(sortenIDs))

	for i, id := range sortenIDs {
		targetURI := baseURL + "/obstsorten.php?sorte=" + id
		payload := fmt.Sprintf("sorten_id=%s&form_action=edit", id)

		resp, raw, err := do("POST", baseURL+"/obstsorten.php", payload, "application/x-www-form-urlencoded")
		if err != nil {
			log.Printf("Fetch-Error sorte=%s: %v", id, err)
			continue
		}
		if len(raw) == 0 {
			log.Printf("Leere Antwort sorte=%s", id)
			continue
		}

		digest := fmt.Sprintf("sha256:%x", sha256.Sum256(raw))
		key := targetURI + "|" + digest
		if _, loaded := seen.LoadOrStore(key, struct{}{}); loaded {
			continue
		}

		writeRecord(ww, targetURI, resp.StatusCode, resp.Header, raw, digest)

		mu.Lock()
		pageCount++
		mu.Unlock()
		log.Printf("u2713 %s (%d bytes)", targetURI, len(raw))

		if (i+1)%50 == 0 {
			log.Printf("  Fortschritt: %d/%d Sorten archiviert", i+1, len(sortenIDs))
		}
	}

	log.Printf("n=== Fertig === %d Seiten archiviert in %s", pageCount, outputFile)
}

func writeRecord(ww *warc.Writer, targetURI string, statusCode int, headers http.Header, body []byte, digest string) {
	_, err := ww.WriteRecord(&sources.Record{
		TargetURI:       targetURI,
		WarcDate:        time.Now().UTC(),
		Source:          "live:streuobst-crawl",
		StatusCode:      statusCode,
		ResponseHeaders: headers,
		Body:            body,
		PayloadDigest:   digest,
	})
	if err != nil {
		log.Printf("WARC-Write-Error %s: %v", targetURI, err)
	}
}
