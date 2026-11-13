// Command dgo-crawl crawls https://www.deutsche-genbank-obst.de/ and archives all
// variety passport pages (HTML) and PDFs into a WARC file.
// Polite: all requests go through archiver/polite (1 request per second,
// sequential, exponential backoff with jitter, Retry-After, robots.txt).
// Fortsetzbar: speichert IDs der erledigten Sorten in *.done-Datei.
package main

import (
	"context"
	"crypto/sha256"
	"crypto/tls"
	"flag"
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
	baseURL    = "https://www.deutsche-genbank-obst.de"
	userAgent  = "dgo-crawl/1.0 (hoeflicher Archivierungs-Bot; kontakt@example.org)"
	totalPages = 82
	rps        = 1.0
)

func main() {
	outputFlag := flag.String("output", "dgo-archiv.warc.gz", "WARC-Ausgabedatei")
	flag.Parse()
	outputFile := *outputFlag

	suffix := ".warc.gz"
	base := outputFile
	if strings.HasSuffix(base, suffix) {
		base = base[:len(base)-len(suffix)]
	}
	doneFile := base + ".done"

	// Bereits erledigte IDs laden
	doneSet := make(map[string]bool)
	if data, err := os.ReadFile(doneFile); err == nil {
		for _, line := range strings.Split(string(data), "\n") {
			line = strings.TrimSpace(line)
			if line != "" {
				doneSet[line] = true
			}
		}
		log.Printf("Bereits erledigt laut %s: %d Sorten", doneFile, len(doneSet))
	} else if !strings.Contains(err.Error(), "nicht gefunden") &&
		!strings.Contains(err.Error(), "No such") &&
		!strings.Contains(err.Error(), "ENOENT") {
		log.Printf("Fehler beim Lesen von %s: %v", doneFile, err)
	}

	log.Printf("Starte DGO-Crawl → %s  (1 req/s, hoeflich)", outputFile)

	// Append, never truncate: finished IDs from the .done file are skipped, so
	// their records must stay in the WARC.
	f, err := os.OpenFile(outputFile, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o644)
	if err != nil {
		log.Fatalf("Kann Ausgabe nicht oeffnen: %v", err)
	}

	// Seekable WARC: archiver/warc compresses every record as its own gzip member.
	ww, err := warc.NewWriter(f)
	if err != nil {
		log.Fatalf("WARC: %v", err)
	}
	defer ww.Close()
	hostname, _ := os.Hostname()
	if err := ww.WriteWarcInfo(warc.WarcInfoData{Filename: outputFile, Software: "dgo-crawl/1.0", Hostname: hostname}); err != nil {
		log.Fatalf("warcinfo: %v", err)
	}

	pc := polite.New(rps, 6, userAgent)
	pc.HTTP.Transport = &http.Transport{
		TLSClientConfig: &tls.Config{InsecureSkipVerify: true},
	}
	pc.HTTP.CheckRedirect = nil // follow redirects, as before

	var seen sync.Map
	var mu sync.Mutex
	htmlCount := 0
	pdfCount := 0
	neuCount := 0
	ctx := context.Background()
	robots := pc.FetchRobots(ctx, baseURL)

	// ---- Fetch: rate limit, backoff and retries come from archiver/polite ----
	fetchOne := func(method, url string, body string, ct string) ([]byte, int, http.Header) {
		if !robots.Allowed(url) {
			log.Printf("  robots.txt verbietet %s", url)
			return nil, 0, nil
		}
		resp, raw, err := pc.Do(ctx, func(ctx context.Context) (*http.Request, error) {
			req, err := http.NewRequestWithContext(ctx, method, url, strings.NewReader(body))
			if err != nil {
				return nil, err
			}
			if ct != "" {
				req.Header.Set("Content-Type", ct)
			}
			return req, nil
		})
		if err != nil {
			log.Printf("  Fehler %s: %v", url, err)
			return nil, 0, nil
		}
		return raw, resp.StatusCode, resp.Header
	}

	// ---- WARC-Record schreiben ----
	schreibRecord := func(uri string, code int, headers http.Header, body []byte, extra map[string]string) {
		digest := fmt.Sprintf("sha256:%x", sha256.Sum256(body))
		key := uri + "|" + digest
		if _, schon := seen.LoadOrStore(key, struct{}{}); schon {
			return
		}
		if headers == nil {
			headers = http.Header{"Content-Type": {"application/octet-stream"}}
		}
		_, err := ww.WriteRecord(&sources.Record{
			TargetURI:       uri,
			WarcDate:        time.Now().UTC(),
			Source:          "live:dgo-crawl",
			StatusCode:      code,
			ResponseHeaders: headers,
			Body:            body,
			PayloadDigest:   digest,
			ExtraHeaders:    extra,
		})
		if err != nil {
			log.Printf("  WARC-Schreibfehler %s: %v", uri, err)
		}
	}

	// ---- Done-Datei schreiben (unsortiert, reicht fuer Resume) ----
	writeDone := func() {
		mu.Lock()
		var buf strings.Builder
		for k := range doneSet {
			buf.WriteString(k)
			buf.WriteString("\n")
		}
		data := buf.String()
		mu.Unlock()
		os.WriteFile(doneFile, []byte(data), 0644)
	}

	// ---- ID als erledigt markieren ----
	markDone := func(id string) {
		mu.Lock()
		doneSet[id] = true
		neuCount++
		mu.Unlock()
	}

	// ============================================================
	// Phase 1: Index-Seiten (IDs sammeln + archivieren)
	// ============================================================
	log.Printf("Phase 1: %d Index-Seiten...", totalPages)
	var allIDs []string
	seenIDs := make(map[string]bool)

	for p := 1; p <= totalPages; p++ {
		pageURL := fmt.Sprintf("%s/passport/index?page=%d&per-page=50", baseURL, p)
		body, status, headers := fetchOne("GET", pageURL, "", "")
		if body == nil || len(body) == 0 || status >= 400 {
			log.Printf("  Seite %d: Ende", p)
			break
		}

		schreibRecord(pageURL, status, headers, body, nil)
		mu.Lock()
		htmlCount++
		mu.Unlock()

		html := string(body)
		re := regexp.MustCompile(`data-key="(\d+)"`)
		for _, m := range re.FindAllStringSubmatch(html, -1) {
			id := m[1]
			if !seenIDs[id] {
				seenIDs[id] = true
				allIDs = append(allIDs, id)
			}
		}

		if p%20 == 0 || p == totalPages {
			log.Printf("  Seite %d/%d: %d IDs", p, totalPages, len(allIDs))
		}
	}
	log.Printf("  → %d verschiedene Sorten-IDs", len(allIDs))

	// ============================================================
	// Phase 2: Detailseiten + PDFs
	// ============================================================
	vorher := len(doneSet)
	offen := 0
	for _, id := range allIDs {
		if !doneSet[id] {
			offen++
		}
	}
	log.Printf("Phase 2: %d Sorten (%d erledigt, %d neu)", len(allIDs), vorher, offen)

	for i, id := range allIDs {
		mu.Lock()
		skip := doneSet[id]
		mu.Unlock()
		if skip {
			continue
		}

		htmlURL := fmt.Sprintf("%s/passport/view-mobile?id=%s", baseURL, id)
		pdfURL := fmt.Sprintf("%s/passport/pdf?id_passport=%s", baseURL, id)

		// HTML-Detailseite
		body, status, headers := fetchOne("GET", htmlURL, "", "")
		if body != nil && len(body) > 0 && status >= 200 && status < 400 {
			schreibRecord(htmlURL, status, headers, body, nil)
			mu.Lock()
			htmlCount++
			mu.Unlock()
		}

		// PDF (404 = kein PDF vorhanden, ignorieren)
		pdfBody, pdfStatus, pdfHeaders := fetchOne("GET", pdfURL, "", "")
		if pdfBody != nil && len(pdfBody) > 100 && pdfStatus == 200 {
			schreibRecord(pdfURL, pdfStatus, pdfHeaders, pdfBody,
				map[string]string{"WARC-DGO-Type": "passport-pdf"})
			mu.Lock()
			pdfCount++
			mu.Unlock()
		}

		markDone(id)

		if (i+1)%50 == 0 || (i+1) == len(allIDs) {
			writeDone()
			mu.Lock()
			log.Printf("  %d/%d  HTML=%d PDF=%d neu=%d offen=%d",
				i+1, len(allIDs), htmlCount, pdfCount, neuCount, offen-neuCount)
			mu.Unlock()
		}
	}

	writeDone()

	log.Printf("\n=== DGO-Archivierung abgeschlossen ===")
	log.Printf("  Neu archiviert: %d Sorten", neuCount)
	log.Printf("  HTML-Seiten:    %d", htmlCount)
	log.Printf("  PDFs:           %d", pdfCount)
	log.Printf("  Gesamt-Records: %d", htmlCount+pdfCount)
	log.Printf("  Ausgabe:        %s", outputFile)
	log.Printf("  Fortschritt:    %s (%d IDs)", doneFile, len(doneSet))
}
