// Command obstgarten-crawl archives https://www.obstgarten.biz into a seekable
// WARC file.
//
// Phase 1 enumerates the variety database and the literature list. Both are
// Symfony UX Live Components (ObstsortenTable, LiteraturTable) that page via
// the "nextPage" action, so their detail pages are not reachable through
// plain links. Every table page is requested and the detail URLs are taken
// from its props.
//
// Phase 2 crawls the whole site breadth-first: the variety pages, every
// same-host link found in HTML, and page requisites (images, CSS, JS, and
// url() references inside CSS).
//
// Polite: sequential, 1 request/s, exponential backoff with jitter, robots.txt
// (see archiver/polite). Resumable via <output>.done.
package main

import (
	"bufio"
	"context"
	"crypto/sha1"
	"encoding/base32"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"html"
	"log"
	"net/http"
	"net/url"
	"os"
	"os/signal"
	"regexp"
	"strings"
	"syscall"
	"time"

	"github.com/user/warc-archiver/archiver/polite"
	"github.com/user/warc-archiver/archiver/sources"
	"github.com/user/warc-archiver/archiver/warc"
)

const (
	baseURL  = "https://www.obstgarten.biz"
	software = "obstgarten-crawl/1.0"
)

func main() {
	rps := flag.Float64("rps", 1.0, "maximum requests per second")
	maxRetries := flag.Int("max-retries", 6, "retries per request on 429/5xx/network errors")
	output := flag.String("output", "obstgarten.warc.gz", "WARC output file (appended to on resume)")
	maxURLs := flag.Int("max-urls", 50000, "safety cap on the number of URLs to fetch")
	ua := flag.String("user-agent", software+" (polite archiving bot; 1 req/s)", "User-Agent header")
	flag.Parse()

	base := strings.TrimSuffix(strings.TrimSuffix(*output, ".gz"), ".warc")
	log.SetFlags(log.Ldate | log.Ltime)
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	c := &crawler{
		client:  polite.New(*rps, *maxRetries, *ua),
		maxURLs: *maxURLs,
		base:    base,
		queued:  map[string]bool{},
		done:    map[string]bool{},
	}
	if err := c.open(*output, base+".done"); err != nil {
		log.Fatal(err)
	}
	defer c.close()

	err := c.run(ctx)
	switch {
	case ctx.Err() != nil:
		log.Printf("Abgebrochen. Erneuter Start setzt fort.")
	case err != nil:
		log.Fatal(err)
	}
}

type crawler struct {
	client  *polite.Client
	robots  *polite.Robots
	warc    *warc.Writer
	state   *os.File
	maxURLs int
	base    string // output path without .warc.gz; TSV lists are <base>-<table>.tsv

	queue  []string
	queued map[string]bool
	done   map[string]bool
	nOK    int
}

// State file lines: "q <url>" (queued) and "d <url>" (done).
func (c *crawler) open(output, stateFile string) error {
	if f, err := os.Open(stateFile); err == nil {
		sc := bufio.NewScanner(f)
		sc.Buffer(make([]byte, 1<<20), 1<<20)
		for sc.Scan() {
			kind, u, ok := strings.Cut(sc.Text(), " ")
			if !ok {
				continue
			}
			switch kind {
			case "q":
				if !c.queued[u] {
					c.queued[u] = true
					c.queue = append(c.queue, u)
				}
			case "d":
				c.done[u] = true
			}
		}
		f.Close()
		log.Printf("Fortsetzung: %d URLs bekannt, %d erledigt", len(c.queued), len(c.done))
	} else if !errors.Is(err, os.ErrNotExist) {
		return err
	}

	var err error
	if c.state, err = os.OpenFile(stateFile, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o644); err != nil {
		return err
	}
	f, err := os.OpenFile(output, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o644)
	if err != nil {
		return err
	}
	if c.warc, err = warc.NewWriter(f); err != nil {
		return err
	}
	host, _ := os.Hostname()
	return c.warc.WriteWarcInfo(warc.WarcInfoData{Filename: output, Software: software, Hostname: host})
}

func (c *crawler) close() {
	if c.warc != nil {
		c.warc.Close()
	}
	if c.state != nil {
		c.state.Close()
	}
}

func (c *crawler) run(ctx context.Context) error {
	c.robots = c.client.FetchRobots(ctx, baseURL)
	start := time.Now()

	for _, t := range tables {
		tsvPath := c.base + "-" + t.tsvName + ".tsv"
		if _, err := os.Stat(tsvPath); !errors.Is(err, os.ErrNotExist) {
			log.Printf("%s existiert, %s wird nicht erneut erfasst", tsvPath, t.name)
			continue
		}
		if err := c.enumerate(ctx, t, tsvPath); err != nil {
			return fmt.Errorf("%s: %w", t.name, err)
		}
	}
	c.enqueue(baseURL + "/")

	for len(c.queue) > 0 {
		if err := ctx.Err(); err != nil {
			return err
		}
		u := c.queue[0]
		c.queue = c.queue[1:]
		if c.done[u] {
			continue
		}
		if len(c.done) >= c.maxURLs {
			log.Printf("Obergrenze von %d URLs erreicht, %d noch offen", c.maxURLs, len(c.queue))
			break
		}
		if err := c.fetch(ctx, u); err != nil {
			if ctx.Err() != nil {
				return ctx.Err()
			}
			// Leave it undone so a restart retries it.
			log.Printf("%s: aufgegeben: %v", u, err)
			continue
		}
		c.done[u] = true
		fmt.Fprintf(c.state, "d %s\n", u)
		if len(c.done)%100 == 0 {
			log.Printf("Fortschritt: %d erledigt, %d offen, %d Requests, %s",
				len(c.done), len(c.queue), c.client.Requests, time.Since(start).Round(time.Second))
		}
	}
	log.Printf("Fertig: %d URLs erledigt (%d mit Status < 400), %d Requests in %s",
		len(c.done), c.nOK, c.client.Requests, time.Since(start).Round(time.Second))
	return nil
}

// fetch GETs u, writes it to the WARC and queues the URLs it references.
func (c *crawler) fetch(ctx context.Context, u string) error {
	resp, body, err := c.client.Get(ctx, u)
	if err != nil {
		return err
	}
	if err := c.write(u, resp, body); err != nil {
		return err
	}
	if resp.StatusCode < 400 {
		c.nOK++
	}
	if loc, err := resp.Location(); err == nil {
		c.enqueue(loc.String())
	}
	ct := resp.Header.Get("Content-Type")
	switch {
	case strings.Contains(ct, "text/html"):
		for _, l := range extractLinks(string(body), u) {
			c.enqueue(l)
		}
	case strings.Contains(ct, "text/css"):
		for _, m := range reCSSURL.FindAllStringSubmatch(string(body), -1) {
			if l, ok := resolve(u, m[1]); ok {
				c.enqueue(l)
			}
		}
	}
	return nil
}

func (c *crawler) enqueue(u string) {
	if c.queued[u] || !c.robots.Allowed(u) {
		return
	}
	c.queued[u] = true
	c.queue = append(c.queue, u)
	fmt.Fprintf(c.state, "q %s\n", u)
}

func (c *crawler) write(u string, resp *http.Response, body []byte) error {
	sum := sha1.Sum(body)
	_, err := c.warc.WriteRecord(&sources.Record{
		TargetURI:       u,
		WarcDate:        time.Now().UTC(),
		Source:          "live:" + software,
		StatusCode:      resp.StatusCode,
		ResponseHeaders: resp.Header,
		Body:            body,
		PayloadDigest:   "sha1:" + base32.StdEncoding.EncodeToString(sum[:]),
	})
	return err
}

// ---------------------------------------------------------------------------
// Phase 1: page through the live component tables. Their rows are only
// reachable via the "nextPage" action, not via plain links.

// table describes one paginated live component table.
type table struct {
	name     string   // component name, e.g. "ObstsortenTable"
	page     string   // page that embeds the table
	listKey  string   // componentData field with the rows
	idKey    string   // row field with the unique ID
	tsvName  string   // suffix of the TSV list file
	columns  []string // TSV header after "id\turl"
	urlFor   func(row map[string]any) string
	rowCells func(row map[string]any) []string
	// altSorts are sort actions tried when paging missed rows (paging is
	// unstable when the sort key has ties).
	altSorts []string
}

var tables = []table{
	{
		name: "ObstsortenTable", page: baseURL + "/de/obstsorten-datenbank",
		listKey: "obstsorten_data", idKey: "obstsorte_id", tsvName: "sorten",
		columns: []string{"obstart", "name", "synonyme"},
		urlFor: func(r map[string]any) string {
			return fmt.Sprintf("%s/de/obstsorte/%s/%s", baseURL, str(r, "obstart_slug"), str(r, "obstsorte_slug"))
		},
		rowCells: func(r map[string]any) []string {
			return []string{str(r, "obstart_name_singular"), str(r, "obstsorte_name"), str(r, "obstsorte_synonyme")}
		},
	},
	{
		name: "LiteraturTable", page: baseURL + "/de/literatur",
		listKey: "literatur_data", idKey: "literatur_id", tsvName: "literatur",
		columns: []string{"autor", "datum", "titel"},
		urlFor: func(r map[string]any) string {
			return fmt.Sprintf("%s/de/literatur/%s", baseURL, str(r, "literatur_slug"))
		},
		rowCells: func(r map[string]any) []string {
			return []string{str(r, "literatur_autor"), str(r, "literatur_datum"), str(r, "literatur_titel")}
		},
		altSorts: []string{"sortByTitel", "sortByAutor"},
	},
}

func str(r map[string]any, k string) string {
	if v, ok := r[k]; ok && v != nil {
		return clean(fmt.Sprint(v))
	}
	return ""
}

var reProps = regexp.MustCompile(`data-live-props-value="([^"]*)"`)

// enumerate pages through t, writes its TSV list and queues every row URL.
func (c *crawler) enumerate(ctx context.Context, t table, tsvPath string) error {
	resp, body, err := c.client.Get(ctx, t.page)
	if err != nil {
		return err
	}
	if err := c.write(t.page, resp, body); err != nil {
		return err
	}

	tsv, err := os.Create(tsvPath + ".tmp")
	if err != nil {
		return err
	}
	defer tsv.Close()
	fmt.Fprintln(tsv, "id\turl\t"+strings.Join(t.columns, "\t"))

	seenID := map[string]bool{}
	urlOwner := map[string]string{} // url -> first row ID
	dupRows, collisions, total := 0, 0, 0
	firstProps, err := tableProps(body, t.name)
	if err != nil {
		return err
	}

	// scan pages through the table starting at the rendered page body.
	scan := func(body []byte, label string) error {
		for page := 1; ; page++ {
			props, err := tableProps(body, t.name)
			if err != nil {
				return fmt.Errorf("Seite %d: %w", page, err)
			}
			var data struct {
				ComponentData map[string]json.RawMessage `json:"componentData"`
			}
			if err := json.Unmarshal(props, &data); err != nil {
				return fmt.Errorf("Seite %d: props: %w", page, err)
			}
			var cd struct {
				CountAll int  `json:"count_all"`
				Limit    int  `json:"limit"`
				Next     bool `json:"next"`
			}
			var rows []map[string]any
			raw, _ := json.Marshal(data.ComponentData)
			json.Unmarshal(raw, &cd)
			dec := json.NewDecoder(strings.NewReader(string(data.ComponentData[t.listKey])))
			dec.UseNumber() // keep IDs as written, not as float64
			if err := dec.Decode(&rows); err != nil {
				return fmt.Errorf("Seite %d: %s: %w", page, t.listKey, err)
			}
			total = cd.CountAll

			for _, r := range rows {
				id, u := str(r, t.idKey), t.urlFor(r)
				if seenID[id] {
					dupRows++ // same row on two table pages: unstable paging
					continue
				}
				seenID[id] = true
				if owner, ok := urlOwner[u]; ok {
					collisions++
					log.Printf("  URL-Kollision: %s %s hat dieselbe URL wie %s: %s", t.name, id, owner, u)
				} else {
					urlOwner[u] = id
				}
				fmt.Fprintf(tsv, "%s\t%s\t%s\n", id, u, strings.Join(t.rowCells(r), "\t"))
				c.enqueue(u)
			}
			log.Printf("%s%s Seite %d: %d Eintraege bisher (von %d)", t.name, label, page, len(seenID), total)

			maxPages := 1
			if cd.Limit > 0 {
				maxPages = total/cd.Limit + 2
			}
			if !cd.Next || page > maxPages {
				return nil
			}
			if body, err = c.action(ctx, t, props, "nextPage"); err != nil {
				return fmt.Errorf("Seite %d: %w", page+1, err)
			}
		}
	}

	if err := scan(body, ""); err != nil {
		return err
	}
	for _, sort := range t.altSorts {
		if len(seenID) >= total {
			break
		}
		log.Printf("%s: %d Eintraege fehlen, blaettere erneut mit %s", t.name, total-len(seenID), sort)
		b, err := c.action(ctx, t, firstProps, sort)
		if err != nil {
			return fmt.Errorf("%s: %w", sort, err)
		}
		if err := scan(b, " ("+sort+")"); err != nil {
			return err
		}
	}
	log.Printf("%s: %d IDs (von %d), %d eindeutige URLs, %d URL-Kollisionen, %d doppelte Tabellenzeilen",
		t.name, len(seenID), total, len(urlOwner), collisions, dupRows)
	if len(seenID) < total {
		log.Printf("WARNUNG: %s: %d Eintraege fehlen", t.name, total-len(seenID))
	}
	tsv.Close()
	return os.Rename(tsvPath+".tmp", tsvPath)
}

// action calls a live component action (e.g. "nextPage") and returns the
// re-rendered HTML.
func (c *crawler) action(ctx context.Context, t table, props json.RawMessage, name string) ([]byte, error) {
	payload, err := json.Marshal(map[string]any{"props": props, "updated": map[string]any{}, "args": map[string]any{}})
	if err != nil {
		return nil, err
	}
	action := baseURL + "/de/_components/" + t.name + "/" + name
	form := url.Values{"data": {string(payload)}}.Encode()
	resp, body, err := c.client.Do(ctx, func(ctx context.Context) (*http.Request, error) {
		req, err := http.NewRequestWithContext(ctx, http.MethodPost, action, strings.NewReader(form))
		if err != nil {
			return nil, err
		}
		req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
		req.Header.Set("Accept", "application/vnd.live-component+html")
		req.Header.Set("Origin", baseURL)
		req.Header.Set("Referer", t.page)
		return req, nil
	})
	if err != nil {
		return nil, err
	}
	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("HTTP %d", resp.StatusCode)
	}
	return body, nil
}

func tableProps(page []byte, name string) (json.RawMessage, error) {
	re := regexp.MustCompile(`<section[^>]*data-live-name-value="` + regexp.QuoteMeta(name) + `"[^>]*>`)
	tag := re.Find(page)
	if tag == nil {
		return nil, fmt.Errorf("%s nicht gefunden", name)
	}
	m := reProps.FindSubmatch(tag)
	if m == nil {
		return nil, errors.New("props nicht gefunden")
	}
	return json.RawMessage(html.UnescapeString(string(m[1]))), nil
}

func clean(s string) string { return strings.Join(strings.Fields(s), " ") }

// ---------------------------------------------------------------------------
// Link extraction

var (
	reAttr   = regexp.MustCompile(`(?i)\s(?:href|src|data-url)="([^"]+)"`)
	reSrcset = regexp.MustCompile(`(?i)\ssrcset="([^"]+)"`)
	reCSSURL = regexp.MustCompile(`url\(\s*['"]?([^'")]+)['"]?\s*\)`)
)

func extractLinks(page, pageURL string) []string {
	var raw []string
	for _, m := range reAttr.FindAllStringSubmatch(page, -1) {
		raw = append(raw, m[1])
	}
	for _, m := range reSrcset.FindAllStringSubmatch(page, -1) {
		for _, part := range strings.Split(m[1], ",") {
			if f := strings.Fields(part); len(f) > 0 {
				raw = append(raw, f[0])
			}
		}
	}
	var out []string
	for _, r := range raw {
		if u, ok := resolve(pageURL, r); ok {
			out = append(out, u)
		}
	}
	return out
}

// resolve makes ref absolute; only same-host http(s) URLs outside the live
// component endpoints are kept.
func resolve(pageURL, ref string) (string, bool) {
	ref = html.UnescapeString(strings.TrimSpace(ref))
	if ref == "" || strings.HasPrefix(ref, "data:") || strings.HasPrefix(ref, "#") {
		return "", false
	}
	r, err := url.Parse(ref)
	if err != nil {
		return "", false
	}
	b, err := url.Parse(pageURL)
	if err != nil {
		return "", false
	}
	u := b.ResolveReference(r)
	u.Fragment = ""
	if (u.Scheme != "https" && u.Scheme != "http") || u.Host != "www.obstgarten.biz" {
		return "", false
	}
	if strings.Contains(u.Path, "/_components/") {
		return "", false
	}
	return u.String(), true
}
