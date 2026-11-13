// Command obstsortenerhalt-crawl enumerates the Drupal node IDs of
// obstsortenerhalt.de (/node/1, /node/2, ...) and archives every public node
// into a WARC file, together with the node's pager pages (?page=N) and its
// page requisites (images, stylesheets, scripts) on the same host.
//
// Politeness:
//   - all requests go through archiver/polite: strictly sequential, 1 req/s by
//     default, exponential backoff with jitter, Retry-After, robots.txt
//
// Resumable: progress is appended to <output>.done. A restart skips finished
// IDs and URLs and appends to the existing WARC and TSV files.
package main

import (
	"bufio"
	"compress/gzip"
	"context"
	"crypto/rand"
	"crypto/sha1"
	"encoding/base32"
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
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/nlnwa/gowarc"
	"github.com/user/warc-archiver/archiver/polite"
)

const (
	baseURL     = "https://obstsortenerhalt.de"
	titleSuffix = " | Erhalternetzwerk Obstsortenvielfalt"
	software    = "obstsortenerhalt-crawl/1.0"
)

type config struct {
	from, to, tail int
	rps            float64
	maxRetries     int
	output         string
	list           string
	requisites     bool
	nodePages      bool
	recordErrors   bool
	userAgent      string
}

func main() {
	var c config
	flag.IntVar(&c.from, "from", 1, "first node ID")
	flag.IntVar(&c.to, "to", 32000, "last node ID (the scan continues past it while non-404 IDs keep appearing, see -tail)")
	flag.IntVar(&c.tail, "tail", 1000, "keep scanning until this many consecutive IDs after the last non-404 ID were 404")
	flag.Float64Var(&c.rps, "rps", 1.0, "maximum requests per second")
	flag.IntVar(&c.maxRetries, "max-retries", 6, "retries per request on 429/5xx/network errors")
	flag.StringVar(&c.output, "output", "obstsortenerhalt.warc.gz", "WARC output file (appended to on resume)")
	flag.StringVar(&c.list, "list", "", "TSV list of archived nodes (default: <output>.tsv)")
	flag.BoolVar(&c.requisites, "requisites", true, "also archive images, stylesheets and scripts of node pages")
	flag.BoolVar(&c.nodePages, "node-pages", true, "also archive pager pages of a node (?page=N)")
	flag.BoolVar(&c.recordErrors, "record-errors", false, "also store 4xx responses (e.g. 403/404 nodes) in the WARC")
	flag.StringVar(&c.userAgent, "user-agent", software+" (polite archiving bot; 1 req/s)", "User-Agent header")
	flag.Parse()

	base := strings.TrimSuffix(strings.TrimSuffix(c.output, ".gz"), ".warc")
	if c.list == "" {
		c.list = base + ".tsv"
	}
	doneFile := base + ".done"

	log.SetFlags(log.Ldate | log.Ltime)
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	cr, err := newCrawler(c, doneFile)
	if err != nil {
		log.Fatal(err)
	}
	defer cr.close()

	if err := cr.run(ctx); err != nil && !errors.Is(err, context.Canceled) {
		log.Fatal(err)
	}
	if ctx.Err() != nil {
		log.Printf("Abgebrochen. Erneuter Start setzt bei der naechsten offenen ID fort.")
	}
}

// ---------------------------------------------------------------------------
// crawler

type crawler struct {
	cfg    config
	client *polite.Client
	robots *polite.Robots

	warc     *os.File
	tsv      *os.File
	done     *os.File
	doneIDs  map[int]int // id -> status
	doneURLs map[string]bool

	lastFound     int // highest ID that did not answer 404
	nNodes, nURLs int
}

func newCrawler(c config, doneFile string) (*crawler, error) {
	cr := &crawler{
		cfg: c,
		// The polite client does not follow redirects; archive() follows them
		// by hand so that every hop is archived.
		client:   polite.New(c.rps, c.maxRetries, c.userAgent),
		doneIDs:  map[int]int{},
		doneURLs: map[string]bool{},
	}

	if err := cr.loadDone(doneFile); err != nil {
		return nil, err
	}

	var err error
	openAppend := func(p string) (*os.File, error) {
		return os.OpenFile(p, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o644)
	}
	if cr.warc, err = openAppend(c.output); err != nil {
		return nil, err
	}
	if cr.done, err = openAppend(doneFile); err != nil {
		return nil, err
	}
	newTSV := true
	if st, err := os.Stat(c.list); err == nil && st.Size() > 0 {
		newTSV = false
	}
	if cr.tsv, err = openAppend(c.list); err != nil {
		return nil, err
	}
	if newTSV {
		fmt.Fprintln(cr.tsv, "id\turl\ttype\ttitle")
	}
	return cr, cr.writeWarcinfo()
}

func (cr *crawler) close() {
	for _, f := range []*os.File{cr.warc, cr.tsv, cr.done} {
		if f != nil {
			f.Close()
		}
	}
}

// loadDone reads progress lines: "id <n> <status>" and "url <u>".
func (cr *crawler) loadDone(path string) error {
	f, err := os.Open(path)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	} else if err != nil {
		return err
	}
	defer f.Close()
	sc := bufio.NewScanner(f)
	sc.Buffer(make([]byte, 1<<20), 1<<20)
	for sc.Scan() {
		parts := strings.SplitN(sc.Text(), " ", 3)
		switch {
		case len(parts) == 3 && parts[0] == "id":
			id, err1 := strconv.Atoi(parts[1])
			st, err2 := strconv.Atoi(parts[2])
			if err1 == nil && err2 == nil {
				cr.doneIDs[id] = st
				if st != http.StatusNotFound && id > cr.lastFound {
					cr.lastFound = id
				}
			}
		case len(parts) >= 2 && parts[0] == "url":
			cr.doneURLs[strings.Join(parts[1:], " ")] = true
		}
	}
	log.Printf("Fortsetzung: %d IDs und %d URLs bereits erledigt (hoechste gefundene ID %d)",
		len(cr.doneIDs), len(cr.doneURLs), cr.lastFound)
	return sc.Err()
}

func (cr *crawler) run(ctx context.Context) error {
	cr.robots = cr.client.FetchRobots(ctx, baseURL)

	start := time.Now()
	for id := cr.cfg.from; id <= cr.cfg.to || id <= cr.lastFound+cr.cfg.tail; id++ {
		if err := ctx.Err(); err != nil {
			return err
		}
		if _, ok := cr.doneIDs[id]; ok {
			continue
		}
		status, err := cr.processNode(ctx, id)
		if err != nil {
			if ctx.Err() != nil {
				return ctx.Err()
			}
			// Gave up after all retries: leave the ID open so a restart retries it.
			log.Printf("node/%d: aufgegeben: %v", id, err)
			continue
		}
		if status != http.StatusNotFound && id > cr.lastFound {
			cr.lastFound = id
		}
		fmt.Fprintf(cr.done, "id %d %d\n", id, status)
		cr.doneIDs[id] = status

		if id%100 == 0 {
			log.Printf("Fortschritt: ID %d, %d Nodes archiviert, %d Requisiten, %d Requests, %s",
				id, cr.nNodes, cr.nURLs, cr.client.Requests, time.Since(start).Round(time.Second))
		}
	}
	log.Printf("Fertig: %d Nodes, %d weitere URLs, %d Requests in %s. Liste: %s",
		cr.nNodes, cr.nURLs, cr.client.Requests, time.Since(start).Round(time.Second), cr.cfg.list)
	return nil
}

// processNode GETs /node/<id> and archives it if it is public.
func (cr *crawler) processNode(ctx context.Context, id int) (int, error) {
	nodeURL := fmt.Sprintf("%s/node/%d", baseURL, id)
	finalURL, status, body, err := cr.archive(ctx, nodeURL)
	if err != nil {
		return 0, err
	}
	if status != http.StatusOK {
		if status != http.StatusNotFound {
			log.Printf("node/%d: %d", id, status)
		}
		return status, nil
	}
	page := string(body)
	title := extractTitle(page)
	ntype := extractType(page)
	fmt.Fprintf(cr.tsv, "%d\t%s\t%s\t%s\n", id, finalURL, ntype, title)
	cr.nNodes++
	log.Printf("node/%d: %s [%s]", id, title, ntype)

	pages := []string{page}
	if cr.cfg.nodePages {
		pages = append(pages, cr.archivePager(ctx, finalURL, page)...)
	}
	if cr.cfg.requisites {
		for _, p := range pages {
			for _, u := range extractRequisites(p, finalURL) {
				if cr.doneURLs[u] || !cr.robots.Allowed(u) {
					continue
				}
				if _, _, _, err := cr.archive(ctx, u); err != nil {
					if ctx.Err() != nil {
						return 0, ctx.Err()
					}
					log.Printf("  Requisite %s: %v", u, err)
					continue
				}
				cr.markURL(u)
				cr.nURLs++
			}
		}
	}
	return status, nil
}

// archivePager follows ?page=N links that point to the same node and returns
// the bodies of all pager pages it archived.
func (cr *crawler) archivePager(ctx context.Context, nodeURL, first string) []string {
	nodePath := mustParse(nodeURL).Path
	queue := pagerLinks(first, nodeURL, nodePath)
	seen := map[string]bool{}
	var bodies []string
	for len(queue) > 0 {
		u := queue[0]
		queue = queue[1:]
		if seen[u] || cr.doneURLs[u] || !cr.robots.Allowed(u) {
			continue
		}
		seen[u] = true
		_, st, body, err := cr.archive(ctx, u)
		if err == nil && st != http.StatusOK {
			err = fmt.Errorf("HTTP %d", st)
		}
		if err != nil {
			log.Printf("  Seite %s: %v", u, err)
			continue
		}
		cr.markURL(u)
		cr.nURLs++
		bodies = append(bodies, string(body))
		queue = append(queue, pagerLinks(string(body), u, nodePath)...)
	}
	return bodies
}

func (cr *crawler) markURL(u string) {
	cr.doneURLs[u] = true
	fmt.Fprintf(cr.done, "url %s\n", u)
}

// archive GETs u, writes the response (including redirect hops on the same
// host) to the WARC and returns the final URL, status and body. 4xx responses
// are only written when -record-errors is set.
func (cr *crawler) archive(ctx context.Context, u string) (string, int, []byte, error) {
	for hop := 0; hop < 5; hop++ {
		resp, body, err := cr.client.Get(ctx, u)
		if err != nil {
			return u, 0, nil, err
		}
		if resp.StatusCode < 400 || cr.cfg.recordErrors {
			if err := cr.writeResponse(u, resp, body); err != nil {
				return u, 0, nil, err
			}
		}
		if !isRedirect(resp.StatusCode) {
			return u, resp.StatusCode, body, nil
		}
		loc, err := resp.Location()
		if err != nil || loc.Host != mustParse(baseURL).Host {
			return u, resp.StatusCode, body, nil
		}
		u = loc.String()
	}
	return u, 0, nil, fmt.Errorf("zu viele Weiterleitungen")
}

func isRedirect(code int) bool { return code >= 300 && code < 400 && code != 304 }

// ---------------------------------------------------------------------------
// WARC output: one gzip member per record, so the file stays valid after a
// crash and can be appended to on resume.

func (cr *crawler) writeRecord(rb gowarc.WarcRecordBuilder) error {
	rec, _, err := rb.Build()
	if err != nil {
		return err
	}
	defer rec.Close()
	gz := gzip.NewWriter(cr.warc)
	if _, _, err := gowarc.NewMarshaler().Marshal(gz, rec, 0); err != nil {
		return err
	}
	return gz.Close()
}

func (cr *crawler) writeWarcinfo() error {
	rb := gowarc.NewRecordBuilder(gowarc.Warcinfo, gowarc.WithStrictValidation())
	rb.AddWarcHeader(gowarc.WarcDate, time.Now().UTC().Format(time.RFC3339))
	rb.AddWarcHeader(gowarc.WarcRecordID, "<urn:uuid:"+newUUID()+">")
	rb.AddWarcHeader(gowarc.ContentType, "application/warc-fields")
	host, _ := os.Hostname()
	fmt.Fprintf(rb, "format: WARC File Format 1.1\r\nsoftware: %s\r\nhostname: %s\r\n"+
		"description: Enumeration of %s/node/{%d..}\r\nhttp-header-user-agent: %s\r\n",
		software, host, baseURL, cr.cfg.from, cr.cfg.userAgent)
	return cr.writeRecord(rb)
}

func (cr *crawler) writeResponse(u string, resp *http.Response, body []byte) error {
	var hb strings.Builder
	fmt.Fprintf(&hb, "%s %s\r\n", resp.Proto, resp.Status)
	for k, vs := range resp.Header {
		for _, v := range vs {
			fmt.Fprintf(&hb, "%s: %s\r\n", k, v)
		}
	}
	hb.WriteString("\r\n")

	sum := sha1.Sum(body)
	rb := gowarc.NewRecordBuilder(gowarc.Response, gowarc.WithStrictValidation())
	rb.AddWarcHeader(gowarc.WarcTargetURI, u)
	rb.AddWarcHeader(gowarc.WarcDate, time.Now().UTC().Format(time.RFC3339))
	rb.AddWarcHeader(gowarc.WarcRecordID, "<urn:uuid:"+newUUID()+">")
	rb.AddWarcHeader(gowarc.ContentType, "application/http; msgtype=response")
	rb.AddWarcHeader(gowarc.WarcPayloadDigest, "sha1:"+base32.StdEncoding.EncodeToString(sum[:]))
	rb.WriteString(hb.String())
	rb.Write(body)
	return cr.writeRecord(rb)
}

func newUUID() string {
	var b [16]byte
	rand.Read(b[:])
	b[6] = (b[6] & 0x0f) | 0x40
	b[8] = (b[8] & 0x3f) | 0x80
	return fmt.Sprintf("%x-%x-%x-%x-%x", b[0:4], b[4:6], b[6:8], b[8:10], b[10:16])
}

// ---------------------------------------------------------------------------
// HTML extraction

var (
	reTitle = regexp.MustCompile(`(?is)<title>(.*?)</title>`)
	reType  = regexp.MustCompile(`node--type-([a-z0-9_-]+)`)
	reHref  = regexp.MustCompile(`(?i)href="([^"]+)"`)
	reSrc   = regexp.MustCompile(`(?i)<(?:img|script|source)\b[^>]*?\s(?:src|srcset)="([^"]+)"`)
	reLink  = regexp.MustCompile(`(?i)<link\b[^>]*>`)
)

func extractTitle(page string) string {
	m := reTitle.FindStringSubmatch(page)
	if m == nil {
		return ""
	}
	t := strings.Join(strings.Fields(html.UnescapeString(m[1])), " ")
	return strings.TrimSuffix(t, titleSuffix)
}

func extractType(page string) string {
	if m := reType.FindStringSubmatch(page); m != nil {
		return m[1]
	}
	return ""
}

// pagerLinks returns absolute URLs of ?page=N links pointing to nodePath.
func pagerLinks(page, pageURL, nodePath string) []string {
	var out []string
	for _, m := range reHref.FindAllStringSubmatch(page, -1) {
		u, ok := resolve(pageURL, m[1])
		if !ok {
			continue
		}
		pu := mustParse(u)
		if pu.Path == nodePath && pu.Query().Has("page") {
			out = append(out, u)
		}
	}
	return out
}

// extractRequisites returns same-host images, scripts and stylesheets/icons.
func extractRequisites(page, pageURL string) []string {
	var raw []string
	for _, m := range reSrc.FindAllStringSubmatch(page, -1) {
		// srcset: "a.jpg 1x, b.jpg 2x"
		for _, part := range strings.Split(m[1], ",") {
			if f := strings.Fields(part); len(f) > 0 {
				raw = append(raw, f[0])
			}
		}
	}
	for _, tag := range reLink.FindAllString(page, -1) {
		lt := strings.ToLower(tag)
		if !strings.Contains(lt, "stylesheet") && !strings.Contains(lt, "icon") {
			continue
		}
		if m := reHref.FindStringSubmatch(tag); m != nil {
			raw = append(raw, m[1])
		}
	}
	seen := map[string]bool{}
	var out []string
	for _, r := range raw {
		if u, ok := resolve(pageURL, r); ok && !seen[u] {
			seen[u] = true
			out = append(out, u)
		}
	}
	return out
}

// resolve makes ref absolute and keeps it only if it is on the crawled host.
func resolve(pageURL, ref string) (string, bool) {
	ref = html.UnescapeString(strings.TrimSpace(ref))
	if ref == "" || strings.HasPrefix(ref, "data:") {
		return "", false
	}
	r, err := url.Parse(ref)
	if err != nil {
		return "", false
	}
	u := mustParse(pageURL).ResolveReference(r)
	u.Fragment = ""
	if u.Scheme != "https" && u.Scheme != "http" || u.Host != mustParse(baseURL).Host {
		return "", false
	}
	return u.String(), true
}

func mustParse(s string) *url.URL {
	u, err := url.Parse(s)
	if err != nil {
		return &url.URL{}
	}
	return u
}
