// Package archiver orchestrates fetching from multiple sources and writing WARC files.
package archiver

import (
	"context"
	"fmt"
	"log"
	"net"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/user/warc-archiver/archiver/sources"
	"github.com/user/warc-archiver/archiver/warc"
)

// Config holds all configuration for the archiver.
type Config struct {
	OutputFile     string
	Workers        int
	From           time.Time
	To             time.Time
	EnabledSources map[string]bool
	Verbose        bool
}

// Stats holds runtime statistics.
type Stats struct {
	URLsProcessed  int64
	RecordsWritten int64
	BytesWritten   int64
	Duplicates     int64
	Errors         int64
}

// Archiver orchestrates all sources and the WARC writer.
type Archiver struct {
	cfg       Config
	writer    *warc.Writer
	finalPath string // cfg.OutputFile; the .open file is renamed here on Close
	dedup     *Deduplicator
	stats     Stats
	logger    *log.Logger
	errLog    *sources.ErrorLog
	statsDB   *sources.StatsDB
}

// New creates a new Archiver, opening the output WARC file.
// Returns an error if the output file already exists (will not overwrite).
// An HTTP error log is created alongside the WARC file (same name, .errors.jsonl extension).
func New(cfg Config) (*Archiver, error) {
	openPath := cfg.OutputFile + ".open"
	f, err := os.OpenFile(openPath, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0644)
	if err != nil {
		if os.IsExist(err) {
			return nil, fmt.Errorf("output file already exists: %s (will not overwrite)", cfg.OutputFile)
		}
		return nil, err
	}

	w, err := warc.NewWriter(f)
	if err != nil {
		f.Close()
		os.Remove(openPath)
		return nil, err
	}

	if err := w.WriteWarcInfo(warc.WarcInfoData{
		Filename: filepath.Base(cfg.OutputFile),
		Software: "warc-archiver/1.0",
		Hostname: localHostname(),
		IP:       localIP(),
	}); err != nil {
		w.Close()
		os.Remove(openPath)
		return nil, fmt.Errorf("writing warcinfo record: %w", err)
	}

	logger := log.New(os.Stderr, "[archiver] ", log.LstdFlags)

	// Create the HTTP error log next to the WARC file.
	errLogPath := strings.TrimSuffix(cfg.OutputFile, ".warc.gz") + ".errors.jsonl"
	errLog, err := sources.NewErrorLog(errLogPath)
	if err != nil {
		logger.Printf("warning: cannot open error log %s: %v (HTTP errors will not be persisted)", errLogPath, err)
	} else {
		logger.Printf("HTTP error log: %s", errLogPath)
	}

	// Create the SQLite stats database next to the WARC file.
	statsDBPath := strings.TrimSuffix(cfg.OutputFile, ".warc.gz") + ".stats.db"
	statsDB, err := sources.NewStatsDB(statsDBPath)
	if err != nil {
		logger.Printf("warning: cannot open stats DB %s: %v (per-source stats will not be recorded)", statsDBPath, err)
	} else {
		logger.Printf("stats DB: %s", statsDBPath)
	}

	return &Archiver{
		cfg:       cfg,
		writer:    w,
		finalPath: cfg.OutputFile,
		dedup:     NewDeduplicator(),
		logger:    logger,
		errLog:    errLog,
		statsDB:   statsDB,
	}, nil
}

// Close finalises the WARC file, error log, and stats DB.
// If no response records were written the WARC .open file is removed instead of
// renamed, and any empty side files (error log, stats DB) are also removed.
func (a *Archiver) Close() error {
	errLogHasRecords := a.errLog.HasRecords()
	statsHasRecords := a.statsDB.HasRecords()

	a.errLog.Close()
	a.statsDB.Close()

	if err := a.writer.Close(); err != nil {
		return err
	}

	if atomic.LoadInt64(&a.stats.RecordsWritten) == 0 {
		os.Remove(a.finalPath + ".open")
		os.Remove(a.errLog.Path())
		os.Remove(a.statsDB.Path())
		return nil
	}

	if !errLogHasRecords {
		os.Remove(a.errLog.Path())
	}
	if !statsHasRecords {
		os.Remove(a.statsDB.Path())
	}

	return os.Rename(a.finalPath+".open", a.finalPath)
}

// Stats returns a snapshot of the current statistics.
func (a *Archiver) Stats() Stats {
	return Stats{
		URLsProcessed:  atomic.LoadInt64(&a.stats.URLsProcessed),
		RecordsWritten: atomic.LoadInt64(&a.stats.RecordsWritten),
		BytesWritten:   atomic.LoadInt64(&a.stats.BytesWritten),
		Duplicates:     atomic.LoadInt64(&a.stats.Duplicates),
		Errors:         atomic.LoadInt64(&a.stats.Errors),
	}
}

// ArchiveURL archives a single URL from all enabled sources.
func (a *Archiver) ArchiveURL(rawURL string) error {
	records := make(chan *sources.Record, 256)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	var wg sync.WaitGroup
	a.startSources(ctx, &wg, []string{rawURL}, false, false, records)

	go func() {
		wg.Wait()
		close(records)
	}()

	return a.consumeRecords(records)
}

// ArchiveDomain archives all known URLs for a domain from all enabled sources.
func (a *Archiver) ArchiveDomain(domain string) error {
	records := make(chan *sources.Record, 256)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	var wg sync.WaitGroup
	a.startSources(ctx, &wg, []string{domain}, true, false, records)

	go func() {
		wg.Wait()
		close(records)
	}()

	return a.consumeRecords(records)
}

// ArchivePrefix archives all URLs under the given URL prefix from all enabled sources.
func (a *Archiver) ArchivePrefix(prefixURL string) error {
	records := make(chan *sources.Record, 256)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	var wg sync.WaitGroup
	a.startSources(ctx, &wg, []string{prefixURL}, false, true, records)

	go func() {
		wg.Wait()
		close(records)
	}()

	return a.consumeRecords(records)
}

// startSources launches all enabled source goroutines.
// Memento and Live run concurrently first; Common Crawl starts only after both finish
// so it can benefit from deduplication against already-written records.
func (a *Archiver) startSources(ctx context.Context, wg *sync.WaitGroup, targets []string, isDomain, isPrefix bool, out chan<- *sources.Record) {
	opts := sources.Options{
		Workers:  a.cfg.Workers,
		From:     a.cfg.From,
		To:       a.cfg.To,
		IsDomain: isDomain,
		IsPrefix: isPrefix,
		Verbose:  a.cfg.Verbose,
		ErrorLog: a.errLog,
		StatsDB:  a.statsDB,
	}

	// firstPhase tracks non-CC sources so Common Crawl can wait for them.
	var firstPhase sync.WaitGroup

	if a.cfg.EnabledSources["memento"] {
		wg.Add(1)
		firstPhase.Add(1)
		go func() {
			defer wg.Done()
			defer firstPhase.Done()
			src := sources.NewMemento(opts)
			if err := src.Fetch(ctx, targets, out); err != nil && ctx.Err() == nil {
				a.logger.Printf("Memento error: %v", err)
			}
		}()
	}

	if a.cfg.EnabledSources["live"] {
		wg.Add(1)
		firstPhase.Add(1)
		go func() {
			defer wg.Done()
			defer firstPhase.Done()
			src := sources.NewLiveCrawler(opts)
			if err := src.Fetch(ctx, targets, out); err != nil && ctx.Err() == nil {
				a.logger.Printf("LiveCrawler error: %v", err)
			}
		}()
	}

	if a.cfg.EnabledSources["commoncrawl"] {
		wg.Add(1)
		go func() {
			defer wg.Done()
			firstPhase.Wait() // run after all other sources complete
			if ctx.Err() != nil {
				return
			}
			a.logger.Printf("first-phase sources done; starting CommonCrawl")
			src := sources.NewCommonCrawl(opts)
			if err := src.Fetch(ctx, targets, out); err != nil && ctx.Err() == nil {
				a.logger.Printf("CommonCrawl error: %v", err)
			}
		}()
	}
}

// consumeRecords reads from the records channel, deduplicates, and writes WARC records.
func (a *Archiver) consumeRecords(records <-chan *sources.Record) error {
	for rec := range records {
		atomic.AddInt64(&a.stats.URLsProcessed, 1)

		// Deduplicate by (URL, digest)
		key := deduplicationKey(rec)
		if a.dedup.Seen(key) {
			atomic.AddInt64(&a.stats.Duplicates, 1)
			if a.cfg.Verbose {
				a.logger.Printf("duplicate: %s [%s]", rec.TargetURI, rec.Source)
			}
			continue
		}

		n, err := a.writer.WriteRecord(rec)
		if err != nil {
			atomic.AddInt64(&a.stats.Errors, 1)
			a.logger.Printf("write error for %s: %v", rec.TargetURI, err)
			continue
		}

		atomic.AddInt64(&a.stats.RecordsWritten, 1)
		atomic.AddInt64(&a.stats.BytesWritten, int64(n))

		if a.cfg.Verbose {
			a.logger.Printf("wrote [%s] %s (%s)", rec.Source, rec.TargetURI, rec.WarcDate.Format(time.RFC3339))
		}
	}
	return nil
}

func deduplicationKey(r *sources.Record) string {
	// Use URL + content digest as dedup key
	// If no digest available, fall back to URL + date truncated to day
	if r.PayloadDigest != "" {
		return r.TargetURI + "|" + r.PayloadDigest
	}
	return r.TargetURI + "|" + r.WarcDate.Format("2006-01-02")
}

// normaliseURL ensures the URL has a scheme and is valid.
func normaliseURL(raw string) (string, error) {
	if !hasScheme(raw) {
		raw = "https://" + raw
	}
	u, err := url.Parse(raw)
	if err != nil {
		return "", err
	}
	return u.String(), nil
}

func hasScheme(u string) bool {
	return len(u) > 8 && (u[:7] == "http://" || u[:8] == "https://")
}

func localHostname() string {
	h, _ := os.Hostname()
	return h
}

func localIP() string {
	addrs, err := net.InterfaceAddrs()
	if err != nil {
		return ""
	}
	for _, addr := range addrs {
		if ipnet, ok := addr.(*net.IPNet); ok && !ipnet.IP.IsLoopback() {
			if v4 := ipnet.IP.To4(); v4 != nil {
				return v4.String()
			}
		}
	}
	return ""
}


