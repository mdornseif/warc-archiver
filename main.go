package main

import (
	"flag"
	"fmt"
	"log"
	"os"
	"strings"
	"time"

	"github.com/user/warc-archiver/archiver"
)

// defaultOutputName generates a timestamped filename from the target (URL or domain).
func defaultOutputName(target string) string {
	slug := sanitizeSlug(target)
	ts := time.Now().UTC().Format("20060102T150405Z")
	hostname, _ := os.Hostname()
	hostname = sanitizeSlug(hostname)
	return fmt.Sprintf("%s-%s-%s.warc.gz", slug, ts, hostname)
}

// sanitizeSlug makes a string safe to use as a filename component.
func sanitizeSlug(s string) string {
	s = strings.TrimPrefix(s, "https://")
	s = strings.TrimPrefix(s, "http://")
	var b strings.Builder
	for _, r := range s {
		if (r >= 'a' && r <= 'z') || (r >= 'A' && r <= 'Z') || (r >= '0' && r <= '9') || r == '-' {
			b.WriteRune(r)
		} else {
			b.WriteRune('-')
		}
	}
	result := strings.Trim(b.String(), "-")
	// collapse consecutive hyphens
	for strings.Contains(result, "--") {
		result = strings.ReplaceAll(result, "--", "-")
	}
	if len(result) > 60 {
		result = result[:60]
	}
	return result
}

func main() {
	var (
		urlFlag     = flag.String("url", "", "Single URL to archive")
		domainFlag  = flag.String("domain", "", "Domain to archive (e.g. example.com)")
		prefixFlag  = flag.String("prefix", "", "Archive all URLs under a URL prefix (e.g. https://example.com/section/)")
		outputFlag  = flag.String("output", "", "Output WARC file path (default: {target}-{timestamp}-{hostname}.warc.gz)")
		workersFlag = flag.Int("workers", 5, "Number of parallel workers per source")
		fromFlag    = flag.String("from", "", "From datetime (RFC3339, e.g. 2020-01-01T00:00:00Z)")
		toFlag      = flag.String("to", "", "To datetime (RFC3339)")
		sourcesFlag = flag.String("sources", "all", "Comma-separated sources: commoncrawl,memento,live (or 'all')")
		verboseFlag = flag.Bool("verbose", false, "Verbose logging")
	)
	flag.Parse()

	if *urlFlag == "" && *domainFlag == "" && *prefixFlag == "" {
		fmt.Fprintf(os.Stderr, "Usage:\n")
		fmt.Fprintf(os.Stderr, "  warc-archiver -url https://example.com -output out.warc.gz\n")
		fmt.Fprintf(os.Stderr, "  warc-archiver -domain example.com -output out.warc.gz\n")
		fmt.Fprintf(os.Stderr, "  warc-archiver -prefix https://example.com/section/ -output out.warc.gz\n\n")
		flag.PrintDefaults()
		os.Exit(1)
	}

	// Parse time range
	var fromTime, toTime time.Time
	var err error
	if *fromFlag != "" {
		fromTime, err = time.Parse(time.RFC3339, *fromFlag)
		if err != nil {
			log.Fatalf("Invalid -from datetime: %v", err)
		}
	}
	if *toFlag != "" {
		toTime, err = time.Parse(time.RFC3339, *toFlag)
		if err != nil {
			log.Fatalf("Invalid -to datetime: %v", err)
		}
	}

	// Parse sources
	enabledSources := parseSources(*sourcesFlag)

	// Derive default output filename if not specified
	outputFile := *outputFlag
	if outputFile == "" {
		target := *urlFlag
		if target == "" {
			target = *domainFlag
		}
		if target == "" {
			target = *prefixFlag
		}
		outputFile = defaultOutputName(target)
	}

	cfg := archiver.Config{
		OutputFile:     outputFile,
		Workers:        *workersFlag,
		From:           fromTime,
		To:             toTime,
		EnabledSources: enabledSources,
		Verbose:        *verboseFlag,
	}

	a, err := archiver.New(cfg)
	if err != nil {
		log.Fatalf("Failed to create archiver: %v", err)
	}
	defer a.Close()

	if *prefixFlag != "" {
		log.Printf("Archiving URL prefix: %s", *prefixFlag)
		if err := a.ArchivePrefix(*prefixFlag); err != nil {
			log.Fatalf("Archive failed: %v", err)
		}
	} else if *urlFlag != "" {
		log.Printf("Archiving single URL: %s", *urlFlag)
		if err := a.ArchiveURL(*urlFlag); err != nil {
			log.Fatalf("Archive failed: %v", err)
		}
	} else {
		log.Printf("Archiving domain: %s", *domainFlag)
		if err := a.ArchiveDomain(*domainFlag); err != nil {
			log.Fatalf("Archive failed: %v", err)
		}
	}

	stats := a.Stats()
	fmt.Printf("\n=== Archive Complete ===\n")
	fmt.Printf("URLs processed:     %d\n", stats.URLsProcessed)
	fmt.Printf("Pages archived:     %d\n", stats.RecordsWritten)
	fmt.Printf("Bytes written:      %s\n", humanBytes(stats.BytesWritten))
	fmt.Printf("Duplicates skipped: %d\n", stats.Duplicates)
	fmt.Printf("Errors:             %d\n", stats.Errors)
	fmt.Printf("Output:             %s\n", outputFile)
}

func parseSources(s string) map[string]bool {
	result := make(map[string]bool)
	if s == "all" {
		result["commoncrawl"] = true
		result["memento"] = true
		result["live"] = true
		return result
	}
	for _, src := range strings.Split(s, ",") {
		result[strings.TrimSpace(src)] = true
	}
	return result
}

func humanBytes(b int64) string {
	const unit = 1024
	if b < unit {
		return fmt.Sprintf("%d B", b)
	}
	div, exp := int64(unit), 0
	for n := b / unit; n >= unit; n /= unit {
		div *= unit
		exp++
	}
	return fmt.Sprintf("%.1f %cB", float64(b)/float64(div), "KMGTPE"[exp])
}
