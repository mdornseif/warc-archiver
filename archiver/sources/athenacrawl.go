package sources

import (
	"compress/gzip"
	"context"
	"fmt"
	"io"
	"log"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	awsconfig "github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/service/athena"
	athenatypes "github.com/aws/aws-sdk-go-v2/service/athena/types"
)

// athenaCCTable is the Common Crawl columnar index table.
const athenaCCTable = "ccindex"

// Athena TIMESTAMP values come back in this format.
const athenaTimestampFormat = "2006-01-02 15:04:05.999"

// AthenaCCConfig holds settings specific to the Athena-backed CC source.
type AthenaCCConfig struct {
	// S3OutputLocation is the S3 URI where Athena writes query results.
	// Required. Example: "s3://my-bucket/athena-results/"
	S3OutputLocation string

	// AWSRegion is the AWS region for Athena. Defaults to "us-east-1",
	// which is where the CC public dataset lives.
	AWSRegion string

	// Database is the Athena database name. Defaults to "ccindex".
	Database string

	// AWSProfile is the named AWS credentials profile to use (e.g. "athena-cc").
	// Leave empty to use the default credential chain (env vars, default profile, IAM role).
	AWSProfile string

	// Crawls lists the CC crawl IDs to query.
	// Defaults to [ccDefaultIndex] if empty.
	// Example: ["CC-MAIN-2024-10", "CC-MAIN-2023-50"]
	Crawls []string
}

// AthenaCC discovers WARC record locations by querying the Common Crawl
// columnar index through Amazon Athena, then downloads the records via
// HTTP Range requests — the same mechanism as the CDX-based source.
//
// Prerequisites:
//   - AWS credentials available (env vars, ~/.aws/credentials, or IAM role)
//   - The ccindex Glue/Athena table set up per https://commoncrawl.org/the-data/get-started/#athena-jupyter
//   - An S3 bucket for Athena output results
type AthenaCC struct {
	opts         Options
	client       *HTTPClient
	cfg          AthenaCCConfig
	athenaClient *athena.Client
	logger       *log.Logger
}

// NewAthenaCC creates an AthenaCC source. Returns an error if AWS credentials
// cannot be loaded or if S3OutputLocation is missing.
func NewAthenaCC(opts Options, cfg AthenaCCConfig) (*AthenaCC, error) {
	if cfg.S3OutputLocation == "" {
		return nil, fmt.Errorf("athenacrawl: S3OutputLocation is required (e.g. s3://my-bucket/athena-results/)")
	}
	if cfg.AWSRegion == "" {
		cfg.AWSRegion = "us-east-1"
	}
	if cfg.Database == "" {
		cfg.Database = athenaCCTable
	}
	if len(cfg.Crawls) == 0 {
		cfg.Crawls = []string{ccDefaultIndex}
	}

	awsOpts := []func(*awsconfig.LoadOptions) error{
		awsconfig.WithRegion(cfg.AWSRegion),
	}
	if cfg.AWSProfile != "" {
		awsOpts = append(awsOpts, awsconfig.WithSharedConfigProfile(cfg.AWSProfile))
	}
	awsCfg, err := awsconfig.LoadDefaultConfig(context.Background(), awsOpts...)
	if err != nil {
		return nil, fmt.Errorf("athenacrawl: load AWS config: %w", err)
	}

	return &AthenaCC{
		opts:         opts,
		client:       NewHTTPClient(2, 5).WithErrorLog("athenacrawl", opts.ErrorLog).WithStatsDB(opts.StatsDB),
		cfg:          cfg,
		athenaClient: athena.NewFromConfig(awsCfg),
		logger:       log.Default(),
	}, nil
}

// WithCrawls sets the list of CC crawl IDs to query.
func (a *AthenaCC) WithCrawls(ids []string) *AthenaCC {
	a.cfg.Crawls = ids
	return a
}

// Fetch implements Source. It runs one Athena query per (target, crawl) pair
// and downloads the matching WARC records.
func (a *AthenaCC) Fetch(ctx context.Context, targets []string, out chan<- *Record) error {
	type job struct {
		crawlID string
		target  string
	}

	// Sort crawl IDs ascending (oldest first). CC-MAIN-YYYY-WW sorts correctly
	// alphabetically, so a plain sort gives chronological order.
	crawls := make([]string, len(a.cfg.Crawls))
	copy(crawls, a.cfg.Crawls)
	sort.Strings(crawls)

	jobs := make(chan job, len(targets)*len(crawls))
	for _, t := range targets {
		for _, c := range crawls {
			jobs <- job{crawlID: c, target: t}
		}
	}
	close(jobs)

	var wg sync.WaitGroup
	for w := 0; w < a.opts.Workers; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := range jobs {
				if ctx.Err() != nil {
					return
				}
				if err := a.runQuery(ctx, j.crawlID, j.target, out); err != nil && ctx.Err() == nil {
					a.logger.Printf("[athenacrawl] query error for %q in %s: %v", j.target, j.crawlID, err)
				}
			}
		}()
	}
	wg.Wait()
	return nil
}

// runQuery executes a single Athena query, waits for it, then fetches results.
func (a *AthenaCC) runQuery(ctx context.Context, crawlID, target string, out chan<- *Record) error {
	query := a.buildQuery(crawlID, target)
	if a.opts.Verbose {
		a.logger.Printf("[athenacrawl] submitting query for %q in %s:\n%s", target, crawlID, query)
	} else {
		a.logger.Printf("[athenacrawl] querying %s for %q", crawlID, target)
	}

	startOut, err := a.athenaClient.StartQueryExecution(ctx, &athena.StartQueryExecutionInput{
		QueryString: aws.String(query),
		QueryExecutionContext: &athenatypes.QueryExecutionContext{
			Database: aws.String(a.cfg.Database),
		},
		ResultConfiguration: &athenatypes.ResultConfiguration{
			OutputLocation: aws.String(a.cfg.S3OutputLocation),
		},
	})
	if err != nil {
		return fmt.Errorf("StartQueryExecution: %w", err)
	}
	execID := aws.ToString(startOut.QueryExecutionId)
	a.logger.Printf("[athenacrawl] query execution ID: %s", execID)

	if err := a.pollQuery(ctx, execID); err != nil {
		return err
	}

	n, err := a.fetchResults(ctx, crawlID, execID, out)
	if err != nil {
		return err
	}
	a.logger.Printf("[athenacrawl] %s for %q: downloaded %d WARC records", crawlID, target, n)
	return nil
}

// pollQuery blocks until the Athena query reaches a terminal state.
// It uses exponential backoff from 2 s up to 30 s between polls.
func (a *AthenaCC) pollQuery(ctx context.Context, execID string) error {
	delay := 2 * time.Second
	const maxDelay = 30 * time.Second

	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(delay):
		}

		out, err := a.athenaClient.GetQueryExecution(ctx, &athena.GetQueryExecutionInput{
			QueryExecutionId: aws.String(execID),
		})
		if err != nil {
			return fmt.Errorf("GetQueryExecution: %w", err)
		}

		status := out.QueryExecution.Status
		switch status.State {
		case athenatypes.QueryExecutionStateSucceeded:
			if a.opts.Verbose {
				if s := out.QueryExecution.Statistics; s != nil {
					a.logger.Printf("[athenacrawl] query %s succeeded: %.2f MB scanned, %d ms total",
						execID,
						float64(aws.ToInt64(s.DataScannedInBytes))/1e6,
						aws.ToInt64(s.TotalExecutionTimeInMillis))
				}
			}
			return nil
		case athenatypes.QueryExecutionStateFailed:
			reason := aws.ToString(status.StateChangeReason)
			return fmt.Errorf("query %s failed: %s", execID, reason)
		case athenatypes.QueryExecutionStateCancelled:
			return fmt.Errorf("query %s was cancelled", execID)
		default:
			if a.opts.Verbose {
				a.logger.Printf("[athenacrawl] query %s state: %s (retrying in %s)", execID, status.State, delay)
			}
		}

		delay *= 2
		if delay > maxDelay {
			delay = maxDelay
		}
	}
}

// fetchResults pages through Athena query results and downloads each WARC block.
// Returns the number of records successfully downloaded.
func (a *AthenaCC) fetchResults(ctx context.Context, crawlID, execID string, out chan<- *Record) (int, error) {
	var nextToken *string
	colIdx := map[string]int{}
	firstPage := true
	downloaded := 0

	for {
		page, err := a.athenaClient.GetQueryResults(ctx, &athena.GetQueryResultsInput{
			QueryExecutionId: aws.String(execID),
			NextToken:        nextToken,
		})
		if err != nil {
			return downloaded, fmt.Errorf("GetQueryResults: %w", err)
		}

		rows := page.ResultSet.Rows
		startIdx := 0

		if firstPage {
			if len(rows) == 0 {
				return downloaded, nil // no results
			}
			// Row 0 on the first page is always the column-name header.
			for i, d := range rows[0].Data {
				colIdx[aws.ToString(d.VarCharValue)] = i
			}
			startIdx = 1
			firstPage = false

			for _, required := range []string{"url", "warc_filename", "warc_record_offset", "warc_record_length"} {
				if _, ok := colIdx[required]; !ok {
					return 0, fmt.Errorf("athena result set is missing required column %q", required)
				}
			}
		}

		for _, row := range rows[startIdx:] {
			if ctx.Err() != nil {
				return downloaded, ctx.Err()
			}

			get := func(col string) string {
				idx, ok := colIdx[col]
				if !ok || idx >= len(row.Data) {
					return ""
				}
				return aws.ToString(row.Data[idx].VarCharValue)
			}

			rawURL := get("url")
			warcFile := get("warc_filename")
			offsetStr := get("warc_record_offset")
			lengthStr := get("warc_record_length")
			fetchTimeStr := get("fetch_time")
			mimeType := get("content_mime_detected")

			if rawURL == "" || warcFile == "" {
				continue
			}

			offset, err := strconv.ParseInt(offsetStr, 10, 64)
			if err != nil {
				a.logger.Printf("[athenacrawl] skip %s: bad offset %q", rawURL, offsetStr)
				continue
			}
			length, err := strconv.ParseInt(lengthStr, 10, 64)
			if err != nil {
				a.logger.Printf("[athenacrawl] skip %s: bad length %q", rawURL, lengthStr)
				continue
			}

			fetchTime := parseAthenaTimestamp(fetchTimeStr)

			if a.opts.Verbose {
				a.logger.Printf("[athenacrawl]   %s  mime=%s  warc=%s +%d/%d",
					rawURL, mimeType, warcFile, offset, length)
			}

			rec, err := a.downloadWARCBlock(ctx, crawlID, rawURL, warcFile, offset, length, fetchTime, mimeType)
			if err != nil {
				a.logger.Printf("[athenacrawl] download error for %s: %v", rawURL, err)
				continue
			}
			if rec != nil {
				downloaded++
				select {
				case out <- rec:
				case <-ctx.Done():
					return downloaded, ctx.Err()
				}
			}
		}

		if page.NextToken == nil {
			break
		}
		nextToken = page.NextToken
	}
	return downloaded, nil
}

// downloadWARCBlock fetches one WARC record via HTTP Range request and returns
// a Record ready to write. Reuses the gzip + extractHTTPBlock logic from the
// CDX-based CommonCrawl source.
func (a *AthenaCC) downloadWARCBlock(
	ctx context.Context,
	crawlID, rawURL, warcFile string,
	offset, length int64,
	fetchTime time.Time,
	mimeType string,
) (*Record, error) {
	warcURL := ccS3Base + warcFile

	resp, err := a.client.GetRange(ctx, warcURL, offset, length)
	if err != nil {
		return nil, fmt.Errorf("range request to %s: %w", warcURL, err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != 206 && resp.StatusCode != 200 {
		return nil, fmt.Errorf("range request returned HTTP %d for %s", resp.StatusCode, warcURL)
	}

	gz, err := gzip.NewReader(resp.Body)
	if err != nil {
		return nil, fmt.Errorf("gzip open: %w", err)
	}
	defer gz.Close()

	raw, err := io.ReadAll(io.LimitReader(gz, 50*1024*1024))
	if err != nil {
		return nil, fmt.Errorf("reading gzip body: %w", err)
	}

	httpBlock := extractHTTPBlock(raw)
	if len(httpBlock) == 0 {
		return nil, fmt.Errorf("empty HTTP block in WARC for %s", rawURL)
	}

	if fetchTime.IsZero() {
		fetchTime = time.Now().UTC()
	}

	return &Record{
		TargetURI:   rawURL,
		WarcDate:    fetchTime,
		Source:      "athenacrawl:" + crawlID,
		RawResponse: httpBlock,
		MimeType:    mimeType,
		Via:         warcURL,
		ExtraHeaders: map[string]string{
			"WARC-CC-Archive":     crawlID,
			"WARC-CC-WARC-File":   warcFile,
			"WARC-CC-WARC-Offset": strconv.FormatInt(offset, 10),
			"WARC-CC-WARC-Length": strconv.FormatInt(length, 10),
		},
	}, nil
}

// buildQuery builds an Athena SQL query to locate WARC records in the CC index.
//
// The generated SQL looks like:
//
//	SELECT url, warc_filename, warc_record_offset, warc_record_length, fetch_time, content_mime_detected
//	FROM "ccindex"."ccindex"
//	WHERE crawl = 'CC-MAIN-2024-10'
//	  AND subset = 'warc'
//	  AND url_host_registered_domain = 'example.com'   -- domain mode
//	  AND fetch_time >= TIMESTAMP '2020-01-01 00:00:00' -- optional
func (a *AthenaCC) buildQuery(crawlID, target string) string {
	var targetFilter string
	if a.opts.IsDomain {
		targetFilter = fmt.Sprintf("url_host_registered_domain = '%s'", escapeSQLString(target))
	} else {
		targetFilter = fmt.Sprintf("url = '%s'", escapeSQLString(target))
	}

	conditions := []string{
		fmt.Sprintf("crawl = '%s'", escapeSQLString(crawlID)),
		"subset = 'warc'",
		targetFilter,
	}

	if !a.opts.From.IsZero() {
		conditions = append(conditions, fmt.Sprintf(
			"fetch_time >= TIMESTAMP '%s'", a.opts.From.UTC().Format("2006-01-02 15:04:05")))
	}
	if !a.opts.To.IsZero() {
		conditions = append(conditions, fmt.Sprintf(
			"fetch_time <= TIMESTAMP '%s'", a.opts.To.UTC().Format("2006-01-02 15:04:05")))
	}

	return fmt.Sprintf(
		"SELECT url, warc_filename, warc_record_offset, warc_record_length, fetch_time, content_mime_detected\n"+
			"FROM \"%s\".\"%s\"\n"+
			"WHERE %s",
		a.cfg.Database, athenaCCTable,
		strings.Join(conditions, "\n  AND "),
	)
}

// escapeSQLString escapes single quotes using standard SQL doubling ('').
// Used to prevent SQL injection when embedding user-supplied strings.
func escapeSQLString(s string) string {
	return strings.ReplaceAll(s, "'", "''")
}

// parseAthenaTimestamp parses an Athena TIMESTAMP string.
// Athena returns timestamps as "2020-04-11 14:06:12.000" or "2020-04-11 14:06:12".
func parseAthenaTimestamp(s string) time.Time {
	if s == "" {
		return time.Time{}
	}
	for _, layout := range []string{
		"2006-01-02 15:04:05.999",
		"2006-01-02 15:04:05",
		"2006-01-02T15:04:05Z",
	} {
		if t, err := time.Parse(layout, s); err == nil {
			return t.UTC()
		}
	}
	return time.Time{}
}
