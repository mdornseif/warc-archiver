// Package sources defines the shared Record type and Source interface.
package sources

import (
	"context"
	"net/http"
	"time"
)

// Record represents a single archived HTTP response ready to be written as a WARC record.
type Record struct {
	// TargetURI is the ORIGINAL URL (not the archive URL). This is what goes into WARC-Target-URI.
	TargetURI string

	// WarcDate is the datetime of the archived capture.
	WarcDate time.Time

	// Source identifies which source produced this record (for logging/annotation).
	Source string

	// StatusCode is the HTTP status code of the archived response.
	StatusCode int

	// ResponseHeaders are the HTTP response headers.
	ResponseHeaders http.Header

	// Body is the response body.
	Body []byte

	// RawResponse is the raw HTTP response wire bytes, if available (preferred).
	// If set, HTTPResponse and Body are ignored.
	RawResponse []byte

	// HTTPResponse is the parsed http.Response, if available.
	// Used if RawResponse is nil.
	HTTPResponse *http.Response

	// PayloadDigest is a SHA-1 or SHA-256 digest of the payload (for deduplication).
	PayloadDigest string

	// MimeType of the response body.
	MimeType string

	// ExtraHeaders are additional WARC headers written verbatim into the record.
	// Keys should use the WARC-* convention (e.g. "WARC-CC-Archive").
	ExtraHeaders map[string]string

	// Via is the archive URL from which this record was obtained.
	// When set, a WARC metadata record with a "via:" field is written
	// concurrently with the response record.
	Via string
}

// Source is the interface all archive sources must implement.
type Source interface {
	// Fetch discovers and fetches records for the given targets, sending them on out.
	// targets is either a list of URLs (single URL mode) or a list of domains.
	Fetch(ctx context.Context, targets []string, out chan<- *Record) error
}

// Options are passed to every source at construction time.
type Options struct {
	Workers  int
	From     time.Time
	To       time.Time
	IsDomain bool
	IsPrefix bool // archive all URLs under a URL prefix (e.g. https://example.com/section/)
	Verbose  bool
	ErrorLog *ErrorLog // may be nil; all HTTP errors are written here when set
	StatsDB  *StatsDB  // may be nil; per-source success/error rates are recorded here when set
}
