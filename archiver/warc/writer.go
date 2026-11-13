// Package warc wraps the gowarc library for writing WARC records.
package warc

import (
	"bytes"
	"compress/gzip"
	"fmt"
	"io"
	"net/http"
	"net/http/httputil"
	"strings"
	"sync"
	"time"

	"github.com/nlnwa/gowarc"
	"github.com/user/warc-archiver/archiver/sources"
)

// Writer is a thread-safe WARC file writer.
type Writer struct {
	mu        sync.Mutex
	marshaler gowarc.Marshaler
	out       io.WriteCloser
}

// WarcInfoData holds the fields written into the opening warcinfo record.
type WarcInfoData struct {
	Filename string // written as WARC-Filename header
	Software string // e.g. "warc-archiver/1.0"
	Hostname string
	IP       string
}

// NewWriter creates a seekable gzip-compressed WARC writer around w: every
// record is compressed as its own gzip member, so readers can seek to a
// record by offset and the file stays valid up to the last complete record.
func NewWriter(w io.WriteCloser) (*Writer, error) {
	return &Writer{
		marshaler: gowarc.NewMarshaler(),
		out:       w,
	}, nil
}

// WriteWarcInfo writes the opening warcinfo record for the file.
// Must be called before any response records.
func (w *Writer) WriteWarcInfo(d WarcInfoData) error {
	w.mu.Lock()
	defer w.mu.Unlock()

	rb := gowarc.NewRecordBuilder(gowarc.Warcinfo, gowarc.WithStrictValidation())
	rb.AddWarcHeader(gowarc.WarcDate, time.Now().UTC().Format(time.RFC3339))
	rb.AddWarcHeader(gowarc.WarcRecordID, fmt.Sprintf("<urn:uuid:%s>", newUUID()))
	rb.AddWarcHeader(gowarc.ContentType, "application/warc-fields")
	if d.Filename != "" {
		rb.AddWarcHeader(gowarc.WarcFilename, d.Filename)
	}

	// Body: application/warc-fields key: value pairs.
	var body strings.Builder
	body.WriteString("format: WARC File Format 1.1\r\n")
	if d.Software != "" {
		fmt.Fprintf(&body, "software: %s\r\n", d.Software)
	}
	if d.Hostname != "" {
		fmt.Fprintf(&body, "hostname: %s\r\n", d.Hostname)
	}
	if d.IP != "" {
		fmt.Fprintf(&body, "ip: %s\r\n", d.IP)
	}
	rb.WriteString(body.String())

	warcRec, _, err := rb.Build()
	if err != nil {
		return fmt.Errorf("building warcinfo record: %w", err)
	}
	defer warcRec.Close()

	_, err = w.marshalMember(warcRec)
	return err
}

// WriteRecord serialises a Record into a WARC response record (and an optional
// metadata record when rec.Via is set) and returns total bytes written.
func (w *Writer) WriteRecord(rec *sources.Record) (int, error) {
	w.mu.Lock()
	defer w.mu.Unlock()

	responseID := newUUID()

	rb := gowarc.NewRecordBuilder(gowarc.Response, gowarc.WithStrictValidation())

	// --- Mandatory WARC headers ---
	rb.AddWarcHeader(gowarc.WarcTargetURI, rec.TargetURI)
	rb.AddWarcHeader(gowarc.WarcDate, rec.WarcDate.UTC().Format(time.RFC3339))
	rb.AddWarcHeader(gowarc.WarcRecordID, fmt.Sprintf("<urn:uuid:%s>", responseID))
	rb.AddWarcHeader(gowarc.ContentType, "application/http; msgtype=response")

	// Source annotation (non-standard but useful)
	rb.AddWarcHeader("WARC-Source", rec.Source)

	if rec.PayloadDigest != "" {
		rb.AddWarcHeader(gowarc.WarcPayloadDigest, rec.PayloadDigest)
	}

	for k, v := range rec.ExtraHeaders {
		rb.AddWarcHeader(k, v)
	}

	// --- Body: reconstruct HTTP response block ---
	httpBlock, err := buildHTTPResponseBlock(rec)
	if err != nil {
		return 0, fmt.Errorf("building HTTP block: %w", err)
	}
	rb.Write(httpBlock)

	warcRec, _, err := rb.Build()
	if err != nil {
		return 0, fmt.Errorf("building WARC record: %w", err)
	}
	defer warcRec.Close()

	n, err := w.marshalMember(warcRec)
	if err != nil {
		return int(n), err
	}

	// Write a metadata record pointing back to the response record via WARC-Concurrent-To.
	if rec.Via != "" {
		mn, _ := w.writeMetadata(responseID, rec)
		n += mn
	}

	return int(n), nil
}

// writeMetadata writes one WARC metadata record with a via: field.
// Called with the lock already held.
func (w *Writer) writeMetadata(responseID string, rec *sources.Record) (int64, error) {
	mb := gowarc.NewRecordBuilder(gowarc.Metadata, gowarc.WithStrictValidation())
	mb.AddWarcHeader(gowarc.WarcTargetURI, rec.TargetURI)
	mb.AddWarcHeader(gowarc.WarcDate, rec.WarcDate.UTC().Format(time.RFC3339))
	mb.AddWarcHeader(gowarc.WarcRecordID, fmt.Sprintf("<urn:uuid:%s>", newUUID()))
	mb.AddWarcHeader(gowarc.ContentType, "application/warc-fields")
	mb.AddWarcHeader(gowarc.WarcConcurrentTo, fmt.Sprintf("<urn:uuid:%s>", responseID))
	mb.WriteString(fmt.Sprintf("via: %s\r\n", rec.Via))

	mr, _, err := mb.Build()
	if err != nil {
		return 0, fmt.Errorf("building metadata record: %w", err)
	}
	defer mr.Close()

	return w.marshalMember(mr)
}

// marshalMember writes one record as a separate gzip member and returns the
// uncompressed record size. Called with the lock held.
func (w *Writer) marshalMember(rec gowarc.WarcRecord) (int64, error) {
	gz, err := gzip.NewWriterLevel(w.out, gzip.BestSpeed)
	if err != nil {
		return 0, err
	}
	_, n, err := w.marshaler.Marshal(gz, rec, 0)
	if err != nil {
		gz.Close()
		return n, err
	}
	return n, gz.Close()
}

// Close closes the underlying writer. Every record is already complete.
func (w *Writer) Close() error {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.out.Close()
}

// buildHTTPResponseBlock reconstructs the HTTP/1.1 response wire format.
func buildHTTPResponseBlock(rec *sources.Record) ([]byte, error) {
	if rec.RawResponse != nil {
		// Already have the raw HTTP bytes (e.g. from Common Crawl WARC block)
		return rec.RawResponse, nil
	}

	// Reconstruct from parsed response
	if rec.HTTPResponse != nil {
		raw, err := httputil.DumpResponse(rec.HTTPResponse, true)
		if err != nil {
			return nil, err
		}
		return raw, nil
	}

	// Minimal synthetic response
	var buf bytes.Buffer
	statusCode := rec.StatusCode
	if statusCode == 0 {
		statusCode = 200
	}
	statusText := http.StatusText(statusCode)
	if statusText == "" {
		statusText = "OK"
	}

	fmt.Fprintf(&buf, "HTTP/1.1 %d %s\r\n", statusCode, statusText)

	// Write headers
	for k, v := range rec.ResponseHeaders {
		fmt.Fprintf(&buf, "%s: %s\r\n", k, strings.Join(v, ", "))
	}
	buf.WriteString("\r\n")

	if rec.Body != nil {
		buf.Write(rec.Body)
	}

	return buf.Bytes(), nil
}
