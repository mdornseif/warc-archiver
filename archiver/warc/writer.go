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
	mu         sync.Mutex
	gw         *gzip.Writer
	marshaler  gowarc.Marshaler
	out        io.WriteCloser
}

// NewWriter creates a new gzip-compressed WARC writer around w.
func NewWriter(w io.WriteCloser) (*Writer, error) {
	gw, err := gzip.NewWriterLevel(w, gzip.BestSpeed)
	if err != nil {
		return nil, err
	}
	return &Writer{
		gw:        gw,
		marshaler: gowarc.NewMarshaler(),
		out:       w,
	}, nil
}

// WriteRecord serialises a Record into one or more WARC records and returns bytes written.
func (w *Writer) WriteRecord(rec *sources.Record) (int, error) {
	w.mu.Lock()
	defer w.mu.Unlock()

	rb := gowarc.NewRecordBuilder(gowarc.Response,
		gowarc.WithStrictValidation(),
	)

	// --- Mandatory WARC headers ---
	rb.AddWarcHeader(gowarc.WarcTargetURI, rec.TargetURI)
	rb.AddWarcHeader(gowarc.WarcDate, rec.WarcDate.UTC().Format(time.RFC3339))
	rb.AddWarcHeader(gowarc.WarcRecordID, fmt.Sprintf("<urn:uuid:%s>", newUUID()))
	rb.AddWarcHeader(gowarc.ContentType, "application/http; msgtype=response")

	// Source annotation (non-standard but useful)
	rb.AddWarcHeader("WARC-Source", rec.Source)

	if rec.PayloadDigest != "" {
		rb.AddWarcHeader(gowarc.WarcPayloadDigest, rec.PayloadDigest)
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

	// Marshal directly to the gzip writer
	_, n, err := w.marshaler.Marshal(w.gw, warcRec, 0)
	return int(n), err
}

// Close flushes and closes the underlying writer.
func (w *Writer) Close() error {
	w.mu.Lock()
	defer w.mu.Unlock()
	if err := w.gw.Close(); err != nil {
		return err
	}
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
