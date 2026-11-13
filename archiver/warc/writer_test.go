package warc

import (
	"bytes"
	"compress/gzip"
	"io"
	"net/http"
	"testing"
	"time"

	"github.com/user/warc-archiver/archiver/sources"
)

type nopCloser struct{ *bytes.Buffer }

func (nopCloser) Close() error { return nil }

// TestSeekableMembers checks that every record is its own gzip member, so a
// reader can start decompressing at any record boundary.
func TestSeekableMembers(t *testing.T) {
	buf := &bytes.Buffer{}
	w, err := NewWriter(nopCloser{buf})
	if err != nil {
		t.Fatal(err)
	}
	if err := w.WriteWarcInfo(WarcInfoData{Software: "test"}); err != nil {
		t.Fatal(err)
	}
	for _, u := range []string{"https://example.com/a", "https://example.com/b"} {
		_, err := w.WriteRecord(&sources.Record{
			TargetURI:       u,
			WarcDate:        time.Now(),
			Source:          "test",
			StatusCode:      200,
			ResponseHeaders: http.Header{"Content-Type": {"text/plain"}},
			Body:            []byte("hello " + u),
			Via:             u + "?via", // adds a metadata record
		})
		if err != nil {
			t.Fatal(err)
		}
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}

	// Walk the members one by one; each must hold exactly one WARC record.
	r := bytes.NewReader(buf.Bytes())
	zr, err := gzip.NewReader(r)
	if err != nil {
		t.Fatal(err)
	}
	members := 0
	for {
		zr.Multistream(false)
		data, err := io.ReadAll(zr)
		if err != nil {
			t.Fatal(err)
		}
		if n := bytes.Count(data, []byte("WARC/1.1\r\n")); n != 1 {
			t.Fatalf("member %d holds %d records, want 1", members, n)
		}
		members++
		if err := zr.Reset(r); err == io.EOF {
			break
		} else if err != nil {
			t.Fatal(err)
		}
	}
	// warcinfo + 2 x (response + metadata)
	if members != 5 {
		t.Fatalf("got %d gzip members, want 5", members)
	}
}
