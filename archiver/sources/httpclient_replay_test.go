package sources

import (
	"context"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
)

// TestReplayedMementoNotRetried checks that a 5xx which is a replayed capture
// is returned to the caller on the first attempt instead of being retried and
// then discarded. Wayback replays the origin's status code, so a 500 from a
// site that was broken at crawl time is content, not an error.
func TestReplayedMementoNotRetried(t *testing.T) {
	var hits int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		atomic.AddInt32(&hits, 1)
		w.Header().Set("Memento-Datetime", "Sat, 09 Mar 2024 16:39:55 GMT")
		w.Header().Set("X-Archive-Src", "WPO-20240309154115-crawl905/x.warc.gz")
		w.WriteHeader(http.StatusInternalServerError)
		w.Write([]byte("<rss>archived error page</rss>"))
	}))
	defer srv.Close()

	c := NewHTTPClient(100, 8)
	resp, err := c.Get(context.Background(), srv.URL, nil)
	if err != nil {
		t.Fatalf("expected the replayed capture to be returned, got error: %v", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != 500 {
		t.Errorf("StatusCode = %d, want 500 preserved for the WARC record", resp.StatusCode)
	}
	if n := atomic.LoadInt32(&hits); n != 1 {
		t.Errorf("server hit %d times, want 1 (no retries for a replayed capture)", n)
	}
}

// TestArchiveInfraErrorStillRetried guards the other side: a 5xx without the
// memento headers is an archive-side failure and must still be retried.
func TestArchiveInfraErrorStillRetried(t *testing.T) {
	var hits int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		n := atomic.AddInt32(&hits, 1)
		if n < 3 {
			w.WriteHeader(http.StatusInternalServerError)
			return
		}
		w.Header().Set("Memento-Datetime", "Sat, 09 Mar 2024 16:39:55 GMT")
		w.WriteHeader(http.StatusOK)
		w.Write([]byte("ok"))
	}))
	defer srv.Close()

	// maxRetry high enough to reach the third attempt; backoff is 2s+4s here.
	c := NewHTTPClient(100, 4)
	resp, err := c.Get(context.Background(), srv.URL, nil)
	if err != nil {
		t.Fatalf("expected success after retries, got: %v", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != 200 {
		t.Errorf("StatusCode = %d, want 200", resp.StatusCode)
	}
	if n := atomic.LoadInt32(&hits); n != 3 {
		t.Errorf("server hit %d times, want 3 (infra errors are retried)", n)
	}
}

func TestIsReplayedMemento(t *testing.T) {
	mk := func(h map[string]string) *http.Response {
		r := &http.Response{Header: http.Header{}}
		for k, v := range h {
			r.Header.Set(k, v)
		}
		return r
	}
	cases := []struct {
		name string
		resp *http.Response
		want bool
	}{
		{"memento-datetime", mk(map[string]string{"Memento-Datetime": "Sat, 09 Mar 2024 16:39:55 GMT"}), true},
		{"archive-src", mk(map[string]string{"X-Archive-Src": "x.warc.gz"}), true},
		{"plain error", mk(map[string]string{"Server": "nginx"}), false},
		{"empty", mk(nil), false},
	}
	for _, c := range cases {
		if got := isReplayedMemento(c.resp); got != c.want {
			t.Errorf("%s: got %v, want %v", c.name, got, c.want)
		}
	}
}
