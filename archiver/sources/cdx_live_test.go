package sources

import (
	"context"
	"testing"
	"time"
)

// TestCDXArchivesLive queries every configured CDX archive for real and checks
// that the response actually parses. It exists because a wrong API path or a
// changed response format is invisible in unit tests -- the archives answer
// with an HTML error page under HTTP 200, which used to surface only as a
// confusing "JSON parse: invalid character '<'" at runtime.
//
// Network-dependent, so it is skipped under -short.
func TestCDXArchivesLive(t *testing.T) {
	if testing.Short() {
		t.Skip("network test")
	}

	// Domains chosen to exist in the respective archive.
	probes := map[string]string{
		"arquivo.pt":      "publico.pt",
		"web.archive.org": "example.com",
	}

	m := NewMemento(Options{Workers: 1})
	ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
	defer cancel()

	for _, arch := range m.cdxArchives {
		arch := arch
		t.Run(arch.name, func(t *testing.T) {
			domain, ok := probes[arch.name]
			if !ok {
				t.Skipf("no probe domain for %s", arch.name)
			}

			cdxURL := arch.endpoint + "?url=" + domain +
				"&matchType=domain&output=json&collapse=digest&limit=5" +
				"&fl=timestamp," + arch.urlField + ",digest"

			entries, err := m.queryCDXFormat(ctx, cdxURL, arch.uriTemplate, arch.format)
			if err != nil {
				t.Fatalf("%s: %v", arch.name, err)
			}
			if len(entries) == 0 {
				t.Fatalf("%s: no entries parsed for %s", arch.name, domain)
			}
			e := entries[0]
			if e.Original == "" || e.Datetime.IsZero() || e.URI == "" {
				t.Fatalf("%s: incomplete entry: %+v", arch.name, e)
			}
			t.Logf("%s: %d entries, first=%s @ %s", arch.name, len(entries),
				e.Original, e.Datetime.Format(time.RFC3339))
		})
	}
}

func TestLooksLikeHTML(t *testing.T) {
	cases := []struct {
		body string
		want bool
	}{
		{`<!DOCTYPE html>` + "\n" + `<html lang="en">`, true},
		{`<script src="https://arquivo.pt/x.js"></script>`, true},
		{"\n  <html>", true},
		{`[["timestamp","original"],["20240101000000","http://a/"]]`, false},
		{`{"timestamp": "1996", "url": "http://a/"}`, false},
		{"", false},
	}
	for _, c := range cases {
		if got := looksLikeHTML([]byte(c.body)); got != c.want {
			t.Errorf("looksLikeHTML(%.30q) = %v, want %v", c.body, got, c.want)
		}
	}
}

func TestParseCDXJ(t *testing.T) {
	body := `{"timestamp": "19961013180344", "url": "http://www.publico.pt/", "digest": "ABC"}
{"timestamp": "19981212032121", "url": "http://www.publico.pt:80/", "digest": "DEF"}

{"garbage without url": true}
not json at all
{"timestamp": "bad-timestamp", "url": "http://x/"}
`
	entries, err := parseCDXJ([]byte(body), "https://arquivo.pt/wayback/%s/%s")
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if len(entries) != 2 {
		t.Fatalf("got %d entries, want 2: %+v", len(entries), entries)
	}
	if entries[0].Digest != "ABC" || entries[0].Original != "http://www.publico.pt/" {
		t.Errorf("bad first entry: %+v", entries[0])
	}
	want := "https://arquivo.pt/wayback/19961013180344/http://www.publico.pt/"
	if entries[0].URI != want {
		t.Errorf("URI = %q, want %q", entries[0].URI, want)
	}
	if entries[0].Datetime.Year() != 1996 {
		t.Errorf("bad datetime: %v", entries[0].Datetime)
	}

	// IA spelling of the URL field must also be accepted.
	alt, err := parseCDXJ([]byte(`{"timestamp":"20200101000000","original":"http://x/","digest":"Z"}`), "%s/%s")
	if err != nil || len(alt) != 1 || alt[0].Original != "http://x/" {
		t.Errorf("original-field fallback failed: %v %+v", err, alt)
	}

	// All-unparseable input must report an error, not silently return nothing.
	if _, err := parseCDXJ([]byte("nonsense\nmore nonsense\n"), "%s/%s"); err == nil {
		t.Error("expected error for fully unparseable body")
	}
}
