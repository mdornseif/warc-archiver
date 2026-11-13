# CLAUDE.md

This file gives Claude Code context about the warc-archiver project.

## What this project does

`warc-archiver` is a CLI tool that archives web pages from multiple sources **simultaneously** and writes them to a standard [WARC](https://iipc.github.io/warc-specifications/) (Web ARChive) file. Sources include Common Crawl, any Memento-protocol-compatible archive (including the Internet Archive), and the live web.

All records are stored under the **original URL** as `WARC-Target-URI`, regardless of which archive they were retrieved from.

## Build & run

```bash
go mod tidy
go build -o warc-archiver .

# Single URL
./warc-archiver -url https://example.com -output out.warc.gz

# Domain
./warc-archiver -domain example.com -output out.warc.gz

# With options
./warc-archiver -url https://example.com \
  -sources commoncrawl,memento \
  -from 2020-01-01T00:00:00Z \
  -to   2023-12-31T23:59:59Z \
  -workers 10 \
  -verbose \
  -output filtered.warc.gz
```

## Project layout

```
main.go                          # CLI flags, entry point
go.mod
archiver/
  archiver.go                    # Top-level orchestrator; starts sources, consumes records
  dedup.go                       # Thread-safe (URL + digest) deduplication set
  warc/
    writer.go                    # gowarc-based WARC file writer (thread-safe)
    uuid.go                      # Random UUID v4 for WARC-Record-ID
  sources/
    source.go                    # Shared Record struct + Source interface + Options
    httpclient.go                # Rate-limited HTTP client with exponential-backoff retry
    commoncrawl.go               # CC CDX API query + gzip WARC block download via Range
    memento.go                   # RFC 7089: TimeMap enumeration + TimeGate fallback
    livecrawler.go               # Live web crawler with HTML link extraction (domain mode)
```

## Key types

| Type | File | Purpose |
|---|---|---|
| `archiver.Config` | `archiver/archiver.go` | All runtime configuration |
| `archiver.Archiver` | `archiver/archiver.go` | Main orchestrator; call `ArchiveURL` or `ArchiveDomain` |
| `sources.Record` | `archiver/sources/source.go` | One archived HTTP response ready to write as WARC |
| `sources.Source` | `archiver/sources/source.go` | Interface every source must implement (`Fetch`) |
| `sources.Options` | `archiver/sources/source.go` | Passed to every source constructor |
| `sources.HTTPClient` | `archiver/sources/httpclient.go` | Shared HTTP client with rate limiting |
| `warc.Writer` | `archiver/warc/writer.go` | Thread-safe WARC file writer |

## Adding a new source

1. Create `archiver/sources/mysource.go`.
2. Implement the `Source` interface:
   ```go
   type MySource struct { opts Options; ... }
   func NewMySource(opts Options) *MySource { ... }
   func (s *MySource) Fetch(ctx context.Context, targets []string, out chan<- *Record) error { ... }
   ```
3. Construct and start it in `archiver/archiver.go` inside `startSources`, guarded by `a.cfg.EnabledSources["mysource"]`.
4. Add `"mysource"` to `parseSources` in `main.go`.

## Record contract

When creating a `sources.Record`, always set:
- `TargetURI` — the **original** URL (never an archive URL)
- `WarcDate` — the datetime of the capture
- `Source` — a short identifier, e.g. `"commoncrawl:CC-MAIN-2024-10"`
- `PayloadDigest` — SHA-1 or SHA-256 of the body (enables deduplication across sources)

Prefer `RawResponse` (raw HTTP wire bytes) over `HTTPResponse` over `Body + ResponseHeaders`. The WARC writer checks in that order.

## Deduplication

A record is skipped if `(TargetURI + PayloadDigest)` was already seen. If no digest is available, `(TargetURI + date truncated to day)` is used as a weaker fallback. Deduplication is global across all sources.

## Rate limits

| Source | Default req/s | Notes |
|---|---|---|
| Common Crawl | 2 | CC requests polite access |
| Memento | 0.5 | Applied per TimeGate/CDX host |
| Live crawler | 1 | Conservative default |

Change via `sources.NewHTTPClient(rps, maxRetry)` in each source constructor.

## Common Crawl indices

The default index is `CC-MAIN-2024-10`. To search more historical crawls:

```go
src := sources.NewCommonCrawl(opts)
indexes, _ := src.FetchAvailableIndexes(ctx) // from collinfo.json
src.WithIndexes(indexes[:10])                // e.g. 10 most recent
```

## Memento behaviour

- Enumeration always goes through the **CDX API**, for single URLs (`matchType=exact`) as well as domains (`domain`) and prefixes (`prefix`). All archives in `defaultCDXArchives` are queried in parallel and merged, deduplicating on `original+digest`. `collapse=digest` deduplicates at query time.
- Do **not** use IA's `/timemap/json/` endpoint. The path needs a `/web/` segment (without it: 404 plus an HTML page), and even when correct it ignores `collapse=digest` and returns a bare `[]`. Both failures are silent, which previously degraded `-url` mode to a single TimeGate hit.
- Two CDX response formats are in play, both requested with `output=json` (see `cdxFormat`):
  - `cdxJSONArray` — IA: one JSON array of arrays, first row is the header.
  - `cdxJSONLines` — pywb/CDXJ (arquivo.pt): newline-delimited JSON objects, no header, `text/x-ndjson`.
  The field naming also differs: IA calls the URL column `original`, pywb calls it `url` (`cdxArchive.urlField`). Requesting the wrong name silently drops the column.
- Falls back to a single **TimeGate** query if CDX enumeration fails.
- IA snapshots are fetched with the `id_` modifier to suppress banner injection and retrieve the raw original response.
- The Internet Archive source (`internetarchive.go`) was removed — the CDX API covers the same data via the same IA infrastructure.
- **A 5xx from a replayed memento is content, not an error.** Wayback replays the origin's status code, so a site that was broken when crawled replays as HTTP 500. `isReplayedMemento` (in `httpclient.go`) detects this via the `Memento-Datetime` / `X-Archive-Src` headers and returns the response instead of retrying it — retrying is futile and discarding it loses a valid record. Archive-side 5xx (no such headers) still retry normally.
- The UK Web Archive (`webarchive.org.uk`) is intentionally not configured: every `/wayback/` path answers 200 with a "400 Redirect" HTML stub, and its holdings are largely reading-room-only.

## Dependencies

```
github.com/nlnwa/gowarc   v1.4.0   WARC reading/writing
golang.org/x/time         v0.5.0   rate.Limiter
golang.org/x/net          v0.22.0  html.Parse (link extraction)
```
