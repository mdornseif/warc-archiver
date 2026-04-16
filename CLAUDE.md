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
| Memento | 2 | Applied per TimeGate/TimeMap host |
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

- Prefers the **IA JSON TimeMap** (`/timemap/json/<url>?collapse=digest`) to enumerate all snapshots. The `collapse=digest` parameter deduplicates at query time, returning only one entry per unique content — equivalent to the CDX API's collapse feature.
- Falls back to a single **TimeGate** query if the TimeMap is unavailable.
- The Memento Aggregator (`timetravel.mementoweb.org`) is tried first in TimeGate mode because it queries multiple archives simultaneously.
- IA snapshots are fetched with the `id_` modifier to suppress banner injection and retrieve the raw original response.
- The Internet Archive source (`internetarchive.go`) was removed — the Memento TimeMap covers the same data via the same IA infrastructure.

## Dependencies

```
github.com/nlnwa/gowarc   v1.4.0   WARC reading/writing
golang.org/x/time         v0.5.0   rate.Limiter
golang.org/x/net          v0.22.0  html.Parse (link extraction)
```
