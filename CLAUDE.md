# Ingest Watcher

Spring Boot 3.x application running on `brian@10.0.1.248:8081` (mini3). Watches staging directories
for new files, parses them with Apache Tika, embeds with AllMiniLM-L6-v2, and upserts into
Qdrant. Also exposes a dashboard UI and on-demand fetch triggers.

Uses LangChain4j BOM `1.20.0` (`langchain4j-embeddings-all-minilm-l6-v2` + `langchain4j-qdrant`
only — no chat model, no MCP). Keep this in step with Ai-router's LangChain4j version: both write
to the same Qdrant `documents` collection via the same `AllMiniLmL6V2EmbeddingModel`, and a version
drift between the two embedding models is a real (if unlikely) risk of producing vectors that are no
longer comparable in the shared collection.

## Build & deploy

```bash
./gradlew bootJar
scp build/libs/ingest-watcher-*.jar brian@10.0.1.248:~/ingest/lib/
scp scripts/feeds/*.sh brian@10.0.1.248:~/ingest/scripts/feeds/
ssh brian@10.0.1.248 'chmod +x ~/ingest/scripts/feeds/*.sh && ~/ingest/scripts/run.sh'
```

Deploy base scripts when changed:
```bash
scp scripts/fetch-rss.sh scripts/fetch-httrack.sh brian@10.0.1.248:~/ingest/scripts/
```

## Server layout

```
~/ingest/
├── lib/ingest-watcher-*.jar   deployed JAR
├── scripts/
│   ├── run.sh                  launch script
│   ├── fetch-rss.sh            base RSS fetcher (curl → staging)
│   ├── fetch-httrack.sh        base HTTrack mirror wrapper
│   └── feeds/                  per-feed trigger scripts (one per source)
│       ├── npr.sh
│       ├── bbc.sh
│       └── ...
├── staging/
│   └── {source}/               downloaded files, watched by the app
└── status/
    └── {source}.last_run       UTC timestamp of last successful fetch
```

## Key properties (`application.properties`)

| Property | Default | Purpose |
|---|---|---|
| `ingest.staging-dir` | `~/ingest/staging` | Root of watched staging directories |
| `ingest.status-dir` | `~/ingest/status` | Where `.last_run` timestamp files are written |
| `fetch.script-dir` | `~/ingest/scripts/feeds` | Directory scanned for per-feed trigger scripts |
| `ingest.sweep-interval-minutes` | `15` | Catch-up sweep period; `0` disables (see "How files get ingested") |
| `fetch.long-running-sources` | the HTTrack mirrors | Sources on the separate long-running fetch lane. **A new HTTrack mirror source must be added here** or it will share (and block) the RSS lane |
| `fetch.timeout-seconds` | `1800` | Kill a quick-lane fetch (RSS curl) that runs longer than this |
| `fetch.long-timeout-seconds` | `259200` | Same, for the long-running lane (72h) |
| `qdrant.host` | `10.0.0.254` | Qdrant gRPC host (port 6334) |
| `qdrant.collection` | `documents` | Target Qdrant collection (384-dim cosine) |

## How files get ingested

Several independent paths feed the same ingest, because no single one is reliable (the JDK
`WatchService` only sees directories that existed at startup, can overflow, and is polling-based
on macOS):

1. **Startup scan** — walks the whole staging tree once at boot (`trigger=startup`).
2. **WatchService** — live `ENTRY_CREATE`/`ENTRY_MODIFY` events (`trigger=watcher`). Only events of
   those two kinds are acted on (an `OVERFLOW` event has no path and triggers an immediate sweep);
   a failure handling one event is logged and the loop continues.
3. **Post-fetch ingest** — when a feed script exits 0, `FetchService` ingests the files that script
   just wrote (`trigger=fetch`). This is what makes RSS and HTTrack output land even when no
   file-system event arrives (e.g. HTTrack's new subdirectories).
4. **Periodic sweep** — every `ingest.sweep-interval-minutes`, ingest anything modified since the
   previous sweep (`trigger=sweep`; file times only, so an idle sweep is cheap). It also restarts
   the poll-loop thread if it has died. This is the watchdog: nothing fetched can sit unprocessed
   for longer than one sweep interval.
5. **Manual** — `POST /ingest/run/{source}` / the UI (`trigger=manual`).

All paths are safe to overlap: `IngestionService` serializes per file (striped locks) and skips
content whose SHA-256 sidecar matches. The sidecar is written **only after a successful ingest**,
so a failed ingest (e.g. Qdrant down) is retried rather than recorded as done.

### Staging dir on another drive (symlink)

`~/ingest/staging` may be a symlink (currently → `/Volumes/Shuttle/ingest/staging`). The app resolves
it with `toRealPath()` at startup, because `Files.walk`/`walkFileTree` do **not** follow a symlink
at the start path — unresolved, no per-source directory is watched and the startup scan does
nothing, while manual runs (which start one level down) still work. If the drive is not mounted,
startup fails with a clear "dangling symlink or unmounted volume" error and launchd's `KeepAlive`
retries every 30s.

### Fetch lanes

Fetches run one at a time per lane: a quick lane (RSS) and a long-running lane (HTTrack mirrors,
`fetch.long-running-sources`). A source already queued or running is not queued again (the API
answers "already queued or running"), and every fetch has a timeout, so a hung script can't wedge a
lane or build a backlog of duplicate requests.

## Crontab

The server crontab triggers fetches via HTTP POST. All times are **UTC** (server timezone).
See `scripts/crontab.txt` for the full schedule. Install with:

```bash
crontab ~/ingest/scripts/crontab.txt
```

Cadence groups: most feeds run every 4h or daily; 6 doc-mirror sources (`spring-docs`,
`langchain4j-docs`, `baeldung`, `anthropic-doc`, `qdrant-doc`, `spring-ai-docs`) run weekly
(Sunday); 4 sources (`memory-alpha`, `wookieepedia`, `arrowverse`, `marvel-database`) run
monthly (1st). The dashboard (`static/index.html`, `STALE_HOURS` map) flags a source stale based
on its own cadence, not a flat threshold — a weekly doc mirror isn't "stale" just because it's a
few days old. Adding a new feed at a non-default cadence (not every-4h or daily) means adding it
to `STALE_HOURS` too, or it falls back to the 27h daily default and will falsely show stale.

## Adding a new feed

### 1. Create the feed script

Add `scripts/feeds/{source}.sh`. It must call one of the base scripts:

**RSS feed:**
```bash
#!/bin/bash
~/ingest/scripts/fetch-rss.sh https://example.com/feed.xml ~/ingest/staging/{source}
```

**HTTrack mirror:**
```bash
#!/bin/bash
~/ingest/scripts/fetch-httrack.sh {source} "https://example.com/docs/" \
  -O ~/ingest/staging/{source} -r2 +*.html --mirror --robots=0
```

Don't add a `curl …/ingest/run/{source}` line: ingestion of the mirrored files is automatic (see
below), and a trailing `curl` would also replace the script's exit status with `curl`'s, hiding a
failed mirror from `FetchService`. Add the new source to `fetch.long-running-sources` instead.

> **WatchService limitation:** `StagingDirectoryWatcher` registers directories at startup only,
> so HTTrack's mid-mirror subdirectories (and a brand-new source's directory) are never watched.
> This is covered by the post-fetch ingest (runs when the script exits 0) and the periodic sweep,
> so feed scripts need no explicit ingest call and a new source needs no app restart.

The base scripts write `~/ingest/status/{source}.last_run` when they finish, which makes the
source appear on the dashboard. `fetch-rss.sh` writes it only if the download succeeded (and moves
the new `feed.xml` into place atomically, so a failed fetch keeps the previous good copy);
`fetch-httrack.sh` writes it only if HTTrack logged "mirror complete" (HTTrack's exit code is 0
even when the site is unreachable, so it can't be used), and otherwise exits 1. Link-level errors on
a completed mirror are normal. The Java side also updates the timestamp after each successful
ingest.

### 2. Make it executable and deploy

```bash
chmod +x scripts/feeds/{source}.sh
scp scripts/feeds/{source}.sh brian@10.0.1.248:~/ingest/scripts/feeds/
```

The dashboard picks up the new script immediately (no restart needed) — the source will
appear in the feed table with a "never" last-run and an active Fetch button.

### 3. Add to the crontab

Add a line to `scripts/crontab.txt` (times are UTC; EDT = UTC-4):

```
0 9 * * *    curl -s -X POST http://localhost:8081/ingest/fetch/{source}
```

Reinstall on the server:
```bash
crontab ~/ingest/scripts/crontab.txt
```

## Source layout

```
src/main/java/com/lantz/ingest/
├── IngestWatcherApplication.java
├── hash/
│   └── ChangeDetector.java          SHA-256 sidecar (check → ingest → commit); skips unchanged files
├── parser/
│   └── DocumentParser.java          Apache Tika → plain text extraction
├── service/
│   ├── FetchService.java            Runs feeds/{source}.sh async on two lanes (quick / long-running),
│   │                                dedupes queued sources, enforces timeouts, then ingests the
│   │                                fetched files; updates activity tracker
│   └── IngestionService.java        Embeds text chunks; upserts to Qdrant; per-file striped locks
├── status/
│   ├── IngestActivityTracker.java   Thread-safe active-file + active-fetch state + log
│   ├── IngestStatusController.java  REST endpoints: /ingest/status, /ingest/activity,
│   │                                /ingest/fetch-scripts, /ingest/fetch/{source},
│   │                                /ingest/run/{source}
│   └── IngestStatusService.java     Writes {source}.last_run timestamp files
└── watcher/
    └── StagingDirectoryWatcher.java WatchService loop, startup scan, runSource, post-fetch
                                     ingestRecentlyModified and the periodic sweep (all share
                                     ingestTree: skips hts-cache/excluded subtrees, survives
                                     unreadable and race-deleted files)
```

## API endpoints

| Path | Method | Purpose |
|---|---|---|
| `/` | GET | Dashboard UI |
| `/ingest/status` | GET | Map of source → last_run timestamp |
| `/ingest/activity` | GET | Active file, active fetch, recent log |
| `/ingest/fetch-scripts` | GET | List of sources with a feed script |
| `/ingest/fetch/{source}` | POST | Trigger fetch for a source (async) |
| `/ingest/run/{source}` | POST | Re-ingest all staged files for a source |
| `/actuator/health` | GET | Spring health check |
