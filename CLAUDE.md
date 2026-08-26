# Ingest Watcher

Spring Boot 3.x application running on `brian@10.0.1.252:8081`. Watches staging directories
for new files, parses them with Apache Tika, embeds with AllMiniLM-L6-v2, and upserts into
Qdrant. Also exposes a dashboard UI and on-demand fetch triggers.

Uses LangChain4j BOM `1.19.0` (`langchain4j-embeddings-all-minilm-l6-v2` + `langchain4j-qdrant`
only — no chat model, no MCP). Keep this in step with Ai-router's LangChain4j version: both write
to the same Qdrant `documents` collection via the same `AllMiniLmL6V2EmbeddingModel`, and a version
drift between the two embedding models is a real (if unlikely) risk of producing vectors that are no
longer comparable in the shared collection.

## Build & deploy

```bash
./gradlew bootJar
scp build/libs/ingest-watcher-*.jar brian@10.0.1.252:~/ingest/lib/
scp scripts/feeds/*.sh brian@10.0.1.252:~/ingest/scripts/feeds/
ssh brian@10.0.1.252 'chmod +x ~/ingest/scripts/feeds/*.sh && ~/ingest/scripts/run.sh'
```

Deploy base scripts when changed:
```bash
scp scripts/fetch-rss.sh scripts/fetch-httrack.sh scripts/fetch-imdb.sh brian@10.0.1.252:~/ingest/scripts/
```

## Server layout

```
~/ingest/
├── lib/ingest-watcher-*.jar   deployed JAR
├── scripts/
│   ├── run.sh                  launch script
│   ├── fetch-rss.sh            base RSS fetcher (curl → staging)
│   ├── fetch-httrack.sh        base HTTrack mirror wrapper
│   ├── fetch-imdb.sh           base IMDB dataset downloader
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
| `qdrant.host` | `10.0.0.254` | Qdrant gRPC host (port 6334) |
| `qdrant.collection` | `documents` | Target Qdrant collection (384-dim cosine) |

## Crontab

The server crontab triggers fetches via HTTP POST. All times are **UTC** (server timezone).
See `scripts/crontab.txt` for the full schedule. Install with:

```bash
crontab ~/ingest/scripts/crontab.txt
```

Cadence groups: most feeds run every 4h or daily; 6 doc-mirror sources (`spring-docs`,
`langchain4j-docs`, `baeldung`, `anthropic-doc`, `qdrant-doc`, `spring-ai-docs`) run weekly
(Sunday); 5 sources (`memory-alpha`, `wookieepedia`, `arrowverse`, `marvel-database`, `imdb`) run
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
# Trigger ingestion after fetch completes (WatchService only sees files in dirs registered at startup)
curl -s -X POST http://localhost:8081/ingest/run/{source}
```

> **WatchService limitation:** `StagingDirectoryWatcher` registers directories at startup only.
> HTTrack creates subdirectories during mirroring that are never registered, so the WatchService
> misses those files. The `curl …/ingest/run/{source}` line at the end of HTTrack feed scripts
> is the fix — it triggers a full walk of the staged directory after the fetch completes.
> RSS feeds write files directly into the top-level staging directory (already registered) so
> they don't need the extra `run` call.
>
> If you add a new feed source while ingest-watcher is running, **restart the app** so the new
> staging directory is registered with WatchService. Or include the `run` call in the feed script
> and rely on that exclusively.

The base scripts write `~/ingest/status/{source}.last_run` on completion (success or error),
which makes the source appear on the dashboard.

### 2. Make it executable and deploy

```bash
chmod +x scripts/feeds/{source}.sh
scp scripts/feeds/{source}.sh brian@10.0.1.252:~/ingest/scripts/feeds/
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
│   └── ChangeDetector.java          SHA-256 sidecar; skips re-ingestion of unchanged files
├── parser/
│   └── DocumentParser.java          Apache Tika → plain text extraction
├── service/
│   ├── FetchService.java            Runs feeds/{source}.sh async; updates activity tracker
│   └── IngestionService.java        Embeds text chunks; upserts to Qdrant
├── status/
│   ├── IngestActivityTracker.java   Thread-safe active-file + active-fetch state + log
│   ├── IngestStatusController.java  REST endpoints: /ingest/status, /ingest/activity,
│   │                                /ingest/fetch-scripts, /ingest/fetch/{source},
│   │                                /ingest/run/{source}
│   └── IngestStatusService.java     Writes {source}.last_run timestamp files
└── watcher/
    └── StagingDirectoryWatcher.java WatchService loop + runSource/initialScan (Files.walkFileTree
        │                                with visitFileFailed returning CONTINUE — survives broken
        │                                symlinks and race-deleted files without aborting the walk)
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
