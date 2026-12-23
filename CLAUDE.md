# Ingest Watcher

Spring Boot 4.2.0 application (Spring Framework 7.1, Tomcat 11) running on mini3 (`10.0.1.248:8081`, `cluster.ingest.url`), an Intel
Mac Mini. Watches staging directories
for new files, parses them with Apache Tika, embeds with AllMiniLM-L6-v2 (each chunk after its
document's title, see "What is embedded"), and upserts into Qdrant. Also exposes a dashboard UI and on-demand fetch triggers.

Uses LangChain4j BOM `1.24.1` (`langchain4j-embeddings-all-minilm-l6-v2` + `langchain4j-qdrant`
only — no chat model, no MCP). Keep this in step with Ai-router's LangChain4j version: both write
to the Qdrant collection Ai-router reads via the same `AllMiniLmL6V2EmbeddingModel`, and a version
drift between the two embedding models is a real (if unlikely) risk of producing vectors that are no
longer comparable in the shared collection.

The Qdrant contract itself (payload keys, 384-dim cosine collection settings, the embedding model
and the 2048/256 splitter) comes from `~/git/ai/rag-common` (`net.blantz:rag-common:1.0.1-SNAPSHOT`), which
Ai-router reads with too; change it there so writer and reader cannot drift. Inside the composite
build (`~/git/ai/cluster-build`) rag-common is substituted from source; a standalone build here
resolves the snapshot from the `ai` org's Maven registry on Forgejo (CI publishes it after a passing
push to rag-common's master; credentials in `~/.gradle/gradle.properties`).

Pins in `build.gradle`: Logback forced to 1.6.6 (Boot 4.2.0's version); DJL (`ai.djl:api`,
tokenizers) forced to 0.28.0 because later releases dropped the osx-x86_64 native tokenizers mini3
needs (LangChain4j's embeddings ask for a much later one, 0.40.0; 0.28.0 still embeds fine).

Boot 4 notes: `spring-boot-starter-webmvc`; Spring MVC serves only Maps, records and Strings, so it
uses Boot 4's default Jackson 3 while our code (`RouterAppleClient`) stays on Jackson 2 — no
`spring-boot-jackson2` (build-logic README, "Spring Boot 4 and Jackson"). Boot manages gRPC 1.84 and
protobuf 4 under the Qdrant client (1.20.0). Prometheus export is
`management.prometheus.metrics.export.enabled`.

## Build & deploy

```bash
cd ~/git/ai/cluster-build
./check-all.sh ingest-watcher            # rag-common + this repo: Spotless, PMD, tests, coverage
./gradlew :ingest-watcher:bootJar
```

The service runs on mini3 as the launchd **login agent** `net.blantz.ingest-watcher`
(`scripts/net.blantz.ingest-watcher.plist`, which runs `~/ingest/scripts/run.sh`; `KeepAlive`
relaunches it). `./deploy.sh` (run on defiant) checks and builds through cluster-build, copies the
jar and `scripts/run.sh` to `mini3:~/ingest/`, then calls `./restart.sh`, which does
`ssh mini3 launchctl kickstart -k gui/<uid>/net.blantz.ingest-watcher` and waits for
`/ingest/status`. Claude does not run either — deploying and restarting is left to the user.

Mutation testing (`./gradlew pitest`, never part of `check`): 2026-12-03, 96.7% (856 mutants,
28 survivors; was 83.5%). Tests that check a log line use the test helper `LogCapture`; the
`*EdgeTest` classes hold the tests added for mutants. Most remaining survivors are equivalent
(boundaries that cannot differ, `remove`'s try/finally returns, the API-key branch of the gRPC
builder).

`deploy.sh` does not copy the feed/base scripts or the crontab (those lines are commented out);
copy them by hand when they change:
```bash
scp scripts/feeds/*.sh brian@10.0.1.248:~/ingest/scripts/feeds/
scp scripts/fetch-rss.sh scripts/fetch-rss-articles.sh scripts/fetch-httrack.sh scripts/fetch-wikidump.sh brian@10.0.1.248:~/ingest/scripts/
ssh brian@10.0.1.248 'chmod +x ~/ingest/scripts/*.sh ~/ingest/scripts/feeds/*.sh'
```

## Server layout

```
~/ingest/
├── lib/ingest-watcher-*.jar   deployed JAR
├── logs/ingest.log            app log (previous run kept as ingest.log.last)
├── scripts/
│   ├── run.sh                  launch script (run by the launchd agent)
│   ├── fetch-rss.sh            base RSS fetcher (curl → staging)
│   ├── fetch-rss-articles.sh   RSS feed → full article page per item (InfoQ)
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
| `ingest.reconcile-interval-minutes` | `60` | Reconcile at startup and then this often; `0` disables (see "Deleted and failed files") |
| `ingest.max-attempts` | `3` | Failed ingests of the same content after which only a manual run (or a change to the file) retries it |
| `ingest.parse-timeout-seconds` | `120` | Longest a Tika parse of one file may take in all (opening plus every read); a timeout is a failed ingest; `0` disables |
| `ingest.rss.retention-days` | `90` | How long an RSS item document is kept after it was published (see "RSS history") |
| `ingest.csv-max-bytes` | `20971520` | Largest `.csv` ingested (as text); a bigger one is skipped |
| `fetch.long-running-sources` | the HTTrack mirrors | Sources on the separate long-running fetch lane. **A new HTTrack mirror source must be added here** or it will share (and block) the RSS lane |
| `fetch.timeout-seconds` | `600` | Kill a quick-lane fetch (RSS curl, InfoQ articles) that runs longer than this. Was 1800, which let one hung script hold the lane for half an hour |
| `fetch.long-timeout-seconds` | `259200` | Same, for the long-running lane (72h) |
| `ingest.access-check.dirs` | `~/ingest/staging,~/ingest/wikidump` | Folders `StagingAccessCheck` writes a test file into from a child process at startup |
| `ingest.access-check.timeout-seconds` | `15` | A test write that takes longer is reported as `blocked` (macOS waiting for permission) |
| `ingest.afm.enabled` | `false` | Write a one-sentence `summary` and up to six `keywords` (rag-common payload keys) per new or changed document (see "Summaries and keywords") |
| `ingest.afm.url` / `ingest.afm.model` | `cluster.router.url` / `apple` | Where to ask: the router's `apple` alias (mini3 has no on-device model) |
| `ingest.afm.excluded-sources` | the dump wikis + `arrowverse` | Sources never annotated (thousands of changed files per fetch) |
| `ingest.afm.min-interval-ms` / `ingest.afm.timeout-seconds` | `500` / `30` | Least time between two calls' starts; longest wait for one answer |
| `ingest.afm.backfill-interval-minutes` / `ingest.afm.backfill-batch` | `30` / `100` | How often documents that missed their fields in an outage are asked again, and how many per pass; `0` turns the passes off |
| `qdrant.host` | `10.0.0.254` | Qdrant gRPC host on the NAS (`qdrant.port=6334`). Hard-coded here: ingest-watcher does not import `cluster.properties` (keep it equal to `cluster.qdrant.host`) |
| `qdrant.collection` | `documents_v4` | Target Qdrant collection (384-dim cosine). Created on startup if missing (see "Document identity"). Changing it re-ingests the whole staging tree, because sidecars record the collection, unless the old one is listed in `ingest.carried-over-collections` |
| `ingest.carried-over-collections` | (none) | Collections whose documents are all in `qdrant.collection` too (copied and re-embedded, or chunked again from the staging tree): their sidecars still mean "ingested" (see "What is embedded" and "documents_v4"). Was `documents_v3` for an hour on 2026-12-16, until mini3's sidecars were retagged |

## How files get ingested

`StagingScanner` walks the staging tree; there is no file watch. Five ways in:

1. **Startup scan:** walks the whole staging tree once at boot (`trigger=startup`), in the
   background so it doesn't delay the web server.
2. **Post-fetch ingest:** when a feed script exits 0, `FetchService` ingests the files that script
   just changed (`trigger=fetch`).
3. **Periodic sweep:** every `ingest.sweep-interval-minutes`, ingest anything changed since the
   previous sweep (`trigger=sweep`). "Changed" means a newer modification time or a newer
   status-change time (ctime). So a file copied or moved in with its old mtime kept (`cp -p`,
   `rsync -a`, `mv`) is still found. Only file times are read, so an idle sweep is cheap. Anything
   that arrives other than through a fetch script lands within one sweep interval.
4. **Manual:** `POST /ingest/run/{source}` or the UI (`trigger=manual`).
5. **Reconcile:** at startup and every `ingest.reconcile-interval-minutes`, `StagingReconciler`
   retries files whose last ingest failed (`trigger=retry`) and removes deleted files and deleted
   source folders (see "Deleted and failed files").

Until 2026-11-22 a JDK `WatchService` also fed live events (`trigger=watcher`). It only saw
directories that existed at startup and could overflow. On macOS it polled every watched
directory's files every 2s, so the wiki sources needed `ingest.unwatched-dirs`. The post-fetch
ingest and the sweep already covered everything it did, so it was removed (ingest-watcher#4).

All paths are safe to overlap: `IngestionService` serializes per file (striped locks) and skips
content whose SHA-256 sidecar matches (see "Document identity and dedupe"). The sidecar is
written **only after a successful ingest**, so a failed ingest (e.g. Qdrant down) is retried
rather than recorded as done.

### Deleted and failed files

None of the paths above sees a file disappear, so `StagingReconciler` walks the sidecars instead, at startup and every
`ingest.reconcile-interval-minutes` (60):

- **Deleted file:** a `.sha256` or `.failed` sidecar whose file is gone means the file was deleted
  (an article `--prune`d from a wiki dump, a page dropped from a mirror). Every point with that
  `path` is deleted (`ChunkStore.deleteByPath`) and the sidecars too; if Qdrant is down they are
  kept and the next pass tries again.
- **Deleted source folder:** a whole source folder deleted at once takes its sidecars with it, so
  the walk can't see its files. Instead the reconcile lists the `source` values stored in Qdrant
  (a facet over the keyword index, `ChunkStore.storedSources`) and compares them with the folders
  under staging. A source with no folder on two passes in a row (an hour apart) has every point
  deleted by `source` (WARN "removed every point of deleted source"). The two passes guard against
  a brief rename or re-create. Nothing is removed while staging holds no source folder at all, to
  guard against an empty mount point. The `root` source (files directly in staging) is never
  removed this way. A deleted *subfolder* inside a source still loses its sidecars along with its
  files, so its points stay: delete them by `path` prefix in Qdrant by hand.
- **Failed file:** a failed or empty ingest (no text extracted, Tika error, Tika parse over
  `ingest.parse-timeout-seconds`, Qdrant down) writes `<file>.failed` — `<collection> <sha256>
  <attempts>` — next to the file. The reconcile retries such files, because the sweep only sees
  newly modified ones. After `ingest.max-attempts` (3) failures of the same content the file is
  left alone (WARN "giving up on …") by every trigger except a manual run; changed content starts
  a new count, and a successful ingest deletes the `.failed` sidecar. List the poison files with
  `find ~/ingest/staging -name '*.failed'`.

A document's text is read a block at a time (1,000,000 characters, filled across as many reads as
it takes) and each block goes to the 2048/256 splitter. Until ingest-watcher#8 each single read
was split instead, and Tika hands text over about 1,024 characters at a time, so every chunk of a
non-HTML file (`.md`, `.txt`, RSS items) was a 1,280-character cut: one read plus the 256 carried
over. `documents_v4` has every file chunked again (below).

A file is treated as too short (under 500 characters: chunks deleted, sidecar committed, no
retry) only once the whole text has been read, so a slow parse that delivers its first few
characters in a separate read isn't mistaken for a short file.

### Document identity and dedupe

Each staged file is one document, keyed by its path relative to the staging root (payload `path`,
e.g. `wookieepedia/fandom.com/wiki/Han_Solo.html`); `source` is the top-level staging directory.
On a changed file `IngestionService` upserts the new version's chunks under ids derived from
`path#sha256#chunkIndex`, then deletes every other point with that `path`, so a re-fetched page
replaces its old chunks instead of adding a new copy. A failed ingest deletes whatever it had
written and leaves the previous version searchable.

A chunk text (`text_hash`, SHA-256) repeated within one document is stored once (metric
`ingest.segments.deduplicated`). Chunks are **not** deduplicated across documents (since
2026-11-22, ingest-watcher#4). That skipped a chunk already stored for another document, which
gave it to whichever document came first, and the rest lost it when that document changed or was
deleted. It also saved almost nothing once HTML was reduced to the article body: 14 of 5,314
chunks. `text_hash` is still written and indexed.

HTML is reduced to the article body before chunking (`DocumentParser`: MediaWiki
`div.mw-parser-output`, else InfoQ's `div.article__data` — every one on the page, since podcasts
split summary and transcript — else `main`/`article`, with nav/header/footer/TOC/nav boxes removed).
HTTrack query-variant files (`<name><4 hex>.html` next to `<name>.html`) are skipped by the scanner.

Skipped by extension: images, media, archives, `.pdf` (ingest-watcher#3), `.tsv` (the IMDb dumps,
gigabytes each), `.js`/`.css`, logs and temp files. `.csv` is read as text, one row per line,
up to `ingest.csv-max-bytes` (20 MB); a bigger one is a data dump, not a document.

`ChunkStore.ensureCollection` runs at startup. It creates the collection if it is missing
(vectors on disk, int8 scalar quantization kept in RAM, 4 segments) and keyword payload indexes on
`path`, `text_hash` and `source`. Delete-by-path, delete-by-source and the source facet depend on
these indexes.

Before this scheme, the old `documents` collection grew to 31M points, about 70–80% of them
duplicates: wiki chrome repeated on every page, HTTrack variants, and a full copy per re-crawl.
Searching it became disk-bound, taking 45–60 s per query. Don't point this app back at
`documents`; its points have no `path` to delete by.

The sidecar (`<file>.sha256`) holds `<collection> <sha256>`. Sidecars written before this change
(bare hash) or for another collection don't match, so the first start against a new collection
re-ingests everything.

### What is embedded (cluster-build#18)

Each chunk's vector is AllMiniLM's embedding of `<document title>\n<chunk>` (`ChunkText`); the
payload's `text_segment` is the chunk alone, which is what the router's reranker and models read.
The title is the file name without its extension (`_` read as a space; an `index.*` page takes its
folder's name), or for an RSS item its `# Title` heading. Measured on the golden documents questions
(evals `experiments/chunk_context.py`): R@1 0.48 → 0.58, MRR 0.61 → 0.69. Adding the document's
summary too gained nothing, so the summary isn't embedded.

The title comes only from what a point's payload holds, so a collection can be re-embedded from
its points without re-parsing or new summaries: `CollectionReembedLiveTest` (test sources, a tool
that runs only with `REEMBED_FROM`/`REEMBED_TO` set) copies one collection into another with new
vectors, keeping ids and payloads, and can run again to catch up. `documents_v3` was filled that
way from `documents_v2` on 2026-11-28, with `ingest.carried-over-collections=documents_v2` so the
staging tree wasn't ingested again. On 2026-12-11 the sidecars were retagged on mini3 (`sed` over
`*.sha256`: `documents_v2 ` to `documents_v3 ` at the start) and the setting was removed.

### documents_v4: every file chunked again (ingest-watcher#8)

`documents_v3` kept the 1,280-character cuts of every non-HTML file ingested before the fix.
`StagingRechunkLiveTest` (test sources, a tool that runs only with `RECHUNK_STAGING` set) filled
`documents_v4` on defiant from an rsync copy of mini3's staging tree, 2026-12-15: it runs the real
`IngestionService` and `StagingScanner` over the copy, takes each document's summary and keywords
from the old collection by path instead of asking Apple's model again, and writes its sidecars in
the copy only, so a second run after another rsync does just what changed. 576,641 files, 0
errors, about 2 h 20 min; 760,072 chunks against 993,895 (the wikis' chunks are now up to 2,048
characters, Arrowverse's HTML is unchanged). ingest-watcher writes `documents_v4` since
2026-12-16, and the alias `documents` the router reads was moved to it the same day
(`cluster-build/ops/qdrant/alias.py`; the golden questions scored the same on both, MRR 0.70
against 0.69). The setting `ingest.carried-over-collections=documents_v3` bridged the switch;
then mini3's sidecars were retagged (`perl -pi` over `*.sha256` and `*.failed`: `documents_v3 `
to `documents_v4 ` at the start) and it was removed. `documents_v3` is kept for rollback.

<!-- docdrift: ignore documents_v3 -->

### Staging dir on another drive (symlink)

`~/ingest/staging` may be a symlink (currently → `/Volumes/Shuttle/ingest/staging`). The app resolves
it with `toRealPath()` at startup, because `Files.walk`/`walkFileTree` do **not** follow a symlink
at the start path — unresolved, no per-source directory is watched and the startup scan does
nothing, while manual runs (which start one level down) still work. If the drive is not mounted,
startup fails with a clear "dangling symlink or unmounted volume" error and launchd's `KeepAlive`
retries every 30s.

### After a JDK change on mini3: Full Disk Access

The staging and wikidump folders are on an external drive, and macOS lets a process touch files
there only after the user allows it, per program: the permission belongs to the `java` binary
that runs ingest-watcher (and covers the fetch scripts it starts). `run.sh` calls `/usr/bin/java`,
which picks the **newest JDK installed** in `/Library/Java/JavaVirtualMachines`, so installing a
JDK changes the binary and the permission is gone. A normal deploy (a new jar) keeps it.

Without it, every fetch script blocks on a permission prompt nobody answers. That happened
2026-11-12 → 11-14: after the move to Corretto 27, all 52 fetches hung until the timeout killed
them, and no feed updated for two days.

- **Fix:** on mini3's screen, System Settings → Privacy & Security → Full Disk Access → **+** →
  the new binary (e.g. `/Library/Java/JavaVirtualMachines/amazon-corretto-27.jdk/Contents/Home/bin/java`;
  Cmd-Shift-G to type the path), then restart ingest-watcher. Updates from the same vendor likely
  keep the permission (macOS matches the code signature); a different vendor never does.
- **Detection:** `StagingAccessCheck` writes a test file into each `ingest.access-check.dirs`
  folder from a child process at startup. A write that doesn't finish in 15 s is `blocked`, with
  the binary to grant named in the log (ERROR), on `GET /ingest/access`, and in a red banner on the
  dashboard. `restart.sh` (and so `deploy.sh`) waits for the result and exits 1 if a folder isn't
  writable.

### Fetch lanes

Fetches run one at a time per lane: a quick lane (RSS) and a long-running lane (HTTrack mirrors,
`fetch.long-running-sources`). A source already queued or running is not queued again (the API
answers "already queued or running"), and every fetch has a timeout, so a hung script can't wedge a
lane or build a backlog of duplicate requests.

## Wiki sources: Fandom database dumps

`memory-alpha`, `wookieepedia` and `marvel-database` come from each wiki's **"Current pages" XML
dump** (linked from `https://<wiki>.fandom.com/wiki/Special:Statistics`), not from HTTrack. As of
2026-10 Fandom answered the HTTrack crawler with 403s (Memory Alpha's Oct 1 run: 258 of 261 links
refused), and the 3-link-deep crawl had only ever reached part of each wiki — about half of Memory
Alpha's pages (e.g. `IDIC`) had dropped out of staging. `arrowverse` stays on its existing HTTrack pages
for good: the wiki is effectively frozen and its dump (2025-10-26) is archived in S3 Glacier
(`DEEP_ARCHIVE`, 403 on download). It is not scheduled; `feeds/arrowverse.sh` keeps the crawl for a
manual run and notes the dump-based alternative.

**How updates arrive.** Each wiki's dump always lives at the same URL
(`https://s3.amazonaws.com/wikia_xml_dumps/<x>/<xx>/<dbname>_pages_current.xml.7z`, in the feed
scripts); a new dump overwrites the file. `scripts/fetch-wikidump.sh <source> <url>` (run by the
monthly crontab entry via `FetchService`, long-running lane) does a HEAD request and stops if the
ETag matches the last one it converted (`~/ingest/wikidump/<source>/etag`); otherwise it downloads
the dump there and runs the converter into `~/ingest/staging/<source>` with `--prune`. Dumps are
generated on request, not on a schedule, so most monthly runs are no-ops.

`scripts/wikidump/convert_dump.py` turns a dump into one Markdown file per article:

- Output: `<source>/<Title>.md` per article (namespace 0, no redirects or stubs) — `# Title`, then
  infobox facts as `Field: value` lines, then the text with Markdown headings. Tika reads `.md` as
  plain text (`DocumentParserTest`).
- Only changed articles are rewritten, so a newer dump re-ingests just those; `--prune` deletes
  articles that are gone from the dump (their chunks are removed by the next reconcile, see
  "Deleted and failed files").
- `.7z` dumps are extracted to a temp file and streamed, so dump size isn't limited by memory.
- Tests: `cd scripts/wikidump && python -m unittest`.

One-time setup on mini3 (the script expects these paths; override with `WIKIDUMP_PYTHON` /
`WIKIDUMP_CONVERTER`):

```bash
scp -r scripts/wikidump scripts/fetch-wikidump.sh brian@10.0.1.248:~/ingest/scripts/
ssh brian@10.0.1.248 'mkdir -p /Volumes/Shuttle/ingest/wikidump && ln -s /Volumes/Shuttle/ingest/wikidump ~/ingest/wikidump'
ssh brian@10.0.1.248 'python3 -m venv ~/ingest/wikidump-venv && WITHOUT_EXTENSION=1 ~/ingest/wikidump-venv/bin/pip install -r ~/ingest/scripts/wikidump/requirements.txt'
```

**Storage:** downloaded dumps (`~/ingest/wikidump/<source>/`, ~570 MB for the three) and each
dump's temporary extraction (several GB, created next to the dump and deleted after conversion)
live on the Shuttle drive via the `~/ingest/wikidump` symlink — mini3's system disk is small. Like
`staging`, a dangling symlink (drive not mounted) makes `fetch-wikidump.sh` stop with an error
instead of writing to the system disk.

`WITHOUT_EXTENSION=1` installs mwparserfromhell's pure-Python parser (its C extension needs a
compiler). Converting a big wiki takes a while on mini3, but only when a new dump appears.

## Crontab

The server crontab triggers fetches via HTTP POST. All times are **US Eastern local time** (mini3
runs on `America/New_York`, so cron follows DST).
See `scripts/crontab.txt` for the full schedule. Install with:

```bash
crontab ~/ingest/scripts/crontab.txt
```

Cadence groups: most feeds run every 4h or daily; 6 doc-mirror sources (`spring-docs`,
`langchain4j-docs`, `baeldung`, `anthropic-doc`, `qdrant-doc`, `spring-ai-docs`) run weekly
(Sunday); 3 wikis (`memory-alpha`, `wookieepedia`, `marvel-database`) check their database dump
monthly (1st) — see "Wiki sources". `arrowverse` is deliberately **not scheduled** (its line is
commented out): its HTTrack pages are kept as-is and only re-crawled by hand.
The dashboard (`static/index.html`, `STALE_HOURS` map) flags a source stale based
on its own cadence, not a flat threshold — a weekly doc mirror isn't "stale" just because it's a
few days old. Adding a new feed at a non-default cadence (not every-4h or daily) means adding it
to `STALE_HOURS` too, or it falls back to the 27h daily default and will falsely show stale.
A source left out of the crontab on purpose goes in the dashboard's `UNSCHEDULED` set instead
(currently `arrowverse`): it's shown with a blue "manual" dot, never flagged stale, and counted
separately from "fresh" in the summary. The dump wikis keep their monthly threshold because
`fetch-wikidump.sh` stamps `last_run` on every successful check, even when the dump is unchanged.

## Adding a new feed

### 1. Create the feed script

Add `scripts/feeds/{source}.sh`. It must call one of the base scripts:

**RSS feed:**
```bash
#!/bin/bash
~/ingest/scripts/fetch-rss.sh https://example.com/feed.xml ~/ingest/staging/{source}
```
Each item becomes its own document after the fetch (see "RSS history" below); `feed.xml` itself
is not ingested.

**RSS feed whose items are only summaries — fetch the full articles** (`infoq-ai`, `infoq-java`):
```bash
#!/bin/bash
~/ingest/scripts/fetch-rss-articles.sh https://feed.infoq.com/java/ ~/ingest/staging/{source}
```
It reads the feed (not staged) and saves the page behind each item link as
`<url path with / → ->.html`, skipping pages already on disk, 3 s apart (InfoQ's `Crawl-delay`;
optional third argument). It writes `last_run` and exits 0 unless the feed can't be read, or every
page failed and nothing is staged; a failed page is simply retried on the next run. Fine on the
quick lane: a daily run downloads only the new items (InfoQ feeds carry 5–15).

**HTTrack mirror:**
```bash
#!/bin/bash
~/ingest/scripts/fetch-httrack.sh {source} "https://example.com/docs/" \
  -O ~/ingest/staging/{source} -r2 +*.html --mirror --robots=0
```

Don't add a `curl …/ingest/run/{source}` line: ingestion of the mirrored files is automatic (see
below), and a trailing `curl` would also replace the script's exit status with `curl`'s, hiding a
failed mirror from `FetchService`. Add the new source to `fetch.long-running-sources` instead.

> The post-fetch ingest (runs when the script exits 0) and the periodic sweep pick up the new
> files, so feed scripts need no explicit ingest call and a new source needs no app restart.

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

Add a line to `scripts/crontab.txt` (times are US Eastern local time):

```
0 5 * * *    curl -s -X POST http://localhost:8081/ingest/fetch/{source}
```

Reinstall on the server:
```bash
crontab ~/ingest/scripts/crontab.txt
```

## RSS history: one document per feed item

`fetch-rss.sh` replaces `<source>/feed.xml` on every fetch, so the file only ever holds the
current window. After each successful fetch, `FeedSplitter` (in `FetchService`, before the
post-fetch ingest) parses `feed.xml` with Rome and writes each item as
`<source>/items/<id>.md` (ingest-watcher#2):

- **Id:** the first 16 hex characters of the SHA-256 of the item's guid, else its link, else its
  title. A re-fetched item keeps its file, and an item already written is never rewritten.
- **File:** `# Title`, then `Source:`, `Published:` (RFC 3339 UTC; the publish or update time,
  else the time it was first seen), `Link:`, `Author:` and `Categories:` lines, then the item's
  content or description (whichever is longer), reduced from HTML to text (`FeedItem`).
- **Payload:** every chunk of an item carries `published_at` and `link` (rag-common's
  `RagContract`). `published_at` has a datetime index (`DATETIME_INDEXED`), so a reader can filter
  on "published since yesterday". An item is a document however short it is (the 500-character
  floor doesn't apply to `<source>/items/*.md`).
- **Retention:** items published more than `ingest.rss.retention-days` (90) ago are not written,
  and existing ones are deleted after each fetch of their feed, along with their points. A feed
  that is no longer fetched keeps its items.
- **The old feed document:** `StagingScanner` skips `<source>/feed.xml`. The points it left from
  before items existed are removed the first time that feed is split (`IngestionService.forget`).
  A `feed.xml` deeper in a mirror is an ordinary page.
- **Failure:** a feed Rome can't parse is logged (WARN) and leaves the items as they were.

**Dated HTML pages (Ai-router#31):** a page fetched whole (`fetch-rss-articles.sh`, a mirror)
gets the same `published_at` and `link` when it says when it was published:
`article:published_time` (Baeldung), an `itemprop="datePublished"` element, or a JSON-LD
`datePublished` (InfoQ), with the link from `<link rel="canonical">` or `og:url`
(`DocumentParser.pageHeader`). Undated pages get neither. These pages aren't pruned by
`ingest.rss.retention-days`. Pages already ingested get the fields only once they are re-ingested
with their `.sha256` sidecars deleted (unchanged content is otherwise skipped).

With `ingest.afm.enabled`, each item gets its own summary and keywords, about 2.3 s per new item.
This fixes the one-summary-per-whole-feed problem from ingest-watcher#1.

## Summaries and keywords (Apple's on-device model, off by default)

With `ingest.afm.enabled=true`, `DocumentAnnotator` asks the router's `apple` model two plain-text
questions about each new or changed document's first chunk: a one-sentence summary (at most 25
words, naming who or what it is about) and up to six proper names and key terms. The answers are
tidied (no `**`, "Summary:" labels or quotes) and written to every chunk of that document as
`summary` and `keywords` (rag-common's `RagContract`). Plain text, not `--schema`: `fm serve`
doesn't reliably honor `max_tokens` with guided generation (spock#2).

- **Cost:** ~1.1 s a question, so ~2.3 s a document, on the ingest thread. Hence per document, not
  per chunk, and the big wiki sources excluded. A backfill of the whole collection (971K chunks at the time) per chunk
  would take weeks; only documents that missed their fields in an outage are backfilled (below).
- **Failure:** any failure leaves that field out; ingest never fails or waits on it. A refusal
  (the router answers `finish_reason: content_filter` when Apple's safety guardrails trip,
  Ai-router#26) or an empty answer is final. But when the model couldn't be reached (router or
  Apple backend down, an HTTP error, a timeout: `RouterAppleClient.Outcome.UNAVAILABLE`), the
  keywords question is skipped and the document is queued in `~/ingest/status/afm-backfill.txt`
  (`source<TAB>path`). Every `ingest.afm.backfill-interval-minutes` (30), `AnnotationBackfill`
  takes up to `ingest.afm.backfill-batch` (100) of them, reads each one's first chunk from Qdrant
  (`ChunkStore.firstChunk`), asks again, and adds the fields to all its chunks
  (`ChunkStore.setFields`). A document gone from Qdrant is dropped; while the model is still out
  of reach the pass stops and keeps the rest.
- **Reader:** nothing reads the fields yet. A router experiment (keyword filter or snippets) is
  what decides whether they pay off (ingest-watcher#1).

## Source layout

```
src/main/java/net/blantz/ingest/
├── IngestWatcherApplication.java
├── feed/
│   ├── FeedItem.java                One RSS/Atom item as <source>/items/<id>.md; reads its header
│   └── FeedSplitter.java            After a fetch: feed.xml → item files, prunes old items
├── afm/
│   ├── AnnotationBackfill.java      Asks again for documents that missed their fields in an outage
│   ├── DocumentAnnotator.java       Summary + keywords per document (off by default), paced
│   └── RouterAppleClient.java       One plain-text question to the router's `apple` alias
├── hash/
│   └── ChangeDetector.java          SHA-256 sidecar (check → ingest → commit); skips unchanged files;
│                                    `.failed` sidecar counts failed attempts per content
├── parser/
│   ├── DocumentParser.java          HTML → article body (jsoup); everything else via Apache Tika
│   └── TimeLimitedReader.java       Total time budget for a Tika parse (open + reads)
├── service/
│   ├── FetchService.java            Runs feeds/{source}.sh async on two lanes (quick / long-running),
│   │                                dedupes queued sources, enforces timeouts, then ingests the
│   │                                fetched files; updates activity tracker
│   ├── ChunkText.java               A document's title, and the text a chunk is embedded as
│   └── IngestionService.java        Embeds text chunks; replaces a document's chunks by path;
│                                    skips already-stored chunk texts; per-file striped locks
├── store/
│   └── ChunkStore.java              Qdrant: ensure collection + indexes, upsert, delete-by-path,
│                                    text-hash lookup
├── status/
│   ├── IngestActivityTracker.java   Thread-safe active-file + active-fetch state + log
│   ├── StagingAccessCheck.java      Startup write check of the staging folders from a child
│   │                                process (macOS permission after a JDK change); /ingest/access
│   ├── IngestStatusController.java  REST endpoints: /ingest/status, /ingest/activity,
│   │                                /ingest/fetch-scripts, /ingest/fetch/{source},
│   │                                /ingest/run/{source}
│   └── IngestStatusService.java     Writes {source}.last_run timestamp files
└── watcher/
    └── StagingScanner.java          Startup scan, runSource, post-fetch ingestRecentlyModified
                                     and the periodic sweep (all share ingestTree: skips
                                     hts-cache/excluded subtrees, survives unreadable and
                                     race-deleted files)
    StagingReconciler.java           Startup + periodic pass over the sidecars: removes deleted
                                     files' points, retries failed files; removes the points of
                                     deleted source folders
```

## API endpoints

| Path | Method | Purpose |
|---|---|---|
| `/` | GET | Dashboard UI |
| `/ingest/status` | GET | Map of source → last_run timestamp |
| `/ingest/activity` | GET | Active file, active fetch, recent log |
| `/ingest/access` | GET | Startup staging write check: `{checkedAt, ok, java, dirs[{dir, state, detail}]}` (`state`: ok / blocked / failed) |
| `/ingest/fetch-scripts` | GET | List of sources with a feed script |
| `/ingest/fetch/{source}` | POST | Trigger fetch for a source (async) |
| `/ingest/run/{source}` | POST | Re-ingest all staged files for a source |
| `/actuator/health` | GET | Spring health check |

## Licence headers

Every new file carries the licence notice (cluster-build#55; the rule is in `~/git/ai/CLAUDE.md`,
"Licence headers on every new file"). Java: Spotless adds it on compile. Shell, Python, JavaScript
and TypeScript: add `# SPDX-License-Identifier: GPL-3.0-or-later` and
`# Copyright (C) 2026 Brian Lantz` (`//` in JS/TS) after any `#!` line, or run
`python3 ../cluster-build/ops/lint/licence_headers.py apply .`. CI's lint fails a push without them.
