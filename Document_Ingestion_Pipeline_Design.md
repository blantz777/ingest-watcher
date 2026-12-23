# Document Ingestion Pipeline Design

**Ai-Router Cluster — Automated RAG Knowledge Base Population (June 2026)**

> **Status:** original design, implemented as `ingest-watcher`. For the current behaviour
> (collection `documents_v2`, dedupe by path, fetch lanes, wiki dumps, deploy) see `CLAUDE.md`.

---

## 1. Overview

This document describes a two-stage automated ingestion pipeline that:

1. **Fetches** content from websites and remote directories into a local staging area using standard tools (HTTrack, rclone, wget, RSS fetch scripts)
2. **Ingests** staged files into Qdrant via chunking, embedding, and upsert — populating the RAG knowledge base that `FastAgent`, `RagAgent`, `PlannerAgent`, and `CoderAgent` query at inference time

The pipeline runs on **mini3**, an Intel Mac Mini (`10.0.1.248`) with no inference duties. The Qdrant instance on the NAS at `10.0.0.254:6334` (gRPC) is already operational and used by the router's content retriever.

---

## 2. Architecture

```
┌─────────────────────────────────────────────────────────┐
│                  mini3  (10.0.1.248)                    │
│                                                         │
│  ┌──────────────┐    ┌──────────────────────────────┐   │
│  │  Fetch Layer │    │     Ingestion Watcher        │   │
│  │              │    │                              │   │
│  │  HTTrack     │───▶│  FileWatcher (WatchService)  │   │
│  │  rclone      │    │  Parser (Tika ParsingReader) │   │
│  │  wget        │    │  Chunker (2048c / 256c ovlp) │   │
│  │  RSS scripts │    │  Embedder (AllMiniLmL6V2)    │   │
│  └──────────────┘    │  Qdrant Upsert (gRPC)        │   │
│         │            └──────────────┬───────────────┘   │
│         ▼                           │                   │
│   ~/ingest/staging/                 ▼                   │
│                            Qdrant  10.0.0.254:6334      │
└─────────────────────────────────────────────────────────┘
```

### Flow

1. Cron jobs trigger fetch tools on a per-source schedule
2. Fetch tools write files to `~/ingest/staging/<source-name>/`
3. Java `WatchService` detects new/modified files
4. Each file is parsed to plain text via Tika `ParsingReader` (streaming), chunked, embedded, and upserted to Qdrant
5. A hash sidecar file (`.sha256`) prevents re-ingesting unchanged content

---

## 3. Source Catalog

### 3.1 Java / Development

| Source | URL | Fetch Method | Schedule | Format |
|---|---|---|---|---|
| Spring Boot Docs | `https://docs.spring.io/spring-boot/docs/current/reference/html/` | HTTrack `-r2` | Weekly | HTML |
| Baeldung | `https://www.baeldung.com/` | HTTrack `-r2 +*.html` | Weekly | HTML |
| LangChain4j Docs | `https://docs.langchain4j.dev/` | HTTrack `-r3` | Weekly | HTML |
| Ollama Docs | `https://ollama.com/docs` | wget recursive | Weekly | HTML |
| Anthropic Docs | `https://docs.anthropic.com/` | HTTrack `-r3` | Weekly | HTML |
| Qdrant Docs | `https://qdrant.tech/documentation/` | HTTrack `-r2` | Weekly | HTML |

### 3.2 Apple / Mac

| Source | URL | Fetch Method | Schedule | Format |
|---|---|---|---|---|
| 9to5Mac | `https://9to5mac.com/feed/` | RSS feed | Daily | XML→TXT |
| MacRumors | `https://www.macrumors.com/macrumors.xml` | RSS feed | Daily | XML→TXT |
| Macworld | `https://www.macworld.com/feed` | RSS feed | Daily | XML→TXT |
| AppleInsider | `https://appleinsider.com/rss/news/` | RSS feed | Daily | XML→TXT |

### 3.3 Sci-Fi

| Source | URL | Fetch Method | Schedule | Format |
|---|---|---|---|---|
| Memory Alpha (Star Trek) | `https://memory-alpha.fandom.com/wiki/` | HTTrack scoped | Monthly | HTML |
| Wookieepedia (Star Wars) | `https://starwars.fandom.com/wiki/` | HTTrack scoped | Monthly | HTML |
| Arrowverse Wiki (DC TV) | `https://arrow.fandom.com/wiki/` | HTTrack scoped | Monthly | HTML |
| Tor.com | `https://www.tor.com/` | HTTrack `-r2` | Weekly | HTML |

> **Note on fandom wikis:** Scope HTTrack to the `/wiki/` namespace only. The ingestion watcher automatically skips files whose names start with `Category_`, `Portal_`, `Special_`, `Talk_`, `File_`, `Template_`, `User_`, or `Help_` — these are navigation pages with no prose content. HTTrack also saves JavaScript resource files with `.html` extensions (e.g. `ext.fandom.DatacenterPreference.html`); these are filtered by detecting a dot in the filename stem before `.html`.

### 3.4 Current News

| Source | URL | Fetch Method | Schedule | Format |
|---|---|---|---|---|
| Reuters | `https://feeds.reuters.com/reuters/topNews` | RSS feed | Every 4h | XML→TXT |
| BBC News | `https://feeds.bbci.co.uk/news/rss.xml` | RSS feed | Daily | XML→TXT |
| Ars Technica | `https://feeds.arstechnica.com/arstechnica/index` | RSS feed | Daily | XML→TXT |
| Hacker News | `https://news.ycombinator.com/rss` | RSS feed | Daily | XML→TXT |
| Simon Willison's blog | `https://simonwillison.net/atom/everything/` | RSS feed | Daily | XML→TXT |

### 3.5 Entertainment News

| Source | URL | Fetch Method | Schedule | Format |
|---|---|---|---|---|
| Hollywood Reporter | `https://www.hollywoodreporter.com/feed/` | RSS feed | Daily | XML→TXT |
| Deadline | `https://deadline.com/feed/` | RSS feed | Daily | XML→TXT |

> **Note on IMDB:** IMDB's public TSV datasets (`datasets.imdbws.com`) were evaluated and excluded. The files contain purely numeric relational data (IDs, ratings, vote counts) with no prose text — they produce meaningless embeddings that dominate the vector collection with noise. Do not ingest TSV files; `.tsv` is in the extension blocklist.

---

## 4. Fetch Layer

### 4.1 HTTrack (Site Mirroring)

Install: `brew install httrack` (or `apt install httrack` on the Intel Mini running Linux)

Site mirrors are kicked off via `~/ingest/scripts/fetch-httrack.sh` rather than calling `httrack` directly. The script wraps the common flags (mirror mode, robots bypass, file type filters) and takes the URL and output directory as arguments:

```bash
~/ingest/scripts/fetch-httrack.sh <url> <output-dir> [depth] [extra-filters...]

# Examples:
~/ingest/scripts/fetch-httrack.sh \
  "https://docs.spring.io/spring-boot/docs/current/reference/html/" \
  ~/ingest/staging/spring-docs

~/ingest/scripts/fetch-httrack.sh \
  "https://memory-alpha.fandom.com/wiki/Main_Page" \
  ~/ingest/staging/memory-alpha \
  3 \
  "+memory-alpha.fandom.com/wiki/*" \
  "-memory-alpha.fandom.com/wiki/Special:*" \
  "-memory-alpha.fandom.com/wiki/User:*" \
  "-memory-alpha.fandom.com/wiki/Talk:*"
```

HTTrack creates `hts-cache/` subdirectories and `hts-log.txt` files alongside mirrored content. The ingestion watcher skips both automatically — `hts-cache` is in the directory blocklist and `hts-log.txt` is in the filename blocklist.

### 4.2 RSS Feed Fetcher (shell)

A simple shell script using `curl` + `xmllint` to extract article text from RSS feeds:

```bash
#!/bin/bash
# fetch-rss.sh <feed-url> <output-dir>
FEED=$1
OUTDIR=$2
mkdir -p "$OUTDIR"
DATE=$(date +%Y%m%d_%H%M)
curl -s "$FEED" | xmllint --xpath "//item/title/text() | //item/description/text()" - \
  > "$OUTDIR/feed_${DATE}.txt" 2>/dev/null
```

Files are named `feed_YYYYMMDD_HHMM.txt`. The SHA-256 change detector ensures only new feed snapshots are re-ingested.

### 4.3 rclone (Remote Directories — S3, Drive, SFTP, SMB)

```bash
# Install
brew install rclone

# Configure a remote (interactive)
rclone config

# Sync a remote directory to staging
rclone sync remote:path/to/docs ~/ingest/staging/remote-docs \
  --include "*.md" --include "*.txt" --include "*.html"

# Ongoing incremental sync (cron-friendly)
rclone copy remote:path/to/docs ~/ingest/staging/remote-docs \
  --include "*.md" \
  --transfers=4 \
  --log-level INFO
```

Supported remotes include: S3, Google Drive, Dropbox, OneDrive, SFTP, SMB/CIFS, WebDAV, Box, Azure Blob, and 60+ others.

> **Note:** Do not include PDF, ZIP, or binary formats unless you have confirmed they contain extractable text. The watcher skips `.pdf`, `.zip`, `.gz`, `.bin`, `.db`, `.sqlite` by extension.

### 4.4 wget (Scoped Site Sections)

```bash
wget --recursive \
     --no-parent \
     --accept "*.html,*.txt,*.md" \
     --reject "*.css,*.js,*.png,*.jpg,*.gif,*.svg,*.ico,*.woff,*.woff2" \
     --convert-links \
     --directory-prefix=~/ingest/staging/apnews \
     --wait=1 \
     https://apnews.com/hub/technology
```

---

## 5. Ingestion Watcher Service

A lightweight Spring Boot application (`~/git/ai/ingest-watcher`) that watches the staging directory and ingests new/changed files into Qdrant.

### 5.1 Dependencies (build.gradle)

```groovy
// dependencyManagement { imports { mavenBom 'dev.langchain4j:langchain4j-bom:1.24.0' } }
implementation 'dev.langchain4j:langchain4j'
implementation 'net.blantz:rag-common:1.0.1-SNAPSHOT'   // embedding model + splitter + Qdrant contract
implementation 'dev.langchain4j:langchain4j-qdrant'
implementation 'org.apache.tika:tika-core:2.9.2'
implementation 'org.apache.tika:tika-parsers-standard-package:2.9.2'
implementation 'org.springframework.boot:spring-boot-starter-webmvc'
implementation 'org.springframework.boot:spring-boot-starter-actuator'
```

> **Note:** The LangChain4j BOM overrides Spring Boot's Logback version. Force Logback to `1.6.6` via `resolutionStrategy` in `build.gradle` to avoid `AbstractMethodError` at startup.

### 5.2 File Filtering

The `StagingScanner` (formerly `StagingDirectoryWatcher`) applies a layered filter before handing any file to `IngestionService`. Files are skipped if any of the following match:

**Extension blocklist** — binary, archive, media, and non-prose formats:
```
.sha256 .tsv .csv .gz .zip .tar .bin .db .sqlite
.jpg .jpeg .png .gif .svg .ico .woff .woff2
.mp3 .mp4 .avi .mkv .pdf
.js .css .lst .log
```

**Directory blocklist** — anywhere in the path:
```
hts-cache
```

**Filename blocklist** — exact match (case-insensitive):
```
hts-log.txt
```

**Filename prefix blocklist** — wiki navigation/infrastructure pages:
```
Category_  Portal_  Special_  Talk_  File_
Template_  Help_    MediaWiki_ User_
```

**Structural page detection** — HTTrack saves JavaScript resource files with `.html` extensions (e.g. `ext.fandom.DatacenterPreference.html`). Any `.html` file whose stem (name before `.html`) contains a dot is treated as a JS resource and skipped.

**Minimum text length** — files where Tika extracts fewer than 500 characters are skipped. This catches remaining structural/navigation pages that slip through the filename filters.

### 5.3 Key Components

**StagingDirectoryWatcher** (historical: replaced by `StagingScanner`, which has no `WatchService`, on 2026-11-22; see CLAUDE.md "How files get ingested") — uses Java `WatchService` to monitor `~/ingest/staging/` recursively. An initial scan runs on startup via virtual thread to ingest all existing files. The watch service registers all subdirectories (excluding `hts-cache`):

```java
@Component
public class StagingDirectoryWatcher {
    @PostConstruct
    public void start() throws IOException {
        WatchService watcher = FileSystems.getDefault().newWatchService();
        Files.walk(stagingDir)
             .filter(Files::isDirectory)
             .filter(p -> !SKIP_DIRS.contains(...))
             .forEach(p -> p.register(watcher, ENTRY_CREATE, ENTRY_MODIFY));
        Thread.ofVirtual().name("ingest-watcher").start(() -> pollLoop(watcher));
        Thread.ofVirtual().name("ingest-initial-scan").start(this::initialScan);
    }
}
```

**ChangeDetector** — SHA-256 sidecar files prevent re-ingesting unchanged content. Uses streaming to avoid OOM on large files:

```java
public boolean hasChanged(Path file) {
    Path sidecar = file.resolveSibling(file.getFileName() + ".sha256");
    String current = sha256(file);   // streams with 64KB buffer
    if (Files.exists(sidecar) && Files.readString(sidecar).equals(current)) return false;
    Files.writeString(sidecar, current);
    return true;
}
```

**DocumentParser** — Apache Tika `ParsingReader` for streaming extraction. `BodyContentHandler` was avoided because it buffers the entire file into memory, causing OOM on large HTML mirrors:

```java
public Reader streamingReader(Path file) throws Exception {
    AutoDetectParser parser = new AutoDetectParser();
    Metadata metadata = new Metadata();
    metadata.set(TikaCoreProperties.RESOURCE_NAME_KEY, file.getFileName().toString());
    return new ParsingReader(parser, Files.newInputStream(file), metadata, new ParseContext());
}
```

**IngestionService** — reads the streaming `Reader` in 1 MB chunks with 256-character overlap between chunks, then splits, embeds, and upserts each chunk:

```java
private static final int CHUNK_SIZE   = 1_000_000;
private static final int MIN_TEXT_LENGTH = 500;

// Splitter uses character counts, not token counts
DocumentSplitter splitter = DocumentSplitters.recursive(2048, 256);

// Per chunk:
List<TextSegment> segments = splitter.split(Document.from(chunk)).stream()
    .map(seg -> TextSegment.from(seg.text(),
        new Metadata()
            .put("source", source)      // top-level staging subdirectory name
            .put("file", fileName)
            .put("ingested_at", Instant.now().toString())))
    .toList();
List<Embedding> embeddings = embeddingModel.embedAll(segments).content();
store.addAll(embeddings, segments);
```

**Qdrant client** — must suppress the version compatibility warning by using `QdrantGrpcClient` directly rather than the `QdrantEmbeddingStore` convenience builder:

```java
QdrantGrpcClient.Builder grpcBuilder = QdrantGrpcClient.newBuilder(host, port, false, false);
if (!apiKey.isBlank()) grpcBuilder.withApiKey(apiKey);
QdrantClient qdrantClient = new QdrantClient(grpcBuilder.build());

EmbeddingStore<TextSegment> store = QdrantEmbeddingStore.builder()
    .client(qdrantClient)
    .collectionName(collection)
    .build();
```

---

## 6. Router Integration

### 6.1 QdrantDirectRetriever

LangChain4j's `QdrantEmbeddingStore.search()` has a bug: it omits `withVectors=true` from the gRPC search request. Qdrant therefore returns points without embedded vectors, and the cosine similarity calculation fails with "vector length 0".

The router uses a custom `QdrantDirectRetriever` that bypasses `EmbeddingStoreContentRetriever` entirely and calls the Qdrant gRPC API directly:

```java
SearchPoints request = SearchPoints.newBuilder()
    .setCollectionName(collectionName)
    .addAllVector(vectorList)
    .setLimit(maxResults)
    .setScoreThreshold(minScore)
    .setWithPayload(WithPayloadSelector.newBuilder().setEnable(true).build())
    .setWithVectors(WithVectorsSelector.newBuilder().setEnable(true).build())  // critical
    .build();
List<ScoredPoint> points = qdrantClient.searchAsync(request).get();
```

**Payload parsing:** LangChain4j stores the text segment as a JSON struct under the `text_segment` key — not a plain string. Extract it correctly:

```java
Value textValue = payload.get("text_segment");
String text = textValue.hasStructValue()
    ? textValue.getStructValue()
               .getFieldsOrDefault("text", Value.getDefaultInstance())
               .getStringValue()
    : textValue.getStringValue();
```

### 6.2 Score Thresholds

**Important:** Qdrant's gRPC server-side cosine similarity scores are approximately 30% lower than scores computed client-side against the stored vectors. Thresholds must be calibrated against gRPC scores, not client-computed scores.

Current tuned thresholds (verified against live collection):

```properties
retriever.planner.max-results=5
retriever.planner.min-score=0.40

retriever.coder.max-results=5
retriever.coder.min-score=0.40

retriever.rag.max-results=8
retriever.rag.min-score=0.30

retriever.general.max-results=5
retriever.general.min-score=0.25
```

Typical scores for good matches against the current collection: 0.30–0.40. A score above 0.40 is a strong match.

### 6.3 Retriever Assignment

| Agent | Retriever | Notes |
|---|---|---|
| PlannerAgent | `plannerRetriever` | minScore=0.40 — technical docs only |
| CoderAgent | `coderRetriever` | minScore=0.40 — code/API docs only |
| RagAgent | `ragRetriever` | minScore=0.30 — broad knowledge base queries |
| FastAgent | `generalRetriever` | minScore=0.25 — opportunistic context |
| StrongAgent | `generalRetriever` | minScore=0.25 — opportunistic context |

---

## 7. Cron Schedule

Add to `crontab -e` on mini3:

```cron
# News RSS — every 4 hours
0 */4 * * *  ~/ingest/scripts/fetch-rss.sh https://feeds.reuters.com/reuters/topNews ~/ingest/staging/reuters
0 */4 * * *  ~/ingest/scripts/fetch-rss.sh https://feeds.bbci.co.uk/news/rss.xml ~/ingest/staging/bbc
0 */4 * * *  ~/ingest/scripts/fetch-rss.sh https://feeds.arstechnica.com/arstechnica/index ~/ingest/staging/arstechnica

# Mac / Apple RSS — daily
0 7 * * *    ~/ingest/scripts/fetch-rss.sh https://9to5mac.com/feed/ ~/ingest/staging/9to5mac
0 7 * * *    ~/ingest/scripts/fetch-rss.sh https://www.macrumors.com/macrumors.xml ~/ingest/staging/macrumors
0 7 * * *    ~/ingest/scripts/fetch-rss.sh https://www.macworld.com/feed ~/ingest/staging/macworld
0 7 * * *    ~/ingest/scripts/fetch-rss.sh https://appleinsider.com/rss/news/ ~/ingest/staging/appleinsider

# Entertainment RSS — daily
0 8 * * *    ~/ingest/scripts/fetch-rss.sh https://deadline.com/feed/ ~/ingest/staging/deadline
0 8 * * *    ~/ingest/scripts/fetch-rss.sh https://www.hollywoodreporter.com/feed/ ~/ingest/staging/thr

# Dev/AI RSS — daily
0 6 * * *    ~/ingest/scripts/fetch-rss.sh https://news.ycombinator.com/rss ~/ingest/staging/hackernews
0 6 * * *    ~/ingest/scripts/fetch-rss.sh https://simonwillison.net/atom/everything/ ~/ingest/staging/simonwillison

# Site mirrors — weekly (Sunday 2am)
0 2 * * 0    ~/ingest/scripts/fetch-httrack.sh "https://docs.spring.io/spring-boot/docs/current/reference/html/" ~/ingest/staging/spring-docs
0 2 * * 0    ~/ingest/scripts/fetch-httrack.sh "https://docs.langchain4j.dev/" ~/ingest/staging/langchain4j-docs 3
0 2 * * 0    ~/ingest/scripts/fetch-httrack.sh "https://www.baeldung.com/" ~/ingest/staging/baeldung
0 2 * * 0    ~/ingest/scripts/fetch-httrack.sh "https://docs.anthropic.com/" ~/ingest/staging/anthropic-docs 3
0 2 * * 0    ~/ingest/scripts/fetch-httrack.sh "https://qdrant.tech/documentation/" ~/ingest/staging/qdrant-docs
0 2 * * 0    ~/ingest/scripts/fetch-httrack.sh "https://docs.spring.io/spring-ai/reference/" ~/ingest/staging/spring-ai-docs

# Fandom wikis — monthly (1st of month, 3am)
0 3 1 * *    ~/ingest/scripts/fetch-httrack.sh "https://memory-alpha.fandom.com/wiki/Main_Page" ~/ingest/staging/memory-alpha 3 "+memory-alpha.fandom.com/wiki/*" "-memory-alpha.fandom.com/wiki/Special:*" "-memory-alpha.fandom.com/wiki/User:*" "-memory-alpha.fandom.com/wiki/Talk:*"
0 3 1 * *    ~/ingest/scripts/fetch-httrack.sh "https://starwars.fandom.com/wiki/Main_Page" ~/ingest/staging/wookieepedia 3 "+starwars.fandom.com/wiki/*" "-starwars.fandom.com/wiki/Special:*" "-starwars.fandom.com/wiki/User:*" "-starwars.fandom.com/wiki/Talk:*"
0 3 1 * *    ~/ingest/scripts/fetch-httrack.sh "https://arrow.fandom.com/wiki/Arrowverse_Wiki" ~/ingest/staging/arrowverse 3 "+arrow.fandom.com/wiki/*" "-arrow.fandom.com/wiki/Special:*"
```

---

## 8. Qdrant Collection Strategy

### Option A — Single Collection (current)
All content in the `documents` collection. Simplest. No code changes to the router. Retriever relies on semantic similarity alone to find relevant segments across all sources.

### Option B — Per-Category Collections
Separate collections: `docs-dev`, `docs-scifi`, `docs-news`, `docs-mac`. More control over retrieval scope; requires router changes to select the right collection per query intent.

**Recommendation:** Stay with Option A (single collection). The score thresholds naturally filter by relevance. Migrate to Option B if retrieval quality degrades significantly as volume grows.

---

## 9. Deployment Steps

1. Set up `~/ingest/staging/` directory tree on mini3
2. Install HTTrack, wget: `sudo apt install httrack wget`
3. Install rclone if using cloud remotes: `curl https://rclone.org/install.sh | sudo bash`
4. Copy fetch scripts to `~/ingest/scripts/` and `chmod +x`
5. Run initial fetches manually to validate output before scheduling
6. Build and deploy the Ingestion Watcher: `./deploy.sh` (builds through `~/git/ai/cluster-build`, copies JAR + `run.sh` to mini3, restarts the `net.blantz.ingest-watcher` launchd agent)
7. Set up crontab entries
8. Monitor Qdrant collection size via dashboard at `http://10.0.0.254:6333/dashboard`
9. Verify RAG responses via `rag` model: "Tell me about Spring Boot auto-configuration"

---

## 10. Known Issues and Workarounds

| Issue | Root Cause | Workaround |
|---|---|---|
| `AbstractMethodError` at startup | LangChain4j BOM downgrades Logback | Force `ch.qos.logback:*` to `1.6.6` via `resolutionStrategy` in `build.gradle` |
| OOM on large HTML files | `BodyContentHandler(-1)` buffers entire file | Use Tika `ParsingReader` for streaming extraction |
| OOM in SHA-256 on large files | `Files.readAllBytes()` | Stream with 64 KB buffer |
| `RESOURCE_NAME_KEY` not found | Moved to `TikaCoreProperties` in Tika 2.x | Use `TikaCoreProperties.RESOURCE_NAME_KEY` |
| gRPC "vector length 0" error | `QdrantEmbeddingStore.search()` omits `withVectors=true` | Use `QdrantDirectRetriever` calling gRPC API directly |
| Qdrant version compatibility WARN | `QdrantEmbeddingStore` builder triggers version check | Use `QdrantGrpcClient.newBuilder(host, port, false, false)` |
| 0 results despite matching content | gRPC scores ~30% lower than client-computed | Calibrate thresholds to gRPC scores (0.25–0.40 range) |
| Fandom JS files stored as `.html` | HTTrack saves all resources with `.html` extension | Skip `.html` files whose stem contains a dot |
| Wiki category pages dominate collection | Short, repetitive navigation pages embed similarly | Skip filenames starting with `Category_`, `Portal_`, etc. |
| HTTrack log/cache files ingested | HTTrack creates `hts-cache/` and `hts-log.txt` | `hts-cache` in dir blocklist; `hts-log.txt` in filename blocklist |

---

## 11. Future Enhancements

- **Rome RSS library** in the watcher service for richer article body extraction (vs. raw feed description fields)
- **Incremental fandom wiki sync** using the MediaWiki API (`action=query&list=recentchanges`) to fetch only pages changed since last run — avoids full re-crawl monthly
- **Prometheus metrics** on ingestion rate, chunk count, embedding latency — feeds into Grafana alongside router metrics
- **Dead-link detector** — periodic check that crawled URLs still return 200; prune stale segments from Qdrant by metadata `file` field
- **Category metadata** — add `category` field to `TextSegment` metadata to enable per-source filtering in retrieval queries
- **Per-collection routing** — route technical queries to a `docs-dev` collection, sci-fi queries to `docs-scifi`, etc., for better precision at scale
