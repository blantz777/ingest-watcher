# Ingest Watcher

A Spring Boot service that monitors staging directories for new content, parses documents
with Apache Tika, generates embeddings with AllMiniLM-L6-v2, and stores them in Qdrant for
RAG retrieval by the [AI Router](http://defiant.blantz.net:8080/).

Runs on mini3 (`10.0.1.248:8081`). Dashboard: [http://10.0.1.248:8081/](http://10.0.1.248:8081/)

## How it works

1. Feed scripts in `scripts/feeds/` download content into `~/ingest/staging/{source}/`
2. The post-fetch ingest (or the periodic sweep) finds new or changed files
3. Apache Tika extracts plain text; unchanged files are skipped via SHA-256 sidecars
4. Text is chunked, embedded, and upserted into Qdrant
5. A `.last_run` timestamp is written to `~/ingest/status/{source}.last_run`

## Build

Through the cluster's composite build (rag-common comes from source):

```bash
cd ~/git/ai/cluster-build
./check-all.sh ingest-watcher
./gradlew :ingest-watcher:bootJar
```

## Deploy

The service runs on mini3 as the launchd login agent `net.blantz.ingest-watcher`
(`scripts/net.blantz.ingest-watcher.plist`). From defiant:

```bash
./deploy.sh      # check + build via cluster-build, copy jar and run.sh to mini3, restart
./restart.sh     # restart only: ssh mini3 launchctl kickstart, then wait for /ingest/status
```

Feed scripts, base scripts and the crontab are not copied by `deploy.sh`; `scp` them when they
change.

## Adding a new feed

### 1. Create `scripts/feeds/{source}.sh`

**RSS:**
```bash
#!/bin/bash
~/ingest/scripts/fetch-rss.sh https://example.com/feed.xml ~/ingest/staging/{source}
```

**Site mirror (HTTrack):**
```bash
#!/bin/bash
~/ingest/scripts/fetch-httrack.sh {source} "https://example.com/docs/" \
  -O ~/ingest/staging/{source} -r2 +*.html --mirror --robots=0
```

### 2. Deploy the script

```bash
chmod +x scripts/feeds/{source}.sh
scp scripts/feeds/{source}.sh brian@10.0.1.248:~/ingest/scripts/feeds/
```

The source appears on the dashboard immediately with a Fetch button — no restart needed.

### 3. Schedule it (`scripts/crontab.txt`)

All times are US Eastern local time (the server runs on America/New_York), so cron follows DST.

```
0 5 * * *    curl -s -X POST http://localhost:8081/ingest/fetch/{source}
```

Reinstall: `crontab ~/ingest/scripts/crontab.txt`

## Scripts

| Script | Purpose |
|---|---|
| `scripts/feeds/{source}.sh` | Per-feed trigger — one file per source |
| `scripts/fetch-rss.sh` | Downloads an RSS/Atom feed via curl |
| `scripts/fetch-rss-articles.sh` | Reads an RSS feed and downloads the full page behind each new item (InfoQ) |
| `scripts/fetch-httrack.sh` | Mirrors a site with HTTrack |
| `scripts/crontab.txt` | Full cron schedule (US Eastern local times) |
| `scripts/fetch-wikidump.sh` | Downloads a Fandom XML dump and converts it to Markdown (`scripts/wikidump/`) |
| `scripts/run.sh` | Launch script for the server (run by the launchd agent) |
| `scripts/net.blantz.ingest-watcher.plist` | launchd login agent definition |

## Configuration

See `src/main/resources/application.properties`. Key settings:

| Property | Default |
|---|---|
| `ingest.staging-dir` | `~/ingest/staging` |
| `ingest.status-dir` | `~/ingest/status` |
| `fetch.script-dir` | `~/ingest/scripts/feeds` |
| `qdrant.host` | `10.0.0.254` (gRPC port 6334) |
| `qdrant.collection` | `documents_v4` |

## Exploring the codebase

This project has an [Understand Anything](https://github.com/Egonex-AI/Understand-Anything)
knowledge graph checked into `.ua/`, mapping its architecture, layers, and a guided tour of the
source. To browse it, run:

```bash
npx https://github.com/Egonex-AI/Understand-Anything/releases/latest/download/understand-anything-viewer.tgz /path/to/ingest-watcher
```

This starts a local dashboard server and prints a one-time tokenized URL to open in your
browser (the token is generated fresh per run, so there's no fixed link to bookmark here).

## Licence

This project is licensed under the GNU General Public License, version 3 or later (GPL-3.0-or-later). See [LICENSE](LICENSE).
