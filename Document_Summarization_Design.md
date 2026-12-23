# Document Summarization Design

**ingest-watcher — Per-Document Summaries for RAG Retrieval (July 2026)**

> **Status:** proposal, not implemented. Cluster hosts and models are in
> `~/git/ai/cluster-build/config/cluster.properties`.

---

## 1. Overview

`IngestionService` currently embeds raw text segments only — chunked with
`DocumentSplitters.recursive(2048, 256)`, embedded with `AllMiniLmL6V2EmbeddingModel`,
upserted directly to Qdrant. No LLM ever touches the content. This works well for
retrieval of specific facts, but gives the collection no coarse-grained signal for
"what is this document about" — every point is a fragment, not a summary.

This document proposes adding a **summarization step**: one LLM-generated summary per
ingested file, embedded and upserted as an additional Qdrant point alongside its
existing segment points. It's purely additive — the current segment path is untouched.

**Motivating idea:** batch summarization is a background, latency-insensitive workload.
It should run in isolation from the router's live-serving fleet (the M1 Ultras and the M2 Max —
see `backends.properties` in Ai-router), not compete with it. Since
`ingest-watcher` already runs unattended on mini3 (10.0.1.248), that box is
the natural home for this too — no timeout pressure, no shared GPU contention.

---

## 2. Architecture

```
┌───────────────────────────────────────────────────────────────────┐
│                        mini3  (10.0.1.248)                        │
│                                                                     │
│  ┌──────────────┐   ┌───────────────────────────────────────────┐ │
│  │  Fetch Layer │   │           Ingestion Watcher                │ │
│  │              │──▶│  FileWatcher → Parser → Chunker            │ │
│  └──────────────┘   │       │                                    │ │
│                      │       ├─▶ Embedder (AllMiniLmL6V2)         │ │
│                      │       │      → segment points  ───────┐    │ │
│                      │       │                                │    │ │
│                      │       └─▶ Summarizer (new)              │    │ │
│                      │              │  (local Ollama call)     │    │ │
│                      │              ▼                          │    │ │
│                      │       Embedder (AllMiniLmL6V2)           │    │ │
│                      │              → summary point ────────┐  │    │ │
│                      └───────────────────────────────────┼──┼────┘ │
│                                                            ▼  ▼      │
│              ┌────────────────────┐              Qdrant  10.0.0.254:6334
│              │  Ollama (local)     │◀── HTTP ────────────────┘        │
│              │  qwen2.5:3b         │                                  │
│              │  summarization only │                                  │
│              └────────────────────┘                                  │
└───────────────────────────────────────────────────────────────────┘
```

Ollama on `.248` is **not** registered in Ai-router's `backends.properties` — it is
local-only to `ingest-watcher` and never serves live chat traffic. This is the whole
point: a big HTTrack mirror or wiki dump generating hundreds of summarization calls
should never contend with the M1 Ultra / M2 Max boxes serving real requests.

---

## 3. Why per-document, not per-segment

Two shapes were considered:

- **Per-segment** — summarize each 2048-char chunk before embedding it. Would help
  most with noisy raw HTML/wiki content (see the `Category_`/`Portal_` navigation-page
  problem in `Document_Ingestion_Pipeline_Design.md` §5.2), but costs one LLM call per
  chunk — potentially thousands per HTTrack mirror — and touches the existing,
  working segment-embedding path.
- **Per-document** (chosen) — one summary per source file, generated once, stored as
  a single extra Qdrant point. Cheap (one LLM call per file, not per chunk), and it
  doesn't touch the existing segment points at all — a pure addition.

Start with per-document. Per-segment summarization is a possible future enhancement
(§8) if retrieval quality analysis shows it's needed for specific noisy sources.

---

## 4. Ollama Setup on 10.0.1.248

Ollama was previously running on this box and has since been disabled. Re-enable it,
scoped to summarization only:

```bash
# On 10.0.1.248 (mini3)
ollama serve &
ollama pull qwen2.5:3b
```

Model choice: summarization is compression, not reasoning — it doesn't need the
qwen3.6:35b-mlx-class models the router uses for planning/coding. `qwen2.5:3b` is
already loaded on mini3 (chosen over `1.5b` for better summary quality). Sanity-check
response time with a raw call before wiring in the app:

```bash
curl http://localhost:11434/api/generate -d '{
  "model": "qwen2.5:3b",
  "prompt": "Summarize in 2-3 sentences: <sample document text>",
  "stream": false
}'
```

If the hardware can't hold a reasonable summarization latency (unattended batch job,
so "reasonable" is generous — minutes, not seconds, are fine), fall back to routing
the call through Ai-router to its `fast` role (on defiant) instead. Same LAN, same code
path, just a different `summarize.ollama.url` — see §6.

---

## 5. Code Changes

### 5.1 New dependency-free interface

`ingest-watcher` already pulls in `langchain4j` for the embedding model, so a
matching `@AiService`-style interface is a natural fit:

```java
package net.blantz.ingest.summarize;

interface Summarizer {
    String summarize(String documentText);
}
```

Backed by an `OllamaChatModel` bean pointed at the configured summarization host —
same shape as the `OllamaChatModel` beans already defined in Ai-router's
`ClusterConfig.java`.

### 5.2 New properties (`application.properties`)

```properties
summarize.enabled=true
summarize.ollama.url=http://10.0.1.248:11434
summarize.ollama.model=qwen2.5:3b
summarize.max-input-chars=8000
summarize.timeout=120s
```

`summarize.enabled=false` is the kill switch if the box turns out too weak or the
feature needs to be paused without a redeploy.

### 5.3 `IngestionService` changes

After the existing per-chunk read loop in `ingest(Path file, String trigger)`
finishes (or once enough text has accumulated for very large files — see
`summarize.max-input-chars`), add one summarization + embed + upsert step:

```java
if (summarizeEnabled) {
    try {
        String summary = summaryTimer.recordCallable(() -> summarizer.summarize(fullText));
        TextSegment summarySegment = TextSegment.from(summary,
            new Metadata()
                .put("source", source)
                .put("file", fileName)
                .put("ingested_at", Instant.now().toString())
                .put("type", "summary"));           // distinguishes from segment points
        Embedding summaryEmbedding = embeddingModel.embed(summarySegment).content();
        store.add(summaryEmbedding, summarySegment);
        summariesGenerated.increment();
    } catch (Exception e) {
        log.warn("IngestionService: summarization failed for {} -- {}", file, e.getMessage());
        summarizeErrors.increment();
        // fall through — segment ingestion already succeeded, don't fail the file over this
    }
}
```

Existing segment points get an implicit/explicit `"type": "segment"` metadata field
added for symmetry, so retrieval can filter or boost by type later without a schema
migration.

**Failure handling:** fail-soft, matching the existing per-file `try/catch` pattern.
A summarizer timeout or Ollama being down must never block segment ingestion — the
summary is a bonus signal, not a dependency.

### 5.4 Metrics

Mirror the existing Micrometer setup in `IngestionService`:

```java
private final Counter summariesGenerated; // ingest.summaries.generated
private final Counter summarizeErrors;    // ingest.summarize.errors
private final Timer   summaryTimer;       // ingest.summarization.duration
```

Same dashboard, same Prometheus scrape — no new plumbing needed.

---

## 6. Qdrant Schema Impact

No collection changes. Same `documents` collection, same 384-dim vectors. Only
addition: a `"type"` metadata field (`"segment"` | `"summary"`) on every point going
forward. Existing points without this field are unaffected — retrieval doesn't
currently filter on it, so this is non-breaking. Filtering by `type=summary` (for
coarse document-level search) or excluding summaries from fine-grained retrieval are
both future options once this field exists in the data.

---

## 7. Rollout Steps

1. Re-enable Ollama on 10.0.1.248 (mini3); pull `qwen2.5:3b`; verify response time with a
   raw `curl` call (§4).
2. Add `Summarizer` interface, `OllamaChatModel` bean, and properties (§5.1–5.2).
3. Wire into `IngestionService.ingest()` behind `summarize.enabled=true` (§5.3).
4. Add Micrometer counters/timer (§5.4).
5. Test against one existing feed source (re-run `ollama-blog.sh`'s staged files via
   `POST /ingest/run/{source}`) and inspect the resulting `type=summary` point in the
   Qdrant dashboard.
6. Monitor `ingest.summarize.errors` and `ingest.summarization.duration` for a few
   days before enabling broadly across all sources.
7. Add this feature to `Document_Ingestion_Pipeline_Design.md` §11 (Future
   Enhancements → Done) once it's live.

---

## 8. Open Questions / Future Enhancements

- **Per-segment summarization** — if noisy sources (fandom wikis, HTTrack mirrors)
  still produce low-quality segment embeddings despite the existing filename/length
  filters, consider summarizing at the segment level too, gated separately from the
  per-document flag so cost stays proportional to what's actually needed.
- **Prompt tuning per source category** — a wiki article summary and a news article
  summary probably want different prompts (encyclopedic vs. current-events framing).
  Not needed for v1; revisit if summary quality varies noticeably by source.
- **Model upgrade path** — if `qwen2.5:3b` summaries prove too thin, consider a
  larger local model before routing through Ai-router to a bigger shared model —
  that path reintroduces the resource-contention problem this design set out to avoid.
- **Retrieval-side use of `type=summary`** — no router changes proposed here. Once
  summary points exist in the collection, a follow-up could add a "coarse routing"
  retriever that searches summaries only, then a second pass over segments within
  matched documents. Out of scope until segment-only retrieval proves insufficient.
