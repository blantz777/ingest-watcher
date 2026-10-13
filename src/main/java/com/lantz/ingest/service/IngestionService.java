package com.lantz.ingest.service;

import com.lantz.ingest.hash.ChangeDetector;
import com.lantz.ingest.parser.DocumentParser;
import com.lantz.ingest.status.IngestActivityTracker;
import dev.langchain4j.data.document.Document;
import dev.langchain4j.data.document.DocumentSplitter;
import dev.langchain4j.data.document.Metadata;
import dev.langchain4j.data.document.splitter.DocumentSplitters;
import dev.langchain4j.data.embedding.Embedding;
import dev.langchain4j.data.segment.TextSegment;
import dev.langchain4j.model.embedding.EmbeddingModel;
import dev.langchain4j.model.embedding.onnx.allminilml6v2.AllMiniLmL6V2EmbeddingModel;
import dev.langchain4j.store.embedding.EmbeddingStore;
import dev.langchain4j.store.embedding.qdrant.QdrantEmbeddingStore;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Timer;
import io.qdrant.client.QdrantClient;
import io.qdrant.client.QdrantGrpcClient;
import java.io.Reader;
import java.nio.file.Path;
import java.time.Instant;
import java.util.List;
import java.util.concurrent.locks.ReentrantLock;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Service;

/**
 * Extracts text from staged documents, splits it into chunks, embeds each chunk with
 * AllMiniLM-L6-v2, and upserts the resulting vectors into Qdrant. Skips files whose content is
 * unchanged since the last run (via {@link ChangeDetector}) and reports progress through {@link
 * IngestActivityTracker}.
 */
@Service
public class IngestionService {

  private static final Logger log = LoggerFactory.getLogger(IngestionService.class);

  private final DocumentParser parser;
  private final ChangeDetector changeDetector;
  private final IngestActivityTracker tracker;
  private final EmbeddingModel embeddingModel;
  private final EmbeddingStore<TextSegment> store;
  private final DocumentSplitter splitter;

  private final Counter filesIngested;
  private final Counter filesSkipped;
  private final Counter segmentsUpserted;
  private final Counter ingestErrors;
  private final Timer embeddingTimer;

  /**
   * Creates the service, initializing the embedding model, splitter, Qdrant client, and Micrometer
   * counters/timer used to track ingestion outcomes.
   *
   * @param parser extracts plain text from staged files
   * @param changeDetector determines whether a file needs re-ingesting
   * @param tracker activity tracker updated as ingests start and finish
   * @param meterRegistry registry used to create the ingest counters and embedding timer
   * @param host Qdrant gRPC host, bound from {@code qdrant.host}
   * @param port Qdrant gRPC port, bound from {@code qdrant.port}
   * @param collection target Qdrant collection name, bound from {@code qdrant.collection}
   * @param apiKey optional Qdrant API key, bound from {@code qdrant.api-key}; blank disables
   *     API-key auth
   */
  @Autowired
  public IngestionService(
      DocumentParser parser,
      ChangeDetector changeDetector,
      IngestActivityTracker tracker,
      MeterRegistry meterRegistry,
      @Value("${qdrant.host}") String host,
      @Value("${qdrant.port}") int port,
      @Value("${qdrant.collection}") String collection,
      @Value("${qdrant.api-key:}") String apiKey) {
    this(
        parser,
        changeDetector,
        tracker,
        meterRegistry,
        new AllMiniLmL6V2EmbeddingModel(),
        qdrantStore(host, port, collection, apiKey));
  }

  /**
   * Creates the service from already-built collaborators. Used by the public constructor and by
   * tests, which substitute a fake embedding model and store.
   */
  IngestionService(
      DocumentParser parser,
      ChangeDetector changeDetector,
      IngestActivityTracker tracker,
      MeterRegistry meterRegistry,
      EmbeddingModel embeddingModel,
      EmbeddingStore<TextSegment> store) {
    this.parser = parser;
    this.changeDetector = changeDetector;
    this.tracker = tracker;
    this.embeddingModel = embeddingModel;
    this.store = store;
    this.splitter = DocumentSplitters.recursive(2048, 256);

    this.filesIngested = meterRegistry.counter("ingest.files.ingested");
    this.filesSkipped = meterRegistry.counter("ingest.files.skipped");
    this.segmentsUpserted = meterRegistry.counter("ingest.segments.upserted");
    this.ingestErrors = meterRegistry.counter("ingest.errors");
    this.embeddingTimer = meterRegistry.timer("ingest.embedding.duration");
  }

  private static EmbeddingStore<TextSegment> qdrantStore(
      String host, int port, String collection, String apiKey) {
    QdrantGrpcClient.Builder grpcBuilder = QdrantGrpcClient.newBuilder(host, port, false, false);
    if (apiKey != null && !apiKey.isBlank()) {
      grpcBuilder.withApiKey(apiKey);
    }
    QdrantClient qdrantClient = new QdrantClient(grpcBuilder.build());
    return QdrantEmbeddingStore.builder().client(qdrantClient).collectionName(collection).build();
  }

  private static final int CHUNK_SIZE = 1_000_000;
  private static final int MIN_TEXT_LENGTH = 500;
  private static final int LOCK_STRIPES = 64;

  /**
   * Striped per-file locks. The watcher thread, the periodic sweep, the post-fetch ingest and
   * manual UI runs can all reach the same file at once; without this they would each see it as
   * changed and write duplicate segments to Qdrant. Striping (rather than one lock per path or one
   * global lock) bounds memory and keeps a long wiki-page ingest from blocking unrelated files.
   */
  private final ReentrantLock[] fileLocks = newLocks();

  private static ReentrantLock[] newLocks() {
    ReentrantLock[] locks = new ReentrantLock[LOCK_STRIPES];
    for (int i = 0; i < locks.length; i++) {
      locks[i] = new ReentrantLock();
    }
    return locks;
  }

  /**
   * Ingest triggered by file-system watcher.
   *
   * @param file the staged file to ingest
   */
  public void ingest(Path file) {
    ingest(file, "watcher");
  }

  /**
   * Ingest with an explicit trigger label (e.g. "watcher", "manual", "startup").
   *
   * @param file the staged file to ingest
   * @param trigger what initiated the ingest (e.g. {@code "watcher"}, {@code "manual"}, {@code
   *     "startup"}); recorded on the activity tracker and Qdrant segment metadata
   */
  public void ingest(Path file, String trigger) {
    ReentrantLock lock = fileLocks[Math.floorMod(file.hashCode(), LOCK_STRIPES)];
    lock.lock();
    try {
      ingestLocked(file, trigger);
    } finally {
      lock.unlock();
    }
  }

  private void ingestLocked(Path file, String trigger) {
    // Checked under the file lock, so a caller that waited here sees the winner's committed hash
    // and skips instead of ingesting the same content again.
    ChangeDetector.Check check = changeDetector.check(file);
    if (!check.changed()) {
      log.debug("IngestionService: skipping unchanged file {}", file);
      filesSkipped.increment();
      return;
    }
    String source = file.getParent().getFileName().toString();
    String fileName = file.getFileName().toString();
    String filePath = file.toString();
    Instant startedAt = Instant.now();
    tracker.started(filePath, source, trigger);

    int totalSegments = 0;
    int totalChars = 0;
    try (Reader reader = parser.streamingReader(file)) {
      char[] buf = new char[CHUNK_SIZE];
      String leftover = "";
      int read;
      while ((read = reader.read(buf)) != -1) {
        String chunk = leftover + new String(buf, 0, read);
        totalChars += read;
        if (totalChars < MIN_TEXT_LENGTH && read < CHUNK_SIZE) {
          log.debug("IngestionService: skipping short file ({} chars) {}", totalChars, file);
          filesSkipped.increment();
          // Too-short is a deterministic outcome for this content; remember it so it isn't
          // re-parsed on every startup scan.
          changeDetector.commit(file, check.hash());
          tracker.finished(filePath, source, trigger, startedAt, "skipped", 0);
          return;
        }
        leftover = chunk.length() > 256 ? chunk.substring(chunk.length() - 256) : chunk;
        List<TextSegment> segments =
            splitter.split(Document.from(chunk)).stream()
                .map(
                    seg ->
                        TextSegment.from(
                            seg.text(),
                            new Metadata()
                                .put("source", source)
                                .put("file", fileName)
                                .put("ingested_at", Instant.now().toString())))
                .toList();
        if (segments.isEmpty()) continue;
        List<Embedding> embeddings =
            embeddingTimer.recordCallable(() -> embeddingModel.embedAll(segments).content());
        store.addAll(embeddings, segments);
        totalSegments += segments.size();
        segmentsUpserted.increment(segments.size());
      }
    } catch (Exception e) {
      log.error("IngestionService: failed to ingest {} -- {}", file, e.getMessage());
      ingestErrors.increment();
      tracker.finished(filePath, source, trigger, startedAt, "error", 0);
      return;
    }
    if (totalSegments == 0) {
      log.warn("IngestionService: no text extracted from {}", file);
      ingestErrors.increment();
      tracker.finished(filePath, source, trigger, startedAt, "empty", 0);
      return;
    }
    // Only now is the content durably in Qdrant. A failed or empty ingest leaves the sidecar
    // alone so the next sweep/startup/manual run retries it instead of skipping it as "done".
    changeDetector.commit(file, check.hash());
    filesIngested.increment();
    log.info("IngestionService: ingested {} segments from {}", totalSegments, file);
    tracker.finished(filePath, source, trigger, startedAt, "ok", totalSegments);
  }
}
