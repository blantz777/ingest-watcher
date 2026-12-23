/*
 * Copyright (C) 2026 Brian Lantz
 *
 * This program is free software: you can redistribute it and/or modify it under
 * the terms of the GNU General Public License as published by the Free Software
 * Foundation, either version 3 of the License, or (at your option) any later
 * version.
 *
 * This program is distributed in the hope that it will be useful, but WITHOUT ANY
 * WARRANTY; without even the implied warranty of MERCHANTABILITY or FITNESS FOR A
 * PARTICULAR PURPOSE. See the GNU General Public License for more details.
 *
 * You should have received a copy of the GNU General Public License along with
 * this program. If not, see <https://www.gnu.org/licenses/>.
 */
package net.blantz.ingest.service;

import dev.langchain4j.data.document.Document;
import dev.langchain4j.data.document.DocumentSplitter;
import dev.langchain4j.data.document.Metadata;
import dev.langchain4j.data.embedding.Embedding;
import dev.langchain4j.data.segment.TextSegment;
import dev.langchain4j.model.embedding.EmbeddingModel;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Timer;
import jakarta.annotation.PostConstruct;
import java.io.IOException;
import java.io.Reader;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.LinkOption;
import java.nio.file.Path;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.HexFormat;
import java.util.List;
import java.util.Objects;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.locks.ReentrantLock;
import net.blantz.ingest.afm.AnnotationBackfill;
import net.blantz.ingest.afm.DocumentAnnotator;
import net.blantz.ingest.afm.DocumentAnnotator.Annotation;
import net.blantz.ingest.feed.FeedItem;
import net.blantz.ingest.feed.FeedSplitter;
import net.blantz.ingest.hash.ChangeDetector;
import net.blantz.ingest.parser.DocumentParser;
import net.blantz.ingest.status.IngestActivityTracker;
import net.blantz.ingest.store.ChunkStore;
import net.blantz.rag.RagContract;
import net.blantz.rag.RagModels;
import org.jspecify.annotations.Nullable;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Service;

/**
 * Extracts text from staged documents, splits it into chunks, embeds each chunk with
 * AllMiniLM-L6-v2 (after its document's title, {@link ChunkText}), and upserts the resulting
 * vectors into Qdrant. Skips files whose content is unchanged since the last run (via {@link
 * ChangeDetector}) and reports progress through {@link IngestActivityTracker}.
 *
 * <p>Each document is keyed by its path relative to the staging root. Re-ingesting a changed file
 * first deletes every chunk stored under that path, and chunk ids are derived from {@code
 * path#chunkIndex}, so a document is only ever stored once, however often it is re-fetched. A chunk
 * text repeated within one document is stored once. Chunks are not deduplicated across documents:
 * that gave a shared chunk to whichever document was stored first, and the others lost it when that
 * document changed or was deleted (ingest-watcher#4). With HTML reduced to the article body it also
 * saved almost nothing (14 of 5,314 chunks, 2026-11-22).
 */
@Service
public class IngestionService {

  private static final Logger log = LoggerFactory.getLogger(IngestionService.class);

  private final DocumentParser parser;
  private final ChangeDetector changeDetector;
  private final IngestActivityTracker tracker;
  private final EmbeddingModel embeddingModel;
  private final ChunkStore store;
  private final Path stagingRoot;
  private final DocumentSplitter splitter;
  private final DocumentAnnotator annotator;
  private AnnotationBackfill backfill;
  private final int maxAttempts;
  private int blockSize = BLOCK_SIZE;

  private final Counter filesIngested;
  private final Counter filesSkipped;
  private final Counter segmentsUpserted;
  private final Counter segmentsDeduplicated;
  private final Counter ingestErrors;
  private final Counter filesRemoved;
  private final Timer embeddingTimer;

  /**
   * Creates the service with the AllMiniLM-L6-v2 embedding model.
   *
   * @param parser extracts plain text from staged files
   * @param changeDetector determines whether a file needs re-ingesting
   * @param tracker activity tracker updated as ingests start and finish
   * @param meterRegistry registry used to create the ingest counters and embedding timer
   * @param store Qdrant chunk store
   * @param annotator writes each new or changed document's optional summary and keywords
   * @param stagingDir staging root, bound from {@code ingest.staging-dir}; document paths are
   *     recorded relative to it
   * @param maxAttempts failed ingests of the same content after which only a manual run retries it,
   *     bound from {@code ingest.max-attempts}
   */
  /**
   * Queues documents whose summary and keywords were missed while Apple's model was out of reach.
   *
   * @param backfill the backfill
   */
  @Autowired(required = false)
  void setBackfill(AnnotationBackfill backfill) {
    this.backfill = backfill;
  }

  /**
   * Sets the block size: the most text split, embedded and written at a time. Used by tests, which
   * make a small text span several blocks; it must be at least the shortest text ingested (500).
   *
   * @param blockSize characters per block
   */
  void setBlockSize(int blockSize) {
    this.blockSize = blockSize;
  }

  @Autowired
  public IngestionService(
      DocumentParser parser,
      ChangeDetector changeDetector,
      IngestActivityTracker tracker,
      MeterRegistry meterRegistry,
      ChunkStore store,
      DocumentAnnotator annotator,
      @Value("${ingest.staging-dir}") String stagingDir,
      @Value("${ingest.max-attempts:3}") int maxAttempts) {
    this(
        parser,
        changeDetector,
        tracker,
        meterRegistry,
        RagModels.embeddingModel(),
        store,
        annotator,
        Path.of(stagingDir),
        maxAttempts);
  }

  /** Creates the service without summaries and keywords. Used by tests. */
  IngestionService(
      DocumentParser parser,
      ChangeDetector changeDetector,
      IngestActivityTracker tracker,
      MeterRegistry meterRegistry,
      EmbeddingModel embeddingModel,
      ChunkStore store,
      Path stagingDir) {
    this(
        parser,
        changeDetector,
        tracker,
        meterRegistry,
        embeddingModel,
        store,
        DocumentAnnotator.disabled(),
        stagingDir,
        DEFAULT_MAX_ATTEMPTS);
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
      ChunkStore store,
      DocumentAnnotator annotator,
      Path stagingDir,
      int maxAttempts) {
    this.parser = parser;
    this.maxAttempts = maxAttempts;
    this.annotator = annotator;
    this.changeDetector = changeDetector;
    this.tracker = tracker;
    this.embeddingModel = embeddingModel;
    this.store = store;
    this.stagingRoot = realOrAbsolute(stagingDir);
    this.splitter = RagModels.documentSplitter();

    this.filesIngested = meterRegistry.counter("ingest.files.ingested");
    this.filesSkipped = meterRegistry.counter("ingest.files.skipped");
    this.segmentsUpserted = meterRegistry.counter("ingest.segments.upserted");
    this.segmentsDeduplicated = meterRegistry.counter("ingest.segments.deduplicated");
    this.ingestErrors = meterRegistry.counter("ingest.errors");
    this.filesRemoved = meterRegistry.counter("ingest.files.removed");
    this.embeddingTimer = meterRegistry.timer("ingest.embedding.duration");
  }

  /**
   * Creates the target collection and its payload indexes if they are missing. A failure is logged
   * rather than thrown so the app still starts; ingests then fail (and are retried) until Qdrant is
   * reachable.
   */
  @PostConstruct
  public void ensureCollection() {
    try {
      store.ensureCollection(embeddingModel.dimension());
    } catch (Exception e) {
      log.error("IngestionService: could not prepare Qdrant collection -- {}", e.getMessage());
    }
  }

  private static Path realOrAbsolute(Path p) {
    try {
      return p.toRealPath();
    } catch (IOException e) {
      return p.toAbsolutePath().normalize();
    }
  }

  /** Path of {@code file} relative to the staging root, with {@code /} separators. */
  private String relativePath(Path file) {
    Path abs = file.toAbsolutePath().normalize();
    if (!abs.startsWith(stagingRoot)) abs = realOrAbsolute(file);
    // A deleted file has no real path, but its folder may (a symlinked staging root).
    if (!abs.startsWith(stagingRoot))
      abs =
          realOrAbsolute(Objects.requireNonNullElse(abs.getParent(), abs))
              .resolve(abs.getFileName());
    Path rel = abs.startsWith(stagingRoot) ? stagingRoot.relativize(abs) : abs;
    return rel.toString().replace('\\', '/');
  }

  /** Point id for chunk {@code index} of the document at {@code path}. */
  /**
   * Point id of one chunk of one version of a document. The content hash is part of it, so a new
   * version is written beside the old one and the old one is deleted only after the new one is
   * complete: a failed re-ingest leaves the previous version searchable instead of nothing.
   */
  static String chunkId(String path, String version, int index) {
    return UUID.nameUUIDFromBytes(
            (path + "#" + version + "#" + index).getBytes(StandardCharsets.UTF_8))
        .toString();
  }

  private static String sha256(String text) {
    try {
      return HexFormat.of()
          .formatHex(
              MessageDigest.getInstance("SHA-256").digest(text.getBytes(StandardCharsets.UTF_8)));
    } catch (NoSuchAlgorithmException e) {
      throw new IllegalStateException(e);
    }
  }

  /**
   * Most characters of a document's text split, embedded and written at a time; a longer text is
   * handled a block after a block, each starting with the end of the one before.
   */
  private static final int BLOCK_SIZE = 1_000_000;

  /**
   * Reads until {@code buf} is full or the text ends. One {@code read} returns whatever the parser
   * has ready (Tika: about 1,024 characters), and splitting each of those cut every chunk there,
   * whatever the splitter's size (ingest-watcher#8).
   *
   * @return the characters read; less than {@code buf.length} only at the end of the text, and -1
   *     when there was nothing left
   */
  private static int readBlock(char[] buf, Reader reader) throws IOException {
    int filled = 0;
    while (filled < buf.length) {
      int read = reader.read(buf, filled, buf.length - filled);
      if (read == -1) break;
      filled += read;
    }
    return filled == 0 ? -1 : filled;
  }

  private static final int MIN_TEXT_LENGTH = 500;
  private static final int LOCK_STRIPES = 64;
  private static final int DEFAULT_MAX_ATTEMPTS = 3;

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
    ReentrantLock lock = lockFor(file);
    lock.lock();
    try {
      ingestLocked(file, trigger);
    } finally {
      lock.unlock();
    }
  }

  private ReentrantLock lockFor(Path file) {
    return fileLocks[Math.floorMod(file.hashCode(), LOCK_STRIPES)];
  }

  /**
   * Forgets a staged file that no longer exists: deletes every point stored under its path and its
   * sidecars. Does nothing if the file exists again (re-fetched meanwhile). If Qdrant fails the
   * sidecars are kept, so the next reconcile tries again.
   *
   * @param file the staged file that was deleted
   * @return {@code true} if its points and sidecars were removed
   */
  public boolean removeDeleted(Path file) {
    return remove(file, true);
  }

  /**
   * Forgets a staged file that is no longer ingested although it still exists (a feed file, once
   * its items are documents of their own): deletes its points and its sidecars. If Qdrant fails the
   * sidecars are kept, so a later call tries again.
   *
   * @param file the staged file
   * @return {@code true} if its points and sidecars were removed
   */
  public boolean forget(Path file) {
    return remove(file, false);
  }

  private boolean remove(Path file, boolean onlyIfDeleted) {
    ReentrantLock lock = lockFor(file);
    lock.lock();
    try {
      if (onlyIfDeleted && Files.exists(file, LinkOption.NOFOLLOW_LINKS)) return false;
      String path = relativePath(file);
      store.deleteByPath(path);
      changeDetector.forget(file);
      filesRemoved.increment();
      log.info("IngestionService: removed {} file {}", onlyIfDeleted ? "deleted" : "retired", path);
      return true;
    } catch (Exception e) {
      log.warn("IngestionService: could not remove {} -- {}", file, e.getMessage());
      return false;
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
    if (check.failedAttempts() >= maxAttempts && !"manual".equals(trigger)) {
      log.debug(
          "IngestionService: not retrying {} ({} failed attempts)", file, check.failedAttempts());
      filesSkipped.increment();
      return;
    }
    String path = relativePath(file);
    int slash = path.indexOf('/');
    String source = slash > 0 ? path.substring(0, slash) : "root";
    String fileName = file.getFileName().toString();
    String filePath = file.toString();
    Instant startedAt = Instant.now();
    tracker.started(filePath, source, trigger);

    int chunkIndex = 0;
    int written = 0;
    int totalChars = 0;
    Set<String> seenInFile = new HashSet<>();
    String version = check.hash() == null ? "" : check.hash();
    List<String> writtenIds = new ArrayList<>();
    // The document's summary and keywords, from its first chunk, copied to every chunk.
    @Nullable Annotation annotation = null;
    // The document's title, embedded before every chunk (cluster-build#18, ChunkText).
    @Nullable String title = null;
    // A feed item: its publish time and link go in the payload, and a short one is still a
    // document (a headline and a sentence or two is what a feed item is). An HTML page that says
    // when it was published (an InfoQ or Baeldung article) carries the same fields (Ai-router#31).
    boolean feedItem = FeedSplitter.isItemPath(path);
    FeedItem.Header item =
        (feedItem ? FeedItem.readHeader(file) : DocumentParser.pageHeader(file)).orElse(null);
    int minLength = feedItem ? 1 : MIN_TEXT_LENGTH;
    try (Reader reader = parser.streamingReader(file)) {
      // The new version is written beside the previous one (ids include the content hash); the
      // previous one is deleted once this version is complete, below.
      char[] buf = new char[blockSize];
      String leftover = "";
      int read;
      while ((read = readBlock(buf, reader)) != -1) {
        String chunk = leftover + new String(buf, 0, read);
        totalChars += read;
        // A block is only short where the text ends, so this is the whole text and it is too
        // short: decided below.
        if (totalChars < minLength) break;
        leftover = chunk.substring(Math.max(0, chunk.length() - RagContract.CHUNK_OVERLAP));

        List<String> ids = new ArrayList<>();
        List<String> hashes = new ArrayList<>();
        List<String> texts = new ArrayList<>();
        List<Integer> indexes = new ArrayList<>();
        for (TextSegment seg : splitter.split(Document.from(chunk))) {
          int index = chunkIndex++;
          String hash = sha256(seg.text());
          if (!seenInFile.add(hash)) {
            segmentsDeduplicated.increment();
            continue;
          }
          ids.add(chunkId(path, version, index));
          hashes.add(hash);
          texts.add(seg.text());
          indexes.add(index);
        }
        if (annotation == null && !texts.isEmpty()) {
          annotation = annotator.annotate(source, texts.get(0));
          title = ChunkText.title(path, texts.get(0));
        }
        List<TextSegment> segments = new ArrayList<>();
        List<TextSegment> embedded = new ArrayList<>();
        String now = Instant.now().toString();
        for (int k = 0; k < ids.size(); k++) {
          Metadata metadata =
              Objects.requireNonNull(annotation, "set with the first chunk")
                  .addTo(
                      new Metadata()
                          .put(RagContract.SOURCE, source)
                          .put(RagContract.PATH, path)
                          .put(RagContract.FILE, fileName)
                          .put(RagContract.DOC_HASH, check.hash() == null ? "" : check.hash())
                          .put(RagContract.TEXT_HASH, hashes.get(k))
                          .put(RagContract.CHUNK_INDEX, indexes.get(k))
                          .put(RagContract.INGESTED_AT, now)
                          .put(RagContract.MODEL, RagContract.EMBEDDING_MODEL));
          if (item != null) {
            metadata.put(RagContract.PUBLISHED_AT, item.published().toString());
            if (!item.link().isEmpty()) metadata.put(RagContract.LINK, item.link());
          }
          segments.add(TextSegment.from(texts.get(k), metadata));
          embedded.add(TextSegment.from(ChunkText.embedded(title, texts.get(k))));
        }
        if (segments.isEmpty()) continue;
        List<Embedding> embeddings =
            embeddingTimer.recordCallable(() -> embeddingModel.embedAll(embedded).content());
        store.upsert(ids, embeddings, segments);
        writtenIds.addAll(ids);
        written += segments.size();
        segmentsUpserted.increment(segments.size());
      }
      if (totalChars > 0 && totalChars < minLength) {
        log.debug("IngestionService: skipping short file ({} chars) {}", totalChars, file);
        filesSkipped.increment();
        // The whole text was read and it is too short: a deterministic outcome for this content;
        // remember it so it isn't re-parsed on every startup scan. A previous, longer version is
        // no longer current.
        store.deleteByPath(path);
        changeDetector.commit(file, check.hash());
        tracker.finished(filePath, source, trigger, startedAt, "skipped", 0);
        return;
      }
      // This version is complete: drop the previous one (all of it when nothing was extracted).
      store.deleteByPathExcept(path, writtenIds);
    } catch (Exception e) {
      log.error("IngestionService: failed to ingest {} -- {}", file, e.getMessage());
      // Remove the half-written new version; the previous version (if any) stays searchable, and
      // the retry writes the new one from scratch.
      try {
        store.deleteIds(writtenIds);
      } catch (Exception cleanup) {
        log.warn("IngestionService: could not clean up {} -- {}", path, cleanup.getMessage());
      }
      failed(file, check);
      tracker.finished(filePath, source, trigger, startedAt, "error", 0);
      return;
    }
    if (chunkIndex == 0) {
      log.warn("IngestionService: no text extracted from {}", file);
      failed(file, check);
      tracker.finished(filePath, source, trigger, startedAt, "empty", 0);
      return;
    }
    // Only now is the content durably in Qdrant. A failed or empty ingest leaves the sidecar
    // alone so the next sweep/startup/manual run retries it instead of skipping it as "done".
    changeDetector.commit(file, check.hash());
    // annotation is set here: chunkIndex > 0, and a document's first segment is never a repeat.
    if (Objects.requireNonNull(annotation, "set with the first chunk").missed()
        && backfill != null) {
      // Apple's model was out of reach: ask again later rather than leave the fields out for good.
      backfill.add(source, path);
    }
    filesIngested.increment();
    log.info(
        "IngestionService: ingested {} of {} segments from {} ({} repeated in the file)",
        written,
        chunkIndex,
        path,
        chunkIndex - written);
    tracker.finished(filePath, source, trigger, startedAt, "ok", written);
  }

  /** Counts a failed or empty ingest and records it against the content's retry budget. */
  private void failed(Path file, ChangeDetector.Check check) {
    ingestErrors.increment();
    int attempts = changeDetector.recordFailure(file, check);
    if (attempts == maxAttempts) {
      log.warn(
          "IngestionService: giving up on {} after {} failed attempts; it is retried when it"
              + " changes or on a manual run",
          file,
          attempts);
    }
  }
}
