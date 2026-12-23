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
package net.blantz.ingest.afm;

import jakarta.annotation.PostConstruct;
import jakarta.annotation.PreDestroy;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import net.blantz.ingest.store.ChunkStore;
import net.blantz.rag.RagContract;
import org.jspecify.annotations.Nullable;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

/**
 * Fills in the summary and keywords of documents that missed them because Apple's model couldn't be
 * reached when they were ingested (a router restart, no healthy Apple backend). A document whose
 * prompt the model refused, or that it answered with nothing, is never queued: asking again gets
 * the same.
 *
 * <p>Ingest queues such a document ({@link #add}) in {@code afm-backfill.txt} in the status folder
 * (one {@code source<TAB>path} line each, so the queue survives a restart). Every {@code
 * ingest.afm.backfill-interval-minutes} a pass takes up to {@code ingest.afm.backfill-batch}
 * documents: it reads each one's first chunk from Qdrant, asks the model again, and adds the fields
 * it gets to all of the document's chunks. A document that is gone is dropped. While the model is
 * still out of reach the pass stops and keeps the rest for the next one.
 */
@Component
public class AnnotationBackfill {

  private static final Logger log = LoggerFactory.getLogger(AnnotationBackfill.class);

  /** The queue's file name in the status folder. */
  static final String FILE = "afm-backfill.txt";

  /**
   * What one pass did.
   *
   * @param filled documents that got fields
   * @param dropped documents gone from the store, or answered with nothing
   * @param left documents still queued
   */
  record Result(int filled, int dropped, int left) {}

  private final DocumentAnnotator annotator;
  private final ChunkStore store;
  private final Path queueFile;
  private final long intervalMinutes;
  private final int batch;
  private final Object lock = new Object();
  private @Nullable ScheduledExecutorService scheduler;

  /**
   * Creates the backfill.
   *
   * @param annotator asks the model
   * @param store reads first chunks and writes the fields
   * @param statusDir where the queue file lives ({@code ingest.status-dir})
   * @param intervalMinutes minutes between passes ({@code ingest.afm.backfill-interval-minutes});
   *     zero or negative turns the passes off
   * @param batch documents per pass at most ({@code ingest.afm.backfill-batch})
   */
  public AnnotationBackfill(
      final DocumentAnnotator annotator,
      final ChunkStore store,
      @Value("${ingest.status-dir}") final String statusDir,
      @Value("${ingest.afm.backfill-interval-minutes:30}") final long intervalMinutes,
      @Value("${ingest.afm.backfill-batch:100}") final int batch) {
    this.annotator = annotator;
    this.store = store;
    this.queueFile = Path.of(statusDir).resolve(FILE);
    this.intervalMinutes = intervalMinutes;
    this.batch = batch;
  }

  /** Schedules the passes, the first one an interval after startup. */
  @PostConstruct
  public void start() {
    if (intervalMinutes <= 0) {
      return;
    }
    scheduler =
        Executors.newSingleThreadScheduledExecutor(
            r -> {
              Thread t = new Thread(r, "afm-backfill");
              t.setDaemon(true);
              return t;
            });
    // Periodic and fire-and-forget: runSafely catches its own failures.
    var _ =
        scheduler.scheduleWithFixedDelay(
            this::runSafely, intervalMinutes, intervalMinutes, TimeUnit.MINUTES);
  }

  /** Stops the passes. */
  @PreDestroy
  public void stop() {
    if (scheduler != null) scheduler.shutdownNow();
  }

  /**
   * Queues a document whose fields were missed for want of the model.
   *
   * @param source its top-level staging folder
   * @param path its staging-relative path
   */
  public void add(final String source, final String path) {
    synchronized (lock) {
      final Map<String, String> queue = read();
      if (queue.putIfAbsent(path, source) == null) {
        write(queue);
      }
    }
  }

  /**
   * The documents queued, path to source, oldest first.
   *
   * @return the queue
   */
  Map<String, String> queued() {
    synchronized (lock) {
      return read();
    }
  }

  void runSafely() {
    try {
      run();
    } catch (RuntimeException e) {
      log.error("AnnotationBackfill: pass failed -- {}", e.toString());
    }
  }

  /**
   * One pass (see the class comment).
   *
   * @return what it did
   */
  Result run() {
    final List<Map.Entry<String, String>> work;
    synchronized (lock) {
      work = new ArrayList<>(read().entrySet());
    }
    int filled = 0;
    int dropped = 0;
    final List<String> done = new ArrayList<>();
    for (final Map.Entry<String, String> e : work.subList(0, Math.min(batch, work.size()))) {
      final String path = e.getKey();
      final String source = e.getValue();
      final Optional<String> passage;
      try {
        passage = store.firstChunk(path);
      } catch (Exception ex) {
        log.warn("AnnotationBackfill: can't read {} -- {}", path, ex.toString());
        break;
      }
      if (passage.isEmpty() || !annotator.annotates(source)) {
        done.add(path);
        dropped++;
        continue;
      }
      final DocumentAnnotator.Annotation a = annotator.annotate(source, passage.get());
      final Map<String, String> fields = new LinkedHashMap<>();
      if (a.summary() != null) fields.put(RagContract.SUMMARY, a.summary());
      if (a.keywords() != null) fields.put(RagContract.KEYWORDS, a.keywords());
      try {
        store.setFields(path, fields);
      } catch (Exception ex) {
        log.warn("AnnotationBackfill: can't update {} -- {}", path, ex.toString());
        break;
      }
      if (fields.isEmpty()) {
        if (a.missed()) {
          break; // still out of reach: the rest waits for the next pass
        }
        dropped++;
      } else {
        filled++;
      }
      if (!a.missed()) {
        done.add(path);
      }
    }
    final int left;
    synchronized (lock) {
      final Map<String, String> queue = read();
      done.forEach(queue::remove);
      write(queue);
      left = queue.size();
    }
    if (filled + dropped > 0 || left > 0) {
      log.info("AnnotationBackfill: {} filled, {} dropped, {} still queued", filled, dropped, left);
    }
    return new Result(filled, dropped, left);
  }

  private Map<String, String> read() {
    final Map<String, String> queue = new LinkedHashMap<>();
    if (!Files.isRegularFile(queueFile)) return queue;
    try {
      for (final String line : Files.readAllLines(queueFile, StandardCharsets.UTF_8)) {
        final int tab = line.indexOf('\t');
        if (tab > 0 && tab < line.length() - 1) {
          queue.put(line.substring(tab + 1), line.substring(0, tab));
        }
      }
    } catch (IOException e) {
      log.warn("AnnotationBackfill: can't read {} -- {}", queueFile, e.toString());
    }
    return queue;
  }

  private void write(final Map<String, String> queue) {
    final StringBuilder sb = new StringBuilder();
    queue.forEach((path, source) -> sb.append(source).append('\t').append(path).append('\n'));
    try {
      Files.createDirectories(queueFile.getParent());
      final Path tmp = queueFile.resolveSibling(FILE + ".tmp");
      Files.writeString(tmp, sb, StandardCharsets.UTF_8);
      Files.move(
          tmp, queueFile, StandardCopyOption.REPLACE_EXISTING, StandardCopyOption.ATOMIC_MOVE);
    } catch (IOException e) {
      log.warn("AnnotationBackfill: can't write {} -- {}", queueFile, e.toString());
    }
  }
}
