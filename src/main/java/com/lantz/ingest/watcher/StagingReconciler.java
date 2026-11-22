package com.lantz.ingest.watcher;

import com.lantz.ingest.hash.ChangeDetector;
import com.lantz.ingest.service.IngestionService;
import jakarta.annotation.PostConstruct;
import jakarta.annotation.PreDestroy;
import java.io.IOException;
import java.nio.file.FileVisitResult;
import java.nio.file.Files;
import java.nio.file.LinkOption;
import java.nio.file.Path;
import java.nio.file.SimpleFileVisitor;
import java.nio.file.attribute.BasicFileAttributes;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

/**
 * Brings Qdrant and the staging tree back in line, at startup and then every {@code
 * ingest.reconcile-interval-minutes}, by walking the sidecars ({@code <file>.sha256}, {@code
 * <file>.failed}) that {@link ChangeDetector} keeps next to each staged file:
 *
 * <ul>
 *   <li>a sidecar whose file is gone: the file was deleted (a wiki article pruned from its dump, a
 *       page dropped from a mirror), so its points and sidecars are removed;
 *   <li>a {@code .failed} sidecar: the file's last ingest failed or found no text, and the sweep
 *       only sees newly modified files, so it is retried ({@code trigger=retry}). {@code
 *       IngestionService} stops retrying after {@code ingest.max-attempts} failures of the same
 *       content.
 * </ul>
 */
@Component
public class StagingReconciler {

  private static final Logger log = LoggerFactory.getLogger(StagingReconciler.class);

  /**
   * Counts from one {@link #reconcile} pass.
   *
   * @param removed deleted files whose points and sidecars were removed
   * @param retried failed files handed to the ingest again
   */
  record Result(int removed, int retried) {}

  private final IngestionService ingestionService;
  private final Path stagingDir;
  private final long intervalMinutes;
  private ScheduledExecutorService scheduler;

  /**
   * Creates the reconciler.
   *
   * @param ingestionService removes deleted files and retries failed ones
   * @param stagingDir staging root, bound from {@code ingest.staging-dir}; may be a symlink
   * @param intervalMinutes minutes between passes, bound from {@code
   *     ingest.reconcile-interval-minutes}; zero or negative disables reconciling
   */
  public StagingReconciler(
      IngestionService ingestionService,
      @Value("${ingest.staging-dir}") String stagingDir,
      @Value("${ingest.reconcile-interval-minutes:60}") long intervalMinutes) {
    this.ingestionService = ingestionService;
    this.stagingDir = Path.of(stagingDir);
    this.intervalMinutes = intervalMinutes;
  }

  /** Schedules the first pass right away and the next ones every interval, if enabled. */
  @PostConstruct
  public void start() {
    if (intervalMinutes <= 0) {
      log.info("StagingReconciler: off");
      return;
    }
    scheduler =
        Executors.newSingleThreadScheduledExecutor(
            r -> {
              Thread t = new Thread(r, "ingest-reconciler");
              t.setDaemon(true);
              return t;
            });
    scheduler.scheduleWithFixedDelay(this::reconcileSafely, 0, intervalMinutes, TimeUnit.MINUTES);
  }

  /** Stops the scheduled passes. */
  @PreDestroy
  public void stop() {
    if (scheduler != null) scheduler.shutdownNow();
  }

  /** Runs {@link #reconcile} such that no exception can cancel the scheduled repetition. */
  void reconcileSafely() {
    try {
      reconcile();
    } catch (IOException | RuntimeException e) {
      log.error("StagingReconciler: reconcile failed -- {}", e.toString());
    }
  }

  /**
   * One pass over the staging tree (see the class comment).
   *
   * @return what the pass did
   * @throws IOException if the walk itself fails
   */
  Result reconcile() throws IOException {
    if (!Files.isDirectory(stagingDir)) {
      log.warn("StagingReconciler: staging dir {} is not available", stagingDir);
      return new Result(0, 0);
    }
    int[] counts = new int[2];
    Files.walkFileTree(
        stagingDir.toRealPath(),
        new SimpleFileVisitor<>() {
          @Override
          public FileVisitResult preVisitDirectory(Path dir, BasicFileAttributes attrs) {
            return "hts-cache".equals(String.valueOf(dir.getFileName()))
                ? FileVisitResult.SKIP_SUBTREE
                : FileVisitResult.CONTINUE;
          }

          @Override
          public FileVisitResult visitFile(Path sidecar, BasicFileAttributes attrs) {
            Path staged = ChangeDetector.stagedFileOf(sidecar);
            // Files.exists(sidecar): the other sidecar of a deleted file was already handled.
            if (staged == null || !Files.exists(sidecar)) return FileVisitResult.CONTINUE;
            if (!Files.exists(staged, LinkOption.NOFOLLOW_LINKS)) {
              if (ingestionService.removeDeleted(staged)) counts[0]++;
            } else if (ChangeDetector.isFailureRecord(sidecar)) {
              ingestionService.ingest(staged, "retry");
              counts[1]++;
            }
            return FileVisitResult.CONTINUE;
          }

          @Override
          public FileVisitResult visitFileFailed(Path file, IOException exc) {
            return FileVisitResult.CONTINUE;
          }
        });
    Result result = new Result(counts[0], counts[1]);
    if (result.removed() > 0 || result.retried() > 0) {
      log.info(
          "StagingReconciler: removed {} deleted files, rechecked {} failed ones",
          result.removed(),
          result.retried());
    }
    return result;
  }
}
