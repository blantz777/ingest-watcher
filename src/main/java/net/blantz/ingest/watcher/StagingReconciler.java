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
package net.blantz.ingest.watcher;

import jakarta.annotation.PostConstruct;
import jakarta.annotation.PreDestroy;
import java.io.IOException;
import java.nio.file.FileVisitResult;
import java.nio.file.Files;
import java.nio.file.LinkOption;
import java.nio.file.Path;
import java.nio.file.SimpleFileVisitor;
import java.nio.file.attribute.BasicFileAttributes;
import java.util.HashSet;
import java.util.Set;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.stream.Stream;
import net.blantz.ingest.hash.ChangeDetector;
import net.blantz.ingest.service.IngestionService;
import net.blantz.ingest.store.ChunkStore;
import org.jspecify.annotations.Nullable;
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
 *       content;
 *   <li>a {@code source} in Qdrant with no folder under staging: the whole source folder was
 *       deleted, taking its sidecars with it, so the walk above can't see its files. Its points are
 *       removed once the folder has been missing on two passes in a row, and never while staging
 *       holds no source folder at all (an empty mount point).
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
   * @param removedSources deleted source folders whose points were removed
   */
  record Result(int removed, int retried, int removedSources) {}

  /** Source of files directly in the staging root; it has no folder of its own. */
  private static final String ROOT_SOURCE = "root";

  private final IngestionService ingestionService;
  private final ChunkStore store;
  private final Path stagingDir;
  private final long intervalMinutes;
  private @Nullable ScheduledExecutorService scheduler;

  /** Sources found in Qdrant without a staging folder on the previous pass. */
  private Set<String> missingLastPass = Set.of();

  /**
   * Creates the reconciler.
   *
   * @param ingestionService removes deleted files and retries failed ones
   * @param store lists the stored sources and deletes a deleted source's points
   * @param stagingDir staging root, bound from {@code ingest.staging-dir}; may be a symlink
   * @param intervalMinutes minutes between passes, bound from {@code
   *     ingest.reconcile-interval-minutes}; zero or negative disables reconciling
   */
  public StagingReconciler(
      IngestionService ingestionService,
      ChunkStore store,
      @Value("${ingest.staging-dir}") String stagingDir,
      @Value("${ingest.reconcile-interval-minutes:60}") long intervalMinutes) {
    this.ingestionService = ingestionService;
    this.store = store;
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
    // Periodic and fire-and-forget: reconcileSafely catches its own failures.
    var _ =
        scheduler.scheduleWithFixedDelay(
            this::reconcileSafely, 0, intervalMinutes, TimeUnit.MINUTES);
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
      return new Result(0, 0, 0);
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
    Result result = new Result(counts[0], counts[1], removeDeletedSources());
    if (result.removed() > 0 || result.retried() > 0) {
      log.info(
          "StagingReconciler: removed {} deleted files, rechecked {} failed ones",
          result.removed(),
          result.retried());
    }
    return result;
  }

  /**
   * Removes the points of sources whose staging folder has been gone for two passes in a row (see
   * the class comment). A Qdrant failure is logged and leaves everything for the next pass.
   *
   * @return the number of sources whose points were removed
   * @throws IOException if the staging root can't be listed
   */
  private int removeDeletedSources() throws IOException {
    Set<String> folders = new HashSet<>();
    try (Stream<Path> children = Files.list(stagingDir)) {
      children.filter(Files::isDirectory).forEach(dir -> folders.add(dir.getFileName().toString()));
    }
    if (folders.isEmpty()) {
      log.warn("StagingReconciler: {} holds no source folders; not removing any", stagingDir);
      missingLastPass = Set.of();
      return 0;
    }
    Set<String> missing;
    try {
      missing = new HashSet<>(store.storedSources());
    } catch (Exception e) {
      log.warn("StagingReconciler: could not list the stored sources -- {}", e.getMessage());
      return 0;
    }
    missing.removeAll(folders);
    missing.remove(ROOT_SOURCE);
    int removed = 0;
    Set<String> stillMissing = new HashSet<>();
    for (String source : missing) {
      if (!missingLastPass.contains(source)) {
        log.info(
            "StagingReconciler: source '{}' has points but no staging folder; removing them on the"
                + " next pass if it is still gone",
            source);
        stillMissing.add(source);
        continue;
      }
      try {
        store.deleteBySource(source);
        removed++;
        log.warn("StagingReconciler: removed every point of deleted source '{}'", source);
      } catch (Exception e) {
        stillMissing.add(source);
        log.warn("StagingReconciler: could not remove source '{}' -- {}", source, e.getMessage());
      }
    }
    missingLastPass = stillMissing;
    return removed;
  }
}
