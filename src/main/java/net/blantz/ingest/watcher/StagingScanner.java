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
import java.nio.file.FileAlreadyExistsException;
import java.nio.file.FileVisitResult;
import java.nio.file.Files;
import java.nio.file.LinkOption;
import java.nio.file.Path;
import java.nio.file.SimpleFileVisitor;
import java.nio.file.attribute.BasicFileAttributes;
import java.nio.file.attribute.FileTime;
import java.time.Duration;
import java.time.Instant;
import java.util.Locale;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import net.blantz.ingest.feed.FeedSplitter;
import net.blantz.ingest.service.IngestionService;
import net.blantz.ingest.status.IngestStatusService;
import org.jspecify.annotations.Nullable;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

/**
 * Finds the staged files to ingest under {@code ingest.staging-dir} and hands them to {@link
 * IngestionService}. Four ways in, all walks of the staging tree:
 *
 * <ul>
 *   <li>a full scan at startup, in the background ({@code trigger=startup});
 *   <li>{@link #ingestRecentlyModified} right after a fetch script succeeds ({@code
 *       trigger=fetch});
 *   <li>a periodic {@link #sweep} of everything changed since the previous sweep ({@code
 *       trigger=sweep}), for files that arrive any other way;
 *   <li>{@link #runSource}, a manual run from the dashboard ({@code trigger=manual}).
 * </ul>
 *
 * <p>There is no file-system watch. The JDK {@code WatchService} only saw directories that existed
 * at startup, could overflow, and on macOS polled every watched directory's files every 2s; the
 * post-fetch ingest and the sweep already covered everything it did (ingest-watcher#4). All the
 * walks are safe to overlap: {@code IngestionService} serializes per file and skips unchanged
 * content.
 */
@Component
public class StagingScanner {

  private static final Logger log = LoggerFactory.getLogger(StagingScanner.class);

  /**
   * Overlap applied when selecting "recently changed" files, covering coarse filesystem timestamps
   * (e.g. 1-2s on HFS+/exFAT external drives) and small clock/ordering skew.
   */
  private static final Duration MTIME_SLACK = Duration.ofMinutes(2);

  private static final long DEFAULT_CSV_MAX_BYTES = 20L * 1024 * 1024;

  private final IngestionService ingestionService;
  private final IngestStatusService statusService;
  private final Path configuredStagingDir;
  private final Set<String> excludedDirs;
  private final long sweepIntervalMinutes;
  private final long csvMaxBytes;

  /**
   * The real (symlink-resolved) staging root, set in {@link #start}. {@code Files.walk} and {@code
   * walkFileTree} do not follow a symlink at the start path, so a symlinked root would otherwise
   * scan nothing.
   */
  private volatile Path stagingDir;

  private volatile Instant sweepWatermark = Instant.now();
  private @Nullable ScheduledExecutorService sweeper;

  /**
   * Set by {@link #stop}: walks end at the next file. A flag, not an interrupt, which could fail
   * the file being parsed and count it as a failed ingest.
   */
  private volatile boolean stopped;

  /**
   * Completes once the background startup scan has finished, with the number of files it handed to
   * the ingest. Lets tests wait for startup to settle before creating files.
   */
  private final CompletableFuture<Integer> startupComplete = new CompletableFuture<>();

  /**
   * Creates the scanner.
   *
   * @param ingestionService used to ingest eligible files as they are found
   * @param statusService used to record each source's last-run timestamp after ingest
   * @param stagingDir root directory to scan, bound from {@code ingest.staging-dir}; may be a
   *     symlink
   * @param excludedDirs comma-separated top-level subdirectory names to skip entirely, bound from
   *     {@code ingest.excluded-dirs}; blank means none excluded
   * @param sweepIntervalMinutes minutes between catch-up sweeps, bound from {@code
   *     ingest.sweep-interval-minutes}; zero or negative disables the sweep
   * @param csvMaxBytes largest {@code .csv} file ingested, bound from {@code ingest.csv-max-bytes}
   */
  @Autowired
  public StagingScanner(
      IngestionService ingestionService,
      IngestStatusService statusService,
      @Value("${ingest.staging-dir}") String stagingDir,
      @Value("${ingest.excluded-dirs:}") String excludedDirs,
      @Value("${ingest.sweep-interval-minutes:15}") long sweepIntervalMinutes,
      @Value("${ingest.csv-max-bytes:" + DEFAULT_CSV_MAX_BYTES + "}") long csvMaxBytes) {
    this.ingestionService = ingestionService;
    this.statusService = statusService;
    this.configuredStagingDir = Path.of(stagingDir);
    this.stagingDir = this.configuredStagingDir;
    this.excludedDirs = excludedDirs.isBlank() ? Set.of() : Set.of(excludedDirs.split(","));
    this.sweepIntervalMinutes = sweepIntervalMinutes;
    this.csvMaxBytes = csvMaxBytes;
  }

  /** Creates the scanner with the default {@code .csv} size limit. Used by tests. */
  StagingScanner(
      IngestionService ingestionService,
      IngestStatusService statusService,
      String stagingDir,
      String excludedDirs,
      long sweepIntervalMinutes) {
    this(
        ingestionService,
        statusService,
        stagingDir,
        excludedDirs,
        sweepIntervalMinutes,
        DEFAULT_CSV_MAX_BYTES);
  }

  /**
   * Resolves the staging root to its real path, starts the periodic sweep (if enabled) and the
   * initial full scan, in the background so it doesn't hold up the web server. Creates the staging
   * directory if it does not yet exist.
   *
   * @throws IOException if the staging directory cannot be created or resolved
   * @throws IllegalStateException if the staging path exists but is not a usable directory (for
   *     example a symlink whose target volume is not mounted)
   */
  @PostConstruct
  public void start() throws IOException {
    sweepWatermark = Instant.now();
    if (!Files.isDirectory(configuredStagingDir)) {
      log.warn("StagingScanner: staging dir does not exist yet: {}", configuredStagingDir);
      try {
        Files.createDirectories(configuredStagingDir);
      } catch (FileAlreadyExistsException e) {
        throw new IllegalStateException(
            "Staging dir "
                + configuredStagingDir
                + " exists but is not a usable directory (dangling symlink or unmounted volume?)",
            e);
      }
    }
    stagingDir = configuredStagingDir.toRealPath();
    if (!stagingDir.equals(configuredStagingDir.toAbsolutePath().normalize())) {
      log.info("StagingScanner: staging dir {} resolves to {}", configuredStagingDir, stagingDir);
    }
    Thread.ofVirtual()
        .name("ingest-startup-scan")
        .start(
            () -> {
              int count = 0;
              try {
                count = initialScan();
              } finally {
                startupComplete.complete(count);
              }
            });
    if (sweepIntervalMinutes > 0) {
      sweeper =
          Executors.newSingleThreadScheduledExecutor(
              r -> {
                Thread t = new Thread(r, "ingest-sweeper");
                t.setDaemon(true);
                return t;
              });
      // Periodic and fire-and-forget: sweepSafely catches its own failures.
      var _ =
          sweeper.scheduleWithFixedDelay(
              this::sweepSafely, sweepIntervalMinutes, sweepIntervalMinutes, TimeUnit.MINUTES);
    }
    log.info(
        "StagingScanner: scanning {} in the background, sweep every {} min",
        stagingDir,
        sweepIntervalMinutes > 0 ? sweepIntervalMinutes : "off");
  }

  /** See {@link #startupComplete}. */
  CompletableFuture<Integer> startupComplete() {
    return startupComplete;
  }

  /** Stops the sweep and the startup scan. */
  @PreDestroy
  public void stop() {
    if (sweeper != null) {
      sweeper.shutdownNow();
    }
    stopped = true;
  }

  private static final Set<String> SKIP_EXTENSIONS =
      Set.of(
          ".sha256", ".failed", ".tsv", ".gz", ".zip", ".tar", ".bin", ".db", ".sqlite", ".jpg",
          ".jpeg", ".png", ".gif", ".svg", ".ico", ".woff", ".woff2", ".mp3", ".mp4", ".avi",
          ".mkv", ".pdf", ".js", ".css", ".lst", ".log", ".tmp");

  private static final Set<String> SKIP_DIRS = Set.of("hts-cache");

  private static final Set<String> SKIP_FILENAMES = Set.of("hts-log.txt");

  // Wiki structural pages (Category_, Portal_, Special_, etc.) and HTTrack JS resource
  // files (ext.fandom.*.html — dot in stem) are navigation/infra pages with no prose.
  private static final Set<String> SKIP_FILENAME_PREFIXES =
      Set.of(
          "category_",
          "portal_",
          "special_",
          "talk_",
          "file_",
          "template_",
          "help_",
          "mediawiki_",
          "user_");

  private static boolean isStructuralPage(String name) {
    for (String prefix : SKIP_FILENAME_PREFIXES) {
      if (name.startsWith(prefix)) return true;
    }
    // HTTrack saves JS resource files with .html extension; stem contains a dot
    if (name.endsWith(".html")) {
      String stem = name.substring(0, name.length() - 5);
      if (stem.contains(".")) return true;
    }
    return false;
  }

  /**
   * HTTrack saves each query-string variant of a page (history, oldid, action=..., tracking params)
   * as {@code <name><4 hex>.html} next to {@code <name>.html}. They are near-copies of the same
   * article, so only the base page is ingested.
   */
  private static final Pattern HTTRACK_VARIANT = Pattern.compile("(.+)[0-9a-f]{4}\\.html");

  static boolean isHttrackVariant(Path path) {
    Matcher m = HTTRACK_VARIANT.matcher(path.getFileName().toString());
    return m.matches() && Files.isRegularFile(path.resolveSibling(m.group(1) + ".html"));
  }

  /** True for directories whose whole subtree is never ingested (excluded source, hts-cache). */
  private boolean isSkippedDirectory(Path dir) {
    Path root = stagingDir;
    if (!dir.startsWith(root) || dir.equals(root)) return false;
    Path rel = root.relativize(dir);
    if (excludedDirs.contains(rel.getName(0).toString())) return true;
    for (Path part : rel) {
      if (SKIP_DIRS.contains(part.toString())) return true;
    }
    return false;
  }

  private boolean isIngestible(Path path, long size) {
    String name = path.getFileName().toString().toLowerCase(Locale.ROOT);
    if (SKIP_FILENAMES.contains(name)) return false;
    // A source's feed file: its items are ingested as documents of their own (FeedSplitter).
    if (FeedSplitter.isFeedFile(path, stagingDir)) return false;
    // A table is ingested as text; a big one (a data dump) would take hours to embed.
    if (name.endsWith(".csv") && size > csvMaxBytes) {
      log.debug("StagingScanner: skipping {} ({} bytes, over ingest.csv-max-bytes)", path, size);
      return false;
    }
    return !isStructuralPage(name)
        && SKIP_EXTENSIONS.stream().noneMatch(name::endsWith)
        && !isHttrackVariant(path);
  }

  /**
   * Re-ingests all files under {@code staging/<source>/}. Called from the status UI. Returns the
   * number of files processed.
   *
   * @param source the source name whose staging subdirectory should be walked
   * @return the number of eligible files processed; 0 if the source directory doesn't exist
   * @throws IOException if the directory walk fails
   * @throws IllegalArgumentException if {@code source} is not a single directory name under staging
   */
  public int runSource(String source) throws IOException {
    Path sourceDir = sourceDir(source);
    if (!Files.isDirectory(sourceDir)) {
      log.warn("StagingScanner.runSource: no directory for source '{}'", source);
      return 0;
    }
    log.info("StagingScanner.runSource: manual run for '{}'", source);
    int count = ingestTree(sourceDir, "manual", null);
    log.info("StagingScanner.runSource: '{}' complete, {} files", source, count);
    return count;
  }

  /**
   * Ingests the files under {@code staging/<source>/} changed at or after {@code since}. Called by
   * {@code FetchService} when a fetch script exits successfully, so freshly fetched content is
   * ingested right away rather than at the next sweep. Unchanged content is skipped by the hash
   * check.
   *
   * @param source the source name whose staging subdirectory should be walked
   * @param since only files changed at or after this instant (less a small slack) are considered
   * @return the number of eligible files processed; 0 if the source directory doesn't exist
   * @throws IOException if the directory walk fails
   * @throws IllegalArgumentException if {@code source} is not a single directory name under staging
   */
  public int ingestRecentlyModified(String source, Instant since) throws IOException {
    Path sourceDir = sourceDir(source);
    if (!Files.isDirectory(sourceDir)) {
      log.warn("StagingScanner.ingestRecentlyModified: no directory for '{}'", source);
      return 0;
    }
    return ingestTree(sourceDir, "fetch", since.minus(MTIME_SLACK));
  }

  /**
   * The staging subdirectory for a source name. The name comes from an HTTP path variable, so it
   * must be exactly one directory directly under the staging root: {@code resolve()} of an absolute
   * path, or of one with {@code ..}, would otherwise walk outside staging, where the
   * staging-relative filters (excluded sources, hts-cache) don't apply.
   */
  private Path sourceDir(String source) {
    Path root = stagingDir.normalize();
    Path dir = source == null || source.isBlank() ? root : root.resolve(source).normalize();
    if (!root.equals(dir.getParent())) {
      throw new IllegalArgumentException("Not a source under staging: '" + source + "'");
    }
    return dir;
  }

  /**
   * Catch-up pass: ingests every file changed since the previous sweep (less a small slack). Only
   * file times are examined, so an idle sweep is cheap; content hashing happens only for files that
   * actually changed.
   */
  void sweep() {
    Instant startedAt = Instant.now();
    try {
      int count = ingestTree(stagingDir, "sweep", sweepWatermark.minus(MTIME_SLACK));
      // Advance only after a complete walk so a failed one is retried over the same window.
      sweepWatermark = startedAt;
      if (count > 0) {
        log.info("StagingScanner: sweep ingested {} recently changed files", count);
      }
    } catch (IOException e) {
      log.error("StagingScanner: sweep failed -- {}", e.getMessage());
    }
  }

  /** Runs {@link #sweep} such that no exception can cancel the scheduled repetition. */
  void sweepSafely() {
    try {
      sweep();
    } catch (RuntimeException e) {
      log.error("StagingScanner: sweep crashed -- {}", e.toString(), e);
    }
  }

  /**
   * When a file last changed: its modification time, or its status-change time (ctime) if that is
   * later. A file copied or moved into staging with its old modification time kept ({@code cp -p},
   * {@code rsync -a}, {@code mv}) still gets a new ctime, so the sweep finds it. Falls back to the
   * modification time where the file system has no ctime.
   *
   * @param file the file
   * @param attrs its attributes, from the walk
   * @return the later of the two times
   */
  static Instant changedAt(Path file, BasicFileAttributes attrs) {
    Instant modified = attrs.lastModifiedTime().toInstant();
    try {
      Object ctime = Files.getAttribute(file, "unix:ctime", LinkOption.NOFOLLOW_LINKS);
      Instant changed = ((FileTime) ctime).toInstant();
      return changed.isAfter(modified) ? changed : modified;
    } catch (IOException | UnsupportedOperationException | IllegalArgumentException e) {
      return modified;
    }
  }

  /** Returns the top-level subdirectory name under stagingDir, used as the source key. */
  private String sourceName(Path file) {
    Path rel = stagingDir.relativize(file);
    return rel.getNameCount() > 1 ? rel.getName(0).toString() : "root";
  }

  private void ingestAndRecord(Path file, String trigger) {
    try {
      ingestionService.ingest(file, trigger);
      statusService.recordRun(sourceName(file));
    } catch (Exception e) {
      log.error("StagingScanner: ingest failed for {} -- {}", file, e.getMessage());
    }
  }

  /**
   * Walks {@code root} and ingests each eligible file, skipping excluded/cache subtrees outright.
   *
   * @param root directory to walk (must be under the real staging root)
   * @param trigger label recorded with each ingest
   * @param changedSince if non-null, only files changed at or after this instant are ingested
   * @return number of eligible files handed to the ingester
   * @throws IOException if the walk itself fails
   */
  private int ingestTree(Path root, String trigger, @Nullable Instant changedSince)
      throws IOException {
    AtomicInteger count = new AtomicInteger(0);
    Files.walkFileTree(
        root,
        new SimpleFileVisitor<>() {
          @Override
          public FileVisitResult preVisitDirectory(Path dir, BasicFileAttributes attrs) {
            return isSkippedDirectory(dir)
                ? FileVisitResult.SKIP_SUBTREE
                : FileVisitResult.CONTINUE;
          }

          @Override
          public FileVisitResult visitFile(Path file, BasicFileAttributes attrs) {
            if (stopped) return FileVisitResult.TERMINATE;
            if (changedSince != null && changedAt(file, attrs).isBefore(changedSince)) {
              return FileVisitResult.CONTINUE;
            }
            if (isIngestible(file, attrs.size())) {
              ingestAndRecord(file, trigger);
              count.incrementAndGet();
            }
            return FileVisitResult.CONTINUE;
          }

          @Override
          public FileVisitResult visitFileFailed(Path file, IOException exc) {
            log.warn("StagingScanner: skipping unreadable file {} -- {}", file, exc.getMessage());
            return FileVisitResult.CONTINUE;
          }
        });
    return count.get();
  }

  private int initialScan() {
    log.info("StagingScanner: starting initial scan of {}", stagingDir);
    int count = 0;
    try {
      count = ingestTree(stagingDir, "startup", null);
    } catch (IOException e) {
      log.error("StagingScanner: initial scan failed -- {}", e.getMessage());
    }
    log.info("StagingScanner: initial scan complete, processed {} files", count);
    return count;
  }
}
