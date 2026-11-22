package com.lantz.ingest.watcher;

import static java.nio.file.StandardWatchEventKinds.ENTRY_CREATE;
import static java.nio.file.StandardWatchEventKinds.ENTRY_MODIFY;
import static java.nio.file.StandardWatchEventKinds.OVERFLOW;

import com.lantz.ingest.service.IngestionService;
import com.lantz.ingest.status.IngestStatusService;
import jakarta.annotation.PostConstruct;
import jakarta.annotation.PreDestroy;
import java.io.IOException;
import java.nio.file.ClosedWatchServiceException;
import java.nio.file.FileAlreadyExistsException;
import java.nio.file.FileSystems;
import java.nio.file.FileVisitResult;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.SimpleFileVisitor;
import java.nio.file.WatchEvent;
import java.nio.file.WatchKey;
import java.nio.file.WatchService;
import java.nio.file.attribute.BasicFileAttributes;
import java.time.Duration;
import java.time.Instant;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

/**
 * Watches {@code ingest.staging-dir} for new or modified files using the JDK {@link WatchService},
 * and hands eligible files to {@link IngestionService}. Registers watches on all subdirectories
 * present at startup, in the background (see {@link #start}).
 *
 * <p>The watch service alone is not trusted to deliver every change: it only sees directories that
 * existed at startup (HTTrack creates new ones mid-mirror), it can overflow, and on macOS it is
 * polling-based. Three other paths therefore feed the same ingest: a startup scan, {@link
 * #runSource} (manual UI run) and {@link #ingestRecentlyModified} (right after a fetch finishes),
 * plus a periodic {@link #sweep} that re-checks everything modified since the previous sweep and
 * restarts the poll loop if it has died. All of them are safe to overlap because {@code
 * IngestionService} serializes per file and skips unchanged content.
 */
@Component
public class StagingDirectoryWatcher {

  private static final Logger log = LoggerFactory.getLogger(StagingDirectoryWatcher.class);

  /**
   * Overlap applied when selecting "recently modified" files, covering coarse filesystem timestamps
   * (e.g. 1-2s on HFS+/exFAT external drives) and small clock/ordering skew.
   */
  private static final Duration MTIME_SLACK = Duration.ofMinutes(2);

  private final IngestionService ingestionService;
  private final IngestStatusService statusService;
  private final Path configuredStagingDir;
  private final java.util.Set<String> excludedDirs;
  private final java.util.Set<String> unwatchedDirs;
  private final long sweepIntervalMinutes;

  /**
   * The real (symlink-resolved) staging root, set in {@link #start}. {@code Files.walk} and {@code
   * walkFileTree} do not follow a symlink at the start path, so a symlinked root would otherwise
   * register no per-source watches and scan nothing.
   */
  private volatile Path stagingDir;

  private volatile WatchService watchService;
  private volatile Thread pollThread;
  private volatile Instant sweepWatermark = Instant.now();
  private ScheduledExecutorService sweeper;

  /**
   * Completes once the background startup work (watch registration, then the initial scan) has
   * finished or been cut short by shutdown, with the number of directories watched (0 after a
   * shutdown). Lets tests wait for startup to settle before creating files.
   */
  private final CompletableFuture<Integer> startupComplete = new CompletableFuture<>();

  /**
   * Creates the watcher.
   *
   * @param ingestionService used to ingest eligible files as they are discovered
   * @param statusService used to record each source's last-run timestamp after ingest
   * @param stagingDir root directory to watch, bound from {@code ingest.staging-dir}; may be a
   *     symlink
   * @param excludedDirs comma-separated top-level subdirectory names to skip entirely, bound from
   *     {@code ingest.excluded-dirs}; blank means none excluded
   * @param unwatchedDirs comma-separated top-level subdirectory names that get no watch (but are
   *     still scanned, swept and ingested after a fetch), bound from {@code ingest.unwatched-dirs};
   *     blank means all are watched
   * @param sweepIntervalMinutes minutes between catch-up sweeps, bound from {@code
   *     ingest.sweep-interval-minutes}; zero or negative disables the sweep
   */
  public StagingDirectoryWatcher(
      IngestionService ingestionService,
      IngestStatusService statusService,
      @Value("${ingest.staging-dir}") String stagingDir,
      @Value("${ingest.excluded-dirs:}") String excludedDirs,
      @Value("${ingest.unwatched-dirs:}") String unwatchedDirs,
      @Value("${ingest.sweep-interval-minutes:15}") long sweepIntervalMinutes) {
    this.ingestionService = ingestionService;
    this.statusService = statusService;
    this.configuredStagingDir = Path.of(stagingDir);
    this.stagingDir = this.configuredStagingDir;
    this.excludedDirs =
        excludedDirs.isBlank() ? java.util.Set.of() : java.util.Set.of(excludedDirs.split(","));
    this.unwatchedDirs =
        unwatchedDirs.isBlank() ? java.util.Set.of() : java.util.Set.of(unwatchedDirs.split(","));
    this.sweepIntervalMinutes = sweepIntervalMinutes;
  }

  /**
   * Resolves the staging root to its real path, starts the poll loop and (if enabled) the periodic
   * sweep, then hands watch registration and the initial full scan to a background thread. Creates
   * the staging directory if it does not yet exist.
   *
   * <p>Registration runs in the background because on macOS the JDK watch service is polling-based:
   * registering a directory reads the attributes of every file in it, which for a large staging
   * tree (hundreds of directories, ~1M files) takes minutes and would otherwise hold up the web
   * server. Until it finishes, changes in not-yet-registered directories are picked up by the
   * initial scan that follows it, by post-fetch ingest and by the sweep.
   *
   * @throws IOException if the watch service cannot be created or the staging directory cannot be
   *     created/resolved
   * @throws IllegalStateException if the staging path exists but is not a usable directory (for
   *     example a symlink whose target volume is not mounted)
   */
  @PostConstruct
  public void start() throws IOException {
    sweepWatermark = Instant.now();
    if (!Files.isDirectory(configuredStagingDir)) {
      log.warn("StagingDirectoryWatcher: staging dir does not exist yet: {}", configuredStagingDir);
      log.warn(
          "StagingDirectoryWatcher: create it and restart, or it will be created on first fetch");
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
      log.info(
          "StagingDirectoryWatcher: staging dir {} resolves to {}",
          configuredStagingDir,
          stagingDir);
    }

    WatchService watcher = FileSystems.getDefault().newWatchService();
    watchService = watcher;
    startPollLoop(watcher);
    Thread.ofVirtual()
        .name("ingest-watch-register")
        .start(
            () -> {
              int registered = -1;
              try {
                registered = registerWatches(watcher);
                if (registered >= 0) {
                  initialScan();
                }
              } finally {
                startupComplete.complete(Math.max(registered, 0));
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
      sweeper.scheduleWithFixedDelay(
          this::sweepSafely, sweepIntervalMinutes, sweepIntervalMinutes, TimeUnit.MINUTES);
    }
    log.info(
        "StagingDirectoryWatcher: registering watches under {} in the background, sweep every {}"
            + " min",
        stagingDir,
        sweepIntervalMinutes > 0 ? sweepIntervalMinutes : "off");
  }

  /**
   * Registers a watch on the staging root and every eligible subdirectory, skipping excluded and
   * unwatched subtrees without listing them. A failed walk is logged rather than thrown: the scan
   * and sweep still cover the tree.
   *
   * @return the number of directories watched, or -1 if the watch service was closed (shutdown)
   *     before registration finished
   */
  private int registerWatches(WatchService watcher) {
    long startedAt = System.nanoTime();
    AtomicInteger registered = new AtomicInteger();
    try {
      Files.walkFileTree(
          stagingDir,
          new SimpleFileVisitor<>() {
            @Override
            public FileVisitResult preVisitDirectory(Path dir, BasicFileAttributes attrs) {
              if (isSkippedDirectory(dir) || isUnwatchedDirectory(dir)) {
                return FileVisitResult.SKIP_SUBTREE;
              }
              try {
                dir.register(watcher, ENTRY_CREATE, ENTRY_MODIFY);
                registered.incrementAndGet();
              } catch (IOException e) {
                log.warn("StagingDirectoryWatcher: cannot watch {} -- {}", dir, e.getMessage());
              }
              return FileVisitResult.CONTINUE;
            }

            @Override
            public FileVisitResult visitFileFailed(Path file, IOException exc) {
              return FileVisitResult.CONTINUE;
            }
          });
    } catch (ClosedWatchServiceException e) {
      log.info("StagingDirectoryWatcher: shutting down, watch registration stopped");
      return -1;
    } catch (IOException e) {
      log.error(
          "StagingDirectoryWatcher: watch registration failed after {} directories -- {}",
          registered.get(),
          e.getMessage());
    }
    log.info(
        "StagingDirectoryWatcher: watching {} ({} directories, registered in {}s)",
        stagingDir,
        registered.get(),
        TimeUnit.NANOSECONDS.toSeconds(System.nanoTime() - startedAt));
    return registered.get();
  }

  /** See {@link #startupComplete}. */
  CompletableFuture<Integer> startupComplete() {
    return startupComplete;
  }

  /** Stops the sweep and closes the watch service, which ends the poll loop. */
  @PreDestroy
  public void stop() {
    if (sweeper != null) {
      sweeper.shutdownNow();
    }
    WatchService watcher = watchService;
    if (watcher != null) {
      try {
        watcher.close();
      } catch (IOException e) {
        log.warn("StagingDirectoryWatcher: error closing watch service -- {}", e.getMessage());
      }
    }
  }

  private void startPollLoop(WatchService watcher) {
    pollThread = Thread.ofVirtual().name("ingest-watcher").start(() -> pollLoop(watcher));
  }

  private static final java.util.Set<String> SKIP_EXTENSIONS =
      java.util.Set.of(
          ".sha256", ".failed", ".tsv", ".csv", ".gz", ".zip", ".tar", ".bin", ".db", ".sqlite",
          ".jpg", ".jpeg", ".png", ".gif", ".svg", ".ico", ".woff", ".woff2", ".mp3", ".mp4",
          ".avi", ".mkv", ".pdf", ".js", ".css", ".lst", ".log", ".tmp");

  private static final java.util.Set<String> SKIP_DIRS = java.util.Set.of("hts-cache");

  private static final java.util.Set<String> SKIP_FILENAMES = java.util.Set.of("hts-log.txt");

  // Wiki structural pages (Category_, Portal_, Special_, etc.) and HTTrack JS resource
  // files (ext.fandom.*.html — dot in stem) are navigation/infra pages with no prose.
  private static final java.util.Set<String> SKIP_FILENAME_PREFIXES =
      java.util.Set.of(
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
  private static final java.util.regex.Pattern HTTRACK_VARIANT =
      java.util.regex.Pattern.compile("(.+)[0-9a-f]{4}\\.html");

  static boolean isHttrackVariant(Path path) {
    java.util.regex.Matcher m = HTTRACK_VARIANT.matcher(path.getFileName().toString());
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

  /** True for a source directory (and its subtree) listed in {@code ingest.unwatched-dirs}. */
  private boolean isUnwatchedDirectory(Path dir) {
    Path root = stagingDir;
    if (!dir.startsWith(root) || dir.equals(root)) return false;
    return unwatchedDirs.contains(root.relativize(dir).getName(0).toString());
  }

  private boolean isIngestible(Path path) {
    Path root = stagingDir;
    // Check excluded top-level subdirectories
    if (path.getNameCount() > root.getNameCount()) {
      String topDir = root.relativize(path).getName(0).toString();
      if (excludedDirs.contains(topDir)) return false;
    }
    // Check excluded directory names anywhere in the path
    for (Path part : path) {
      if (SKIP_DIRS.contains(part.toString())) return false;
    }
    String name = path.getFileName().toString().toLowerCase();
    if (SKIP_FILENAMES.contains(name)) return false;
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
      log.warn("StagingDirectoryWatcher.runSource: no directory for source '{}'", source);
      return 0;
    }
    log.info("StagingDirectoryWatcher.runSource: manual run for '{}'", source);
    int count = ingestTree(sourceDir, "manual", null);
    log.info("StagingDirectoryWatcher.runSource: '{}' complete, {} files", source, count);
    return count;
  }

  /**
   * Ingests the files under {@code staging/<source>/} modified at or after {@code since}. Called by
   * {@code FetchService} when a fetch script exits successfully, so freshly fetched content is
   * ingested deterministically instead of depending on a file-system event (which never arrives for
   * directories created after startup). Unchanged content is skipped by the hash check.
   *
   * @param source the source name whose staging subdirectory should be walked
   * @param since only files modified at or after this instant (less a small slack) are considered
   * @return the number of eligible files processed; 0 if the source directory doesn't exist
   * @throws IOException if the directory walk fails
   * @throws IllegalArgumentException if {@code source} is not a single directory name under staging
   */
  public int ingestRecentlyModified(String source, Instant since) throws IOException {
    Path sourceDir = sourceDir(source);
    if (!Files.isDirectory(sourceDir)) {
      log.warn("StagingDirectoryWatcher.ingestRecentlyModified: no directory for '{}'", source);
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
   * Catch-up pass: ingests every file modified since the previous sweep (less a small slack),
   * restarting the poll loop first if its thread has died. Only file times are examined, so an idle
   * sweep is cheap; content hashing happens only for files that actually changed.
   */
  void sweep() {
    ensurePollLoopAlive();
    Instant startedAt = Instant.now();
    try {
      int count = ingestTree(stagingDir, "sweep", sweepWatermark.minus(MTIME_SLACK));
      // Advance only after a complete walk so a failed one is retried over the same window.
      sweepWatermark = startedAt;
      if (count > 0) {
        log.info("StagingDirectoryWatcher: sweep ingested {} recently modified files", count);
      }
    } catch (IOException e) {
      log.error("StagingDirectoryWatcher: sweep failed -- {}", e.getMessage());
    }
  }

  /** Runs {@link #sweep} such that no exception can cancel the scheduled repetition. */
  void sweepSafely() {
    try {
      sweep();
    } catch (RuntimeException e) {
      log.error("StagingDirectoryWatcher: sweep crashed -- {}", e.toString(), e);
    }
  }

  private void ensurePollLoopAlive() {
    Thread t = pollThread;
    WatchService watcher = watchService;
    if ((t == null || !t.isAlive()) && watcher != null) {
      log.error("StagingDirectoryWatcher: poll loop thread is not running; restarting it");
      startPollLoop(watcher);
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
      log.error("StagingDirectoryWatcher: ingest failed for {} -- {}", file, e.getMessage());
    }
  }

  /**
   * Walks {@code root} and ingests each eligible file, skipping excluded/cache subtrees outright.
   *
   * @param root directory to walk (must be under the real staging root)
   * @param trigger label recorded with each ingest
   * @param modifiedSince if non-null, only files modified at or after this instant are ingested
   * @return number of eligible files handed to the ingester
   * @throws IOException if the walk itself fails
   */
  private int ingestTree(Path root, String trigger, Instant modifiedSince) throws IOException {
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
            if (modifiedSince != null
                && attrs.lastModifiedTime().toInstant().isBefore(modifiedSince)) {
              return FileVisitResult.CONTINUE;
            }
            if (isIngestible(file)) {
              ingestAndRecord(file, trigger);
              count.incrementAndGet();
            }
            return FileVisitResult.CONTINUE;
          }

          @Override
          public FileVisitResult visitFileFailed(Path file, IOException exc) {
            log.warn(
                "StagingDirectoryWatcher: skipping unreadable file {} -- {}",
                file,
                exc.getMessage());
            return FileVisitResult.CONTINUE;
          }
        });
    return count.get();
  }

  private void initialScan() {
    log.info("StagingDirectoryWatcher: starting initial scan of {}", stagingDir);
    int count = 0;
    try {
      count = ingestTree(stagingDir, "startup", null);
    } catch (IOException e) {
      log.error("StagingDirectoryWatcher: initial scan failed -- {}", e.getMessage());
    }
    log.info("StagingDirectoryWatcher: initial scan complete, processed {} files", count);
  }

  /** The watch-event loop; package-private so tests can drive it with a fake watch service. */
  @SuppressWarnings("unchecked")
  void pollLoop(WatchService watcher) {
    while (true) {
      WatchKey key;
      try {
        key = watcher.take();
      } catch (InterruptedException e) {
        Thread.currentThread().interrupt();
        log.info("StagingDirectoryWatcher: interrupted, stopping");
        return;
      } catch (ClosedWatchServiceException e) {
        log.info("StagingDirectoryWatcher: watch service closed, stopping");
        return;
      }
      try {
        for (WatchEvent<?> event : key.pollEvents()) {
          handleEvent(key, event);
        }
      } catch (RuntimeException e) {
        // One bad event must never end the loop: nothing restarts it except the sweep.
        log.error(
            "StagingDirectoryWatcher: error handling events for {} -- {}",
            key.watchable(),
            e.toString(),
            e);
      } finally {
        if (!key.reset()) {
          log.warn(
              "StagingDirectoryWatcher: watch on {} is no longer valid (directory removed or volume"
                  + " unmounted); the periodic sweep will still cover it",
              key.watchable());
        }
      }
    }
  }

  @SuppressWarnings("unchecked")
  private void handleEvent(WatchKey key, WatchEvent<?> event) {
    if (event.kind() == OVERFLOW) {
      // Events were dropped (and OVERFLOW carries no path). Catch up right away.
      log.warn(
          "StagingDirectoryWatcher: watch events overflowed for {}; running a catch-up sweep",
          key.watchable());
      ScheduledExecutorService s = sweeper;
      if (s != null) {
        s.execute(this::sweepSafely);
      }
      return;
    }
    if (event.kind() != ENTRY_CREATE && event.kind() != ENTRY_MODIFY) return;
    Path changed = ((Path) key.watchable()).resolve((Path) event.context());
    if (Files.isRegularFile(changed) && isIngestible(changed)) {
      ingestAndRecord(changed, "watcher");
    }
  }
}
