package com.lantz.ingest.watcher;

import static java.nio.file.StandardWatchEventKinds.ENTRY_CREATE;
import static java.nio.file.StandardWatchEventKinds.ENTRY_MODIFY;

import com.lantz.ingest.service.IngestionService;
import com.lantz.ingest.status.IngestStatusService;
import jakarta.annotation.PostConstruct;
import java.io.IOException;
import java.nio.file.FileSystems;
import java.nio.file.FileVisitResult;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.SimpleFileVisitor;
import java.nio.file.WatchEvent;
import java.nio.file.WatchKey;
import java.nio.file.WatchService;
import java.nio.file.attribute.BasicFileAttributes;
import java.util.concurrent.atomic.AtomicInteger;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

/**
 * Watches {@code ingest.staging-dir} for new or modified files using the JDK {@link WatchService},
 * and hands eligible files to {@link IngestionService}. Registers watches on all subdirectories
 * present at startup via {@link #start}; also exposes {@link #runSource} for on-demand re-walks
 * of a single source (used to pick up subdirectories, like those created by HTTrack mid-mirror,
 * that were never registered with the watch service).
 */
@Component
public class StagingDirectoryWatcher {

    private static final Logger log = LoggerFactory.getLogger(StagingDirectoryWatcher.class);

    private final IngestionService ingestionService;
    private final IngestStatusService statusService;
    private final Path stagingDir;
    private final java.util.Set<String> excludedDirs;

    /**
     * Creates the watcher.
     *
     * @param ingestionService used to ingest eligible files as they are discovered
     * @param statusService used to record each source's last-run timestamp after ingest
     * @param stagingDir root directory to watch, bound from {@code ingest.staging-dir}
     * @param excludedDirs comma-separated top-level subdirectory names to skip entirely, bound
     *     from {@code ingest.excluded-dirs}; blank means none excluded
     */
    public StagingDirectoryWatcher(IngestionService ingestionService,
                                   IngestStatusService statusService,
                                   @Value("${ingest.staging-dir}") String stagingDir,
                                   @Value("${ingest.excluded-dirs:}") String excludedDirs) {
        this.ingestionService = ingestionService;
        this.statusService = statusService;
        this.stagingDir = Path.of(stagingDir);
        this.excludedDirs = excludedDirs.isBlank() ? java.util.Set.of()
                : java.util.Set.of(excludedDirs.split(","));
    }

    /**
     * Registers a watch on the staging directory and every eligible subdirectory present at
     * startup, then starts the poll loop and an initial full scan on separate virtual threads.
     * Creates the staging directory if it does not yet exist.
     *
     * @throws IOException if the watch service cannot be created or the staging directory cannot
     *     be created/walked
     */
    @PostConstruct
    public void start() throws IOException {
        if (!Files.isDirectory(stagingDir)) {
            log.warn("StagingDirectoryWatcher: staging dir does not exist yet: {}", stagingDir);
            log.warn("StagingDirectoryWatcher: create it and restart, or it will be created on first fetch");
            Files.createDirectories(stagingDir);
        }
        WatchService watcher = FileSystems.getDefault().newWatchService();
        Files.walk(stagingDir)
                .filter(Files::isDirectory)
                .filter(p -> {
                    if (p.equals(stagingDir)) return true;
                    String topDir = stagingDir.relativize(p).getName(0).toString();
                    if (excludedDirs.contains(topDir)) return false;
                    for (Path part : p) {
                        if (SKIP_DIRS.contains(part.toString())) return false;
                    }
                    return true;
                })
                .forEach(p -> {
                    try {
                        p.register(watcher, ENTRY_CREATE, ENTRY_MODIFY);
                    } catch (IOException e) {
                        log.warn("StagingDirectoryWatcher: cannot watch {} -- {}", p, e.getMessage());
                    }
                });
        Thread.ofVirtual().name("ingest-watcher").start(() -> pollLoop(watcher));
        Thread.ofVirtual().name("ingest-initial-scan").start(this::initialScan);
        log.info("StagingDirectoryWatcher: watching {}", stagingDir);
    }

    private static final java.util.Set<String> SKIP_EXTENSIONS = java.util.Set.of(
            ".sha256", ".tsv", ".csv", ".gz", ".zip", ".tar", ".bin", ".db", ".sqlite",
            ".jpg", ".jpeg", ".png", ".gif", ".svg", ".ico", ".woff", ".woff2",
            ".mp3", ".mp4", ".avi", ".mkv", ".pdf",
            ".js", ".css", ".lst", ".log"
    );

    private static final java.util.Set<String> SKIP_DIRS = java.util.Set.of(
            "hts-cache"
    );

    private static final java.util.Set<String> SKIP_FILENAMES = java.util.Set.of(
            "hts-log.txt"
    );

    // Wiki structural pages (Category_, Portal_, Special_, etc.) and HTTrack JS resource
    // files (ext.fandom.*.html — dot in stem) are navigation/infra pages with no prose.
    private static final java.util.Set<String> SKIP_FILENAME_PREFIXES = java.util.Set.of(
            "category_", "portal_", "special_", "talk_", "file_",
            "template_", "help_", "mediawiki_", "user_"
    );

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

    private boolean isIngestible(Path path) {
        // Check excluded top-level subdirectories
        if (path.getNameCount() > stagingDir.getNameCount()) {
            String topDir = stagingDir.relativize(path).getName(0).toString();
            if (excludedDirs.contains(topDir)) return false;
        }
        // Check excluded directory names anywhere in the path
        for (Path part : path) {
            if (SKIP_DIRS.contains(part.toString())) return false;
        }
        String name = path.getFileName().toString().toLowerCase();
        if (SKIP_FILENAMES.contains(name)) return false;
        if (isStructuralPage(name)) return false;
        return SKIP_EXTENSIONS.stream().noneMatch(name::endsWith);
    }

    /**
     * Re-ingests all files under {@code staging/<source>/}. Called from the status UI.
     * Returns the number of files processed.
     *
     * @param source the source name whose staging subdirectory should be walked
     * @return the number of eligible files processed; 0 if the source directory doesn't exist
     * @throws IOException if the directory walk fails
     */
    public int runSource(String source) throws IOException {
        Path sourceDir = stagingDir.resolve(source);
        if (!Files.isDirectory(sourceDir)) {
            log.warn("StagingDirectoryWatcher.runSource: no directory for source '{}'", source);
            return 0;
        }
        log.info("StagingDirectoryWatcher.runSource: manual run for '{}'", source);
        AtomicInteger count = new AtomicInteger(0);
        Files.walkFileTree(sourceDir, new SimpleFileVisitor<>() {
            @Override
            public FileVisitResult visitFile(Path file, BasicFileAttributes attrs) {
                if (isIngestible(file)) {
                    ingestAndRecord(file, "manual");
                    count.incrementAndGet();
                }
                return FileVisitResult.CONTINUE;
            }
            @Override
            public FileVisitResult visitFileFailed(Path file, IOException exc) {
                log.warn("StagingDirectoryWatcher.runSource: skipping unreadable file {} -- {}", file, exc.getMessage());
                return FileVisitResult.CONTINUE;
            }
        });
        log.info("StagingDirectoryWatcher.runSource: '{}' complete, {} files", source, count.get());
        return count.get();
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

    private void initialScan() {
        log.info("StagingDirectoryWatcher: starting initial scan of {}", stagingDir);
        AtomicInteger count = new AtomicInteger(0);
        try {
            Files.walkFileTree(stagingDir, new SimpleFileVisitor<>() {
                @Override
                public FileVisitResult visitFile(Path file, BasicFileAttributes attrs) {
                    if (isIngestible(file)) {
                        ingestAndRecord(file, "startup");
                        count.incrementAndGet();
                    }
                    return FileVisitResult.CONTINUE;
                }
                @Override
                public FileVisitResult visitFileFailed(Path file, IOException exc) {
                    log.warn("StagingDirectoryWatcher: skipping unreadable file {} -- {}", file, exc.getMessage());
                    return FileVisitResult.CONTINUE;
                }
            });
        } catch (IOException e) {
            log.error("StagingDirectoryWatcher: initial scan failed -- {}", e.getMessage());
        }
        log.info("StagingDirectoryWatcher: initial scan complete, processed {} files", count.get());
    }

    @SuppressWarnings("unchecked")
    private void pollLoop(WatchService watcher) {
        while (true) {
            WatchKey key;
            try {
                key = watcher.take();
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                log.info("StagingDirectoryWatcher: interrupted, stopping");
                return;
            }
            for (WatchEvent<?> event : key.pollEvents()) {
                Path changed = ((Path) key.watchable()).resolve((Path) event.context());
                if (Files.isRegularFile(changed) && isIngestible(changed)) {
                    ingestAndRecord(changed, "watcher");
                }
            }
            key.reset();
        }
    }
}
