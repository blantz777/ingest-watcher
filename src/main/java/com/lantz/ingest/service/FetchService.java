package com.lantz.ingest.service;

import com.lantz.ingest.status.IngestActivityTracker;
import java.io.BufferedReader;
import java.io.InputStreamReader;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Instant;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Service;

/**
 * Runs per-source {@code feeds/{source}.sh} fetch scripts as background subprocesses, one at a
 * time, and reports progress through {@link IngestActivityTracker}.
 */
@Service
public class FetchService {

    private static final Logger log = LoggerFactory.getLogger(FetchService.class);

    private final Path scriptDir;
    private final IngestActivityTracker tracker;
    private final ExecutorService executor = Executors.newSingleThreadExecutor(r -> {
        Thread t = new Thread(r, "fetch-worker");
        t.setDaemon(true);
        return t;
    });

    /**
     * Creates the service.
     *
     * @param scriptDir directory scanned for {@code {source}.sh} feed scripts, bound from
     *     {@code fetch.script-dir}
     * @param tracker activity tracker updated as fetches start and finish
     */
    public FetchService(@Value("${fetch.script-dir:${user.home}/ingest/scripts}") String scriptDir,
                        IngestActivityTracker tracker) {
        this.scriptDir = Path.of(scriptDir);
        this.tracker = tracker;
    }

    /**
     * Checks whether a fetch script exists for the given source.
     *
     * @param source the source name
     * @return {@code true} if {@code {source}.sh} exists in the script directory
     */
    public boolean scriptExists(String source) {
        return Files.isRegularFile(scriptDir.resolve(source + ".sh"));
    }

    /**
     * Returns all source names that have a {source}.sh script in the feeds dir.
     *
     * @return sorted list of source names; empty if the script directory is missing or unreadable
     */
    public java.util.List<String> availableSources() {
        if (!Files.isDirectory(scriptDir)) return java.util.List.of();
        try (var stream = Files.list(scriptDir)) {
            return stream
                .map(p -> p.getFileName().toString())
                .filter(n -> n.endsWith(".sh"))
                .map(n -> n.substring(0, n.length() - 3))
                .sorted()
                .toList();
        } catch (java.io.IOException e) {
            log.warn("FetchService: could not list script dir -- {}", e.getMessage());
            return java.util.List.of();
        }
    }

    /**
     * Runs fetch-{source}.sh asynchronously. Returns immediately.
     * Progress is visible via IngestActivityTracker.
     *
     * @param source the source name whose script should be run; ignored (with a warning logged)
     *     if a fetch is already in progress for another source
     */
    public void fetchAsync(String source) {
        if (tracker.getActiveFetch() != null) {
            log.warn("FetchService: fetch already in progress for '{}', ignoring request for '{}'",
                    tracker.getActiveFetch().source(), source);
            return;
        }
        executor.submit(() -> fetch(source));
    }

    private void fetch(String source) {
        Path script = scriptDir.resolve(source + ".sh");
        if (!Files.isRegularFile(script)) {
            log.warn("FetchService: no script found for source '{}' at {}", source, script);
            return;
        }

        Instant startedAt = Instant.now();
        tracker.fetchStarted(source);
        log.info("FetchService: starting fetch for '{}' via {}", source, script);

        try {
            ProcessBuilder pb = new ProcessBuilder("/bin/bash", script.toString())
                    .redirectErrorStream(true);
            pb.environment().put("SOURCE", source);
            Process process = pb.start();

            try (BufferedReader reader = new BufferedReader(
                    new InputStreamReader(process.getInputStream()))) {
                String line;
                while ((line = reader.readLine()) != null) {
                    log.info("FetchService [{}]: {}", source, line);
                }
            }

            int exit = process.waitFor();
            String status = exit == 0 ? "ok" : "error:" + exit;
            log.info("FetchService: fetch for '{}' completed with exit code {}", source, exit);
            tracker.fetchFinished(source, startedAt, status);

        } catch (Exception e) {
            log.error("FetchService: fetch for '{}' failed -- {}", source, e.getMessage());
            tracker.fetchFinished(source, startedAt, "error");
        }
    }
}
