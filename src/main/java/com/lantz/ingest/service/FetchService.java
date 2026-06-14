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

    public FetchService(@Value("${fetch.script-dir:${user.home}/ingest/scripts}") String scriptDir,
                        IngestActivityTracker tracker) {
        this.scriptDir = Path.of(scriptDir);
        this.tracker = tracker;
    }

    public boolean scriptExists(String source) {
        return Files.isRegularFile(scriptDir.resolve(source + ".sh"));
    }

    /** Returns all source names that have a {source}.sh script in the feeds dir. */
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
