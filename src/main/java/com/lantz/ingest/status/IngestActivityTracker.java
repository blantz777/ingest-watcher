package com.lantz.ingest.status;

import java.time.Instant;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Deque;
import java.util.List;
import java.util.concurrent.atomic.AtomicReference;
import org.springframework.stereotype.Component;

/**
 * Tracks the currently-processing file and a rolling log of recent ingest activity.
 * Thread-safe: active file uses AtomicReference; log is synchronized on the deque.
 */
@Component
public class IngestActivityTracker {

    private static final int MAX_LOG = 200;

    public record ActiveFile(String path, String source, String trigger, Instant startedAt) {}

    public record LogEntry(String path, String source, String trigger,
                           Instant startedAt, Instant finishedAt,
                           String status, int segments) {}

    public record ActiveFetch(String source, String trigger, Instant startedAt) {}
    public record FetchLogEntry(String source, Instant startedAt, Instant finishedAt, String status) {}

    private final AtomicReference<ActiveFile> active = new AtomicReference<>();
    private final Deque<LogEntry> log = new ArrayDeque<>();
    private final AtomicReference<ActiveFetch> activeFetch = new AtomicReference<>();
    private final Deque<FetchLogEntry> fetchLog = new ArrayDeque<>();

    public void started(String path, String source, String trigger) {
        active.set(new ActiveFile(path, source, trigger, Instant.now()));
    }

    public void finished(String path, String source, String trigger,
                         Instant startedAt, String status, int segments) {
        active.compareAndSet(active.get(), null);
        if ("skipped".equals(status)) return;
        LogEntry entry = new LogEntry(path, source, trigger, startedAt, Instant.now(), status, segments);
        synchronized (log) {
            log.addFirst(entry);
            while (log.size() > MAX_LOG) log.removeLast();
        }
    }

    public void fetchStarted(String source) {
        activeFetch.set(new ActiveFetch(source, "fetch", Instant.now()));
    }

    public void fetchFinished(String source, Instant startedAt, String status) {
        activeFetch.compareAndSet(activeFetch.get(), null);
        FetchLogEntry entry = new FetchLogEntry(source, startedAt, Instant.now(), status);
        synchronized (fetchLog) {
            fetchLog.addFirst(entry);
            while (fetchLog.size() > MAX_LOG) fetchLog.removeLast();
        }
    }

    /** Currently-processing file, or null if idle. */
    public ActiveFile getActive() { return active.get(); }

    /** Currently-running fetch, or null if idle. */
    public ActiveFetch getActiveFetch() { return activeFetch.get(); }

    /** Most-recent ingest entries first, up to MAX_LOG. */
    public List<LogEntry> getLog() {
        synchronized (log) { return new ArrayList<>(log); }
    }

    /** Most-recent fetch entries first, up to MAX_LOG. */
    public List<FetchLogEntry> getFetchLog() {
        synchronized (fetchLog) { return new ArrayList<>(fetchLog); }
    }
}
