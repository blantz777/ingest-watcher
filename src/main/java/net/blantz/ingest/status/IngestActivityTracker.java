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
package net.blantz.ingest.status;

import java.time.Instant;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.Deque;
import java.util.List;
import java.util.concurrent.ConcurrentHashMap;
import org.jspecify.annotations.Nullable;
import org.springframework.stereotype.Component;

/**
 * Tracks the in-flight files and fetches and a rolling log of recent activity. Thread-safe: ingests
 * and fetches can overlap (watcher, sweep, post-fetch ingest, manual runs, two fetch lanes), so
 * each is tracked by its own key in a concurrent map and a finishing task only clears its own
 * entry; the logs are synchronized on their deques.
 */
@Component
public class IngestActivityTracker {

  /** Creates the tracker with empty active-file/fetch state and empty logs. */
  public IngestActivityTracker() {}

  private static final int MAX_LOG = 200;

  /**
   * The file currently being ingested.
   *
   * @param path absolute path of the file being processed
   * @param source top-level staging subdirectory the file belongs to
   * @param trigger what initiated the ingest ({@code "watcher"}, {@code "manual"}, or {@code
   *     "startup"})
   * @param startedAt when processing began
   */
  public record ActiveFile(String path, String source, String trigger, Instant startedAt) {}

  /**
   * A completed ingest attempt, retained in the rolling activity log.
   *
   * @param path absolute path of the file that was processed
   * @param source top-level staging subdirectory the file belongs to
   * @param trigger what initiated the ingest ({@code "watcher"}, {@code "manual"}, or {@code
   *     "startup"})
   * @param startedAt when processing began
   * @param finishedAt when processing ended
   * @param status outcome, e.g. {@code "ok"}, {@code "empty"}, {@code "error"}
   * @param segments number of text segments upserted to Qdrant; 0 if none were produced
   */
  public record LogEntry(
      String path,
      String source,
      String trigger,
      Instant startedAt,
      Instant finishedAt,
      String status,
      int segments) {}

  /**
   * The fetch script currently running.
   *
   * @param source source name whose fetch script is executing
   * @param trigger always {@code "fetch"}; retained for symmetry with {@link ActiveFile}
   * @param startedAt when the fetch process was started
   */
  public record ActiveFetch(String source, String trigger, Instant startedAt) {}

  /**
   * A completed fetch attempt, retained in the rolling fetch log.
   *
   * @param source source name whose fetch script ran
   * @param startedAt when the fetch process was started
   * @param finishedAt when the fetch process exited
   * @param status outcome, e.g. {@code "ok"} or {@code "error:<exit code>"}
   */
  public record FetchLogEntry(
      String source, Instant startedAt, Instant finishedAt, String status) {}

  private final ConcurrentHashMap<String, ActiveFile> active = new ConcurrentHashMap<>();
  private final Deque<LogEntry> log = new ArrayDeque<>();
  private final ConcurrentHashMap<String, ActiveFetch> activeFetch = new ConcurrentHashMap<>();
  private final Deque<FetchLogEntry> fetchLog = new ArrayDeque<>();

  /**
   * Records that ingestion has begun for a file, making it visible as the active file until {@link
   * #finished} is called.
   *
   * @param path absolute path of the file being processed
   * @param source top-level staging subdirectory the file belongs to
   * @param trigger what initiated the ingest ({@code "watcher"}, {@code "manual"}, or {@code
   *     "startup"})
   */
  public void started(String path, String source, String trigger) {
    active.put(path, new ActiveFile(path, source, trigger, Instant.now()));
  }

  /**
   * Records that ingestion of a file has finished, clearing the active-file slot and appending an
   * entry to the rolling log — unless {@code status} is {@code "skipped"}, in which case no log
   * entry is recorded.
   *
   * @param path absolute path of the file that was processed
   * @param source top-level staging subdirectory the file belongs to
   * @param trigger what initiated the ingest ({@code "watcher"}, {@code "manual"}, or {@code
   *     "startup"})
   * @param startedAt when processing began, as recorded by {@link #started}
   * @param status outcome, e.g. {@code "ok"}, {@code "skipped"}, {@code "empty"}, {@code "error"}
   * @param segments number of text segments upserted to Qdrant; 0 if none were produced
   */
  @SuppressWarnings("PMD.UseObjectForClearerAPI")
  public void finished(
      String path, String source, String trigger, Instant startedAt, String status, int segments) {
    active.remove(path);
    if ("skipped".equals(status)) return;
    LogEntry entry =
        new LogEntry(path, source, trigger, startedAt, Instant.now(), status, segments);
    synchronized (log) {
      log.addFirst(entry);
      while (log.size() > MAX_LOG) log.removeLast();
    }
  }

  /**
   * Records that a fetch script has started running for a source, making it visible as the active
   * fetch until {@link #fetchFinished} is called.
   *
   * @param source the source name whose fetch script started
   */
  public void fetchStarted(String source) {
    activeFetch.put(source, new ActiveFetch(source, "fetch", Instant.now()));
  }

  /**
   * Records that a fetch script has finished running, clearing the active-fetch slot and appending
   * an entry to the rolling fetch log.
   *
   * @param source the source name whose fetch script finished
   * @param startedAt when the fetch process was started, as recorded by {@link #fetchStarted}
   * @param status outcome, e.g. {@code "ok"} or {@code "error:<exit code>"}
   */
  public void fetchFinished(String source, Instant startedAt, String status) {
    activeFetch.remove(source);
    FetchLogEntry entry = new FetchLogEntry(source, startedAt, Instant.now(), status);
    synchronized (fetchLog) {
      fetchLog.addFirst(entry);
      while (fetchLog.size() > MAX_LOG) fetchLog.removeLast();
    }
  }

  /**
   * Currently-processing file, or null if idle. If several ingests overlap, the most recently
   * started one is reported.
   *
   * @return the active file, or {@code null} if no ingest is in progress
   */
  public @Nullable ActiveFile getActive() {
    return active.values().stream().max(Comparator.comparing(ActiveFile::startedAt)).orElse(null);
  }

  /**
   * Currently-running fetch, or null if idle. If both fetch lanes are busy, the most recently
   * started fetch is reported.
   *
   * @return the active fetch, or {@code null} if no fetch is in progress
   */
  public @Nullable ActiveFetch getActiveFetch() {
    return activeFetch.values().stream()
        .max(Comparator.comparing(ActiveFetch::startedAt))
        .orElse(null);
  }

  /**
   * Most-recent ingest entries first, up to MAX_LOG.
   *
   * @return a snapshot copy of the ingest log, newest entries first
   */
  public List<LogEntry> getLog() {
    synchronized (log) {
      return new ArrayList<>(log);
    }
  }

  /**
   * Most-recent fetch entries first, up to MAX_LOG.
   *
   * @return a snapshot copy of the fetch log, newest entries first
   */
  public List<FetchLogEntry> getFetchLog() {
    synchronized (fetchLog) {
      return new ArrayList<>(fetchLog);
    }
  }
}
