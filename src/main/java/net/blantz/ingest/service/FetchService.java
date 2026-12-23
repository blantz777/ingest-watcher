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
package net.blantz.ingest.service;

import java.io.BufferedReader;
import java.io.InputStreamReader;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Instant;
import java.util.Arrays;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.stream.Collectors;
import net.blantz.ingest.feed.FeedSplitter;
import net.blantz.ingest.status.IngestActivityTracker;
import net.blantz.ingest.watcher.StagingScanner;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Service;

/**
 * Runs per-source {@code feeds/{source}.sh} fetch scripts as background subprocesses and reports
 * progress through {@link IngestActivityTracker}.
 *
 * <p>Fetches run on two single-thread lanes. Quick fetches (RSS) share one lane; sources named in
 * {@code fetch.long-running-sources} (HTTrack mirrors that can take a day or more) get their own,
 * so a long crawl cannot hold up the news feeds behind it. Within a lane fetches run one at a time.
 * A source that is already queued or running is not queued again, so a stalled lane cannot build up
 * a backlog of duplicate requests that all replay at once when it frees up. Every fetch has a
 * timeout so one hung {@code curl} cannot wedge its lane forever.
 *
 * <p>When a script exits 0 the freshly written files are ingested immediately via {@link
 * StagingScanner#ingestRecentlyModified}, not at the next sweep.
 */
@Service
public class FetchService {

  private static final Logger log = LoggerFactory.getLogger(FetchService.class);

  private final Path scriptDir;
  private final IngestActivityTracker tracker;
  private final StagingScanner scanner;
  private final FeedSplitter feedSplitter;
  private final Set<String> longRunning;
  private final long quickTimeoutSeconds;
  private final long longTimeoutSeconds;

  private final ExecutorService quickLane = singleThreadLane("fetch-worker");
  private final ExecutorService longLane = singleThreadLane("fetch-mirror-worker");
  private final ScheduledExecutorService timeoutTimer =
      Executors.newSingleThreadScheduledExecutor(
          r -> {
            Thread t = new Thread(r, "fetch-timeout");
            t.setDaemon(true);
            return t;
          });

  /** Sources that are queued or running; guards against duplicate requests. */
  private final Set<String> inFlight = ConcurrentHashMap.newKeySet();

  private static ExecutorService singleThreadLane(String threadName) {
    return Executors.newSingleThreadExecutor(
        r -> {
          Thread t = new Thread(r, threadName);
          t.setDaemon(true);
          return t;
        });
  }

  /**
   * Creates the service.
   *
   * @param scriptDir directory scanned for {@code {source}.sh} feed scripts, bound from {@code
   *     fetch.script-dir}
   * @param tracker activity tracker updated as fetches start and finish
   * @param scanner used to ingest a source's freshly fetched files once its script succeeds
   * @param feedSplitter splits a fetched RSS feed into one file per item, before that ingest
   * @param longRunningSources comma-separated sources that run on the long-running lane, bound from
   *     {@code fetch.long-running-sources}
   * @param quickTimeoutSeconds timeout for quick-lane fetches, bound from {@code
   *     fetch.timeout-seconds}; zero or negative disables it
   * @param longTimeoutSeconds timeout for long-lane fetches, bound from {@code
   *     fetch.long-timeout-seconds}; zero or negative disables it
   */
  public FetchService(
      @Value("${fetch.script-dir:${user.home}/ingest/scripts}") String scriptDir,
      IngestActivityTracker tracker,
      StagingScanner scanner,
      FeedSplitter feedSplitter,
      @Value(
              "${fetch.long-running-sources:spring-docs,langchain4j-docs,baeldung,anthropic-doc,"
                  + "qdrant-doc,spring-ai-docs,memory-alpha,wookieepedia,arrowverse,"
                  + "marvel-database,imdb}")
          String longRunningSources,
      @Value("${fetch.timeout-seconds:600}") long quickTimeoutSeconds,
      @Value("${fetch.long-timeout-seconds:259200}") long longTimeoutSeconds) {
    this.scriptDir = Path.of(scriptDir);
    this.tracker = tracker;
    this.scanner = scanner;
    this.feedSplitter = feedSplitter;
    this.longRunning =
        Arrays.stream(longRunningSources.split(","))
            .map(String::strip)
            .filter(s -> !s.isEmpty())
            .collect(Collectors.toUnmodifiableSet());
    this.quickTimeoutSeconds = quickTimeoutSeconds;
    this.longTimeoutSeconds = longTimeoutSeconds;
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
   * Queues {@code feeds/{source}.sh} to run asynchronously and returns immediately. Progress is
   * visible via IngestActivityTracker.
   *
   * @param source the source name whose script should be run
   * @return {@code true} if the fetch was queued; {@code false} if that source is already queued or
   *     running, in which case nothing is added
   */
  public boolean fetchAsync(String source) {
    if (!inFlight.add(source)) {
      log.info(
          "FetchService: '{}' is already queued or running; ignoring duplicate request", source);
      return false;
    }
    ExecutorService lane = longRunning.contains(source) ? longLane : quickLane;
    try {
      lane.execute(
          () -> {
            try {
              fetch(source);
            } finally {
              inFlight.remove(source);
            }
          });
    } catch (RejectedExecutionException e) {
      inFlight.remove(source);
      throw e;
    }
    return true;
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

    boolean succeeded = false;
    try {
      ProcessBuilder pb =
          new ProcessBuilder("/bin/bash", script.toString()).redirectErrorStream(true);
      pb.environment().put("SOURCE", source);
      Process process = startProcess(pb);

      long timeoutSeconds = longRunning.contains(source) ? longTimeoutSeconds : quickTimeoutSeconds;
      AtomicBoolean timedOut = new AtomicBoolean();
      ScheduledFuture<?> watchdog = null;
      if (timeoutSeconds > 0) {
        watchdog =
            timeoutTimer.schedule(
                () -> {
                  timedOut.set(true);
                  log.error(
                      "FetchService: fetch for '{}' exceeded {}s; killing it",
                      source,
                      timeoutSeconds);
                  killTree(process);
                },
                timeoutSeconds,
                TimeUnit.SECONDS);
      }

      int exit;
      try {
        try (BufferedReader reader =
            new BufferedReader(
                new InputStreamReader(process.getInputStream(), StandardCharsets.UTF_8))) {
          String line;
          while ((line = reader.readLine()) != null) {
            log.info("FetchService [{}]: {}", source, line);
          }
        }
        exit = process.waitFor();
      } finally {
        if (watchdog != null) {
          watchdog.cancel(false);
        }
      }

      String status = timedOut.get() ? "timeout" : exit == 0 ? "ok" : "error:" + exit;
      log.info("FetchService: fetch for '{}' completed with exit code {}", source, exit);
      tracker.fetchFinished(source, startedAt, status);
      succeeded = exit == 0 && !timedOut.get();

    } catch (Exception e) {
      log.error("FetchService: fetch for '{}' failed -- {}", source, e.getMessage());
      tracker.fetchFinished(source, startedAt, "error");
    }

    if (succeeded) {
      ingestFetched(source, startedAt);
    }
  }

  /**
   * Starts the fetch script's process. A seam for tests, which override it to simulate a process
   * that cannot be started.
   */
  Process startProcess(ProcessBuilder pb) throws java.io.IOException {
    return pb.start();
  }

  /** Kills the script and everything it spawned (curl, httrack, ...). */
  private static void killTree(Process process) {
    process.descendants().forEach(ProcessHandle::destroyForcibly);
    process.destroyForcibly();
  }

  private void ingestFetched(String source, Instant startedAt) {
    try {
      feedSplitter.split(source);
      int count = scanner.ingestRecentlyModified(source, startedAt);
      log.info("FetchService: post-fetch ingest for '{}' processed {} files", source, count);
    } catch (Exception e) {
      // The periodic sweep will pick these files up; don't let this fail the fetch bookkeeping.
      log.warn("FetchService: post-fetch ingest for '{}' failed -- {}", source, e.getMessage());
    }
  }
}
