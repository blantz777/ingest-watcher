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

import java.io.IOException;
import java.lang.management.ManagementFactory;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Instant;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.stream.Stream;
import net.blantz.ingest.service.FetchService;
import net.blantz.ingest.watcher.StagingScanner;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RestController;

/**
 * REST endpoints backing the status dashboard: last-run timestamps per source, live ingest/fetch
 * activity, the list of sources with a fetch script, and on-demand fetch/re-ingest triggers.
 */
@RestController
public class IngestStatusController {

  private final Path statusDir;
  private final StagingScanner scanner;
  private final IngestActivityTracker activityTracker;
  private final FetchService fetchService;
  private final Instant startedAt =
      Instant.ofEpochMilli(ManagementFactory.getRuntimeMXBean().getStartTime());

  /**
   * Creates the controller.
   *
   * @param statusDir directory containing {@code {source}.last_run} timestamp files, bound from
   *     {@code ingest.status-dir}
   * @param scanner used to trigger a full re-ingest of a source's staged files
   * @param activityTracker source of live active-file/fetch state and logs
   * @param fetchService used to check for and trigger per-source fetch scripts
   */
  public IngestStatusController(
      @Value("${ingest.status-dir}") String statusDir,
      StagingScanner scanner,
      IngestActivityTracker activityTracker,
      FetchService fetchService) {
    this.statusDir = Path.of(statusDir);
    this.scanner = scanner;
    this.activityTracker = activityTracker;
    this.fetchService = fetchService;
  }

  /**
   * Reads every {@code {source}.last_run} file in the status directory.
   *
   * @return map of source name to its last-run timestamp string; {@code "unknown"} for any file
   *     that fails to read; empty if the status directory doesn't exist
   */
  @GetMapping(value = "/ingest/status", produces = MediaType.APPLICATION_JSON_VALUE)
  public Map<String, String> status() {
    Map<String, String> result = new TreeMap<>();
    // A missing (or non-directory) status dir fails Files.list with an IOException: empty result.
    try (Stream<Path> files = Files.list(statusDir)) {
      files
          .filter(p -> p.getFileName().toString().endsWith(".last_run"))
          .forEach(
              p -> {
                String source = p.getFileName().toString().replace(".last_run", "");
                try {
                  result.put(source, Files.readString(p).strip());
                } catch (IOException e) {
                  result.put(source, "unknown");
                }
              });
    } catch (IOException e) {
      // return whatever we collected
    }
    return result;
  }

  /**
   * Reports live ingest/fetch activity: the currently-active file (if any), the currently-active
   * fetch (if any), the recent ingest and fetch logs, and when this JVM started (the dashboard
   * header's "Up since").
   *
   * @return map with keys {@code active}, {@code activeFetch}, {@code log}, {@code fetchLog} and
   *     {@code watcherStarted} (ISO instant), suitable for direct JSON serialization
   */
  @GetMapping(value = "/ingest/activity", produces = MediaType.APPLICATION_JSON_VALUE)
  public Map<String, Object> activity() {
    Map<String, Object> result = new LinkedHashMap<>();

    IngestActivityTracker.ActiveFile active = activityTracker.getActive();
    if (active != null) {
      Map<String, Object> a = new LinkedHashMap<>();
      a.put("file", active.path());
      a.put("source", active.source());
      a.put("trigger", active.trigger());
      a.put("startedAt", active.startedAt().toString());
      result.put("active", a);
    } else {
      result.put("active", null);
    }

    IngestActivityTracker.ActiveFetch activeFetch = activityTracker.getActiveFetch();
    if (activeFetch != null) {
      Map<String, Object> f = new LinkedHashMap<>();
      f.put("source", activeFetch.source());
      f.put("startedAt", activeFetch.startedAt().toString());
      result.put("activeFetch", f);
    } else {
      result.put("activeFetch", null);
    }

    result.put(
        "log",
        activityTracker.getLog().stream()
            .map(
                e -> {
                  Map<String, Object> m = new LinkedHashMap<>();
                  m.put("file", e.path());
                  m.put("source", e.source());
                  m.put("trigger", e.trigger());
                  m.put("startedAt", e.startedAt().toString());
                  m.put("finishedAt", e.finishedAt().toString());
                  m.put("status", e.status());
                  m.put("segments", e.segments());
                  return m;
                })
            .toList());

    result.put(
        "fetchLog",
        activityTracker.getFetchLog().stream()
            .map(
                e -> {
                  Map<String, Object> m = new LinkedHashMap<>();
                  m.put("source", e.source());
                  m.put("startedAt", e.startedAt().toString());
                  m.put("finishedAt", e.finishedAt().toString());
                  m.put("status", e.status());
                  return m;
                })
            .toList());

    result.put("watcherStarted", startedAt.toString());
    return result;
  }

  /**
   * Lists sources that have a fetch script, for populating the dashboard's fetch buttons.
   *
   * @return sorted list of source names with a {@code {source}.sh} script
   */
  @GetMapping(value = "/ingest/fetch-scripts", produces = MediaType.APPLICATION_JSON_VALUE)
  public List<String> fetchScripts() {
    return fetchService.availableSources();
  }

  /**
   * Queues an asynchronous fetch for a source. Fetches run one at a time per lane, so this may
   * queue behind another source's in-progress fetch rather than starting immediately. A source that
   * is already queued or running is not queued again.
   *
   * @param source the source name to fetch
   * @return 202 Accepted if the fetch was queued or is already queued/running, or 400 Bad Request
   *     if no fetch script exists for the source
   */
  @PostMapping("/ingest/fetch/{source}")
  public ResponseEntity<Map<String, Object>> fetch(@PathVariable String source) {
    if (!fetchService.scriptExists(source)) {
      return ResponseEntity.badRequest()
          .body(Map.of("source", source, "error", "no fetch script found for this source"));
    }
    boolean queued = fetchService.fetchAsync(source);
    return ResponseEntity.accepted()
        .body(
            Map.of(
                "source", source, "status", queued ? "fetch queued" : "already queued or running"));
  }

  /**
   * Synchronously walks {@code staging/<source>/} and re-ingests every eligible file, via {@link
   * StagingScanner#runSource}.
   *
   * @param source the source name to re-ingest
   * @return 200 OK with the number of files processed, 400 Bad Request if {@code source} isn't a
   *     directory name under staging, or 500 Internal Server Error if the walk failed
   */
  @PostMapping("/ingest/run/{source}")
  public ResponseEntity<Map<String, Object>> run(@PathVariable String source) {
    try {
      int count = scanner.runSource(source);
      return ResponseEntity.ok(Map.of("source", source, "filesProcessed", count));
    } catch (IllegalArgumentException e) {
      return ResponseEntity.badRequest().body(Map.of("source", source, "error", e.getMessage()));
    } catch (IOException e) {
      return ResponseEntity.internalServerError()
          .body(Map.of("source", source, "error", e.getMessage()));
    }
  }
}
