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

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.attribute.PosixFilePermissions;
import java.util.List;
import java.util.Map;
import net.blantz.ingest.service.FetchService;
import net.blantz.ingest.watcher.StagingScanner;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;

class IngestStatusControllerTest {

  @TempDir Path statusDir;

  private final StagingScanner scanner = mock(StagingScanner.class);
  private final FetchService fetchService = mock(FetchService.class);
  private final IngestActivityTracker tracker = new IngestActivityTracker();
  private IngestStatusController controller;

  @BeforeEach
  void setUp() {
    controller = newController(statusDir);
  }

  private IngestStatusController newController(Path dir) {
    return new IngestStatusController(dir.toString(), scanner, tracker, fetchService);
  }

  @Test
  void statusReadsEveryLastRunFile() throws Exception {
    Files.writeString(statusDir.resolve("npr.last_run"), "2026-11-01T00:00:00Z\n");
    Files.writeString(statusDir.resolve("bbc.last_run"), "2026-11-02T00:00:00Z");
    Files.writeString(statusDir.resolve("notes.txt"), "ignored");
    // A last_run entry that cannot be read as a file is reported as unknown.
    Files.createDirectory(statusDir.resolve("broken.last_run"));

    Map<String, String> status = controller.status();

    assertThat(status)
        .containsExactly(
            Map.entry("bbc", "2026-11-02T00:00:00Z"),
            Map.entry("broken", "unknown"),
            Map.entry("npr", "2026-11-01T00:00:00Z"));
  }

  @Test
  void statusIsEmptyWhenTheDirectoryIsMissing() {
    assertThat(newController(statusDir.resolve("missing")).status()).isEmpty();
  }

  @Test
  void statusIsEmptyWhenTheDirectoryCannotBeListed() throws Exception {
    Path locked = Files.createDirectory(statusDir.resolve("locked"));
    Files.writeString(locked.resolve("npr.last_run"), "x");
    Files.setPosixFilePermissions(locked, PosixFilePermissions.fromString("---------"));
    try {
      assertThat(newController(locked).status()).isEmpty();
    } finally {
      Files.setPosixFilePermissions(locked, PosixFilePermissions.fromString("rwx------"));
    }
  }

  @Test
  void activityWhenIdleHasNullActiveEntriesAndEmptyLogs() {
    Map<String, Object> activity = controller.activity();

    assertThat(activity).containsKeys("active", "activeFetch", "log", "fetchLog", "watcherStarted");
    assertThat(java.time.Instant.parse((String) activity.get("watcherStarted")))
        .isBeforeOrEqualTo(java.time.Instant.now());
    assertThat(activity.get("active")).isNull();
    assertThat(activity.get("activeFetch")).isNull();
    assertThat((List<?>) activity.get("log")).isEmpty();
    assertThat((List<?>) activity.get("fetchLog")).isEmpty();
  }

  @SuppressWarnings("unchecked")
  @Test
  void activityReportsActiveWorkAndLogs() {
    tracker.started("/s/npr/a.xml", "npr", "scanner");
    tracker.fetchStarted("bbc");
    tracker.finished("/s/npr/b.xml", "npr", "sweep", java.time.Instant.EPOCH, "ok", 3);
    tracker.fetchFinished("cnn", java.time.Instant.EPOCH, "error:1");

    Map<String, Object> activity = controller.activity();

    Map<String, Object> active = (Map<String, Object>) activity.get("active");
    assertThat(active)
        .containsEntry("file", "/s/npr/a.xml")
        .containsEntry("source", "npr")
        .containsEntry("trigger", "scanner")
        .containsKey("startedAt");
    Map<String, Object> fetch = (Map<String, Object>) activity.get("activeFetch");
    assertThat(fetch).containsEntry("source", "bbc").containsKey("startedAt");
    List<Map<String, Object>> log = (List<Map<String, Object>>) activity.get("log");
    assertThat(log).hasSize(1);
    assertThat(log.get(0))
        .containsEntry("file", "/s/npr/b.xml")
        .containsEntry("source", "npr")
        .containsEntry("trigger", "sweep")
        .containsEntry("startedAt", "1970-01-01T00:00:00Z")
        .containsEntry("status", "ok")
        .containsEntry("segments", 3)
        .containsKey("finishedAt");
    List<Map<String, Object>> fetchLog = (List<Map<String, Object>>) activity.get("fetchLog");
    assertThat(fetchLog).hasSize(1);
    assertThat(fetchLog.get(0))
        .containsEntry("source", "cnn")
        .containsEntry("status", "error:1")
        .containsEntry("startedAt", "1970-01-01T00:00:00Z")
        .containsKey("finishedAt");
  }

  @Test
  void fetchScriptsListsTheAvailableSources() {
    when(fetchService.availableSources()).thenReturn(List.of("bbc", "npr"));
    assertThat(controller.fetchScripts()).containsExactly("bbc", "npr");
  }

  @Test
  void fetchWithoutAScriptIsABadRequest() {
    when(fetchService.scriptExists("ghost")).thenReturn(false);

    ResponseEntity<Map<String, Object>> resp = controller.fetch("ghost");

    assertThat(resp.getStatusCode()).isEqualTo(HttpStatus.BAD_REQUEST);
    assertThat(resp.getBody()).containsEntry("source", "ghost").containsKey("error");
  }

  @Test
  void fetchIsAcceptedWhetherQueuedOrAlreadyRunning() {
    when(fetchService.scriptExists("npr")).thenReturn(true);
    when(fetchService.fetchAsync("npr")).thenReturn(true, false);

    ResponseEntity<Map<String, Object>> queued = controller.fetch("npr");
    ResponseEntity<Map<String, Object>> dup = controller.fetch("npr");

    assertThat(queued.getStatusCode()).isEqualTo(HttpStatus.ACCEPTED);
    assertThat(queued.getBody()).containsEntry("status", "fetch queued");
    assertThat(dup.getStatusCode()).isEqualTo(HttpStatus.ACCEPTED);
    assertThat(dup.getBody()).containsEntry("status", "already queued or running");
  }

  @Test
  void runReportsTheNumberOfFilesProcessed() throws Exception {
    when(scanner.runSource("npr")).thenReturn(7);

    ResponseEntity<Map<String, Object>> resp = controller.run("npr");

    assertThat(resp.getStatusCode()).isEqualTo(HttpStatus.OK);
    assertThat(resp.getBody()).containsEntry("source", "npr").containsEntry("filesProcessed", 7);
  }

  @Test
  void runFailureIsAServerError() throws Exception {
    when(scanner.runSource("npr")).thenThrow(new IOException("walk failed"));

    ResponseEntity<Map<String, Object>> resp = controller.run("npr");

    assertThat(resp.getStatusCode()).isEqualTo(HttpStatus.INTERNAL_SERVER_ERROR);
    assertThat(resp.getBody()).containsEntry("error", "walk failed");
  }

  @Test
  void runOfASourceOutsideStagingIsABadRequest() throws Exception {
    when(scanner.runSource("/etc")).thenThrow(new IllegalArgumentException("Not a source"));

    ResponseEntity<Map<String, Object>> resp = controller.run("/etc");

    assertThat(resp.getStatusCode()).isEqualTo(HttpStatus.BAD_REQUEST);
    assertThat(resp.getBody()).containsEntry("error", "Not a source");
  }
}
