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

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.timeout;
import static org.mockito.Mockito.verify;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import net.blantz.ingest.feed.FeedSplitter;
import net.blantz.ingest.status.IngestActivityTracker;
import net.blantz.ingest.watcher.StagingScanner;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class FetchServiceTest {

  @TempDir Path scripts;

  private final StagingScanner scanner = mock(StagingScanner.class);
  private final FeedSplitter splitter = mock(FeedSplitter.class);
  private final IngestActivityTracker tracker = new IngestActivityTracker();
  private FetchService service;

  @BeforeEach
  void setUp() {
    service = newService(30, 30);
  }

  private FetchService newService(long quickTimeout, long longTimeout) {
    return new FetchService(
        scripts.toString(), tracker, scanner, splitter, "mirror", quickTimeout, longTimeout);
  }

  private void script(String name, String body) throws IOException {
    Files.writeString(scripts.resolve(name + ".sh"), "#!/bin/bash\n" + body + "\n");
  }

  private String lastStatus(String source) {
    return tracker.getFetchLog().stream()
        .filter(e -> e.source().equals(source))
        .findFirst()
        .map(IngestActivityTracker.FetchLogEntry::status)
        .orElse(null);
  }

  @Test
  void successfulFetchIngestsTheFreshFilesImmediately() throws Exception {
    script("npr", "echo fetched");

    assertThat(service.fetchAsync("npr")).isTrue();

    verify(scanner, timeout(10_000)).ingestRecentlyModified(eq("npr"), any(Instant.class));
    verify(splitter).split("npr");
    assertThat(lastStatus("npr")).isEqualTo("ok");
  }

  @Test
  void failedFetchDoesNotIngest() throws Exception {
    script("bbc", "exit 3");

    service.fetchAsync("bbc");

    await().atMost(Duration.ofSeconds(10)).until(() -> "error:3".equals(lastStatus("bbc")));
    verify(scanner, never()).ingestRecentlyModified(eq("bbc"), any());
    verify(splitter, never()).split("bbc");
  }

  @Test
  void duplicateRequestsForAQueuedOrRunningSourceAreDropped() throws Exception {
    script("slow", "sleep 2");

    assertThat(service.fetchAsync("slow")).isTrue();
    assertThat(service.fetchAsync("slow")).isFalse();
    assertThat(service.fetchAsync("slow")).isFalse();

    await().atMost(Duration.ofSeconds(15)).until(() -> "ok".equals(lastStatus("slow")));
    // Once finished, the source can be queued again; only the single accepted run was logged.
    assertThat(tracker.getFetchLog()).hasSize(1);
    await().atMost(Duration.ofSeconds(5)).until(() -> service.fetchAsync("slow"));
  }

  @Test
  void hungFetchIsKilledAtTheTimeoutAndDoesNotWedgeTheLane() throws Exception {
    FetchService quick = newService(1, 30);
    script("hang", "sleep 60");
    script("after", "echo ok");

    quick.fetchAsync("hang");
    quick.fetchAsync("after");

    await().atMost(Duration.ofSeconds(20)).until(() -> "timeout".equals(lastStatus("hang")));
    await().atMost(Duration.ofSeconds(10)).until(() -> "ok".equals(lastStatus("after")));
    verify(scanner, never()).ingestRecentlyModified(eq("hang"), any());
    verify(scanner, timeout(5_000)).ingestRecentlyModified(eq("after"), any());
  }

  @Test
  void longRunningSourceDoesNotBlockQuickFeeds() throws Exception {
    script("mirror", "sleep 8");
    script("npr", "echo ok");

    service.fetchAsync("mirror");
    await().atMost(Duration.ofSeconds(5)).until(() -> tracker.getActiveFetch() != null);
    service.fetchAsync("npr");

    // npr completes while the mirror is still running.
    await().atMost(Duration.ofSeconds(5)).until(() -> "ok".equals(lastStatus("npr")));
    assertThat(lastStatus("mirror")).isNull();
    await().atMost(Duration.ofSeconds(20)).until(() -> "ok".equals(lastStatus("mirror")));
  }

  @Test
  void postFetchIngestFailureDoesNotBreakBookkeepingOrTheLane() throws Exception {
    org.mockito.Mockito.doThrow(new IOException("boom"))
        .when(scanner)
        .ingestRecentlyModified(eq("npr"), any());
    script("npr", "echo ok");

    service.fetchAsync("npr");

    await().atMost(Duration.ofSeconds(10)).until(() -> "ok".equals(lastStatus("npr")));
    await().atMost(Duration.ofSeconds(5)).until(() -> service.fetchAsync("npr"));
  }

  @Test
  void unknownScriptIsHandledQuietly() {
    assertThat(service.scriptExists("ghost")).isFalse();
    assertThat(service.fetchAsync("ghost")).isTrue();
    await().atMost(Duration.ofSeconds(5)).until(() -> service.fetchAsync("ghost"));
    assertThat(tracker.getFetchLog()).isEmpty();
  }

  @Test
  void availableSourcesListsScriptsSorted() throws Exception {
    script("npr", "true");
    script("bbc", "true");
    Files.writeString(scripts.resolve("README.md"), "not a script");

    assertThat(service.availableSources()).containsExactly("bbc", "npr");
    assertThat(service.scriptExists("npr")).isTrue();
  }

  @Test
  void availableSourcesIsEmptyWhenTheScriptDirIsMissingOrUnreadable() throws Exception {
    FetchService missing =
        new FetchService(
            scripts.resolve("nope").toString(), tracker, scanner, splitter, "", 30, 30);
    assertThat(missing.availableSources()).isEmpty();

    Path locked = Files.createDirectory(scripts.resolve("locked"));
    Files.setPosixFilePermissions(
        locked, java.nio.file.attribute.PosixFilePermissions.fromString("---------"));
    try {
      FetchService unreadable =
          new FetchService(locked.toString(), tracker, scanner, splitter, "", 30, 30);
      assertThat(unreadable.availableSources()).isEmpty();
    } finally {
      Files.setPosixFilePermissions(
          locked, java.nio.file.attribute.PosixFilePermissions.fromString("rwx------"));
    }
  }

  @Test
  void blankLongRunningEntriesAreIgnoredAndZeroTimeoutsDisableTheWatchdog() throws Exception {
    FetchService svc =
        new FetchService(scripts.toString(), tracker, scanner, splitter, " mirror, ,,other ", 0, 0);
    script("mirror", "echo long");
    script("npr", "echo quick");

    svc.fetchAsync("mirror");
    svc.fetchAsync("npr");

    await().atMost(Duration.ofSeconds(10)).until(() -> "ok".equals(lastStatus("mirror")));
    await().atMost(Duration.ofSeconds(10)).until(() -> "ok".equals(lastStatus("npr")));
  }

  @Test
  void scriptThatCannotBeStartedIsRecordedAsAnError() throws Exception {
    FetchService failing =
        new FetchService(scripts.toString(), tracker, scanner, splitter, "mirror", 30, 30) {
          @Override
          Process startProcess(ProcessBuilder pb) throws IOException {
            assertThat(pb.environment()).containsEntry("SOURCE", "npr");
            throw new IOException("cannot run program");
          }
        };
    script("npr", "echo never");

    failing.fetchAsync("npr");

    await().atMost(Duration.ofSeconds(10)).until(() -> "error".equals(lastStatus("npr")));
    verify(scanner, never()).ingestRecentlyModified(eq("npr"), any());
    await().atMost(Duration.ofSeconds(5)).until(() -> failing.fetchAsync("npr"));
  }

  @Test
  void rejectedSubmissionReleasesTheSourceAndPropagates() throws Exception {
    ((java.util.concurrent.ExecutorService)
            org.springframework.test.util.ReflectionTestUtils.getField(service, "quickLane"))
        .shutdownNow();

    org.assertj.core.api.Assertions.assertThatThrownBy(() -> service.fetchAsync("npr"))
        .isInstanceOf(java.util.concurrent.RejectedExecutionException.class);
    // The failed submission must not leave the source marked in flight.
    org.assertj.core.api.Assertions.assertThatThrownBy(() -> service.fetchAsync("npr"))
        .isInstanceOf(java.util.concurrent.RejectedExecutionException.class);
  }
}
