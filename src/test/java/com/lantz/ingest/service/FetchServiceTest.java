package com.lantz.ingest.service;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.timeout;
import static org.mockito.Mockito.verify;

import com.lantz.ingest.status.IngestActivityTracker;
import com.lantz.ingest.watcher.StagingDirectoryWatcher;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class FetchServiceTest {

  @TempDir Path scripts;

  private final StagingDirectoryWatcher watcher = mock(StagingDirectoryWatcher.class);
  private final IngestActivityTracker tracker = new IngestActivityTracker();
  private FetchService service;

  @BeforeEach
  void setUp() {
    service = newService(30, 30);
  }

  private FetchService newService(long quickTimeout, long longTimeout) {
    return new FetchService(
        scripts.toString(), tracker, watcher, "mirror", quickTimeout, longTimeout);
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

    verify(watcher, timeout(10_000)).ingestRecentlyModified(eq("npr"), any(Instant.class));
    assertThat(lastStatus("npr")).isEqualTo("ok");
  }

  @Test
  void failedFetchDoesNotIngest() throws Exception {
    script("bbc", "exit 3");

    service.fetchAsync("bbc");

    await().atMost(Duration.ofSeconds(10)).until(() -> "error:3".equals(lastStatus("bbc")));
    verify(watcher, never()).ingestRecentlyModified(eq("bbc"), any());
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
    verify(watcher, never()).ingestRecentlyModified(eq("hang"), any());
    verify(watcher, timeout(5_000)).ingestRecentlyModified(eq("after"), any());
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
        .when(watcher)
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
}
