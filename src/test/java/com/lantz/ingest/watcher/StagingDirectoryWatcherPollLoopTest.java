package com.lantz.ingest.watcher;

import static java.nio.file.StandardWatchEventKinds.ENTRY_CREATE;
import static java.nio.file.StandardWatchEventKinds.ENTRY_DELETE;
import static java.nio.file.StandardWatchEventKinds.ENTRY_MODIFY;
import static java.nio.file.StandardWatchEventKinds.OVERFLOW;
import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.argThat;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.timeout;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import com.lantz.ingest.service.IngestionService;
import com.lantz.ingest.status.IngestStatusService;
import java.nio.file.ClosedWatchServiceException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.WatchEvent;
import java.nio.file.WatchKey;
import java.nio.file.WatchService;
import java.util.List;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.mockito.ArgumentMatcher;

/** Drives the watch-event loop with a fake {@link WatchService} instead of the JDK's poller. */
class StagingDirectoryWatcherPollLoopTest {

  @TempDir Path tmp;

  private final IngestionService ingestion = mock(IngestionService.class);
  private final IngestStatusService status = mock(IngestStatusService.class);
  private final WatchService service = mock(WatchService.class);
  private Path staging;
  private StagingDirectoryWatcher watcher;

  @BeforeEach
  void setUp() throws Exception {
    staging = tmp.toRealPath();
  }

  @AfterEach
  void tearDown() {
    if (watcher != null) watcher.stop();
    Thread.interrupted(); // the loop under test re-asserts the interrupt it was stopped by
  }

  private StagingDirectoryWatcher newWatcher(long sweepMinutes) {
    watcher =
        new StagingDirectoryWatcher(
            ingestion, status, staging.toString(), "private", "", sweepMinutes);
    return watcher;
  }

  private static ArgumentMatcher<Path> named(String name) {
    return p -> p.getFileName().toString().equals(name);
  }

  @SuppressWarnings("unchecked")
  private static WatchEvent<Path> event(WatchEvent.Kind<?> kind, String name) {
    WatchEvent<Path> e = mock(WatchEvent.class);
    doReturn(kind).when(e).kind();
    doReturn(name == null ? null : Path.of(name)).when(e).context();
    return e;
  }

  private static WatchKey key(Path dir, boolean valid, WatchEvent<?>... events) {
    WatchKey k = mock(WatchKey.class);
    doReturn(dir).when(k).watchable();
    doReturn(List.of(events)).when(k).pollEvents();
    when(k.reset()).thenReturn(valid);
    return k;
  }

  @Test
  void createAndModifyEventsForEligibleFilesAreIngested() throws Exception {
    Path npr = Files.createDirectories(staging.resolve("npr"));
    Files.writeString(npr.resolve("new.txt"), "x");
    Files.writeString(npr.resolve("changed.txt"), "x");
    Files.writeString(npr.resolve("logo.png"), "x");
    Path priv = Files.createDirectories(staging.resolve("private"));
    Files.writeString(priv.resolve("secret.txt"), "x");
    Path cache = Files.createDirectories(npr.resolve("hts-cache"));
    Files.writeString(cache.resolve("cached.txt"), "x");
    Files.createDirectories(npr.resolve("subdir"));

    WatchKey nprKey =
        key(
            npr,
            false, // the directory went away: logged, the loop carries on
            event(OVERFLOW, null), // no sweeper yet: nothing to run
            event(ENTRY_DELETE, "gone.txt"),
            event(ENTRY_CREATE, "new.txt"),
            event(ENTRY_MODIFY, "changed.txt"),
            event(ENTRY_MODIFY, "vanished.txt"),
            event(ENTRY_CREATE, "logo.png"),
            event(ENTRY_CREATE, "subdir"));
    WatchKey excludedKey = key(priv, true, event(ENTRY_CREATE, "secret.txt"));
    WatchKey cacheKey = key(cache, true, event(ENTRY_CREATE, "cached.txt"));
    when(service.take())
        .thenReturn(nprKey, excludedKey, cacheKey)
        .thenThrow(new InterruptedException());

    newWatcher(0).pollLoop(service);

    assertThat(Thread.currentThread().isInterrupted()).isTrue();
    verify(ingestion).ingest(argThat(named("new.txt")), eq("watcher"));
    verify(ingestion).ingest(argThat(named("changed.txt")), eq("watcher"));
    verify(ingestion, org.mockito.Mockito.times(2)).ingest(any(), anyString());
    verify(status, org.mockito.Mockito.times(2)).recordRun("npr");
    verify(nprKey).reset();
  }

  @Test
  void aFailureHandlingOneKeyDoesNotEndTheLoop() throws Exception {
    Path npr = Files.createDirectories(staging.resolve("npr"));
    Files.writeString(npr.resolve("a.txt"), "x");
    WatchKey bad = mock(WatchKey.class);
    doReturn(npr).when(bad).watchable();
    when(bad.pollEvents()).thenThrow(new IllegalStateException("bad key"));
    when(bad.reset()).thenReturn(true);
    WatchKey good = key(npr, true, event(ENTRY_CREATE, "a.txt"));
    when(service.take()).thenReturn(bad, good).thenThrow(new ClosedWatchServiceException());

    newWatcher(0).pollLoop(service);

    verify(bad).reset();
    verify(ingestion).ingest(argThat(named("a.txt")), eq("watcher"));
  }

  @Test
  void overflowRunsACatchUpSweepRightAway() throws Exception {
    newWatcher(60).start();
    watcher.startupComplete().get(30, TimeUnit.SECONDS);
    Path npr = Files.createDirectories(staging.resolve("npr"));
    Files.writeString(npr.resolve("missed.txt"), "x");
    WatchKey overflow = key(npr, true, event(OVERFLOW, null));
    when(service.take()).thenReturn(overflow).thenThrow(new ClosedWatchServiceException());

    watcher.pollLoop(service);

    verify(ingestion, timeout(10_000)).ingest(argThat(named("missed.txt")), eq("sweep"));
    verify(ingestion, never()).ingest(argThat(named("missed.txt")), eq("watcher"));
  }
}
