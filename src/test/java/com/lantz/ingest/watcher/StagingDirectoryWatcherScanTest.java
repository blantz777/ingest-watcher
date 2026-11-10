package com.lantz.ingest.watcher;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.argThat;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.verify;

import com.lantz.ingest.service.IngestionService;
import com.lantz.ingest.status.IngestStatusService;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.attribute.PosixFilePermissions;
import java.time.Duration;
import java.util.concurrent.TimeUnit;
import org.awaitility.Awaitility;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.mockito.ArgumentMatcher;
import org.springframework.test.util.ReflectionTestUtils;

/** Startup, manual runs and the file filters, on a real (non-symlinked) staging directory. */
class StagingDirectoryWatcherScanTest {

  @TempDir Path tmp;

  private final IngestionService ingestion = mock(IngestionService.class);
  private final IngestStatusService status = mock(IngestStatusService.class);
  private Path staging;
  private Path locked;
  private StagingDirectoryWatcher watcher;

  @BeforeEach
  void setUp() {
    staging = tmp.toAbsolutePath().normalize();
  }

  @AfterEach
  void tearDown() throws Exception {
    if (watcher != null) watcher.stop();
    if (locked != null) {
      Files.setPosixFilePermissions(locked, PosixFilePermissions.fromString("rwx------"));
    }
  }

  private StagingDirectoryWatcher newWatcher(Path dir, String excluded, long sweepMinutes) {
    watcher =
        new StagingDirectoryWatcher(ingestion, status, dir.toString(), excluded, "", sweepMinutes);
    return watcher;
  }

  private static ArgumentMatcher<Path> named(String name) {
    return p -> p.getFileName().toString().equals(name);
  }

  private static void write(Path dir, String... names) throws Exception {
    Files.createDirectories(dir);
    for (String name : names) Files.writeString(dir.resolve(name), "x");
  }

  @Test
  void missingStagingDirIsCreatedAndTheSweepIsScheduled() throws Exception {
    Path real = tmp.toRealPath().resolve("new/staging");

    newWatcher(real, "", 60).start();

    assertThat(real).isDirectory();
    assertThat(watcher.startupComplete().get(30, TimeUnit.SECONDS)).isEqualTo(1);
    assertThat(ReflectionTestUtils.getField(watcher, "sweeper")).isNotNull();
  }

  @Test
  void unreadableDirectoriesAreSkippedByRegistrationAndScan() throws Exception {
    Path root = tmp.toRealPath().resolve("staging");
    write(root.resolve("npr"), "a.txt");
    write(root.resolve("npr/hts-cache"), "cached.txt");
    locked = Files.createDirectories(root.resolve("locked"));
    Files.setPosixFilePermissions(locked, PosixFilePermissions.fromString("---------"));

    newWatcher(root, "", 0).start();

    // staging root + npr; the unreadable directory can be neither watched nor scanned
    assertThat(watcher.startupComplete().get(30, TimeUnit.SECONDS)).isEqualTo(2);
    verify(ingestion).ingest(argThat(named("a.txt")), eq("startup"));
  }

  @Test
  void runSourceIngestsOnlyEligibleFilesAndRecordsTheSource() throws Exception {
    Path npr = staging.resolve("npr");
    write(
        npr,
        "story.txt",
        "Category_News.html",
        "ext.fandom.styles.html",
        "hts-log.txt",
        "logo.png",
        "Han_Solo.html",
        "Han_Solo3e7e.html");
    write(npr.resolve("hts-cache"), "cached.txt");
    newWatcher(staging, "", 0);

    int count = watcher.runSource("npr");

    assertThat(count).isEqualTo(2);
    verify(ingestion).ingest(argThat(named("story.txt")), eq("manual"));
    verify(ingestion).ingest(argThat(named("Han_Solo.html")), eq("manual"));
    verify(ingestion, never()).ingest(argThat(named("Han_Solo3e7e.html")), anyString());
    verify(ingestion, never()).ingest(argThat(named("cached.txt")), anyString());
    verify(status, org.mockito.Mockito.times(2)).recordRun("npr");
  }

  @Test
  void runSourceForAMissingOrExcludedSourceDoesNothing() throws Exception {
    write(staging.resolve("private"), "secret.txt");
    newWatcher(staging, "private,other", 0);

    assertThat(watcher.runSource("nope")).isZero();
    assertThat(watcher.runSource("private")).isZero();
    verify(ingestion, never()).ingest(any(), anyString());
  }

  @Test
  void filesInTheStagingRootBelongToTheRootSource() throws Exception {
    write(staging, "top.txt");
    newWatcher(staging, "", 0);

    watcher.sweep();

    verify(ingestion).ingest(argThat(named("top.txt")), eq("sweep"));
    verify(status).recordRun("root");
  }

  @Test
  void aFailingIngestIsLoggedAndTheWalkContinues() throws Exception {
    write(staging.resolve("npr"), "a.txt", "b.txt");
    doThrow(new IllegalStateException("boom"))
        .when(ingestion)
        .ingest(argThat(named("a.txt")), anyString());
    newWatcher(staging, "", 0);

    assertThat(watcher.runSource("npr")).isEqualTo(2);
    verify(ingestion).ingest(argThat(named("b.txt")), eq("manual"));
    verify(status).recordRun("npr");
  }

  @Test
  void sourceNamesThatLeaveTheStagingRootAreRejected() throws Exception {
    Path deep = staging.resolve("a/b/staging");
    Files.createDirectories(deep.resolve("ok"));
    Path outside = staging.resolve("elsewhere");
    write(outside, "f.txt");
    newWatcher(deep, "elsewhere", 0);

    for (String bad : new String[] {outside.toString(), "../../../elsewhere", "ok/..", "", "a/b"}) {
      assertThatThrownBy(() -> watcher.runSource(bad))
          .as(bad)
          .isInstanceOf(IllegalArgumentException.class);
    }
    assertThatThrownBy(() -> watcher.runSource(null)).isInstanceOf(IllegalArgumentException.class);
    assertThatThrownBy(() -> watcher.ingestRecentlyModified("../x", java.time.Instant.now()))
        .isInstanceOf(IllegalArgumentException.class);
    verify(ingestion, never()).ingest(any(), any());
  }

  @Test
  void sweepBeforeStartHasNoPollLoopToRestart() throws Exception {
    newWatcher(staging, "", 0);

    watcher.sweep();

    assertThat(ReflectionTestUtils.getField(watcher, "pollThread")).isNull();
  }

  @Test
  void sweepRestartsADeadPollLoop() throws Exception {
    newWatcher(staging, "", 0).start();
    watcher.startupComplete().get(30, TimeUnit.SECONDS);
    Thread first = (Thread) ReflectionTestUtils.getField(watcher, "pollThread");
    // Closing the watch service ends the poll loop.
    watcher.stop();
    Awaitility.await().atMost(Duration.ofSeconds(10)).until(() -> !first.isAlive());

    watcher.sweep();

    assertThat(ReflectionTestUtils.getField(watcher, "pollThread")).isNotSameAs(first);
  }

  @Test
  void aCrashingSweepIsContainedSoTheScheduleSurvives() {
    StagingDirectoryWatcher spied = spy(newWatcher(staging, "", 0));
    doThrow(new IllegalStateException("crash")).when(spied).sweep();

    spied.sweepSafely();

    verify(spied).sweep();
  }

  @Test
  void stopBeforeStartIsHarmless() {
    newWatcher(staging, "", 0).stop();
    assertThat(ReflectionTestUtils.getField(watcher, "watchService")).isNull();
  }
}
