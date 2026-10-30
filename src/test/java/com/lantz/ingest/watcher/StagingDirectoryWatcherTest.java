package com.lantz.ingest.watcher;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.argThat;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.timeout;
import static org.mockito.Mockito.verify;

import com.lantz.ingest.service.IngestionService;
import com.lantz.ingest.status.IngestStatusService;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.attribute.FileTime;
import java.time.Duration;
import java.time.Instant;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class StagingDirectoryWatcherTest {

  @TempDir Path tmp;

  private final IngestionService ingestion = mock(IngestionService.class);
  private final IngestStatusService status = mock(IngestStatusService.class);
  private StagingDirectoryWatcher watcher;

  @AfterEach
  void tearDown() {
    if (watcher != null) watcher.stop();
  }

  /** Real staging dir plus a symlink to it, mirroring ~/ingest/staging -> /Volumes/.../staging. */
  private Path[] realAndLink() throws IOException {
    Path real = Files.createDirectories(tmp.resolve("Volumes/Shuttle/staging")).toRealPath();
    Path link = Files.createSymbolicLink(tmp.resolve("staging"), real);
    return new Path[] {real, link};
  }

  private StagingDirectoryWatcher newWatcher(Path staging, long sweepMinutes) {
    return newWatcher(staging, "", sweepMinutes);
  }

  private StagingDirectoryWatcher newWatcher(Path staging, String unwatched, long sweepMinutes) {
    watcher =
        new StagingDirectoryWatcher(
            ingestion, status, staging.toString(), "", unwatched, sweepMinutes);
    return watcher;
  }

  /**
   * Starts a watcher and waits for its background startup (watch registration, initial scan) to
   * finish, so files a test creates afterwards can only be picked up by the path under test.
   *
   * @return the number of directories watched
   */
  private int startSettled(Path staging) throws Exception {
    newWatcher(staging, 0).start();
    return watcher.startupComplete().get(30, TimeUnit.SECONDS);
  }

  private static org.mockito.ArgumentMatcher<Path> named(String name) {
    return p -> p.getFileName().toString().equals(name);
  }

  @Test
  void symlinkedStagingRootIsScannedOnStartup() throws Exception {
    Path[] p = realAndLink();
    Files.writeString(Files.createDirectories(p[0].resolve("npr")).resolve("feed.xml"), "x");

    newWatcher(p[1], 0).start();

    verify(ingestion, timeout(10_000)).ingest(argThat(named("feed.xml")), eq("startup"));
  }

  @Test
  void stopDuringWatchRegistrationEndsItCleanly() throws Exception {
    Path[] p = realAndLink();
    for (int i = 0; i < 200; i++) {
      Files.createDirectories(p[0].resolve("src" + i));
    }
    newWatcher(p[1], 0).start();
    watcher.stop();

    // Whether stop() lands before, during or after the walk, registration must finish, not hang.
    assertThat(watcher.startupComplete().get(30, TimeUnit.SECONDS)).isBetween(0, 201);
  }

  @Test
  void symlinkedStagingRootStillWatchesPerSourceDirectories() throws Exception {
    Path[] p = realAndLink();
    Path npr = Files.createDirectories(p[0].resolve("npr"));
    assertThat(startSettled(p[1])).isEqualTo(2); // staging root + npr

    Files.writeString(npr.resolve("feed.xml"), "fresh");

    // macOS' polling WatchService can take ~10s to notice; the old bug never delivered at all.
    verify(ingestion, timeout(45_000)).ingest(argThat(named("feed.xml")), eq("watcher"));
  }

  @Test
  void unwatchedSourceGetsNoWatchButIsStillScannedAndSwept() throws Exception {
    Path[] p = realAndLink();
    Files.createDirectories(p[0].resolve("npr"));
    Path wiki = Files.createDirectories(p[0].resolve("memory-alpha/nested"));
    Files.writeString(wiki.resolve("Spock.md"), "x");

    newWatcher(p[1], "memory-alpha", 0).start();

    // staging root + npr only: memory-alpha and memory-alpha/nested are left unwatched
    assertThat(watcher.startupComplete().get(30, TimeUnit.SECONDS)).isEqualTo(2);
    verify(ingestion).ingest(argThat(named("Spock.md")), eq("startup"));

    Files.writeString(wiki.resolve("Kirk.md"), "x");
    watcher.sweep();
    verify(ingestion).ingest(argThat(named("Kirk.md")), eq("sweep"));
  }

  @Test
  void danglingSymlinkFailsStartupWithAClearMessage() throws Exception {
    Path link = Files.createSymbolicLink(tmp.resolve("staging"), tmp.resolve("not-mounted"));

    assertThatThrownBy(() -> newWatcher(link, 0).start())
        .isInstanceOf(IllegalStateException.class)
        .hasMessageContaining("unmounted volume");
  }

  @Test
  void sweepIngestsFilesChangedSinceStartupInDirectoriesTheWatcherNeverRegistered()
      throws Exception {
    Path[] p = realAndLink();
    startSettled(p[1]);

    // Created after startup, so it is in no watch registration (HTTrack-style new subdirectory).
    Path late = Files.createDirectories(p[0].resolve("wookieepedia/wiki")).resolve("Page.html");
    Files.writeString(late, "content");

    watcher.sweep();

    verify(ingestion).ingest(argThat(named("Page.html")), eq("sweep"));
  }

  @Test
  void sweepIgnoresFilesOlderThanTheWatermark() throws Exception {
    Path[] p = realAndLink();
    Path old = Files.createDirectories(p[0].resolve("npr")).resolve("old.xml");
    Files.writeString(old, "old");
    Files.setLastModifiedTime(old, FileTime.from(Instant.now().minus(Duration.ofDays(1))));
    startSettled(p[1]);

    watcher.sweep();

    verify(ingestion, never()).ingest(argThat(named("old.xml")), eq("sweep"));
  }

  @Test
  void sweepDoesNotRepeatWorkOnceTheWatermarkAdvances() throws Exception {
    Path[] p = realAndLink();
    startSettled(p[1]);
    Path f = Files.createDirectories(p[0].resolve("npr")).resolve("a.xml");
    Files.writeString(f, "a");
    // Backdate beyond the slack window so only the first sweep can see it.
    watcher.sweep();
    verify(ingestion).ingest(argThat(named("a.xml")), eq("sweep"));

    Files.setLastModifiedTime(f, FileTime.from(Instant.now().minus(Duration.ofHours(1))));
    watcher.sweep();

    verify(ingestion).ingest(argThat(named("a.xml")), eq("sweep")); // still exactly once
  }

  @Test
  void ingestRecentlyModifiedPicksUpOnlyFreshFilesAndSkipsTempAndCacheFiles() throws Exception {
    Path[] p = realAndLink();
    startSettled(p[1]);
    Path src = Files.createDirectories(p[0].resolve("memory-alpha/wiki"));
    Instant fetchStart = Instant.now();
    Files.writeString(src.resolve("New.html"), "new");
    Files.writeString(src.resolve("Partial.html.tmp"), "half");
    Files.writeString(src.resolve("feed.xml.sha256"), "abc");
    Path cache = Files.createDirectories(p[0].resolve("memory-alpha/hts-cache"));
    Files.writeString(cache.resolve("new.zip.html"), "cache");
    Path stale = src.resolve("Stale.html");
    Files.writeString(stale, "stale");
    Files.setLastModifiedTime(stale, FileTime.from(fetchStart.minus(Duration.ofDays(2))));

    int n = watcher.ingestRecentlyModified("memory-alpha", fetchStart);

    assertThat(n).isEqualTo(1);
    verify(ingestion).ingest(argThat(named("New.html")), eq("fetch"));
    verify(ingestion, never()).ingest(argThat(named("Stale.html")), any());
    verify(ingestion, never()).ingest(argThat(named("Partial.html.tmp")), any());
    verify(ingestion, never()).ingest(argThat(named("new.zip.html")), any());
  }

  @Test
  void ingestRecentlyModifiedForUnknownSourceIsANoOp() throws Exception {
    Path[] p = realAndLink();
    startSettled(p[1]);
    assertThat(watcher.ingestRecentlyModified("nope", Instant.now())).isZero();
  }

  @Test
  void httrackQueryVariantIsSkippedOnlyWhenItsBasePageExists() throws IOException {
    Path wiki = Files.createDirectories(tmp.resolve("wiki"));
    Path variant = Files.writeString(wiki.resolve("Han_Solo3e7e.html"), "x");
    Path orphan = Files.writeString(wiki.resolve("Decade.html"), "x");

    assertThat(StagingDirectoryWatcher.isHttrackVariant(variant)).isFalse();
    Files.writeString(wiki.resolve("Han_Solo.html"), "x");
    assertThat(StagingDirectoryWatcher.isHttrackVariant(variant)).isTrue();
    assertThat(StagingDirectoryWatcher.isHttrackVariant(orphan)).isFalse();
  }
}
