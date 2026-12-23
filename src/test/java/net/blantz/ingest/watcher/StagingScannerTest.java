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
package net.blantz.ingest.watcher;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.argThat;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.timeout;
import static org.mockito.Mockito.verify;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.attribute.FileTime;
import java.time.Duration;
import java.time.Instant;
import java.util.concurrent.TimeUnit;
import net.blantz.ingest.service.IngestionService;
import net.blantz.ingest.status.IngestStatusService;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.springframework.test.util.ReflectionTestUtils;

class StagingScannerTest {

  @TempDir Path tmp;

  private final IngestionService ingestion = mock(IngestionService.class);
  private final IngestStatusService status = mock(IngestStatusService.class);
  private StagingScanner watcher;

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

  private StagingScanner newWatcher(Path staging, long sweepMinutes) {
    watcher = new StagingScanner(ingestion, status, staging.toString(), "", sweepMinutes);
    return watcher;
  }

  /**
   * Starts a scanner and waits for its background startup scan to finish, so files a test creates
   * afterwards can only be picked up by the path under test.
   *
   * @return the number of files the startup scan handed to the ingest
   */
  private int startSettled(Path staging) throws Exception {
    newWatcher(staging, 0).start();
    return watcher.startupComplete().get(30, TimeUnit.SECONDS);
  }

  /** More than the scanner's two-minute slack for coarse file times. */
  private static final Duration SLACK = Duration.ofMinutes(3);

  /** Moves the sweep watermark past every file written so far, slack included. */
  private void afterTheSlack() {
    ReflectionTestUtils.setField(watcher, "sweepWatermark", Instant.now().plus(SLACK));
  }

  private static org.mockito.ArgumentMatcher<Path> named(String name) {
    return p -> p.getFileName().toString().equals(name);
  }

  @Test
  void symlinkedStagingRootIsScannedOnStartup() throws Exception {
    Path[] p = realAndLink();
    Files.writeString(Files.createDirectories(p[0].resolve("npr")).resolve("story.html"), "x");

    newWatcher(p[1], 0).start();

    verify(ingestion, timeout(10_000)).ingest(argThat(named("story.html")), eq("startup"));
  }

  @Test
  void danglingSymlinkFailsStartupWithAClearMessage() throws Exception {
    Path link = Files.createSymbolicLink(tmp.resolve("staging"), tmp.resolve("not-mounted"));

    assertThatThrownBy(() -> newWatcher(link, 0).start())
        .isInstanceOf(IllegalStateException.class)
        .hasMessageContaining("unmounted volume");
  }

  @Test
  void sweepIngestsFilesChangedSinceStartupInNewDirectories() throws Exception {
    Path[] p = realAndLink();
    startSettled(p[1]);

    // Created after startup (HTTrack-style new subdirectory).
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
    startSettled(p[1]);
    afterTheSlack();

    watcher.sweep();

    verify(ingestion, never()).ingest(argThat(named("old.xml")), eq("sweep"));
  }

  @Test
  void sweepFindsAFileCopiedInWithItsOldModificationTime() throws Exception {
    Path[] p = realAndLink();
    startSettled(p[1]);
    Path copied = Files.createDirectories(p[0].resolve("npr")).resolve("copied.xml");
    Files.writeString(copied, "copied");
    // cp -p / rsync -a: an old modification time, but the status-change time is now.
    Files.setLastModifiedTime(copied, FileTime.from(Instant.now().minus(Duration.ofDays(30))));

    watcher.sweep();

    verify(ingestion).ingest(argThat(named("copied.xml")), eq("sweep"));
  }

  @Test
  void sweepDoesNotRepeatWorkOnceTheWatermarkAdvances() throws Exception {
    Path[] p = realAndLink();
    startSettled(p[1]);
    Path f = Files.createDirectories(p[0].resolve("npr")).resolve("a.xml");
    Files.writeString(f, "a");
    watcher.sweep();
    verify(ingestion).ingest(argThat(named("a.xml")), eq("sweep"));

    afterTheSlack();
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

    int n = watcher.ingestRecentlyModified("memory-alpha", fetchStart);

    assertThat(n).isEqualTo(1);
    verify(ingestion).ingest(argThat(named("New.html")), eq("fetch"));
    // Files changed before the fetch (less the slack) are left out.
    assertThat(watcher.ingestRecentlyModified("memory-alpha", Instant.now().plus(SLACK))).isZero();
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

    assertThat(StagingScanner.isHttrackVariant(variant)).isFalse();
    Files.writeString(wiki.resolve("Han_Solo.html"), "x");
    assertThat(StagingScanner.isHttrackVariant(variant)).isTrue();
    assertThat(StagingScanner.isHttrackVariant(orphan)).isFalse();
  }
}
