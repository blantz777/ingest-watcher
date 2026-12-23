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
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.argThat;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.verify;

import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.attribute.BasicFileAttributes;
import java.nio.file.attribute.PosixFilePermissions;
import java.util.concurrent.TimeUnit;
import net.blantz.ingest.service.IngestionService;
import net.blantz.ingest.status.IngestStatusService;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.mockito.ArgumentMatcher;
import org.springframework.test.util.ReflectionTestUtils;

/** Startup, manual runs and the file filters, on a real (non-symlinked) staging directory. */
class StagingScannerWalkTest {

  @TempDir Path tmp;

  private final IngestionService ingestion = mock(IngestionService.class);
  private final IngestStatusService status = mock(IngestStatusService.class);
  private Path staging;
  private Path locked;
  private StagingScanner watcher;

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

  private StagingScanner newWatcher(Path dir, String excluded, long sweepMinutes) {
    watcher = new StagingScanner(ingestion, status, dir.toString(), excluded, sweepMinutes);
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
    assertThat(watcher.startupComplete().get(30, TimeUnit.SECONDS)).isZero();
    assertThat(ReflectionTestUtils.getField(watcher, "sweeper")).isNotNull();
  }

  @Test
  void unreadableDirectoriesAreSkippedByTheScan() throws Exception {
    Path root = tmp.toRealPath().resolve("staging");
    write(root.resolve("npr"), "a.txt");
    write(root.resolve("npr/hts-cache"), "cached.txt");
    locked = Files.createDirectories(root.resolve("locked"));
    Files.setPosixFilePermissions(locked, PosixFilePermissions.fromString("---------"));

    newWatcher(root, "", 0).start();

    // only npr/a.txt: hts-cache is skipped and the unreadable directory can't be scanned
    assertThat(watcher.startupComplete().get(30, TimeUnit.SECONDS)).isEqualTo(1);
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
  void csvFilesAreIngestedUpToTheSizeLimit() throws Exception {
    Path data = Files.createDirectories(staging.resolve("data"));
    Files.writeString(data.resolve("small.csv"), "a,b\n1,2\n");
    Files.writeString(data.resolve("big.csv"), "a,b\n".repeat(100));
    Files.writeString(data.resolve("dump.tsv"), "a\tb\n");
    watcher = new StagingScanner(ingestion, status, staging.toString(), "", 0, 100);

    assertThat(watcher.runSource("data")).isEqualTo(1);
    verify(ingestion).ingest(argThat(named("small.csv")), eq("manual"));
    verify(ingestion, never()).ingest(argThat(named("big.csv")), anyString());
    verify(ingestion, never()).ingest(argThat(named("dump.tsv")), anyString());
  }

  @Test
  void aSourcesFeedFileIsLeftToItsItemsButAFeedDeeperDownIsNot() throws Exception {
    Path npr = staging.resolve("npr");
    write(npr, "feed.xml");
    write(npr.resolve("items"), "0123.md");
    write(staging.resolve("docs/blog"), "feed.xml");
    newWatcher(staging, "", 0);

    watcher.runSource("npr");
    watcher.runSource("docs");

    verify(ingestion).ingest(argThat(named("0123.md")), eq("manual"));
    verify(ingestion, never()).ingest(eq(npr.resolve("feed.xml")), anyString());
    verify(ingestion).ingest(eq(staging.resolve("docs/blog/feed.xml")), eq("manual"));
  }

  @Test
  void stopEndsAWalkAtTheNextFile() throws Exception {
    write(staging.resolve("npr"), "a.txt", "b.txt", "c.txt");
    newWatcher(staging, "", 0);
    doAnswer(
            inv -> {
              watcher.stop();
              return null;
            })
        .when(ingestion)
        .ingest(any(), anyString());

    assertThat(watcher.runSource("npr")).isEqualTo(1);
  }

  @Test
  void changedAtFallsBackToTheModificationTimeWithoutACtime() throws Exception {
    Path f = Files.writeString(staging.resolve("f.txt"), "x");
    BasicFileAttributes attrs = Files.readAttributes(f, BasicFileAttributes.class);
    Files.delete(f); // no ctime to read any more

    assertThat(StagingScanner.changedAt(f, attrs)).isEqualTo(attrs.lastModifiedTime().toInstant());
  }

  @Test
  void aCrashingSweepIsContainedSoTheScheduleSurvives() {
    StagingScanner spied = spy(newWatcher(staging, "", 0));
    doThrow(new IllegalStateException("crash")).when(spied).sweep();

    spied.sweepSafely();

    verify(spied).sweep();
  }

  @Test
  void stopBeforeStartIsHarmless() {
    newWatcher(staging, "", 0).stop();
    assertThat(ReflectionTestUtils.getField(watcher, "sweeper")).isNull();
  }

  @Test
  void aSourceNameThatIsOnlyWhitespaceIsRejected() {
    newWatcher(staging, "", 0);

    for (String blank : new String[] {" ", "\t", " \n "}) {
      assertThatThrownBy(() -> watcher.runSource(blank))
          .as(blank)
          .isInstanceOf(IllegalArgumentException.class);
    }
  }

  @Test
  void anEmptyEntryInTheExcludedListDoesNotExcludeTheWholeTree() throws Exception {
    Path root = tmp.toRealPath().resolve("staging");
    write(root.resolve("npr"), "a.txt");
    write(root.resolve("skipped"), "b.txt");

    newWatcher(root, ",skipped", 0).start();

    assertThat(watcher.startupComplete().get(30, TimeUnit.SECONDS)).isEqualTo(1);
    verify(ingestion).ingest(argThat(named("a.txt")), eq("startup"));
  }
}
