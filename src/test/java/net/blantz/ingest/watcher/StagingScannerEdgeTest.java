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
import static org.mockito.ArgumentMatchers.argThat;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;

import ch.qos.logback.classic.Level;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.attribute.BasicFileAttributes;
import java.nio.file.attribute.FileTime;
import java.time.Duration;
import java.time.Instant;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import net.blantz.ingest.LogCapture;
import net.blantz.ingest.service.IngestionService;
import net.blantz.ingest.status.IngestStatusService;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.springframework.test.util.ReflectionTestUtils;

class StagingScannerEdgeTest {

  @TempDir Path tmp;

  private final IngestionService ingestion = mock(IngestionService.class);
  private final IngestStatusService status = mock(IngestStatusService.class);
  private StagingScanner watcher;
  private Path staging;

  @BeforeEach
  void setUp() throws Exception {
    staging = tmp.toRealPath();
  }

  @AfterEach
  void tearDown() {
    if (watcher != null) watcher.stop();
  }

  private StagingScanner newWatcher(Path dir, String excluded, long sweepMinutes) {
    watcher = new StagingScanner(ingestion, status, dir.toString(), excluded, sweepMinutes);
    return watcher;
  }

  private static void write(Path dir, String... names) throws Exception {
    Files.createDirectories(dir);
    for (String name : names) Files.writeString(dir.resolve(name), "x");
  }

  private static org.mockito.ArgumentMatcher<Path> named(String name) {
    return p -> p.getFileName().toString().equals(name);
  }

  @Test
  void theSweepRunsOnADaemonThreadAndStopEndsIt() throws Exception {
    newWatcher(staging, "", 60).start();
    ScheduledExecutorService sweeper =
        (ScheduledExecutorService) ReflectionTestUtils.getField(watcher, "sweeper");
    assertThat(sweeper).isNotNull();
    Thread t = sweeper.submit(Thread::currentThread).get(5, TimeUnit.SECONDS);
    assertThat(t.isDaemon()).isTrue();
    assertThat(t.getName()).isEqualTo("ingest-sweeper");

    watcher.stop();
    assertThat(sweeper.isShutdown()).isTrue();
  }

  @Test
  void aBlankExclusionListExcludesNothing() throws Exception {
    write(staging.resolve(" "), "a.txt");

    newWatcher(staging, " ", 0).start();

    assertThat(watcher.startupComplete().get(30, TimeUnit.SECONDS)).isEqualTo(1);
  }

  @Test
  void anEmptyEntryInTheExclusionListDoesNotExcludeTheStagingRoot() throws Exception {
    write(staging.resolve("npr"), "a.txt");

    newWatcher(staging, "x,,y", 0).start();

    assertThat(watcher.startupComplete().get(30, TimeUnit.SECONDS)).isEqualTo(1);
  }

  @Test
  void aModificationTimeLaterThanTheCtimeWins() throws Exception {
    Path f = Files.writeString(staging.resolve("f.txt"), "x");
    Instant future =
        Instant.now().plus(Duration.ofDays(1)).truncatedTo(java.time.temporal.ChronoUnit.SECONDS);
    Files.setLastModifiedTime(f, FileTime.from(future));
    BasicFileAttributes attrs = Files.readAttributes(f, BasicFileAttributes.class);

    assertThat(StagingScanner.changedAt(f, attrs)).isEqualTo(future);
  }

  @Test
  void aCsvOfExactlyTheLimitAndABigNonCsvFileAreIngested() throws Exception {
    Path data = Files.createDirectories(staging.resolve("data"));
    Files.writeString(data.resolve("exact.csv"), "a".repeat(100));
    Files.writeString(data.resolve("big.txt"), "a".repeat(500));
    watcher = new StagingScanner(ingestion, status, staging.toString(), "", 0, 100);

    assertThat(watcher.runSource("data")).isEqualTo(2);
    verify(ingestion).ingest(argThat(named("exact.csv")), eq("manual"));
    verify(ingestion).ingest(argThat(named("big.txt")), eq("manual"));
  }

  @Test
  void aDottedNameThatIsNotHtmlIsNotAStructuralPage() throws Exception {
    write(staging.resolve("docs"), "notes.v2.txt");

    assertThat(newWatcher(staging, "", 0).runSource("docs")).isEqualTo(1);
  }

  @Test
  void aNullSourceIsRejected() {
    newWatcher(staging, "", 0);

    assertThatThrownBy(() -> watcher.runSource(null)).isInstanceOf(IllegalArgumentException.class);
  }

  @Test
  void aMissingSourceIsReportedWithoutAWalk() throws Exception {
    newWatcher(staging, "", 0);
    try (LogCapture logs = LogCapture.of(StagingScanner.class)) {
      assertThat(watcher.runSource("ghost")).isZero();
      assertThat(watcher.ingestRecentlyModified("ghost", Instant.now())).isZero();
      assertThat(logs.messages()).hasSize(2).allMatch(m -> m.contains("no directory for"));
    }
  }

  @Test
  void startOnAPlainExistingDirLogsOnlyTheScanAndTheSweepInterval() throws Exception {
    try (LogCapture logs = LogCapture.of(StagingScanner.class)) {
      newWatcher(staging, "", 60).start();
      watcher.startupComplete().get(30, TimeUnit.SECONDS);
      assertThat(logs.messages(Level.WARN)).isEmpty();
      assertThat(logs.contains("resolves to")).isFalse();
      assertThat(logs.contains("sweep every 60 min")).isTrue();
    }
  }

  @Test
  void startThroughASymlinkLogsWhereItResolvesAndAnOffSweep() throws Exception {
    Path link =
        Files.createSymbolicLink(
            tmp.resolve("link"), Files.createDirectories(staging.resolve("real")));
    try (LogCapture logs = LogCapture.of(StagingScanner.class)) {
      newWatcher(link, "", 0).start();
      watcher.startupComplete().get(30, TimeUnit.SECONDS);
      assertThat(logs.contains("resolves to")).isTrue();
      assertThat(logs.contains("sweep every off min")).isTrue();
    }
  }

  @Test
  void onlyASweepThatIngestedSomethingIsLogged() throws Exception {
    newWatcher(staging, "", 0);
    try (LogCapture logs = LogCapture.of(StagingScanner.class)) {
      watcher.sweep();
      assertThat(logs.messages()).isEmpty();
    }
    write(staging.resolve("npr"), "new.txt");
    try (LogCapture logs = LogCapture.of(StagingScanner.class)) {
      watcher.sweep();
      assertThat(logs.messages(Level.INFO))
          .containsExactly("StagingScanner: sweep ingested 1 recently changed files");
    }
  }
}
