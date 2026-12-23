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
package net.blantz.ingest.hash;

import static org.assertj.core.api.Assertions.assertThat;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.stream.Stream;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class ChangeDetectorTest {

  private final ChangeDetector detector = new ChangeDetector();

  @TempDir Path dir;

  @Test
  void checkHasNoSideEffectsSoAnUncommittedFileStaysChanged() throws IOException {
    Path f = dir.resolve("feed.xml");
    Files.writeString(f, "hello");

    assertThat(detector.check(f).changed()).isTrue();
    assertThat(dir.resolve("feed.xml.sha256")).doesNotExist();
    // Simulates a failed ingest: nothing committed, so the next attempt must retry.
    assertThat(detector.check(f).changed()).isTrue();
  }

  @Test
  void committedHashSuppressesUntilContentChanges() throws IOException {
    Path f = dir.resolve("feed.xml");
    Files.writeString(f, "v1");
    ChangeDetector.Check first = detector.check(f);
    detector.commit(f, first.hash());

    assertThat(detector.check(f).changed()).isFalse();

    Files.writeString(f, "v2");
    ChangeDetector.Check second = detector.check(f);
    assertThat(second.changed()).isTrue();
    assertThat(second.hash()).isNotEqualTo(first.hash());
  }

  @Test
  void commitRecordsTheHashThatWasCheckedNotWhateverIsOnDiskNow() throws IOException {
    Path f = dir.resolve("feed.xml");
    Files.writeString(f, "v1");
    ChangeDetector.Check checked = detector.check(f);

    // File is rewritten while the (slow) ingest of v1 is still running.
    Files.writeString(f, "v2");
    detector.commit(f, checked.hash());

    assertThat(detector.check(f).changed()).isTrue();
  }

  @Test
  void commitLeavesNoTempFileAndIgnoresNullHash() throws IOException {
    Path f = dir.resolve("feed.xml");
    Files.writeString(f, "x");
    detector.commit(f, null);
    assertThat(dir.resolve("feed.xml.sha256")).doesNotExist();

    detector.commit(f, detector.check(f).hash());
    try (Stream<Path> files = Files.list(dir)) {
      assertThat(files.map(p -> p.getFileName().toString()))
          .containsExactlyInAnyOrder("feed.xml", "feed.xml.sha256");
    }
  }

  @Test
  void unreadableFileIsTreatedAsChangedWithNoHashToCommit() {
    ChangeDetector.Check check = detector.check(dir.resolve("missing.txt"));
    assertThat(check.changed()).isTrue();
    assertThat(check.hash()).isNull();
  }

  @Test
  void switchingCollectionsMakesCommittedFilesLookChangedAgain() throws IOException {
    Path f = dir.resolve("feed.xml");
    Files.writeString(f, "v1");
    ChangeDetector v1 = new ChangeDetector("documents", List.of());
    v1.commit(f, v1.check(f).hash());
    assertThat(v1.check(f).changed()).isFalse();

    assertThat(new ChangeDetector("documents_v2", List.of()).check(f).changed()).isTrue();
    // a bare-hash sidecar from before collection tagging doesn't match a tagged detector either
    detector.commit(f, detector.check(f).hash());
    assertThat(v1.check(f).changed()).isTrue();
  }

  @Test
  void aCarriedOverCollectionsSidecarStillCounts() throws IOException {
    Path f = dir.resolve("item.md");
    Files.writeString(f, "v1");
    ChangeDetector v2 = new ChangeDetector("documents_v2", List.of());
    v2.commit(f, v2.check(f).hash());

    ChangeDetector v3 = new ChangeDetector("documents_v3", List.of(" documents_v2 ", ""));
    assertThat(v3.check(f).changed()).isFalse();
    Files.writeString(f, "v2");
    assertThat(v3.check(f).changed()).isTrue();
    v3.commit(f, v3.check(f).hash());
    assertThat(Files.readString(dir.resolve("item.md.sha256"))).startsWith("documents_v3 ");
    assertThat(v3.check(f).changed()).isFalse();
  }

  @Test
  void failedCommitLeavesTheFileChangedAndSurvivesFailedCleanup() throws IOException {
    Path f = dir.resolve("feed.xml");
    Files.writeString(f, "v1");
    // A non-empty directory where the temp file should go: the write fails, and so does the
    // best-effort cleanup.
    Path tmp = Files.createDirectory(dir.resolve("feed.xml.sha256.tmp"));
    Files.writeString(tmp.resolve("blocker"), "x");

    detector.commit(f, detector.check(f).hash());

    assertThat(dir.resolve("feed.xml.sha256")).doesNotExist();
    assertThat(detector.check(f).changed()).isTrue();
    assertThat(tmp.resolve("blocker")).exists();
  }

  @Test
  void failedCommitRemovesItsTempFile() throws IOException {
    Path f = dir.resolve("feed.xml");
    Files.writeString(f, "v1");
    // The sidecar's name is taken by a non-empty directory, so the move fails after the write.
    Path sidecar = Files.createDirectory(dir.resolve("feed.xml.sha256"));
    Files.writeString(sidecar.resolve("blocker"), "x");

    detector.commit(f, "0123abcd");

    assertThat(dir.resolve("feed.xml.sha256.tmp")).doesNotExist();
  }
}
