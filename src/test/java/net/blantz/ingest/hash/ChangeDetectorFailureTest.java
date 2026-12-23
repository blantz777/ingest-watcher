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

import java.nio.file.Files;
import java.nio.file.Path;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/** The {@code .failed} sidecar: failed attempts per content, and sidecar lookup helpers. */
class ChangeDetectorFailureTest {

  private final ChangeDetector detector = new ChangeDetector("docs", java.util.List.of());

  @TempDir Path dir;

  @Test
  void failuresAreCountedPerContentAndClearedByASuccessfulCommit() throws Exception {
    Path f = Files.writeString(dir.resolve("a.txt"), "v1");

    assertThat(detector.check(f).failedAttempts()).isZero();
    assertThat(detector.recordFailure(f, detector.check(f))).isEqualTo(1);
    assertThat(detector.recordFailure(f, detector.check(f))).isEqualTo(2);
    assertThat(dir.resolve("a.txt.failed")).content().startsWith("docs ").endsWith(" 2");
    assertThat(detector.check(f).failedAttempts()).isEqualTo(2);
    assertThat(detector.check(f).changed()).isTrue();

    // New content starts a new count.
    Files.writeString(f, "v2");
    ChangeDetector.Check changed = detector.check(f);
    assertThat(changed.failedAttempts()).isZero();

    detector.commit(f, changed.hash());
    assertThat(dir.resolve("a.txt.failed")).doesNotExist();
    assertThat(detector.check(f).changed()).isFalse();
  }

  @Test
  void aRecordForAnotherCollectionOrAnUnreadableOneCountsNothing() throws Exception {
    Path f = Files.writeString(dir.resolve("a.txt"), "v1");
    new ChangeDetector("other", java.util.List.of())
        .recordFailure(f, new ChangeDetector("other", java.util.List.of()).check(f));
    assertThat(detector.check(f).failedAttempts()).isZero();

    Files.writeString(dir.resolve("a.txt.failed"), "docs " + detector.check(f).hash() + " x");
    assertThat(detector.check(f).failedAttempts()).isZero();
    Files.writeString(dir.resolve("a.txt.failed"), "nospace");
    assertThat(detector.check(f).failedAttempts()).isZero();
  }

  @Test
  void anUnhashedCheckOrAnUnwritableFolderRecordsNothing() {
    Path f = dir.resolve("a.txt");
    assertThat(detector.recordFailure(f, new ChangeDetector.Check(true, null))).isEqualTo(1);
    assertThat(dir.resolve("a.txt.failed")).doesNotExist();

    Path missingDir = dir.resolve("gone/a.txt");
    assertThat(detector.recordFailure(missingDir, new ChangeDetector.Check(true, "h", 4)))
        .isEqualTo(5);
    assertThat(dir.resolve("gone")).doesNotExist();
  }

  @Test
  void forgetDeletesBothSidecars() throws Exception {
    Path f = dir.resolve("a.txt");
    Files.writeString(dir.resolve("a.txt.sha256"), "docs h");
    Files.writeString(dir.resolve("a.txt.failed"), "docs h 1");

    detector.forget(f);
    detector.forget(f);

    assertThat(dir).isEmptyDirectory();
  }

  @Test
  void aSidecarThatCannotBeDeletedIsOnlyLogged() throws Exception {
    // A non-empty directory under the sidecar's name can't be deleted.
    Files.createDirectories(dir.resolve("a.txt.failed/x"));

    detector.forget(dir.resolve("a.txt"));

    assertThat(dir.resolve("a.txt.failed")).isDirectory();
  }

  @Test
  void sidecarsNameTheirStagedFile() {
    assertThat(ChangeDetector.stagedFileOf(dir.resolve("a.txt.sha256")))
        .isEqualTo(dir.resolve("a.txt"));
    assertThat(ChangeDetector.stagedFileOf(dir.resolve("a.txt.failed")))
        .isEqualTo(dir.resolve("a.txt"));
    assertThat(ChangeDetector.stagedFileOf(dir.resolve("a.txt"))).isNull();
    assertThat(ChangeDetector.stagedFileOf(dir.resolve("longer-name.txt"))).isNull();
    assertThat(ChangeDetector.stagedFileOf(dir.resolve(".sha256"))).isNull();
    assertThat(ChangeDetector.isFailureRecord(dir.resolve("a.txt.failed"))).isTrue();
    assertThat(ChangeDetector.isFailureRecord(dir.resolve(".failed"))).isFalse();
    assertThat(ChangeDetector.isFailureRecord(dir.resolve("a.txt.sha256"))).isFalse();
  }
}
