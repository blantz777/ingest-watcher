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
package net.blantz.ingest.status;

import static org.assertj.core.api.Assertions.assertThat;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

@DisplayName("StagingAccessCheck")
class StagingAccessCheckTest {

  @TempDir Path tmp;

  @SuppressWarnings("unchecked")
  private static List<StagingAccessCheck.Result> dirs(Map<String, Object> access) {
    return (List<StagingAccessCheck.Result>) access.get("dirs");
  }

  @Test
  @DisplayName("is pending until it runs, then ok for a writable folder")
  void writable() throws Exception {
    Path staging = Files.createDirectory(tmp.resolve("staging"));
    StagingAccessCheck check = new StagingAccessCheck(staging + ", ,", 10);
    assertThat(check.access()).containsEntry("ok", false).containsEntry("checkedAt", null);

    check.run();
    Map<String, Object> access = check.access();
    assertThat(access).containsEntry("ok", true);
    assertThat(access.get("checkedAt")).isNotNull();
    assertThat(access.get("java").toString()).isNotBlank();
    assertThat(dirs(access))
        .containsExactly(new StagingAccessCheck.Result(staging.toString(), "ok", ""));
    try (var files = Files.list(staging)) {
      assertThat(files).isEmpty(); // the test file was removed
    }
  }

  @Test
  @DisplayName("a missing or read-only folder fails with the shell's message")
  void failed() throws Exception {
    Path readOnly = Files.createDirectory(tmp.resolve("ro"));
    assertThat(readOnly.toFile().setWritable(false)).isTrue();
    Path missing = tmp.resolve("gone");
    StagingAccessCheck check = new StagingAccessCheck(missing + "," + readOnly, 10);
    check.run();
    List<StagingAccessCheck.Result> results = dirs(check.access());
    assertThat(check.access()).containsEntry("ok", false);
    assertThat(results.get(0).state()).isEqualTo("failed");
    assertThat(results.get(0).detail()).contains("No such file");
    assertThat(results.get(1).state()).isEqualTo("failed");
    assertThat(results.get(1).detail()).containsIgnoringCase("permission denied");
    readOnly.toFile().setWritable(true);
  }

  @Test
  @DisplayName("a write that doesn't finish in time is blocked, naming the java binary to grant")
  void blocked() {
    StagingAccessCheck check =
        new StagingAccessCheck(tmp.toString(), 1) {
          @Override
          List<String> command(Path dir) {
            return List.of("/bin/bash", "-c", "sleep 30");
          }
        };
    check.run();
    StagingAccessCheck.Result r = dirs(check.access()).get(0);
    assertThat(r.state()).isEqualTo("blocked");
    assertThat(r.detail()).contains("Full Disk Access").contains("restart ingest-watcher");
  }

  @Test
  @DisplayName("a command that can't start fails; a silent failure says not writable")
  void cannotStartOrSilent() {
    StagingAccessCheck noStart =
        new StagingAccessCheck(tmp.toString(), 5) {
          @Override
          List<String> command(Path dir) {
            return List.of(tmp.resolve("no-such-binary").toString());
          }
        };
    assertThat(noStart.check(tmp).detail()).startsWith("could not start the check");

    StagingAccessCheck silent =
        new StagingAccessCheck(tmp.toString(), 5) {
          @Override
          List<String> command(Path dir) {
            return List.of("/bin/bash", "-c", "exit 3");
          }
        };
    assertThat(silent.check(tmp))
        .isEqualTo(new StagingAccessCheck.Result(tmp.toString(), "failed", "not writable"));
  }

  @Test
  @DisplayName("onReady runs the check in the background")
  void onReady() throws Exception {
    StagingAccessCheck check = new StagingAccessCheck(tmp.toString(), 10);
    check.onReady();
    for (int i = 0; i < 100 && check.access().get("checkedAt") == null; i++) {
      Thread.sleep(50);
    }
    assertThat(check.access()).containsEntry("ok", true);
  }

  @Test
  @DisplayName("an interrupted check fails without waiting")
  void interrupted() {
    StagingAccessCheck check =
        new StagingAccessCheck(tmp.toString(), 30) {
          @Override
          List<String> command(Path dir) {
            return List.of("/bin/bash", "-c", "sleep 30");
          }
        };
    Thread.currentThread().interrupt();
    StagingAccessCheck.Result r = check.check(tmp);
    assertThat(Thread.interrupted()).isTrue();
    assertThat(r.detail()).isEqualTo("interrupted");
  }
}
