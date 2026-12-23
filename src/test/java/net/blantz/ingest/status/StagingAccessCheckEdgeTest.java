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

import static java.nio.charset.StandardCharsets.UTF_8;
import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

import ch.qos.logback.classic.Level;
import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.lang.reflect.Method;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.List;
import java.util.Optional;
import net.blantz.ingest.LogCapture;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class StagingAccessCheckEdgeTest {

  @TempDir Path tmp;

  @Test
  void aBlockedCheckKillsWhatTheCheckStartedToo() throws Exception {
    Path pidFile = tmp.resolve("child.pid");
    StagingAccessCheck check =
        new StagingAccessCheck(tmp.toString(), 1) {
          @Override
          List<String> command(Path dir) {
            return List.of(
                "/bin/bash", "-c", "sleep 30 & echo $! > \"$1\"; wait", "x", pidFile.toString());
          }
        };

    assertThat(check.check(tmp).state()).isEqualTo("blocked");

    long pid = Long.parseLong(Files.readString(pidFile).strip());
    await()
        .atMost(Duration.ofSeconds(5))
        .until(() -> ProcessHandle.of(pid).map(ProcessHandle::isAlive).orElse(false) == false);
  }

  @Test
  void theCheckRunsOnADaemonThread() throws Exception {
    StagingAccessCheck check =
        new StagingAccessCheck(tmp.toString(), 10) {
          @Override
          List<String> command(Path dir) {
            return List.of("/bin/bash", "-c", "sleep 3");
          }
        };

    check.onReady();

    Optional<Thread> t =
        await()
            .atMost(Duration.ofSeconds(5))
            .until(
                () ->
                    Thread.getAllStackTraces().keySet().stream()
                        .filter(th -> th.getName().equals("access-check"))
                        .findFirst(),
                Optional::isPresent);
    assertThat(t.orElseThrow().isDaemon()).isTrue();
  }

  @Test
  void onlyAFolderThatIsNotWritableIsLoggedAsAnError() throws Exception {
    Path ok = Files.createDirectory(tmp.resolve("ok"));
    Path missing = tmp.resolve("missing");
    StagingAccessCheck check = new StagingAccessCheck(ok + "," + missing, 10);

    try (LogCapture logs = LogCapture.of(StagingAccessCheck.class)) {
      check.run();
      assertThat(logs.messages(Level.ERROR))
          .singleElement()
          .asString()
          .startsWith("StagingAccessCheck: " + missing + " failed");
      assertThat(logs.messages()).contains("StagingAccessCheck: " + ok + " is writable");
    }
  }

  @Test
  void anUnreadableOutputIsReportedAsNotWritable() throws Exception {
    Method output = StagingAccessCheck.class.getDeclaredMethod("output", InputStream.class);
    output.setAccessible(true);
    InputStream broken =
        new InputStream() {
          @Override
          public int read() throws IOException {
            throw new IOException("closed");
          }
        };

    assertThat(output.invoke(null, broken)).isEqualTo("not writable");
    assertThat(output.invoke(null, new ByteArrayInputStream(" no space left \n".getBytes(UTF_8))))
        .isEqualTo("no space left");
    assertThat(output.invoke(null, new ByteArrayInputStream(new byte[0])))
        .isEqualTo("not writable");
  }
}
