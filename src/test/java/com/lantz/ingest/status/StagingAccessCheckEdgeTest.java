package com.lantz.ingest.status;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

import ch.qos.logback.classic.Level;
import com.lantz.ingest.LogCapture;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.List;
import java.util.Optional;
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
}
