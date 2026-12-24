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
package net.blantz.ingest.service;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.after;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;

import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.function.Supplier;
import java.util.stream.Stream;
import net.blantz.ingest.LogCapture;
import net.blantz.ingest.feed.FeedSplitter;
import net.blantz.ingest.status.IngestActivityTracker;
import net.blantz.ingest.watcher.StagingScanner;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.springframework.test.util.ReflectionTestUtils;

class FetchServiceEdgeTest {

  @TempDir Path scripts;

  private final StagingScanner scanner = mock(StagingScanner.class);
  private final FeedSplitter splitter = mock(FeedSplitter.class);
  private final IngestActivityTracker tracker = new IngestActivityTracker();

  private FetchService service(String longRunning, long quickTimeout, long longTimeout) {
    return new FetchService(
        scripts.toString(), tracker, scanner, splitter, longRunning, quickTimeout, longTimeout);
  }

  /**
   * A service whose fetches of the {@code standIns} sources start no real process, so their outcome
   * does not depend on how fast the machine starts and stops one; every other source runs its
   * script.
   */
  private FetchService service(
      String longRunning, long quickTimeout, Map<String, Supplier<Process>> standIns) {
    return new FetchService(
        scripts.toString(), tracker, scanner, splitter, longRunning, quickTimeout, 0) {
      @Override
      Process startProcess(ProcessBuilder pb) throws IOException {
        String file = Path.of(pb.command().getLast()).getFileName().toString();
        Supplier<Process> standIn = standIns.get(file.substring(0, file.length() - 3));
        return standIn == null ? super.startProcess(pb) : standIn.get();
      }
    };
  }

  /** A process that runs until it is killed, as a hung fetch does, and then reports exit 0. */
  private static Process hung() {
    return new StandIn(new CountDownLatch(1), 0);
  }

  /** A process that has already ended with {@code exit}. */
  private static Process ended(int exit) {
    return new StandIn(new CountDownLatch(0), exit);
  }

  private void script(String name, String body) throws IOException {
    Files.writeString(scripts.resolve(name + ".sh"), "#!/bin/bash\n" + body + "\n");
  }

  private String lastStatus(String source) {
    return tracker.getFetchLog().stream()
        .filter(e -> e.source().equals(source))
        .findFirst()
        .map(IngestActivityTracker.FetchLogEntry::status)
        .orElse(null);
  }

  /** Waits until {@code source}'s fetch has fully finished, its post-fetch ingest included. */
  private static void awaitDone(FetchService svc, String source) {
    await().atMost(Duration.ofSeconds(20)).until(() -> svc.fetchAsync(source));
  }

  @Test
  void aFailedOrTimedOutFetchNeverReachesThePostFetchIngest() throws Exception {
    FetchService svc =
        service("", 1, Map.of("bad", () -> ended(3), "hang", FetchServiceEdgeTest::hung));
    script("bad", "exit 3");
    script("hang", "sleep 5");

    svc.fetchAsync("bad");
    svc.fetchAsync("hang");
    await().atMost(Duration.ofSeconds(20)).until(() -> "timeout".equals(lastStatus("hang")));
    assertThat(lastStatus("bad")).isEqualTo("error:3");
    awaitDone(svc, "bad");
    awaitDone(svc, "hang");

    verify(splitter, never()).split(anyString());
    verify(scanner, never()).ingestRecentlyModified(anyString(), any());
  }

  @Test
  void aLongRunningSourceGetsTheLongTimeout() throws Exception {
    FetchService svc = service("mirror", 1, 0);
    script("mirror", "sleep 2");

    svc.fetchAsync("mirror");

    await().atMost(Duration.ofSeconds(20)).until(() -> lastStatus("mirror") != null);
    assertThat(lastStatus("mirror")).isEqualTo("ok");
  }

  @Test
  void aBlankSourceIsAQuickOneEvenWithBlankLongRunningEntries() throws Exception {
    FetchService svc = service("mirror, ,,", 1, Map.of("", FetchServiceEdgeTest::hung));
    script("", "sleep 5");

    svc.fetchAsync("");

    await().atMost(Duration.ofSeconds(20)).until(() -> lastStatus("") != null);
    assertThat(lastStatus("")).isEqualTo("timeout");
  }

  @Test
  void aScriptThatWritesALotIsReadWhileItRuns() throws Exception {
    FetchService svc = service("", 60, 0);
    script("chatty", "for i in $(seq 1 5000); do echo \"line $i of a long fetch log\"; done");

    try (LogCapture logs = LogCapture.of(FetchService.class)) {
      svc.fetchAsync("chatty");
      await().atMost(Duration.ofSeconds(20)).until(() -> lastStatus("chatty") != null);
    }
    assertThat(lastStatus("chatty")).isEqualTo("ok");
  }

  @Test
  void aTimeoutKillsWhatTheScriptStartedToo() throws Exception {
    FetchService svc = service("", 1, 0);
    script("spawner", "sleep 30 &\nsleep 30");

    svc.fetchAsync("spawner");

    await().atMost(Duration.ofSeconds(20)).until(() -> "timeout".equals(lastStatus("spawner")));
  }

  @Test
  void theWatchdogOfAFinishedFetchNeverFires() throws Exception {
    FetchService svc = service("", 1, Map.of("quick", () -> ended(0)));
    script("quick", "true");

    try (LogCapture logs = LogCapture.of(FetchService.class)) {
      svc.fetchAsync("quick");
      await().atMost(Duration.ofSeconds(10)).until(() -> "ok".equals(lastStatus("quick")));
      Thread.sleep(1_500);
      assertThat(logs.contains("exceeded")).isFalse();
    }
  }

  @Test
  void aMissingScriptDirIsListedQuietly() {
    FetchService svc =
        new FetchService(
            scripts.resolve("nope").toString(), tracker, scanner, splitter, "", 30, 30);
    try (LogCapture logs = LogCapture.of(FetchService.class)) {
      assertThat(svc.availableSources()).isEmpty();
      assertThat(logs.messages()).isEmpty();
    }
  }

  @Test
  void lanesAndTheTimeoutTimerRunOnDaemonThreads() throws Exception {
    FetchService svc = service("", 1, 0);
    for (String field : new String[] {"quickLane", "longLane", "timeoutTimer"}) {
      ExecutorService lane = (ExecutorService) ReflectionTestUtils.getField(svc, field);
      Thread t = lane.submit(Thread::currentThread).get(5, TimeUnit.SECONDS);
      assertThat(t.isDaemon()).as(field).isTrue();
    }
  }

  @Test
  void aFetchThatTimedOutIsNotIngestedEvenIfItsProcessExitedWithZero() throws Exception {
    FetchService svc = service("", 1, Map.of("zero", FetchServiceEdgeTest::hung));
    script("zero", "true");

    svc.fetchAsync("zero");
    await().atMost(Duration.ofSeconds(20)).until(() -> "timeout".equals(lastStatus("zero")));

    verify(splitter, after(1_000).never()).split(anyString());
    verify(scanner, never()).ingestRecentlyModified(anyString(), any());
  }

  @Test
  void aTimeoutKillsTheProcessesTheScriptLeftRunning() throws Exception {
    Path pidFile = scripts.resolve("child.pid");
    FetchService svc = service("", 1, 0);
    script("spawner", "sleep 30 &\necho $! > \"" + pidFile + "\"\nwait");

    svc.fetchAsync("spawner");

    await().atMost(Duration.ofSeconds(20)).until(() -> "timeout".equals(lastStatus("spawner")));
    long pid = Long.parseLong(Files.readString(pidFile).strip());
    await()
        .atMost(Duration.ofSeconds(5))
        .until(() -> ProcessHandle.of(pid).map(ProcessHandle::isAlive).orElse(false) == false);
  }

  /** A process with no operating-system process behind it: it ends when {@code ended} opens. */
  private static final class StandIn extends Process {
    private final CountDownLatch ended;
    private final int exit;

    StandIn(CountDownLatch ended, int exit) {
      this.ended = ended;
      this.exit = exit;
    }

    @Override
    public OutputStream getOutputStream() {
      return OutputStream.nullOutputStream();
    }

    /** Output that is empty and, like a real process's, ends only when the process does. */
    @Override
    public InputStream getInputStream() {
      return new InputStream() {
        @Override
        public int read() {
          awaitEnded();
          return -1;
        }

        @Override
        public int read(byte[] b, int off, int len) {
          return read();
        }
      };
    }

    @Override
    public InputStream getErrorStream() {
      return InputStream.nullInputStream();
    }

    @Override
    public int waitFor() {
      awaitEnded();
      return exit;
    }

    @Override
    public int exitValue() {
      return exit;
    }

    @Override
    public Stream<ProcessHandle> descendants() {
      return Stream.empty();
    }

    @Override
    public Process destroyForcibly() {
      ended.countDown();
      return this;
    }

    @Override
    public void destroy() {
      ended.countDown();
    }

    private void awaitEnded() {
      try {
        ended.await();
      } catch (InterruptedException e) {
        Thread.currentThread().interrupt();
      }
    }
  }
}
