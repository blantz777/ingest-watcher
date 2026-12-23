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
package net.blantz.ingest.parser;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.io.IOException;
import java.io.InterruptedIOException;
import java.io.Reader;
import java.io.StringReader;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class TimeLimitedReaderTest {

  private static final Duration LONG = Duration.ofSeconds(30);

  /** A reader that blocks in {@code read} until released or interrupted, and notes its close. */
  private static final class StuckReader extends Reader {
    final CountDownLatch closed = new CountDownLatch(1);
    final CountDownLatch release = new CountDownLatch(1);

    @Override
    public int read(char[] cbuf, int off, int len) throws IOException {
      try {
        release.await();
      } catch (InterruptedException e) {
        throw new InterruptedIOException("interrupted");
      }
      return -1;
    }

    @Override
    public void close() {
      closed.countDown();
    }
  }

  private static String readAll(Reader reader) throws IOException {
    StringBuilder out = new StringBuilder();
    char[] buf = new char[4];
    int n;
    while ((n = reader.read(buf)) != -1) out.append(buf, 0, n);
    return out.toString();
  }

  @Test
  void readsThroughWithinTheBudgetAndClosesTheUnderlyingReader() throws Exception {
    StuckReader closeTracker = new StuckReader();
    Reader reader =
        TimeLimitedReader.open(
            () ->
                new StringReader("hello world") {
                  @Override
                  public void close() {
                    super.close();
                    closeTracker.close();
                  }
                },
            LONG,
            "a.txt");

    assertThat(readAll(reader)).isEqualTo("hello world");
    reader.close();
    reader.close();
    assertThat(closeTracker.closed.await(5, TimeUnit.SECONDS)).isTrue();
    assertThatThrownBy(() -> reader.read(new char[1])).hasMessageContaining("closed");
  }

  @Test
  void aReadPastTheBudgetFailsAndTheUnderlyingReaderIsClosed() throws Exception {
    StuckReader stuck = new StuckReader();
    Reader reader = TimeLimitedReader.open(() -> stuck, Duration.ofMillis(200), "slow.pdf");

    assertThatThrownBy(() -> reader.read(new char[8]))
        .isInstanceOf(IOException.class)
        .hasMessageContaining("slow.pdf")
        .hasMessageContaining("longer than");
    assertThat(stuck.closed.await(5, TimeUnit.SECONDS)).isTrue();
  }

  @Test
  void anOpenPastTheBudgetFailsAndTheReaderOpenedLaterIsClosed() throws Exception {
    StuckReader late = new StuckReader();
    CountDownLatch go = new CountDownLatch(1);

    assertThatThrownBy(
            () ->
                TimeLimitedReader.open(
                    () -> {
                      // Ignores the interrupt, like a parser that won't stop.
                      while (true) {
                        try {
                          go.await();
                          return late;
                        } catch (InterruptedException e) {
                          go.countDown();
                        }
                      }
                    },
                    Duration.ofMillis(100),
                    "hang.doc"))
        .hasMessageContaining("longer than");
    assertThat(late.closed.await(5, TimeUnit.SECONDS)).isTrue();
  }

  @Test
  void failuresInTheUnderlyingReaderAreRethrownAsIoExceptions() throws Exception {
    assertThatThrownBy(
            () ->
                TimeLimitedReader.open(
                    () -> {
                      throw new IOException("unreadable");
                    },
                    LONG,
                    "a"))
        .isInstanceOf(IOException.class)
        .hasMessage("a: unreadable");

    Reader broken =
        TimeLimitedReader.open(
            () ->
                new Reader() {
                  @Override
                  public int read(char[] cbuf, int off, int len) {
                    throw new IllegalStateException("tika bug");
                  }

                  @Override
                  public void close() throws IOException {
                    throw new IOException("close failed");
                  }
                },
            LONG,
            "b");
    assertThatThrownBy(() -> broken.read(new char[1]))
        .isInstanceOf(IOException.class)
        .hasMessageContaining("tika bug");
    broken.close();
  }

  @Test
  void anInterruptedCallerGetsAnInterruptedIoException() throws Exception {
    StuckReader stuck = new StuckReader();
    Reader reader = TimeLimitedReader.open(() -> stuck, LONG, "a");
    Thread.currentThread().interrupt();
    try {
      assertThatThrownBy(() -> reader.read(new char[1])).isInstanceOf(InterruptedIOException.class);
      assertThat(Thread.currentThread().isInterrupted()).isTrue();
    } finally {
      Thread.interrupted();
      reader.close();
    }
  }

  @TempDir Path dir;

  @Test
  void documentParserAppliesTheTimeoutToTikaOnlyWhenOneIsSet() throws Exception {
    Path f = Files.writeString(dir.resolve("notes.md"), "# Notes\n\nPlain text body.");
    for (long seconds : new long[] {0, -1, 120}) {
      try (Reader reader = new DocumentParser(seconds).streamingReader(f)) {
        assertThat(readAll(reader)).contains("Plain text body.");
        assertThat(reader instanceof TimeLimitedReader).isEqualTo(seconds > 0);
      }
    }
  }
}
