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
import java.io.Reader;
import java.io.StringReader;
import java.time.Duration;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.api.Test;

class TimeLimitedReaderEdgeTest {

  /** A reader whose every read takes {@code delayMs}. */
  private static Reader slow(long delayMs) {
    return new Reader() {
      @Override
      public int read(char[] cbuf, int off, int len) throws IOException {
        try {
          Thread.sleep(delayMs);
        } catch (InterruptedException e) {
          throw new IOException("interrupted", e);
        }
        cbuf[off] = 'x';
        return 1;
      }

      @Override
      public void close() {}
    };
  }

  @Test
  void theBudgetIsSharedByEveryRead() throws Exception {
    char[] buf = new char[8];
    try (Reader reader = TimeLimitedReader.open(() -> slow(500), Duration.ofMillis(1300), "f")) {
      assertThat(reader.read(buf)).isEqualTo(1);
      assertThat(reader.read(buf)).isEqualTo(1);
      assertThatThrownBy(() -> reader.read(buf))
          .isInstanceOf(IOException.class)
          .hasMessageContaining("parsing took longer");
    }
  }

  @Test
  void aClosedReaderRefusesFurtherReads() throws Exception {
    Reader reader =
        TimeLimitedReader.open(() -> new StringReader("text"), Duration.ofSeconds(30), "f");
    reader.close();

    assertThatThrownBy(() -> reader.read(new char[4]))
        .isInstanceOf(IOException.class)
        .hasMessage("f: reader is closed");
  }

  @Test
  void aFailedOpenEndsItsWorkerThread() throws Exception {
    AtomicReference<Thread> worker = new AtomicReference<>();

    assertThatThrownBy(
            () ->
                TimeLimitedReader.open(
                    () -> {
                      worker.set(Thread.currentThread());
                      throw new IOException("no such file");
                    },
                    Duration.ofSeconds(30),
                    "f"))
        .isInstanceOf(IOException.class)
        .hasMessage("f: no such file");

    assertThat(worker.get().join(Duration.ofSeconds(5))).isTrue();
  }

  @Test
  void aFailedOpenLeavesNothingToCloseAndSoNothingFailsOnItsWorker() throws Exception {
    AtomicReference<Thread> worker = new AtomicReference<>();
    AtomicReference<Throwable> uncaught = new AtomicReference<>();
    Thread.UncaughtExceptionHandler before = Thread.getDefaultUncaughtExceptionHandler();
    Thread.setDefaultUncaughtExceptionHandler((t, e) -> uncaught.set(e));
    try {
      assertThatThrownBy(
              () ->
                  TimeLimitedReader.open(
                      () -> {
                        worker.set(Thread.currentThread());
                        throw new IOException("no such file");
                      },
                      Duration.ofSeconds(30),
                      "f"))
          .isInstanceOf(IOException.class);

      assertThat(worker.get().join(Duration.ofSeconds(5))).isTrue();
    } finally {
      Thread.setDefaultUncaughtExceptionHandler(before);
    }
    assertThat(uncaught.get()).isNull();
  }
}
