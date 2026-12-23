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

import java.io.IOException;
import java.io.InterruptedIOException;
import java.io.Reader;
import java.time.Duration;
import java.util.Objects;
import java.util.concurrent.Callable;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import org.jspecify.annotations.Nullable;

/**
 * A reader that gives opening and reading another reader a total time budget, so a parse that hangs
 * (Tika on a pathological file) fails with an {@link IOException} instead of holding the ingest
 * thread forever. Only time spent waiting in {@link #read} counts, not the caller's work between
 * reads.
 *
 * <p>Every call runs on one long-lived worker thread: Tika's {@code ParsingReader} reads from a
 * pipe whose writer fails ("Read end dead") once the thread that last read has ended, so the reads
 * cannot hop between threads. On a timeout the pending read is interrupted and the underlying
 * reader closed on that thread; a parser that ignores both is abandoned, not stopped.
 */
final class TimeLimitedReader extends Reader {

  private final ExecutorService worker =
      Executors.newSingleThreadExecutor(Thread.ofVirtual().name("parse-timer").factory());
  private final Duration budget;
  private final String name;
  private long usedNanos;
  private @Nullable Reader delegate;
  private boolean closed;

  private TimeLimitedReader(Duration budget, String name) {
    super();
    this.budget = budget;
    this.name = name;
  }

  /**
   * Opens a reader with {@code opener} and returns it wrapped, both within {@code budget}.
   *
   * @param opener creates the underlying reader (may already block, as {@code ParsingReader} does)
   * @param budget total time allowed for opening and every read
   * @param name what is being read, for the timeout message
   * @return the wrapped reader; the caller must close it
   * @throws IOException if opening fails or takes longer than {@code budget}
   */
  static Reader open(Callable<Reader> opener, Duration budget, String name) throws IOException {
    TimeLimitedReader reader = new TimeLimitedReader(budget, name);
    try {
      reader.timed(
          () -> {
            reader.adopt(opener.call());
            return null;
          });
    } catch (IOException e) {
      reader.close();
      throw e;
    }
    return reader;
  }

  /**
   * Keeps the opened reader, or closes it at once if this reader was closed (opening timed out).
   */
  private void adopt(Reader opened) throws IOException {
    synchronized (this) {
      if (!closed) {
        delegate = opened;
        return;
      }
    }
    opened.close();
  }

  @Override
  public int read(char[] cbuf, int off, int len) throws IOException {
    final Reader target = Objects.requireNonNull(delegate, "set by open()");
    return timed(() -> target.read(cbuf, off, len));
  }

  private <T> T timed(Callable<T> task) throws IOException {
    long start = System.nanoTime();
    Future<T> pending;
    try {
      pending = worker.submit(task);
    } catch (RejectedExecutionException e) {
      throw new IOException(name + ": reader is closed", e);
    }
    try {
      return pending.get(Math.max(0, budget.toNanos() - usedNanos), TimeUnit.NANOSECONDS);
    } catch (TimeoutException e) {
      pending.cancel(true);
      close();
      throw new IOException(name + ": parsing took longer than " + budget.toSeconds() + "s", e);
    } catch (ExecutionException e) {
      throw new IOException(
          name + ": " + Objects.requireNonNullElse(e.getCause(), e).getMessage(), e);
    } catch (InterruptedException e) {
      pending.cancel(true);
      Thread.currentThread().interrupt();
      InterruptedIOException interrupted =
          new InterruptedIOException(name + ": interrupted while parsing");
      interrupted.initCause(e);
      throw interrupted;
    } finally {
      usedNanos += System.nanoTime() - start;
    }
  }

  /**
   * Closes the underlying reader on the worker thread, after any read still pending there, and then
   * lets the worker end. Returns without waiting for either.
   */
  @Override
  public void close() {
    Reader opened;
    synchronized (this) {
      if (closed) return;
      closed = true;
      opened = delegate;
    }
    if (opened != null) {
      worker.execute(
          () -> {
            try {
              opened.close();
            } catch (IOException e) {
              // nothing more to do with a reader that is being abandoned
            }
          });
    }
    worker.shutdown();
  }
}
