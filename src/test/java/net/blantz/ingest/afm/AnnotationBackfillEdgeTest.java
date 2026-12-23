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
package net.blantz.ingest.afm;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import ch.qos.logback.classic.Level;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Optional;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import net.blantz.ingest.LogCapture;
import net.blantz.ingest.afm.DocumentAnnotator.Annotation;
import net.blantz.ingest.store.ChunkStore;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.springframework.test.util.ReflectionTestUtils;

class AnnotationBackfillEdgeTest {

  @TempDir Path status;

  private final DocumentAnnotator annotator = mock(DocumentAnnotator.class);
  private final ChunkStore store = mock(ChunkStore.class);

  private AnnotationBackfill backfill(long interval, int batch) {
    return new AnnotationBackfill(annotator, store, status.toString(), interval, batch);
  }

  @Test
  void addingADocumentAlreadyQueuedLeavesTheFileAlone() throws Exception {
    Path file =
        Files.writeString(status.resolve(AnnotationBackfill.FILE), "npr\ta.md\nnot a line\n");

    backfill(30, 2).add("npr", "a.md");

    assertThat(Files.readString(file)).isEqualTo("npr\ta.md\nnot a line\n");
  }

  @Test
  void passesRunOnADaemonThreadAndStopEndsThem() throws Exception {
    AnnotationBackfill b = backfill(30, 2);
    b.start();
    ScheduledExecutorService scheduler =
        (ScheduledExecutorService) ReflectionTestUtils.getField(b, "scheduler");
    assertThat(scheduler).isNotNull();
    Thread t = scheduler.submit(Thread::currentThread).get(5, TimeUnit.SECONDS);
    assertThat(t.isDaemon()).isTrue();
    assertThat(t.getName()).isEqualTo("afm-backfill");

    b.stop();
    assertThat(scheduler.isShutdown()).isTrue();
  }

  @Test
  void anEmptyQueueIsReadQuietlyAndAnIdlePassLogsNothing() {
    try (LogCapture logs = LogCapture.of(AnnotationBackfill.class)) {
      AnnotationBackfill b = backfill(30, 2);
      assertThat(b.queued()).isEmpty();
      assertThat(b.run()).isEqualTo(new AnnotationBackfill.Result(0, 0, 0));
      assertThat(logs.messages(Level.DEBUG)).isEmpty();
    }
  }

  @Test
  void aPassThatFillsAndDropsWithNothingLeftIsLogged() throws Exception {
    AnnotationBackfill b = backfill(30, 5);
    b.add("npr", "a.md");
    b.add("npr", "gone.md");
    when(annotator.annotates(anyString())).thenReturn(true);
    when(store.firstChunk("a.md")).thenReturn(Optional.of("Passage."));
    when(store.firstChunk("gone.md")).thenReturn(Optional.empty());
    when(annotator.annotate("npr", "Passage.")).thenReturn(new Annotation("A.", "k"));

    try (LogCapture logs = LogCapture.of(AnnotationBackfill.class)) {
      assertThat(b.run()).isEqualTo(new AnnotationBackfill.Result(1, 1, 0));
      assertThat(logs.messages(Level.INFO))
          .containsExactly("AnnotationBackfill: 1 filled, 1 dropped, 0 still queued");
    }
  }

  @Test
  void aPassThatOnlyFillsOrOnlyLeavesWorkIsLogged() throws Exception {
    AnnotationBackfill b = backfill(30, 5);
    b.add("npr", "a.md");
    when(annotator.annotates(anyString())).thenReturn(true);
    when(store.firstChunk("a.md")).thenReturn(Optional.of("Passage."));
    when(annotator.annotate("npr", "Passage.")).thenReturn(new Annotation("A.", "k"));
    try (LogCapture logs = LogCapture.of(AnnotationBackfill.class)) {
      assertThat(b.run()).isEqualTo(new AnnotationBackfill.Result(1, 0, 0));
      assertThat(logs.messages(Level.INFO)).hasSize(1);
    }

    AnnotationBackfill none = backfill(30, 0);
    none.add("npr", "b.md");
    try (LogCapture logs = LogCapture.of(AnnotationBackfill.class)) {
      assertThat(none.run()).isEqualTo(new AnnotationBackfill.Result(0, 0, 1));
      assertThat(logs.messages(Level.INFO))
          .containsExactly("AnnotationBackfill: 0 filled, 0 dropped, 1 still queued");
    }
  }
}
