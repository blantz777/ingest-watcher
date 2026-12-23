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
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyMap;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Map;
import java.util.Optional;
import net.blantz.ingest.afm.DocumentAnnotator.Annotation;
import net.blantz.ingest.store.ChunkStore;
import net.blantz.rag.RagContract;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class AnnotationBackfillTest {

  @TempDir Path status;

  private final DocumentAnnotator annotator = mock(DocumentAnnotator.class);
  private final ChunkStore store = mock(ChunkStore.class);
  private AnnotationBackfill backfill;

  @BeforeEach
  void setUp() {
    backfill = new AnnotationBackfill(annotator, store, status.toString(), 30, 2);
    when(annotator.annotates(anyString())).thenReturn(true);
  }

  @Test
  void queuesEachDocumentOnceAndKeepsTheQueueOnDisk() throws Exception {
    backfill.add("npr", "npr/items/a.md");
    backfill.add("npr", "npr/items/a.md");
    backfill.add("bbc", "bbc/items/b.md");

    assertThat(backfill.queued())
        .containsExactly(Map.entry("npr/items/a.md", "npr"), Map.entry("bbc/items/b.md", "bbc"));
    assertThat(new AnnotationBackfill(annotator, store, status.toString(), 30, 2).queued().keySet())
        .containsExactly("npr/items/a.md", "bbc/items/b.md");
    assertThat(Files.readString(status.resolve(AnnotationBackfill.FILE)))
        .isEqualTo("npr\tnpr/items/a.md\nbbc\tbbc/items/b.md\n");
  }

  @Test
  void aPassFillsTheFieldsAndDropsGoneOrEmptyDocuments() throws Exception {
    backfill.add("npr", "npr/items/a.md");
    backfill.add("npr", "npr/items/gone.md");
    backfill.add("npr", "npr/items/c.md");
    when(store.firstChunk("npr/items/a.md")).thenReturn(Optional.of("Passage."));
    when(store.firstChunk("npr/items/gone.md")).thenReturn(Optional.empty());
    when(annotator.annotate("npr", "Passage.")).thenReturn(new Annotation("A.", "k"));

    AnnotationBackfill.Result r = backfill.run();

    assertThat(r).isEqualTo(new AnnotationBackfill.Result(1, 1, 1));
    verify(store)
        .setFields("npr/items/a.md", Map.of(RagContract.SUMMARY, "A.", RagContract.KEYWORDS, "k"));
    // The batch is 2: c waits for the next pass.
    assertThat(backfill.queued().keySet()).containsExactly("npr/items/c.md");

    when(store.firstChunk("npr/items/c.md")).thenReturn(Optional.of("Other."));
    when(annotator.annotate("npr", "Other.")).thenReturn(Annotation.NONE);
    assertThat(backfill.run()).isEqualTo(new AnnotationBackfill.Result(0, 1, 0));
  }

  @Test
  void aStillUnreachableModelStopsThePassAndKeepsTheRest() throws Exception {
    backfill.add("npr", "npr/items/a.md");
    backfill.add("npr", "npr/items/b.md");
    when(store.firstChunk(anyString())).thenReturn(Optional.of("Passage."));
    when(annotator.annotate("npr", "Passage.")).thenReturn(new Annotation(null, null, true));

    assertThat(backfill.run()).isEqualTo(new AnnotationBackfill.Result(0, 0, 2));
    verify(store, never()).firstChunk("npr/items/b.md");

    // Part of an answer is kept and the document asked again for the rest.
    when(annotator.annotate("npr", "Passage.")).thenReturn(new Annotation("A.", null, true));
    assertThat(backfill.run()).isEqualTo(new AnnotationBackfill.Result(2, 0, 2));
  }

  @Test
  void anExcludedSourceIsDroppedAndStoreErrorsEndThePass() throws Exception {
    backfill.add("memory-alpha", "memory-alpha/X.md");
    when(store.firstChunk("memory-alpha/X.md")).thenReturn(Optional.of("x"));
    when(annotator.annotates("memory-alpha")).thenReturn(false);
    assertThat(backfill.run()).isEqualTo(new AnnotationBackfill.Result(0, 1, 0));
    verify(annotator, never()).annotate(eq("memory-alpha"), any());

    backfill.add("npr", "npr/a.md");
    when(store.firstChunk("npr/a.md")).thenThrow(new IllegalStateException("qdrant down"));
    assertThat(backfill.run()).isEqualTo(new AnnotationBackfill.Result(0, 0, 1));

    backfill.add("bbc", "bbc/b.md");
    when(store.firstChunk("bbc/b.md")).thenReturn(Optional.of("y"));
    when(annotator.annotate("bbc", "y")).thenReturn(new Annotation("B.", null));
    AnnotationBackfill first = new AnnotationBackfill(annotator, store, status.toString(), 30, 1);
    doThrow(new IllegalStateException("write failed"))
        .when(store)
        .setFields(eq("bbc/b.md"), anyMap());
    // npr/a.md still fails first; the batch of 1 never reaches bbc.
    assertThat(first.run().left()).isEqualTo(2);
  }

  @Test
  void schedulingAndBadQueueLines() throws Exception {
    AnnotationBackfill off = new AnnotationBackfill(annotator, store, status.toString(), 0, 2);
    off.start();
    off.stop();
    backfill.start();
    backfill.stop();

    Files.writeString(
        status.resolve(AnnotationBackfill.FILE), "no-tab\n\tleading\ntrailing\t\nnpr\tp\n");
    assertThat(backfill.queued()).containsExactly(Map.entry("p", "npr"));

    when(store.firstChunk("p")).thenThrow(new RuntimeException("boom"));
    backfill.runSafely();
    when(annotator.annotates(anyString())).thenThrow(new IllegalStateException("bad"));
    org.mockito.Mockito.doReturn(Optional.of("x")).when(store).firstChunk("p");
    backfill.runSafely();
  }

  @Test
  void anUnwritableStatusFolderOnlyLogs() throws Exception {
    Path file = Files.writeString(status.resolve("file"), "x");
    AnnotationBackfill broken = new AnnotationBackfill(annotator, store, file.toString(), 30, 2);
    broken.add("npr", "p");
    assertThat(broken.queued()).isEmpty();
    Path dir = Files.createDirectories(status.resolve("dir"));
    Path queue = Files.writeString(dir.resolve(AnnotationBackfill.FILE), "npr\tp\n");
    assertThat(queue.toFile().setReadable(false)).isTrue();
    try {
      AnnotationBackfill unreadable =
          new AnnotationBackfill(annotator, store, dir.toString(), 30, 2);
      assertThat(unreadable.queued()).isEmpty();
    } finally {
      queue.toFile().setReadable(true);
    }
  }
}
