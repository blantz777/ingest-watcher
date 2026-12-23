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
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import ch.qos.logback.classic.Level;
import dev.langchain4j.data.embedding.Embedding;
import dev.langchain4j.data.segment.TextSegment;
import dev.langchain4j.model.embedding.EmbeddingModel;
import dev.langchain4j.model.output.Response;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import java.io.IOException;
import java.io.Reader;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Deque;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import net.blantz.ingest.LogCapture;
import net.blantz.ingest.afm.DocumentAnnotator;
import net.blantz.ingest.afm.DocumentAnnotator.Annotation;
import net.blantz.ingest.hash.ChangeDetector;
import net.blantz.ingest.parser.DocumentParser;
import net.blantz.ingest.status.IngestActivityTracker;
import net.blantz.ingest.store.ChunkStore;
import net.blantz.rag.RagContract;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.mockito.ArgumentCaptor;

class IngestionServiceEdgeTest {

  @TempDir Path dir;

  private final SimpleMeterRegistry registry = new SimpleMeterRegistry();
  private final DocumentParser parser = mock(DocumentParser.class);
  private final ChunkStore store = mock(ChunkStore.class);
  private final IngestActivityTracker tracker = new IngestActivityTracker();
  private final EmbeddingModel model = mock(EmbeddingModel.class);
  private final AtomicReference<IngestActivityTracker.ActiveFile> activeWhileEmbedding =
      new AtomicReference<>();
  private Path npr;

  @BeforeEach
  void setUp() throws Exception {
    when(model.embedAll(anyList()))
        .thenAnswer(
            inv -> {
              activeWhileEmbedding.set(tracker.getActive());
              List<TextSegment> segs = inv.getArgument(0);
              List<Embedding> out = new ArrayList<>();
              for (int i = 0; i < segs.size(); i++) out.add(Embedding.from(new float[] {1f}));
              return Response.from(out);
            });
    npr = Files.createDirectories(dir.resolve("npr"));
  }

  private IngestionService service(
      ChangeDetector detector, DocumentAnnotator annotator, Path staging, int maxAttempts) {
    return new IngestionService(
        parser, detector, tracker, registry, model, store, annotator, staging, maxAttempts);
  }

  private IngestionService service() {
    return service(new ChangeDetector(), DocumentAnnotator.disabled(), dir, 3);
  }

  /** A reader that hands out one string per read call, or as much of it as there is room for. */
  private static Reader reads(String... parts) {
    Deque<String> queue = new ArrayDeque<>(List.of(parts));
    return new Reader() {
      @Override
      public int read(char[] cbuf, int off, int len) {
        if (queue.isEmpty()) return -1;
        String s = queue.poll();
        int n = Math.min(len, s.length());
        s.getChars(0, n, cbuf, off);
        if (n < s.length()) queue.addFirst(s.substring(n));
        return n;
      }

      @Override
      public void close() {}
    };
  }

  private Path file(String name, String... parts) throws Exception {
    Path f = Files.writeString(npr.resolve(name), String.join("", parts));
    when(parser.streamingReader(f)).thenReturn(reads(parts));
    return f;
  }

  private String lastStatus() {
    return tracker.getLog().get(0).status();
  }

  @SuppressWarnings("unchecked")
  private List<TextSegment> stored() {
    ArgumentCaptor<List<TextSegment>> segs = ArgumentCaptor.forClass(List.class);
    verify(store, org.mockito.Mockito.atLeastOnce()).upsert(anyList(), anyList(), segs.capture());
    return segs.getAllValues().stream().flatMap(List::stream).toList();
  }

  @Test
  void theFileIsActiveWhileItIsEmbeddedAndChunksAreNumberedFromZero() throws Exception {
    Path f = file("a.txt", "a".repeat(600), "b".repeat(600));
    IngestionService service = service();
    service.setBlockSize(600);

    service.ingest(f, "manual");

    assertThat(activeWhileEmbedding.get()).isNotNull();
    assertThat(activeWhileEmbedding.get().path()).isEqualTo(f.toString());
    assertThat(tracker.getActive()).isNull();
    assertThat(stored())
        .extracting(s -> s.metadata().getInteger(RagContract.CHUNK_INDEX))
        .containsExactly(0, 1);
    assertThat(tracker.getLog().get(0).segments()).isEqualTo(2);
    assertThat(registry.counter("ingest.segments.upserted").count()).isEqualTo(2.0);
  }

  @Test
  @SuppressWarnings("unchecked")
  void aBlockWhoseChunksAreAllRepeatsWritesNothingMore() throws Exception {
    // The second chunk (the overlap plus the second block) is exactly the first one again.
    Path f = file("r.txt", "x".repeat(768), "x".repeat(512));
    IngestionService service = service();
    service.setBlockSize(768);

    try (LogCapture logs = LogCapture.of(IngestionService.class)) {
      service.ingest(f, "manual");
      assertThat(logs.messages(Level.INFO))
          .contains(
              "IngestionService: ingested 1 of 2 segments from npr/r.txt (1 repeated in the file)");
    }

    ArgumentCaptor<List<Embedding>> embeddings = ArgumentCaptor.forClass(List.class);
    verify(store, times(1)).upsert(anyList(), embeddings.capture(), anyList());
    assertThat(embeddings.getValue()).hasSize(1);
    assertThat(lastStatus()).isEqualTo("ok");
  }

  @Test
  void theDocumentIsAnnotatedFromItsFirstChunkOnly() throws Exception {
    DocumentAnnotator annotator = mock(DocumentAnnotator.class);
    when(annotator.annotate(anyString(), anyString())).thenReturn(Annotation.NONE);
    Path f = file("t.txt", "a".repeat(600), "b".repeat(600));

    IngestionService service = service(new ChangeDetector(), annotator, dir, 3);
    service.setBlockSize(600);

    service.ingest(f, "manual");

    verify(annotator, times(1)).annotate(eq("npr"), anyString());
  }

  @Test
  void aTextOfExactlyTheMinimumLengthIsADocument() throws Exception {
    Path f = file("min.txt", "m".repeat(500));

    service().ingest(f, "manual");

    assertThat(stored()).hasSize(1);
    assertThat(lastStatus()).isEqualTo("ok");
  }

  @Test
  void anEmptyTextIsAFailedIngestNotAShortFile() throws Exception {
    Path f = file("empty.txt");

    service().ingest(f, "manual");

    assertThat(lastStatus()).isEqualTo("empty");
    assertThat(tracker.getActive()).isNull();
    verify(store, never()).deleteByPath(anyString());
    assertThat(f.resolveSibling("empty.txt.sha256")).doesNotExist();
    assertThat(f.resolveSibling("empty.txt.failed")).exists();
  }

  @Test
  void aShortFileIsSkippedAndNoLongerActive() throws Exception {
    Path f = file("short.txt", "short");

    service().ingest(f, "manual");

    assertThat(tracker.getActive()).isNull();
    assertThat(tracker.getLog()).isEmpty();
    verify(store).deleteByPath("npr/short.txt");
  }

  @Test
  void aFailedParseIsLoggedAsAnErrorAndNoLongerActive() throws Exception {
    Path f = Files.writeString(npr.resolve("bad.txt"), "x");
    when(parser.streamingReader(f)).thenThrow(new IOException("tika"));

    service().ingest(f, "manual");

    assertThat(lastStatus()).isEqualTo("error");
    assertThat(tracker.getActive()).isNull();
  }

  @Test
  void withoutAHashTheVersionIsEmptyAndWithOneItIsTheHash() throws Exception {
    ChangeDetector detector = mock(ChangeDetector.class);
    Path f = file("h.txt", "h".repeat(600));
    when(detector.check(f)).thenReturn(new ChangeDetector.Check(true, null));
    service(detector, DocumentAnnotator.disabled(), dir, 3).ingest(f, "manual");

    @SuppressWarnings("unchecked")
    ArgumentCaptor<List<String>> ids = ArgumentCaptor.forClass(List.class);
    verify(store).upsert(ids.capture(), anyList(), anyList());
    assertThat(ids.getValue()).containsExactly(IngestionService.chunkId("npr/h.txt", "", 0));
    assertThat(stored().get(0).metadata().getString(RagContract.DOC_HASH)).isEmpty();

    Path g = file("g.txt", "g".repeat(600));
    service().ingest(g, "manual");
    assertThat(stored().get(1).metadata().getString(RagContract.DOC_HASH))
        .isNotEmpty()
        .isEqualTo(new ChangeDetector().check(g).hash());
  }

  @Test
  void givingUpIsLoggedOnceTheLastAttemptFails() throws Exception {
    Path f = file("empty.txt");
    try (LogCapture logs = LogCapture.of(IngestionService.class)) {
      service(new ChangeDetector(), DocumentAnnotator.disabled(), dir, 3).ingest(f, "manual");
      assertThat(logs.contains("giving up")).isFalse();
    }
    when(parser.streamingReader(f)).thenReturn(reads());
    try (LogCapture logs = LogCapture.of(IngestionService.class)) {
      service(new ChangeDetector(), DocumentAnnotator.disabled(), dir, 2).ingest(f, "manual");
      assertThat(logs.contains("giving up")).isTrue();
    }
  }

  @Test
  void aDeletedFileUnderASymlinkedRootIsRemovedByItsStagingPath() throws Exception {
    Path real = Files.createDirectories(dir.resolve("real"));
    Files.createDirectories(real.resolve("bbc"));
    Path link = Files.createSymbolicLink(dir.resolve("link"), real);
    IngestionService svc = service(new ChangeDetector(), DocumentAnnotator.disabled(), link, 3);

    assertThat(svc.removeDeleted(link.resolve("bbc").resolve("gone.txt"))).isTrue();

    verify(store).deleteByPath("bbc/gone.txt");
  }

  @Test
  void forgetReportsAFailedRemoval() throws Exception {
    Path f = Files.writeString(npr.resolve("feed.xml"), "x");
    doThrow(new IllegalStateException("qdrant down")).when(store).deleteByPath(any());

    assertThat(service().forget(f)).isFalse();
  }

  @Test
  void aRemovalReleasesTheFilesLock() throws Exception {
    IngestionService svc = service();
    Path gone = npr.resolve("gone.txt");
    assertThat(svc.removeDeleted(gone)).isTrue();

    boolean again =
        CompletableFuture.supplyAsync(() -> svc.removeDeleted(gone)).get(5, TimeUnit.SECONDS);

    assertThat(again).isTrue();
  }

  @Test
  void aSymlinkedFileUnderASymlinkedRootIsKnownByTheFileItPointsTo() throws Exception {
    Path real = Files.createDirectories(dir.resolve("real/bbc"));
    Files.writeString(real.resolve("real.txt"), "x");
    Path link = Files.createSymbolicLink(dir.resolve("link"), dir.resolve("real"));
    Files.createSymbolicLink(link.resolve("bbc/alias.txt"), real.resolve("real.txt"));
    IngestionService svc = service(new ChangeDetector(), DocumentAnnotator.disabled(), link, 3);

    assertThat(svc.forget(link.resolve("bbc/alias.txt"))).isTrue();

    verify(store).deleteByPath("bbc/real.txt");
  }
}
