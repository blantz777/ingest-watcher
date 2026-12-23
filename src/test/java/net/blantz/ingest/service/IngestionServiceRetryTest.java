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
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import dev.langchain4j.data.embedding.Embedding;
import dev.langchain4j.model.embedding.EmbeddingModel;
import dev.langchain4j.model.output.Response;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import java.io.IOException;
import java.io.Reader;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import net.blantz.ingest.afm.DocumentAnnotator;
import net.blantz.ingest.hash.ChangeDetector;
import net.blantz.ingest.parser.DocumentParser;
import net.blantz.ingest.status.IngestActivityTracker;
import net.blantz.ingest.store.ChunkStore;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/** Retry budget for failed ingests, slow first reads, and removing deleted files. */
class IngestionServiceRetryTest {

  @TempDir Path dir;

  private final SimpleMeterRegistry registry = new SimpleMeterRegistry();
  private final ChunkStore store = mock(ChunkStore.class);
  private final DocumentParser parser = mock(DocumentParser.class);
  private IngestionService service;
  private Path source;

  @BeforeEach
  void setUp() throws Exception {
    EmbeddingModel model = mock(EmbeddingModel.class);
    when(model.embedAll(anyList()))
        .thenAnswer(
            inv -> {
              List<Embedding> out = new ArrayList<>();
              for (Object ignored : inv.<List<?>>getArgument(0)) {
                out.add(Embedding.from(new float[] {1f}));
              }
              return Response.from(out);
            });
    service =
        new IngestionService(
            parser,
            new ChangeDetector(),
            new IngestActivityTracker(),
            registry,
            model,
            store,
            DocumentAnnotator.disabled(),
            dir,
            2);
    source = Files.createDirectories(dir.resolve("npr"));
  }

  private double count(String counter) {
    return registry.counter(counter).count();
  }

  private Path staged(String name) throws IOException {
    return Files.writeString(source.resolve(name), "content of " + name);
  }

  /** A reader that hands out one piece per {@code read} call, like a slow Tika parse. */
  private static Reader piecewise(String... pieces) {
    return new Reader() {
      private int next;

      @Override
      public int read(char[] buf, int off, int len) {
        if (next == pieces.length) return -1;
        String piece = pieces[next++];
        piece.getChars(0, piece.length(), buf, off);
        return piece.length();
      }

      @Override
      public void close() {
        // nothing to release
      }
    };
  }

  @Test
  void aFileThatKeepsFailingIsRetriedUpToTheCapThenOnlyByAManualRun() throws Exception {
    Path f = staged("bad.pdf");
    when(parser.streamingReader(f)).thenThrow(new IOException("parse timed out"));

    service.ingest(f, "retry");
    service.ingest(f, "sweep");
    assertThat(source.resolve("bad.pdf.failed")).content().endsWith(" 2");
    assertThat(count("ingest.errors")).isEqualTo(2);

    // At the cap: skipped without parsing.
    service.ingest(f, "retry");
    service.ingest(f, "startup");
    assertThat(count("ingest.errors")).isEqualTo(2);
    assertThat(count("ingest.files.skipped")).isEqualTo(2);

    // A manual run still tries, and counts.
    service.ingest(f, "manual");
    assertThat(count("ingest.errors")).isEqualTo(3);
    assertThat(source.resolve("bad.pdf.failed")).content().endsWith(" 3");

    // Changed content gets a fresh budget, and a success clears the record.
    Files.writeString(f, "new");
    org.mockito.Mockito.doReturn(piecewise("Fresh words about something else. ".repeat(30)))
        .when(parser)
        .streamingReader(f);
    service.ingest(f, "watcher");
    assertThat(source.resolve("bad.pdf.failed")).doesNotExist();
    assertThat(source.resolve("bad.pdf.sha256")).exists();
  }

  @Test
  void aDocumentWithNoTextCountsAsAFailedAttempt() throws Exception {
    Path f = staged("empty.html");
    when(parser.streamingReader(f)).thenAnswer(inv -> piecewise());

    service.ingest(f, "watcher");

    assertThat(source.resolve("empty.html.failed")).content().endsWith(" 1");
    assertThat(source.resolve("empty.html.sha256")).doesNotExist();
  }

  @Test
  void aShortFirstReadFollowedByMoreTextIsIngestedNotTakenForAShortFile() throws Exception {
    Path f = staged("slow.txt");
    when(parser.streamingReader(f))
        .thenReturn(
            piecewise("Title line.\n", "The rest of the article arrives later. ".repeat(30)));

    service.ingest(f, "watcher");

    verify(store).upsert(anyList(), anyList(), anyList());
    verify(store, never()).deleteByPath(any());
    assertThat(count("ingest.files.ingested")).isEqualTo(1);
    assertThat(count("ingest.files.skipped")).isZero();
  }

  @Test
  void aFileShortToTheEndIsSkippedEvenWhenReadInPieces() throws Exception {
    Path f = staged("tiny.txt");
    when(parser.streamingReader(f)).thenReturn(piecewise("too ", "short"));

    service.ingest(f, "watcher");

    verify(store, never()).upsert(anyList(), anyList(), anyList());
    verify(store).deleteByPath("npr/tiny.txt");
    assertThat(source.resolve("tiny.txt.sha256")).exists();
    assertThat(count("ingest.files.skipped")).isEqualTo(1);
  }

  @Test
  void aDeletedFileLosesItsPointsAndSidecars() throws Exception {
    Path f = source.resolve("gone.html");
    Files.writeString(source.resolve("gone.html.sha256"), "h");
    Files.writeString(source.resolve("gone.html.failed"), "h 1");

    assertThat(service.removeDeleted(f)).isTrue();

    verify(store).deleteByPath("npr/gone.html");
    assertThat(source).isEmptyDirectory();
    assertThat(count("ingest.files.removed")).isEqualTo(1);
  }

  @Test
  void aFileThatExistsAgainIsNotRemoved() throws Exception {
    Path f = staged("back.html");

    assertThat(service.removeDeleted(f)).isFalse();

    verify(store, never()).deleteByPath(any());
  }

  @Test
  void whenQdrantFailsTheSidecarsAreKeptForTheNextReconcile() throws Exception {
    Path f = source.resolve("gone.html");
    Files.writeString(source.resolve("gone.html.sha256"), "h");
    doThrow(new RuntimeException("qdrant down")).when(store).deleteByPath("npr/gone.html");

    assertThat(service.removeDeleted(f)).isFalse();

    assertThat(source.resolve("gone.html.sha256")).exists();
  }

  @Test
  void aRetiredFileThatStillExistsIsForgotten() throws Exception {
    Path f = staged("feed.xml");
    Files.writeString(source.resolve("feed.xml.sha256"), "h");

    assertThat(service.forget(f)).isTrue();

    verify(store).deleteByPath("npr/feed.xml");
    assertThat(f).exists();
    assertThat(source.resolve("feed.xml.sha256")).doesNotExist();
  }
}
