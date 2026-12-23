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
import static org.mockito.ArgumentMatchers.anyCollection;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.inOrder;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import dev.langchain4j.data.embedding.Embedding;
import dev.langchain4j.data.segment.TextSegment;
import dev.langchain4j.model.embedding.EmbeddingModel;
import dev.langchain4j.model.output.Response;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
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

class IngestionServiceTest {

  @TempDir Path dir;

  private final SimpleMeterRegistry registry = new SimpleMeterRegistry();
  private ChunkStore store;
  private IngestionService service;
  private Path source;

  @BeforeEach
  void setUp() throws Exception {
    EmbeddingModel model = mock(EmbeddingModel.class);
    when(model.embedAll(anyList()))
        .thenAnswer(
            inv -> {
              List<TextSegment> segs = inv.getArgument(0);
              List<Embedding> out = new ArrayList<>();
              for (int i = 0; i < segs.size(); i++) out.add(Embedding.from(new float[] {1f}));
              return Response.from(out);
            });
    store = mock(ChunkStore.class);
    service =
        new IngestionService(
            new DocumentParser(),
            new ChangeDetector(),
            new IngestActivityTracker(),
            registry,
            model,
            store,
            dir);
    source = Files.createDirectories(dir.resolve("npr"));
  }

  private double count(String counter) {
    return registry.counter(counter).count();
  }

  private Path prose(String name) throws IOException {
    Path f = source.resolve(name);
    Files.writeString(f, "The quick brown fox jumps over the lazy dog. ".repeat(40));
    return f;
  }

  @Test
  @SuppressWarnings("unchecked")
  void eachChunkIsEmbeddedAfterItsTitleButStoredAlone() throws Exception {
    EmbeddingModel model = mock(EmbeddingModel.class);
    List<String> embedded = new ArrayList<>();
    when(model.embedAll(anyList()))
        .thenAnswer(
            inv -> {
              List<TextSegment> segs = inv.getArgument(0);
              List<Embedding> out = new ArrayList<>();
              for (TextSegment seg : segs) {
                embedded.add(seg.text());
                out.add(Embedding.from(new float[] {1f}));
              }
              return Response.from(out);
            });
    IngestionService titled =
        new IngestionService(
            new DocumentParser(),
            new ChangeDetector(),
            new IngestActivityTracker(),
            registry,
            model,
            store,
            dir);
    Path f = prose("Han_Solo.txt");

    titled.ingest(f, "manual");

    org.mockito.ArgumentCaptor<List<TextSegment>> stored =
        org.mockito.ArgumentCaptor.forClass(List.class);
    verify(store, org.mockito.Mockito.atLeastOnce()).upsert(anyList(), anyList(), stored.capture());
    List<String> texts =
        stored.getAllValues().stream().flatMap(List::stream).map(TextSegment::text).toList();
    assertThat(texts).isNotEmpty().allMatch(t -> !t.startsWith("Han Solo"));
    assertThat(embedded).isEqualTo(texts.stream().map(t -> "Han Solo\n" + t).toList());
  }

  @Test
  @SuppressWarnings("unchecked")
  void aFileTikaDeliversInSmallReadsIsChunkedAsOneText() throws Exception {
    // Tika's reader hands a .md file over about 1,024 characters at a time; the chunks must be
    // the splitter's cuts of the whole text, not of each read (ingest-watcher#8).
    StringBuilder text = new StringBuilder();
    for (int i = 0; i < 200; i++) {
      text.append("Sentence number ").append(i).append(" tells of a voyage past the outer moons. ");
    }
    Path f = source.resolve("Voyage.md");
    Files.writeString(f, text);

    service.ingest(f, "manual");

    org.mockito.ArgumentCaptor<List<TextSegment>> stored =
        org.mockito.ArgumentCaptor.forClass(List.class);
    verify(store).upsert(anyList(), anyList(), stored.capture());
    List<String> expected =
        net.blantz.rag.RagModels.documentSplitter()
            .split(dev.langchain4j.data.document.Document.from(text.toString().strip()))
            .stream()
            .map(TextSegment::text)
            .toList();
    assertThat(expected).hasSizeGreaterThan(3);
    assertThat(stored.getValue().stream().map(TextSegment::text).toList()).isEqualTo(expected);
  }

  @Test
  void concurrentIngestsOfTheSameFileWriteItToTheStoreOnlyOnce() throws Exception {
    Path f = prose("feed.xml.txt");
    // Slow the store so every thread is certain to overlap with the first ingest.
    doAnswer(
            inv -> {
              Thread.sleep(300);
              return null;
            })
        .when(store)
        .upsert(anyList(), anyList(), anyList());

    int threads = 8;
    ExecutorService pool = Executors.newFixedThreadPool(threads);
    CountDownLatch go = new CountDownLatch(1);
    List<java.util.concurrent.Future<?>> futures = new ArrayList<>();
    for (int i = 0; i < threads; i++) {
      String trigger = i % 2 == 0 ? "watcher" : "fetch";
      futures.add(
          pool.submit(
              () -> {
                go.await();
                service.ingest(f, trigger);
                return null;
              }));
    }
    go.countDown();
    for (var fut : futures) fut.get(30, TimeUnit.SECONDS);
    pool.shutdownNow();

    // Tika may deliver a file in several chunks (several addAll calls per ingest), so count whole
    // ingests: exactly one thread ingested the file and every other one saw it as unchanged.
    assertThat(count("ingest.files.ingested")).isEqualTo(1);
    assertThat(count("ingest.files.skipped")).isEqualTo(threads - 1);
  }

  @Test
  void failedIngestIsNotRecordedAsDoneAndIsRetried() throws Exception {
    Path f = prose("feed.xml.txt");
    doThrow(new RuntimeException("qdrant down"))
        .when(store)
        .upsert(anyList(), anyList(), anyList());

    service.ingest(f, "watcher");
    assertThat(source.resolve("feed.xml.txt.sha256")).doesNotExist();

    service.ingest(f, "sweep");
    assertThat(count("ingest.errors")).isEqualTo(2);
    assertThat(count("ingest.files.skipped")).isZero();
  }

  @Test
  void successfulIngestIsRecordedAndUnchangedContentIsSkipped() throws Exception {
    Path f = prose("feed.xml.txt");

    service.ingest(f, "watcher");
    assertThat(source.resolve("feed.xml.txt.sha256")).exists();

    service.ingest(f, "sweep");
    assertThat(count("ingest.files.ingested")).isEqualTo(1);
    assertThat(count("ingest.files.skipped")).isEqualTo(1);

    Files.writeString(f, "Entirely different words now appear here. ".repeat(40));
    service.ingest(f, "watcher");
    assertThat(count("ingest.files.ingested")).isEqualTo(2);
  }

  @Test
  void shortFilesAreRememberedAsSkippedAndNeverReachTheStore() throws Exception {
    Path f = source.resolve("tiny.txt");
    Files.writeString(f, "too short");

    service.ingest(f, "startup");

    assertThat(source.resolve("tiny.txt.sha256")).exists();
    verify(store, times(0)).upsert(anyList(), anyList(), anyList());
    // A previous, longer version of the file is no longer current.
    verify(store).deleteByPath("npr/tiny.txt");
    verify(store, never()).deleteByPathExcept(any(), anyCollection());
  }

  /** The content hash {@link ChangeDetector#check} computes (it has no side effects). */
  private static String hashOf(Path file) {
    return new ChangeDetector().check(file).hash();
  }

  @SuppressWarnings("unchecked")
  @Test
  void changedFileIsWrittenUnderNewIdsAndThenItsPreviousVersionIsDeleted() throws Exception {
    Path f = prose("feed.xml.txt");
    String firstHash = hashOf(f);
    org.mockito.ArgumentCaptor<List<String>> ids = org.mockito.ArgumentCaptor.forClass(List.class);
    org.mockito.ArgumentCaptor<List<TextSegment>> segs =
        org.mockito.ArgumentCaptor.forClass(List.class);

    service.ingest(f, "watcher");
    verify(store, never()).deleteByPath(any());
    // Tika may deliver the text in several reads, so there can be several upserts per ingest.
    verify(store, org.mockito.Mockito.atLeastOnce())
        .upsert(ids.capture(), anyList(), segs.capture());
    String firstId = ids.getAllValues().get(0).get(0);
    TextSegment seg = segs.getAllValues().get(0).get(0);

    org.mockito.Mockito.clearInvocations(store);
    Files.writeString(f, "Entirely different words now appear here. ".repeat(40));
    String secondHash = hashOf(f);
    service.ingest(f, "watcher");
    org.mockito.ArgumentCaptor<List<String>> idsAfter =
        org.mockito.ArgumentCaptor.forClass(List.class);
    verify(store, org.mockito.Mockito.atLeastOnce())
        .upsert(idsAfter.capture(), anyList(), anyList());
    List<String> allIdsAfter = idsAfter.getAllValues().stream().flatMap(List::stream).toList();

    // The content hash is part of the id, so the new version is written beside the old one...
    assertThat(firstHash).isNotEqualTo(secondHash);
    assertThat(firstId).isEqualTo(IngestionService.chunkId("npr/feed.xml.txt", firstHash, 0));
    assertThat(allIdsAfter.get(0))
        .isEqualTo(IngestionService.chunkId("npr/feed.xml.txt", secondHash, 0))
        .isNotEqualTo(firstId);
    // ...and only then is everything else stored for the path (the old version) deleted.
    verify(store).deleteByPathExcept("npr/feed.xml.txt", allIdsAfter);
    verify(store, never()).deleteByPath(any());
    assertThat(seg.metadata().getString("path")).isEqualTo("npr/feed.xml.txt");
    assertThat(seg.metadata().getString("source")).isEqualTo("npr");
    assertThat(seg.metadata().getString("text_hash")).hasSize(64);
    assertThat(seg.metadata().getInteger("chunk_index")).isZero();
  }

  @Test
  void aDocumentTheModelCouldntBeReachedForIsQueuedForTheBackfill() throws Exception {
    DocumentAnnotator annotator = mock(DocumentAnnotator.class);
    when(annotator.annotate(eq("npr"), any())).thenReturn(new Annotation(null, null, true));
    IngestionService annotating =
        new IngestionService(
            new DocumentParser(),
            new ChangeDetector(),
            new IngestActivityTracker(),
            registry,
            mockModel(),
            store,
            annotator,
            dir,
            3);
    Path f = source.resolve("missed.txt");
    Files.writeString(f, "Sentence about the fox and the dog. ".repeat(40));

    // Without a backfill wired in, nothing is queued and nothing fails.
    annotating.ingest(f, "watcher");

    net.blantz.ingest.afm.AnnotationBackfill backfill =
        mock(net.blantz.ingest.afm.AnnotationBackfill.class);
    annotating.setBackfill(backfill);
    Files.writeString(f, "Another sentence about the fox and the dog. ".repeat(40));
    annotating.ingest(f, "watcher");
    verify(backfill).add("npr", "npr/missed.txt");

    // A document whose fields the model gave (or refused) is not queued.
    when(annotator.annotate(eq("npr"), any())).thenReturn(new Annotation(null, "fox"));
    Path g = source.resolve("fine.txt");
    Files.writeString(g, "A third sentence about the fox and the dog. ".repeat(40));
    annotating.ingest(g, "watcher");
    verify(backfill, never()).add("npr", "npr/fine.txt");
  }

  @Test
  void everyChunkOfADocumentGetsTheSummaryAndKeywordsOfItsFirstChunk() throws Exception {
    DocumentAnnotator annotator = mock(DocumentAnnotator.class);
    when(annotator.annotate(eq("npr"), any()))
        .thenReturn(new Annotation("A fox jumps over a dog.", "fox, dog"));
    IngestionService annotating =
        new IngestionService(
            new DocumentParser(),
            new ChangeDetector(),
            new IngestActivityTracker(),
            registry,
            mockModel(),
            store,
            annotator,
            dir,
            3);
    Path f = source.resolve("long.txt");
    // Distinct sentences, so the chunks don't dedupe to one: several chunks, one annotation.
    Files.writeString(
        f,
        java.util.stream.IntStream.range(0, 400)
            .mapToObj("Sentence %d about the fox and the dog. "::formatted)
            .collect(java.util.stream.Collectors.joining()));
    List<TextSegment> written = new ArrayList<>();
    doAnswer(
            inv -> {
              written.addAll(inv.getArgument(2));
              return null;
            })
        .when(store)
        .upsert(anyList(), anyList(), anyList());

    annotating.ingest(f, "watcher");

    verify(annotator, times(1)).annotate(eq("npr"), any());
    assertThat(written).hasSizeGreaterThan(1);
    assertThat(written)
        .allSatisfy(
            seg -> {
              assertThat(seg.metadata().getString(RagContract.SUMMARY))
                  .isEqualTo("A fox jumps over a dog.");
              assertThat(seg.metadata().getString(RagContract.KEYWORDS)).isEqualTo("fox, dog");
            });
  }

  @Test
  void aChunkTextRepeatedWithinOneDocumentIsStoredOnce() throws Exception {
    Path f = source.resolve("repeats.txt");
    // 64 characters: Tika hands text over 1,024 at a time, so every read starts on the same phase
    // and the chunks it yields repeat exactly.
    String sentence = "Spock serves aboard the USS Enterprise as its science officers. ";
    Files.writeString(f, sentence.repeat(200));
    List<String> written = new ArrayList<>();
    doAnswer(
            inv -> {
              for (TextSegment seg : inv.<List<TextSegment>>getArgument(2)) {
                written.add(seg.metadata().getString(RagContract.TEXT_HASH));
              }
              return null;
            })
        .when(store)
        .upsert(anyList(), anyList(), anyList());

    service.ingest(f, "manual");

    assertThat(count("ingest.segments.deduplicated")).isPositive();
    assertThat(written).doesNotHaveDuplicates().isNotEmpty();
    assertThat(count("ingest.files.ingested")).isEqualTo(1);
  }

  @Test
  void twoDocumentsWithTheSameTextEachStoreTheirOwnChunks() throws Exception {
    Path a = prose("a.txt");
    Path b = prose("b.txt");

    List<String> paths = new ArrayList<>();
    doAnswer(
            inv -> {
              for (TextSegment seg : inv.<List<TextSegment>>getArgument(2)) {
                paths.add(seg.metadata().getString(RagContract.PATH));
              }
              return null;
            })
        .when(store)
        .upsert(anyList(), anyList(), anyList());

    service.ingest(a, "manual");
    service.ingest(b, "manual");

    assertThat(paths).contains("npr/a.txt", "npr/b.txt");
    assertThat(paths.stream().filter("npr/a.txt"::equals).count())
        .isEqualTo(paths.stream().filter("npr/b.txt"::equals).count());
    verify(store).deleteByPathExcept(eq("npr/a.txt"), anyCollection());
    verify(store).deleteByPathExcept(eq("npr/b.txt"), anyCollection());
    assertThat(count("ingest.segments.deduplicated")).isZero();
  }

  @Test
  void aShortFeedItemIsIngestedWithItsPublishTimeAndLink() throws Exception {
    Path items = Files.createDirectories(source.resolve("items"));
    Path item =
        Files.writeString(
            items.resolve("0123456789abcdef.md"),
            "# Story A\n\nSource: npr\nPublished: 2026-11-21T10:00:00Z\n"
                + "Link: https://example.com/a\n\nStory A happened.\n");
    Path noLink =
        Files.writeString(
            items.resolve("fedcba9876543210.md"),
            "# Story B\n\nSource: npr\nPublished: 2026-11-21T11:00:00Z\n\nB.\n");
    List<TextSegment> written = new ArrayList<>();
    doAnswer(
            inv -> {
              written.addAll(inv.<List<TextSegment>>getArgument(2));
              return null;
            })
        .when(store)
        .upsert(anyList(), anyList(), anyList());

    service.ingest(item, "fetch");
    service.ingest(noLink, "fetch");

    assertThat(written).hasSize(2);
    assertThat(written.get(0).metadata().getString(RagContract.PUBLISHED_AT))
        .isEqualTo("2026-11-21T10:00:00Z");
    assertThat(written.get(0).metadata().getString(RagContract.LINK))
        .isEqualTo("https://example.com/a");
    assertThat(written.get(1).metadata().getString(RagContract.PUBLISHED_AT))
        .isEqualTo("2026-11-21T11:00:00Z");
    assertThat(written.get(1).metadata().containsKey(RagContract.LINK)).isFalse();
    assertThat(count("ingest.files.ingested")).isEqualTo(2);
  }

  @Test
  void aDatedHtmlPageCarriesItsPublishTimeAndLink() throws Exception {
    Path page =
        Files.writeString(
            source.resolve("roundup.html"),
            "<html><head><title>Roundup</title>"
                + "<meta property=\"article:published_time\" content=\"2026-11-28T13:06:20Z\">"
                + "<link rel=\"canonical\" href=\"https://example.com/roundup\"></head><body>"
                + "<article><p>"
                + "Java news this week. ".repeat(40)
                + "</p></article></body></html>");
    List<TextSegment> written = new ArrayList<>();
    doAnswer(
            inv -> {
              written.addAll(inv.<List<TextSegment>>getArgument(2));
              return null;
            })
        .when(store)
        .upsert(anyList(), anyList(), anyList());

    service.ingest(page, "fetch");

    assertThat(written).isNotEmpty();
    assertThat(written.get(0).metadata().getString(RagContract.PUBLISHED_AT))
        .isEqualTo("2026-11-28T13:06:20Z");
    assertThat(written.get(0).metadata().getString(RagContract.LINK))
        .isEqualTo("https://example.com/roundup");
  }

  @Test
  void aFeedItemWithoutAHeaderIsStillIngestedWithoutTheFields() throws Exception {
    Path items = Files.createDirectories(source.resolve("items"));
    Path item = Files.writeString(items.resolve("0000000000000000.md"), "# Odd\n\nNo header.\n");
    List<TextSegment> written = new ArrayList<>();
    doAnswer(
            inv -> {
              written.addAll(inv.<List<TextSegment>>getArgument(2));
              return null;
            })
        .when(store)
        .upsert(anyList(), anyList(), anyList());

    service.ingest(item, "fetch");

    assertThat(written).hasSize(1);
    assertThat(written.get(0).metadata().containsKey(RagContract.PUBLISHED_AT)).isFalse();
  }

  @Test
  void failedIngestRemovesThePartiallyWrittenDocument() throws Exception {
    Path f = prose("feed.xml.txt");
    doThrow(new RuntimeException("qdrant down"))
        .when(store)
        .upsert(anyList(), anyList(), anyList());

    service.ingest(f, "watcher");

    // Nothing of the new version was written, so nothing is removed, and the previous version
    // (whatever is stored for the path) is left alone.
    verify(store).deleteIds(List.of());
    verify(store, never()).deleteByPath(any());
    verify(store, never()).deleteByPathExcept(any(), anyCollection());
  }

  /** A reader that hands out one piece per {@code read} call, like Tika streaming a big file. */
  private static java.io.Reader piecewise(String... pieces) {
    return new java.io.Reader() {
      private int next;

      @Override
      public int read(char[] buf, int off, int len) {
        if (next == pieces.length) return -1;
        int n = Math.min(len, pieces[next].length());
        pieces[next].getChars(0, n, buf, off);
        pieces[next] = pieces[next].substring(n);
        if (pieces[next].isEmpty()) next++;
        return n;
      }

      @Override
      public void close() {
        // nothing to release
      }
    };
  }

  private static String[] threeDistinctPieces() {
    return new String[] {
      "Alpha apples arrive at the annual autumn market. ".repeat(14),
      "Bravo bears build bridges beside the broad river. ".repeat(14),
      "Charlie cats climb cedar trees in the cold canyon. ".repeat(14)
    };
  }

  @SuppressWarnings("unchecked")
  @Test
  void failureMidIngestDeletesExactlyTheIdsWrittenSoFarAndKeepsThePreviousVersion()
      throws Exception {
    Path f = prose("big.txt");
    DocumentParser parser = mock(DocumentParser.class);
    when(parser.streamingReader(f)).thenReturn(piecewise(threeDistinctPieces()));
    IngestionService svc = serviceWith(parser, new ChangeDetector(), dir);
    // Three blocks of 700 characters, each written on its own.
    svc.setBlockSize(700);
    org.mockito.ArgumentCaptor<List<String>> ids = org.mockito.ArgumentCaptor.forClass(List.class);
    // The first batch is written, the second fails.
    doAnswer(inv -> null)
        .doThrow(new RuntimeException("qdrant down"))
        .when(store)
        .upsert(ids.capture(), anyList(), anyList());

    svc.ingest(f, "watcher");

    List<String> firstBatch = ids.getAllValues().get(0);
    assertThat(firstBatch).isNotEmpty();
    assertThat(ids.getAllValues()).hasSize(2);
    verify(store).deleteIds(firstBatch);
    verify(store, never()).deleteByPath(any());
    verify(store, never()).deleteByPathExcept(any(), anyCollection());
    assertThat(count("ingest.errors")).isEqualTo(1);
    assertThat(source.resolve("big.txt.sha256")).doesNotExist();
  }

  @SuppressWarnings("unchecked")
  @Test
  void successfulIngestDeletesThePreviousVersionKeepingEveryWrittenId() throws Exception {
    Path f = prose("big.txt");
    DocumentParser parser = mock(DocumentParser.class);
    when(parser.streamingReader(f)).thenReturn(piecewise(threeDistinctPieces()));
    IngestionService svc = serviceWith(parser, new ChangeDetector(), dir);
    // Three blocks of 700 characters, each written on its own.
    svc.setBlockSize(700);
    org.mockito.ArgumentCaptor<List<String>> ids = org.mockito.ArgumentCaptor.forClass(List.class);

    svc.ingest(f, "watcher");

    var order = inOrder(store);
    order.verify(store, times(3)).upsert(ids.capture(), anyList(), anyList());
    List<String> all = ids.getAllValues().stream().flatMap(List::stream).toList();
    assertThat(all).doesNotHaveDuplicates().hasSizeGreaterThanOrEqualTo(3);
    order.verify(store).deleteByPathExcept("npr/big.txt", all);
    verify(store, never()).deleteIds(anyCollection());
    verify(store, never()).deleteByPath(any());
    assertThat(source.resolve("big.txt.sha256")).exists();
  }

  private IngestionService serviceWith(DocumentParser parser, ChangeDetector detector, Path root) {
    return new IngestionService(
        parser, detector, new IngestActivityTracker(), registry, mockModel(), store, root);
  }

  @Test
  void productionConstructorUsesTheSharedEmbeddingModelAndPreparesTheCollection() throws Exception {
    IngestionService prod =
        new IngestionService(
            new DocumentParser(),
            new ChangeDetector(),
            new IngestActivityTracker(),
            registry,
            store,
            net.blantz.ingest.afm.DocumentAnnotator.disabled(),
            dir.toString(),
            3);

    prod.ensureCollection();
    verify(store).ensureCollection(net.blantz.rag.RagContract.DIMENSION);

    // A Qdrant failure at startup is logged, not thrown, so the app still comes up.
    doThrow(new RuntimeException("qdrant down")).when(store).ensureCollection(anyInt());
    prod.ensureCollection();
  }

  @Test
  void singleArgumentIngestIsAWatcherIngest() throws Exception {
    IngestActivityTracker tracker = new IngestActivityTracker();
    IngestionService svc =
        new IngestionService(
            new DocumentParser(), new ChangeDetector(), tracker, registry, mockModel(), store, dir);

    svc.ingest(prose("feed.xml.txt"));

    assertThat(tracker.getLog()).hasSize(1);
    assertThat(tracker.getLog().get(0).trigger()).isEqualTo("watcher");
    assertThat(tracker.getLog().get(0).status()).isEqualTo("ok");
  }

  private static EmbeddingModel mockModel() {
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
    return model;
  }

  @Test
  void filesReachedThroughASymlinkedRootAreKeyedRelativeToTheRealRoot() throws Exception {
    Path link = Files.createSymbolicLink(dir.getParent().resolve(dir.getFileName() + "-link"), dir);
    try {
      IngestionService svc = serviceWith(new DocumentParser(), new ChangeDetector(), link);
      prose("feed.xml.txt");

      svc.ingest(link.resolve("npr/feed.xml.txt"), "manual");

      verify(store).deleteByPathExcept(eq("npr/feed.xml.txt"), anyCollection());
    } finally {
      Files.delete(link);
    }
  }

  @Test
  void filesAtTheRootOrOutsideItBelongToTheRootSource() throws Exception {
    IngestActivityTracker tracker = new IngestActivityTracker();
    IngestionService svc =
        new IngestionService(
            new DocumentParser(),
            new ChangeDetector(),
            tracker,
            registry,
            mockModel(),
            store,
            dir.resolve("npr"));
    // Directly in the staging root.
    Path atRoot = prose("top.txt");
    // Outside the staging root entirely: the absolute path is used as the key.
    Path outside = Files.writeString(dir.resolve("outside.txt"), Files.readString(atRoot));

    svc.ingest(atRoot, "manual");
    svc.ingest(outside, "manual");

    verify(store).deleteByPathExcept(eq("top.txt"), anyCollection());
    verify(store).deleteByPathExcept(eq(outside.toRealPath().toString()), anyCollection());
    assertThat(tracker.getLog()).extracting(e -> e.source()).containsOnly("root");
  }

  @Test
  void missingStagingRootFallsBackToTheAbsolutePath() throws Exception {
    Path missing = dir.resolve("not-yet/../staging");
    IngestionService svc = serviceWith(new DocumentParser(), new ChangeDetector(), missing);
    Path staged = Files.createDirectories(dir.resolve("staging/npr")).resolve("a.txt");
    Files.writeString(staged, "The quick brown fox jumps over the lazy dog. ".repeat(40));

    // The root did not exist when the service was built, so it is kept as the normalized
    // absolute path; files under it are still keyed relative to it.
    svc.ingest(staged, "manual");

    verify(store).deleteByPathExcept(eq("npr/a.txt"), anyCollection());
  }

  @SuppressWarnings("unchecked")
  @Test
  void repeatedChunksWithinOneFileAreStoredOnce() throws Exception {
    // One unbroken run of a single character: the splitter cuts it into identical pieces.
    Path f = source.resolve("repeats.txt");
    Files.writeString(f, "x".repeat(12_000));
    org.mockito.ArgumentCaptor<List<TextSegment>> segs =
        org.mockito.ArgumentCaptor.forClass(List.class);

    service.ingest(f, "watcher");

    verify(store, org.mockito.Mockito.atLeastOnce()).upsert(anyList(), anyList(), segs.capture());
    List<String> texts =
        segs.getAllValues().stream().flatMap(List::stream).map(TextSegment::text).toList();
    assertThat(texts).doesNotHaveDuplicates().hasSizeLessThan(4);
  }

  @SuppressWarnings("unchecked")
  @Test
  void unhashableFileIsStillIngestedWithABlankDocHashAndNotCommitted() throws Exception {
    Path f = prose("feed.xml.txt");
    ChangeDetector detector = mock(ChangeDetector.class);
    when(detector.check(f)).thenReturn(new ChangeDetector.Check(true, null));
    IngestionService svc = serviceWith(new DocumentParser(), detector, dir);
    org.mockito.ArgumentCaptor<List<TextSegment>> segs =
        org.mockito.ArgumentCaptor.forClass(List.class);

    svc.ingest(f, "watcher");

    verify(store, org.mockito.Mockito.atLeastOnce()).upsert(anyList(), anyList(), segs.capture());
    assertThat(segs.getValue().get(0).metadata().getString("doc_hash")).isEmpty();
    // Every chunk names the model its vector was made with (rag-common#3).
    assertThat(segs.getValue().get(0).metadata().getString("embedding_model"))
        .isEqualTo("all-MiniLM-L6-v2");
    verify(detector).commit(f, null);
  }

  @Test
  void documentWithNoTextIsCountedAsAnErrorAndNotCommitted() throws Exception {
    Path f = prose("empty.pdf.txt");
    DocumentParser parser = mock(DocumentParser.class);
    when(parser.streamingReader(f)).thenReturn(new java.io.StringReader(""));
    IngestionService svc = serviceWith(parser, new ChangeDetector(), dir);

    svc.ingest(f, "watcher");

    assertThat(count("ingest.errors")).isEqualTo(1);
    assertThat(count("ingest.files.ingested")).isZero();
    assertThat(source.resolve("empty.pdf.txt.sha256")).doesNotExist();
    // Nothing was written, so everything stored for the path goes.
    verify(store).deleteByPathExcept("npr/empty.pdf.txt", List.of());
  }

  @Test
  void parserThatYieldsNoReaderIsAnError() throws Exception {
    Path f = prose("odd.txt");
    DocumentParser parser = mock(DocumentParser.class);
    when(parser.streamingReader(f)).thenReturn(null);
    IngestionService svc = serviceWith(parser, new ChangeDetector(), dir);

    svc.ingest(f, "watcher");

    assertThat(count("ingest.errors")).isEqualTo(1);
    assertThat(source.resolve("odd.txt.sha256")).doesNotExist();
  }

  @Test
  void failedCleanupAfterAFailedIngestIsOnlyLogged() throws Exception {
    Path f = prose("feed.xml.txt");
    doThrow(new RuntimeException("qdrant down"))
        .when(store)
        .upsert(anyList(), anyList(), anyList());
    doThrow(new RuntimeException("still down")).when(store).deleteIds(anyCollection());

    service.ingest(f, "watcher");

    assertThat(count("ingest.errors")).isEqualTo(1);
    verify(store).deleteIds(anyCollection());
  }
}
