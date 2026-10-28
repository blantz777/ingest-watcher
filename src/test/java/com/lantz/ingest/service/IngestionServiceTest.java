package com.lantz.ingest.service;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyCollection;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import com.lantz.ingest.hash.ChangeDetector;
import com.lantz.ingest.parser.DocumentParser;
import com.lantz.ingest.status.IngestActivityTracker;
import com.lantz.ingest.store.ChunkStore;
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
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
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
    when(store.existingTextHashes(anyCollection(), any())).thenReturn(Set.of());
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
  }

  @SuppressWarnings("unchecked")
  @Test
  void changedFileReplacesItsPreviousChunksUnderStableIds() throws Exception {
    Path f = prose("feed.xml.txt");
    org.mockito.ArgumentCaptor<List<String>> ids = org.mockito.ArgumentCaptor.forClass(List.class);
    org.mockito.ArgumentCaptor<List<TextSegment>> segs =
        org.mockito.ArgumentCaptor.forClass(List.class);

    service.ingest(f, "watcher");
    verify(store).deleteByPath("npr/feed.xml.txt");
    // Tika may deliver the text in several reads, so there can be several upserts per ingest.
    verify(store, org.mockito.Mockito.atLeastOnce())
        .upsert(ids.capture(), anyList(), segs.capture());
    String firstId = ids.getAllValues().get(0).get(0);
    TextSegment seg = segs.getAllValues().get(0).get(0);

    org.mockito.Mockito.clearInvocations(store);
    Files.writeString(f, "Entirely different words now appear here. ".repeat(40));
    service.ingest(f, "watcher");
    verify(store).deleteByPath("npr/feed.xml.txt");
    org.mockito.ArgumentCaptor<List<String>> idsAfter =
        org.mockito.ArgumentCaptor.forClass(List.class);
    verify(store, org.mockito.Mockito.atLeastOnce())
        .upsert(idsAfter.capture(), anyList(), anyList());

    // same document, same chunk position -> same point id, so the upsert overwrites
    assertThat(firstId).isEqualTo(IngestionService.chunkId("npr/feed.xml.txt", 0));
    assertThat(idsAfter.getAllValues().get(0).get(0)).isEqualTo(firstId);
    assertThat(seg.metadata().getString("path")).isEqualTo("npr/feed.xml.txt");
    assertThat(seg.metadata().getString("source")).isEqualTo("npr");
    assertThat(seg.metadata().getString("text_hash")).hasSize(64);
    assertThat(seg.metadata().getInteger("chunk_index")).isZero();
  }

  @Test
  void chunksAlreadyStoredForAnotherDocumentAreNotWrittenAgain() throws Exception {
    Path f = prose("feed.xml.txt");
    when(store.existingTextHashes(anyCollection(), eq("npr/feed.xml.txt")))
        .thenAnswer(inv -> Set.copyOf(inv.<java.util.Collection<String>>getArgument(0)));

    service.ingest(f, "watcher");

    verify(store, times(0)).upsert(anyList(), anyList(), anyList());
    assertThat(count("ingest.files.ingested")).isEqualTo(1);
    assertThat(count("ingest.segments.deduplicated")).isPositive();
    assertThat(source.resolve("feed.xml.txt.sha256")).exists();
  }

  @Test
  void failedIngestRemovesThePartiallyWrittenDocument() throws Exception {
    Path f = prose("feed.xml.txt");
    doThrow(new RuntimeException("qdrant down"))
        .when(store)
        .upsert(anyList(), anyList(), anyList());

    service.ingest(f, "watcher");

    // once before writing, once to clean up after the failure
    verify(store, times(2)).deleteByPath("npr/feed.xml.txt");
  }
}
