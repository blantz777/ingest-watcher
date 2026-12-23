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
package net.blantz.ingest.store;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.ArgumentMatchers.isNull;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

import com.google.common.util.concurrent.Futures;
import dev.langchain4j.data.embedding.Embedding;
import dev.langchain4j.data.segment.TextSegment;
import dev.langchain4j.store.embedding.qdrant.QdrantEmbeddingStore;
import io.qdrant.client.PointIdFactory;
import io.qdrant.client.QdrantClient;
import io.qdrant.client.QdrantGrpcClient;
import io.qdrant.client.grpc.Collections.CollectionConfig;
import io.qdrant.client.grpc.Collections.CollectionInfo;
import io.qdrant.client.grpc.Collections.CollectionOperationResponse;
import io.qdrant.client.grpc.Collections.CollectionParams;
import io.qdrant.client.grpc.Collections.CreateCollection;
import io.qdrant.client.grpc.Collections.Distance;
import io.qdrant.client.grpc.Collections.PayloadSchemaType;
import io.qdrant.client.grpc.Collections.VectorParams;
import io.qdrant.client.grpc.Collections.VectorsConfig;
import io.qdrant.client.grpc.Common.Filter;
import io.qdrant.client.grpc.Common.PointId;
import io.qdrant.client.grpc.Points.FacetCounts;
import io.qdrant.client.grpc.Points.FacetHit;
import io.qdrant.client.grpc.Points.FacetValue;
import io.qdrant.client.grpc.Points.UpdateResult;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.ExecutionException;
import net.blantz.rag.RagContract;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.springframework.test.util.ReflectionTestUtils;

class ChunkStoreTest {

  private final QdrantClient client = mock(QdrantClient.class);
  private final QdrantEmbeddingStore embeddingStore = mock(QdrantEmbeddingStore.class);
  private ChunkStore store;

  @BeforeEach
  void setUp() {
    store = new ChunkStore(client, embeddingStore, "docs");
    when(client.createPayloadIndexAsync(
            anyString(), anyString(), any(), any(), any(), any(), any()))
        .thenReturn(Futures.immediateFuture(null));
  }

  private static CollectionInfo info(int size, Distance distance) {
    return CollectionInfo.newBuilder()
        .setConfig(
            CollectionConfig.newBuilder()
                .setParams(
                    CollectionParams.newBuilder()
                        .setVectorsConfig(
                            VectorsConfig.newBuilder()
                                .setParams(
                                    VectorParams.newBuilder()
                                        .setSize(size)
                                        .setDistance(distance)))))
        .build();
  }

  private void verifyIndexesEnsured() {
    for (String field : RagContract.KEYWORD_INDEXED) {
      verify(client)
          .createPayloadIndexAsync(
              eq("docs"),
              eq(field),
              eq(PayloadSchemaType.Keyword),
              isNull(),
              eq(true),
              isNull(),
              isNull());
    }
    verify(client)
        .createPayloadIndexAsync(
            eq("docs"),
            eq(RagContract.PUBLISHED_AT),
            eq(PayloadSchemaType.Datetime),
            isNull(),
            eq(true),
            isNull(),
            isNull());
  }

  @Test
  void publicConstructorBuildsAClientWithAndWithoutAnApiKey() {
    // Building the gRPC channel is lazy: nothing connects until a call is made.
    assertThat(new ChunkStore("localhost", 6334, "docs", "secret")).isNotNull();
    assertThat(new ChunkStore("localhost", 6334, "docs", "")).isNotNull();
    assertThat(new ChunkStore("localhost", 6334, "docs", null)).isNotNull();
  }

  @Test
  void missingCollectionIsCreatedWithIndexes() throws Exception {
    when(client.collectionExistsAsync("docs")).thenReturn(Futures.immediateFuture(false));
    when(client.createCollectionAsync(any(CreateCollection.class)))
        .thenReturn(Futures.immediateFuture(CollectionOperationResponse.getDefaultInstance()));

    store.ensureCollection(384);

    ArgumentCaptor<CreateCollection> req = ArgumentCaptor.forClass(CreateCollection.class);
    verify(client).createCollectionAsync(req.capture());
    CreateCollection c = req.getValue();
    assertThat(c.getCollectionName()).isEqualTo("docs");
    assertThat(c.getVectorsConfig().getParams().getSize()).isEqualTo(384);
    assertThat(c.getVectorsConfig().getParams().getDistance()).isEqualTo(RagContract.DISTANCE);
    assertThat(c.getVectorsConfig().getParams().getOnDisk()).isTrue();
    assertThat(c.getQuantizationConfig().getScalar().getAlwaysRam()).isTrue();
    assertThat(c.getOnDiskPayload()).isTrue();
    verifyIndexesEnsured();
  }

  @Test
  void existingMatchingCollectionIsLeftAloneButIndexesAreEnsured() throws Exception {
    when(client.collectionExistsAsync("docs")).thenReturn(Futures.immediateFuture(true));
    when(client.getCollectionInfoAsync("docs"))
        .thenReturn(Futures.immediateFuture(info(384, Distance.Cosine)));

    store.ensureCollection(384);

    verify(client, never()).createCollectionAsync(any(CreateCollection.class));
    verifyIndexesEnsured();
  }

  @Test
  void existingMismatchedCollectionIsOnlyLoggedNotRecreated() throws Exception {
    when(client.collectionExistsAsync("docs")).thenReturn(Futures.immediateFuture(true));
    when(client.getCollectionInfoAsync("docs"))
        .thenReturn(Futures.immediateFuture(info(768, Distance.Cosine)));

    store.ensureCollection(384);

    verify(client, never()).createCollectionAsync(any(CreateCollection.class));
    verifyIndexesEnsured();
  }

  @Test
  void onlyAMismatchedCollectionIsLoggedAsAnError() throws Exception {
    when(client.collectionExistsAsync("docs")).thenReturn(Futures.immediateFuture(true));
    when(client.getCollectionInfoAsync("docs"))
        .thenReturn(Futures.immediateFuture(info(384, Distance.Cosine)))
        .thenReturn(Futures.immediateFuture(info(768, Distance.Cosine)));

    try (net.blantz.ingest.LogCapture logs = net.blantz.ingest.LogCapture.of(ChunkStore.class)) {
      store.ensureCollection(384);
      assertThat(logs.messages(ch.qos.logback.classic.Level.ERROR)).isEmpty();
      store.ensureCollection(384);
      assertThat(logs.messages(ch.qos.logback.classic.Level.ERROR))
          .singleElement()
          .asString()
          .contains("does not match the embedding model");
    }
  }

  @Test
  void unreachableQdrantPropagatesFromEnsureCollection() {
    when(client.collectionExistsAsync("docs"))
        .thenReturn(Futures.immediateFailedFuture(new RuntimeException("down")));

    assertThatThrownBy(() -> store.ensureCollection(384))
        .isInstanceOf(ExecutionException.class)
        .hasMessageContaining("down");
  }

  @Test
  void upsertDelegatesToTheEmbeddingStore() {
    List<String> ids = List.of("id");
    List<Embedding> embeddings = List.of(Embedding.from(new float[] {1f}));
    List<TextSegment> segments = List.of(TextSegment.from("text"));

    store.upsert(ids, embeddings, segments);

    verify(embeddingStore).addAll(ids, embeddings, segments);
  }

  @Test
  void deleteByPathFiltersOnThePathKeyword() throws Exception {
    when(client.deleteAsync(eq("docs"), any(Filter.class)))
        .thenReturn(Futures.immediateFuture(UpdateResult.getDefaultInstance()));

    store.deleteByPath("npr/feed.xml");

    ArgumentCaptor<Filter> filter = ArgumentCaptor.forClass(Filter.class);
    verify(client).deleteAsync(eq("docs"), filter.capture());
    assertThat(filter.getValue().getMust(0).getField().getKey()).isEqualTo(RagContract.PATH);
    assertThat(filter.getValue().getMust(0).getField().getMatch().getKeyword())
        .isEqualTo("npr/feed.xml");
  }

  private static final String ID_A = "0b6f5d4e-3c2b-4a19-8e7f-6d5c4b3a2918";
  private static final String ID_B = "9a8b7c6d-5e4f-4a3b-9c2d-1e0f9a8b7c6d";

  @Test
  void deleteByPathExceptKeepsTheGivenIds() throws Exception {
    when(client.deleteAsync(eq("docs"), any(Filter.class)))
        .thenReturn(Futures.immediateFuture(UpdateResult.getDefaultInstance()));

    store.deleteByPathExcept("npr/feed.xml", List.of(ID_A, ID_B));

    ArgumentCaptor<Filter> filter = ArgumentCaptor.forClass(Filter.class);
    verify(client).deleteAsync(eq("docs"), filter.capture());
    Filter f = filter.getValue();
    assertThat(f.getMustCount()).isEqualTo(1);
    assertThat(f.getMust(0).getField().getKey()).isEqualTo(RagContract.PATH);
    assertThat(f.getMust(0).getField().getMatch().getKeyword()).isEqualTo("npr/feed.xml");
    assertThat(f.getMustNotCount()).isEqualTo(1);
    assertThat(f.getMustNot(0).getHasId().getHasIdList())
        .containsExactly(
            PointIdFactory.id(UUID.fromString(ID_A)), PointIdFactory.id(UUID.fromString(ID_B)));
  }

  @Test
  void deleteByPathExceptWithNothingToKeepDeletesTheWholePath() throws Exception {
    when(client.deleteAsync(eq("docs"), any(Filter.class)))
        .thenReturn(Futures.immediateFuture(UpdateResult.getDefaultInstance()));

    store.deleteByPathExcept("npr/feed.xml", List.of());

    ArgumentCaptor<Filter> filter = ArgumentCaptor.forClass(Filter.class);
    verify(client).deleteAsync(eq("docs"), filter.capture());
    assertThat(filter.getValue().getMust(0).getField().getMatch().getKeyword())
        .isEqualTo("npr/feed.xml");
    assertThat(filter.getValue().getMustNotCount()).isZero();
  }

  @SuppressWarnings("unchecked")
  @Test
  void deleteIdsDeletesThosePoints() throws Exception {
    when(client.deleteAsync(eq("docs"), org.mockito.ArgumentMatchers.<PointId>anyList()))
        .thenReturn(Futures.immediateFuture(UpdateResult.getDefaultInstance()));

    store.deleteIds(List.of(ID_A, ID_B));

    ArgumentCaptor<List<PointId>> ids = ArgumentCaptor.forClass(List.class);
    verify(client).deleteAsync(eq("docs"), ids.capture());
    assertThat(ids.getValue())
        .containsExactly(
            PointIdFactory.id(UUID.fromString(ID_A)), PointIdFactory.id(UUID.fromString(ID_B)));
  }

  @Test
  void deleteIdsWithNoIdsDoesNothing() throws Exception {
    store.deleteIds(List.of());
    verifyNoInteractions(client);
  }

  @Test
  void storedSourcesAreTheSourceFacetsValues() throws Exception {
    FacetHit npr =
        FacetHit.newBuilder()
            .setValue(FacetValue.newBuilder().setStringValue("npr"))
            .setCount(6)
            .build();
    FacetHit bbc =
        FacetHit.newBuilder()
            .setValue(FacetValue.newBuilder().setStringValue("bbc"))
            .setCount(14)
            .build();
    when(client.facetAsync(any(FacetCounts.class)))
        .thenReturn(Futures.immediateFuture(List.of(npr, bbc)));

    assertThat(store.storedSources()).containsExactlyInAnyOrder("npr", "bbc");
    ArgumentCaptor<FacetCounts> req = ArgumentCaptor.forClass(FacetCounts.class);
    verify(client).facetAsync(req.capture());
    assertThat(req.getValue().getCollectionName()).isEqualTo("docs");
    assertThat(req.getValue().getKey()).isEqualTo(RagContract.SOURCE);
    assertThat(req.getValue().getExact()).isTrue();
  }

  @Test
  void deleteBySourceFiltersOnTheSourceKeyword() throws Exception {
    when(client.deleteAsync(eq("docs"), any(Filter.class)))
        .thenReturn(Futures.immediateFuture(UpdateResult.getDefaultInstance()));

    store.deleteBySource("npr");

    ArgumentCaptor<Filter> filter = ArgumentCaptor.forClass(Filter.class);
    verify(client).deleteAsync(eq("docs"), filter.capture());
    assertThat(filter.getValue().getMust(0).getField().getKey()).isEqualTo(RagContract.SOURCE);
    assertThat(filter.getValue().getMust(0).getField().getMatch().getKeyword()).isEqualTo("npr");
  }

  @Test
  void firstChunkReadsChunkZerosTextOfThePath() throws Exception {
    io.qdrant.client.grpc.Points.RetrievedPoint point =
        io.qdrant.client.grpc.Points.RetrievedPoint.newBuilder()
            .putPayload(
                RagContract.TEXT_SEGMENT, io.qdrant.client.ValueFactory.value("First chunk."))
            .build();
    ArgumentCaptor<io.qdrant.client.grpc.Points.ScrollPoints> scroll =
        ArgumentCaptor.forClass(io.qdrant.client.grpc.Points.ScrollPoints.class);
    when(client.scrollAsync(scroll.capture()))
        .thenReturn(
            Futures.immediateFuture(
                io.qdrant.client.grpc.Points.ScrollResponse.newBuilder().addResult(point).build()));

    assertThat(store.firstChunk("npr/items/a.md")).contains("First chunk.");
    assertThat(scroll.getValue().getFilter().getMust(0).getField().getMatch().getKeyword())
        .isEqualTo("npr/items/a.md");
    assertThat(scroll.getValue().getFilter().getMust(1).getField().getKey())
        .isEqualTo(RagContract.CHUNK_INDEX);

    when(client.scrollAsync(any(io.qdrant.client.grpc.Points.ScrollPoints.class)))
        .thenReturn(
            Futures.immediateFuture(
                io.qdrant.client.grpc.Points.ScrollResponse.newBuilder()
                    .addResult(io.qdrant.client.grpc.Points.RetrievedPoint.newBuilder().build())
                    .build()))
        .thenReturn(
            Futures.immediateFuture(
                io.qdrant.client.grpc.Points.ScrollResponse.getDefaultInstance()));
    assertThat(store.firstChunk("x")).isEmpty();
    assertThat(store.firstChunk("y")).isEmpty();
  }

  @Test
  void setFieldsUpdatesEveryChunkOfThePathAndNothingWhenEmpty() throws Exception {
    when(client.setPayloadAsync(eq("docs"), any(), any(Filter.class), any(), isNull(), isNull()))
        .thenReturn(Futures.immediateFuture(null));
    store.setFields("npr/items/a.md", java.util.Map.of(RagContract.SUMMARY, "A summary."));
    @SuppressWarnings("unchecked")
    ArgumentCaptor<java.util.Map<String, io.qdrant.client.grpc.JsonWithInt.Value>> payload =
        ArgumentCaptor.forClass(java.util.Map.class);
    ArgumentCaptor<Filter> filter = ArgumentCaptor.forClass(Filter.class);
    verify(client)
        .setPayloadAsync(
            eq("docs"), payload.capture(), filter.capture(), any(), isNull(), isNull());
    assertThat(payload.getValue().get(RagContract.SUMMARY).getStringValue())
        .isEqualTo("A summary.");
    assertThat(filter.getValue().getMust(0).getField().getMatch().getKeyword())
        .isEqualTo("npr/items/a.md");

    store.setFields("x", java.util.Map.of());
    verify(client).setPayloadAsync(eq("docs"), any(), any(Filter.class), any(), isNull(), isNull());
  }

  private static Object credentialsOf(ChunkStore chunkStore) {
    QdrantClient built = (QdrantClient) ReflectionTestUtils.getField(chunkStore, "client");
    QdrantGrpcClient grpc = (QdrantGrpcClient) ReflectionTestUtils.getField(built, "grpcClient");
    return grpc.collections().getCallOptions().getCredentials();
  }

  @Test
  void anApiKeyIsSentOnlyWhenOneIsConfigured() {
    assertThat(credentialsOf(new ChunkStore("localhost", 6334, "docs", "secret"))).isNotNull();
    assertThat(credentialsOf(new ChunkStore("localhost", 6334, "docs", ""))).isNull();
    assertThat(credentialsOf(new ChunkStore("localhost", 6334, "docs", "  "))).isNull();
    assertThat(credentialsOf(new ChunkStore("localhost", 6334, "docs", null))).isNull();
  }
}
