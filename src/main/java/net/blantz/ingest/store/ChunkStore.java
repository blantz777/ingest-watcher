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

import static io.qdrant.client.ConditionFactory.matchKeyword;
import static net.blantz.rag.RagContract.PATH;
import static net.blantz.rag.RagContract.SOURCE;

import dev.langchain4j.data.embedding.Embedding;
import dev.langchain4j.data.segment.TextSegment;
import dev.langchain4j.store.embedding.qdrant.QdrantEmbeddingStore;
import io.qdrant.client.ConditionFactory;
import io.qdrant.client.PointIdFactory;
import io.qdrant.client.QdrantClient;
import io.qdrant.client.QdrantGrpcClient;
import io.qdrant.client.ValueFactory;
import io.qdrant.client.WithPayloadSelectorFactory;
import io.qdrant.client.grpc.Collections.CreateCollection;
import io.qdrant.client.grpc.Collections.OptimizersConfigDiff;
import io.qdrant.client.grpc.Collections.PayloadSchemaType;
import io.qdrant.client.grpc.Collections.QuantizationConfig;
import io.qdrant.client.grpc.Collections.QuantizationType;
import io.qdrant.client.grpc.Collections.ScalarQuantization;
import io.qdrant.client.grpc.Collections.VectorParams;
import io.qdrant.client.grpc.Collections.VectorsConfig;
import io.qdrant.client.grpc.Common.Filter;
import io.qdrant.client.grpc.Common.PointId;
import io.qdrant.client.grpc.Points.FacetCounts;
import io.qdrant.client.grpc.Points.FacetHit;
import io.qdrant.client.grpc.Points.RetrievedPoint;
import io.qdrant.client.grpc.Points.ScrollPoints;
import java.util.Collection;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import net.blantz.rag.CollectionCheck;
import net.blantz.rag.RagContract;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

/**
 * The Qdrant side of ingestion: upserts chunks under caller-chosen (deterministic) ids, deletes a
 * document's chunks by its staging-relative path (or a whole source's), and lists the stored
 * sources. Points are written through LangChain4j's {@link QdrantEmbeddingStore}, so the payload
 * layout ({@code text_segment} plus flattened metadata) stays what Ai-router's retriever reads; the
 * keys and collection settings are defined once in rag-common's {@link RagContract}.
 *
 * <p>Delete-by-path, delete-by-source and the source facet work on payload fields, which is only
 * cheap with a keyword index; {@link #ensureCollection} creates the collection (if missing) and
 * those indexes.
 */
@Component
public class ChunkStore {

  private static final Logger log = LoggerFactory.getLogger(ChunkStore.class);

  /** More sources than staging will ever hold; a facet returns at most this many values. */
  private static final int MAX_SOURCES = 10_000;

  private final QdrantClient client;
  private final QdrantEmbeddingStore store;
  private final String collection;

  /**
   * Creates the store and its gRPC client.
   *
   * @param host Qdrant gRPC host, bound from {@code qdrant.host}
   * @param port Qdrant gRPC port, bound from {@code qdrant.port}
   * @param collection target Qdrant collection name, bound from {@code qdrant.collection}
   * @param apiKey optional Qdrant API key, bound from {@code qdrant.api-key}; blank disables
   *     API-key auth
   */
  @Autowired
  public ChunkStore(
      @Value("${qdrant.host}") String host,
      @Value("${qdrant.port}") int port,
      @Value("${qdrant.collection}") String collection,
      @Value("${qdrant.api-key:}") String apiKey) {
    QdrantGrpcClient.Builder grpcBuilder = QdrantGrpcClient.newBuilder(host, port, false, false);
    if (apiKey != null && !apiKey.isBlank()) {
      grpcBuilder.withApiKey(apiKey);
    }
    this.client = new QdrantClient(grpcBuilder.build());
    this.store = QdrantEmbeddingStore.builder().client(client).collectionName(collection).build();
    this.collection = collection;
  }

  /**
   * Creates the store from already-built collaborators. Used by tests, which substitute a mocked
   * client and embedding store.
   */
  ChunkStore(QdrantClient client, QdrantEmbeddingStore store, String collection) {
    this.client = client;
    this.store = store;
    this.collection = collection;
  }

  /**
   * Creates the collection if it does not exist, then makes sure the keyword indexes used for
   * delete-by-path and per-source deletes and filtering exist (creating an existing index is a
   * no-op). New collections keep full vectors on disk and an int8 copy in RAM, so search stays
   * memory-resident even when the float vectors outgrow the host's RAM. An existing collection
   * whose vector settings do not match the embedding model is logged as an ERROR (ingests still
   * run, but Ai-router's searches would return noise).
   *
   * @param dimension vector size of the embedding model
   * @throws Exception if Qdrant is unreachable or rejects the request
   */
  public void ensureCollection(int dimension) throws Exception {
    if (client.collectionExistsAsync(collection).get()) {
      String problem =
          CollectionCheck.mismatch(client.getCollectionInfoAsync(collection).get(), dimension);
      if (problem != null) {
        log.error(
            "ChunkStore: collection '{}' does not match the embedding model -- {}",
            collection,
            problem);
      }
    } else {
      log.info("ChunkStore: creating collection '{}' ({} dims)", collection, dimension);
      client
          .createCollectionAsync(
              CreateCollection.newBuilder()
                  .setCollectionName(collection)
                  .setVectorsConfig(
                      VectorsConfig.newBuilder()
                          .setParams(
                              VectorParams.newBuilder()
                                  .setSize(dimension)
                                  .setDistance(RagContract.DISTANCE)
                                  .setOnDisk(true)))
                  .setQuantizationConfig(
                      QuantizationConfig.newBuilder()
                          .setScalar(
                              ScalarQuantization.newBuilder()
                                  .setType(QuantizationType.Int8)
                                  .setQuantile(0.99f)
                                  .setAlwaysRam(true)))
                  .setOptimizersConfig(OptimizersConfigDiff.newBuilder().setDefaultSegmentNumber(4))
                  .setOnDiskPayload(true)
                  .build())
          .get();
    }
    for (String field : RagContract.KEYWORD_INDEXED) {
      client
          .createPayloadIndexAsync(
              collection, field, PayloadSchemaType.Keyword, null, true, null, null)
          .get();
    }
    for (String field : RagContract.DATETIME_INDEXED) {
      client
          .createPayloadIndexAsync(
              collection, field, PayloadSchemaType.Datetime, null, true, null, null)
          .get();
    }
  }

  /**
   * Upserts chunks under the given ids, replacing any points that already have them.
   *
   * @param ids point ids (UUID strings), one per chunk
   * @param embeddings chunk embeddings
   * @param segments chunk texts and metadata
   */
  public void upsert(List<String> ids, List<Embedding> embeddings, List<TextSegment> segments) {
    store.addAll(ids, embeddings, segments);
  }

  /**
   * Deletes every point whose {@code path} payload equals {@code path}.
   *
   * @param path staging-relative path of the document
   * @throws Exception if the delete fails
   */
  public void deleteByPath(String path) throws Exception {
    client
        .deleteAsync(collection, Filter.newBuilder().addMust(matchKeyword(PATH, path)).build())
        .get();
  }

  /**
   * Deletes the points of {@code path} that are not in {@code keepIds}: the previous version of a
   * document, once its new version is fully written.
   *
   * @param path staging-relative path of the document
   * @param keepIds point ids of the version just written (UUID strings)
   * @throws Exception if the delete fails
   */
  public void deleteByPathExcept(String path, Collection<String> keepIds) throws Exception {
    Filter.Builder filter = Filter.newBuilder().addMust(matchKeyword(PATH, path));
    if (!keepIds.isEmpty()) filter.addMustNot(ConditionFactory.hasId(pointIds(keepIds)));
    client.deleteAsync(collection, filter.build()).get();
  }

  /**
   * Deletes the given points (a partly written new version, after a failed ingest).
   *
   * @param ids point ids (UUID strings)
   * @throws Exception if the delete fails
   */
  public void deleteIds(Collection<String> ids) throws Exception {
    if (!ids.isEmpty()) client.deleteAsync(collection, pointIds(ids)).get();
  }

  private static List<PointId> pointIds(Collection<String> ids) {
    return ids.stream().map(id -> PointIdFactory.id(UUID.fromString(id))).toList();
  }

  /**
   * Returns every {@code source} value stored in the collection (a facet over the keyword index, so
   * it costs no scan).
   *
   * @return the distinct sources
   * @throws Exception if the facet request fails
   */
  public Set<String> storedSources() throws Exception {
    List<FacetHit> hits =
        client
            .facetAsync(
                FacetCounts.newBuilder()
                    .setCollectionName(collection)
                    .setKey(SOURCE)
                    .setLimit(MAX_SOURCES)
                    .setExact(true)
                    .build())
            .get();
    Set<String> sources = new HashSet<>();
    for (FacetHit hit : hits) sources.add(hit.getValue().getStringValue());
    return sources;
  }

  /**
   * Returns the text of a document's first chunk ({@code chunk_index} 0), what its summary and
   * keywords are written from.
   *
   * @param path staging-relative path of the document
   * @return the text, or empty when the document has no such chunk (gone, or re-ingested)
   * @throws Exception if the scroll fails
   */
  public Optional<String> firstChunk(String path) throws Exception {
    List<RetrievedPoint> points =
        client
            .scrollAsync(
                ScrollPoints.newBuilder()
                    .setCollectionName(collection)
                    .setFilter(
                        Filter.newBuilder()
                            .addMust(matchKeyword(PATH, path))
                            .addMust(ConditionFactory.match(RagContract.CHUNK_INDEX, 0L))
                            .build())
                    .setLimit(1)
                    .setWithPayload(WithPayloadSelectorFactory.enable(true))
                    .build())
            .get()
            .getResultList();
    if (points.isEmpty()) return Optional.empty();
    io.qdrant.client.grpc.JsonWithInt.Value text =
        points.get(0).getPayloadMap().get(RagContract.TEXT_SEGMENT);
    return text == null ? Optional.empty() : Optional.of(text.getStringValue());
  }

  /**
   * Adds payload fields to every chunk of a document, leaving its other fields as they are.
   *
   * @param path staging-relative path of the document
   * @param fields the fields to set (string values)
   * @throws Exception if the update fails
   */
  public void setFields(String path, Map<String, String> fields) throws Exception {
    if (fields.isEmpty()) return;
    Map<String, io.qdrant.client.grpc.JsonWithInt.Value> payload = new HashMap<>();
    fields.forEach((k, v) -> payload.put(k, ValueFactory.value(v)));
    client
        .setPayloadAsync(
            collection,
            payload,
            Filter.newBuilder().addMust(matchKeyword(PATH, path)).build(),
            true,
            null,
            null)
        .get();
  }

  /**
   * Deletes every point whose {@code source} payload equals {@code source}: a whole source folder
   * that was deleted from staging.
   *
   * @param source top-level staging folder name
   * @throws Exception if the delete fails
   */
  public void deleteBySource(String source) throws Exception {
    client
        .deleteAsync(collection, Filter.newBuilder().addMust(matchKeyword(SOURCE, source)).build())
        .get();
  }
}
