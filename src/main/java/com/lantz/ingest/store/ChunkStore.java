package com.lantz.ingest.store;

import static com.lantz.rag.RagContract.PATH;
import static com.lantz.rag.RagContract.TEXT_HASH;
import static io.qdrant.client.ConditionFactory.matchKeyword;
import static io.qdrant.client.ConditionFactory.matchKeywords;

import com.lantz.rag.CollectionCheck;
import com.lantz.rag.RagContract;
import dev.langchain4j.data.embedding.Embedding;
import dev.langchain4j.data.segment.TextSegment;
import dev.langchain4j.store.embedding.qdrant.QdrantEmbeddingStore;
import io.qdrant.client.ConditionFactory;
import io.qdrant.client.PointIdFactory;
import io.qdrant.client.QdrantClient;
import io.qdrant.client.QdrantGrpcClient;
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
import io.qdrant.client.grpc.Points.RetrievedPoint;
import io.qdrant.client.grpc.Points.ScrollPoints;
import io.qdrant.client.grpc.Points.ScrollResponse;
import java.util.Collection;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.UUID;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

/**
 * The Qdrant side of ingestion: upserts chunks under caller-chosen (deterministic) ids, deletes a
 * document's chunks by its staging-relative path, and looks up which chunk texts are already
 * stored. Points are written through LangChain4j's {@link QdrantEmbeddingStore}, so the payload
 * layout ({@code text_segment} plus flattened metadata) stays what Ai-router's retriever reads; the
 * keys and collection settings are defined once in rag-common's {@link RagContract}.
 *
 * <p>Delete-by-path and the text-hash lookup filter on payload fields, which is only cheap with a
 * keyword index; {@link #ensureCollection} creates the collection (if missing) and those indexes.
 */
@Component
public class ChunkStore {

  private static final Logger log = LoggerFactory.getLogger(ChunkStore.class);

  private static final int SCROLL_PAGE = 256;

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
   * delete-by-path, text-hash dedupe and per-source filtering exist (creating an existing index is
   * a no-op). New collections keep full vectors on disk and an int8 copy in RAM, so search stays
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
   * Returns which of {@code hashes} are already stored for some document other than {@code path}.
   *
   * @param hashes chunk text hashes to look up
   * @param path the document being ingested; its own (about to be replaced) chunks are ignored
   * @return the subset of {@code hashes} found
   * @throws Exception if the scroll fails
   */
  public Set<String> existingTextHashes(Collection<String> hashes, String path) throws Exception {
    Set<String> found = new HashSet<>();
    if (hashes.isEmpty()) return found;
    Filter filter =
        Filter.newBuilder()
            .addMust(matchKeywords(TEXT_HASH, List.copyOf(hashes)))
            .addMustNot(matchKeyword(PATH, path))
            .build();
    ScrollPoints.Builder req =
        ScrollPoints.newBuilder()
            .setCollectionName(collection)
            .setFilter(filter)
            .setLimit(SCROLL_PAGE)
            .setWithPayload(WithPayloadSelectorFactory.include(List.of(TEXT_HASH)));
    while (true) {
      ScrollResponse resp = client.scrollAsync(req.build()).get();
      for (RetrievedPoint p : resp.getResultList()) {
        io.qdrant.client.grpc.JsonWithInt.Value v = p.getPayloadMap().get(TEXT_HASH);
        if (v != null) found.add(v.getStringValue());
      }
      if (!resp.hasNextPageOffset()) break;
      req.setOffset(resp.getNextPageOffset());
    }
    return found;
  }
}
