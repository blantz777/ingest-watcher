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

import dev.langchain4j.data.embedding.Embedding;
import dev.langchain4j.data.segment.TextSegment;
import dev.langchain4j.model.embedding.EmbeddingModel;
import io.qdrant.client.PointIdFactory;
import io.qdrant.client.QdrantClient;
import io.qdrant.client.QdrantGrpcClient;
import io.qdrant.client.VectorsFactory;
import io.qdrant.client.WithPayloadSelectorFactory;
import io.qdrant.client.WithVectorsSelectorFactory;
import io.qdrant.client.grpc.Common.PointId;
import io.qdrant.client.grpc.JsonWithInt.Value;
import io.qdrant.client.grpc.Points.PointStruct;
import io.qdrant.client.grpc.Points.RetrievedPoint;
import io.qdrant.client.grpc.Points.ScrollPoints;
import io.qdrant.client.grpc.Points.ScrollResponse;
import java.io.InputStream;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.Set;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import net.blantz.ingest.service.ChunkText;
import net.blantz.rag.RagContract;
import net.blantz.rag.RagModels;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;

/**
 * Re-embeds one collection's points into another with each chunk's document title before it ({@link
 * ChunkText}, cluster-build#18), keeping ids and payloads: no re-parse, no new summaries. Not a
 * test: a one-off tool, run only when {@code REEMBED_FROM} and {@code REEMBED_TO} are set.
 *
 * <pre>
 * cd ~/git/ai/cluster-build
 * REEMBED_FROM=documents_v2 REEMBED_TO=documents_v3 \
 *   ./gradlew :ingest-watcher:test --rerun --tests '*CollectionReembedLiveTest'
 * </pre>
 *
 * <p>It makes the target match the source and can run again (a stopped run resumes): a source point
 * whose id the target lacks is embedded and written, and a target point whose id the source lacks
 * is deleted. With {@code REEMBED_SINCE} (an instant), a path the target holds a point of with
 * {@code ingested_at} at or after it is left alone: ingest-watcher wrote that document to the
 * target itself after the switch, so it is newer than the source's. That is the catch-up run, once
 * ingest-watcher writes the target. Progress goes to stdout ({@code --info} shows it).
 */
@EnabledIfEnvironmentVariable(named = "REEMBED_FROM", matches = ".+")
class CollectionReembedLiveTest {

  private static final int PAGE = 1000;
  private static final int BATCH = 512;
  private static final Pattern PLACEHOLDER = Pattern.compile("\\$\\{[^:}]+:([^}]*)}");

  private QdrantClient client;
  private String from;
  private String to;

  @Test
  void reembed() throws Exception {
    from = System.getenv("REEMBED_FROM");
    to = System.getenv("REEMBED_TO");
    if (to == null || to.isBlank() || to.equals(from)) {
      throw new IllegalArgumentException("REEMBED_TO must name another collection");
    }
    String sinceText = System.getenv("REEMBED_SINCE");
    Instant since = sinceText == null || sinceText.isBlank() ? null : Instant.parse(sinceText);
    Properties props = new Properties();
    try (InputStream in = getClass().getResourceAsStream("/application.properties")) {
      props.load(in);
    }
    String host = setting(props, "qdrant.host");
    int port = Integer.parseInt(setting(props, "qdrant.port"));
    // The key lives outside git, in the secrets folder the service imports.
    java.nio.file.Path keyFile =
        java.nio.file.Path.of(System.getProperty("user.home"), ".config/ai-secrets/qdrant.api-key");
    String apiKey =
        java.nio.file.Files.exists(keyFile) ? java.nio.file.Files.readString(keyFile).strip() : "";
    QdrantGrpcClient.Builder grpc = QdrantGrpcClient.newBuilder(host, port, false, false);
    if (!apiKey.isBlank()) grpc.withApiKey(apiKey);
    client = new QdrantClient(grpc.build());
    ChunkStore source = new ChunkStore(host, port, from, apiKey);
    new ChunkStore(host, port, to, apiKey).ensureCollection(RagContract.DIMENSION);
    EmbeddingModel model = RagModels.embeddingModel();
    long started = System.nanoTime();

    Map<String, Set<String>> sourceIds = ids(from, null, null);
    Set<String> owned = new HashSet<>();
    Map<String, Set<String>> targetIds = ids(to, since, owned);
    Set<String> inTarget = new HashSet<>();
    targetIds.values().forEach(inTarget::addAll);
    log(
        "source %s: %d points in %d documents; target %s: %d points in %d documents, %d newer"
            + " than the source",
        from,
        count(sourceIds),
        sourceIds.size(),
        to,
        inTarget.size(),
        targetIds.size(),
        owned.size());

    Map<String, String> titles = new HashMap<>();
    List<RetrievedPoint> batch = new ArrayList<>();
    long written = 0;
    PointId offset = null;
    do {
      ScrollResponse page = scroll(from, offset, WithPayloadSelectorFactory.enable(true));
      for (RetrievedPoint p : page.getResultList()) {
        String path = string(p, RagContract.PATH);
        if (owned.contains(path) || inTarget.contains(p.getId().getUuid())) continue;
        batch.add(p);
        if (batch.size() >= BATCH) {
          written += write(batch, titles, source, model);
          log("%d written, %.0f s", written, (System.nanoTime() - started) / 1e9);
        }
      }
      offset = page.hasNextPageOffset() ? page.getNextPageOffset() : null;
    } while (offset != null);
    written += write(batch, titles, source, model);

    List<PointId> stale = new ArrayList<>();
    for (Map.Entry<String, Set<String>> e : targetIds.entrySet()) {
      if (owned.contains(e.getKey())) continue;
      Set<String> keep = sourceIds.getOrDefault(e.getKey(), Set.of());
      for (String id : e.getValue()) {
        if (!keep.contains(id)) stale.add(PointIdFactory.id(java.util.UUID.fromString(id)));
      }
    }
    for (int i = 0; i < stale.size(); i += BATCH) {
      client.deleteAsync(to, stale.subList(i, Math.min(stale.size(), i + BATCH))).get();
    }
    log(
        "done: %d written, %d deleted, %.0f s",
        written, stale.size(), (System.nanoTime() - started) / 1e9);
  }

  /** Embeds and writes a batch (then empties it); returns how many points it wrote. */
  private int write(
      List<RetrievedPoint> batch, Map<String, String> titles, ChunkStore source, EmbeddingModel m)
      throws Exception {
    if (batch.isEmpty()) return 0;
    List<TextSegment> texts = new ArrayList<>();
    for (RetrievedPoint p : batch) {
      String path = string(p, RagContract.PATH);
      String text = string(p, RagContract.TEXT_SEGMENT);
      String title = titles.get(path);
      if (title == null) {
        long index =
            p.getPayloadMap().containsKey(RagContract.CHUNK_INDEX)
                ? p.getPayloadMap().get(RagContract.CHUNK_INDEX).getIntegerValue()
                : -1;
        String first = index == 0 ? text : source.firstChunk(path).orElse("");
        title = ChunkText.title(path, first);
        titles.put(path, title);
      }
      texts.add(TextSegment.from(ChunkText.embedded(title, text)));
    }
    List<Embedding> vectors = m.embedAll(texts).content();
    List<PointStruct> points = new ArrayList<>();
    for (int i = 0; i < batch.size(); i++) {
      RetrievedPoint p = batch.get(i);
      points.add(
          PointStruct.newBuilder()
              .setId(p.getId())
              .setVectors(VectorsFactory.vectors(vectors.get(i).vector()))
              .putAllPayload(p.getPayloadMap())
              .build());
    }
    client.upsertAsync(to, points).get();
    int n = batch.size();
    batch.clear();
    return n;
  }

  /**
   * Every point id of a collection by path. With {@code since}, the paths with a point ingested at
   * or after it go into {@code owned}.
   */
  private Map<String, Set<String>> ids(String collection, Instant since, Set<String> owned)
      throws Exception {
    Map<String, Set<String>> out = new HashMap<>();
    PointId offset = null;
    do {
      ScrollResponse page =
          scroll(
              collection,
              offset,
              WithPayloadSelectorFactory.include(
                  List.of(RagContract.PATH, RagContract.INGESTED_AT)));
      for (RetrievedPoint p : page.getResultList()) {
        String path = string(p, RagContract.PATH);
        out.computeIfAbsent(path, k -> new HashSet<>()).add(p.getId().getUuid());
        String at = string(p, RagContract.INGESTED_AT);
        if (since != null && !at.isEmpty() && !Instant.parse(at).isBefore(since)) owned.add(path);
      }
      offset = page.hasNextPageOffset() ? page.getNextPageOffset() : null;
    } while (offset != null);
    return out;
  }

  private ScrollResponse scroll(
      String collection, PointId offset, io.qdrant.client.grpc.Points.WithPayloadSelector payload)
      throws Exception {
    ScrollPoints.Builder b =
        ScrollPoints.newBuilder()
            .setCollectionName(collection)
            .setLimit(PAGE)
            .setWithPayload(payload)
            .setWithVectors(WithVectorsSelectorFactory.enable(false));
    if (offset != null) b.setOffset(offset);
    return client.scrollAsync(b.build()).get();
  }

  private static String string(RetrievedPoint p, String key) {
    Value v = p.getPayloadMap().get(key);
    return v == null ? "" : v.getStringValue();
  }

  private static long count(Map<String, Set<String>> ids) {
    return ids.values().stream().mapToLong(Set::size).sum();
  }

  /** A setting's value, its {@code ${name:default}} placeholder read as the default. */
  private static String setting(Properties props, String key) {
    String raw = props.getProperty(key, "").strip();
    Matcher m = PLACEHOLDER.matcher(raw);
    return m.matches() ? m.group(1) : raw;
  }

  private static void log(String format, Object... args) {
    System.out.printf("[reembed] " + format + "%n", args);
  }
}
