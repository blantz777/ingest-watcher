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

import static io.qdrant.client.ConditionFactory.matchKeyword;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;
import static org.mockito.Mockito.withSettings;

import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import io.qdrant.client.QdrantClient;
import io.qdrant.client.QdrantGrpcClient;
import io.qdrant.client.WithPayloadSelectorFactory;
import io.qdrant.client.grpc.Common.Filter;
import io.qdrant.client.grpc.JsonWithInt.Value;
import io.qdrant.client.grpc.Points.RetrievedPoint;
import io.qdrant.client.grpc.Points.ScrollPoints;
import java.io.InputStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.Set;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.stream.Collectors;
import java.util.stream.Stream;
import net.blantz.ingest.afm.DocumentAnnotator;
import net.blantz.ingest.afm.DocumentAnnotator.Annotation;
import net.blantz.ingest.hash.ChangeDetector;
import net.blantz.ingest.parser.DocumentParser;
import net.blantz.ingest.status.IngestActivityTracker;
import net.blantz.ingest.status.IngestStatusService;
import net.blantz.ingest.store.ChunkStore;
import net.blantz.ingest.watcher.StagingScanner;
import net.blantz.rag.RagContract;
import net.blantz.rag.RagModels;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;

/**
 * Fills a new collection from a copy of the staging tree, chunking every file again
 * (ingest-watcher#8: the chunks of non-HTML files were cut at each Tika read). Not a test: a
 * one-off tool, run only when {@code RECHUNK_STAGING} is set. It runs the real {@link
 * IngestionService} and {@link StagingScanner} over the copy, so ids, payloads and skipped files
 * are what the service itself would write, on a faster machine than mini3 and without touching the
 * live collection or mini3's sidecars.
 *
 * <pre>
 * rsync -a --delete --exclude='*.sha256' --exclude='*.failed' mini3:ingest/staging/ /copy/staging/
 * cd ~/git/ai/cluster-build
 * RECHUNK_STAGING=/copy/staging RECHUNK_FROM=documents_v3 RECHUNK_TO=documents_v4 \
 *   ./gradlew :ingest-watcher:test --rerun --tests '*StagingRechunkLiveTest' --info
 * </pre>
 *
 * <p>Each document's summary and keywords are read from {@code RECHUNK_FROM} by path instead of
 * asking Apple's model again. Sidecars are written in the copy, tagged with {@code RECHUNK_TO}, so
 * a second run after another rsync does only what changed (the catch-up run), and a sidecar whose
 * file the rsync deleted has its document removed from the target. {@code RECHUNK_SOURCES} (comma
 * separated) limits a run to some sources; {@code RECHUNK_THREADS} (6) sets how many files are
 * ingested at once.
 *
 * <p>Afterwards ingest-watcher takes over with {@code qdrant.collection=<RECHUNK_TO>} and {@code
 * ingest.carried-over-collections=<RECHUNK_FROM>}, so mini3's sidecars still mean "ingested"; one
 * more rsync and run after that switch picks up what changed on mini3 just before it.
 */
@EnabledIfEnvironmentVariable(named = "RECHUNK_STAGING", matches = ".+")
class StagingRechunkLiveTest {

  private static final Pattern PLACEHOLDER = Pattern.compile("\\$\\{[^:}]+:([^}]*)}");

  /** The staging-relative path of the file the current thread is ingesting. */
  private static final ThreadLocal<String> CURRENT = new ThreadLocal<>();

  @Test
  void rechunk() throws Exception {
    Path staging = Path.of(System.getenv("RECHUNK_STAGING")).toRealPath();
    String from = required("RECHUNK_FROM");
    String to = required("RECHUNK_TO");
    if (to.equals(from))
      throw new IllegalArgumentException("RECHUNK_TO must be another collection");
    int threads = Integer.parseInt(System.getenv().getOrDefault("RECHUNK_THREADS", "6"));
    Properties props = new Properties();
    try (InputStream in = getClass().getResourceAsStream("/application.properties")) {
      props.load(in);
    }
    String host = setting(props, "qdrant.host");
    int port = Integer.parseInt(setting(props, "qdrant.port"));
    // The key lives outside git, in the secrets folder the service imports.
    Path keyFile = Path.of(System.getProperty("user.home"), ".config/ai-secrets/qdrant.api-key");
    String apiKey = Files.exists(keyFile) ? Files.readString(keyFile).strip() : "";
    QdrantGrpcClient.Builder grpc = QdrantGrpcClient.newBuilder(host, port, false, false);
    if (!apiKey.isBlank()) grpc.withApiKey(apiKey);
    QdrantClient client = new QdrantClient(grpc.build());
    Set<String> unannotated =
        Arrays.stream(setting(props, "ingest.afm.excluded-sources").split(","))
            .map(String::strip)
            .collect(Collectors.toSet());

    ChunkStore target = new ChunkStore(host, port, to, apiKey);
    target.ensureCollection(RagContract.DIMENSION);
    SimpleMeterRegistry registry = new SimpleMeterRegistry();
    IngestionService service =
        new IngestionService(
            new DocumentParser(120),
            new ChangeDetector(to, List.of()),
            new IngestActivityTracker(),
            registry,
            RagModels.embeddingModel(),
            target,
            carriedOver(client, from, unannotated),
            staging,
            3);

    // The scanner walks and filters as in the service; its ingests are handed to the pool.
    ExecutorService pool = Executors.newFixedThreadPool(threads);
    Semaphore queued = new Semaphore(threads * 4);
    AtomicLong handed = new AtomicLong();
    long started = System.nanoTime();
    IngestionService queueing = mock(IngestionService.class, withSettings().stubOnly());
    doAnswer(
            inv -> {
              Path file = inv.getArgument(0);
              queued.acquire();
              pool.execute(
                  () -> {
                    try {
                      CURRENT.set(staging.relativize(file).toString().replace('\\', '/'));
                      service.ingest(file, "manual");
                    } finally {
                      CURRENT.remove();
                      queued.release();
                    }
                  });
              long n = handed.incrementAndGet();
              if (n % 5000 == 0) {
                log(
                    "%d files handed over, %.0f ingested, %.0f unchanged or too short, %.0f chunks,"
                        + " %.0f errors, %.0f s",
                    n,
                    registry.counter("ingest.files.ingested").count(),
                    registry.counter("ingest.files.skipped").count(),
                    registry.counter("ingest.segments.upserted").count(),
                    registry.counter("ingest.errors").count(),
                    (System.nanoTime() - started) / 1e9);
              }
              return null;
            })
        .when(queueing)
        .ingest(any(Path.class), anyString());
    StagingScanner scanner =
        new StagingScanner(
            queueing,
            mock(IngestStatusService.class, withSettings().stubOnly()),
            staging.toString(),
            "",
            0,
            20_971_520L);

    for (String source : sources(staging)) {
      int files = scanner.runSource(source);
      log("source %s: %d files", source, files);
    }
    pool.shutdown();
    if (!pool.awaitTermination(7, TimeUnit.DAYS)) throw new IllegalStateException("not finished");

    // A sidecar whose file is gone: the rsync deleted it, so the document goes from the target.
    long removed = 0;
    try (Stream<Path> walk = Files.walk(staging)) {
      for (Path sidecar : (Iterable<Path>) walk.filter(Files::isRegularFile)::iterator) {
        Path file = ChangeDetector.stagedFileOf(sidecar);
        if (file != null && !Files.exists(file) && service.removeDeleted(file)) removed++;
      }
    }
    log(
        "done: %d files handed over, %.0f ingested, %.0f unchanged or too short, %.0f chunks,"
            + " %.0f errors, %d deleted documents removed, %.0f s",
        handed.get(),
        registry.counter("ingest.files.ingested").count(),
        registry.counter("ingest.files.skipped").count(),
        registry.counter("ingest.segments.upserted").count(),
        registry.counter("ingest.errors").count(),
        removed,
        (System.nanoTime() - started) / 1e9);
  }

  /** An annotator that copies a document's summary and keywords from {@code from}, by path. */
  private static DocumentAnnotator carriedOver(
      QdrantClient client, String from, Set<String> unannotated) {
    DocumentAnnotator annotator = mock(DocumentAnnotator.class, withSettings().stubOnly());
    when(annotator.annotate(anyString(), anyString()))
        .thenAnswer(
            inv -> {
              String source = inv.getArgument(0);
              String path = CURRENT.get();
              if (unannotated.contains(source) || path == null) return Annotation.NONE;
              List<RetrievedPoint> points =
                  client
                      .scrollAsync(
                          ScrollPoints.newBuilder()
                              .setCollectionName(from)
                              .setFilter(
                                  Filter.newBuilder()
                                      .addMust(matchKeyword(RagContract.PATH, path))
                                      .build())
                              .setLimit(1)
                              .setWithPayload(
                                  WithPayloadSelectorFactory.include(
                                      List.of(RagContract.SUMMARY, RagContract.KEYWORDS)))
                              .build())
                      .get()
                      .getResultList();
              if (points.isEmpty()) return Annotation.NONE;
              Map<String, Value> payload = points.get(0).getPayloadMap();
              return new Annotation(
                  text(payload, RagContract.SUMMARY), text(payload, RagContract.KEYWORDS), false);
            });
    return annotator;
  }

  private static String text(Map<String, Value> payload, String key) {
    Value v = payload.get(key);
    return v == null || v.getStringValue().isBlank() ? null : v.getStringValue();
  }

  /** The sources to run: {@code RECHUNK_SOURCES}, or every folder of the copy. */
  private static List<String> sources(Path staging) throws Exception {
    String only = System.getenv("RECHUNK_SOURCES");
    if (only != null && !only.isBlank()) {
      return Arrays.stream(only.split(",")).map(String::strip).toList();
    }
    try (Stream<Path> dirs = Files.list(staging)) {
      return dirs.filter(Files::isDirectory).map(d -> d.getFileName().toString()).sorted().toList();
    }
  }

  private static String required(String name) {
    String value = System.getenv(name);
    if (value == null || value.isBlank()) throw new IllegalArgumentException(name + " is not set");
    return value.strip();
  }

  /** A setting's value, its {@code ${name:default}} placeholder read as the default. */
  private static String setting(Properties props, String key) {
    String raw = props.getProperty(key, "").strip();
    Matcher m = PLACEHOLDER.matcher(raw);
    return m.matches() ? m.group(1) : raw;
  }

  private static void log(String format, Object... args) {
    System.out.printf("[rechunk] " + format + "%n", args);
  }
}
