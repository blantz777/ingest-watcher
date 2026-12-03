package com.lantz.ingest.watcher;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import ch.qos.logback.classic.Level;
import com.lantz.ingest.LogCapture;
import com.lantz.ingest.service.IngestionService;
import com.lantz.ingest.store.ChunkStore;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Set;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.springframework.test.util.ReflectionTestUtils;

class StagingReconcilerEdgeTest {

  @TempDir Path tmp;

  private final IngestionService ingestion = mock(IngestionService.class);
  private final ChunkStore store = mock(ChunkStore.class);

  private StagingReconciler reconciler(Path staging, long minutes) {
    return new StagingReconciler(ingestion, store, staging.toString(), minutes);
  }

  @Test
  void passesRunOnADaemonThreadAndStopEndsThem() throws Exception {
    when(store.storedSources()).thenReturn(Set.of());
    StagingReconciler r = reconciler(tmp, 60);
    r.start();
    ScheduledExecutorService scheduler =
        (ScheduledExecutorService) ReflectionTestUtils.getField(r, "scheduler");
    assertThat(scheduler).isNotNull();
    Thread t = scheduler.submit(Thread::currentThread).get(5, TimeUnit.SECONDS);
    assertThat(t.isDaemon()).isTrue();
    assertThat(t.getName()).isEqualTo("ingest-reconciler");

    r.stop();
    assertThat(scheduler.isShutdown()).isTrue();
  }

  @Test
  void aPassIsLoggedOnlyWhenItRemovedOrRetriedSomething() throws Exception {
    Path root = tmp.toRealPath();
    Path npr = Files.createDirectories(root.resolve("npr"));
    when(store.storedSources()).thenReturn(Set.of("npr"));
    StagingReconciler r = reconciler(root, 60);

    try (LogCapture logs = LogCapture.of(StagingReconciler.class)) {
      assertThat(r.reconcile()).isEqualTo(new StagingReconciler.Result(0, 0, 0));
      assertThat(logs.messages()).isEmpty();
    }

    Path gone = npr.resolve("gone.txt");
    Files.writeString(npr.resolve("gone.txt.sha256"), "c h");
    when(ingestion.removeDeleted(gone))
        .thenAnswer(
            inv -> {
              Files.delete(npr.resolve("gone.txt.sha256"));
              return true;
            });
    try (LogCapture logs = LogCapture.of(StagingReconciler.class)) {
      assertThat(r.reconcile()).isEqualTo(new StagingReconciler.Result(1, 0, 0));
      assertThat(logs.messages(Level.INFO))
          .containsExactly("StagingReconciler: removed 1 deleted files, rechecked 0 failed ones");
    }

    Files.writeString(npr.resolve("bad.txt"), "x");
    Files.writeString(npr.resolve("bad.txt.failed"), "c h 1");
    try (LogCapture logs = LogCapture.of(StagingReconciler.class)) {
      assertThat(r.reconcile()).isEqualTo(new StagingReconciler.Result(0, 1, 0));
      assertThat(logs.messages(Level.INFO))
          .containsExactly("StagingReconciler: removed 0 deleted files, rechecked 1 failed ones");
    }
  }
}
