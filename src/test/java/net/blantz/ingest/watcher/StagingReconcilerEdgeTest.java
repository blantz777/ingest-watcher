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
package net.blantz.ingest.watcher;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import ch.qos.logback.classic.Level;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Set;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import net.blantz.ingest.LogCapture;
import net.blantz.ingest.service.IngestionService;
import net.blantz.ingest.store.ChunkStore;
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

  @Test
  void aDeletedFileWithTwoSidecarsIsRemovedOnce() throws Exception {
    Path root = tmp.toRealPath();
    Path npr = Files.createDirectories(root.resolve("npr"));
    when(store.storedSources()).thenReturn(Set.of("npr"));
    Path gone = npr.resolve("gone.txt");
    Files.writeString(npr.resolve("gone.txt.sha256"), "c h");
    Files.writeString(npr.resolve("gone.txt.failed"), "c h 1");
    when(ingestion.removeDeleted(gone))
        .thenAnswer(
            inv -> {
              Files.delete(npr.resolve("gone.txt.sha256"));
              Files.delete(npr.resolve("gone.txt.failed"));
              return true;
            });

    assertThat(reconciler(root, 60).reconcile()).isEqualTo(new StagingReconciler.Result(1, 0, 0));

    verify(ingestion, times(1)).removeDeleted(gone);
  }
}
