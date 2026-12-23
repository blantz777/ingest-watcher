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
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.timeout;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Set;
import net.blantz.ingest.service.IngestionService;
import net.blantz.ingest.store.ChunkStore;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.springframework.test.util.ReflectionTestUtils;

class StagingReconcilerTest {

  @TempDir Path tmp;

  private final IngestionService ingestion = mock(IngestionService.class);
  private final ChunkStore store = mock(ChunkStore.class);

  private StagingReconciler reconciler(Path staging, long minutes) {
    return new StagingReconciler(ingestion, store, staging.toString(), minutes);
  }

  private static Path write(Path file, String text) throws Exception {
    Files.createDirectories(file.getParent());
    return Files.writeString(file, text);
  }

  @Test
  void deletedFilesAreRemovedAndFailedOnesRetried() throws Exception {
    Path root = tmp.toRealPath();
    Path npr = root.resolve("npr");
    write(npr.resolve("kept.html"), "x");
    write(npr.resolve("kept.html.sha256"), "c h");
    // Deleted, with both sidecars: handled once.
    write(npr.resolve("gone.html.sha256"), "c h");
    write(npr.resolve("gone.html.failed"), "c h 1");
    write(npr.resolve("sub/bad.pdf"), "x");
    write(npr.resolve("sub/bad.pdf.failed"), "c h 1");
    // Never looked at.
    write(npr.resolve("hts-cache/old.html.sha256"), "c h");
    when(ingestion.removeDeleted(npr.resolve("gone.html")))
        .thenAnswer(
            inv -> {
              Files.delete(npr.resolve("gone.html.sha256"));
              Files.delete(npr.resolve("gone.html.failed"));
              return true;
            });

    StagingReconciler.Result result = reconciler(root, 60).reconcile();

    assertThat(result).isEqualTo(new StagingReconciler.Result(1, 1, 0));
    verify(ingestion).removeDeleted(npr.resolve("gone.html"));
    verify(ingestion).ingest(npr.resolve("sub/bad.pdf"), "retry");
    verify(ingestion, never()).ingest(npr.resolve("kept.html"), "retry");
    verify(ingestion, never()).removeDeleted(npr.resolve("hts-cache/old.html"));
  }

  @Test
  void aRemovalThatFailsIsNotCounted() throws Exception {
    Path root = tmp.toRealPath();
    write(root.resolve("npr/gone.html.sha256"), "c h");

    assertThat(reconciler(root, 60).reconcile()).isEqualTo(new StagingReconciler.Result(0, 0, 0));
    verify(ingestion).removeDeleted(root.resolve("npr/gone.html"));
  }

  @Test
  void aMissingStagingDirIsSkipped() throws Exception {
    assertThat(reconciler(tmp.resolve("absent"), 60).reconcile())
        .isEqualTo(new StagingReconciler.Result(0, 0, 0));
  }

  @Test
  void startRunsAPassAtOnceAndAFailureDoesNotEscape() throws Exception {
    Path root = tmp.toRealPath();
    write(root.resolve("npr/bad.pdf"), "x");
    write(root.resolve("npr/bad.pdf.failed"), "c h 1");
    doThrow(new IllegalStateException("boom")).when(ingestion).ingest(any(), anyString());
    StagingReconciler r = reconciler(root, 60);

    r.start();
    try {
      verify(ingestion, timeout(10_000)).ingest(root.resolve("npr/bad.pdf"), "retry");
    } finally {
      r.stop();
    }
  }

  @Test
  void aZeroIntervalTurnsItOff() {
    StagingReconciler r = reconciler(tmp, 0);

    r.start();
    r.stop();

    assertThat(ReflectionTestUtils.getField(r, "scheduler")).isNull();
  }

  @Test
  void anUnreadableFileIsPassedOver() throws Exception {
    Path root = tmp.toRealPath();
    // A symlink loop can't be read as a file; the walk carries on.
    Files.createDirectories(root.resolve("npr"));
    Files.createSymbolicLink(root.resolve("npr/loop"), root.resolve("npr/loop"));
    write(root.resolve("npr/gone.txt.sha256"), "c h");

    reconciler(root, 60).reconcile();

    verify(ingestion).removeDeleted(root.resolve("npr/gone.txt"));
  }

  @Test
  void aDeletedSourceFolderLosesItsPointsOnTheSecondPassItIsStillGone() throws Exception {
    Path root = tmp.toRealPath();
    Files.createDirectories(root.resolve("npr"));
    when(store.storedSources()).thenReturn(Set.of("npr", "bbc", "root"));
    StagingReconciler r = reconciler(root, 60);

    assertThat(r.reconcile().removedSources()).isZero();
    verify(store, never()).deleteBySource(anyString());

    assertThat(r.reconcile().removedSources()).isEqualTo(1);
    verify(store).deleteBySource("bbc");
    verify(store, never()).deleteBySource("npr");
    verify(store, never()).deleteBySource("root");
  }

  @Test
  void aSourceFolderThatComesBackIsKept() throws Exception {
    Path root = tmp.toRealPath();
    Files.createDirectories(root.resolve("npr"));
    when(store.storedSources()).thenReturn(Set.of("npr", "bbc"));
    StagingReconciler r = reconciler(root, 60);
    r.reconcile();

    Files.createDirectories(root.resolve("bbc"));
    r.reconcile();
    r.reconcile();

    verify(store, never()).deleteBySource(anyString());
  }

  @Test
  void anEmptyStagingRootRemovesNoSource() throws Exception {
    Path root = tmp.toRealPath();
    write(root.resolve("top.txt"), "x");
    when(store.storedSources()).thenReturn(Set.of("npr"));
    StagingReconciler r = reconciler(root, 60);

    r.reconcile();
    r.reconcile();

    verify(store, never()).storedSources();
    verify(store, never()).deleteBySource(anyString());
  }

  @Test
  void aQdrantFailureLeavesTheSourceForTheNextPass() throws Exception {
    Path root = tmp.toRealPath();
    Files.createDirectories(root.resolve("npr"));
    when(store.storedSources())
        .thenThrow(new IllegalStateException("down"))
        .thenReturn(Set.of("npr", "bbc"));
    doThrow(new IllegalStateException("down")).doNothing().when(store).deleteBySource("bbc");
    StagingReconciler r = reconciler(root, 60);

    assertThat(r.reconcile().removedSources()).isZero(); // listing failed
    assertThat(r.reconcile().removedSources()).isZero(); // first sighting
    assertThat(r.reconcile().removedSources()).isZero(); // delete failed
    assertThat(r.reconcile().removedSources()).isEqualTo(1); // retried

    verify(store, times(2)).deleteBySource("bbc");
  }
}
