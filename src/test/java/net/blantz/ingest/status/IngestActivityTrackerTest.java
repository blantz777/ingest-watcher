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
package net.blantz.ingest.status;

import static org.assertj.core.api.Assertions.assertThat;

import org.junit.jupiter.api.Test;

class IngestActivityTrackerTest {

  private final IngestActivityTracker tracker = new IngestActivityTracker();

  @Test
  void finishingOneIngestDoesNotClearAnotherThatIsStillRunning() throws InterruptedException {
    tracker.started("/a", "src", "watcher");
    Thread.sleep(5);
    tracker.started("/b", "src", "sweep");

    tracker.finished("/b", "src", "sweep", java.time.Instant.now(), "ok", 1);

    assertThat(tracker.getActive()).isNotNull();
    assertThat(tracker.getActive().path()).isEqualTo("/a");

    tracker.finished("/a", "src", "watcher", java.time.Instant.now(), "ok", 1);
    assertThat(tracker.getActive()).isNull();
  }

  @Test
  void reportsTheMostRecentlyStartedIngest() throws InterruptedException {
    tracker.started("/a", "src", "startup");
    Thread.sleep(5);
    tracker.started("/b", "src", "watcher");
    assertThat(tracker.getActive().path()).isEqualTo("/b");
  }

  @Test
  void bothFetchLanesCanBeActiveAndFinishIndependently() throws InterruptedException {
    tracker.fetchStarted("wookieepedia");
    Thread.sleep(5);
    tracker.fetchStarted("npr");

    tracker.fetchFinished("npr", java.time.Instant.now(), "ok");
    assertThat(tracker.getActiveFetch().source()).isEqualTo("wookieepedia");

    tracker.fetchFinished("wookieepedia", java.time.Instant.now(), "ok");
    assertThat(tracker.getActiveFetch()).isNull();
    assertThat(tracker.getFetchLog()).hasSize(2);
  }

  @Test
  void skippedIngestsAreNotLogged() {
    tracker.started("/a", "src", "startup");
    tracker.finished("/a", "src", "startup", java.time.Instant.now(), "skipped", 0);
    assertThat(tracker.getLog()).isEmpty();
  }

  @Test
  void logsAreCappedNewestFirstAndSkippedIngestsAreNotLogged() {
    java.time.Instant t = java.time.Instant.now();
    for (int i = 0; i < 205; i++) {
      tracker.finished("/f" + i, "src", "sweep", t, "ok", i);
      tracker.fetchFinished("src" + i, t, "ok");
    }
    tracker.finished("/skipped", "src", "sweep", t, "skipped", 0);

    assertThat(tracker.getLog()).hasSize(200);
    assertThat(tracker.getLog().get(0).path()).isEqualTo("/f204");
    assertThat(tracker.getLog().get(199).path()).isEqualTo("/f5");
    assertThat(tracker.getFetchLog()).hasSize(200);
    assertThat(tracker.getFetchLog().get(0).source()).isEqualTo("src204");
  }
}
