package com.lantz.ingest.status;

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
}
