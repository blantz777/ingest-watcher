package com.lantz.ingest.feed;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.mock;

import ch.qos.logback.classic.Level;
import com.lantz.ingest.LogCapture;
import com.lantz.ingest.service.IngestionService;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class FeedSplitterEdgeTest {

  @TempDir Path staging;

  private static final Instant NOW = Instant.parse("2026-11-22T12:00:00Z");

  private final IngestionService ingestion = mock(IngestionService.class);
  private FeedSplitter splitter;
  private Path npr;

  @BeforeEach
  void setUp() throws Exception {
    splitter =
        new FeedSplitter(ingestion, staging, Duration.ofDays(90), Clock.fixed(NOW, ZoneOffset.UTC));
    npr = Files.createDirectories(staging.resolve("npr"));
  }

  private void feed(String items) throws Exception {
    Files.writeString(
        npr.resolve("feed.xml"),
        "<?xml version=\"1.0\"?><rss version=\"2.0\"><channel><title>NPR</title>"
            + items
            + "</channel></rss>");
  }

  @Test
  void onlyItemFilesArePruned() throws Exception {
    Path items = Files.createDirectories(npr.resolve("items"));
    Path notAnItem =
        Files.writeString(items.resolve("old.txt"), "# E\n\nPublished: 2026-08-01T00:00:00Z\n");
    feed("");

    assertThat(splitter.split("npr")).isEqualTo(new FeedSplitter.Result(0, 0));
    assertThat(notAnItem).exists();
  }

  @Test
  void aSourceWithoutAFeedLogsNothing() {
    try (LogCapture logs = LogCapture.of(FeedSplitter.class)) {
      assertThat(splitter.split("infoq-ai")).isEqualTo(new FeedSplitter.Result(0, 0));
      assertThat(logs.messages()).isEmpty();
    }
  }

  @Test
  void aSplitIsLoggedOnlyWhenItWroteOrPrunedSomething() throws Exception {
    feed("");
    try (LogCapture logs = LogCapture.of(FeedSplitter.class)) {
      assertThat(splitter.split("npr")).isEqualTo(new FeedSplitter.Result(0, 0));
      assertThat(logs.messages()).isEmpty();
    }

    feed("<item><guid>a</guid><title>A</title><description>A.</description></item>");
    try (LogCapture logs = LogCapture.of(FeedSplitter.class)) {
      assertThat(splitter.split("npr")).isEqualTo(new FeedSplitter.Result(1, 0));
      assertThat(logs.messages(Level.INFO))
          .containsExactly("FeedSplitter: 'npr': 1 new items, 0 pruned (older than 90 days)");
    }

    Files.writeString(
        npr.resolve("items").resolve("e.md"), "# E\n\nPublished: 2026-08-01T00:00:00Z\n");
    try (LogCapture logs = LogCapture.of(FeedSplitter.class)) {
      assertThat(splitter.split("npr")).isEqualTo(new FeedSplitter.Result(0, 1));
      assertThat(logs.messages(Level.INFO))
          .containsExactly("FeedSplitter: 'npr': 0 new items, 1 pruned (older than 90 days)");
    }
  }
}
