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
package net.blantz.ingest.feed;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;

import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.List;
import java.util.stream.Stream;
import net.blantz.ingest.service.IngestionService;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class FeedSplitterTest {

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

  private static String item(String guid, String title, String pubDate) {
    return "<item><guid>"
        + guid
        + "</guid><title>"
        + title
        + "</title><link>https://example.com/"
        + guid
        + "</link>"
        + (pubDate == null ? "" : "<pubDate>" + pubDate + "</pubDate>")
        + "<description>&lt;p&gt;"
        + title
        + " happened.&lt;/p&gt;</description></item>";
  }

  private void feed(String... items) throws Exception {
    Files.writeString(
        npr.resolve("feed.xml"),
        "<?xml version=\"1.0\"?><rss version=\"2.0\"><channel><title>NPR</title>"
            + String.join("", items)
            + "</channel></rss>");
  }

  private List<Path> itemFiles() throws Exception {
    try (Stream<Path> s = Files.list(npr.resolve("items"))) {
      return s.sorted().toList();
    }
  }

  @Test
  void eachRecentItemBecomesAFileOnceAndOldOnesAreLeftOut() throws Exception {
    feed(
        item("a", "Story A", "Sat, 21 Nov 2026 10:00:00 GMT"),
        item("b", "Story B", null),
        item("old", "Old story", "Mon, 01 Jun 2026 10:00:00 GMT"));

    assertThat(splitter.split("npr")).isEqualTo(new FeedSplitter.Result(2, 0));
    List<Path> files = itemFiles();
    assertThat(files).hasSize(2).allMatch(f -> f.getFileName().toString().endsWith(".md"));
    String all = Files.readString(files.get(0)) + Files.readString(files.get(1));
    assertThat(all)
        .contains("# Story A", "Published: 2026-11-21T10:00:00Z", "Story A happened.")
        .contains("# Story B", "Published: 2026-11-22T12:00:00Z")
        .doesNotContain("Old story");

    // The next fetch of the same window writes nothing.
    assertThat(splitter.split("npr")).isEqualTo(new FeedSplitter.Result(0, 0));
    verify(ingestion, never()).forget(any());
  }

  @Test
  void itemsPastTheRetentionArePrunedWithTheirPoints() throws Exception {
    Path items = Files.createDirectories(npr.resolve("items"));
    Path expired =
        Files.writeString(items.resolve("e.md"), "# E\n\nPublished: 2026-08-01T00:00:00Z\n");
    Path kept =
        Files.writeString(items.resolve("k.md"), "# K\n\nPublished: 2026-11-01T00:00:00Z\n");
    Path noHeader = Files.writeString(items.resolve("x.md"), "# X\n");
    Path other = Files.writeString(items.resolve("e.md.sha256"), "c h");
    feed();

    assertThat(splitter.split("npr")).isEqualTo(new FeedSplitter.Result(0, 1));

    assertThat(expired).doesNotExist();
    assertThat(kept).exists();
    assertThat(noHeader).exists();
    assertThat(other).exists();
    verify(ingestion).removeDeleted(expired);
  }

  @Test
  void theOldWholeFeedDocumentIsForgottenOnce() throws Exception {
    feed(item("a", "Story A", null));
    Files.writeString(npr.resolve("feed.xml.sha256"), "c h");

    splitter.split("npr");

    verify(ingestion).forget(npr.resolve("feed.xml"));
  }

  @Test
  void aSourceWithoutAFeedOrWithABrokenOneIsLeftAlone() throws Exception {
    assertThat(splitter.split("infoq-ai")).isEqualTo(new FeedSplitter.Result(0, 0));

    Files.writeString(npr.resolve("feed.xml"), "<html>not a feed");
    assertThat(splitter.split("npr")).isEqualTo(new FeedSplitter.Result(0, 0));
    assertThat(npr.resolve("items")).doesNotExist();
  }

  @Test
  void anItemsPathThatIsNotAFolderIsLoggedNotThrown() throws Exception {
    feed(item("a", "Story A", null));
    Files.writeString(npr.resolve("items"), "in the way");

    assertThat(splitter.split("npr")).isEqualTo(new FeedSplitter.Result(0, 0));
  }

  @Test
  void feedFilesAndItemPathsAreRecognised() {
    Path root = Path.of("/s");
    assertThat(FeedSplitter.isFeedFile(Path.of("/s/npr/feed.xml"), root)).isTrue();
    assertThat(FeedSplitter.isFeedFile(Path.of("/s/feed.xml"), root)).isFalse();
    assertThat(FeedSplitter.isFeedFile(Path.of("/s/docs/blog/feed.xml"), root)).isFalse();
    assertThat(FeedSplitter.isFeedFile(Path.of("/s/npr/other.xml"), root)).isFalse();
    assertThat(FeedSplitter.isFeedFile(Path.of("feed.xml"), root)).isFalse();

    assertThat(FeedSplitter.isItemPath("npr/items/0123.md")).isTrue();
    assertThat(FeedSplitter.isItemPath("npr/items/0123.txt")).isFalse();
    assertThat(FeedSplitter.isItemPath("npr/other/0123.md")).isFalse();
    assertThat(FeedSplitter.isItemPath("memory-alpha/IDIC.md")).isFalse();
  }
}
