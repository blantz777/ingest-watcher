package com.lantz.ingest.feed;

import static org.assertj.core.api.Assertions.assertThat;

import com.rometools.rome.feed.synd.SyndContentImpl;
import com.rometools.rome.feed.synd.SyndEntryImpl;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Instant;
import java.util.List;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class FeedItemEdgeTest {

  @TempDir Path tmp;

  private static final Instant SEEN = Instant.parse("2026-11-22T12:00:00Z");

  private static SyndContentImpl content(String value) {
    SyndContentImpl c = new SyndContentImpl();
    c.setValue(value);
    return c;
  }

  private static SyndEntryImpl entry(String title, String link) {
    SyndEntryImpl e = new SyndEntryImpl();
    e.setTitle(title);
    e.setLink(link);
    return e;
  }

  @Test
  void withoutAGuidTheLinkIsTheIdNotTheTitle() {
    FeedItem a = FeedItem.from("npr", entry("Same title", "https://example.com/a"), SEEN);
    FeedItem b = FeedItem.from("npr", entry("Same title", "https://example.com/b"), SEEN);
    FeedItem byLink = FeedItem.from("npr", entry("Other", "https://example.com/a"), SEEN);

    assertThat(a.id()).isNotEqualTo(b.id()).isEqualTo(byLink.id());
  }

  @Test
  void ofTwoTextsOfTheSameLengthTheContentWins() {
    SyndEntryImpl e = entry("T", "https://example.com/t");
    e.setContents(List.of(content("<p>AAAA</p>")));
    e.setDescription(content("<p>BBBB</p>"));

    assertThat(FeedItem.from("npr", e, SEEN).markdown()).contains("AAAA").doesNotContain("BBBB");
  }

  @Test
  void onlyTheFirstTwelveLinesAreReadForTheHeader() throws Exception {
    String twelve = "x\n".repeat(11);
    Path inside = Files.writeString(tmp.resolve("in.md"), twelve + "Published: " + SEEN + "\n");
    Path beyond = Files.writeString(tmp.resolve("out.md"), twelve + "x\nPublished: " + SEEN + "\n");

    assertThat(FeedItem.readHeader(inside)).isPresent();
    assertThat(FeedItem.readHeader(beyond)).isEmpty();
  }
}
