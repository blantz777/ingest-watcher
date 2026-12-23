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

  @Test
  void withNeitherAGuidNorALinkTheTitleIsTheId() {
    FeedItem a = FeedItem.from("npr", entry("First story", null), SEEN);
    FeedItem again = FeedItem.from("npr", entry("First story", null), SEEN);
    FeedItem b = FeedItem.from("npr", entry("Second story", null), SEEN);

    assertThat(a.id()).isEqualTo(again.id()).isNotEqualTo(b.id());
  }
}
