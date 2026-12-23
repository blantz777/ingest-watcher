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

import com.rometools.rome.feed.synd.SyndCategoryImpl;
import com.rometools.rome.feed.synd.SyndContentImpl;
import com.rometools.rome.feed.synd.SyndEntry;
import com.rometools.rome.feed.synd.SyndEntryImpl;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Instant;
import java.util.Date;
import java.util.List;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class FeedItemTest {

  @TempDir Path tmp;

  private static final Instant SEEN = Instant.parse("2026-11-22T12:00:00.123Z");

  private static SyndContentImpl content(String value) {
    SyndContentImpl c = new SyndContentImpl();
    c.setValue(value);
    return c;
  }

  private static SyndEntry fullEntry() {
    SyndEntryImpl e = new SyndEntryImpl();
    e.setUri("https://example.com/guid/1");
    e.setTitle("  Killer robots:\n talks fall short ");
    e.setLink("https://example.com/story");
    e.setAuthor("Jane Doe");
    SyndCategoryImpl world = new SyndCategoryImpl();
    world.setName("World");
    SyndCategoryImpl blank = new SyndCategoryImpl();
    blank.setName(" ");
    e.setCategories(List.of(world, blank));
    e.setPublishedDate(Date.from(Instant.parse("2026-11-21T09:30:00Z")));
    e.setDescription(content("<p>Short <b>summary</b>.</p>"));
    e.setContents(List.of(content(null), content("<p>The <i>whole</i> story, much longer.</p>")));
    return e;
  }

  @Test
  void anEntryBecomesAMarkdownDocumentWithItsHeader() {
    FeedItem item = FeedItem.from("npr", fullEntry(), SEEN);

    assertThat(item.id()).hasSize(16).matches("[0-9a-f]+");
    assertThat(item.published()).isEqualTo(Instant.parse("2026-11-21T09:30:00Z"));
    assertThat(item.markdown())
        .isEqualTo(
            """
            # Killer robots: talks fall short

            Source: npr
            Published: 2026-11-21T09:30:00Z
            Link: https://example.com/story
            Author: Jane Doe
            Categories: World

            The whole story, much longer.
            """);
  }

  @Test
  void theIdComesFromTheGuidSoItIsStable() {
    SyndEntry changed = fullEntry();
    changed.setTitle("A new headline");
    changed.setLink("https://example.com/moved");

    assertThat(FeedItem.from("npr", changed, SEEN).id())
        .isEqualTo(FeedItem.from("npr", fullEntry(), SEEN).id());
  }

  @Test
  void anEntryWithoutGuidDateOrTextFallsBackToItsLinkTitleAndFirstSeen() {
    SyndEntryImpl byLink = new SyndEntryImpl();
    byLink.setLink("https://example.com/a");
    byLink.setUpdatedDate(Date.from(Instant.parse("2026-11-20T00:00:00Z")));
    SyndEntryImpl byTitle = new SyndEntryImpl();
    byTitle.setTitle("Only a title");
    SyndEntryImpl bare = new SyndEntryImpl();

    FeedItem a = FeedItem.from("bbc", byLink, SEEN);
    FeedItem t = FeedItem.from("bbc", byTitle, SEEN);
    FeedItem b = FeedItem.from("bbc", bare, SEEN);

    assertThat(a.published()).isEqualTo(Instant.parse("2026-11-20T00:00:00Z"));
    assertThat(t.published()).isEqualTo(Instant.parse("2026-11-22T12:00:00Z"));
    assertThat(a.id()).isNotEqualTo(t.id()).isNotEqualTo(b.id());
    assertThat(t.markdown())
        .isEqualTo("# Only a title\n\nSource: bbc\nPublished: 2026-11-22T12:00:00Z\n");
    assertThat(b.markdown()).startsWith("# (untitled)\n");
  }

  @Test
  void theHeaderIsReadBack() throws Exception {
    Path file =
        Files.writeString(tmp.resolve("a.md"), FeedItem.from("npr", fullEntry(), SEEN).markdown());

    assertThat(FeedItem.readHeader(file))
        .contains(
            new FeedItem.Header(
                Instant.parse("2026-11-21T09:30:00Z"), "https://example.com/story"));
  }

  @Test
  void aFileWithoutAReadablePublishedLineHasNoHeader() throws Exception {
    Path none = Files.writeString(tmp.resolve("none.md"), "# Title\n\nLink: x\n");
    Path bad = Files.writeString(tmp.resolve("bad.md"), "# T\n\nPublished: yesterday\n");

    assertThat(FeedItem.readHeader(none)).isEmpty();
    assertThat(FeedItem.readHeader(bad)).isEmpty();
    assertThat(FeedItem.readHeader(tmp.resolve("missing.md"))).isEmpty();
  }

  @Test
  void anItemWithoutALinkHasAnEmptyOne() throws Exception {
    SyndEntryImpl e = new SyndEntryImpl();
    e.setTitle("No link");
    Path file = Files.writeString(tmp.resolve("n.md"), FeedItem.from("bbc", e, SEEN).markdown());

    assertThat(FeedItem.readHeader(file).orElseThrow().link()).isEmpty();
  }
}
