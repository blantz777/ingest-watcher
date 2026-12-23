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
package net.blantz.ingest.service;

import static org.assertj.core.api.Assertions.assertThat;

import org.junit.jupiter.api.Test;

class ChunkTextTest {

  @Test
  void aDocumentsTitleComesFromItsFileName() {
    assertThat(ChunkText.title("memory-alpha/IDIC.md", "# IDIC\nText")).isEqualTo("IDIC");
    assertThat(ChunkText.title("wookieepedia/fandom.com/wiki/Han_Solo.html", "x"))
        .isEqualTo("Han Solo");
    assertThat(ChunkText.title("spring-docs/docs/reference/index.html", "x"))
        .isEqualTo("reference");
    assertThat(ChunkText.title("index.html", "x")).isEqualTo("index");
    assertThat(ChunkText.title("notes/README", "x")).isEqualTo("README");
    assertThat(ChunkText.title("notes/.hidden", "x")).isEqualTo(".hidden");
  }

  @Test
  void anRssItemsTitleIsItsHeading() {
    String item = "npr/items/0123456789abcdef.md";
    assertThat(ChunkText.title(item, "# Storm hits the coast\n\nSource: npr"))
        .isEqualTo("Storm hits the coast");
    assertThat(ChunkText.title(item, "# Only a heading")).isEqualTo("Only a heading");
    assertThat(ChunkText.title(item, "#  \nbody")).isEqualTo("0123456789abcdef");
    assertThat(ChunkText.title(item, "no heading")).isEqualTo("0123456789abcdef");
    assertThat(ChunkText.title(item, null)).isEqualTo("0123456789abcdef");
  }

  @Test
  void onlyAFeedItemTakesItsHeadingAndARootIndexKeepsItsName() {
    assertThat(ChunkText.title("wiki/Han_Solo.md", "# Heading\nbody")).isEqualTo("Han Solo");
    assertThat(ChunkText.title("/index.html", "text")).isEqualTo("index");
  }

  @Test
  void theTitleGoesOnALineBeforeTheChunk() {
    assertThat(ChunkText.embedded("Han Solo", "text")).isEqualTo("Han Solo\ntext");
    assertThat(ChunkText.embedded(" ", "text")).isEqualTo("text");
    assertThat(ChunkText.embedded(null, "text")).isEqualTo("text");
  }
}
