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
package com.lantz.ingest.parser;

import static org.assertj.core.api.Assertions.assertThat;

import java.io.IOException;
import java.io.Reader;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Instant;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class DocumentParserEdgeTest {

  private static final long MAX_HTML_BYTES = 16L * 1024 * 1024;

  @TempDir Path dir;

  @Test
  void aDatedPageWithNoCanonicalLinkOrOgUrlHasAnEmptyLink() throws IOException {
    Path page =
        Files.writeString(
            dir.resolve("p.html"),
            "<html><head><meta property=\"article:published_time\" content=\"2026-11-02\">"
                + "</head><body>x</body></html>");

    var header = DocumentParser.pageHeader(page).orElseThrow();

    assertThat(header.published()).isEqualTo(Instant.parse("2026-11-02T00:00:00Z"));
    assertThat(header.link()).isEmpty();
  }

  @Test
  void theMainElementIsPreferredOverTheRestOfTheBody() throws IOException {
    Path page =
        Files.writeString(
            dir.resolve("m.html"),
            "<html><body><div><p>Outside.</p></div><main><p>Inside.</p></main></body></html>");

    assertThat(DocumentParser.htmlToText(page)).isEqualTo("Inside.");
  }

  /** An HTML page of exactly {@code size} bytes, padded with a comment. */
  private Path pageOfSize(String name, long size) throws IOException {
    String head =
        "<html><head><title>Title Here</title>"
            + "<meta property=\"article:published_time\" content=\"2026-11-02\"></head>"
            + "<body><p>Body text.</p><!--";
    String tail = "--></body></html>";
    int pad = (int) (size - head.length() - tail.length());
    Path page = dir.resolve(name);
    Files.writeString(page, head + "x".repeat(pad) + tail, StandardCharsets.US_ASCII);
    assertThat(Files.size(page)).isEqualTo(size);
    return page;
  }

  private static String start(Path page) throws Exception {
    char[] buf = new char[256];
    StringBuilder text = new StringBuilder();
    try (Reader reader = new DocumentParser().streamingReader(page)) {
      int n;
      while (text.length() < 20 && (n = reader.read(buf)) != -1) text.append(buf, 0, n);
    }
    return text.toString().strip();
  }

  @Test
  void aPageOfExactlyTheLimitIsStillParsedWhole() throws Exception {
    Path page = pageOfSize("limit.html", MAX_HTML_BYTES);

    assertThat(start(page)).startsWith("Title Here");
    assertThat(DocumentParser.pageHeader(page)).isPresent();
  }

  @Test
  void aPageOneByteOverTheLimitIsLeftToTika() throws Exception {
    Path page = pageOfSize("over.html", MAX_HTML_BYTES + 1);

    assertThat(start(page)).doesNotStartWith("Title Here").contains("Body text.");
    assertThat(DocumentParser.pageHeader(page)).isEmpty();
  }
}
