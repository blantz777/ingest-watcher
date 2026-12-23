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
package net.blantz.ingest.parser;

import static org.assertj.core.api.Assertions.assertThat;

import java.io.IOException;
import java.io.Reader;
import java.io.StringWriter;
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

  private static String page(String head, String body) {
    return "<html><head><title>T</title>" + head + "</head><body>" + body + "</body></html>";
  }

  private static final String DATED =
      "<meta property=\"article:published_time\" content=\"2026-11-02\">";

  @Test
  void aFileThatIsNotHtmlHasNoPageHeaderEvenIfItHoldsADatedPage() throws IOException {
    Path text = Files.writeString(dir.resolve("p.txt"), page(DATED, "x"));
    Path htm = Files.writeString(dir.resolve("p.htm"), page(DATED, "x"));

    assertThat(DocumentParser.pageHeader(text)).isEmpty();
    assertThat(DocumentParser.pageHeader(htm)).isPresent();
  }

  @Test
  void theLinkIsTheCanonicalOneOrOgUrlAndOnlyAWebAddress() throws IOException {
    Path https =
        Files.writeString(
            dir.resolve("a.html"),
            page(DATED + "<link rel=\"canonical\" href=\"https://example.com/c\">", "x"));
    Path http =
        Files.writeString(
            dir.resolve("b.html"),
            page(DATED + "<link rel=\"canonical\" href=\"http://example.com/c\">", "x"));
    Path ogOnly =
        Files.writeString(
            dir.resolve("c.html"),
            page(DATED + "<meta property=\"og:url\" content=\" https://example.com/og \">", "x"));
    Path relative =
        Files.writeString(
            dir.resolve("d.html"),
            page(
                DATED
                    + "<link rel=\"canonical\" href=\"/relative\">"
                    + "<meta property=\"og:url\" content=\"http://example.com/og\">",
                "x"));
    Path onlyRelative =
        Files.writeString(
            dir.resolve("e.html"),
            page(DATED + "<link rel=\"canonical\" href=\"ftp://example.com/c\">", "x"));

    assertThat(DocumentParser.pageHeader(https).orElseThrow().link())
        .isEqualTo("https://example.com/c");
    assertThat(DocumentParser.pageHeader(http).orElseThrow().link())
        .isEqualTo("http://example.com/c");
    assertThat(DocumentParser.pageHeader(ogOnly).orElseThrow().link())
        .isEqualTo("https://example.com/og");
    assertThat(DocumentParser.pageHeader(relative).orElseThrow().link())
        .isEqualTo("http://example.com/og");
    assertThat(DocumentParser.pageHeader(onlyRelative).orElseThrow().link()).isEmpty();
  }

  @Test
  void ofSeveralArticlesOnlyTheFirstIsTheContent() throws IOException {
    Path two =
        Files.writeString(
            dir.resolve("two.html"),
            page(
                "",
                "<p>Outside.</p><article><p>First.</p></article><article><p>Second.</p></article>"));

    assertThat(DocumentParser.htmlToText(two)).isEqualTo("T\n\nFirst.");
  }

  @Test
  void everyArticleDataPartIsContentAndASingleOneIsKeptAsItIs() throws IOException {
    Path many =
        Files.writeString(
            dir.resolve("many.html"),
            page(
                "",
                "<p>Outside.</p><div class=\"article__data\"><p>One.</p></div>"
                    + "<div class=\"article__data\"><p>Two.</p></div>"));
    // A lone part is the content itself, so site chrome inside it is removed but the part is not.
    Path chrome =
        Files.writeString(
            dir.resolve("chrome.html"),
            page("", "<p>Outside.</p><div class=\"article__data navbox\"><p>Kept.</p></div>"));

    assertThat(DocumentParser.htmlToText(many)).isEqualTo("T\n\nOne.\n\nTwo.");
    assertThat(DocumentParser.htmlToText(chrome)).isEqualTo("T\n\nKept.");
  }

  @Test
  void theNameOfAFileHelpsTikaPickItsParser() throws Exception {
    Path xml = Files.writeString(dir.resolve("data.xml"), "<root><item>hello world</item></root>");

    StringWriter text = new StringWriter();
    try (Reader reader = new DocumentParser().streamingReader(xml)) {
      reader.transferTo(text);
    }

    assertThat(text.toString()).contains("hello world").doesNotContain("<item>");
  }
}
