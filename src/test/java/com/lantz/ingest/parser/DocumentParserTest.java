package com.lantz.ingest.parser;

import static org.assertj.core.api.Assertions.assertThat;

import java.io.IOException;
import java.io.Reader;
import java.io.StringWriter;
import java.nio.file.Files;
import java.nio.file.Path;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class DocumentParserTest {

  @TempDir Path dir;

  @Test
  void wikiPageKeepsTheArticleBodyAndDropsSiteChrome() throws IOException {
    Path page = dir.resolve("Han_Solo.html");
    Files.writeString(
        page,
        """
        <html><head><title>Han Solo | Wookieepedia</title></head><body>
        <nav>Good articles Browse articles by category</nav>
        <header>To improve your ad experience, create an account.</header>
        <div class="mw-parser-output">
          <aside class="portable-infobox">Species Human</aside>
          <aside class="related">Related pages</aside>
          <p>Han Solo was a <b>smuggler</b>.</p>
          <div class="toc">Contents 1 Biography</div>
          <p>He flew the Millennium Falcon.<sup class="reference">[1]</sup></p>
          <table class="navbox"><tr><td>Skywalker saga</td></tr></table>
        </div>
        <footer>Wookieepedian of the Month</footer>
        </body></html>
        """);

    String text = DocumentParser.htmlToText(page);

    assertThat(text)
        .startsWith("Han Solo | Wookieepedia")
        .contains("Species Human")
        .doesNotContain("Related pages")
        .contains("Han Solo was a smuggler.\n\nHe flew the Millennium Falcon.")
        .doesNotContain("Browse articles", "ad experience", "Contents", "[1]", "Skywalker saga")
        .doesNotContain("Wookieepedian of the Month");
  }

  @Test
  void pageWithoutAContentContainerFallsBackToTheBodyMinusNavigation() throws IOException {
    Path page = dir.resolve("guide.html");
    Files.writeString(
        page,
        "<html><body><nav>Home Docs</nav><div><p>First.</p><p>Second.</p></div></body></html>");

    assertThat(DocumentParser.htmlToText(page)).isEqualTo("First.\n\nSecond.");
  }

  @Test
  void wikiDumpMarkdownArticleIsReadAsPlainText() throws Exception {
    // Wiki dumps are converted to one .md file per article (scripts/wikidump/convert_dump.py);
    // Tika must hand their text through unchanged, headings and "Field: value" lines included.
    Path article = dir.resolve("IDIC.md");
    Files.writeString(
        article,
        """
        # IDIC

        type: Philosophy

        IDIC, an acronym for Infinite Diversity in Infinite Combinations, was the
        basis of Vulcan philosophy.

        ## History
        Surak taught the principles of IDIC.
        """);

    StringWriter text = new StringWriter();
    try (Reader reader = new DocumentParser().streamingReader(article)) {
      reader.transferTo(text);
    }

    assertThat(text.toString())
        .contains("# IDIC")
        .contains("type: Philosophy")
        .contains("Infinite Diversity in Infinite Combinations")
        .contains("## History")
        .contains("Surak taught the principles of IDIC.");
  }

  private static String read(Path file) throws Exception {
    StringWriter text = new StringWriter();
    try (Reader reader = new DocumentParser().streamingReader(file)) {
      reader.transferTo(text);
    }
    return text.toString();
  }

  @Test
  void htmlAndHtmFilesGoThroughTheContentExtractorWithLineBreaksKept() throws Exception {
    String html =
        "<html><body><main><!-- note --><p>One<br>Two</p></main><footer>F</footer></body></html>";
    Path page = dir.resolve("Page.HTML");
    Path old = dir.resolve("old.htm");
    Files.writeString(page, html);
    Files.writeString(old, html);

    assertThat(read(page)).isEqualTo("One\nTwo");
    assertThat(read(old)).isEqualTo("One\nTwo");
  }

  @Test
  void oversizedHtmlIsLeftToTikasStreamingParser() throws Exception {
    Path page = dir.resolve("huge.html");
    String para = "<p>Lorem ipsum dolor sit amet.</p>\n";
    StringBuilder body = new StringBuilder("<html><body>");
    long target = 16L * 1024 * 1024 + 1024;
    while (body.length() < target) body.append(para);
    body.append("</body></html>");
    Files.writeString(page, body);

    char[] buf = new char[64];
    int n;
    try (Reader reader = new DocumentParser().streamingReader(page)) {
      // Tika is not given the jsoup treatment, so read just enough to see text arrive.
      n = reader.read(buf);
    }
    assertThat(n).isPositive();
    assertThat(new String(buf, 0, n)).contains("Lorem");
  }
}
