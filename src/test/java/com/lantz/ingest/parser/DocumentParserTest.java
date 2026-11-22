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
  void infoqPageKeepsOnlyTheArticleDataBody() throws IOException {
    // Shape of an InfoQ news/presentation/podcast page (scripts/fetch-rss-articles.sh): the chrome
    // sits inside <main>/<article> around div.article__data, so <main> alone would keep it.
    Path page = dir.resolve("news-2026-11-java-news-roundup.html");
    Files.writeString(
        page,
        """
        <html><head><title>Java News Roundup - InfoQ</title></head><body>
        <main><article class="article">
          <div class="article__header">InfoQ Homepage News Linkedin26K Followers</div>
          <div class="article__content">
            <div class="article__data"><p>JDK 26 reached Rampdown Phase One.</p></div>
            <div class="related__group">Cloudflare Scales D1 Control Plane</div>
          </div>
          <div class="newsletter">The InfoQ Newsletter, sent out every Tuesday.</div>
        </article></main>
        </body></html>
        """);

    assertThat(DocumentParser.htmlToText(page))
        .isEqualTo("Java News Roundup - InfoQ\n\nJDK 26 reached Rampdown Phase One.");
  }

  @Test
  void infoqPodcastKeepsEveryArticleDataPartOnce() throws IOException {
    // Podcast pages split the body: one div.article__data for the summary, one for the transcript.
    // A part nested inside another must not be emitted twice.
    Path page = dir.resolve("podcasts-llm-inference.html");
    Files.writeString(
        page,
        """
        <html><head><title>LLM Inference - InfoQ</title></head><body><main><article>
          <div class="article__data"><p>In this episode we discuss inference.</p></div>
          <div class="related__group">AWS Ships Continuum</div>
          <div class="article__data"><p>Transcript.</p>
            <div class="article__data"><p>Host: welcome.</p></div></div>
        </article></main></body></html>
        """);

    assertThat(DocumentParser.htmlToText(page))
        .isEqualTo(
            "LLM Inference - InfoQ\n\nIn this episode we discuss inference.\n\nTranscript.\n\n"
                + "Host: welcome.");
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

  @Test
  void csvIsReadAsTextWithEveryCell() throws Exception {
    Path table = dir.resolve("crew.csv");
    Files.writeString(
        table,
        """
        name,rank,post
        Spock,Commander,Science Officer
        "Uhura, Nyota",Lieutenant,Communications
        """);

    assertThat(read(table))
        .contains("name")
        .contains("Spock")
        .contains("Science Officer")
        .contains("Uhura, Nyota")
        .contains("Communications");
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
