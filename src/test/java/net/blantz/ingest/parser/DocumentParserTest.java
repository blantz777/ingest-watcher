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
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Instant;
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
  void baeldungPageGivesItsPublishedTimeAndCanonicalLink() throws IOException {
    Path page = dir.resolve("java-weekly-673.html");
    Files.writeString(
        page,
        """
        <html><head><title>Java Weekly, Issue 673</title>
        <meta property="article:published_time" content="2026-11-28T13:06:20+00:00">
        <link rel="canonical" href="https://www.baeldung.com/java-weekly-673">
        </head><body><article>News.</article></body></html>
        """);

    var header = DocumentParser.pageHeader(page).orElseThrow();

    assertThat(header.published()).isEqualTo(Instant.parse("2026-11-28T13:06:20Z"));
    assertThat(header.link()).isEqualTo("https://www.baeldung.com/java-weekly-673");
  }

  @Test
  void infoqPageGivesItsJsonLdDateAndOgUrl() throws IOException {
    Path page = dir.resolve("news-2026-11-java-news-roundup-nov23-2026.html");
    Files.writeString(
        page,
        """
        <html><head><title>Java News Roundup</title>
        <meta property="og:url" content="https://www.infoq.com/news/2026/11/roundup/">
        <script type="application/ld+json">{"@type": "NewsArticle",
          "datePublished": "2026-11-30T17:00:00+0000"}</script>
        </head><body><div class="article__data">News.</div></body></html>
        """);

    var header = DocumentParser.pageHeader(page).orElseThrow();

    assertThat(header.published()).isEqualTo(Instant.parse("2026-11-30T17:00:00Z"));
    assertThat(header.link()).isEqualTo("https://www.infoq.com/news/2026/11/roundup/");
  }

  @Test
  void itempropDateWithoutALinkAndUnusableDatesAreSkipped() throws IOException {
    Path page = dir.resolve("post.htm");
    Files.writeString(
        page,
        """
        <html><head><meta property="article:published_time" content="someday">
        <meta property="article:published_time" content="2999-01-01">
        <link rel="canonical" href="/relative"></head>
        <body><time itemprop="datePublished" datetime="2026-11-02T08:30">Nov 2</time></body></html>
        """);

    var header = DocumentParser.pageHeader(page).orElseThrow();

    assertThat(header.published()).isEqualTo(Instant.parse("2026-11-02T08:30:00Z"));
    assertThat(header.link()).isEmpty();
  }

  @Test
  void pagesWithoutADateAndOtherFilesHaveNoHeader() throws IOException {
    Path undated = Files.writeString(dir.resolve("docs.html"), "<html><body>Docs</body></html>");
    Path text = Files.writeString(dir.resolve("a.txt"), "2026-11-02");
    Path oneDay =
        Files.writeString(
            dir.resolve("day.html"),
            "<html><body><span itemprop=\"datePublished\" content=\"2026-11-03\"></span></body></html>");

    assertThat(DocumentParser.pageHeader(undated)).isEmpty();
    assertThat(DocumentParser.pageHeader(text)).isEmpty();
    assertThat(DocumentParser.pageHeader(dir.resolve("missing.html"))).isEmpty();
    assertThat(DocumentParser.pageHeader(oneDay).orElseThrow().published())
        .isEqualTo(Instant.parse("2026-11-03T00:00:00Z"));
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
