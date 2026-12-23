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

import java.io.IOException;
import java.io.Reader;
import java.io.StringReader;
import java.io.UncheckedIOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.time.format.DateTimeParseException;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.Callable;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import net.blantz.ingest.feed.FeedItem;
import org.apache.tika.metadata.Metadata;
import org.apache.tika.metadata.TikaCoreProperties;
import org.apache.tika.parser.AutoDetectParser;
import org.apache.tika.parser.ParseContext;
import org.apache.tika.parser.ParsingReader;
import org.jsoup.Jsoup;
import org.jsoup.nodes.Document;
import org.jsoup.nodes.Element;
import org.jsoup.nodes.Node;
import org.jsoup.nodes.TextNode;
import org.jsoup.select.Elements;
import org.jsoup.select.NodeVisitor;
import org.jspecify.annotations.Nullable;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

/**
 * Extracts plain text from staged documents. HTML pages are reduced to their main content with
 * jsoup (see {@link #htmlToText}); everything else goes through Apache Tika's {@link
 * AutoDetectParser}, which auto-detects file type (PDF, RSS/XML, plain text, etc.) from content.
 */
@Component
public class DocumentParser {

  /** HTML files larger than this are left to Tika's streaming parser rather than loaded whole. */
  private static final long MAX_HTML_BYTES = 16L * 1024 * 1024;

  /**
   * Candidate main-content containers, most specific first: MediaWiki/Fandom article body, InfoQ
   * article body (its {@code <main>} also holds breadcrumbs, follower counts, related-content lists
   * and a newsletter box), then generic HTML5 and common doc-site wrappers.
   */
  private static final String[] CONTENT_SELECTORS = {
    "div.mw-parser-output",
    "div.article__data",
    "main",
    "article",
    "[role=main]",
    "#content",
    "#main-content"
  };

  /**
   * Content selectors whose body may be split across several sibling containers, all of which are
   * kept: an InfoQ podcast page has one {@code div.article__data} for the episode summary and
   * another for the transcript.
   */
  private static final Set<String> MULTI_PART_SELECTORS = Set.of("div.article__data");

  /**
   * Site chrome removed before text extraction: navigation, headers/footers, wiki nav boxes, tables
   * of contents, edit links and reference markers. On wiki mirrors this chrome is identical on
   * every page and was most of what got embedded.
   */
  private static final String CHROME_SELECTOR =
      "script, style, noscript, template, nav, header, footer, aside:not(.portable-infobox), form, iframe,"
          + " [role=navigation], [role=banner], [role=contentinfo],"
          + " .navbox, .toc, #toc, .mw-editsection, sup.reference, .printfooter, .catlinks";

  private static final Set<String> BLOCK_TAGS =
      Set.of(
          "p",
          "div",
          "section",
          "article",
          "main",
          "li",
          "ul",
          "ol",
          "dl",
          "dt",
          "dd",
          "tr",
          "table",
          "blockquote",
          "pre",
          "h1",
          "h2",
          "h3",
          "h4",
          "h5",
          "h6",
          "figcaption");

  /** Default for {@code ingest.parse-timeout-seconds}. */
  private static final long DEFAULT_PARSE_TIMEOUT_SECONDS = 120;

  /** Longest a Tika parse of one file may take in all; zero or less means no limit. */
  private final Duration parseTimeout;

  /**
   * Creates the parser with the default Tika timeout. Tika's {@link AutoDetectParser} is
   * instantiated per call, not held as state.
   */
  public DocumentParser() {
    this(DEFAULT_PARSE_TIMEOUT_SECONDS);
  }

  /**
   * Creates the parser.
   *
   * @param parseTimeoutSeconds longest a Tika parse of one file may take in all (opening plus every
   *     read), bound from {@code ingest.parse-timeout-seconds}; zero or less means no limit. A
   *     parse that takes longer fails with an {@link java.io.IOException}, so the ingest counts as
   *     failed
   */
  @Autowired
  public DocumentParser(@Value("${ingest.parse-timeout-seconds:120}") long parseTimeoutSeconds) {
    this.parseTimeout = Duration.ofSeconds(parseTimeoutSeconds);
  }

  /**
   * Opens a {@link Reader} over the extracted plain-text content of {@code file}. HTML pages are
   * parsed whole and reduced to their main content; other files are parsed incrementally by Tika as
   * the reader is consumed, so large files are not loaded into memory all at once, within {@code
   * ingest.parse-timeout-seconds} in all.
   *
   * @param file the staged file to parse
   * @return a reader over the extracted text; the caller is responsible for closing it
   * @throws Exception if the file cannot be read or Tika fails to set up the parsing pipeline
   */
  public Reader streamingReader(Path file) throws Exception {
    if (isHtml(file) && Files.size(file) <= MAX_HTML_BYTES) {
      return new StringReader(htmlToText(file));
    }
    Callable<Reader> tika =
        () -> {
          Metadata metadata = new Metadata();
          metadata.set(TikaCoreProperties.RESOURCE_NAME_KEY, file.getFileName().toString());
          return new ParsingReader(
              new AutoDetectParser(), Files.newInputStream(file), metadata, new ParseContext());
        };
    if (parseTimeout.isNegative() || parseTimeout.isZero()) return tika.call();
    return TimeLimitedReader.open(tika, parseTimeout, file.toString());
  }

  /** A JSON-LD {@code "datePublished": "..."} field (InfoQ carries its date only there). */
  private static final Pattern JSON_LD_DATE =
      Pattern.compile("\"datePublished\"\\s*:\\s*\"([^\"]+)\"");

  /** A numeric UTC offset without its colon ({@code +0000}), which ISO parsing rejects. */
  private static final Pattern BARE_OFFSET = Pattern.compile("([+-]\\d{2})(\\d{2})$");

  /**
   * Returns when an HTML page says it was published, and its canonical link (Ai-router#31): pages
   * fetched whole (InfoQ, Baeldung) are news too, and a reader can only find "this week's" news by
   * date if the page's date is in the payload. The date comes from {@code article:published_time},
   * else an {@code itemprop="datePublished"} element, else a JSON-LD {@code datePublished}; a date
   * more than a day in the future is ignored. The link is {@code <link rel="canonical">}, else
   * {@code og:url}, else empty.
   *
   * @param file a staged file
   * @return the page's publish time and link; empty for a file that isn't HTML, is too big to parse
   *     whole, can't be read, or carries no publish date
   */
  public static Optional<FeedItem.Header> pageHeader(Path file) {
    try {
      if (!isHtml(file) || Files.size(file) > MAX_HTML_BYTES) return Optional.empty();
      Document doc = Jsoup.parse(file.toFile());
      return published(doc).map(at -> new FeedItem.Header(at, canonicalLink(doc)));
    } catch (IOException | UncheckedIOException e) {
      return Optional.empty();
    }
  }

  private static Optional<Instant> published(Document doc) {
    List<String> candidates = new ArrayList<>();
    for (Element meta : doc.select("meta[property=article:published_time]")) {
      candidates.add(meta.attr("content"));
    }
    for (Element el : doc.select("[itemprop=datePublished]")) {
      candidates.add(el.hasAttr("content") ? el.attr("content") : el.attr("datetime"));
    }
    for (Element script : doc.select("script[type=application/ld+json]")) {
      Matcher m = JSON_LD_DATE.matcher(script.data());
      while (m.find()) candidates.add(m.group(1));
    }
    Instant latest = Instant.now().plus(Duration.ofDays(1));
    return candidates.stream()
        .map(DocumentParser::parseDate)
        .flatMap(Optional::stream)
        .filter(at -> at.isBefore(latest))
        .findFirst();
  }

  /** Parses an ISO date or date-time; no offset means UTC. */
  static Optional<Instant> parseDate(String text) {
    String s = BARE_OFFSET.matcher(text.strip()).replaceFirst("$1:$2");
    try {
      if (s.length() == 10)
        return Optional.of(LocalDate.parse(s).atStartOfDay(ZoneOffset.UTC).toInstant());
      try {
        return Optional.of(OffsetDateTime.parse(s).toInstant());
      } catch (DateTimeParseException noOffset) {
        return Optional.of(LocalDateTime.parse(s).toInstant(ZoneOffset.UTC));
      }
    } catch (DateTimeParseException e) {
      return Optional.empty();
    }
  }

  private static String canonicalLink(Document doc) {
    for (String[] pick :
        new String[][] {{"link[rel=canonical]", "href"}, {"meta[property=og:url]", "content"}}) {
      Element el = doc.selectFirst(pick[0]);
      String link = el == null ? "" : el.attr(pick[1]).strip();
      if (link.startsWith("https://") || link.startsWith("http://")) return link;
    }
    return "";
  }

  private static boolean isHtml(Path file) {
    String name = file.getFileName().toString().toLowerCase(Locale.ROOT);
    return name.endsWith(".html") || name.endsWith(".htm");
  }

  /**
   * Returns the main content of an HTML page as plain text, one block per paragraph. The page title
   * is kept as the first line so chunks stay attributable once split.
   *
   * @param file the HTML file
   * @return extracted text (may be empty)
   * @throws IOException if the file cannot be read
   */
  /**
   * Returns every outermost element matching {@code selector}, in document order, as one element:
   * the match itself when there is just one, else a detached wrapper holding copies of each.
   *
   * @return the combined content, or null if nothing matches
   */
  private static @Nullable Element allParts(Document doc, String selector) {
    Elements parts = doc.select(selector);
    if (parts.size() <= 1) return parts.first();
    Element wrapper = new Element("div");
    for (Element part : parts) {
      if (part.parents().stream().noneMatch(parts::contains)) wrapper.appendChild(part.clone());
    }
    return wrapper;
  }

  static String htmlToText(Path file) throws IOException {
    Document doc = Jsoup.parse(file.toFile());
    Element content = null;
    for (String selector : CONTENT_SELECTORS) {
      content =
          MULTI_PART_SELECTORS.contains(selector)
              ? allParts(doc, selector)
              : doc.selectFirst(selector);
      if (content != null) break;
    }
    if (content == null) content = doc.body();
    content.select(CHROME_SELECTOR).remove();

    StringBuilder out = new StringBuilder();
    // An empty title leaves only leading line breaks, which the final strip() removes.
    out.append(doc.title().strip()).append("\n\n");
    content.traverse(
        new NodeVisitor() {
          @Override
          public void head(Node node, int depth) {
            if (node instanceof TextNode text) {
              out.append(text.text());
            } else if (node instanceof Element el && "br".equals(el.normalName())) {
              out.append('\n');
            }
          }

          @Override
          public void tail(Node node, int depth) {
            if (node instanceof Element el && BLOCK_TAGS.contains(el.normalName())) {
              out.append("\n\n");
            }
          }
        });
    return out.toString()
        .replaceAll("[ \\t\\x0B\\f\\r\\u00A0]+", " ")
        .replaceAll(" *\\n *", "\n")
        .replaceAll("\\n{3,}", "\n\n")
        .strip();
  }
}
