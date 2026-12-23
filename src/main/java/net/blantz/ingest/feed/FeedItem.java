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

import com.rometools.rome.feed.synd.SyndCategory;
import com.rometools.rome.feed.synd.SyndContent;
import com.rometools.rome.feed.synd.SyndEntry;
import java.io.BufferedReader;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.time.Instant;
import java.time.format.DateTimeParseException;
import java.time.temporal.ChronoUnit;
import java.util.Date;
import java.util.HexFormat;
import java.util.List;
import java.util.Optional;
import java.util.stream.Collectors;
import org.jsoup.Jsoup;

/**
 * One RSS or Atom item as a staged Markdown document, {@code <source>/items/<id>.md}:
 *
 * <pre>
 * # Title
 *
 * Source: npr
 * Published: 2026-11-22T13:05:00Z
 * Link: https://www.npr.org/...
 * Author: ...
 * Categories: ...
 *
 * The item's text (its content, else its description, HTML reduced to text).
 * </pre>
 *
 * <p>The id is a hash of the item's guid (else its link, else its title), so the same item keeps
 * the same file however often the feed is fetched. {@code Published} is the item's publish (else
 * update) time, or the time it was first seen; {@link #readHeader} reads it and the link back for
 * the chunk payload and for pruning.
 *
 * @param id stable id, 16 hex characters
 * @param published when the item was published (or first seen), to the second
 * @param markdown the file's whole text
 */
public record FeedItem(String id, Instant published, String markdown) {

  /** The two header fields stored in the payload: publish time and link (may be empty). */
  public record Header(Instant published, String link) {}

  private static final String PUBLISHED = "Published: ";
  private static final String LINK = "Link: ";
  private static final int HEADER_LINES = 12;
  private static final int ID_HEX = 16;

  /**
   * Builds the document for one feed entry.
   *
   * @param source the feed's source name
   * @param entry the parsed entry
   * @param firstSeen the time to use when the entry has no date
   * @return the item
   */
  public static FeedItem from(String source, SyndEntry entry, Instant firstSeen) {
    String title = oneLine(entry.getTitle());
    String link = oneLine(entry.getLink());
    Instant published = toInstant(entry.getPublishedDate(), entry.getUpdatedDate(), firstSeen);
    StringBuilder md = new StringBuilder(512);
    md.append("# ").append(title.isEmpty() ? "(untitled)" : title).append("\n\nSource: ");
    md.append(source).append('\n').append(PUBLISHED).append(published).append('\n');
    if (!link.isEmpty()) md.append(LINK).append(link).append('\n');
    String author = oneLine(entry.getAuthor());
    if (!author.isEmpty()) md.append("Author: ").append(author).append('\n');
    String categories =
        entry.getCategories().stream()
            .map(SyndCategory::getName)
            .map(FeedItem::oneLine)
            .filter(c -> !c.isEmpty())
            .collect(Collectors.joining(", "));
    if (!categories.isEmpty()) md.append("Categories: ").append(categories).append('\n');
    String text = text(entry);
    if (!text.isEmpty()) md.append('\n').append(text).append('\n');
    return new FeedItem(id(entry, title, link), published, md.toString());
  }

  /**
   * Reads the publish time and link back from an item file's header.
   *
   * @param file a file written from {@link #markdown}
   * @return the header, or empty when the file has no readable {@code Published} line
   */
  public static Optional<Header> readHeader(Path file) {
    Instant published = null;
    String link = "";
    try (BufferedReader in = Files.newBufferedReader(file, StandardCharsets.UTF_8)) {
      String line;
      for (int i = 0; i < HEADER_LINES && (line = in.readLine()) != null; i++) {
        if (line.startsWith(PUBLISHED)) {
          published = Instant.parse(line.substring(PUBLISHED.length()).strip());
        } else if (line.startsWith(LINK)) {
          link = line.substring(LINK.length()).strip();
        }
      }
    } catch (IOException | DateTimeParseException e) {
      return Optional.empty();
    }
    return published == null ? Optional.empty() : Optional.of(new Header(published, link));
  }

  /** The entry's longest text: its content (Atom, {@code content:encoded}) or description. */
  private static String text(SyndEntry entry) {
    String best = "";
    SyndContent description = entry.getDescription();
    List<SyndContent> parts = new java.util.ArrayList<>(entry.getContents());
    if (description != null) parts.add(description);
    for (SyndContent part : parts) {
      String value = part.getValue();
      if (value == null) continue;
      String text = Jsoup.parse(value).text().strip();
      if (text.length() > best.length()) best = text;
    }
    return best;
  }

  @SuppressWarnings("PMD.ReplaceJavaUtilDate") // Rome's entry API hands out java.util.Date
  private static Instant toInstant(Date published, Date updated, Instant firstSeen) {
    Date date = published != null ? published : updated;
    Instant when = date != null ? date.toInstant() : firstSeen;
    return when.truncatedTo(ChronoUnit.SECONDS);
  }

  private static String id(SyndEntry entry, String title, String link) {
    String key = oneLine(entry.getUri());
    if (key.isEmpty()) key = link;
    if (key.isEmpty()) key = title;
    try {
      byte[] digest =
          MessageDigest.getInstance("SHA-256").digest(key.getBytes(StandardCharsets.UTF_8));
      return HexFormat.of().formatHex(digest).substring(0, ID_HEX);
    } catch (NoSuchAlgorithmException e) {
      throw new IllegalStateException(e);
    }
  }

  private static String oneLine(String s) {
    return s == null ? "" : s.replaceAll("\\s+", " ").strip();
  }
}
