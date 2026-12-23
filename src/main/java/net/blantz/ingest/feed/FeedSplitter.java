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

import com.rometools.rome.feed.synd.SyndEntry;
import com.rometools.rome.feed.synd.SyndFeed;
import com.rometools.rome.io.SyndFeedInput;
import com.rometools.rome.io.XmlReader;
import java.io.IOException;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Optional;
import java.util.stream.Stream;
import net.blantz.ingest.service.IngestionService;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

/**
 * Keeps an RSS source's history (ingest-watcher#2). {@code fetch-rss.sh} replaces {@code
 * <source>/feed.xml} on every fetch, so the feed file only ever holds the current window. After
 * each successful fetch this writes every item of it as its own document, {@code
 * <source>/items/<id>.md} (see {@link FeedItem}), leaving items already written alone, and deletes
 * the items published more than {@code ingest.rss.retention-days} ago, with their points.
 *
 * <p>The feed file itself is no longer ingested ({@code StagingScanner} skips it); the points it
 * left from before are removed the first time its feed is split.
 */
@Component
public class FeedSplitter {

  private static final Logger log = LoggerFactory.getLogger(FeedSplitter.class);

  /** The file {@code fetch-rss.sh} writes in a source's folder. */
  public static final String FEED_FILE = "feed.xml";

  /** The folder, inside a source's folder, holding one file per item. */
  public static final String ITEMS_DIR = "items";

  private static final String ITEM_SUFFIX = ".md";

  /**
   * What one {@link #split} did.
   *
   * @param written new item files
   * @param pruned item files deleted for being older than the retention
   */
  public record Result(int written, int pruned) {}

  private final IngestionService ingestionService;
  private final Path stagingDir;
  private final Duration retention;
  private final Clock clock;

  /**
   * Creates the splitter.
   *
   * @param ingestionService removes the points of pruned items and of the old feed file
   * @param stagingDir staging root, bound from {@code ingest.staging-dir}
   * @param retentionDays how long an item is kept after it was published, bound from {@code
   *     ingest.rss.retention-days}
   */
  @Autowired
  public FeedSplitter(
      IngestionService ingestionService,
      @Value("${ingest.staging-dir}") String stagingDir,
      @Value("${ingest.rss.retention-days:90}") long retentionDays) {
    this(ingestionService, Path.of(stagingDir), Duration.ofDays(retentionDays), Clock.systemUTC());
  }

  /** Creates the splitter with a fixed clock. Used by tests. */
  FeedSplitter(
      IngestionService ingestionService, Path stagingDir, Duration retention, Clock clock) {
    this.ingestionService = ingestionService;
    this.stagingDir = stagingDir;
    this.retention = retention;
    this.clock = clock;
  }

  /**
   * Whether {@code file} is a source's feed file, {@code <staging>/<source>/feed.xml}.
   *
   * @param file a staged file, under the real staging root {@code root}
   * @param root the real staging root
   * @return {@code true} for a feed file
   */
  public static boolean isFeedFile(Path file, Path root) {
    Path parent = file.getParent();
    return FEED_FILE.equals(String.valueOf(file.getFileName()))
        && parent != null
        && root.equals(parent.getParent());
  }

  /**
   * Whether a staging-relative path is a feed item, {@code <source>/items/<id>.md}.
   *
   * @param relativePath path relative to the staging root, with {@code /} separators
   * @return {@code true} for a feed item
   */
  public static boolean isItemPath(String relativePath) {
    String[] parts = relativePath.split("/");
    return parts.length == 3 && ITEMS_DIR.equals(parts[1]) && parts[2].endsWith(ITEM_SUFFIX);
  }

  /**
   * Splits {@code <staging>/<source>/feed.xml} into item files and prunes old items. Does nothing
   * for a source without a feed file (an HTTrack mirror, the InfoQ article fetches). A feed that
   * can't be parsed is logged and leaves the items as they were.
   *
   * @param source the source just fetched
   * @return what was done
   */
  public Result split(String source) {
    Path sourceDir = stagingDir.resolve(source);
    Path feed = sourceDir.resolve(FEED_FILE);
    if (!Files.isRegularFile(feed)) return new Result(0, 0);
    List<SyndEntry> entries;
    try (InputStream in = Files.newInputStream(feed)) {
      SyndFeed parsed = new SyndFeedInput().build(new XmlReader(in));
      entries = parsed.getEntries();
    } catch (Exception e) {
      log.warn("FeedSplitter: could not parse {} -- {}", feed, e.getMessage());
      return new Result(0, 0);
    }
    Instant now = clock.instant();
    Instant cutoff = now.minus(retention);
    Path items = sourceDir.resolve(ITEMS_DIR);
    int written = 0;
    try {
      Files.createDirectories(items);
      for (SyndEntry entry : entries) {
        FeedItem item = FeedItem.from(source, entry, now);
        Path file = items.resolve(item.id() + ITEM_SUFFIX);
        if (item.published().isBefore(cutoff) || Files.exists(file)) continue;
        // Written beside the target and moved into place, so a sweep never sees half a file
        // (the scanner skips *.tmp).
        Path tmp = items.resolve(item.id() + ".md.tmp");
        Files.writeString(tmp, item.markdown(), StandardCharsets.UTF_8);
        Files.move(tmp, file, StandardCopyOption.REPLACE_EXISTING, StandardCopyOption.ATOMIC_MOVE);
        written++;
      }
    } catch (IOException e) {
      log.warn("FeedSplitter: could not write the items of '{}' -- {}", source, e.getMessage());
    }
    int pruned = prune(items, cutoff);
    // The whole-feed document from before items: its sidecar is the sign it was ingested.
    if (Files.exists(sidecar(feed))) ingestionService.forget(feed);
    if (written > 0 || pruned > 0) {
      log.info(
          "FeedSplitter: '{}': {} new items, {} pruned (older than {} days)",
          source,
          written,
          pruned,
          retention.toDays());
    }
    return new Result(written, pruned);
  }

  private static Path sidecar(Path file) {
    return file.resolveSibling(file.getFileName() + ".sha256");
  }

  /** Deletes the item files published before {@code cutoff}, and their points. */
  private int prune(Path items, Instant cutoff) {
    int pruned = 0;
    try (Stream<Path> files = Files.list(items)) {
      for (Path file : files.filter(f -> f.toString().endsWith(ITEM_SUFFIX)).toList()) {
        Optional<FeedItem.Header> header = FeedItem.readHeader(file);
        if (header.isEmpty() || !header.get().published().isBefore(cutoff)) continue;
        Files.deleteIfExists(file);
        ingestionService.removeDeleted(file);
        pruned++;
      }
    } catch (IOException e) {
      log.warn("FeedSplitter: could not prune {} -- {}", items, e.getMessage());
    }
    return pruned;
  }
}
