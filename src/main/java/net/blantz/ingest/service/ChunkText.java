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

import net.blantz.ingest.feed.FeedSplitter;
import org.jspecify.annotations.Nullable;

/**
 * The text a chunk is embedded as: its document's title on a line before the chunk
 * (cluster-build#18). The payload keeps the chunk alone; only the vector sees the title.
 *
 * <p>Measured on the golden documents questions (evals {@code experiments/chunk_context.py}, a
 * 4,788-chunk sample): R@1 0.48 → 0.58, MRR 0.61 → 0.69 against the chunk alone. The document's
 * summary as well added nothing (AllMiniLM reads only the first ~256 tokens), so it isn't embedded;
 * the router's reranker reads it instead.
 *
 * <p>The title comes from what a chunk's payload holds, so a collection can be re-embedded from its
 * points alone: an RSS item's title is its first chunk's {@code # Title} line (its file name is a
 * hash); any other document's is its file name without the extension, an {@code index} page's its
 * folder's, with {@code _} read as a space.
 */
public final class ChunkText {

  private ChunkText() {}

  /**
   * A document's title.
   *
   * @param path the document's path relative to the staging root
   * @param firstChunk the text of its first chunk (chunk index 0)
   * @return the title; never {@code null}
   */
  public static String title(String path, String firstChunk) {
    if (FeedSplitter.isItemPath(path) && firstChunk != null && firstChunk.startsWith("# ")) {
      int end = firstChunk.indexOf('\n');
      String heading = (end < 0 ? firstChunk : firstChunk.substring(0, end)).substring(2).strip();
      if (!heading.isEmpty()) return heading;
    }
    String name = path.substring(path.lastIndexOf('/') + 1);
    int dot = name.lastIndexOf('.');
    String stem = dot > 0 ? name.substring(0, dot) : name;
    int slash = path.lastIndexOf('/');
    if ("index".equalsIgnoreCase(stem) && slash > 0) {
      String folder = path.substring(0, slash);
      stem = folder.substring(folder.lastIndexOf('/') + 1);
    }
    return stem.replace('_', ' ');
  }

  /**
   * The text to embed for one chunk.
   *
   * @param title the document's title ({@link #title})
   * @param chunk the chunk's text
   * @return {@code title + "\n" + chunk}, or the chunk alone when the title is blank
   */
  public static String embedded(@Nullable String title, String chunk) {
    return title == null || title.isBlank() ? chunk : title + "\n" + chunk;
  }
}
