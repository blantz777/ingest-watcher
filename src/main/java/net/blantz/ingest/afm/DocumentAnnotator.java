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
package net.blantz.ingest.afm;

import dev.langchain4j.data.document.Metadata;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.locks.ReentrantLock;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.stream.Collectors;
import net.blantz.rag.RagContract;
import org.jspecify.annotations.Nullable;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

/**
 * Writes a one-sentence summary and up to six keywords for a document with Apple's on-device model
 * (ingest-watcher#1), for the optional {@link RagContract#SUMMARY} and {@link RagContract#KEYWORDS}
 * payload keys. It runs once per new or changed document, on the document's first chunk, and the
 * result is copied to every chunk: a per-chunk backfill of the whole collection would take weeks at
 * ~2.3 s a chunk.
 *
 * <p>Off by default ({@code ingest.afm.enabled}). The big wiki mirrors are skipped ({@code
 * ingest.afm.excluded-sources}): their post-fetch ingests change thousands of files at once. Calls
 * start at least {@code ingest.afm.min-interval-ms} apart, so a burst of changed files can't flood
 * the router's Apple backends. Any failure leaves the field out; ingest never waits on it beyond
 * one timeout and never fails because of it.
 *
 * <p>The prompts are plain text, not guided generation: {@code fm serve} doesn't reliably honor
 * {@code max_tokens} with a JSON schema, and a runaway answer took minutes (spock#2). They were
 * measured on 30 random chunks of {@code documents_v2} (accurate on 29 and 30 of 30).
 */
@Component
public class DocumentAnnotator {

  private static final Logger log = LoggerFactory.getLogger(DocumentAnnotator.class);

  /**
   * A summary and keywords for one document; either may be {@code null} (left out). {@code missed}
   * says a field is missing because the model couldn't be reached, not because it refused or gave
   * nothing: such a document is asked again later ({@link AnnotationBackfill}).
   *
   * @param summary the summary, or null
   * @param keywords the keywords, or null
   * @param missed whether a question went unanswered for want of the model
   */
  public record Annotation(@Nullable String summary, @Nullable String keywords, boolean missed) {

    /** No fields: the writer is off, skipped the source, or the model gave nothing. */
    public static final Annotation NONE = new Annotation(null, null, false);

    /**
     * An annotation the model was reached for.
     *
     * @param summary the summary, or null
     * @param keywords the keywords, or null
     */
    public Annotation(final String summary, final String keywords) {
      this(summary, keywords, false);
    }

    /**
     * Adds the fields that are present to a chunk's metadata.
     *
     * @param metadata the chunk's metadata
     * @return the same metadata
     */
    public Metadata addTo(final Metadata metadata) {
      if (summary != null) metadata.put(RagContract.SUMMARY, summary);
      if (keywords != null) metadata.put(RagContract.KEYWORDS, keywords);
      return metadata;
    }
  }

  static final String SUMMARY_PROMPT =
      "Summarize this passage in one sentence of at most 25 words, naming who or what it is"
          + " about. Answer with the sentence only.\n\nPassage:\n";

  static final String KEYWORDS_PROMPT =
      "Which proper names and key terms does this passage mention? Answer with at most 6 of"
          + " them, separated by commas, and nothing else.\n\nPassage:\n";

  /** About 1,900 tokens at 3.2 characters a token: with the prompt and reply, inside 4K. */
  static final int MAX_PASSAGE_CHARS = 6000;

  static final int MAX_SUMMARY_CHARS = 300;
  static final int MAX_KEYWORDS = 6;
  static final int MAX_KEYWORD_CHARS = 60;

  private static final Pattern SUMMARY_LABEL =
      Pattern.compile(
          "^(?:about|summary|one-sentence summary|sentence)\\s*:\\s*", Pattern.CASE_INSENSITIVE);
  private static final Pattern KEYWORDS_LABEL =
      Pattern.compile("^(?:keywords|key terms|terms|names)\\s*:\\s*", Pattern.CASE_INSENSITIVE);
  private static final Pattern HEADLINE_LABEL = Pattern.compile("^([^:]{1,40}):\\s+");
  private static final Pattern WHITESPACE = Pattern.compile("\\s+");
  private static final String QUOTES = "\"'“”‘’`";
  private static final String BULLETS = "-*•·0123456789. ";

  private final @Nullable RouterAppleClient client;
  private final boolean enabled;
  private final Set<String> excludedSources;
  private final long minIntervalNanos;
  private final ReentrantLock paceLock = new ReentrantLock();
  private long lastCallNanos;
  private boolean called;

  /**
   * Creates the annotator.
   *
   * @param client the router client
   * @param enabled whether to annotate at all ({@code ingest.afm.enabled})
   * @param excludedSources sources (top-level staging folders) never annotated ({@code
   *     ingest.afm.excluded-sources})
   * @param minIntervalMs least time between the starts of two calls ({@code
   *     ingest.afm.min-interval-ms})
   */
  @Autowired
  public DocumentAnnotator(
      final @Nullable RouterAppleClient client,
      @Value("${ingest.afm.enabled:false}") final boolean enabled,
      @Value("${ingest.afm.excluded-sources:}") final String excludedSources,
      @Value("${ingest.afm.min-interval-ms:500}") final long minIntervalMs) {
    this.client = client;
    this.enabled = enabled;
    this.excludedSources =
        Arrays.stream(excludedSources.split(","))
            .map(String::trim)
            .filter(s -> !s.isEmpty())
            .collect(Collectors.toUnmodifiableSet());
    this.minIntervalNanos = minIntervalMs * 1_000_000L;
  }

  /**
   * An annotator that never calls the model (tests, and callers built without one).
   *
   * @return a disabled annotator
   */
  public static DocumentAnnotator disabled() {
    return new DocumentAnnotator(null, false, "", 0);
  }

  /**
   * Summarizes a document from its first chunk.
   *
   * @param source the document's source (top-level staging folder)
   * @param passage the document's first chunk
   * @return the fields the model gave, or {@link Annotation#NONE}
   */
  public Annotation annotate(final String source, final String passage) {
    if (!enabled || excludedSources.contains(source) || passage.isBlank()) {
      return Annotation.NONE;
    }
    final String text =
        passage.length() > MAX_PASSAGE_CHARS ? passage.substring(0, MAX_PASSAGE_CHARS) : passage;
    final RouterAppleClient.Reply summary = ask(SUMMARY_PROMPT + text);
    if (summary.outcome() == RouterAppleClient.Outcome.UNAVAILABLE) {
      // The model is out of reach: don't spend another timeout on the keywords.
      log.debug("DocumentAnnotator: {} -- Apple model not reached; left for the backfill", source);
      return new Annotation(null, null, true);
    }
    final RouterAppleClient.Reply keywords = ask(KEYWORDS_PROMPT + text);
    final Annotation a =
        new Annotation(
            summary.text().map(DocumentAnnotator::cleanSummary).orElse(null),
            keywords.text().map(DocumentAnnotator::cleanKeywords).orElse(null),
            keywords.outcome() == RouterAppleClient.Outcome.UNAVAILABLE);
    if (a.summary() == null || a.keywords() == null) {
      log.debug(
          "DocumentAnnotator: {} -- summary {}, keywords {}",
          source,
          describe(summary, a.summary()),
          describe(keywords, a.keywords()));
    }
    return a;
  }

  private static String describe(
      final RouterAppleClient.Reply reply, final @Nullable String field) {
    if (field != null) return "ok";
    return switch (reply.outcome()) {
      case REFUSED -> "refused";
      case UNAVAILABLE -> "not reached";
      case ANSWERED -> "none";
    };
  }

  /**
   * Whether this annotator writes fields for a source at all.
   *
   * @param source the top-level staging folder
   * @return true when on and the source isn't excluded
   */
  public boolean annotates(final String source) {
    return enabled && !excludedSources.contains(source);
  }

  private RouterAppleClient.Reply ask(final String prompt) {
    pace();
    return Objects.requireNonNull(client, "an enabled annotator has a client").reply(prompt);
  }

  /** Waits until at least the minimum interval has passed since the previous call started. */
  private void pace() {
    paceLock.lock();
    try {
      long now = System.nanoTime();
      if (called) {
        final long waitNanos = lastCallNanos + minIntervalNanos - now;
        if (waitNanos > 0) {
          try {
            Thread.sleep(Math.ceilDiv(waitNanos, 1_000_000L));
          } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
          }
          now = System.nanoTime();
        }
      }
      called = true;
      lastCallNanos = now;
    } finally {
      paceLock.unlock();
    }
  }

  /**
   * Tidies a summary: one line, no Markdown bold, no "Summary:" label or surrounding quotes, at
   * most {@value #MAX_SUMMARY_CHARS} characters.
   *
   * @param raw the model's answer
   * @return the sentence, or {@code null} when nothing is left
   */
  static @Nullable String cleanSummary(final String raw) {
    String s = WHITESPACE.matcher(raw.replace("**", "")).replaceAll(" ").strip();
    s = stripQuotes(stripEchoedHeadlines(SUMMARY_LABEL.matcher(s).replaceFirst("")));
    if (s.length() > MAX_SUMMARY_CHARS) s = s.substring(0, MAX_SUMMARY_CHARS).strip();
    return s.isEmpty() ? null : s;
  }

  /**
   * Tidies keywords: split on commas or lines, labels, bullets and quotes removed, duplicates
   * (ignoring case) and overlong terms dropped, at most {@value #MAX_KEYWORDS}, joined with ", ".
   *
   * @param raw the model's answer
   * @return the keywords, or {@code null} when none are left
   */
  static @Nullable String cleanKeywords(final String raw) {
    final String s = KEYWORDS_LABEL.matcher(raw.replace("**", "").strip()).replaceFirst("");
    final Map<String, String> terms = new LinkedHashMap<>();
    for (String part : s.split("[,;\\n]")) {
      final String term =
          stripFinalPeriod(
              stripQuotes(stripLeading(WHITESPACE.matcher(part).replaceAll(" ").strip())));
      if (!term.isEmpty() && term.length() <= MAX_KEYWORD_CHARS) {
        terms.putIfAbsent(term.toLowerCase(Locale.ROOT), term);
      }
    }
    return terms.isEmpty()
        ? null
        : terms.values().stream().limit(MAX_KEYWORDS).collect(Collectors.joining(", "));
  }

  /**
   * Drops leading "label: " segments that the rest of the sentence repeats: the model sometimes
   * echoes a feed headline first ("U.N. talks: … U.N. talks fall short …"). A label the rest
   * doesn't repeat stays, so titles like "Star Wars: The Kessel Run …" keep their name.
   */
  static String stripEchoedHeadlines(final String s) {
    String rest = s;
    Matcher m = HEADLINE_LABEL.matcher(rest);
    while (m.find()) {
      final String after = rest.substring(m.end());
      if (!after.toLowerCase(Locale.ROOT).contains(m.group(1).strip().toLowerCase(Locale.ROOT))) {
        break;
      }
      rest = after;
      m = HEADLINE_LABEL.matcher(rest);
    }
    return rest;
  }

  // The answer's closing period lands on the last term ("Cambridge Dictionary."); abbreviations
  // with more than one period ("U.N.") keep theirs.
  private static String stripFinalPeriod(final String term) {
    return term.endsWith(".") && term.indexOf('.') == term.length() - 1
        ? term.substring(0, term.length() - 1).strip()
        : term;
  }

  // List markers the model sometimes adds: "- Namor", "1. Namor".
  private static String stripLeading(final String s) {
    int i = 0;
    while (i < s.length() && BULLETS.indexOf(s.charAt(i)) >= 0) i++;
    // Keep terms that are only digits or start with a number that is part of the name ("3M").
    // s is stripped, so it never ends in the space this looks for.
    return i == 0 || s.charAt(i - 1) == ' ' ? s.substring(i) : s;
  }

  private static String stripQuotes(final String s) {
    int start = 0;
    int end = s.length();
    while (start < end && QUOTES.indexOf(s.charAt(start)) >= 0) start++;
    while (end > start && QUOTES.indexOf(s.charAt(end - 1)) >= 0) end--;
    return s.substring(start, end).strip();
  }
}
