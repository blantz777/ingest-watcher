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

import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.Assertions.assertTimeoutPreemptively;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.startsWith;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import ch.qos.logback.classic.Level;
import java.time.Duration;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import net.blantz.ingest.LogCapture;
import net.blantz.ingest.afm.DocumentAnnotator.Annotation;
import org.junit.jupiter.api.Test;

class DocumentAnnotatorEdgeTest {

  private final RouterAppleClient client = mock(RouterAppleClient.class);

  private static RouterAppleClient.Reply reply(RouterAppleClient.Outcome outcome, String text) {
    return new RouterAppleClient.Reply(outcome, Optional.ofNullable(text));
  }

  private void answers(RouterAppleClient.Reply summary, RouterAppleClient.Reply keywords) {
    when(client.reply(startsWith("Summarize"))).thenReturn(summary);
    when(client.reply(startsWith("Which proper names"))).thenReturn(keywords);
  }

  private DocumentAnnotator annotator(long intervalMs) {
    return new DocumentAnnotator(client, true, "memory-alpha, ,", intervalMs);
  }

  @Test
  void blankEntriesInTheExclusionListExcludeNothing() {
    answers(
        reply(RouterAppleClient.Outcome.ANSWERED, "A."),
        reply(RouterAppleClient.Outcome.ANSWERED, "b"));

    assertThat(annotator(0).annotate("", "passage")).isEqualTo(new Annotation("A.", "b"));
    assertThat(annotator(0).annotates("")).isTrue();
  }

  @Test
  void aMissingFieldIsLoggedWithWhyAndACompleteAnswerIsNot() {
    try (LogCapture logs = LogCapture.of(DocumentAnnotator.class)) {
      answers(
          reply(RouterAppleClient.Outcome.REFUSED, null),
          reply(RouterAppleClient.Outcome.ANSWERED, "b"));
      annotator(0).annotate("npr", "one");
      answers(
          reply(RouterAppleClient.Outcome.ANSWERED, "A."),
          reply(RouterAppleClient.Outcome.UNAVAILABLE, null));
      annotator(0).annotate("npr", "two");
      answers(
          reply(RouterAppleClient.Outcome.ANSWERED, "A."),
          reply(RouterAppleClient.Outcome.ANSWERED, null));
      annotator(0).annotate("npr", "three");
      answers(
          reply(RouterAppleClient.Outcome.ANSWERED, "A."),
          reply(RouterAppleClient.Outcome.ANSWERED, "b"));
      annotator(0).annotate("npr", "four");

      assertThat(logs.messages(Level.DEBUG))
          .containsExactly(
              "DocumentAnnotator: npr -- summary refused, keywords ok",
              "DocumentAnnotator: npr -- summary ok, keywords not reached",
              "DocumentAnnotator: npr -- summary ok, keywords none");
    }
  }

  @Test
  void aCallLaterThanTheIntervalDoesNotWait() {
    when(client.reply(any()))
        .thenAnswer(
            inv -> {
              Thread.sleep(5);
              return reply(RouterAppleClient.Outcome.ANSWERED, "x");
            });
    DocumentAnnotator unpaced = annotator(0);

    unpaced.annotate("npr", "one");
    unpaced.annotate("npr", "two");

    verify(client, times(4)).reply(any());
  }

  @Test
  void thePaceLockIsReleasedForOtherThreads() throws Exception {
    answers(
        reply(RouterAppleClient.Outcome.ANSWERED, "A."),
        reply(RouterAppleClient.Outcome.ANSWERED, "b"));
    DocumentAnnotator shared = annotator(0);
    shared.annotate("npr", "one");

    Annotation other =
        CompletableFuture.supplyAsync(() -> shared.annotate("npr", "two")).get(5, TimeUnit.SECONDS);

    assertThat(other).isEqualTo(new Annotation("A.", "b"));
  }

  @Test
  void aKeywordOfExactlyTheLongestLengthIsKept() {
    String sixty = "k".repeat(DocumentAnnotator.MAX_KEYWORD_CHARS);
    assertThat(DocumentAnnotator.cleanKeywords(sixty + ", " + sixty + "x")).isEqualTo(sixty);
  }

  @Test
  void theFirstCallIsNeverHeldBackByTheMinimumInterval() {
    answers(reply(RouterAppleClient.Outcome.UNAVAILABLE, null), reply(null, null));
    // 31 years between calls: only a first call that waited for it would still be sleeping.
    DocumentAnnotator annotator = annotator(1_000_000_000_000L);

    assertTimeoutPreemptively(Duration.ofSeconds(5), () -> annotator.annotate("npr", "one"));
  }
}
