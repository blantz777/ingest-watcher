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
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.startsWith;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import dev.langchain4j.data.document.Metadata;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import net.blantz.ingest.afm.DocumentAnnotator.Annotation;
import net.blantz.rag.RagContract;
import org.junit.jupiter.api.Test;

class DocumentAnnotatorTest {

  private final RouterAppleClient client = mock(RouterAppleClient.class);

  private DocumentAnnotator annotator(boolean enabled, long intervalMs) {
    return new DocumentAnnotator(client, enabled, " memory-alpha , ,wookieepedia", intervalMs);
  }

  private static RouterAppleClient.Reply answered(String text) {
    return new RouterAppleClient.Reply(
        RouterAppleClient.Outcome.ANSWERED, Optional.ofNullable(text));
  }

  private void answers(String summary, String keywords) {
    when(client.reply(startsWith("Summarize"))).thenReturn(answered(summary));
    when(client.reply(startsWith("Which proper names"))).thenReturn(answered(keywords));
  }

  @Test
  void asksForASummaryAndKeywordsAndTidiesBoth() {
    answers("**Summary:** \"Dorma is an Atlantean\nloved by Namor.\"", "Keywords: Namor, Dorma");

    Annotation a = annotator(true, 0).annotate("npr", "Dorma was an Atlantean...");

    assertThat(a)
        .isEqualTo(new Annotation("Dorma is an Atlantean loved by Namor.", "Namor, Dorma"));
  }

  @Test
  void sendsThePassageAfterThePromptCappedInLength() {
    List<String> prompts = new ArrayList<>();
    when(client.reply(any()))
        .thenAnswer(
            inv -> {
              prompts.add(inv.getArgument(0));
              return answered("x");
            });

    annotator(true, 0).annotate("npr", "y".repeat(DocumentAnnotator.MAX_PASSAGE_CHARS + 50));

    assertThat(prompts)
        .containsExactly(
            DocumentAnnotator.SUMMARY_PROMPT + "y".repeat(DocumentAnnotator.MAX_PASSAGE_CHARS),
            DocumentAnnotator.KEYWORDS_PROMPT + "y".repeat(DocumentAnnotator.MAX_PASSAGE_CHARS));
  }

  @Test
  void aFailedOrEmptyAnswerLeavesThatFieldOut() {
    answers(null, "**");
    assertThat(annotator(true, 0).annotate("npr", "text")).isEqualTo(Annotation.NONE);

    answers("A summary.", null);
    assertThat(annotator(true, 0).annotate("npr", "text"))
        .isEqualTo(new Annotation("A summary.", null));

    answers(null, "fox");
    assertThat(annotator(true, 0).annotate("npr", "text")).isEqualTo(new Annotation(null, "fox"));
  }

  @Test
  void anUnreachableModelIsMissedAndTheKeywordsAreNotAsked() {
    when(client.reply(startsWith("Summarize")))
        .thenReturn(RouterAppleClient.Reply.of(RouterAppleClient.Outcome.UNAVAILABLE));
    assertThat(annotator(true, 0).annotate("npr", "text"))
        .isEqualTo(new Annotation(null, null, true));
    verify(client, never()).reply(startsWith("Which proper names"));
  }

  @Test
  void aRefusalIsNotMissedButAnUnreachableKeywordsCallIs() {
    when(client.reply(startsWith("Summarize")))
        .thenReturn(RouterAppleClient.Reply.of(RouterAppleClient.Outcome.REFUSED));
    when(client.reply(startsWith("Which proper names"))).thenReturn(answered("Namor"));
    assertThat(annotator(true, 0).annotate("npr", "text"))
        .isEqualTo(new Annotation(null, "Namor", false));

    when(client.reply(startsWith("Summarize"))).thenReturn(answered("A."));
    when(client.reply(startsWith("Which proper names")))
        .thenReturn(RouterAppleClient.Reply.of(RouterAppleClient.Outcome.UNAVAILABLE));
    assertThat(annotator(true, 0).annotate("npr", "text"))
        .isEqualTo(new Annotation("A.", null, true));
    assertThat(annotator(true, 0).annotates("npr")).isTrue();
    assertThat(annotator(true, 0).annotates("wookieepedia")).isFalse();
    assertThat(annotator(false, 0).annotates("npr")).isFalse();
  }

  @Test
  void neverAsksWhenOffForExcludedSourcesOrForABlankPassage() {
    assertThat(annotator(false, 0).annotate("npr", "text")).isEqualTo(Annotation.NONE);
    assertThat(annotator(true, 0).annotate("wookieepedia", "text")).isEqualTo(Annotation.NONE);
    assertThat(annotator(true, 0).annotate("memory-alpha", "text")).isEqualTo(Annotation.NONE);
    assertThat(annotator(true, 0).annotate("npr", "  \n")).isEqualTo(Annotation.NONE);
    assertThat(DocumentAnnotator.disabled().annotate("npr", "text")).isEqualTo(Annotation.NONE);
    verify(client, never()).reply(any());
  }

  @Test
  void callsStartAtLeastTheMinimumIntervalApart() {
    answers("A.", "b");
    DocumentAnnotator paced = annotator(true, 60);

    long start = System.nanoTime();
    paced.annotate("npr", "one");
    paced.annotate("npr", "two");
    long elapsedMs = (System.nanoTime() - start) / 1_000_000;

    // Four calls, three gaps of at least 60 ms.
    assertThat(elapsedMs).isGreaterThanOrEqualTo(180);
    verify(client, times(4)).reply(any());
  }

  @Test
  void anInterruptedWaitGivesUpWaitingAndKeepsTheInterrupt() {
    answers("A.", "b");
    DocumentAnnotator paced = annotator(true, 60_000);
    Thread.currentThread().interrupt();
    try {
      // The first call never waits; the second one would wait a minute but is interrupted.
      assertThat(paced.annotate("npr", "one")).isEqualTo(new Annotation("A.", "b"));
      assertThat(Thread.currentThread().isInterrupted()).isTrue();
    } finally {
      Thread.interrupted();
    }
  }

  @Test
  void cleanSummaryStripsLabelsQuotesAndLongTails() {
    assertThat(DocumentAnnotator.cleanSummary("About: The MG9 launcher."))
        .isEqualTo("The MG9 launcher.");
    assertThat(DocumentAnnotator.cleanSummary("“Quoted.”")).isEqualTo("Quoted.");
    assertThat(DocumentAnnotator.cleanSummary("  ** **  ")).isNull();
    assertThat(DocumentAnnotator.cleanSummary("w ".repeat(400)))
        .hasSizeLessThanOrEqualTo(DocumentAnnotator.MAX_SUMMARY_CHARS);
  }

  @Test
  void cleanKeywordsSplitsDedupesAndCaps() {
    assertThat(DocumentAnnotator.cleanKeywords("- Namor\n- Krang\n1. Dorma; namor, \"Atlantis\""))
        .isEqualTo("Namor, Krang, Dorma, Atlantis");
    assertThat(DocumentAnnotator.cleanKeywords("a, b, c, d, e, f, g, h"))
        .isEqualTo("a, b, c, d, e, f");
    assertThat(DocumentAnnotator.cleanKeywords("3M, 1984, " + "x".repeat(61)))
        .isEqualTo("3M, 1984");
    assertThat(DocumentAnnotator.cleanKeywords("Terms: , ,")).isNull();
  }

  @Test
  void theAnswersClosingPeriodIsDroppedButAbbreviationsKeepTheirs() {
    assertThat(
            DocumentAnnotator.cleanKeywords(
                "Jonathan Rinderknecht, Palisades Fire, U.N., Senate, Cambridge Dictionary."))
        .isEqualTo("Jonathan Rinderknecht, Palisades Fire, U.N., Senate, Cambridge Dictionary");
    assertThat(DocumentAnnotator.cleanKeywords("Washington D.C.")).isEqualTo("Washington D.C.");
    assertThat(DocumentAnnotator.cleanKeywords(".")).isNull();
  }

  @Test
  void headlineLabelsTheSentenceRepeatsAreDroppedOthersKept() {
    assertThat(
            DocumentAnnotator.cleanSummary(
                "U.N. talks: Killer robots: U.N. talks fall short of hopes for binding rules."))
        .isEqualTo("Killer robots: U.N. talks fall short of hopes for binding rules.");
    assertThat(DocumentAnnotator.cleanSummary("Star Wars: The Kessel Run was a smuggling route."))
        .isEqualTo("Star Wars: The Kessel Run was a smuggling route.");
    assertThat(DocumentAnnotator.cleanSummary("Fox: the fox: the fox jumps."))
        .isEqualTo("the fox jumps.");
    assertThat(DocumentAnnotator.cleanSummary("No label here.")).isEqualTo("No label here.");
  }

  @Test
  void annotationAddsOnlyThePresentFields() {
    Metadata both = new Annotation("S.", "k").addTo(new Metadata());
    assertThat(both.getString(RagContract.SUMMARY)).isEqualTo("S.");
    assertThat(both.getString(RagContract.KEYWORDS)).isEqualTo("k");

    Metadata none = Annotation.NONE.addTo(new Metadata().put("x", "y"));
    assertThat(none.containsKey(RagContract.SUMMARY)).isFalse();
    assertThat(none.containsKey(RagContract.KEYWORDS)).isFalse();
  }
}
