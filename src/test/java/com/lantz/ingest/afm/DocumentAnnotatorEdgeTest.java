package com.lantz.ingest.afm;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.startsWith;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import ch.qos.logback.classic.Level;
import com.lantz.ingest.LogCapture;
import com.lantz.ingest.afm.DocumentAnnotator.Annotation;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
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
}
