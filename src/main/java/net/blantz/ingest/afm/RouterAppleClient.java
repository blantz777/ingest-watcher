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

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.io.IOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.util.Optional;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

/**
 * Asks the router's {@code apple} model (Apple's on-device model, served by {@code fm serve} on
 * defiant or shuttle) one plain-text question through its OpenAI Chat Completions API. mini3 is an
 * Intel Mac with no on-device model, so the call goes over the LAN to the router, which picks the
 * Apple backend. {@link #reply} says how a question went: answered, refused by the model's safety
 * guardrails (the router answers {@code finish_reason: content_filter}, Ai-router#26), or not
 * reached (router down, no healthy Apple backend, an HTTP error or timeout). Only the last is worth
 * asking again later ({@link AnnotationBackfill}).
 */
@Component
public class RouterAppleClient {

  private static final Logger log = LoggerFactory.getLogger(RouterAppleClient.class);

  /** How a question went. */
  public enum Outcome {
    /** The model answered (its text may still be blank). */
    ANSWERED,
    /** The model's safety guardrails refused the prompt: asking again gets the same. */
    REFUSED,
    /** No answer reached us: worth asking again later. */
    UNAVAILABLE
  }

  /**
   * One question's result.
   *
   * @param outcome how it went
   * @param text the answer's text, when there is a non-blank one
   */
  public record Reply(Outcome outcome, Optional<String> text) {

    static Reply of(final Outcome outcome) {
      return new Reply(outcome, Optional.empty());
    }
  }

  /** Enough for a 25-word sentence or six keywords; plain-text answers stay well under it. */
  static final int MAX_TOKENS = 120;

  private final ObjectMapper mapper = new ObjectMapper();
  private final HttpClient http;
  private final URI uri;
  private final String model;
  private final Duration timeout;

  /**
   * Creates the client.
   *
   * @param routerUrl the router's base URL ({@code ingest.afm.url}, by default {@code
   *     cluster.router.url})
   * @param model the router model alias to ask ({@code ingest.afm.model}, {@code apple})
   * @param timeoutSeconds how long one answer may take ({@code ingest.afm.timeout-seconds})
   */
  public RouterAppleClient(
      @Value("${ingest.afm.url}") final String routerUrl,
      @Value("${ingest.afm.model:apple}") final String model,
      @Value("${ingest.afm.timeout-seconds:30}") final long timeoutSeconds) {
    this.timeout = Duration.ofSeconds(timeoutSeconds);
    this.http = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(5)).build();
    this.uri = URI.create(routerUrl.replaceAll("/+$", "") + "/v1/chat/completions");
    this.model = model;
  }

  /**
   * Asks one question as a single user message, without streaming.
   *
   * @param prompt the whole prompt (instruction and passage)
   * @return the answer's text, or empty on any failure or a blank answer
   */
  public Optional<String> ask(final String prompt) {
    return reply(prompt).text();
  }

  /**
   * Asks one question as a single user message, without streaming, and says how it went.
   *
   * @param prompt the whole prompt (instruction and passage)
   * @return the outcome and the answer's text
   */
  public Reply reply(final String prompt) {
    final ObjectNode body = mapper.createObjectNode();
    body.put("model", model);
    body.put("stream", false);
    body.put("max_tokens", MAX_TOKENS);
    body.putArray("messages").addObject().put("role", "user").put("content", prompt);
    final HttpRequest request =
        HttpRequest.newBuilder(uri)
            .timeout(timeout)
            .header("Content-Type", "application/json")
            .POST(HttpRequest.BodyPublishers.ofString(body.toString()))
            .build();
    try {
      final HttpResponse<String> response =
          http.send(request, HttpResponse.BodyHandlers.ofString());
      if (response.statusCode() / 100 != 2) {
        log.debug("RouterAppleClient: HTTP {} from {}", response.statusCode(), uri);
        return Reply.of(Outcome.UNAVAILABLE);
      }
      final JsonNode choice = mapper.readTree(response.body()).path("choices").path(0);
      if ("content_filter".equals(choice.path("finish_reason").asText())) {
        return Reply.of(Outcome.REFUSED);
      }
      final JsonNode content = choice.path("message").path("content");
      return new Reply(
          Outcome.ANSWERED,
          content.isTextual() && !content.asText().isBlank()
              ? Optional.of(content.asText())
              : Optional.empty());
    } catch (IOException e) {
      log.debug("RouterAppleClient: {} failed -- {}", uri, e.getMessage());
      return Reply.of(Outcome.UNAVAILABLE);
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
      return Reply.of(Outcome.UNAVAILABLE);
    }
  }
}
