package com.lantz.ingest.afm;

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
 * Apple backend. Every failure (router down, no healthy Apple backend, refusal under memory
 * pressure, an empty answer) comes back as an empty answer: the caller skips the fields.
 */
@Component
public class RouterAppleClient {

  private static final Logger log = LoggerFactory.getLogger(RouterAppleClient.class);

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
        return Optional.empty();
      }
      final JsonNode content =
          mapper.readTree(response.body()).path("choices").path(0).path("message").path("content");
      return content.isTextual() && !content.asText().isBlank()
          ? Optional.of(content.asText())
          : Optional.empty();
    } catch (IOException e) {
      log.debug("RouterAppleClient: {} failed -- {}", uri, e.getMessage());
      return Optional.empty();
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
      return Optional.empty();
    }
  }
}
