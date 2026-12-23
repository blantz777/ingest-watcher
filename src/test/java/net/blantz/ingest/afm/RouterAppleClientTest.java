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

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.sun.net.httpserver.HttpServer;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

class RouterAppleClientTest {

  private HttpServer server;
  private final AtomicReference<String> requestBody = new AtomicReference<>();
  private volatile int status = 200;
  private volatile String reply = "";
  private volatile long delayMs;

  @BeforeEach
  void start() throws IOException {
    server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
    server.createContext(
        "/v1/chat/completions",
        exchange -> {
          requestBody.set(
              new String(exchange.getRequestBody().readAllBytes(), StandardCharsets.UTF_8));
          try {
            Thread.sleep(delayMs);
          } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
          }
          byte[] out = reply.getBytes(StandardCharsets.UTF_8);
          exchange.sendResponseHeaders(status, out.length == 0 ? -1 : out.length);
          if (out.length > 0) exchange.getResponseBody().write(out);
          exchange.close();
        });
    server.start();
  }

  @AfterEach
  void stop() {
    server.stop(0);
  }

  private RouterAppleClient client(long timeoutSeconds) {
    return new RouterAppleClient(
        "http://127.0.0.1:" + server.getAddress().getPort() + "//", "apple", timeoutSeconds);
  }

  private static String answer(String content) {
    return "{\"choices\":[{\"message\":{\"role\":\"assistant\",\"content\":" + content + "}}]}";
  }

  @Test
  void postsOneUnstreamedUserMessageToTheAppleAliasAndReturnsTheAnswer() throws Exception {
    reply = answer("\"Namor, Dorma\"");

    assertThat(client(5).ask("Which names?")).contains("Namor, Dorma");

    JsonNode sent = new ObjectMapper().readTree(requestBody.get());
    assertThat(sent.path("model").asText()).isEqualTo("apple");
    assertThat(sent.path("stream").asBoolean(true)).isFalse();
    assertThat(sent.path("max_tokens").asInt()).isEqualTo(RouterAppleClient.MAX_TOKENS);
    assertThat(sent.path("messages").get(0).path("role").asText()).isEqualTo("user");
    assertThat(sent.path("messages").get(0).path("content").asText()).isEqualTo("Which names?");
  }

  @Test
  void outcomesTellARefusalFromAnOutage() {
    reply =
        "{\"choices\":[{\"message\":{\"role\":\"assistant\",\"content\":\"\"},"
            + "\"finish_reason\":\"content_filter\"}]}";
    assertThat(client(5).reply("q").outcome()).isEqualTo(RouterAppleClient.Outcome.REFUSED);
    assertThat(client(5).ask("q")).isEmpty();

    reply = answer("\"ok\"");
    assertThat(client(5).reply("q"))
        .isEqualTo(
            new RouterAppleClient.Reply(
                RouterAppleClient.Outcome.ANSWERED, java.util.Optional.of("ok")));

    status = 500;
    reply = "{\"error\":\"No healthy Apple model backend\"}";
    assertThat(client(5).reply("q").outcome()).isEqualTo(RouterAppleClient.Outcome.UNAVAILABLE);

    status = 200;
    reply = answer("\"late\"");
    delayMs = 1500;
    assertThat(client(1).reply("q").outcome()).isEqualTo(RouterAppleClient.Outcome.UNAVAILABLE);
  }

  @Test
  void anErrorStatusIsNoAnswer() {
    status = 503;
    reply = "{\"error\":\"no healthy apple backend\"}";
    assertThat(client(5).ask("q")).isEmpty();
  }

  @Test
  void aBlankMissingOrNonTextAnswerIsNoAnswer() {
    reply = answer("\"  \"");
    assertThat(client(5).ask("q")).isEmpty();
    reply = answer("null");
    assertThat(client(5).ask("q")).isEmpty();
    reply = "{\"choices\":[]}";
    assertThat(client(5).ask("q")).isEmpty();
  }

  @Test
  void unreadableJsonOrATimeoutIsNoAnswer() {
    reply = "not json";
    assertThat(client(5).ask("q")).isEmpty();

    reply = answer("\"late\"");
    delayMs = 1500;
    assertThat(client(1).ask("q")).isEmpty();
  }

  @Test
  void anInterruptedCallIsNoAnswerAndKeepsTheInterrupt() {
    reply = answer("\"x\"");
    Thread.currentThread().interrupt();
    try {
      assertThat(client(5).ask("q")).isEmpty();
      assertThat(Thread.currentThread().isInterrupted()).isTrue();
    } finally {
      Thread.interrupted();
    }
  }
}
