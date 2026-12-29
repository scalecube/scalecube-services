package io.scalecube.services.gateway.websocket;

import static org.junit.jupiter.api.Assertions.assertEquals;

import io.scalecube.services.Microservices;
import io.scalecube.services.Microservices.Context;
import io.scalecube.services.annotations.Service;
import io.scalecube.services.annotations.ServiceMethod;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.WebSocket;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Test;
import reactor.core.publisher.Mono;

class WebsocketFragmentedMessageTest {

  @Test
  void messageSplitIntoSeveralFramesIsHandled() {
    try (var microservices =
        Microservices.start(
            new Context()
                .gateway(() -> WebsocketGateway.builder().id("WS").build())
                .services((LengthService) data -> Mono.just(data.length())))) {
      final var port = microservices.gateway("WS").address().port();
      final var reply = new CompletableFuture<String>();
      final var webSocket =
          HttpClient.newHttpClient()
              .newWebSocketBuilder()
              .buildAsync(
                  URI.create("ws://localhost:" + port),
                  new WebSocket.Listener() {
                    @Override
                    public CompletionStage<?> onText(
                        WebSocket webSocket, CharSequence data, boolean last) {
                      reply.complete(data.toString());
                      return null;
                    }
                  })
              .join();

      try {
        // the JDK client sends a message over 16 KB as several frames
        final var data = "x".repeat(20_000);
        webSocket
            .sendText("{\"q\":\"v1/length/length\",\"sid\":1,\"d\":\"" + data + "\"}", true)
            .join();

        assertEquals(
            "{\"q\":\"v1/length/length\",\"sid\":1,\"d\":20000}",
            reply.orTimeout(5, TimeUnit.SECONDS).join());
      } finally {
        webSocket.abort();
      }
    }
  }

  @Service("v1/length")
  public interface LengthService {

    @ServiceMethod
    Mono<Integer> length(String data);
  }
}
