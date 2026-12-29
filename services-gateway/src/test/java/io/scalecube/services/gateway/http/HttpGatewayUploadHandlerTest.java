package io.scalecube.services.gateway.http;

import static org.junit.jupiter.api.Assertions.assertEquals;

import io.netty.buffer.ByteBuf;
import io.scalecube.services.Microservices;
import io.scalecube.services.Microservices.Context;
import io.scalecube.services.RequestContext;
import io.scalecube.services.annotations.RequestType;
import io.scalecube.services.annotations.Service;
import io.scalecube.services.annotations.ServiceMethod;
import io.scalecube.services.api.ServiceMessage;
import io.scalecube.services.exceptions.ForbiddenException;
import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import okhttp3.MultipartBody;
import okhttp3.OkHttpClient;
import okhttp3.Request;
import okhttp3.RequestBody;
import org.junit.jupiter.api.Test;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import reactor.netty.http.server.HttpServerRequest;

/** File uploads must go through the message handler, like any other request. */
class HttpGatewayUploadHandlerTest {

  // big enough to be sent to the service in several chunks
  private static final byte[] CONTENT = new byte[1024 * 1024];

  @Test
  void handlerIsCalledOncePerUpload() throws Exception {
    final var calls = new ArrayList<String>();
    final var response =
        upload(
            new HttpGatewayMessageHandler() {
              @Override
              public ServiceMessage mapMessage(HttpServerRequest request, ServiceMessage message) {
                calls.add("mapMessage");
                return ServiceMessage.from(message).header("tenant", "acme").build();
              }

              @Override
              public void onRequest(
                  HttpServerRequest request, ByteBuf content, ServiceMessage message) {
                calls.add("onRequest");
              }
            });

    assertEquals("200 \"acme " + CONTENT.length + "\"", response);
    assertEquals(List.of("mapMessage", "onRequest"), calls);
  }

  @Test
  void handlerCanRejectUpload() throws Exception {
    final var response =
        upload(
            new HttpGatewayMessageHandler() {
              @Override
              public void onRequest(
                  HttpServerRequest request, ByteBuf content, ServiceMessage message) {
                throw new ForbiddenException("Upload is not allowed");
              }
            });

    assertEquals("403", response.substring(0, 3), "response.code");
  }

  private static String upload(HttpGatewayMessageHandler handler) throws IOException {
    final UploadService service =
        file ->
            RequestContext.deferContextual()
                .flatMap(
                    context ->
                        file.reduce(0, (size, chunk) -> size + chunk.length)
                            .map(size -> context.header("tenant") + " " + size));

    try (var gateway =
        Microservices.start(
            new Context()
                .gateway(() -> HttpGateway.builder().id("HTTP").messageHandler(handler).build())
                .services(service))) {
      final var port = gateway.gateway("HTTP").address().port();
      final var body =
          new MultipartBody.Builder()
              .setType(MultipartBody.FORM)
              .addFormDataPart("file", "a.txt", RequestBody.create(CONTENT))
              .build();
      final var request =
          new Request.Builder()
              .url("http://localhost:" + port + "/files/upload")
              .post(body)
              .build();
      try (var response = new OkHttpClient().newCall(request).execute()) {
        return response.code() + " " + response.body().string();
      }
    }
  }

  @Service("files")
  public interface UploadService {

    @RequestType(byte[].class)
    @ServiceMethod
    Mono<String> upload(Flux<byte[]> file);
  }
}
