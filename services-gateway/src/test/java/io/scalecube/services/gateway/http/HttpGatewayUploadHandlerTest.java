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
import java.util.concurrent.atomic.AtomicInteger;
import okhttp3.MediaType;
import okhttp3.MultipartBody;
import okhttp3.OkHttpClient;
import okhttp3.Request;
import okhttp3.RequestBody;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import reactor.netty.http.server.HttpServerRequest;

/** File uploads must go through the message handler, like any other request. */
class HttpGatewayUploadHandlerTest {

  // big enough to be sent to the service in several chunks
  private static final byte[] CONTENT = new byte[1024 * 1024];

  private final AtomicInteger serviceCalls = new AtomicInteger();

  private Microservices gateway;

  @AfterEach
  void afterEach() {
    if (gateway != null) {
      gateway.close();
    }
  }

  @Test
  void handlerIsCalledOncePerUpload() throws Exception {
    final var mapCalls = new AtomicInteger();
    final var requestCalls = new AtomicInteger();
    startGateway(
        new HttpGatewayMessageHandler() {
          @Override
          public ServiceMessage mapMessage(HttpServerRequest request, ServiceMessage message) {
            mapCalls.incrementAndGet();
            return ServiceMessage.from(message).header("tenant", "acme").build();
          }

          @Override
          public void onRequest(
              HttpServerRequest request, ByteBuf content, ServiceMessage message) {
            requestCalls.incrementAndGet();
          }
        });

    assertEquals("200 \"acme " + CONTENT.length + "\"", upload());
    assertEquals(1, mapCalls.get(), "mapMessage calls");
    assertEquals(1, requestCalls.get(), "onRequest calls");
  }

  @Test
  void handlerCanRejectUpload() throws Exception {
    startGateway(
        new HttpGatewayMessageHandler() {
          @Override
          public void onRequest(
              HttpServerRequest request, ByteBuf content, ServiceMessage message) {
            throw new ForbiddenException("Upload is not allowed");
          }
        });

    assertEquals("403", upload().substring(0, 3), "response.code");
    assertEquals(0, serviceCalls.get(), "service calls");
  }

  private void startGateway(HttpGatewayMessageHandler handler) {
    gateway =
        Microservices.start(
            new Context()
                .gateway(() -> HttpGateway.builder().id("HTTP").messageHandler(handler).build())
                .services(new UploadServiceImpl()));
  }

  private String upload() throws IOException {
    final var body =
        new MultipartBody.Builder()
            .setType(MultipartBody.FORM)
            .addFormDataPart(
                "file", "a.txt", RequestBody.create(CONTENT, MediaType.get("application/text")))
            .build();
    final var request =
        new Request.Builder()
            .url("http://localhost:" + gateway.gateway("HTTP").address().port() + "/files/upload")
            .post(body)
            .build();
    try (var response = new OkHttpClient().newCall(request).execute()) {
      return response.code() + " " + response.body().string();
    }
  }

  @Service("files")
  public interface UploadService {

    @RequestType(byte[].class)
    @ServiceMethod
    Mono<String> upload(Flux<byte[]> file);
  }

  private class UploadServiceImpl implements UploadService {

    @Override
    public Mono<String> upload(Flux<byte[]> file) {
      serviceCalls.incrementAndGet();
      return RequestContext.deferContextual()
          .flatMap(
              context ->
                  file.reduce(0, (size, chunk) -> size + chunk.length)
                      .map(size -> context.header("tenant") + " " + size));
    }
  }
}
