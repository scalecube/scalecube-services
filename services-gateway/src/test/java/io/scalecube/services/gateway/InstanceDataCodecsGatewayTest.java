package io.scalecube.services.gateway;

import static io.scalecube.services.gateway.GatewayErrorMapperImpl.ERROR_MAPPER;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.fasterxml.jackson.annotation.JsonAutoDetect;
import com.fasterxml.jackson.annotation.JsonInclude;
import com.fasterxml.jackson.annotation.PropertyAccessor;
import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.PropertyNamingStrategies;
import com.fasterxml.jackson.databind.PropertyNamingStrategy;
import com.fasterxml.jackson.databind.SerializationFeature;
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;
import io.netty.buffer.ByteBuf;
import io.netty.buffer.ByteBufInputStream;
import io.scalecube.services.Address;
import io.scalecube.services.Microservices;
import io.scalecube.services.Microservices.Context;
import io.scalecube.services.ServiceCall;
import io.scalecube.services.ServiceInfo;
import io.scalecube.services.annotations.Service;
import io.scalecube.services.annotations.ServiceMethod;
import io.scalecube.services.api.ErrorData;
import io.scalecube.services.api.ServiceMessage;
import io.scalecube.services.discovery.ScalecubeServiceDiscovery;
import io.scalecube.services.exceptions.BadRequestException;
import io.scalecube.services.gateway.client.http.HttpGatewayClientTransport;
import io.scalecube.services.gateway.client.websocket.WebsocketGatewayClientTransport;
import io.scalecube.services.gateway.http.HttpGateway;
import io.scalecube.services.gateway.http.HttpGatewayMessageHandler;
import io.scalecube.services.gateway.websocket.WebsocketGateway;
import io.scalecube.services.routing.StaticAddressRouter;
import io.scalecube.services.transport.api.DataCodec;
import io.scalecube.services.transport.api.ServiceMessageDataDecoder;
import io.scalecube.services.transport.jackson.JacksonCodec;
import io.scalecube.services.transport.rsocket.RSocketServiceTransport;
import io.scalecube.transport.netty.websocket.WebsocketTransportFactory;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.atomic.AtomicReference;
import okhttp3.MediaType;
import okhttp3.OkHttpClient;
import okhttp3.Request;
import okhttp3.RequestBody;
import okhttp3.Response;
import org.junit.jupiter.api.Test;
import reactor.core.publisher.Mono;
import reactor.netty.http.server.HttpServerResponse;
import reactor.test.StepVerifier;

class InstanceDataCodecsGatewayTest {

  private static final Duration TIMEOUT = Duration.ofSeconds(3);

  @Test
  void httpGatewayAndClientsUseInstanceCodecsAndHandlerDecodesErrorPayload() throws Exception {
    final DataCodec snakeCodec = new JacksonCodec(customMapper(PropertyNamingStrategies.SNAKE_CASE));
    final AtomicReference<ErrorData> decodedViaDecoderRef = new AtomicReference<>();
    final AtomicReference<ErrorData> decodedViaCodecRef = new AtomicReference<>();
    final AtomicReference<ErrorData> decodedViaDefaultCodecRef = new AtomicReference<>();
    final AtomicReference<Integer> refCntDuringHook = new AtomicReference<>();

    try (var snakeGateway =
            Microservices.start(
                new Context()
                    .dataCodecs(snakeCodec)
                    .discovery(
                        endpoint ->
                            new ScalecubeServiceDiscovery()
                                .transport(
                                    cfg -> cfg.transportFactory(new WebsocketTransportFactory()))
                                .options(opts -> opts.metadata(endpoint)))
                    .transport(RSocketServiceTransport::new)
                    .gateway(
                        () ->
                            HttpGateway.builder()
                                .id("HTTP")
                                .errorMapper(ERROR_MAPPER)
                                .messageHandler(
                                    (dataDecoder, dataCodecs) ->
                                        new HttpGatewayMessageHandler() {
                                          @Override
                                          public void onError(
                                              HttpServerResponse response,
                                              ByteBuf content,
                                              ServiceMessage message) {
                                            refCntDuringHook.set(content.refCnt());
                                            final ServiceMessage decoded =
                                                dataDecoder.copyData(message, ErrorData.class);
                                            decodedViaDecoderRef.set(decoded.data());

                                            try (var in =
                                                new ByteBufInputStream(content.duplicate())) {
                                              final DataCodec instanceJson =
                                                  DataCodec.getInstance(
                                                      dataCodecs, message.dataFormatOrDefault());
                                              decodedViaCodecRef.set(
                                                  (ErrorData)
                                                      instanceJson.decode(in, ErrorData.class));
                                            } catch (Exception e) {
                                              throw new RuntimeException(e);
                                            }

                                            try (var in =
                                                new ByteBufInputStream(content.duplicate())) {
                                              final DataCodec defaultJson =
                                                  DataCodec.getInstance(
                                                      DataCodec.defaults(), "application/json");
                                              decodedViaDefaultCodecRef.set(
                                                  (ErrorData)
                                                      defaultJson.decode(in, ErrorData.class));
                                            } catch (Exception e) {
                                              throw new RuntimeException(e);
                                            }
                                          }
                                        })
                                .build()));
        var snakeBackend =
            Microservices.start(
                new Context()
                    .dataCodecs(snakeCodec)
                    .discovery(
                        endpoint ->
                            new ScalecubeServiceDiscovery()
                                .transport(
                                    cfg -> cfg.transportFactory(new WebsocketTransportFactory()))
                                .options(opts -> opts.metadata(endpoint))
                                .membership(
                                    opts ->
                                        opts.seedMembers(
                                            snakeGateway.discoveryAddress().toString())))
                    .transport(RSocketServiceTransport::new)
                    .services(new GatewayCodecServiceImpl())
                    .services(
                        ServiceInfo.fromServiceInstance(new ErrorServiceImpl())
                            .errorMapper(ERROR_MAPPER)
                            .build()));
        var defaultGateway =
            Microservices.start(
                new Context()
                    .gateway(() -> HttpGateway.builder().id("HTTP").errorMapper(ERROR_MAPPER).build())
                    .services(new GatewayCodecServiceImpl())
                    .services(
                        ServiceInfo.fromServiceInstance(new ErrorServiceImpl())
                            .errorMapper(ERROR_MAPPER)
                            .build()))) {

      final Address snakeAddr = snakeGateway.gateway("HTTP").address();
      final Address defaultAddr = defaultGateway.gateway("HTTP").address();

      // Raw HTTP call verifies snake gateway encodes response with snakeCodec while default uses defaults
      final OkHttpClient http = new OkHttpClient();
      try (Response resp =
          http.newCall(
                  new Request.Builder()
                      .url("http://localhost:" + snakeAddr.port() + "/v1/gw/echo")
                      .post(
                          RequestBody.create(
                              "{\"item_name\":\"alice\"}", MediaType.get("application/json")))
                      .build())
              .execute()) {
        assertEquals(200, resp.code());
        assertEquals("{\"reply_text\":\"gw:alice\"}", resp.body().string());
      }

      try (Response resp =
          http.newCall(
                  new Request.Builder()
                      .url("http://localhost:" + defaultAddr.port() + "/v1/gw/echo")
                      .post(
                          RequestBody.create(
                              "{\"itemName\":\"bob\"}", MediaType.get("application/json")))
                      .build())
              .execute()) {
        assertEquals(200, resp.code());
        assertEquals("{\"replyText\":\"gw:bob\"}", resp.body().string());
      }

      // Gateway error handler decodes error payload from remote backend with instance's snakeCodec (Pattern 5)
      try (Response resp =
          http.newCall(
                  new Request.Builder()
                      .url("http://localhost:" + snakeAddr.port() + "/v1/gw/fail")
                      .post(RequestBody.create("", MediaType.get("application/json")))
                      .build())
              .execute()) {
        assertEquals(400, resp.code());
        final String body = resp.body().string();
        assertTrue(body.contains("\"error_code\":400"), "unexpected error body: " + body);
        assertTrue(
            body.contains("\"error_message\":\"bad snake request\""),
            "unexpected error body: " + body);
      }

      assertTrue(refCntDuringHook.get() > 0, "content must remain readable during onError hook");
      assertNotNull(decodedViaDecoderRef.get());
      assertEquals(400, decodedViaDecoderRef.get().getErrorCode());
      assertEquals("bad snake request", decodedViaDecoderRef.get().getErrorMessage());
      assertNotNull(decodedViaCodecRef.get());
      assertEquals(400, decodedViaCodecRef.get().getErrorCode());
      assertEquals("bad snake request", decodedViaCodecRef.get().getErrorMessage());
      // Proves default JacksonCodec cannot read snake_case error_code/error_message
      assertNotEquals(400, decodedViaDefaultCodecRef.get().getErrorCode());

      // Gateway clients: custom codecs against custom gateway vs default client against default gateway
      try (var snakeClient =
              new ServiceCall()
                  .router(StaticAddressRouter.forService(snakeAddr, "gw").build())
                  .dataDecoder(ServiceMessageDataDecoder.create(List.of(snakeCodec)))
                  .transport(
                      HttpGatewayClientTransport.builder()
                          .address(snakeAddr)
                          .dataCodecs(snakeCodec)
                          .build());
          var defaultClient =
              new ServiceCall()
                  .router(StaticAddressRouter.forService(defaultAddr, "gw").build())
                  .transport(HttpGatewayClientTransport.builder().address(defaultAddr).build())) {
        final EchoReply snakeReply =
            snakeClient
                .api(GatewayCodecService.class)
                .echo(new EchoParam("client1"))
                .block(TIMEOUT);
        assertEquals("gw:client1", snakeReply.getReplyText());

        final EchoReply defaultReply =
            defaultClient
                .api(GatewayCodecService.class)
                .echo(new EchoParam("client2"))
                .block(TIMEOUT);
        assertEquals("gw:client2", defaultReply.getReplyText());
      }
    }
  }

  @Test
  void websocketGatewayAndClientUseInstanceCodecsWithHeartbeatAndDefaults() {
    final DataCodec snakeCodec = new JacksonCodec(customMapper(PropertyNamingStrategies.SNAKE_CASE));
    final AtomicReference<ServiceMessageDataDecoder> handlerDecoder = new AtomicReference<>();
    final AtomicReference<DataCodec> handlerJsonCodec = new AtomicReference<>();

    try (var snakeWsGateway =
            Microservices.start(
                new Context()
                    .dataCodecs(snakeCodec)
                    .gateway(
                        () ->
                            WebsocketGateway.builder()
                                .id("WS")
                                .heartbeatEnabled(true)
                                .serviceCall(call -> call.errorMapper(ERROR_MAPPER))
                                .errorMapper(ERROR_MAPPER)
                                .gatewayHandler(
                                    (dataDecoder, dataCodecs) -> {
                                      handlerDecoder.set(dataDecoder);
                                      handlerJsonCodec.set(
                                          DataCodec.getInstance(dataCodecs, "application/json"));
                                      return new GatewaySessionHandler() {};
                                    })
                                .build())
                    .services(new GatewayCodecServiceImpl())
                    .services(
                        ServiceInfo.fromServiceInstance(new ErrorServiceImpl())
                            .errorMapper(ERROR_MAPPER)
                            .build()));
        var defaultWsGateway =
            Microservices.start(
                new Context()
                    .gateway(
                        () ->
                            WebsocketGateway.builder()
                                .id("WS")
                                .heartbeatEnabled(true)
                                .serviceCall(call -> call.errorMapper(ERROR_MAPPER))
                                .errorMapper(ERROR_MAPPER)
                                .build())
                    .services(new GatewayCodecServiceImpl()))) {

      final Address snakeAddr = snakeWsGateway.gateway("WS").address();
      final Address defaultAddr = defaultWsGateway.gateway("WS").address();

      try (var snakeWsClient =
              new ServiceCall()
                  .router(StaticAddressRouter.forService(snakeAddr, "ws").build())
                  .dataDecoder(ServiceMessageDataDecoder.create(List.of(snakeCodec)))
                  .errorMapper(ERROR_MAPPER)
                  .transport(
                      WebsocketGatewayClientTransport.builder()
                          .address(snakeAddr)
                          .dataCodecs(snakeCodec)
                          .build());
          var defaultWsClient =
              new ServiceCall()
                  .router(StaticAddressRouter.forService(defaultAddr, "ws").build())
                  .transport(
                      WebsocketGatewayClientTransport.builder().address(defaultAddr).build())) {

        // Verify local response encoded via WebsocketServiceMessageCodec uses snakeCodec on wire
        final ServiceMessage rawReply =
            snakeWsClient
                .requestOne(
                    ServiceMessage.builder()
                        .qualifier("v1/gw/echo")
                        .data(new EchoParam("ws1"))
                        .build(),
                    ByteBuf.class)
                .block(TIMEOUT);
        assertNotNull(rawReply);
        final ByteBuf rawBuf = rawReply.data();
        try {
          assertEquals(
              "{\"reply_text\":\"gw:ws1\"}", rawBuf.toString(java.nio.charset.StandardCharsets.UTF_8));
        } finally {
          rawBuf.release();
        }

        // Typed response through WebsocketGateway
        final EchoReply snakeReply =
            snakeWsClient
                .api(GatewayCodecService.class)
                .echo(new EchoParam("ws2"))
                .block(TIMEOUT);
        assertEquals("gw:ws2", snakeReply.getReplyText());

        // Error response decoded via WebsocketGatewayClientCodec uses instance snakeCodec
        StepVerifier.create(snakeWsClient.api(ErrorService.class).oneError())
            .expectErrorSatisfies(
                th -> assertInstanceOf(SomeException.class, th))
            .verify(TIMEOUT);

        // Default standalone client continues using DataCodec.defaults() against default gateway
        final EchoReply defaultReply =
            defaultWsClient
                .api(GatewayCodecService.class)
                .echo(new EchoParam("wsDefault"))
                .block(TIMEOUT);
        assertEquals("gw:wsDefault", defaultReply.getReplyText());
      }

      assertNotNull(handlerDecoder.get());
      assertSame(snakeCodec, handlerJsonCodec.get());
    }
  }

  private static ObjectMapper customMapper(PropertyNamingStrategy namingStrategy) {
    final ObjectMapper mapper = new ObjectMapper();
    mapper.setPropertyNamingStrategy(namingStrategy);
    mapper.configure(DeserializationFeature.FAIL_ON_UNKNOWN_PROPERTIES, false);
    mapper.configure(SerializationFeature.FAIL_ON_EMPTY_BEANS, false);
    mapper.configure(DeserializationFeature.READ_UNKNOWN_ENUM_VALUES_AS_NULL, true);
    mapper.configure(SerializationFeature.WRITE_DATES_AS_TIMESTAMPS, false);
    mapper.setVisibility(PropertyAccessor.ALL, JsonAutoDetect.Visibility.ANY);
    mapper.setSerializationInclusion(JsonInclude.Include.NON_NULL);
    mapper.configure(SerializationFeature.WRITE_ENUMS_USING_TO_STRING, true);
    mapper.registerModule(new JavaTimeModule());
    return mapper;
  }

  public static class EchoParam {

    private String itemName;

    @SuppressWarnings("unused")
    public EchoParam() {}

    public EchoParam(String itemName) {
      this.itemName = itemName;
    }

    public String getItemName() {
      return itemName;
    }
  }

  public static class EchoReply {

    private String replyText;

    @SuppressWarnings("unused")
    public EchoReply() {}

    public EchoReply(String replyText) {
      this.replyText = replyText;
    }

    public String getReplyText() {
      return replyText;
    }
  }

  @Service("v1/gw")
  public interface GatewayCodecService {

    @ServiceMethod
    Mono<EchoReply> echo(EchoParam param);

    @ServiceMethod
    Mono<String> fail();
  }

  public static class GatewayCodecServiceImpl implements GatewayCodecService {

    @Override
    public Mono<EchoReply> echo(EchoParam param) {
      return Mono.just(new EchoReply("gw:" + param.getItemName()));
    }

    @Override
    public Mono<String> fail() {
      return Mono.error(new BadRequestException("bad snake request"));
    }
  }
}
