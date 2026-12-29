package io.scalecube.services;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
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
import io.scalecube.services.Microservices.Context;
import io.scalecube.services.annotations.Service;
import io.scalecube.services.annotations.ServiceMethod;
import io.scalecube.services.api.ServiceMessage;
import io.scalecube.services.discovery.ScalecubeServiceDiscovery;
import io.scalecube.services.routing.StaticAddressRouter;
import io.scalecube.services.transport.api.DataCodec;
import io.scalecube.services.transport.api.HeadersCodec;
import io.scalecube.services.transport.jackson.JacksonCodec;
import io.scalecube.services.transport.rsocket.RSocketClientTransport;
import io.scalecube.services.transport.rsocket.RSocketClientTransportFactory;
import io.scalecube.services.transport.rsocket.RSocketServiceTransport;
import io.scalecube.transport.netty.websocket.WebsocketTransportFactory;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.lang.reflect.Type;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import org.junit.jupiter.api.Test;
import reactor.core.publisher.Mono;
import reactor.netty.resources.LoopResources;

class InstanceDataCodecsTest {

  private static final Duration TIMEOUT = Duration.ofSeconds(5);
  private static final String REVERSE_CONTENT_TYPE = "application/x-reverse";

  @Test
  void customCodecUsedForEncodeDecodeAndIsolatedAcrossInstancesInSameJvm() {
    final DataCodec snakeCodec = new JacksonCodec(customMapper(PropertyNamingStrategies.SNAKE_CASE));
    final DataCodec upperCamelCodec =
        new JacksonCodec(customMapper(PropertyNamingStrategies.UPPER_CAMEL_CASE));

    try (var snakeSeed =
            Microservices.start(
                new Context()
                    .dataCodecs(snakeCodec)
                    .discovery(
                        endpoint ->
                            new ScalecubeServiceDiscovery()
                                .transport(
                                    cfg -> cfg.transportFactory(new WebsocketTransportFactory()))
                                .options(opts -> opts.metadata(endpoint)))
                    .transport(RSocketServiceTransport::new));
        var snakeServer =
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
                                    cfg ->
                                        cfg.seedMembers(
                                            snakeSeed.discoveryAddress().toString())))
                    .transport(RSocketServiceTransport::new)
                    .services(new PayloadServiceImpl()));
        var upperCamelSeed =
            Microservices.start(
                new Context()
                    .dataCodecs(upperCamelCodec)
                    .discovery(
                        endpoint ->
                            new ScalecubeServiceDiscovery()
                                .transport(
                                    cfg -> cfg.transportFactory(new WebsocketTransportFactory()))
                                .options(opts -> opts.metadata(endpoint)))
                    .transport(RSocketServiceTransport::new));
        var upperCamelServer =
            Microservices.start(
                new Context()
                    .dataCodecs(upperCamelCodec)
                    .discovery(
                        endpoint ->
                            new ScalecubeServiceDiscovery()
                                .transport(
                                    cfg -> cfg.transportFactory(new WebsocketTransportFactory()))
                                .options(opts -> opts.metadata(endpoint))
                                .membership(
                                    cfg ->
                                        cfg.seedMembers(
                                            upperCamelSeed.discoveryAddress().toString())))
                    .transport(RSocketServiceTransport::new)
                    .services(new PayloadServiceImpl()));
        var defaultServer =
            Microservices.start(
                new Context()
                    .transport(RSocketServiceTransport::new)
                    .services(new PayloadServiceImpl()))) {

      // Verify raw wire payload from snakeServer uses snake_case
      final ServiceMessage snakeRaw =
          snakeSeed
              .call()
              .requestOne(
                  ServiceMessage.builder()
                      .qualifier("v1/payload/echo")
                      .data(
                          io.netty.buffer.Unpooled.copiedBuffer(
                              "{\"item_name\":\"alice\"}", StandardCharsets.UTF_8))
                      .build(),
                  ByteBuf.class)
              .block(TIMEOUT);
      assertNotNull(snakeRaw);
      final ByteBuf snakeBuf = snakeRaw.data();
      try {
        assertEquals("{\"reply_text\":\"echo:alice\"}", snakeBuf.toString(StandardCharsets.UTF_8));
      } finally {
        snakeBuf.release();
      }

      // Typed remote call on snake instance
      final EchoResponse snakeReply =
          snakeSeed
              .call()
              .api(PayloadService.class)
              .echo(new EchoRequest("bob"))
              .block(TIMEOUT);
      assertEquals("echo:bob", snakeReply.getReplyText());

      // Verify raw wire payload from upperCamelServer uses UpperCamelCase simultaneously
      final ServiceMessage upperRaw =
          upperCamelSeed
              .call()
              .requestOne(
                  ServiceMessage.builder()
                      .qualifier("v1/payload/echo")
                      .data(
                          io.netty.buffer.Unpooled.copiedBuffer(
                              "{\"ItemName\":\"carol\"}", StandardCharsets.UTF_8))
                      .build(),
                  ByteBuf.class)
              .block(TIMEOUT);
      assertNotNull(upperRaw);
      final ByteBuf upperBuf = upperRaw.data();
      try {
        assertEquals("{\"ReplyText\":\"echo:carol\"}", upperBuf.toString(StandardCharsets.UTF_8));
      } finally {
        upperBuf.release();
      }

      final EchoResponse upperReply =
          upperCamelSeed
              .call()
              .api(PayloadService.class)
              .echo(new EchoRequest("dave"))
              .block(TIMEOUT);
      assertEquals("echo:dave", upperReply.getReplyText());

      // Default instance in the same JVM still uses defaults (no codecs specified)
      final EchoResponse defaultReply =
          defaultServer
              .call()
              .api(PayloadService.class)
              .echo(new EchoRequest("eve"))
              .block(TIMEOUT);
      assertEquals("echo:eve", defaultReply.getReplyText());
      assertEquals(DataCodec.defaults().size(), defaultServer.dataCodecs().size());
    }
  }

  @Test
  void contextCallBeforeStartUsesInstanceCodecsRegardlessOfConfigOrder() {
    final DataCodec snakeCodec = new JacksonCodec(customMapper(PropertyNamingStrategies.SNAKE_CASE));

    // Order 1: dataCodecs(...) before Context.call()
    final Context ctx1 =
        new Context()
            .dataCodecs(snakeCodec)
            .transport(RSocketServiceTransport::new)
            .services(new PayloadServiceImpl());
    final PayloadService proxyBeforeStart1 = ctx1.call().api(PayloadService.class);

    // Order 2: Context.call() before dataCodecs(...)
    final Context ctx2 =
        new Context().transport(RSocketServiceTransport::new).services(new PayloadServiceImpl());
    final PayloadService proxyBeforeStart2 = ctx2.call().api(PayloadService.class);
    ctx2.dataCodecs(snakeCodec);

    try (var ms1 = Microservices.start(ctx1);
        var ms2 = Microservices.start(ctx2)) {
      // Local calls via pre-start proxies decode/encode using instance decoder
      assertEquals("echo:pre1", proxyBeforeStart1.echo(new EchoRequest("pre1")).block(TIMEOUT).getReplyText());
      assertEquals("echo:pre2", proxyBeforeStart2.echo(new EchoRequest("pre2")).block(TIMEOUT).getReplyText());

      // Even local raw ServiceMessage call with ByteBuf payload is decoded using snake_case codec
      final ServiceMessage rawReq =
          ServiceMessage.builder()
              .qualifier("v1/payload/echo")
              .data(io.netty.buffer.Unpooled.copiedBuffer("{\"item_name\":\"preRaw\"}", StandardCharsets.UTF_8))
              .build();
      final EchoResponse decodedResp =
          ms2.call()
              .router(StaticAddressRouter.forService(ms2.serviceAddress(), "local").build())
              .requestOne(rawReq, EchoResponse.class)
              .map(ServiceMessage::<EchoResponse>data)
              .block(TIMEOUT);
      assertEquals("echo:preRaw", decodedResp.getReplyText());
    }
  }

  @Test
  void announcedContentTypesAndDefaultFallbackAndStandaloneClient() {
    final DataCodec customContentCodec = new ReverseStringCodec(REVERSE_CONTENT_TYPE);

    final LoopResources clientLoop = LoopResources.create("standalone-client-test", 1, true);
    try (var customSeed =
            Microservices.start(
                new Context()
                    .dataCodecs(customContentCodec)
                    .discovery(
                        endpoint ->
                            new ScalecubeServiceDiscovery()
                                .transport(
                                    cfg -> cfg.transportFactory(new WebsocketTransportFactory()))
                                .options(opts -> opts.metadata(endpoint)))
                    .transport(RSocketServiceTransport::new));
        var customServer =
            Microservices.start(
                new Context()
                    .dataCodecs(customContentCodec)
                    .discovery(
                        endpoint ->
                            new ScalecubeServiceDiscovery()
                                .transport(
                                    cfg -> cfg.transportFactory(new WebsocketTransportFactory()))
                                .options(opts -> opts.metadata(endpoint))
                                .membership(
                                    cfg ->
                                        cfg.seedMembers(
                                            customSeed.discoveryAddress().toString())))
                    .transport(RSocketServiceTransport::new)
                    .services(new PayloadServiceImpl()));
        var defaultServer =
            Microservices.start(
                new Context()
                    .transport(RSocketServiceTransport::new)
                    .services(new PayloadServiceImpl()))) {

      assertTrue(customServer.serviceEndpoint().contentTypes().contains(REVERSE_CONTENT_TYPE));
      assertTrue(customServer.serviceEndpoint().contentTypes().contains("application/json"));
      assertTrue(customServer.serviceEndpoint().contentTypes().contains("application/octet-stream"));
      assertFalse(defaultServer.serviceEndpoint().contentTypes().contains(REVERSE_CONTENT_TYPE));

      // Custom contentType encoded and decoded across Microservices instances
      final String reversedText =
          customSeed
              .call()
              .contentType(REVERSE_CONTENT_TYPE)
              .api(PayloadService.class)
              .echoString("abcd")
              .block(TIMEOUT);
      assertEquals("echo:abcd", reversedText);

      // Default application/octet-stream still works on customServer
      final String octetText =
          customSeed
              .call()
              .contentType("application/octet-stream")
              .api(PayloadService.class)
              .echoString("xyz")
              .block(TIMEOUT);
      assertEquals("echo:xyz", octetText);

      // Pattern 6: standalone ServiceCall + RSocketClientTransport built from DataCodec.defaults()
      try (var standaloneCall =
          new ServiceCall()
              .transport(
                  new RSocketClientTransport(
                      HeadersCodec.DEFAULT_INSTANCE,
                      DataCodec.defaults(),
                      RSocketClientTransportFactory.websocket().apply(clientLoop),
                      null,
                      null))
              .router(
                  StaticAddressRouter.forService(defaultServer.serviceAddress(), "standalone")
                      .build())) {
        final EchoResponse response =
            standaloneCall.api(PayloadService.class).echo(new EchoRequest("standalone")).block(TIMEOUT);
        assertEquals("echo:standalone", response.getReplyText());
      }
    } finally {
      clientLoop.dispose();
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

  public static class EchoRequest {

    private String itemName;

    @SuppressWarnings("unused")
    public EchoRequest() {}

    public EchoRequest(String itemName) {
      this.itemName = itemName;
    }

    public String getItemName() {
      return itemName;
    }
  }

  public static class EchoResponse {

    private String replyText;

    @SuppressWarnings("unused")
    public EchoResponse() {}

    public EchoResponse(String replyText) {
      this.replyText = replyText;
    }

    public String getReplyText() {
      return replyText;
    }
  }

  @Service("v1/payload")
  public interface PayloadService {

    @ServiceMethod
    Mono<EchoResponse> echo(EchoRequest request);

    @ServiceMethod
    Mono<String> echoString(String value);
  }

  public static class PayloadServiceImpl implements PayloadService {

    @Override
    public Mono<EchoResponse> echo(EchoRequest request) {
      return Mono.just(new EchoResponse("echo:" + request.getItemName()));
    }

    @Override
    public Mono<String> echoString(String value) {
      return Mono.just("echo:" + value);
    }
  }

  private static final class ReverseStringCodec implements DataCodec {

    private final String contentType;

    private ReverseStringCodec(String contentType) {
      this.contentType = contentType;
    }

    @Override
    public String contentType() {
      return contentType;
    }

    @Override
    public void encode(OutputStream stream, Object value) throws IOException {
      final String s = String.valueOf(value);
      final String reversed = new StringBuilder(s).reverse().toString();
      stream.write(reversed.getBytes(StandardCharsets.UTF_8));
    }

    @Override
    public Object decode(InputStream stream, Type type) throws IOException {
      final String reversed = new String(stream.readAllBytes(), StandardCharsets.UTF_8);
      return new StringBuilder(reversed).reverse().toString();
    }
  }
}
