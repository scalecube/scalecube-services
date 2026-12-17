package io.scalecube.services.gateway.websocket;

import io.netty.handler.codec.http.websocketx.PingWebSocketFrame;
import io.scalecube.services.Address;
import io.scalecube.services.ServiceCall;
import io.scalecube.services.ServiceInfo;
import io.scalecube.services.exceptions.DefaultErrorMapper;
import io.scalecube.services.exceptions.ServiceProviderErrorMapper;
import io.scalecube.services.gateway.Gateway;
import io.scalecube.services.gateway.GatewaySessionHandler;
import io.scalecube.services.registry.api.ServiceRegistry;
import io.scalecube.services.transport.api.DataCodec;
import io.scalecube.services.transport.api.ServiceMessageDataDecoder;
import java.net.InetSocketAddress;
import java.time.Duration;
import java.util.Collection;
import java.util.Objects;
import java.util.function.BiFunction;
import java.util.function.Function;
import reactor.netty.Connection;
import reactor.netty.DisposableServer;
import reactor.netty.http.server.HttpServer;
import reactor.netty.resources.LoopResources;

public class WebsocketGateway implements Gateway {

  private final String id;
  private final int port;
  private final Function<ServiceCall, ServiceCall> callFactory;
  private final BiFunction<ServiceMessageDataDecoder, Collection<DataCodec>, GatewaySessionHandler>
      gatewayHandlerFactory;
  private final Duration keepAliveInterval;
  private final boolean heartbeatEnabled;
  private final ServiceProviderErrorMapper errorMapper;

  private DisposableServer server;
  private LoopResources loopResources;

  private WebsocketGateway(Builder builder) {
    this.id = builder.id;
    this.port = builder.port;
    this.callFactory = builder.callFactory;
    this.gatewayHandlerFactory = builder.resolveGatewayHandlerFactory();
    this.keepAliveInterval = builder.keepAliveInterval;
    this.heartbeatEnabled = builder.heartbeatEnabled;
    this.errorMapper = builder.errorMapper;
  }

  public static Builder builder() {
    return new Builder();
  }

  @Override
  public String id() {
    return id;
  }

  @Override
  public Gateway start(
      ServiceCall call, ServiceRegistry serviceRegistry, Collection<DataCodec> dataCodecs) {
    final var instanceCodecs = DataCodec.withDefaults(dataCodecs).values();
    final var appliedCall = callFactory.apply(call);

    loopResources =
        LoopResources.create(id + ":" + port, LoopResources.DEFAULT_IO_WORKER_COUNT, true);

    if (heartbeatEnabled) {
      serviceRegistry.registerService(
          ServiceInfo.fromServiceInstance(new HeartbeatServiceImpl())
              .errorMapper(DefaultErrorMapper.INSTANCE)
              .dataDecoder(appliedCall.dataDecoder())
              .build());
    }

    final var gatewayHandler =
        gatewayHandlerFactory.apply(appliedCall.dataDecoder(), instanceCodecs);

    try {
      server =
          HttpServer.create()
              .runOn(loopResources)
              .bindAddress(() -> new InetSocketAddress(port))
              .doOnConnection(this::setupKeepAlive)
              .handle(
                  new WebsocketGatewayAcceptor(
                      appliedCall, gatewayHandler, errorMapper, instanceCodecs))
              .bind()
              .toFuture()
              .get();
    } catch (Exception e) {
      throw new RuntimeException(e);
    }

    return this;
  }

  @Override
  public Address address() {
    InetSocketAddress address = (InetSocketAddress) server.address();
    return Address.create(address.getHostString(), address.getPort());
  }

  @Override
  public void stop() {
    shutdownServer(server);
    shutdownLoopResources(loopResources);
  }

  private void shutdownServer(DisposableServer server) {
    if (server != null) {
      server.dispose();
    }
  }

  private void shutdownLoopResources(LoopResources loopResources) {
    if (loopResources != null) {
      loopResources.dispose();
    }
  }

  private void setupKeepAlive(Connection connection) {
    if (keepAliveInterval != Duration.ZERO) {
      connection
          .onReadIdle(keepAliveInterval.toMillis(), () -> onReadIdle(connection))
          .onWriteIdle(keepAliveInterval.toMillis(), () -> onWriteIdle(connection));
    }
  }

  private void onWriteIdle(Connection connection) {
    connection
        .outbound()
        .sendObject(new PingWebSocketFrame())
        .then()
        .subscribe(
            null,
            ex -> {
              // no-op
            });
  }

  private void onReadIdle(Connection connection) {
    connection
        .outbound()
        .sendObject(new PingWebSocketFrame())
        .then()
        .subscribe(
            null,
            ex -> {
              // no-op
            });
  }

  public static class Builder {

    private String id = "websocket@" + Integer.toHexString(hashCode());
    private int port;
    private Function<ServiceCall, ServiceCall> callFactory = call -> call;
    private GatewaySessionHandler gatewayHandler = GatewaySessionHandler.DEFAULT_INSTANCE;
    private BiFunction<ServiceMessageDataDecoder, Collection<DataCodec>, GatewaySessionHandler>
        gatewayHandlerFactory;
    private Duration keepAliveInterval = Duration.ZERO;
    private boolean heartbeatEnabled = false;
    private ServiceProviderErrorMapper errorMapper = DefaultErrorMapper.INSTANCE;

    private Builder() {}

    public String id() {
      return id;
    }

    public Builder id(String id) {
      this.id = id;
      return this;
    }

    public int port() {
      return port;
    }

    public Builder port(int port) {
      this.port = port;
      return this;
    }

    public Builder serviceCall(Function<ServiceCall, ServiceCall> operator) {
      callFactory = callFactory.andThen(operator);
      return this;
    }

    public GatewaySessionHandler gatewayHandler() {
      return gatewayHandler;
    }

    public Builder gatewayHandler(GatewaySessionHandler gatewayHandler) {
      this.gatewayHandler = Objects.requireNonNull(gatewayHandler, "gatewayHandler");
      this.gatewayHandlerFactory = null;
      return this;
    }

    /**
     * Configures a factory that constructs {@link GatewaySessionHandler} with the instance's {@link
     * ServiceMessageDataDecoder} and {@link DataCodec} collection at gateway start.
     *
     * @param gatewayHandlerFactory factory receiving the instance's decoder and codecs
     * @return this
     */
    public Builder gatewayHandler(
        BiFunction<ServiceMessageDataDecoder, Collection<DataCodec>, GatewaySessionHandler>
            gatewayHandlerFactory) {
      this.gatewayHandlerFactory =
          Objects.requireNonNull(gatewayHandlerFactory, "gatewayHandlerFactory");
      this.gatewayHandler = null;
      return this;
    }

    private BiFunction<ServiceMessageDataDecoder, Collection<DataCodec>, GatewaySessionHandler>
        resolveGatewayHandlerFactory() {
      if (gatewayHandlerFactory != null) {
        return gatewayHandlerFactory;
      }
      final var fixedHandler = gatewayHandler;
      return (dataDecoder, dataCodecs) -> fixedHandler;
    }

    public Duration keepAliveInterval() {
      return keepAliveInterval;
    }

    public Builder keepAliveInterval(Duration keepAliveInterval) {
      this.keepAliveInterval = keepAliveInterval;
      return this;
    }

    public boolean heartbeatEnabled() {
      return heartbeatEnabled;
    }

    public Builder heartbeatEnabled(boolean heartbeatEnabled) {
      this.heartbeatEnabled = heartbeatEnabled;
      return this;
    }

    public ServiceProviderErrorMapper errorMapper() {
      return errorMapper;
    }

    public Builder errorMapper(ServiceProviderErrorMapper errorMapper) {
      this.errorMapper = errorMapper;
      return this;
    }

    public WebsocketGateway build() {
      return new WebsocketGateway(this);
    }
  }
}
