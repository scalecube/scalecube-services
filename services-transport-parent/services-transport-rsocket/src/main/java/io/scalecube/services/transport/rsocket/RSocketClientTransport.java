package io.scalecube.services.transport.rsocket;

import io.rsocket.Payload;
import io.rsocket.RSocket;
import io.rsocket.core.RSocketConnector;
import io.rsocket.util.DefaultPayload;
import io.rsocket.util.EmptyPayload;
import io.scalecube.services.Address;
import io.scalecube.services.ServiceReference;
import io.scalecube.services.auth.CredentialsSupplier;
import io.scalecube.services.exceptions.ForbiddenException;
import io.scalecube.services.exceptions.ServiceException;
import io.scalecube.services.exceptions.UnauthorizedException;
import io.scalecube.services.transport.api.ClientChannel;
import io.scalecube.services.transport.api.ClientTransport;
import io.scalecube.services.transport.api.DataCodec;
import io.scalecube.services.transport.api.HeadersCodec;
import java.util.Collection;
import java.util.Map;
import java.util.Set;
import java.util.StringJoiner;
import java.util.concurrent.ConcurrentHashMap;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import reactor.core.publisher.Mono;

public class RSocketClientTransport implements ClientTransport {

  private static final Logger LOGGER = LoggerFactory.getLogger(RSocketClientTransport.class);

  private final Map<Destination, Mono<RSocket>> rsockets = new ConcurrentHashMap<>();
  private final Set<RSocket> connections = ConcurrentHashMap.newKeySet();
  private volatile boolean closed;

  private final HeadersCodec headersCodec;
  private final Collection<DataCodec> dataCodecs;
  private final RSocketClientTransportFactory clientTransportFactory;
  private final CredentialsSupplier credentialsSupplier;
  private final Collection<String> allowedRoles;
  private final int mtu;
  private final int maxMessageSize;

  /**
   * Constructor. Fragmentation is disabled and message size is unbounded.
   *
   * @param headersCodec headersCodec
   * @param dataCodecs dataCodecs
   * @param clientTransportFactory clientTransportFactory
   * @param credentialsSupplier credentialsSupplier (optional)
   * @param allowedRoles allowedRoles (optional)
   */
  public RSocketClientTransport(
      HeadersCodec headersCodec,
      Collection<DataCodec> dataCodecs,
      RSocketClientTransportFactory clientTransportFactory,
      CredentialsSupplier credentialsSupplier,
      Collection<String> allowedRoles) {
    this(headersCodec, dataCodecs, clientTransportFactory, credentialsSupplier, allowedRoles, 0, 0);
  }

  /**
   * Constructor.
   *
   * @param headersCodec headersCodec
   * @param dataCodecs dataCodecs
   * @param clientTransportFactory clientTransportFactory
   * @param credentialsSupplier credentialsSupplier (optional)
   * @param allowedRoles allowedRoles (optional)
   * @param mtu fragmentation MTU in bytes; {@code 0} disables fragmentation (see {@link
   *     io.rsocket.core.RSocketConnector#fragment(int)})
   * @param maxMessageSize maximum message size in bytes; {@code 0} means unbounded. Bounds both the
   *     encoded request size (requests larger than this fail fast with {@link
   *     MessageTooLargeException} instead of being framed) and inbound reassembly (see {@link
   *     io.rsocket.core.RSocketConnector#maxInboundPayloadSize(int)}), preventing OOM in either
   *     direction.
   */
  public RSocketClientTransport(
      HeadersCodec headersCodec,
      Collection<DataCodec> dataCodecs,
      RSocketClientTransportFactory clientTransportFactory,
      CredentialsSupplier credentialsSupplier,
      Collection<String> allowedRoles,
      int mtu,
      int maxMessageSize) {
    this.headersCodec = headersCodec;
    this.dataCodecs = dataCodecs;
    this.clientTransportFactory = clientTransportFactory;
    this.credentialsSupplier = credentialsSupplier;
    this.allowedRoles = allowedRoles;
    this.mtu = mtu;
    this.maxMessageSize = maxMessageSize;
  }

  @Override
  public ClientChannel create(ServiceReference serviceReference) {
    final var monoMap = rsockets;
    final var address = serviceReference.address();
    final var serviceRole = selectServiceRole(serviceReference);

    // Connects at most once (failed connects are retried); the entry is dropped on connect error or
    // when the connection closes
    final var destination = new Destination(address, serviceRole);
    final var mono =
        monoMap.computeIfAbsent(
            destination,
            d -> connect(d, serviceReference, monoMap).cacheInvalidateIf(rsocket -> false));

    return new RSocketClientChannel(
        // remove only this mono, not a newer entry created for the same destination meanwhile
        mono.doOnError(ex -> monoMap.remove(destination, mono)),
        new ServiceMessageCodec(headersCodec, dataCodecs),
        maxMessageSize);
  }

  private String selectServiceRole(ServiceReference serviceReference) {
    if (credentialsSupplier == null
        || !serviceReference.isSecured()
        || !serviceReference.hasAllowedRoles()) {
      return null;
    }

    if (allowedRoles == null || allowedRoles.isEmpty()) {
      return serviceReference.allowedRoles().get(0);
    }

    for (var allowedRole : allowedRoles) {
      if (serviceReference.allowedRoles().contains(allowedRole)) {
        return allowedRole;
      }
    }

    throw new ForbiddenException("Insufficient permissions");
  }

  private Mono<RSocket> connect(
      Destination destination,
      ServiceReference serviceReference,
      Map<Destination, Mono<RSocket>> monoMap) {
    final var connector =
        RSocketConnector.create()
            .setupPayload(Mono.defer(() -> getCredentials(destination, serviceReference)));
    if (mtu > 0) {
      connector.fragment(mtu);
    }
    if (maxMessageSize >= RSocketConstants.MAX_FRAME_LENGTH) {
      connector.maxInboundPayloadSize(maxMessageSize);
    }
    return connector
        .connect(() -> clientTransportFactory.clientTransport(destination.address()))
        .doOnSuccess(
            rsocket -> {
              LOGGER.debug("Connected successfully ({})", destination);
              connections.add(rsocket);
              // setup shutdown hook
              rsocket
                  .onClose()
                  .doFinally(
                      s -> {
                        monoMap.remove(destination);
                        connections.remove(rsocket);
                        LOGGER.debug("Connection closed ({})", destination);
                      })
                  .doOnError(
                      ex ->
                          LOGGER.warn(
                              "Exception occurred ({}), cause: {}", destination, ex.toString()))
                  .onErrorComplete()
                  .subscribe();
              // connect completed after close(), which has already disposed the tracked connections
              if (closed) {
                rsocket.dispose();
              }
            })
        .doOnError(
            ex -> LOGGER.warn("Failed to connect ({}), cause: {}", destination, ex.toString()));
  }

  private Mono<Payload> getCredentials(Destination destination, ServiceReference serviceReference) {
    if (destination.role() == null) {
      return Mono.just(EmptyPayload.INSTANCE);
    }
    return credentialsSupplier
        .credentials(serviceReference.endpointName(), destination.role())
        .map(data -> data.length != 0 ? DefaultPayload.create(data) : EmptyPayload.INSTANCE)
        .onErrorMap(
            th -> {
              if (th instanceof ServiceException e) {
                return new UnauthorizedException(e.errorCode(), e.getMessage());
              } else {
                return new UnauthorizedException(th);
              }
            });
  }

  @Override
  public void close() {
    closed = true;
    rsockets.clear();
    connections.forEach(RSocket::dispose);
    connections.clear();
  }

  private record Destination(Address address, String role) {

    @Override
    public String toString() {
      return new StringJoiner(", ", Destination.class.getSimpleName() + "[", "]")
          .add("address=" + address)
          .add("role='" + role + "'")
          .toString();
    }
  }
}
