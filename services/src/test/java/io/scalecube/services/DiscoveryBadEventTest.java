package io.scalecube.services;

import static io.scalecube.services.discovery.api.ServiceDiscoveryEvent.newEndpointAdded;
import static org.junit.jupiter.api.Assertions.assertEquals;

import io.scalecube.services.Microservices.Context;
import io.scalecube.services.discovery.api.ServiceDiscovery;
import io.scalecube.services.discovery.api.ServiceDiscoveryEvent;
import io.scalecube.services.methods.ServiceMethodDefinition;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Test;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Sinks;

class DiscoveryBadEventTest {

  @Test
  void badEventIsSkippedAndDiscoveryContinues() {
    // buffers until subscribed, so no event is lost on start
    final var events = Sinks.many().unicast().<ServiceDiscoveryEvent>onBackpressureBuffer();

    try (var microservices =
        Microservices.start(new Context().discovery(endpoint -> new StubDiscovery(events)))) {
      final var firstEvent = microservices.listenDiscovery().next().toFuture();

      events.tryEmitNext(newEndpointAdded(endpoint("bad", ":id/:id"))).orThrow();
      events.tryEmitNext(newEndpointAdded(endpoint("good", ":id"))).orThrow();

      final var event = firstEvent.orTimeout(5, TimeUnit.SECONDS).join();
      assertEquals("good", event.serviceEndpoint().id());
      assertEquals(
          List.of("good"),
          microservices.serviceEndpoints().stream().map(ServiceEndpoint::id).toList());
    }
  }

  private static ServiceEndpoint endpoint(String id, String action) {
    return ServiceEndpoint.builder()
        .id(id)
        .name(id)
        .serviceRegistrations(
            List.of(
                new ServiceRegistration(
                    "test", Map.of(), List.of(ServiceMethodDefinition.fromAction(action)))))
        .build();
  }

  private record StubDiscovery(Sinks.Many<ServiceDiscoveryEvent> events)
      implements ServiceDiscovery {

    @Override
    public Address address() {
      return Address.NULL_ADDRESS;
    }

    @Override
    public Flux<ServiceDiscoveryEvent> listen() {
      return events.asFlux();
    }

    @Override
    public void start() {}

    @Override
    public void shutdown() {}
  }
}
