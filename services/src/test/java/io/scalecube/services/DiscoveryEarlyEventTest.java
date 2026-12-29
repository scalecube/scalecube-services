package io.scalecube.services;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;

import io.scalecube.services.Microservices.Context;
import io.scalecube.services.discovery.api.ServiceDiscovery;
import io.scalecube.services.discovery.api.ServiceDiscoveryEvent;
import java.time.Duration;
import org.junit.jupiter.api.Test;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Sinks;

class DiscoveryEarlyEventTest {

  @Test
  void eventEmittedDuringStartIsNotLost() {
    try (var microservices =
        Microservices.start(new Context().discovery(endpoint -> new EarlyDiscovery()))) {
      final var event = microservices.listenDiscovery().blockFirst(Duration.ofSeconds(5));
      assertNotNull(event, "event");
      assertEquals("early", event.serviceEndpoint().id());
    }
  }

  /** Emits an event right in {@link #start()}; drops it if there is no subscriber yet. */
  private static class EarlyDiscovery implements ServiceDiscovery {

    private final Sinks.Many<ServiceDiscoveryEvent> sink =
        Sinks.many().multicast().directBestEffort();

    @Override
    public Address address() {
      return Address.NULL_ADDRESS;
    }

    @Override
    public Flux<ServiceDiscoveryEvent> listen() {
      return sink.asFlux().onBackpressureBuffer();
    }

    @Override
    public void start() {
      sink.tryEmitNext(
          ServiceDiscoveryEvent.newEndpointAdded(
              ServiceEndpoint.builder().id("early").name("early").build()));
    }

    @Override
    public void shutdown() {}
  }
}
