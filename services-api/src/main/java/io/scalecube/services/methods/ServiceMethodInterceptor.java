package io.scalecube.services.methods;

import io.scalecube.services.RequestContext;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

/**
 * Decorates the invocation of a service method: the publisher the method returned, once per
 * request, after principal mapping and before the response is mapped to a service message and an
 * error to an error message. Applied within the request context, so {@link
 * RequestContext#deferContextual()} gives the qualifier, request, principal and method info.
 *
 * <p>Use it for cross-cutting concerns of every service method, such as access logs, metrics or
 * tracing. Set per service with {@code ServiceInfo.Builder.interceptor} or for all services with
 * {@code Microservices.Context.defaultInterceptor}.
 */
public interface ServiceMethodInterceptor {

  /**
   * Decorates the invocation of a request-response method.
   *
   * @param invocation response of the method
   * @return decorated response
   */
  default Mono<Object> interceptOne(Mono<Object> invocation) {
    return invocation;
  }

  /**
   * Decorates the invocation of a request-stream or request-channel method.
   *
   * @param invocation responses of the method
   * @return decorated responses
   */
  default Flux<Object> interceptMany(Flux<Object> invocation) {
    return invocation;
  }
}
