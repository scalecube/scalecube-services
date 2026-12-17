# 0002 — Service method interceptor

Status: Proposed

## Context

Services need per-request cross-cutting behaviour: an access log with caller, latency and outcome,
metrics, tracing. The only per-request hook today is the invoker's DEBUG request log, which has no
timing and logs full responses.

A service cannot add this in one place itself:

- `ServiceMethodInvoker` has no extension point.
- `ServiceScanner` reads `@Secured` and `@AllowedRole` from `instance.getClass().getMethod(...)`, so
  registering a decorator or a dynamic proxy instead of the service drops the auth annotations and
  silently disables role checks.

The workaround is to decorate the publisher in every service method by hand. exchange-history-service
does this in 66 report handlers to write a per-request access log.

## Alternatives considered

1. **Decorator or dynamic proxy around the service instance.** Loses the auth annotations (see
   Context), or repeats them on a hand-written class per service interface.
2. **Bytecode-generated subclass copying the annotations (ByteBuddy).** Mirrors constructors, depends
   on the scanner's lookup detail and adds runtime code generation.
3. **Listener with lifecycle callbacks (start, next, finish).** Observes only; a larger API than a
   publisher transformer, and cannot add context or tracing operators.
4. **Publisher interceptor in the invoker (chosen).** One interface, applied where the invoker already
   logs, configured like the error mapper, data decoder, principal mapper and logger.

## Decision

`ServiceMethodInterceptor` (services-api, `io.scalecube.services.methods`) decorates the publisher a
service method returns:

- `interceptOne(Mono<Object>)` for request-response, `interceptMany(Flux<Object>)` for request-stream
  and request-channel; both default to the identity.
- Applied once per request, after principal mapping and before response and error mapping, within the
  request context: `RequestContext.deferContextual()` gives qualifier, request, principal and method
  info, and errors arrive unmapped.
- Set per service with `ServiceInfo.Builder.interceptor(...)`, or for all services with
  `Microservices.Context.defaultInterceptor(...)`; a service's own interceptor wins.
- `ServiceMethodInvoker` gets a constructor with the interceptor; the existing constructor stays and
  passes none.

## Consequences

- Without an interceptor the invocation path is unchanged (`Mono.from` / `Flux.from` of a `Mono` /
  `Flux` return the same instance).
- Requests rejected before the method runs (principal mapping, `deferSecured`) are not seen by the
  interceptor.
- The interceptor can change responses and errors; it owns that responsibility.
- Consumers drop per-method decoration: exchange-history-service replaces its 66 `.transform(...)`
  calls with one `defaultInterceptor`.

## References

- `ServiceMethodInvoker`, `ServiceScanner` (auth annotations read from the instance class).
- `ServiceMethodInvokerTest.InterceptorTests`.
