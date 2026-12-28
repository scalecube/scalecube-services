package io.scalecube.services.methods;

import io.scalecube.services.CommunicationMode;
import io.scalecube.services.RequestContext;
import io.scalecube.services.TypeUtil;
import io.scalecube.services.api.ServiceMessage;
import io.scalecube.services.auth.Principal;
import io.scalecube.services.auth.PrincipalMapper;
import io.scalecube.services.exceptions.ForbiddenException;
import io.scalecube.services.exceptions.ServiceProviderErrorMapper;
import io.scalecube.services.transport.api.ServiceMessageDataDecoder;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.atomic.AtomicBoolean;
import org.reactivestreams.Publisher;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import reactor.util.context.Context;

public class ServiceMethodInvoker {

  private static final Logger LOGGER = LoggerFactory.getLogger(ServiceMethodInvoker.class);

  private final Method method;
  private final Object service;
  private final MethodInfo methodInfo;
  private final ServiceProviderErrorMapper errorMapper;
  private final ServiceMessageDataDecoder dataDecoder;
  private final PrincipalMapper principalMapper;
  private final Logger logger;
  private final ServiceMethodInterceptor interceptor;

  /**
   * Constructor.
   *
   * @param method service method
   * @param service service instance
   * @param methodInfo method info
   * @param errorMapper error mapper
   * @param dataDecoder data decoder
   * @param principalMapper principal mapper (optional)
   * @param logger logger (optional)
   */
  public ServiceMethodInvoker(
      Method method,
      Object service,
      MethodInfo methodInfo,
      ServiceProviderErrorMapper errorMapper,
      ServiceMessageDataDecoder dataDecoder,
      PrincipalMapper principalMapper,
      Logger logger) {
    this(method, service, methodInfo, errorMapper, dataDecoder, principalMapper, logger, null);
  }

  /**
   * Constructor.
   *
   * @param method service method
   * @param service service instance
   * @param methodInfo method info
   * @param errorMapper error mapper
   * @param dataDecoder data decoder
   * @param principalMapper principal mapper (optional)
   * @param logger logger (optional)
   * @param interceptor interceptor of the method invocation (optional)
   */
  public ServiceMethodInvoker(
      Method method,
      Object service,
      MethodInfo methodInfo,
      ServiceProviderErrorMapper errorMapper,
      ServiceMessageDataDecoder dataDecoder,
      PrincipalMapper principalMapper,
      Logger logger,
      ServiceMethodInterceptor interceptor) {
    this.method = Objects.requireNonNull(method, "method");
    this.service = Objects.requireNonNull(service, "service");
    this.methodInfo = Objects.requireNonNull(methodInfo, "methodInfo");
    this.errorMapper = Objects.requireNonNull(errorMapper, "errorMapper");
    this.dataDecoder = Objects.requireNonNull(dataDecoder, "dataDecoder");
    this.principalMapper = principalMapper;
    this.logger = logger;
    this.interceptor = interceptor;
  }

  /**
   * Invokes service method with single response.
   *
   * @param message request service message
   * @return mono of service message
   */
  public Mono<ServiceMessage> invokeOne(ServiceMessage message) {
    return RequestContext.deferContextual()
        .flatMap(
            context -> {
              final var request = toRequest(message);
              return mapPrincipal(context)
                  .flatMap(
                      principal ->
                          requestContext()
                              .then(interceptOne(Mono.defer(() -> Mono.from(invokeRequest(request)))))
                              .contextWrite(enhanceRequestContext(context, request, principal)))
                  .doOnSuccess(
                      response -> {
                        if (logger != null && logger.isDebugEnabled()) {
                          logger.debug(
                              "[{}] request: {}, response: {}",
                              message.qualifier(),
                              ServiceMessage.toString(request),
                              response);
                        }
                      })
                  .doOnError(
                      ex -> {
                        if (logger != null) {
                          logger.error(
                              "[{}][error] request: {}",
                              message.qualifier(),
                              ServiceMessage.toString(request),
                              ex);
                        }
                      });
            })
        .map(response -> toResponse(response, message.headers()))
        .onErrorResume(ex -> Mono.just(errorMapper.toMessage(message.qualifier(), ex)))
        .subscribeOn(methodInfo.scheduler());
  }

  /**
   * Invokes service method with message stream response.
   *
   * @param message request service message
   * @return flux of service messages
   */
  public Flux<ServiceMessage> invokeMany(ServiceMessage message) {
    if (methodInfo.communicationMode() == CommunicationMode.REQUEST_RESPONSE) {
      return Flux.from(invokeOne(message));
    }
    return RequestContext.deferContextual()
        .flatMapMany(
            context -> {
              final var request = toRequest(message);
              return mapPrincipal(context)
                  .flatMapMany(
                      principal ->
                          requestContext()
                              .thenMany(interceptMany(Flux.defer(() -> Flux.from(invokeRequest(request)))))
                              .contextWrite(enhanceRequestContext(context, request, principal)))
                  .doOnSubscribe(
                      s -> {
                        if (logger != null && logger.isDebugEnabled()) {
                          logger.debug(
                              "[{}][subscribe] request: {}",
                              message.qualifier(),
                              ServiceMessage.toString(request));
                        }
                      })
                  .doOnComplete(
                      () -> {
                        if (logger != null && logger.isDebugEnabled()) {
                          logger.debug(
                              "[{}][complete] request: {}",
                              message.qualifier(),
                              ServiceMessage.toString(request));
                        }
                      })
                  .doOnError(
                      ex -> {
                        if (logger != null) {
                          logger.error(
                              "[{}][error] request: {}",
                              message.qualifier(),
                              ServiceMessage.toString(request),
                              ex);
                        }
                      });
            })
        .map(response -> toResponse(response, message.headers()))
        .onErrorResume(ex -> Flux.just(errorMapper.toMessage(message.qualifier(), ex)))
        .subscribeOn(methodInfo.scheduler());
  }

  /**
   * Invokes service method with bidirectional communication.
   *
   * @param publisher request service message
   * @return flux of service messages
   */
  public Flux<ServiceMessage> invokeBidirectional(Publisher<ServiceMessage> publisher) {
    return RequestContext.deferContextual()
        .flatMapMany(
            context ->
                Flux.from(publisher)
                    .switchOnFirst(
                        (first, messages) -> {
                          final var message = first.get();
                          final var qualifier = message.qualifier();
                          final Object request;
                          try {
                            request = copyRequest(message);
                          } catch (Exception ex) {
                            dataDecoder.releaseData(message);
                            return Flux.just(errorMapper.toMessage(qualifier, ex));
                          }
                          // the first message is released by toRequest if the service subscribes
                          // to its request flux, otherwise by doFinally below
                          final var claimed = new AtomicBoolean();

                          return Mono.defer(() -> mapPrincipal(context))
                              .flatMapMany(
                                  principal ->
                                      requestContext()
                                          .thenMany(
                                              Flux.<ServiceMessage>defer(
                                                      () ->
                                                          claimed.getAndSet(true)
                                                              ? Flux.empty()
                                                              : messages)
                                                  .map(this::toRequest)
                                                  // deferred: only after requestContext() check
                                                  .transformDeferred(this::invokeRequest)
                                                  .transform(this::interceptMany))
                                          .contextWrite(
                                              enhanceRequestContext(context, request, principal)))
                              .doOnSubscribe(
                                  s -> {
                                    if (logger != null && logger.isDebugEnabled()) {
                                      logger.debug(
                                          "[{}][subscribe] request: {}",
                                          qualifier,
                                          ServiceMessage.toString(request));
                                    }
                                  })
                              .doOnComplete(
                                  () -> {
                                    if (logger != null && logger.isDebugEnabled()) {
                                      logger.debug(
                                          "[{}][complete] request: {}",
                                          qualifier,
                                          ServiceMessage.toString(request));
                                    }
                                  })
                              .doOnError(
                                  ex -> {
                                    if (logger != null) {
                                      logger.error(
                                          "[{}][error] request: {}",
                                          qualifier,
                                          ServiceMessage.toString(request),
                                          ex);
                                    }
                                  })
                              .doFinally(
                                  signalType -> {
                                    if (!claimed.getAndSet(true)) {
                                      dataDecoder.releaseData(message);
                                    }
                                  })
                              .map(response -> toResponse(response, message.headers()))
                              .onErrorResume(ex -> Flux.just(errorMapper.toMessage(qualifier, ex)))
                              .subscribeOn(methodInfo.scheduler());
                        }));
  }

  private Mono<RequestContext> requestContext() {
    final Mono<RequestContext> contextMono;
    final var secured = methodInfo.secured();

    if (secured != null && secured.deferSecured()) {
      contextMono = RequestContext.deferSecured();
    } else {
      contextMono = RequestContext.deferContextual();
    }

    return contextMono;
  }

  private Mono<Object> interceptOne(Mono<?> invocation) {
    final Mono<Object> mono = Mono.from(invocation);
    return interceptor != null ? interceptor.interceptOne(mono) : mono;
  }

  private Flux<Object> interceptMany(Publisher<?> invocation) {
    final Flux<Object> flux = Flux.from(invocation);
    return interceptor != null ? interceptor.interceptMany(flux) : flux;
  }

  private Publisher<?> invokeRequest(Object request) {
    Publisher<?> result = null;
    Throwable throwable = null;
    try {
      if (methodInfo.parameterCount() == 0) {
        result = (Publisher<?>) method.invoke(service);
      } else {
        Object[] arguments = prepareArguments(request);
        result = (Publisher<?>) method.invoke(service, arguments);
      }
      if (result == null) {
        result = Mono.empty();
      }
    } catch (InvocationTargetException ex) {
      throwable = ex.getCause();
    } catch (Throwable ex) {
      throwable = ex;
    }
    return throwable != null ? Mono.error(throwable) : result;
  }

  private Object[] prepareArguments(Object request) {
    Object[] arguments = new Object[methodInfo.parameterCount()];
    if (methodInfo.requestType() != Void.TYPE) {
      arguments[0] = request;
    }
    return arguments;
  }

  private Context enhanceRequestContext(
      RequestContext context, Object request, Principal principal) {
    final var dynamicQualifier = methodInfo.dynamicQualifier();

    Map<String, String> pathParams = null;
    if (dynamicQualifier != null) {
      pathParams = dynamicQualifier.matchQualifier(context.requestQualifier());
    }
    if (pathParams == null) {
      pathParams = Map.of();
    }

    return new RequestContext(context)
        .request(request)
        .principal(principal)
        .pathParams(pathParams)
        .methodInfo(methodInfo);
  }

  private Object toRequest(ServiceMessage message) {
    final var request = dataDecoder.decodeData(message, methodInfo.requestType());
    return methodInfo.isRequestTypeServiceMessage() ? request : request.data();
  }

  private Object copyRequest(ServiceMessage message) {
    final var request = dataDecoder.copyData(message, methodInfo.requestType());
    return methodInfo.isRequestTypeServiceMessage() ? request : request.data();
  }

  private ServiceMessage toResponse(Object response, Map<String, String> headers) {
    final var dataType = getDataType(response);

    if (response instanceof ServiceMessage message) {
      return ServiceMessage.from(message).dataType(dataType).build();
    }

    return ServiceMessage.builder().headers(headers).dataType(dataType).data(response).build();
  }

  private static String getDataType(Object response) {
    return response instanceof ServiceMessage message
        ? getDataType(message.data())
        : TypeUtil.getTypeDescriptor(response);
  }

  public Object service() {
    return service;
  }

  public MethodInfo methodInfo() {
    return methodInfo;
  }

  public PrincipalMapper principalMapper() {
    return principalMapper;
  }

  private Mono<Principal> mapPrincipal(RequestContext context) {
    if (methodInfo.secured() == null) {
      return Mono.just(context.principal());
    }

    if (principalMapper == null) {
      if (context.hasPrincipal()) {
        return Mono.just(context.principal());
      } else {
        LOGGER.warn(
            "Insufficient permissions -- principal is missing or invalid, request context: {}",
            context);
        throw new ForbiddenException("Insufficient permissions");
      }
    }

    return Mono.defer(() -> principalMapper.map(context))
        .switchIfEmpty(Mono.just(context.principal()));
  }
}
