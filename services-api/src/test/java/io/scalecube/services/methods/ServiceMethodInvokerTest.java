package io.scalecube.services.methods;

import static io.scalecube.services.auth.Principal.NULL_PRINCIPAL;
import static io.scalecube.services.methods.StubService.NAMESPACE;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import io.scalecube.services.Reflect;
import io.scalecube.services.RequestContext;
import io.scalecube.services.api.ErrorData;
import io.scalecube.services.api.Qualifier;
import io.scalecube.services.api.ServiceMessage;
import io.scalecube.services.auth.Principal;
import io.scalecube.services.auth.PrincipalMapper;
import io.scalecube.services.exceptions.DefaultErrorMapper;
import io.scalecube.services.transport.api.ServiceMessageDataDecoder;
import java.lang.reflect.Method;
import java.lang.reflect.Type;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Consumer;
import java.util.stream.Stream;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;
import org.mockito.ArgumentMatchers;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import reactor.core.scheduler.Schedulers;
import reactor.test.StepVerifier;
import reactor.util.context.Context;

class ServiceMethodInvokerTest {

  private static final PrincipalImpl PRINCIPAL = new PrincipalImpl("user", List.of("permission"));

  private final List<ServiceMessage> released = new CopyOnWriteArrayList<>();
  private RuntimeException copyError;
  private final ServiceMessageDataDecoder dataDecoder =
      new ServiceMessageDataDecoder() {
        @Override
        public ServiceMessage decodeData(ServiceMessage message, Type type) {
          return message;
        }

        @Override
        public ServiceMessage copyData(ServiceMessage message, Type type) {
          if (copyError != null) {
            throw copyError;
          }
          return message;
        }

        @Override
        public void releaseData(ServiceMessage message) {
          released.add(message);
        }
      };
  private final PrincipalMapper principalMapper = context -> Mono.just(PRINCIPAL);
  private final StubService stubService = new StubServiceImpl();

  private ServiceMethodInvoker serviceMethodInvoker;

  @Nested
  class InvocationTests {

    @Test
    @DisplayName("invokeOne() should return empty response when service returns null")
    void invokeOneReturnsNull() throws Exception {
      final var methodName = "invokeOneReturnsNull";
      final var method = StubService.class.getMethod(methodName);
      final var methodInfo = getMethodInfo(stubService, methodName);
      final var message = serviceMessage(methodName);

      serviceMethodInvoker = serviceMethodInvoker(method, methodInfo, null);

      StepVerifier.create(
              serviceMethodInvoker
                  .invokeOne(message)
                  .contextWrite(requestContext(message, NULL_PRINCIPAL)))
          .verifyComplete();
    }

    @Test
    @DisplayName("invokeMany() should return empty response when service returns null")
    void invokeManyReturnsNull() throws Exception {
      final var methodName = "invokeManyReturnsNull";
      final var method = StubService.class.getMethod(methodName);
      final var methodInfo = getMethodInfo(stubService, methodName);
      final var message = serviceMessage(methodName);

      serviceMethodInvoker = serviceMethodInvoker(method, methodInfo, null);

      StepVerifier.create(
              serviceMethodInvoker
                  .invokeMany(message)
                  .contextWrite(requestContext(message, NULL_PRINCIPAL)))
          .verifyComplete();
    }

    @Test
    @DisplayName("invokeBidirectional() should return empty response when service returns null")
    void invokeBidirectionalReturnsNull() throws Exception {
      final var methodName = "invokeBidirectionalReturnsNull";
      final var method = StubService.class.getMethod(methodName, Flux.class);
      final var methodInfo = getMethodInfo(stubService, methodName);
      final var message = serviceMessage(methodName);

      serviceMethodInvoker = serviceMethodInvoker(method, methodInfo, null);

      StepVerifier.create(
              serviceMethodInvoker
                  .invokeBidirectional(Flux.just(message))
                  .contextWrite(requestContext(message, NULL_PRINCIPAL)))
          .verifyComplete();

      assertEquals(List.of(message), released, "released messages");
    }

    @Test
    @DisplayName("invokeOne() should return error response when service throws exception")
    void invokeOneThrowsException() throws Exception {
      final var methodName = "invokeOneThrowsException";
      final var method = StubService.class.getMethod(methodName);
      final var methodInfo = getMethodInfo(stubService, methodName);
      final var message = serviceMessage(methodName);

      serviceMethodInvoker = serviceMethodInvoker(method, methodInfo, null);

      StepVerifier.create(
              serviceMethodInvoker
                  .invokeOne(message)
                  .contextWrite(requestContext(message, NULL_PRINCIPAL)))
          .assertNext(assertError(500, "Error"))
          .verifyComplete();
    }

    @Test
    @DisplayName("invokeMany() should return error response when service throws exception")
    void invokeManyThrowsException() throws Exception {
      final var methodName = "invokeManyThrowsException";
      final var method = StubService.class.getMethod(methodName);
      final var methodInfo = getMethodInfo(stubService, methodName);
      final var message = serviceMessage(methodName);

      serviceMethodInvoker = serviceMethodInvoker(method, methodInfo, null);

      StepVerifier.create(
              serviceMethodInvoker
                  .invokeMany(message)
                  .contextWrite(requestContext(message, NULL_PRINCIPAL)))
          .assertNext(assertError(500, "Error"))
          .verifyComplete();
    }

    @Test
    @DisplayName("invokeBidirectional() should return error response when service throws exception")
    void invokeBidirectionalThrowsException() throws Exception {
      final var methodName = "invokeBidirectionalThrowsException";
      final var method = StubService.class.getMethod(methodName, Flux.class);
      final var methodInfo = getMethodInfo(stubService, methodName);
      final var message = serviceMessage(methodName);

      serviceMethodInvoker = serviceMethodInvoker(method, methodInfo, null);

      StepVerifier.create(
              serviceMethodInvoker
                  .invokeBidirectional(Flux.just(message))
                  .contextWrite(requestContext(message, NULL_PRINCIPAL)))
          .assertNext(assertError(500, "Error"))
          .verifyComplete();

      assertEquals(List.of(message), released, "released messages");
    }

    @Test
    @DisplayName("invokeBidirectional() releases the first message when copying its data fails")
    void invokeBidirectionalCopyDataFails() throws Exception {
      final var methodName = "invokeBidirectionalReturnsNull";
      final var method = StubService.class.getMethod(methodName, Flux.class);
      final var methodInfo = getMethodInfo(stubService, methodName);
      final var message = serviceMessage(methodName);
      copyError = new IllegalStateException("Cannot decode");

      serviceMethodInvoker = serviceMethodInvoker(method, methodInfo, null);

      StepVerifier.create(
              serviceMethodInvoker
                  .invokeBidirectional(Flux.just(message))
                  .contextWrite(requestContext(message, NULL_PRINCIPAL)))
          .assertNext(assertError(500, "Cannot decode"))
          .verifyComplete();

      assertEquals(List.of(message), released, "released messages");
    }
  }

  @Nested
  class AuthTests {

    @Test
    @DisplayName("Principal is null, Authenticator is null")
    void testAuthWhenNoPrincipalAndNoAuthenticator() throws Exception {
      final var methodName = "invokeWithAuthContext";
      final var method = StubService.class.getMethod(methodName);
      final var methodInfo = getMethodInfo(stubService, methodName);
      final var message = serviceMessage(methodName);

      serviceMethodInvoker = serviceMethodInvoker(method, methodInfo, null);

      StepVerifier.create(
              serviceMethodInvoker
                  .invokeOne(message)
                  .contextWrite(requestContext(message, NULL_PRINCIPAL)))
          .assertNext(assertError(403, "Insufficient permissions"))
          .verifyComplete();
    }

    @Test
    @DisplayName("Principal is not null, Authenticator is null")
    void testAuthWhenThereIsPrincipalAndNoAuthenticator() throws Exception {
      final var methodName = "invokeWithAuthContext";
      final var method = StubService.class.getMethod(methodName);
      final var methodInfo = getMethodInfo(stubService, methodName);
      final var message = serviceMessage(methodName);

      serviceMethodInvoker = serviceMethodInvoker(method, methodInfo, principalMapper);

      StepVerifier.create(
              serviceMethodInvoker
                  .invokeOne(message)
                  .contextWrite(requestContext(message, PRINCIPAL)))
          .verifyComplete();
    }

    @Test
    @DisplayName("Principal is null, Authenticator is not null")
    void testAuthNoPrincipalButThereIsAuthenticator() throws Exception {
      final var methodName = "invokeWithAuthContext";
      final var method = StubService.class.getMethod(methodName);
      final var methodInfo = getMethodInfo(stubService, methodName);
      final var message = serviceMessage(methodName);

      final var principalMapper = mock(PrincipalMapper.class);
      when(principalMapper.map(ArgumentMatchers.any()))
          .thenReturn(Mono.just(new PrincipalImpl("admin", List.of("read", "write"))));

      serviceMethodInvoker = serviceMethodInvoker(method, methodInfo, principalMapper);

      StepVerifier.create(
              serviceMethodInvoker
                  .invokeOne(message)
                  .contextWrite(requestContext(message, NULL_PRINCIPAL)))
          .verifyComplete();
    }

    @Test
    @DisplayName("invokeBidirectional() releases the first message when auth fails")
    void testBidirectionalAuthFailureReleasesFirstMessage() throws Exception {
      final var methodName = "invokeBidirectionalWithAuthContext";
      final var method = StubService.class.getMethod(methodName, Flux.class);
      final var methodInfo = getMethodInfo(stubService, methodName);
      final var message = serviceMessage(methodName);

      serviceMethodInvoker = serviceMethodInvoker(method, methodInfo, null);

      StepVerifier.create(
              serviceMethodInvoker
                  .invokeBidirectional(Flux.just(message))
                  .contextWrite(requestContext(message, NULL_PRINCIPAL)))
          .assertNext(assertError(403, "Insufficient permissions"))
          .verifyComplete();

      assertEquals(List.of(message), released, "released messages");
    }

    @Test
    @DisplayName("invokeBidirectional() doesn't call the service method when auth fails")
    void testBidirectionalAuthFailureDoesNotCallMethod() throws Exception {
      final var methodName = "invokeBidirectionalWithAuthContext";
      final var method = StubService.class.getMethod(methodName, Flux.class);
      final var methodInfo = getMethodInfo(stubService, methodName);
      final var message = serviceMessage(methodName);
      final var called = new AtomicBoolean();
      final var service =
          new StubServiceImpl() {
            @Override
            public Flux<String> invokeBidirectionalWithAuthContext(Flux<String> request) {
              called.set(true);
              return Flux.empty();
            }
          };

      serviceMethodInvoker =
          new ServiceMethodInvoker(
              method,
              service,
              methodInfo,
              DefaultErrorMapper.INSTANCE,
              dataDecoder,
              context -> Mono.just(NULL_PRINCIPAL),
              null);

      StepVerifier.create(
              serviceMethodInvoker
                  .invokeBidirectional(Flux.just(message))
                  .contextWrite(requestContext(message, NULL_PRINCIPAL)))
          .assertNext(assertError(403, "Insufficient permissions"))
          .verifyComplete();

      assertFalse(called.get(), "service method called");
    }

    @Test
    @DisplayName("invokeBidirectional() leaves the first message to the service when auth passes")
    void testBidirectionalAuthSuccessDoesNotReleaseFirstMessage() throws Exception {
      final var methodName = "invokeBidirectionalWithAuthContext";
      final var method = StubService.class.getMethod(methodName, Flux.class);
      final var methodInfo = getMethodInfo(stubService, methodName);
      final var message =
          ServiceMessage.builder()
              .qualifier(Qualifier.asString(NAMESPACE, methodName))
              .data("hello")
              .build();

      serviceMethodInvoker = serviceMethodInvoker(method, methodInfo, principalMapper);

      StepVerifier.create(
              serviceMethodInvoker
                  .invokeBidirectional(Flux.just(message))
                  .contextWrite(requestContext(message, PRINCIPAL)))
          .verifyComplete();

      assertEquals(List.of(), released, "released messages");
    }

    @ParameterizedTest
    @MethodSource("testAuthWithRoleOrPermissionsSource")
    @DisplayName("Authenticate by principal role or permissions")
    void testAuthWithRoleOrPermissions(Principal principal) throws Exception {
      final var methodName = "invokeWithRoleOrPermissions";
      final var method = StubService.class.getMethod(methodName);
      final var methodInfo = getMethodInfo(stubService, methodName);
      final var message = serviceMessage(methodName);

      final var principalMapper = mock(PrincipalMapper.class);
      when(principalMapper.map(ArgumentMatchers.any())).thenReturn(Mono.just(principal));

      serviceMethodInvoker = serviceMethodInvoker(method, methodInfo, principalMapper);

      StepVerifier.create(
              serviceMethodInvoker
                  .invokeOne(message)
                  .contextWrite(requestContext(message, principal)))
          .verifyComplete();
    }

    static Stream<Principal> testAuthWithRoleOrPermissionsSource() {
      return Stream.of(
          new PrincipalImpl("invoker", null),
          new PrincipalImpl(null, List.of("invoke")),
          new PrincipalImpl("invoker", List.of("invoke")));
    }

    @ParameterizedTest
    @MethodSource("testAuthFailedWithRoleOrPermissionsMethodSource")
    @DisplayName("Failed to authenticate by principal role or permissions")
    void testAuthFailedWithRoleOrPermissions(Principal principal) throws Exception {
      final var methodName = "invokeWithRoleOrPermissions";
      final var method = StubService.class.getMethod(methodName);
      final var methodInfo = getMethodInfo(stubService, methodName);
      final var message = serviceMessage(methodName);

      final var principalMapper = mock(PrincipalMapper.class);
      when(principalMapper.map(ArgumentMatchers.any())).thenReturn(Mono.just(principal));

      serviceMethodInvoker = serviceMethodInvoker(method, methodInfo, principalMapper);

      StepVerifier.create(
              serviceMethodInvoker
                  .invokeOne(message)
                  .contextWrite(requestContext(message, principal)))
          .assertNext(assertError(403, "Insufficient permissions"))
          .verifyComplete();
    }

    static Stream<Principal> testAuthFailedWithRoleOrPermissionsMethodSource() {
      return Stream.of(
          NULL_PRINCIPAL,
          new PrincipalImpl(null, null),
          new PrincipalImpl("not-invoker", null),
          new PrincipalImpl(null, List.of("not-invoke")));
    }
  }

  @Nested
  class ServiceRoleTests {

    @Test
    @DisplayName("Invocation of service method with @AllowedRole annotation")
    void invokeWithAllowedRoleAnnotation() throws Exception {
      final var methodName = "invokeWithAllowedRoleAnnotation";
      final var method = StubService.class.getMethod(methodName);
      final var methodInfo = getMethodInfo(stubService, methodName);

      final var message = serviceMessage(methodName);
      final var principal = new PrincipalImpl("admin", List.of("read", "write"));

      final var principalMapper = mock(PrincipalMapper.class);
      when(principalMapper.map(ArgumentMatchers.any())).thenReturn(Mono.just(principal));

      serviceMethodInvoker = serviceMethodInvoker(method, methodInfo, principalMapper);

      StepVerifier.create(
              serviceMethodInvoker
                  .invokeOne(message)
                  .contextWrite(requestContext(message, principal)))
          .verifyComplete();
    }

    @ParameterizedTest
    @MethodSource("invokeWithAllowedRoleAnnotationFailedMethodSource")
    @DisplayName("Failed to invoke of service method with @AllowedRole annotation")
    void invokeWithAllowedRoleAnnotationFailed(Principal principal) throws Exception {
      final var methodName = "invokeWithAllowedRoleAnnotation";
      final var method = StubService.class.getMethod(methodName);
      final var methodInfo = getMethodInfo(stubService, methodName);

      final var message = serviceMessage(methodName);

      final var principalMapper = mock(PrincipalMapper.class);
      when(principalMapper.map(ArgumentMatchers.any())).thenReturn(Mono.just(principal));

      serviceMethodInvoker = serviceMethodInvoker(method, methodInfo, principalMapper);

      StepVerifier.create(
              serviceMethodInvoker
                  .invokeOne(message)
                  .contextWrite(requestContext(message, principal)))
          .assertNext(assertError(403, "Insufficient permissions"))
          .verifyComplete();
    }

    static Stream<Principal> invokeWithAllowedRoleAnnotationFailedMethodSource() {
      return Stream.of(
          NULL_PRINCIPAL,
          new PrincipalImpl("invalid-role", null),
          new PrincipalImpl("admin", List.of("invalid-permission")));
    }
  }

  @Nested
  class InterceptorTests {

    private final List<String> intercepted = new CopyOnWriteArrayList<>();

    private final ServiceMethodInterceptor interceptor =
        new ServiceMethodInterceptor() {
          @Override
          public Mono<Object> interceptOne(Mono<Object> invocation) {
            return RequestContext.deferContextual()
                .flatMap(
                    context ->
                        invocation.doOnError(
                            ex ->
                                intercepted.add(
                                    context.requestQualifier() + " error " + ex.getMessage())));
          }

          @Override
          public Flux<Object> interceptMany(Flux<Object> invocation) {
            return RequestContext.deferContextual()
                .flatMapMany(
                    context ->
                        invocation
                            .concatWith(Flux.just("intercepted"))
                            .doOnComplete(
                                () -> intercepted.add(context.requestQualifier() + " complete")));
          }
        };

    @Test
    @DisplayName("invokeOne() should pass the method error to the interceptor before mapping it")
    void invokeOneInterceptsMethodError() throws Exception {
      final var methodName = "invokeOneThrowsException";
      final var method = StubService.class.getMethod(methodName);
      final var methodInfo = getMethodInfo(stubService, methodName);
      final var message = serviceMessage(methodName);

      serviceMethodInvoker = serviceMethodInvoker(method, methodInfo, null, interceptor);

      StepVerifier.create(
              serviceMethodInvoker
                  .invokeOne(message)
                  .contextWrite(requestContext(message, NULL_PRINCIPAL)))
          .assertNext(assertError(500, "Error"))
          .verifyComplete();

      assertEquals(List.of(message.qualifier() + " error Error"), intercepted, "intercepted");
    }

    @Test
    @DisplayName("invokeMany() should return the responses decorated by the interceptor")
    void invokeManyReturnsInterceptedResponses() throws Exception {
      final var methodName = "invokeManyReturnsNull";
      final var method = StubService.class.getMethod(methodName);
      final var methodInfo = getMethodInfo(stubService, methodName);
      final var message = serviceMessage(methodName);

      serviceMethodInvoker = serviceMethodInvoker(method, methodInfo, null, interceptor);

      StepVerifier.create(
              serviceMethodInvoker
                  .invokeMany(message)
                  .contextWrite(requestContext(message, NULL_PRINCIPAL)))
          .assertNext(response -> assertEquals("intercepted", response.data(), "data"))
          .verifyComplete();

      assertEquals(List.of(message.qualifier() + " complete"), intercepted, "intercepted");
    }

    @Test
    @DisplayName("invokeBidirectional() should return the responses decorated by the interceptor")
    void invokeBidirectionalReturnsInterceptedResponses() throws Exception {
      final var methodName = "invokeBidirectionalReturnsNull";
      final var method = StubService.class.getMethod(methodName, Flux.class);
      final var methodInfo = getMethodInfo(stubService, methodName);
      final var message = serviceMessage(methodName);

      serviceMethodInvoker = serviceMethodInvoker(method, methodInfo, null, interceptor);

      StepVerifier.create(
              serviceMethodInvoker
                  .invokeBidirectional(Flux.just(message))
                  .contextWrite(requestContext(message, NULL_PRINCIPAL)))
          .assertNext(response -> assertEquals("intercepted", response.data(), "data"))
          .verifyComplete();

      assertEquals(List.of(message.qualifier() + " complete"), intercepted, "intercepted");
    }
  }

  private static Context requestContext(ServiceMessage message, Principal principal) {
    return new RequestContext().headers(message.headers()).principal(principal);
  }

  private ServiceMethodInvoker serviceMethodInvoker(
      Method method, MethodInfo methodInfo, PrincipalMapper principalMapper) {
    return new ServiceMethodInvoker(
        method,
        stubService,
        methodInfo,
        DefaultErrorMapper.INSTANCE,
        dataDecoder,
        principalMapper,
        null);
  }

  private ServiceMethodInvoker serviceMethodInvoker(
      Method method,
      MethodInfo methodInfo,
      PrincipalMapper principalMapper,
      ServiceMethodInterceptor interceptor) {
    return new ServiceMethodInvoker(
        method,
        stubService,
        methodInfo,
        DefaultErrorMapper.INSTANCE,
        dataDecoder,
        principalMapper,
        null,
        interceptor);
  }

  private static ServiceMessage serviceMessage(String action) {
    return ServiceMessage.builder().qualifier(Qualifier.asString(NAMESPACE, action)).build();
  }

  private static Consumer<ServiceMessage> assertError(int errorCode, String errorMessage) {
    return message -> {
      assertTrue(message.isError(), "isError");
      final var errorData = (ErrorData) message.data();
      assertEquals(errorCode, errorData.getErrorCode(), "errorCode");
      assertEquals(errorMessage, errorData.getErrorMessage(), "errorMessage");
    };
  }

  private static MethodInfo getMethodInfo(Object serviceInstance, String methodName) {
    final var serviceInstanceClass = serviceInstance.getClass();
    final Class<?> serviceInterface = Reflect.serviceInterfaces(serviceInstance).toList().get(0);
    final var method =
        Reflect.serviceMethods(serviceInterface).stream()
            .filter(m -> m.getName().equals(methodName))
            .findFirst()
            .get();

    // get service instance method
    Method serviceMethod;
    try {
      serviceMethod = serviceInstanceClass.getMethod(method.getName(), method.getParameterTypes());
    } catch (NoSuchMethodException e) {
      throw new RuntimeException(e);
    }

    return new MethodInfo(
        Reflect.serviceName(serviceInterface),
        Reflect.methodName(method),
        Reflect.parameterizedReturnType(method),
        Reflect.isReturnTypeServiceMessage(method),
        Reflect.communicationMode(method),
        method.getParameterCount(),
        Reflect.requestType(method),
        Reflect.isRequestTypeServiceMessage(method),
        Reflect.secured(serviceMethod),
        Schedulers.immediate(),
        Reflect.restMethod(method),
        Reflect.serviceRoles(serviceMethod));
  }
}
