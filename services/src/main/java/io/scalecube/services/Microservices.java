package io.scalecube.services;

import static reactor.core.publisher.Sinks.EmitFailureHandler.busyLooping;

import io.scalecube.services.api.ServiceMessage;
import io.scalecube.services.auth.PrincipalMapper;
import io.scalecube.services.auth.ServiceRolesProcessor;
import io.scalecube.services.discovery.api.ServiceDiscovery;
import io.scalecube.services.discovery.api.ServiceDiscoveryEvent;
import io.scalecube.services.discovery.api.ServiceDiscoveryFactory;
import io.scalecube.services.exceptions.DefaultErrorMapper;
import io.scalecube.services.exceptions.ServiceProviderErrorMapper;
import io.scalecube.services.gateway.Gateway;
import io.scalecube.services.methods.ServiceMethodInterceptor;
import io.scalecube.services.registry.ServiceRegistryImpl;
import io.scalecube.services.registry.api.ServiceRegistry;
import io.scalecube.services.routing.RoundRobinServiceRouter;
import io.scalecube.services.routing.Routers;
import io.scalecube.services.transport.api.ClientTransport;
import io.scalecube.services.transport.api.DataCodec;
import io.scalecube.services.transport.api.ServerTransport;
import io.scalecube.services.transport.api.ServiceMessageDataDecoder;
import io.scalecube.services.transport.api.ServiceTransport;
import java.lang.reflect.Type;
import java.net.InetAddress;
import java.net.UnknownHostException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.ConcurrentModificationException;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Properties;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Supplier;
import java.util.stream.Collectors;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import reactor.core.Disposable;
import reactor.core.Disposables;
import reactor.core.Exceptions;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Sinks;
import reactor.core.scheduler.Scheduler;
import reactor.core.scheduler.Schedulers;

/**
 * The ScaleCube-Services module enables to provision and consuming microservices in a cluster.
 * ScaleCube-Services provides Reactive application development platform for building distributed
 * applications Using microservices and fast data on a message-driven runtime that scales
 * transparently on multi-core, multi-process and/or multi-machines Most microservices frameworks
 * focus on making it easy to build individual microservices. ScaleCube allows developers to run a
 * whole system of microservices from a single command. removing most of the boilerplate code,
 * ScaleCube-Services focuses development on the essence of the service and makes it easy to create
 * explicit and typed protocols that compose. True isolation is achieved through shared-nothing
 * design. This means the services in ScaleCube are autonomous, loosely coupled and mobile (location
 * transparent)—necessary requirements for resilance and elasticity ScaleCube services requires
 * developers only to two simple Annotations declaring a Service but not regards how you build the
 * service component itself. the Service component is simply java class that implements the service
 * Interface and ScaleCube take care for the rest of the magic. it derived and influenced by Actor
 * model and reactive and streaming patters but does not force application developers to it.
 * ScaleCube-Services is not yet-anther RPC system in the sense its is cluster aware to provide:
 *
 * <ul>
 *   <li>location transparency and discovery of service instances.
 *   <li>fault tolerance using gossip and failure detection.
 *   <li>share nothing - fully distributed and decentralized architecture.
 *   <li>Provides fluent, java 8 lambda apis.
 *   <li>Embeddable and lightweight.
 *   <li>utilizes completable futures but primitives and messages can be used as well completable
 *       futures gives the advantage of composing and chaining service calls and service results.
 *   <li>low latency
 *   <li>supports routing extensible strategies when selecting service end-points
 * </ul>
 *
 * <b>basic usage example:</b>
 *
 * <pre>{@code
 * // Define a service interface and implement it:
 * &#64; Service
 * public interface GreetingService {
 *      &#64; ServiceMethod
 *      Mono<String> sayHello(String string);
 *  }
 *
 *  public class GreetingServiceImpl implements GreetingService {
 *    &#64; Override
 *    public Mono<String> sayHello(String name) {
 *      return Mono.just("hello to: " + name);
 *    }
 *  }
 *
 *  // Build a microservices cluster instance:
 *  Microservices microservices = Microservices.builder()
 *       // Introduce GreetingServiceImpl pojo as a micro-service:
 *      .services(new GreetingServiceImpl())
 *      .startAwait();
 *
 *  // Create microservice proxy to GreetingService.class interface:
 *  GreetingService service = microservices.call()
 *      .api(GreetingService.class);
 *
 *  // Invoke the greeting service async:
 *  service.sayHello("joe").subscribe(resp->{
 *    // handle response
 *  });
 *
 * }</pre>
 */
public class Microservices implements AutoCloseable {

  private static final Logger LOGGER = LoggerFactory.getLogger(Microservices.class);

  private final Microservices.Context context;
  private final UUID id = UUID.randomUUID();
  private final String instanceId = Integer.toHexString(id.hashCode());

  private ServiceTransport serviceTransport;
  private ClientTransport clientTransport;
  private ServerTransport serverTransport;
  private Address serviceAddress = Address.NULL_ADDRESS;
  private ServiceEndpoint serviceEndpoint;
  private ServiceCall serviceCall;
  private List<Object> serviceInstances;
  private final List<Gateway> gateways = new ArrayList<>();
  private ServiceDiscovery serviceDiscovery;
  private final Disposable.Composite disposables = Disposables.composite();
  private Address discoveryAddress;

  private Microservices(Microservices.Context context) {
    this.context = context;
  }

  public static Microservices start(Microservices.Context context) {
    // outside try: a context already concluded belongs to a running instance, don't close it
    context.conclude();
    Microservices microservices = null;
    try {
      microservices = new Microservices(context);
      LOGGER.info("[{}] Starting {}", microservices.instanceId, microservices);
      microservices.startTransport(context.transportSupplier, context.serviceRegistry);
      microservices.createServiceEndpoint();
      microservices.startGateways();
      microservices.createDiscovery();
      microservices.doInject();
      microservices.processServiceRoles();
      microservices.startListen();
      LOGGER.info("[{}] Started {}", microservices.instanceId, microservices);
    } catch (Exception e) {
      if (microservices != null) {
        microservices.close();
      }
      context.close();
      throw Exceptions.propagate(e);
    }
    return microservices;
  }

  private void startTransport(
      Supplier<ServiceTransport> transportSupplier, ServiceRegistry serviceRegistry) {
    if (transportSupplier == null) {
      return;
    }

    serviceTransport = transportSupplier.get().start(context.dataCodecs());
    serverTransport = serviceTransport.serverTransport(serviceRegistry).bind();
    clientTransport = serviceTransport.clientTransport();
    context.clientTransport.bind(clientTransport);
    serviceAddress = prepareAddress(serverTransport.address());

    LOGGER.info(
        "[{}] Started {}, serviceAddress: {}", instanceId, serviceTransport, serviceAddress);
  }

  private static Address prepareAddress(Address address) {
    final InetAddress inetAddress;
    try {
      inetAddress = InetAddress.getByName(address.host());
    } catch (UnknownHostException e) {
      throw Exceptions.propagate(e);
    }
    if (inetAddress.isAnyLocalAddress()) {
      return Address.create(Address.getLocalIpAddress().getHostAddress(), address.port());
    } else {
      return Address.create(inetAddress.getHostAddress(), address.port());
    }
  }

  private void createServiceEndpoint() {
    serviceCall = call();

    final ServiceEndpoint.Builder builder =
        ServiceEndpoint.builder()
            .id(id.toString())
            .name(context.name)
            .address(serviceAddress)
            .contentTypes(
                context.dataCodecs().stream()
                    .map(DataCodec::contentType)
                    .collect(Collectors.toSet()))
            .tags(context.tags);

    serviceInstances =
        context.serviceProviders.stream()
            .flatMap(serviceProvider -> serviceProvider.provide(serviceCall).stream())
            .peek(this::registerService)
            .peek(s -> builder.appendServiceRegistrations(ServiceScanner.toServiceRegistrations(s)))
            .map(ServiceInfo::serviceInstance)
            .toList();

    serviceEndpoint = enhanceServiceEndpoint(builder.build());

    LOGGER.info(
        "[{}] Created serviceEndpoint: {}, serviceInstances: {}",
        instanceId,
        serviceEndpoint,
        serviceInstances);
  }

  private ServiceEndpoint enhanceServiceEndpoint(ServiceEndpoint serviceEndpoint) {
    final var address = serviceEndpoint.address();
    return ServiceEndpoint.from(serviceEndpoint)
        .address(
            Address.create(
                Optional.ofNullable(context.externalHost).orElse(address.host()),
                Optional.ofNullable(context.externalPort).orElse(address.port())))
        .serviceRegistrations(
            ServiceScanner.replacePlaceholders(serviceEndpoint.serviceRegistrations(), this))
        .build();
  }

  private void registerService(ServiceInfo serviceInfo) {
    context.serviceRegistry.registerService(
        ServiceInfo.from(serviceInfo)
            .errorMapperIfAbsent(context.defaultErrorMapper)
            .dataDecoderIfAbsent(context.defaultDataDecoder)
            .principalMapperIfAbsent(context.defaultPrincipalMapper)
            .loggerIfAbsent(context.defaultLogger)
            .interceptorIfAbsent(context.defaultInterceptor)
            .build(),
        context.schedulers,
        qualifier -> ServiceScanner.replacePlaceholders(qualifier, this));
  }

  private void startGateways() {
    for (var factory : context.gatewaySuppliers) {
      final var gateway =
          factory.get().start(serviceCall, context.serviceRegistry, context.dataCodecs());
      gateways.add(gateway);
      LOGGER.info(
          "[{}] Started {}, gateway: {}@{}", instanceId, gateway, gateway.id(), gateway.address());
    }
  }

  private void createDiscovery() {
    final ServiceDiscoveryFactory discoveryFactory = context.discoveryFactory;
    if (discoveryFactory == null) {
      return;
    }

    serviceDiscovery = discoveryFactory.createServiceDiscovery(serviceEndpoint);

    LOGGER.info("[{}] Created {}", instanceId, serviceDiscovery);
  }

  private void doInject() {
    Injector.inject(this, serviceInstances);
  }

  private void processServiceRoles() {
    final var serviceRolesProcessor = context.serviceRolesProcessor;
    if (serviceRolesProcessor != null) {
      serviceRolesProcessor.process(ServiceScanner.collectServiceRoles(serviceInstances));
    }
  }

  private void startListen() {
    if (serviceDiscovery == null) {
      return;
    }

    final var scheduler = context.discoveryScheduler();

    disposables.add(
        serviceDiscovery
            .listen()
            .publishOn(scheduler)
            .doOnNext(this::onDiscoveryEvent)
            .doOnError(ex -> LOGGER.error("[{}] Exception occurred", instanceId, ex))
            .subscribe());

    serviceDiscovery.start();
    discoveryAddress = serviceDiscovery.address();

    LOGGER.info(
        "[{}] Started {}, discoveryAddress: {}", instanceId, serviceDiscovery, discoveryAddress);
  }

  private void onDiscoveryEvent(ServiceDiscoveryEvent event) {
    final ServiceRegistry serviceRegistry = context.serviceRegistry;

    // caught per event: an error that escapes here would end the discovery stream for good
    try {
      if (event.isEndpointAdded()) {
        serviceRegistry.registerService(event.serviceEndpoint());
      }

      if (event.isEndpointLeaving() || event.isEndpointRemoved()) {
        serviceRegistry.unregisterService(event.serviceEndpoint().id());
      }

      context.discoverySink.emitNext(event, busyLooping(Duration.ofSeconds(3)));
    } catch (Exception ex) {
      LOGGER.error("[{}] Failed to process {}, skipping it", instanceId, event, ex);
    }
  }

  /**
   * Returns listening address of the {@link ServerTransport}.
   *
   * @return address, or null (if {@link ServiceTransport} was not specified)
   */
  public Address serviceAddress() {
    return serviceAddress;
  }

  /**
   * Returns new instance of {@link ServiceCall}.
   *
   * @return new instance of {@link ServiceCall}
   */
  public ServiceCall call() {
    return new ServiceCall()
        .transport(clientTransport)
        .serviceRegistry(context.serviceRegistry)
        .dataDecoder(context.defaultDataDecoder)
        .router(Routers.getRouter(RoundRobinServiceRouter.class));
  }

  /**
   * Returns an unmodifiable view of the {@link DataCodec} instances configured for this {@link
   * Microservices} instance.
   *
   * @return instance data codecs
   */
  public Collection<DataCodec> dataCodecs() {
    return context.dataCodecs();
  }

  /**
   * Returns the {@link ServiceMessageDataDecoder} configured for this {@link Microservices}
   * instance.
   *
   * @return instance data decoder
   */
  public ServiceMessageDataDecoder dataDecoder() {
    return context.defaultDataDecoder;
  }

  /**
   * Returns started gateway instances. Returned list can be empty, if {@link #gateway(String)} was
   * not called.
   *
   * @return list {@link Gateway} objects, or empty list, if gateways were not specified
   */
  public List<Gateway> gateways() {
    return gateways;
  }

  /**
   * Returns gateway by id.
   *
   * @param id gateway id
   * @return {@link Gateway} instance, or throwing exception if gateway cannot be found
   */
  public Gateway gateway(String id) {
    return gateways.stream()
        .filter(gateway -> gateway.id().equals(id))
        .findFirst()
        .orElseThrow(() -> new IllegalArgumentException("Cannot find gateway by id=" + id));
  }

  /**
   * Returns local {@link ServiceEndpoint#id()}.
   *
   * @return local {@link ServiceEndpoint#id()}
   */
  public String id() {
    return id.toString();
  }

  /**
   * Returns local {@link ServiceEndpoint} object.
   *
   * @return local {@link ServiceEndpoint} object
   */
  public ServiceEndpoint serviceEndpoint() {
    return serviceEndpoint;
  }

  /**
   * Returns list of {@link ServiceEndpoint} objects. Service endpoints being landed into {@link
   * Microservices} instance through the {@link ServiceRegistry#registerService(ServiceEndpoint)},
   * which by turn is called by listening and handling service discovery events.
   *
   * @return service endpoints
   */
  public List<ServiceEndpoint> serviceEndpoints() {
    return context.serviceRegistry.listServiceEndpoints();
  }

  /**
   * Returns service tags.
   *
   * @return service tags.
   */
  public Map<String, String> tags() {
    return context.tags;
  }

  /**
   * Returns {@link ServiceRegistry}.
   *
   * @return service registry
   */
  public ServiceRegistry serviceRegistry() {
    return context.serviceRegistry;
  }

  /**
   * Returns listening address of the {@link ServiceDiscovery}.
   *
   * @return address, or null (if {@link ServiceDiscovery} was not specified)
   */
  public Address discoveryAddress() {
    return discoveryAddress;
  }

  /**
   * Function to subscribe and listen on the stream of {@link ServiceDiscoveryEvent} objects from
   * {@link ServiceDiscovery} instance.
   *
   * @return stream of {@link ServiceDiscoveryEvent} objects
   */
  public Flux<ServiceDiscoveryEvent> listenDiscovery() {
    return context.listenDiscovery();
  }

  @Override
  public void close() {
    LOGGER.info("[{}] Closing {} ...", instanceId, this);
    closeDiscovery();
    closeGateways();
    stopServerTransport();
    processBeforeDestroy();
    closeTransport();
    context.close();
    LOGGER.info("[{}] Closed {}", instanceId, this);
  }

  private void processBeforeDestroy() {
    context
        .serviceRegistry
        .listServices()
        .forEach(
            serviceInfo -> {
              try {
                Injector.processBeforeDestroy(this, serviceInfo.serviceInstance());
              } catch (Exception e) {
                LOGGER.error(
                    "[{}][processBeforeDestroy] Exception occurred: {}", instanceId, e.toString());
              }
            });
  }

  private void closeTransport() {
    context.clientTransport.unbind();

    if (clientTransport != null) {
      try {
        clientTransport.close();
      } catch (Exception e) {
        LOGGER.error(
            "[{}][clientTransport.close] Exception occurred: {}", instanceId, e.toString());
      }
    }

    if (serviceTransport != null) {
      try {
        serviceTransport.stop();
      } catch (Exception e) {
        LOGGER.error(
            "[{}][serviceTransport.stop] Exception occurred: {}", instanceId, e.toString());
      }
    }
  }

  private void closeGateways() {
    gateways.forEach(
        gateway -> {
          try {
            gateway.stop();
          } catch (Exception e) {
            LOGGER.error("[{}][gateway.stop] Exception occurred: {}", instanceId, e.toString());
          }
        });
  }

  private void stopServerTransport() {
    if (serverTransport != null) {
      try {
        serverTransport.stop();
      } catch (Exception e) {
        LOGGER.error(
            "[{}][serverTransport.close] Exception occurred: {}", instanceId, e.toString());
      }
    }
  }

  private void closeDiscovery() {
    disposables.dispose();

    if (serviceDiscovery != null) {
      try {
        serviceDiscovery.shutdown();
      } catch (Exception e) {
        LOGGER.error("[{}][closeDiscovery] Exception occurred: {}", instanceId, e.toString());
      }
    }
  }

  public static final class Context {

    public static final String NAME_PROP_NAME = "scalecube.services.name";
    public static final String EXTERNAL_HOST_PROP_NAME = "scalecube.services.externalHost";
    public static final String EXTERNAL_PORT_PROP_NAME = "scalecube.services.externalPort";

    private final AtomicBoolean isConcluded = new AtomicBoolean();
    private final DeferredClientTransport clientTransport = new DeferredClientTransport();

    private final Properties properties;

    private String name;
    private Map<String, String> tags;
    private final List<ServiceProvider> serviceProviders = new ArrayList<>();
    private ServiceRegistry serviceRegistry;
    private PrincipalMapper defaultPrincipalMapper;
    private ServiceProviderErrorMapper defaultErrorMapper;
    private final Map<String, DataCodec> dataCodecs =
        new LinkedHashMap<>(DataCodec.withDefaults(null));
    private volatile ServiceMessageDataDecoder defaultDataDecoder;
    private boolean customDefaultDataDecoder;
    private final ServiceMessageDataDecoder deferredDataDecoder =
        new ServiceMessageDataDecoder() {
          @Override
          public ServiceMessage decodeData(ServiceMessage message, Type type) {
            return dataDecoder().decodeData(message, type);
          }

          @Override
          public ServiceMessage copyData(ServiceMessage message, Type type) {
            return dataDecoder().copyData(message, type);
          }

          @Override
          public void releaseData(ServiceMessage message) {
            dataDecoder().releaseData(message);
          }
        };
    private Logger defaultLogger;
    private ServiceMethodInterceptor defaultInterceptor;
    private String externalHost;
    private Integer externalPort;
    private ServiceDiscoveryFactory discoveryFactory;
    private Supplier<ServiceTransport> transportSupplier;
    private final List<Supplier<Gateway>> gatewaySuppliers = new ArrayList<>();
    private final Map<String, Scheduler> schedulers = new ConcurrentHashMap<>();
    private ServiceRolesProcessor serviceRolesProcessor;
    private final Sinks.Many<ServiceDiscoveryEvent> discoverySink =
        Sinks.many().multicast().directBestEffort();
    private Scheduler discoveryScheduler;

    public Context() {
      this(System.getProperties());
    }

    public Context(Properties properties) {
      this.properties = properties;
      name(properties);
      externalHost(properties);
      externalPort(properties);
    }

    private static String getProperty(Properties properties, String name) {
      final var value = properties.getProperty(name);
      return "@null".equals(value) ? null : value;
    }

    /**
     * Returns the properties this context was built from, so that components created for it (for
     * example {@code new ScalecubeServiceDiscovery(context.properties())}) read the same source.
     *
     * @return properties
     */
    public Properties properties() {
      return properties;
    }

    public String name() {
      return name;
    }

    public String externalHost() {
      return externalHost;
    }

    public Integer externalPort() {
      return externalPort;
    }

    public Context name(Properties properties) {
      return name(getProperty(properties, NAME_PROP_NAME));
    }

    public Context externalHost(Properties properties) {
      return externalHost(getProperty(properties, EXTERNAL_HOST_PROP_NAME));
    }

    public Context externalPort(Properties properties) {
      final var value = getProperty(properties, EXTERNAL_PORT_PROP_NAME);
      return externalPort(value != null ? Integer.valueOf(value) : null);
    }

    /**
     * Setter for services.
     *
     * @param services {@link ServiceInfo} objects
     * @return this
     */
    public Context services(ServiceInfo... services) {
      serviceProviders.add(call -> Arrays.stream(services).collect(Collectors.toList()));
      return this;
    }

    /**
     * Setter for services. All services that are not instance of {@link ServiceInfo} will be
     * wrapped into {@link ServiceInfo}.
     *
     * @param services services
     * @return this
     */
    public Context services(Object... services) {
      serviceProviders.add(
          call ->
              Arrays.stream(services)
                  .map(
                      s ->
                          s instanceof ServiceInfo
                              ? (ServiceInfo) s
                              : ServiceInfo.fromServiceInstance(s).build())
                  .collect(Collectors.toList()));
      return this;
    }

    /**
     * Setter for {@link ServiceProvider}.
     *
     * @param serviceProvider serviceProvider
     * @return this
     */
    public Context services(ServiceProvider serviceProvider) {
      serviceProviders.add(serviceProvider);
      return this;
    }

    /**
     * Setter for externalHost. If specified, this host will be assgined to the host of the {@link
     * ServiceEndpoint#address()}.
     *
     * @param externalHost externalHost
     * @return this
     */
    public Context externalHost(String externalHost) {
      this.externalHost = externalHost;
      return this;
    }

    /**
     * Setter for externalPort. If specified, this port will be assgined to the port of the {@link
     * ServiceEndpoint#address()}.
     *
     * @param externalPort externalPort
     * @return this
     */
    public Context externalPort(Integer externalPort) {
      this.externalPort = externalPort;
      return this;
    }

    /**
     * Setter for logical service name.
     *
     * @param name logical service name.
     * @return this
     */
    public Context name(String name) {
      this.name = name;
      return this;
    }

    /**
     * Setter for tags.
     *
     * @param tags tags
     * @return this
     */
    public Context tags(Map<String, String> tags) {
      this.tags = tags;
      return this;
    }

    /**
     * Setter for custom {@link ServiceRegistry} instance.
     *
     * @param serviceRegistry serviceRegistry
     * @return this
     */
    /**
     * Returns stream of {@link ServiceDiscoveryEvent} objects of the microservices instance started
     * from this context. Can be subscribed before {@link Microservices#start(Context)}: endpoints
     * already known at subscription time come first (as endpoint-added events), followed by live
     * events once the instance is started.
     *
     * @return stream of {@link ServiceDiscoveryEvent} objects
     */
    public Flux<ServiceDiscoveryEvent> listenDiscovery() {
      final var scheduler = discoveryScheduler();
      return Flux.defer(
              () ->
                  serviceRegistry != null
                      ? Flux.fromStream(serviceRegistry.listServiceEndpoints().stream())
                      : Flux.empty())
          .map(ServiceDiscoveryEvent::newEndpointAdded)
          .concatWith(discoverySink.asFlux().onBackpressureBuffer())
          .subscribeOn(scheduler)
          .publishOn(scheduler);
    }

    private synchronized Scheduler discoveryScheduler() {
      if (discoveryScheduler == null) {
        discoveryScheduler = Schedulers.newSingle("discovery", true);
      }
      return discoveryScheduler;
    }

    public Context serviceRegistry(ServiceRegistry serviceRegistry) {
      this.serviceRegistry = serviceRegistry;
      return this;
    }

    /**
     * Returns {@link ServiceCall} that can be used before {@link Microservices#start(Context)}, e.g.
     * to create service proxies with {@link ServiceCall#api(Class)} up front. Calls go through once
     * the microservices instance started from this context is running; before it is started, and
     * after it is closed, they fail with {@link
     * io.scalecube.services.exceptions.ServiceUnavailableException}. The service registry is taken
     * when this method is called, so set {@link #serviceRegistry(ServiceRegistry)} before calling
     * it.
     *
     * @return new {@link ServiceCall} instance bound to this context
     */
    public ServiceCall call() {
      if (serviceRegistry == null) {
        serviceRegistry = new ServiceRegistryImpl();
      }

      return new ServiceCall()
          .transport(clientTransport)
          .serviceRegistry(serviceRegistry)
          .dataDecoder(isConcluded.get() ? defaultDataDecoder : deferredDataDecoder)
          .router(Routers.getRouter(RoundRobinServiceRouter.class));
    }

    /**
     * Setter for {@link ServiceDiscoveryFactory}.
     *
     * @param discoveryFactory discoveryFactory
     * @return this
     */
    public Context discovery(ServiceDiscoveryFactory discoveryFactory) {
      this.discoveryFactory = discoveryFactory;
      return this;
    }

    /**
     * Setter for {@link ServiceTransport} supplier.
     *
     * @param transportSupplier {@link ServiceTransport} supplier
     * @return this
     */
    public Context transport(Supplier<ServiceTransport> transportSupplier) {
      this.transportSupplier = transportSupplier;
      return this;
    }

    /**
     * Adds {@link Gateway} supplier to the list of gateway suppliers.
     *
     * @param gatewaySupplier {@link Gateway} supplier
     * @return this
     */
    public Context gateway(Supplier<Gateway> gatewaySupplier) {
      gatewaySuppliers.add(gatewaySupplier);
      return this;
    }

    /**
     * Setter for default {@code errorMapper}. By default, default {@code errorMapper} is set to
     * {@link DefaultErrorMapper#INSTANCE}.
     *
     * @param errorMapper error mapper
     * @return this
     */
    public Context defaultErrorMapper(ServiceProviderErrorMapper errorMapper) {
      this.defaultErrorMapper = errorMapper;
      return this;
    }

    /**
     * Adds or replaces {@link DataCodec} implementations for this instance. Starts from {@link
     * DataCodec#defaults()}; each given codec replaces any existing codec for its {@link
     * DataCodec#contentType()}.
     *
     * @param dataCodecs data codecs to register for this instance
     * @return this
     */
    public Context dataCodecs(DataCodec... dataCodecs) {
      return dataCodecs(Arrays.asList(Objects.requireNonNull(dataCodecs, "dataCodecs")));
    }

    /**
     * Adds or replaces {@link DataCodec} implementations for this instance. Starts from {@link
     * DataCodec#defaults()}; each given codec replaces any existing codec for its {@link
     * DataCodec#contentType()}.
     *
     * @param dataCodecs data codecs to register for this instance
     * @return this
     */
    public Context dataCodecs(Collection<DataCodec> dataCodecs) {
      Objects.requireNonNull(dataCodecs, "dataCodecs");
      for (DataCodec dataCodec : dataCodecs) {
        Objects.requireNonNull(dataCodec, "dataCodec");
        final String contentType = Objects.requireNonNull(dataCodec.contentType(), "contentType");
        this.dataCodecs.put(contentType, dataCodec);
      }
      if (!customDefaultDataDecoder) {
        this.defaultDataDecoder = null;
      }
      return this;
    }

    /**
     * Returns an unmodifiable view of the {@link DataCodec} instances configured on this context.
     *
     * @return unmodifiable collection of data codecs
     */
    public Collection<DataCodec> dataCodecs() {
      return List.copyOf(dataCodecs.values());
    }

    /**
     * Returns the {@link ServiceMessageDataDecoder} for this context, building it from {@link
     * #dataCodecs()} on demand if not explicitly overridden.
     *
     * @return data decoder
     */
    public ServiceMessageDataDecoder dataDecoder() {
      var decoder = defaultDataDecoder;
      if (decoder == null) {
        synchronized (this) {
          decoder = defaultDataDecoder;
          if (decoder == null) {
            decoder = ServiceMessageDataDecoder.create(dataCodecs());
            defaultDataDecoder = decoder;
          }
        }
      }
      return decoder;
    }

    /**
     * Setter for default {@code dataDecoder}. By default, default {@code dataDecoder} is built
     * from {@link #dataCodecs()} via {@link ServiceMessageDataDecoder#create(Collection)}.
     *
     * @param dataDecoder data decoder
     * @return this
     */
    public Context defaultDataDecoder(ServiceMessageDataDecoder dataDecoder) {
      this.defaultDataDecoder = dataDecoder;
      this.customDefaultDataDecoder = dataDecoder != null;
      return this;
    }

    /**
     * Setter for default {@code principalMapper}. By default, default {@code principalMapper} is
     * null.
     *
     * @param principalMapper principalMapper (optional)
     * @return this
     */
    public Context defaultPrincipalMapper(PrincipalMapper principalMapper) {
      this.defaultPrincipalMapper = principalMapper;
      return this;
    }

    /**
     * Setter for default {@code logger}.
     *
     * @param name logger name (optional)
     * @return this
     */
    public Context defaultLogger(String name) {
      this.defaultLogger = name != null ? LoggerFactory.getLogger(name) : null;
      return this;
    }

    /**
     * Setter for default {@code logger}.
     *
     * @param clazz logger name (optional)
     * @return this
     */
    public Context defaultLogger(Class<?> clazz) {
      this.defaultLogger = clazz != null ? LoggerFactory.getLogger(clazz) : null;
      return this;
    }

    /**
     * Setter for default {@code logger}.
     *
     * @param logger logger (optional)
     * @return this
     */
    public Context defaultLogger(Logger logger) {
      this.defaultLogger = logger;
      return this;
    }

    /**
     * Setter for default {@code interceptor}. By default, default {@code interceptor} is null.
     *
     * @param interceptor interceptor of the service method invocations (optional)
     * @return this
     */
    public Context defaultInterceptor(ServiceMethodInterceptor interceptor) {
      this.defaultInterceptor = interceptor;
      return this;
    }

    /**
     * Adds {@link Scheduler} supplier to the list of scheduler suppliers.
     *
     * @param name scheduler name
     * @param supplier {@link Scheduler} supplier
     * @return this
     */
    public Context scheduler(String name, Supplier<Scheduler> supplier) {
      schedulers.put(name, supplier.get());
      return this;
    }

    /**
     * Setter for {@link ServiceRolesProcessor}.
     *
     * @param serviceRolesProcessor serviceRolesProcessor
     * @return this
     */
    public Context serviceRolesProcessor(ServiceRolesProcessor serviceRolesProcessor) {
      this.serviceRolesProcessor = serviceRolesProcessor;
      return this;
    }

    private Context conclude() {
      if (!isConcluded.compareAndSet(false, true)) {
        throw new ConcurrentModificationException("Context is already concluded");
      }

      if (defaultErrorMapper == null) {
        defaultErrorMapper = DefaultErrorMapper.INSTANCE;
      }

      dataDecoder();

      if (name == null) {
        name = Long.toHexString(Long.MAX_VALUE & UUID.randomUUID().getMostSignificantBits());
      }

      if (tags == null) {
        tags = new HashMap<>();
      }

      if (serviceRegistry == null) {
        serviceRegistry = new ServiceRegistryImpl();
      }

      schedulers.put("parallel", Schedulers.parallel());
      schedulers.put("single", Schedulers.single());
      schedulers.put("boundedElastic", Schedulers.boundedElastic());
      schedulers.put("immediate", Schedulers.immediate());

      return this;
    }

    private void close() {
      schedulers.values().forEach(Scheduler::dispose);
      schedulers.clear();
      synchronized (this) {
        if (discoveryScheduler != null) {
          discoveryScheduler.dispose();
        }
      }
    }
  }
}
