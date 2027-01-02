/*
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package io.trino.server.testing;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import com.google.common.io.Closer;
import com.google.common.net.HostAndPort;
import com.google.errorprone.annotations.concurrent.GuardedBy;
import com.google.inject.Inject;
import com.google.inject.Injector;
import com.google.inject.Key;
import com.google.inject.Module;
import com.google.inject.Scopes;
import com.google.inject.TypeLiteral;
import dev.failsafe.Failsafe;
import dev.failsafe.RetryPolicy;
import io.airlift.bootstrap.Bootstrap;
import io.airlift.bootstrap.LifeCycleManager;
import io.airlift.http.server.testing.TestingHttpServer;
import io.airlift.http.server.testing.TestingHttpServerModule;
import io.airlift.http.server.tracing.TracingServletFilter;
import io.airlift.jaxrs.JaxrsModule;
import io.airlift.jmx.testing.TestingJmxModule;
import io.airlift.json.JsonModule;
import io.airlift.log.Level;
import io.airlift.log.Logging;
import io.airlift.node.testing.TestingNodeModule;
import io.airlift.openmetrics.JmxOpenMetricsModule;
import io.airlift.tracing.TracingModule;
import io.opentelemetry.api.trace.Span;
import io.opentelemetry.sdk.trace.SpanProcessor;
import io.trino.Session;
import io.trino.SystemSessionPropertiesProvider;
import io.trino.cache.CacheManagerConfig;
import io.trino.cache.CacheManagerRegistry;
import io.trino.connector.CatalogHandle;
import io.trino.connector.CatalogManagerConfig.CatalogMangerKind;
import io.trino.connector.CatalogManagerModule;
import io.trino.connector.CatalogStoreManager;
import io.trino.connector.ConnectorServicesProvider;
import io.trino.cost.StatsCalculator;
import io.trino.dispatcher.DispatchManager;
import io.trino.eventlistener.EventListenerConfig;
import io.trino.eventlistener.EventListenerManager;
import io.trino.exchange.ExchangeManagerConfig;
import io.trino.exchange.ExchangeManagerRegistry;
import io.trino.execution.FailureInjector;
import io.trino.execution.FailureInjector.InjectedFailureType;
import io.trino.execution.QueryInfo;
import io.trino.execution.QueryManager;
import io.trino.execution.SqlTaskManager;
import io.trino.execution.StateMachine.StateChangeListener;
import io.trino.execution.resourcegroups.InternalResourceGroupManager;
import io.trino.execution.v2.spill.SpillObjectStoreRegistry;
import io.trino.memory.ClusterMemoryManager;
import io.trino.memory.LocalMemoryManager;
import io.trino.metadata.CatalogManager;
import io.trino.metadata.GlobalFunctionCatalog;
import io.trino.metadata.SessionPropertyManager;
import io.trino.metadata.TablePropertyManager;
import io.trino.node.Announcer;
import io.trino.node.InternalNode;
import io.trino.node.InternalNodeManager;
import io.trino.node.NodeManagerModule;
import io.trino.security.AccessControl;
import io.trino.security.AccessControlConfig;
import io.trino.security.AccessControlManager;
import io.trino.security.GroupProviderManager;
import io.trino.server.NodeStateManager;
import io.trino.server.NodeStateManager.CurrentNodeState;
import io.trino.server.PluginInstaller;
import io.trino.server.PrefixObjectNameGeneratorModule;
import io.trino.server.QuerySessionSupplier;
import io.trino.server.ServerMainModule;
import io.trino.server.SessionContext;
import io.trino.server.SessionPropertyDefaults;
import io.trino.server.SessionSupplier;
import io.trino.server.ShutdownAction;
import io.trino.server.StartupStatus;
import io.trino.server.protocol.spooling.SpoolingManagerRegistry;
import io.trino.server.security.CertificateAuthenticatorManager;
import io.trino.server.security.ServerSecurityModule;
import io.trino.spi.ErrorType;
import io.trino.spi.NodeVersion;
import io.trino.spi.Plugin;
import io.trino.spi.QueryId;
import io.trino.spi.catalog.CatalogName;
import io.trino.spi.connector.Connector;
import io.trino.spi.connector.ConnectorName;
import io.trino.spi.eventlistener.EventListener;
import io.trino.spi.function.FunctionBundle;
import io.trino.spi.security.GroupProvider;
import io.trino.spi.security.SystemAccessControl;
import io.trino.spi.session.PropertyMetadata;
import io.trino.split.PageSourceManager;
import io.trino.split.SplitManager;
import io.trino.sql.PlannerContext;
import io.trino.sql.analyzer.AnalyzerFactory;
import io.trino.sql.analyzer.QueryExplainer;
import io.trino.sql.analyzer.QueryExplainerFactory;
import io.trino.sql.planner.NodePartitioningManager;
import io.trino.sql.planner.Plan;
import io.trino.testing.ProcedureTester;
import io.trino.testing.TestingAccessControlManager;
import io.trino.testing.TestingEventListenerManager;
import io.trino.testing.TestingGroupProvider;
import io.trino.testing.TestingGroupProviderManager;
import io.trino.testing.TestingWarningCollectorModule;
import io.trino.tracing.ForTracing;
import io.trino.tracing.TracingAccessControl;
import io.trino.transaction.TransactionManager;
import io.trino.transaction.TransactionManagerModule;
import jakarta.servlet.Filter;
import org.weakref.jmx.guice.MBeanModule;

import javax.management.MBeanServer;

import java.io.Closeable;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.net.URI;
import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.util.HashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.CountDownLatch;
import java.util.function.Consumer;

import static com.google.common.base.Preconditions.checkArgument;
import static com.google.common.base.Preconditions.checkState;
import static com.google.common.io.MoreFiles.deleteRecursively;
import static com.google.common.io.RecursiveDeleteOption.ALLOW_INSECURE;
import static com.google.common.util.concurrent.Futures.getUnchecked;
import static com.google.inject.multibindings.Multibinder.newSetBinder;
import static com.google.inject.multibindings.OptionalBinder.newOptionalBinder;
import static com.google.inject.util.Modules.EMPTY_MODULE;
import static io.trino.spi.type.VarcharType.VARCHAR;
import static java.lang.Boolean.parseBoolean;
import static java.lang.Integer.parseInt;
import static java.nio.file.Files.createTempDirectory;
import static java.nio.file.Files.isDirectory;
import static java.util.Objects.requireNonNull;
import static java.util.Objects.requireNonNullElse;
import static java.util.UUID.randomUUID;
import static java.util.concurrent.TimeUnit.MILLISECONDS;

public class TestingTrinoServer
        implements Closeable
{
    static {
        Logging logging = Logging.initialize();
        logging.setLevel("io.trino.connector.CatalogStoreManager", Level.WARN);
        logging.setLevel("io.trino.server.PluginManager", Level.WARN);
        logging.setLevel("io.trino.memory.RemoteNodeMemory", Level.ERROR);
        logging.setLevel("io.trino.event.QueryMonitor", Level.ERROR);
        logging.setLevel("org.eclipse.jetty", Level.ERROR);
        logging.setLevel("io.airlift.http.server", Level.WARN);
        logging.setLevel("io.airlift.concurrent.BoundedExecutor", Level.OFF);

        // Trino server behavior does not depend on locale settings.
        // Use en_US as this is what Trino is tested with.
        Locale.setDefault(Locale.US);
    }

    public static final String SESSION_START_TIME_PROPERTY = "session_start_time";
    private static final String VERSION = "testversion";

    public static TestingTrinoServer create()
    {
        return builder().build();
    }

    public static Builder builder()
    {
        return new Builder();
    }

    private final String instanceId;
    private final Injector injector;
    private final Path baseDataDir;
    private final boolean preserveData;
    private final LifeCycleManager lifeCycleManager;
    private final PluginInstaller pluginInstaller;
    private final InternalNode currentNode;
    private final Optional<CatalogManager> catalogManager;
    private final TestingHttpServer server;
    private final TransactionManager transactionManager;
    private final TablePropertyManager tablePropertyManager;
    private final PlannerContext plannerContext;
    private final QueryExplainer queryExplainer;
    private final SessionPropertyManager sessionPropertyManager;
    private final GlobalFunctionCatalog globalFunctionCatalog;
    private final StatsCalculator statsCalculator;
    private final TestingAccessControlManager accessControl;
    private final TestingGroupProviderManager groupProvider;
    private final ProcedureTester procedureTester;
    private final Optional<InternalResourceGroupManager<?>> resourceGroupManager;
    private final SessionPropertyDefaults sessionPropertyDefaults;
    private final SplitManager splitManager;
    private final PageSourceManager pageSourceManager;
    private final NodePartitioningManager nodePartitioningManager;
    private final ClusterMemoryManager clusterMemoryManager;
    private final LocalMemoryManager localMemoryManager;
    private final InternalNodeManager nodeManager;
    private final DispatchManager dispatchManager;
    private final QueryManager queryManager;
    private final SqlTaskManager taskManager;
    private final NodeStateManager nodeStateManager;
    private final ShutdownAction shutdownAction;
    private final MBeanServer mBeanServer;
    private final boolean coordinator;
    private final FailureInjector failureInjector;
    private final ExchangeManagerRegistry exchangeManagerRegistry;
    private final CacheManagerRegistry cacheManagerRegistry;
    private final SpoolingManagerRegistry spoolingManagerRegistry;
    private final SpillObjectStoreRegistry spillObjectStoreRegistry;

    public static class TestShutdownAction
            implements ShutdownAction
    {
        private final CountDownLatch shutdownCalled = new CountDownLatch(1);

        @GuardedBy("this")
        private boolean isWorkerShutdown;

        @Override
        public synchronized void onShutdown()
        {
            isWorkerShutdown = true;
            shutdownCalled.countDown();
        }

        public void waitForShutdownComplete(long millis)
                throws InterruptedException
        {
            shutdownCalled.await(millis, MILLISECONDS);
        }

        public synchronized boolean isWorkerShutdown()
        {
            return isWorkerShutdown;
        }
    }

    private TestingTrinoServer(
            boolean coordinator,
            Map<String, String> properties,
            Optional<String> environment,
            Module additionalModule,
            Optional<Path> baseDataDir,
            Optional<SpanProcessor> spanProcessor,
            Optional<FactoryConfiguration> systemAccessControlConfiguration,
            Optional<FactoryConfiguration> spoolingConfiguration,
            Optional<List<SystemAccessControl>> systemAccessControls,
            List<EventListener> eventListeners,
            Consumer<TestingTrinoServer> additionalConfiguration,
            CatalogMangerKind catalogMangerKind)
    {
        this.instanceId = randomUUID().toString();
        this.coordinator = coordinator;

        this.baseDataDir = baseDataDir.orElseGet(TestingTrinoServer::tempDirectory);
        this.preserveData = baseDataDir.isPresent();

        properties = new HashMap<>(properties);
        int httpPort = parseInt(requireNonNullElse(properties.remove("http-server.http.port"), "0"));

        Map<String, String> defaultProperties = new HashMap<>();
        // Use small HTTP server and internal HTTP client thread pools in tests
        if (parseBoolean(properties.getOrDefault("http-server.http.enabled", "true"))) {
            defaultProperties.put("http-server.http.acceptor-threads", "1");
            defaultProperties.put("http-server.http.selector-threads", "1");
        }
        if (parseBoolean(properties.getOrDefault("http-server.https.enabled", "false"))) {
            defaultProperties.put("http-server.https.acceptor-threads", "1");
            defaultProperties.put("http-server.https.selector-threads", "1");
        }
        addHttpClientDefaults(defaultProperties, properties, "exchange");
        if (properties.getOrDefault("discovery.type", "announce").equalsIgnoreCase("announce")) {
            addHttpClientDefaults(defaultProperties, properties, "announcer");
        }

        // Use small task and exchange thread pools in tests
        defaultProperties.put("task.http-response-threads", "4");
        defaultProperties.put("task.http-timeout-threads", "1");
        defaultProperties.put("task.task-notification-threads", "2");
        defaultProperties.put("task.driver-timeout-threads", "1");
        defaultProperties.put("exchange.page-buffer-client.max-callback-threads", "4");

        if (coordinator) {
            addHttpClientDefaults(defaultProperties, properties, "node-manager");
            addHttpClientDefaults(defaultProperties, properties, "worker-info");
            addHttpClientDefaults(defaultProperties, properties, "memory-manager");
            addHttpClientDefaults(defaultProperties, properties, "scheduler");
            if (parseBoolean(properties.getOrDefault("coordinator.high-availability.enabled", "false"))) {
                addHttpClientDefaults(defaultProperties, properties, "peer-coordinator");
            }
            if (catalogMangerKind == CatalogMangerKind.DYNAMIC) {
                addHttpClientDefaults(defaultProperties, properties, "catalog-prune");
                defaultProperties.put("catalog.store", "memory");
            }

            // Use small coordinator thread pools in tests
            defaultProperties.put("query.manager-executor-pool-size", "2");
            defaultProperties.put("query.executor-pool-size", "64");
            defaultProperties.put("query.max-state-machine-callback-threads", "2");
            defaultProperties.put("query.max-split-manager-callback-threads", "4");
            defaultProperties.put("query.remote-task.max-callback-threads", "8");
            defaultProperties.put("query.dispatcher-query-pool-size", "4");
        }
        // Reduce memory footprint in tests
        defaultProperties.put("exchange.max-buffer-size", "4MB");
        // Caller properties override defaults
        defaultProperties.putAll(properties);

        ImmutableMap.Builder<String, String> serverProperties = ImmutableMap.<String, String>builder()
                .putAll(defaultProperties)
                .put("coordinator", String.valueOf(coordinator))
                .put("catalog.management", catalogMangerKind.name())
                .put("task.concurrency", "4")
                .put("task.max-worker-threads", "4")
                // Use task.min-writer-count > 1, as this allows to expose writer-concurrency related bugs.
                .put("task.min-writer-count", "2")
                .put("exchange.client-threads", "4")
                .put("internal-communication.shared-secret", "internal-communication-shared-secret")
                .put("plugin.dir", baseDataDir
                        .orElseGet(TestingTrinoServer::tempDirectory)
                        .toString());

        if (coordinator) {
            // Reduce memory footprint in tests
            serverProperties.put("query.min-expire-age", "5s");
        }

        serverProperties.put("optimizer.ignore-stats-calculator-failures", "false");

        ImmutableList.Builder<Module> modules = ImmutableList.<Module>builder()
                .add(new TestingNodeModule(environment))
                .add(new TestingHttpServerModule("testing-trino-" + instanceId, httpPort))
                .add(new JsonModule())
                .add(new JaxrsModule())
                .add(new MBeanModule())
                .add(new PrefixObjectNameGeneratorModule("io.trino"))
                .add(new TestingJmxModule())
                .add(new JmxOpenMetricsModule())
                .add(new TracingModule("trino", VERSION))
                .add(new ServerSecurityModule())
                .add(new CatalogManagerModule())
                .add(new TransactionManagerModule())
                .add(new NodeManagerModule(VERSION))
                .add(new ServerMainModule(VERSION))
                .add(new TestingWarningCollectorModule())
                .add(binder -> {
                    newSetBinder(binder, Filter.class)
                            .addBinding()
                            .to(TracingServletFilter.class);
                    binder.bind(NodeVersion.class).toInstance(new NodeVersion(VERSION));
                    binder.bind(EventListenerConfig.class).in(Scopes.SINGLETON);
                    binder.bind(ExchangeManagerConfig.class).in(Scopes.SINGLETON);
                    binder.bind(CacheManagerConfig.class).in(Scopes.SINGLETON);
                    binder.bind(AccessControlConfig.class).in(Scopes.SINGLETON);
                    binder.bind(TestingAccessControlManager.class).in(Scopes.SINGLETON);
                    binder.bind(TestingGroupProvider.class).in(Scopes.SINGLETON);
                    binder.bind(TestingEventListenerManager.class).in(Scopes.SINGLETON);
                    binder.bind(AccessControlManager.class).to(TestingAccessControlManager.class).in(Scopes.SINGLETON);
                    binder.bind(EventListenerManager.class).to(TestingEventListenerManager.class).in(Scopes.SINGLETON);
                    binder.bind(TestingGroupProviderManager.class).in(Scopes.SINGLETON);
                    binder.bind(GroupProvider.class).to(TestingGroupProviderManager.class).in(Scopes.SINGLETON);
                    binder.bind(GroupProviderManager.class).to(TestingGroupProviderManager.class).in(Scopes.SINGLETON);
                    binder.bind(AccessControl.class).annotatedWith(ForTracing.class).to(AccessControlManager.class).in(Scopes.SINGLETON);
                    binder.bind(AccessControl.class).to(TracingAccessControl.class).in(Scopes.SINGLETON);
                    binder.bind(ShutdownAction.class).to(TestShutdownAction.class).in(Scopes.SINGLETON);
                    binder.bind(CurrentNodeState.class).in(Scopes.SINGLETON);
                    binder.bind(NodeStateManager.class).in(Scopes.SINGLETON);
                    binder.bind(ProcedureTester.class).in(Scopes.SINGLETON);
                    binder.bind(ExchangeManagerRegistry.class).in(Scopes.SINGLETON);
                    binder.bind(CacheManagerRegistry.class).in(Scopes.SINGLETON);
                    spanProcessor.ifPresent(processor -> newSetBinder(binder, SpanProcessor.class).addBinding().toInstance(processor));

                    newSetBinder(binder, SystemSessionPropertiesProvider.class)
                            .addBinding().toInstance(() -> List.of(new PropertyMetadata<>(
                                    SESSION_START_TIME_PROPERTY,
                                    "Override session start time",
                                    VARCHAR,
                                    Instant.class,
                                    null,
                                    true,
                                    millis -> Instant.parse((String) millis),
                                    Instant::toString)));
                    if (coordinator) {
                        binder.bind(QuerySessionSupplier.class).in(Scopes.SINGLETON);
                        newOptionalBinder(binder, SessionSupplier.class).setBinding().to(TestingSessionSupplier.class).in(Scopes.SINGLETON);
                    }
                });

        modules.add(additionalModule);

        Bootstrap app = new Bootstrap("io.trino.bootstrap.engine", modules.build());

        Map<String, String> optionalProperties = new HashMap<>();
        environment.ifPresent(env -> optionalProperties.put("node.environment", env));

        injector = app
                .doNotInitializeLogging()
                .setRequiredConfigurationProperties(serverProperties.buildOrThrow())
                .setOptionalConfigurationProperties(optionalProperties)
                .quiet()
                .initialize();

        injector.getInstance(Announcer.class).start();

        lifeCycleManager = injector.getInstance(LifeCycleManager.class);

        pluginInstaller = injector.getInstance(PluginInstaller.class);

        currentNode = injector.getInstance(InternalNode.class);

        var catalogStoreManager = injector.getInstance(Key.get(new TypeLiteral<Optional<CatalogStoreManager>>() {}));
        catalogStoreManager.ifPresent(CatalogStoreManager::loadConfiguredCatalogStore);

        Optional<CatalogManager> catalogManager = Optional.empty();
        if (injector.getExistingBinding(Key.get(CatalogManager.class)) != null) {
            catalogManager = Optional.of(injector.getInstance(CatalogManager.class));
        }
        this.catalogManager = catalogManager;

        server = injector.getInstance(TestingHttpServer.class);
        transactionManager = injector.getInstance(TransactionManager.class);
        tablePropertyManager = injector.getInstance(TablePropertyManager.class);
        globalFunctionCatalog = injector.getInstance(GlobalFunctionCatalog.class);
        plannerContext = injector.getInstance(PlannerContext.class);
        accessControl = injector.getInstance(TestingAccessControlManager.class);
        groupProvider = injector.getInstance(TestingGroupProviderManager.class);
        procedureTester = injector.getInstance(ProcedureTester.class);
        splitManager = injector.getInstance(SplitManager.class);
        pageSourceManager = injector.getInstance(PageSourceManager.class);
        sessionPropertyManager = injector.getInstance(SessionPropertyManager.class);
        if (coordinator) {
            dispatchManager = injector.getInstance(DispatchManager.class);
            queryManager = injector.getInstance(QueryManager.class);
            queryExplainer = injector.getInstance(QueryExplainerFactory.class)
                    .createQueryExplainer(injector.getInstance(AnalyzerFactory.class));
            resourceGroupManager = Optional.of((InternalResourceGroupManager<?>) injector.getInstance(InternalResourceGroupManager.class));
            sessionPropertyDefaults = injector.getInstance(SessionPropertyDefaults.class);
            nodePartitioningManager = injector.getInstance(NodePartitioningManager.class);
            clusterMemoryManager = injector.getInstance(ClusterMemoryManager.class);
            statsCalculator = injector.getInstance(StatsCalculator.class);
            injector.getInstance(CertificateAuthenticatorManager.class).useDefaultAuthenticator();
            nodeManager = injector.getInstance(InternalNodeManager.class);
        }
        else {
            dispatchManager = null;
            queryManager = null;
            queryExplainer = null;
            resourceGroupManager = Optional.empty();
            sessionPropertyDefaults = null;
            nodePartitioningManager = null;
            clusterMemoryManager = null;
            statsCalculator = null;
            nodeManager = null;
        }
        localMemoryManager = injector.getInstance(LocalMemoryManager.class);
        nodeStateManager = injector.getInstance(NodeStateManager.class);
        taskManager = injector.getInstance(SqlTaskManager.class);
        shutdownAction = injector.getInstance(ShutdownAction.class);
        mBeanServer = injector.getInstance(MBeanServer.class);
        failureInjector = injector.getInstance(FailureInjector.class);
        exchangeManagerRegistry = injector.getInstance(ExchangeManagerRegistry.class);
        cacheManagerRegistry = injector.getInstance(CacheManagerRegistry.class);
        spoolingManagerRegistry = injector.getInstance(SpoolingManagerRegistry.class);
        spillObjectStoreRegistry = injector.getInstance(SpillObjectStoreRegistry.class);

        systemAccessControlConfiguration.ifPresentOrElse(
                configuration -> {
                    checkArgument(systemAccessControls.isEmpty(), "systemAccessControlConfiguration and systemAccessControls cannot be both present");
                    accessControl.loadSystemAccessControl(configuration.factoryName(), configuration.configuration());
                },
                () -> accessControl.setSystemAccessControls(systemAccessControls.orElseThrow()));

        spoolingConfiguration.ifPresent(config ->
                spoolingManagerRegistry.loadSpoolingManager(config.factoryName(), config.configuration()));

        EventListenerManager eventListenerManager = injector.getInstance(EventListenerManager.class);
        eventListeners.forEach(eventListenerManager::addEventListener);

        Announcer announcer = injector.getInstance(Announcer.class);
        // An announcement can time out when the JVM is under load, e.g. during a long GC pause
        Failsafe.with(RetryPolicy.builder()
                        .withMaxAttempts(-1)
                        .withMaxDuration(Duration.ofMinutes(1))
                        .withDelay(Duration.ofMillis(100))
                        .build())
                .run(() -> getUnchecked(announcer.forceAnnounce()));
        // Must be run before startup is considered complete and node will therefore accept tasks.
        // Technically `this` reference might escape here. However, the object is fully constructed.
        additionalConfiguration.accept(this);
        injector.getInstance(StartupStatus.class).startupComplete();
    }

    @Override
    public void close()
            throws IOException
    {
        try (Closer closer = Closer.create()) {
            closer.register(() -> {
                if (isDirectory(baseDataDir) && !preserveData) {
                    deleteRecursively(baseDataDir, ALLOW_INSECURE);
                }
            });

            closer.register(() -> {
                if (lifeCycleManager != null) {
                    lifeCycleManager.stop();
                }
            });
        }
    }

    public void installPlugin(Plugin plugin)
    {
        pluginInstaller.installPlugin(plugin);
    }

    public InternalNode getCurrentNode()
    {
        return currentNode;
    }

    public DispatchManager getDispatchManager()
    {
        return dispatchManager;
    }

    public QueryManager getQueryManager()
    {
        return queryManager;
    }

    public Optional<Plan> getQueryPlan(QueryId queryId)
    {
        return queryManager.getQueryPlan(queryId);
    }

    public QueryInfo getFullQueryInfo(QueryId queryId)
    {
        return queryManager.getFullQueryInfo(queryId);
    }

    public void addFinalQueryInfoListener(QueryId queryId, StateChangeListener<QueryInfo> stateChangeListener)
    {
        queryManager.addFinalQueryInfoListener(queryId, stateChangeListener);
    }

    public void createCatalog(String catalogName, String connectorName)
    {
        createCatalog(catalogName, connectorName, ImmutableMap.of());
    }

    public void createCatalog(String catalogName, String connectorName, Map<String, String> properties)
    {
        if (catalogManager.isEmpty()) {
            // this is a worker so catalogs are dynamically registered
            return;
        }
        catalogManager.get().createCatalog(new CatalogName(catalogName), new ConnectorName(connectorName), properties, false);
    }

    public void loadExchangeManager(String name, Map<String, String> properties)
    {
        exchangeManagerRegistry.loadExchangeManager(name, properties);
    }

    public void loadBlobCacheManager(String name, Map<String, String> properties)
    {
        cacheManagerRegistry.loadBlobCacheManager(name, properties);
    }

    public void loadSpoolingManager(String name, Map<String, String> properties)
    {
        spoolingManagerRegistry.loadSpoolingManager(name, properties);
    }

    public void loadSpillObjectStore(String name, Map<String, String> properties)
    {
        spillObjectStoreRegistry.loadSpillObjectStore(name, properties);
    }

    public Path getBaseDataDir()
    {
        return baseDataDir;
    }

    public URI getBaseUrl()
    {
        return server.getBaseUrl();
    }

    public URI getHttpsBaseUrl()
    {
        return server.getHttpServerInfo().getHttpsUri();
    }

    public URI resolve(String path)
    {
        return server.getBaseUrl().resolve(path);
    }

    public HostAndPort getAddress()
    {
        return HostAndPort.fromParts(getBaseUrl().getHost(), getBaseUrl().getPort());
    }

    public HostAndPort getHttpsAddress()
    {
        URI httpsUri = server.getHttpServerInfo().getHttpsUri();
        return HostAndPort.fromParts(httpsUri.getHost(), httpsUri.getPort());
    }

    public TransactionManager getTransactionManager()
    {
        return transactionManager;
    }

    public TablePropertyManager getTablePropertyManager()
    {
        return tablePropertyManager;
    }

    public PlannerContext getPlannerContext()
    {
        return plannerContext;
    }

    public QueryExplainer getQueryExplainer()
    {
        return queryExplainer;
    }

    public SessionPropertyManager getSessionPropertyManager()
    {
        return sessionPropertyManager;
    }

    public void addFunctions(FunctionBundle functionBundle)
    {
        globalFunctionCatalog.addFunctions(functionBundle);
    }

    public StatsCalculator getStatsCalculator()
    {
        checkState(coordinator, "not a coordinator");
        return statsCalculator;
    }

    public TestingAccessControlManager getAccessControl()
    {
        return accessControl;
    }

    public TestingGroupProviderManager getGroupProvider()
    {
        return groupProvider;
    }

    public ProcedureTester getProcedureTester()
    {
        return procedureTester;
    }

    public SplitManager getSplitManager()
    {
        return splitManager;
    }

    public PageSourceManager getPageSourceManager()
    {
        return pageSourceManager;
    }

    public Optional<InternalResourceGroupManager<?>> getResourceGroupManager()
    {
        return resourceGroupManager;
    }

    public SessionPropertyDefaults getSessionPropertyDefaults()
    {
        return sessionPropertyDefaults;
    }

    public NodePartitioningManager getNodePartitioningManager()
    {
        return nodePartitioningManager;
    }

    public LocalMemoryManager getLocalMemoryManager()
    {
        return localMemoryManager;
    }

    public ClusterMemoryManager getClusterMemoryManager()
    {
        checkState(coordinator, "not a coordinator");
        return clusterMemoryManager;
    }

    public MBeanServer getMbeanServer()
    {
        return mBeanServer;
    }

    public NodeStateManager getNodeStateManager()
    {
        return nodeStateManager;
    }

    public SqlTaskManager getTaskManager()
    {
        return taskManager;
    }

    public ShutdownAction getShutdownAction()
    {
        return shutdownAction;
    }

    public Connector getConnector(String catalogName)
    {
        checkState(coordinator, "not a coordinator");
        CatalogHandle catalogHandle = catalogManager.orElseThrow().getCatalog(new CatalogName(catalogName))
                .orElseThrow(() -> new IllegalArgumentException("Catalog '%s' not found".formatted(catalogName)))
                .getCatalogHandle();
        return injector.getInstance(ConnectorServicesProvider.class)
                .getConnectorServices(catalogHandle)
                .getConnector();
    }

    public boolean isCoordinator()
    {
        return coordinator;
    }

    public void refreshNodes()
    {
        checkState(coordinator, "Current server is not a coordinator");
        nodeManager.refreshNodes(true);
    }

    public int getWorkerCount()
    {
        return (int) nodeManager.getAllNodes().activeNodes().stream()
                .filter(node -> !currentNode.equals(node))
                .count();
    }

    public <T> T getInstance(Key<T> key)
    {
        return injector.getInstance(key);
    }

    public void injectTaskFailure(
            String traceToken,
            int stageId,
            int partitionId,
            int attemptId,
            InjectedFailureType injectionType,
            Optional<ErrorType> errorType)
    {
        failureInjector.injectTaskFailure(
                traceToken,
                stageId,
                partitionId,
                attemptId,
                injectionType,
                errorType);
    }

    private static void addHttpClientDefaults(Map<String, String> defaultProperties, Map<String, String> callerProperties, String clientName)
    {
        defaultProperties.put(clientName + ".http-client.min-threads", "1");
        if (!callerProperties.containsKey(clientName + ".http-client.min-threads")) {
            defaultProperties.put(clientName + ".http-client.max-threads", "4");
        }
        defaultProperties.put(clientName + ".http-client.selector-count", "1");
    }

    private static Path tempDirectory()
    {
        try {
            return createTempDirectory("TrinoTest");
        }
        catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    public static class Builder
    {
        private boolean coordinator = true;
        private Map<String, String> properties = ImmutableMap.of();
        private Optional<String> environment = Optional.empty();
        private Module additionalModule = EMPTY_MODULE;
        private Optional<Path> baseDataDir = Optional.empty();
        private Optional<SpanProcessor> spanProcessor = Optional.empty();
        private Optional<FactoryConfiguration> systemAccessControlConfiguration = Optional.empty();
        private Optional<FactoryConfiguration> spoolingConfiguration = Optional.empty();
        private Optional<List<SystemAccessControl>> systemAccessControls = Optional.of(ImmutableList.of());
        private List<EventListener> eventListeners = ImmutableList.of();
        private Consumer<TestingTrinoServer> additionalConfiguration = _ -> {};
        private CatalogMangerKind catalogMangerKind = CatalogMangerKind.DYNAMIC;

        public Builder setCoordinator(boolean coordinator)
        {
            this.coordinator = coordinator;
            return this;
        }

        public Builder addProperty(String name, String value)
        {
            this.properties = ImmutableMap.<String, String>builder()
                    .putAll(properties)
                    .put(name, value)
                    .buildOrThrow();
            return this;
        }

        public Builder overrideProperties(Map<String, String> properties)
        {
            ImmutableMap.Builder<String, String> builder = ImmutableMap.builder();
            this.properties.forEach((k, v) -> {
                if (!properties.containsKey(k)) {
                    builder.put(k, v);
                }
            });
            builder.putAll(properties);
            this.properties = builder.buildOrThrow();
            return this;
        }

        public Builder setProperties(Map<String, String> properties)
        {
            this.properties = ImmutableMap.copyOf(requireNonNull(properties, "properties is null"));
            return this;
        }

        public Builder setEnvironment(String environment)
        {
            this.environment = Optional.of(environment);
            return this;
        }

        public Builder setAdditionalModule(Module additionalModule)
        {
            this.additionalModule = requireNonNull(additionalModule, "additionalModule is null");
            return this;
        }

        public Builder setBaseDataDir(Optional<Path> baseDataDir)
        {
            this.baseDataDir = requireNonNull(baseDataDir, "baseDataDir is null");
            return this;
        }

        public Builder setSpanProcessor(SpanProcessor spanProcessor)
        {
            this.spanProcessor = Optional.of(spanProcessor);
            return this;
        }

        public Builder setSystemAccessControlConfiguration(Optional<FactoryConfiguration> systemAccessControlConfiguration)
        {
            this.systemAccessControlConfiguration = requireNonNull(systemAccessControlConfiguration, "systemAccessControlConfiguration is null");
            return this;
        }

        public Builder setSystemAccessControl(SystemAccessControl systemAccessControl)
        {
            return setSystemAccessControls(Optional.of(ImmutableList.of(requireNonNull(systemAccessControl, "systemAccessControl is null"))));
        }

        public Builder setSystemAccessControls(Optional<List<SystemAccessControl>> systemAccessControls)
        {
            this.systemAccessControls = systemAccessControls.map(ImmutableList::copyOf);
            return this;
        }

        public Builder setEventListeners(List<EventListener> eventListeners)
        {
            this.eventListeners = ImmutableList.copyOf(requireNonNull(eventListeners, "eventListeners is null"));
            return this;
        }

        public Builder setAdditionalConfiguration(Consumer<TestingTrinoServer> additionalConfiguration)
        {
            this.additionalConfiguration = additionalConfiguration;
            return this;
        }

        public Builder setCatalogMangerKind(CatalogMangerKind catalogMangerKind)
        {
            this.catalogMangerKind = requireNonNull(catalogMangerKind, "catalogMangerKind is null");
            return this;
        }

        public TestingTrinoServer build()
        {
            return new TestingTrinoServer(
                    coordinator,
                    properties,
                    environment,
                    additionalModule,
                    baseDataDir,
                    spanProcessor,
                    systemAccessControlConfiguration,
                    spoolingConfiguration,
                    systemAccessControls,
                    eventListeners,
                    additionalConfiguration,
                    catalogMangerKind);
        }
    }

    private static class TestingSessionSupplier
            implements SessionSupplier
    {
        private final QuerySessionSupplier querySessionSupplier;

        @Inject
        public TestingSessionSupplier(QuerySessionSupplier querySessionSupplier)
        {
            this.querySessionSupplier = querySessionSupplier;
        }

        @Override
        public Session createSession(QueryId queryId, Span querySpan, SessionContext context)
        {
            Session session = querySessionSupplier.createSession(queryId, querySpan, context);
            Instant sessionStart = session.getSystemProperty(SESSION_START_TIME_PROPERTY, Instant.class);
            if (sessionStart != null) {
                session = Session.builder(session)
                        .setStart(sessionStart)
                        .build();
            }
            return session;
        }
    }
}
