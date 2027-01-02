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
package io.trino.server;

import com.google.inject.Binder;
import com.google.inject.Inject;
import com.google.inject.Key;
import com.google.inject.Provides;
import com.google.inject.Scopes;
import com.google.inject.Singleton;
import com.google.inject.multibindings.ProvidesIntoSet;
import io.airlift.concurrent.BoundedExecutor;
import io.airlift.configuration.AbstractConfigurationAwareModule;
import io.airlift.http.server.HttpServerConfig;
import io.airlift.http.server.HttpServerInfo;
import io.airlift.json.JsonCodec;
import io.airlift.node.NodeInfo;
import io.airlift.slice.Slice;
import io.airlift.stats.GcMonitor;
import io.airlift.stats.JmxGcMonitor;
import io.airlift.stats.PauseMeter;
import io.airlift.units.DataSize;
import io.airlift.units.Duration;
import io.trino.FeaturesConfig;
import io.trino.SystemSessionProperties;
import io.trino.SystemSessionPropertiesProvider;
import io.trino.block.BlockJsonSerde;
import io.trino.connector.system.SystemConnectorModule;
import io.trino.disk.LocalDiskSpaceManager;
import io.trino.disk.LocalStorageConfig;
import io.trino.dispatcher.DispatchManager;
import io.trino.exchange.ExchangeMetricsCollector;
import io.trino.execution.DynamicFilterConfig;
import io.trino.execution.ExplainAnalyzeContext;
import io.trino.execution.FailureInjector;
import io.trino.execution.LocationFactory;
import io.trino.execution.MemoryRevokingScheduler;
import io.trino.execution.NoOpFailureInjector;
import io.trino.execution.NodeResourceController;
import io.trino.execution.QueryIdGenerator;
import io.trino.execution.QueryManagerConfig;
import io.trino.execution.SqlTaskManager;
import io.trino.execution.TableExecuteContextManager;
import io.trino.execution.TaskInfo;
import io.trino.execution.TaskManagementExecutor;
import io.trino.execution.TaskManagerConfig;
import io.trino.execution.buffer.SpillableOutputBufferConfig;
import io.trino.execution.executor.TaskExecutor;
import io.trino.execution.executor.dedicated.ThreadPerDriverTaskExecutor;
import io.trino.execution.executor.timesharing.MultilevelSplitQueue;
import io.trino.execution.executor.timesharing.TimeSharingTaskExecutor;
import io.trino.execution.scheduler.NodeSchedulerConfig;
import io.trino.execution.v2.V2LocalExecutionPlanner;
import io.trino.execution.v2.V2SessionProperties;
import io.trino.execution.v2.control.ControlCodecs;
import io.trino.execution.v2.control.ControlMessages.CommandRejected;
import io.trino.execution.v2.control.ControlMessages.CreateTaskCommand;
import io.trino.execution.v2.control.ControlMessages.EndTaskCommand;
import io.trino.execution.v2.control.ControlMessages.Heartbeat;
import io.trino.execution.v2.control.ControlMessages.ReleaseTaskCommand;
import io.trino.execution.v2.control.ControlMessages.TaskFiltersMessage;
import io.trino.execution.v2.control.ControlMessages.TaskStatusMessage;
import io.trino.execution.v2.control.ControlMessages.UpdateTaskCommand;
import io.trino.execution.v2.control.ControlMessages.Welcome;
import io.trino.execution.v2.control.ControlledTaskHost;
import io.trino.execution.v2.control.ForV2ControlPlane;
import io.trino.execution.v2.control.V2ControlPlane;
import io.trino.execution.v2.control.V2ControlPlaneConfig;
import io.trino.execution.v2.control.V2ControlResource;
import io.trino.execution.v2.control.V2WorkerTaskHost;
import io.trino.execution.v2.control.WorkerChannels;
import io.trino.execution.v2.control.WorkerControlService;
import io.trino.execution.v2.spill.LocalSpillStorage;
import io.trino.execution.v2.spill.SpillObjectStoreRegistry;
import io.trino.execution.v2.spill.SpillSegmentStore;
import io.trino.execution.v2.spill.SpillStorage;
import io.trino.execution.v2.spill.TieredSpillConfig;
import io.trino.execution.v2.spill.TieredSpillModule;
import io.trino.jsonpath.ir.IrJsonPath;
import io.trino.memory.LocalMemoryManager;
import io.trino.memory.LocalMemoryManagerExporter;
import io.trino.memory.MemoryInfo;
import io.trino.memory.MemoryManagerConfig;
import io.trino.memory.MemoryResource;
import io.trino.memory.NodeMemoryConfig;
import io.trino.metadata.BlockEncodingManager;
import io.trino.metadata.DisabledSystemSecurityMetadata;
import io.trino.metadata.FunctionManager;
import io.trino.metadata.GlobalFunctionCatalog;
import io.trino.metadata.HandleJsonModule;
import io.trino.metadata.InternalBlockEncodingSerde;
import io.trino.metadata.InternalFunctionBundle;
import io.trino.metadata.LanguageFunctionEngineManager;
import io.trino.metadata.LanguageFunctionManager;
import io.trino.metadata.Metadata;
import io.trino.metadata.MetadataManager;
import io.trino.metadata.ProcedureRegistry;
import io.trino.metadata.SystemFunctionBundle;
import io.trino.metadata.SystemSecurityMetadata;
import io.trino.metadata.TableFunctionRegistry;
import io.trino.metadata.TableProceduresRegistry;
import io.trino.metadata.TypeRegistry;
import io.trino.node.InternalNode;
import io.trino.operator.DirectExchangeClientConfig;
import io.trino.operator.DirectExchangeClientFactory;
import io.trino.operator.DirectExchangeClientSupplier;
import io.trino.operator.FlatHashStrategyCompiler;
import io.trino.operator.FlatSortCodecCompiler;
import io.trino.operator.FlatSortPageSorter;
import io.trino.operator.ForExchange;
import io.trino.operator.GroupByHashPageIndexerFactory;
import io.trino.operator.HttpRuntimeConstraintPayloadLoader;
import io.trino.operator.NullSafeHashCompiler;
import io.trino.operator.PagesIndex;
import io.trino.operator.PagesIndexPageSorter;
import io.trino.operator.RetryPolicy;
import io.trino.operator.RuntimeConstraintPayloadLoader;
import io.trino.operator.aggregation.builder.FusedAggregationCompiler;
import io.trino.operator.index.IndexJoinLookupStats;
import io.trino.operator.index.IndexManager;
import io.trino.operator.scalar.json.JsonExistsFunction;
import io.trino.operator.scalar.json.JsonQueryFunction;
import io.trino.operator.scalar.json.JsonValueFunction;
import io.trino.server.PluginManager.PluginsProvider;
import io.trino.server.SliceSerialization.SliceDeserializer;
import io.trino.server.SliceSerialization.SliceSerializer;
import io.trino.server.protocol.PreparedStatementEncoder;
import io.trino.server.protocol.spooling.SpoolingServerModule;
import io.trino.server.remotetask.HttpLocationFactory;
import io.trino.simd.BlockEncodingSimdSupport;
import io.trino.spi.NodeVersion;
import io.trino.spi.PageIndexerFactory;
import io.trino.spi.PageSorter;
import io.trino.spi.VersionEmbedder;
import io.trino.spi.block.Block;
import io.trino.spi.block.BlockEncodingSerde;
import io.trino.spi.connector.ConnectorExpressionEvaluator;
import io.trino.spi.disk.DiskSpaceManager;
import io.trino.spi.function.FunctionBundle;
import io.trino.spi.type.Type;
import io.trino.spi.type.TypeDescriptor;
import io.trino.spi.type.TypeManager;
import io.trino.spi.type.TypeOperators;
import io.trino.spiller.FileSingleStreamSpillerFactory;
import io.trino.spiller.GenericPartitioningSpillerFactory;
import io.trino.spiller.GenericSpillerFactory;
import io.trino.spiller.LocalSpillManager;
import io.trino.spiller.NodeSpillConfig;
import io.trino.spiller.PartitioningSpillerFactory;
import io.trino.spiller.SingleStreamSpillerFactory;
import io.trino.spiller.SpillerFactory;
import io.trino.spiller.SpillerStats;
import io.trino.split.PageSinkManager;
import io.trino.split.PageSinkProvider;
import io.trino.split.PageSourceManager;
import io.trino.split.PageSourceProviderFactory;
import io.trino.split.SplitManager;
import io.trino.sql.PlannerContext;
import io.trino.sql.SqlEnvironmentConfig;
import io.trino.sql.analyzer.StatementAnalyzerFactory;
import io.trino.sql.gen.ExpressionCompiler;
import io.trino.sql.gen.JoinCompiler;
import io.trino.sql.gen.JoinFilterFunctionCompiler;
import io.trino.sql.gen.OrderingCompiler;
import io.trino.sql.gen.PageFunctionCompiler;
import io.trino.sql.gen.columnar.ColumnarFilterCompiler;
import io.trino.sql.ir.Expression;
import io.trino.sql.parser.SqlParser;
import io.trino.sql.planner.CompilerConfig;
import io.trino.sql.planner.InternalConnectorExpressionEvaluator;
import io.trino.sql.planner.LocalExecutionPlanner;
import io.trino.sql.planner.OptimizerConfig;
import io.trino.sql.planner.PartitionFunctionProvider;
import io.trino.sql.planner.RuleStatsRecorder;
import io.trino.sql.planner.Symbol;
import io.trino.sql.planner.SymbolKeyDeserializer;
import io.trino.tracing.ForTracing;
import io.trino.tracing.TracingMetadata;
import io.trino.type.BlockTypeOperators;
import io.trino.type.InternalTypeManager;
import io.trino.type.SqlJsonPathType;
import io.trino.type.TypeDescriptorDeserializer;
import io.trino.type.TypeDescriptorKeyDeserializer;
import io.trino.type.TypeDeserializer;
import io.trino.type.TypeOperatorsCache;
import io.trino.util.EmbedVersion;
import io.trino.util.FinalizerService;

import java.util.Set;
import java.util.concurrent.Executor;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.ScheduledExecutorService;

import static com.google.common.util.concurrent.MoreExecutors.directExecutor;
import static com.google.inject.multibindings.Multibinder.newSetBinder;
import static com.google.inject.multibindings.OptionalBinder.newOptionalBinder;
import static io.airlift.bootstrap.ClosingBinder.closingBinder;
import static io.airlift.concurrent.Threads.daemonThreadsNamed;
import static io.airlift.concurrent.Threads.virtualThreadsNamed;
import static io.airlift.configuration.ConfigBinder.configBinder;
import static io.airlift.http.server.HttpServerBinder.httpServerBinder;
import static io.airlift.http.server.ServerFeature.VIRTUAL_THREADS;
import static io.airlift.jaxrs.JaxrsBinder.jaxrsBinder;
import static io.airlift.json.JsonBinder.jsonBinder;
import static io.airlift.json.JsonCodecBinder.jsonCodecBinder;
import static io.airlift.units.DataSize.Unit.MEGABYTE;
import static io.trino.operator.RetryPolicy.TASK;
import static io.trino.server.InternalCommunicationHttpClientModule.internalHttpClientModule;
import static java.util.Objects.requireNonNull;
import static java.util.concurrent.Executors.newCachedThreadPool;
import static java.util.concurrent.Executors.newScheduledThreadPool;
import static java.util.concurrent.Executors.newThreadPerTaskExecutor;
import static java.util.concurrent.TimeUnit.SECONDS;
import static org.weakref.jmx.guice.ExportBinder.newExporter;

public class ServerMainModule
        extends AbstractConfigurationAwareModule
{
    private final String nodeVersion;

    public ServerMainModule(String nodeVersion)
    {
        this.nodeVersion = requireNonNull(nodeVersion, "nodeVersion is null");
    }

    @Override
    protected void setup(Binder binder)
    {
        ServerConfig serverConfig = buildConfigObject(ServerConfig.class);

        if (serverConfig.isCoordinator()) {
            install(new CoordinatorModule());
        }
        else {
            install(new WorkerModule());
        }

        binder.bind(StartupStatus.class).in(Scopes.SINGLETON);

        configBinder(binder).bindConfigDefaults(HttpServerConfig.class, httpServerConfig -> {
            httpServerConfig.setHttp2MaxConcurrentStreams(32 * 1024); // from the default 16K
        });
        // Run request handlers on virtual threads so blocking handlers never starve the platform pool that reads connections
        httpServerBinder(binder).withFeature(VIRTUAL_THREADS);

        binder.bind(PreparedStatementEncoder.class).in(Scopes.SINGLETON);
        binder.bind(HttpRequestSessionContextFactory.class).in(Scopes.SINGLETON);
        install(new InternalCommunicationModule());
        install(new SpoolingServerModule());

        QueryManagerConfig queryManagerConfig = buildConfigObject(QueryManagerConfig.class);
        RetryPolicy retryPolicy = queryManagerConfig.getRetryPolicy();

        configBinder(binder).bindConfig(FeaturesConfig.class);
        if (retryPolicy == TASK) {
            configBinder(binder).bindConfigDefaults(FeaturesConfig.class, FeaturesConfig::applyFaultTolerantExecutionDefaults);
        }
        install(new LocalStorageModule());

        configBinder(binder).bindConfig(OptimizerConfig.class);
        configBinder(binder).bindConfig(ProtocolConfig.class);

        binder.bind(SqlParser.class).in(Scopes.SINGLETON);

        // ThrowableMapper gives the same answer to JSON that cannot be parsed, without quoting it
        jaxrsBinder(binder).disableJsonExceptionMapper();
        jaxrsBinder(binder).bind(ThrowableMapper.class);
        jaxrsBinder(binder).bind(DisableHttpCacheDynamicFeature.class);

        configBinder(binder).bindConfig(SqlEnvironmentConfig.class);

        newOptionalBinder(binder, ExplainAnalyzeContext.class);
        binder.bind(StatementAnalyzerFactory.class).in(Scopes.SINGLETON);

        // GC Monitor
        binder.bind(GcMonitor.class).to(JmxGcMonitor.class).in(Scopes.SINGLETON);
        newExporter(binder).export(GcMonitor.class).withGeneratedName();

        // session properties
        newSetBinder(binder, SystemSessionPropertiesProvider.class).addBinding().to(SystemSessionProperties.class);
        binder.bind(SystemSessionProperties.class).in(Scopes.SINGLETON);
        binder.bind(SessionPropertyDefaults.class).in(Scopes.SINGLETON);

        // TODO: move to CoordinatorModule when SystemSessionProperties and DefaultCatalogFactory are moved
        configBinder(binder).bindConfig(NodeSchedulerConfig.class);

        // task execution
        newOptionalBinder(binder, FailureInjector.class).setDefault().to(NoOpFailureInjector.class).in(Scopes.SINGLETON);
        jaxrsBinder(binder).bind(TaskResource.class);
        newExporter(binder).export(TaskResource.class).withGeneratedName();
        binder.bind(TaskManagementExecutor.class).in(Scopes.SINGLETON);
        binder.bind(SqlTaskManager.class).in(Scopes.SINGLETON);
        binder.bind(RuntimeConstraintPayloadLoader.class).to(HttpRuntimeConstraintPayloadLoader.class).in(Scopes.SINGLETON);
        binder.bind(TableExecuteContextManager.class).in(Scopes.SINGLETON);

        // memory revoking scheduler
        binder.bind(MemoryRevokingScheduler.class).in(Scopes.SINGLETON);

        // Add monitoring for JVM pauses
        binder.bind(PauseMeter.class).in(Scopes.SINGLETON);
        newExporter(binder).export(PauseMeter.class).withGeneratedName();

        configBinder(binder).bindConfig(MemoryManagerConfig.class);
        configBinder(binder).bindConfig(NodeMemoryConfig.class);
        binder.bind(LocalMemoryManager.class).in(Scopes.SINGLETON);
        binder.bind(LocalMemoryManagerExporter.class).in(Scopes.SINGLETON);
        newOptionalBinder(binder, VersionEmbedder.class).setDefault().to(EmbedVersion.class).in(Scopes.SINGLETON);
        newExporter(binder).export(SqlTaskManager.class).withGeneratedName();

        binder.bind(MultilevelSplitQueue.class).in(Scopes.SINGLETON);
        newExporter(binder).export(MultilevelSplitQueue.class).withGeneratedName();
        binder.bind(LocalExecutionPlanner.class).in(Scopes.SINGLETON);
        configBinder(binder).bindConfig(CompilerConfig.class);
        binder.bind(ExpressionCompiler.class).in(Scopes.SINGLETON);
        binder.bind(PageFunctionCompiler.class).in(Scopes.SINGLETON);
        newExporter(binder).export(PageFunctionCompiler.class).withGeneratedName();
        binder.bind(ColumnarFilterCompiler.class).in(Scopes.SINGLETON);
        newExporter(binder).export(ColumnarFilterCompiler.class).withGeneratedName();
        configBinder(binder).bindConfig(TaskManagerConfig.class);

        // TODO: use conditional module
        TaskManagerConfig taskManagerConfig = buildConfigObject(TaskManagerConfig.class);
        jaxrsBinder(binder).bind(TaskExecutorResource.class);
        newExporter(binder).export(TaskExecutorResource.class).withGeneratedName();
        if (taskManagerConfig.isThreadPerDriverSchedulerEnabled()) {
            newExporter(binder).export(ThreadPerDriverTaskExecutor.class).withGeneratedName();

            binder.bind(TaskExecutor.class)
                    .to(ThreadPerDriverTaskExecutor.class)
                    .in(Scopes.SINGLETON);
            binder.bind(ThreadPerDriverTaskExecutor.class).in(Scopes.SINGLETON);
        }
        else {
            newExporter(binder).export(TimeSharingTaskExecutor.class).withGeneratedName();

            binder.bind(TaskExecutor.class)
                    .to(TimeSharingTaskExecutor.class)
                    .in(Scopes.SINGLETON);
            binder.bind(TimeSharingTaskExecutor.class).in(Scopes.SINGLETON);
        }

        // V2 execution, bound only when enabled
        newOptionalBinder(binder, V2LocalExecutionPlanner.class);
        newOptionalBinder(binder, V2ControlPlane.class);
        if (taskManagerConfig.isV2ExecutionEnabled()) {
            if (taskManagerConfig.isThreadPerDriverSchedulerEnabled()) {
                // With any other scheduler, every task runs on the stock engine
                binder.bind(IgnoredV1Properties.class).asEagerSingleton();
            }
            binder.bind(NodeResourceController.class).in(Scopes.SINGLETON);
            binder.bind(V2LocalExecutionPlanner.class).in(Scopes.SINGLETON);
            if (!buildConfigObject(TieredSpillConfig.class).isEnabled()) {
                newOptionalBinder(binder, SpillStorage.class).setBinding().to(LocalSpillStorage.class).in(Scopes.SINGLETON);
            }
            newSetBinder(binder, SystemSessionPropertiesProvider.class).addBinding().to(V2SessionProperties.class).in(Scopes.SINGLETON);

            // V2 control plane: every node hosts tasks for the control sessions of the coordinator
            configBinder(binder).bindConfig(V2ControlPlaneConfig.class);
            binder.bind(ControlCodecs.class).in(Scopes.SINGLETON);
            binder.bind(ControlledTaskHost.class).to(V2WorkerTaskHost.class).in(Scopes.SINGLETON);
            binder.bind(WorkerControlService.class).in(Scopes.SINGLETON);
            newExporter(binder).export(WorkerControlService.class).withGeneratedName();
            jaxrsBinder(binder).bind(V2ControlResource.class);
            jsonCodecBinder(binder).bindJsonCodec(CreateTaskCommand.class);
            jsonCodecBinder(binder).bindJsonCodec(UpdateTaskCommand.class);
            jsonCodecBinder(binder).bindJsonCodec(EndTaskCommand.class);
            jsonCodecBinder(binder).bindJsonCodec(ReleaseTaskCommand.class);
            jsonCodecBinder(binder).bindJsonCodec(Heartbeat.class);
            jsonCodecBinder(binder).bindJsonCodec(Welcome.class);
            jsonCodecBinder(binder).bindJsonCodec(TaskStatusMessage.class);
            jsonCodecBinder(binder).bindJsonCodec(TaskFiltersMessage.class);
            jsonCodecBinder(binder).bindJsonCodec(CommandRejected.class);
            jsonCodecBinder(binder).bindJsonCodec(TaskInfo.class);
            if (serverConfig.isCoordinator()) {
                install(internalHttpClientModule("v2-control", ForV2ControlPlane.class)
                        // the JSON of a dynamic filter is several times the size of the filter in memory
                        .withConfigDefaults(config -> config.setMaxResponseContentLength(DataSize.of(64, MEGABYTE)))
                        .build());
                binder.bind(WorkerChannels.class).in(Scopes.SINGLETON);
                newExporter(binder).export(WorkerChannels.class).withGeneratedName();
                binder.bind(V2ControlPlane.class).in(Scopes.SINGLETON);
                newExporter(binder).export(V2ControlPlane.class).withGeneratedName();
            }
        }

        if (retryPolicy == TASK) {
            configBinder(binder).bindConfigDefaults(TaskManagerConfig.class, TaskManagerConfig::applyFaultTolerantExecutionDefaults);
        }
        binder.bind(IndexJoinLookupStats.class).in(Scopes.SINGLETON);
        newExporter(binder).export(IndexJoinLookupStats.class).withGeneratedName();
        binder.bind(AsyncHttpExecutionMBean.class).in(Scopes.SINGLETON);
        newExporter(binder).export(AsyncHttpExecutionMBean.class).withGeneratedName();
        binder.bind(JoinFilterFunctionCompiler.class).in(Scopes.SINGLETON);
        newExporter(binder).export(JoinFilterFunctionCompiler.class).withGeneratedName();
        binder.bind(JoinCompiler.class).in(Scopes.SINGLETON);
        newExporter(binder).export(JoinCompiler.class).withGeneratedName();
        binder.bind(FlatHashStrategyCompiler.class).in(Scopes.SINGLETON);
        newExporter(binder).export(FlatHashStrategyCompiler.class).withGeneratedName();
        binder.bind(FlatSortCodecCompiler.class).in(Scopes.SINGLETON);
        newExporter(binder).export(FlatSortCodecCompiler.class).withGeneratedName();
        binder.bind(FusedAggregationCompiler.class).in(Scopes.SINGLETON);
        newExporter(binder).export(FusedAggregationCompiler.class).withGeneratedName();
        binder.bind(OrderingCompiler.class).in(Scopes.SINGLETON);
        newExporter(binder).export(OrderingCompiler.class).withGeneratedName();
        binder.bind(NullSafeHashCompiler.class).in(Scopes.SINGLETON);
        binder.bind(PagesIndex.Factory.class).to(PagesIndex.DefaultFactory.class);
        binder.bind(PagesInputStreamFactory.class);
        jaxrsBinder(binder).bind(IoExceptionSuppressingWriterInterceptor.class);

        // exchange client
        binder.bind(DirectExchangeClientSupplier.class).to(DirectExchangeClientFactory.class).in(Scopes.SINGLETON);
        newOptionalBinder(binder, ExchangeMetricsCollector.class);

        InternalCommunicationConfig internalCommunicationConfig = buildConfigObject(InternalCommunicationConfig.class);

        install(internalHttpClientModule("exchange", ForExchange.class)
                .withConfigDefaults(config -> {
                    config.setIdleTimeout(new Duration(30, SECONDS));
                    config.setRequestTimeout(new Duration(10, SECONDS));
                    // Bumping the default limit to allow large rows to be transferred between nodes
                    // 64MB is chosen based on real world experience of using this value in production clusters
                    config.setMaxResponseContentLength(DataSize.of(64, MEGABYTE));
                    config.setMaxRequestsQueuedPerDestination(65536);
                    if (internalCommunicationConfig.isHttp2Enabled()) {
                        // HTTP/2 requires fewer connections thanks to multiplexing
                        config.setMaxConnectionsPerServer(64);
                    }
                    else {
                        config.setMaxConnectionsPerServer(250);
                    }
                }).build());

        configBinder(binder).bindConfig(DirectExchangeClientConfig.class);
        binder.bind(ExchangeExecutionMBean.class).in(Scopes.SINGLETON);
        newExporter(binder).export(ExchangeExecutionMBean.class).withGeneratedName();

        // execution
        binder.bind(LocationFactory.class).to(HttpLocationFactory.class).in(Scopes.SINGLETON);

        // memory manager
        jaxrsBinder(binder).bind(MemoryResource.class);
        jsonCodecBinder(binder).bindJsonCodec(MemoryInfo.class);

        // data stream provider
        binder.bind(PageSourceManager.class).in(Scopes.SINGLETON);
        binder.bind(PageSourceProviderFactory.class).to(PageSourceManager.class).in(Scopes.SINGLETON);

        // page sink provider
        binder.bind(PageSinkManager.class).in(Scopes.SINGLETON);
        binder.bind(PageSinkProvider.class).to(PageSinkManager.class).in(Scopes.SINGLETON);

        // metadata
        binder.bind(MetadataManager.class).in(Scopes.SINGLETON);
        binder.bind(Metadata.class).annotatedWith(ForTracing.class).to(MetadataManager.class).in(Scopes.SINGLETON);
        binder.bind(Metadata.class).to(TracingMetadata.class).in(Scopes.SINGLETON);
        newOptionalBinder(binder, SystemSecurityMetadata.class)
                .setDefault()
                .to(DisabledSystemSecurityMetadata.class)
                .in(Scopes.SINGLETON);
        binder.bind(GlobalFunctionCatalog.class).in(Scopes.SINGLETON);
        binder.bind(TypeOperatorsCache.class).in(Scopes.SINGLETON);
        newExporter(binder).export(TypeOperatorsCache.class).as(factory -> factory.generatedNameOf(TypeOperators.class));
        binder.bind(BlockTypeOperators.class).in(Scopes.SINGLETON);
        newExporter(binder).export(TypeOperatorsCache.class).withGeneratedName();
        binder.bind(ProcedureRegistry.class).in(Scopes.SINGLETON);
        binder.bind(TableProceduresRegistry.class).in(Scopes.SINGLETON);
        binder.bind(TableFunctionRegistry.class).in(Scopes.SINGLETON);
        binder.bind(PlannerContext.class).in(Scopes.SINGLETON);
        binder.bind(ConnectorExpressionEvaluator.class).to(InternalConnectorExpressionEvaluator.class).in(Scopes.SINGLETON);
        binder.bind(LanguageFunctionManager.class).in(Scopes.SINGLETON);
        binder.bind(LanguageFunctionEngineManager.class).in(Scopes.SINGLETON);

        // function
        binder.bind(FunctionManager.class).in(Scopes.SINGLETON);
        newSetBinder(binder, FunctionBundle.class);
        binder.bind(RegisterFunctionBundles.class).asEagerSingleton();

        // type
        jsonBinder(binder).addDeserializerBinding(Type.class).to(TypeDeserializer.class);
        jsonBinder(binder).addKeyDeserializerBinding(Symbol.class).to(SymbolKeyDeserializer.class);
        jsonBinder(binder).addDeserializerBinding(TypeDescriptor.class).to(TypeDescriptorDeserializer.class);
        jsonBinder(binder).addKeyDeserializerBinding(TypeDescriptor.class).to(TypeDescriptorKeyDeserializer.class);
        binder.bind(TypeRegistry.class).in(Scopes.SINGLETON);
        binder.bind(TypeManager.class).to(InternalTypeManager.class).in(Scopes.SINGLETON);
        newSetBinder(binder, Type.class);
        jsonCodecBinder(binder).bindJsonCodec(Expression.class);
        jsonCodecBinder(binder).bindJsonCodec(IrJsonPath.class);
        binder.bind(RegisterSqlJsonPathType.class).asEagerSingleton();

        // split manager
        binder.bind(SplitManager.class).in(Scopes.SINGLETON);

        // partitioning function provider
        binder.bind(PartitionFunctionProvider.class).in(Scopes.SINGLETON);

        // index manager
        binder.bind(IndexManager.class).in(Scopes.SINGLETON);

        // handle resolver
        binder.install(new HandleJsonModule());

        // system connector
        install(new SystemConnectorModule());

        // slice
        jsonBinder(binder).addSerializerBinding(Slice.class).to(SliceSerializer.class);
        jsonBinder(binder).addDeserializerBinding(Slice.class).to(SliceDeserializer.class);

        // configurable DataSize serialization
        jsonBinder(binder).addSerializerBinding(DataSize.class).to(DataSizeSerializer.class);

        // node version
        binder.bind(NodeVersion.class).toInstance(new NodeVersion(nodeVersion));

        // server info resource
        jaxrsBinder(binder).bind(ServerInfoResource.class);
        newOptionalBinder(binder, QueryIdGenerator.class);

        // node status resource
        jaxrsBinder(binder).bind(StatusResource.class);

        // plugin manager
        newOptionalBinder(binder, PluginInstaller.class).setDefault()
                .to(PluginManager.class).in(Scopes.SINGLETON);
        newOptionalBinder(binder, PluginsProvider.class).setDefault()
                .to(ServerPluginsProvider.class).in(Scopes.SINGLETON);
        configBinder(binder).bindConfig(ServerPluginsProviderConfig.class);

        // SIMD support
        binder.bind(BlockEncodingSimdSupport.class).in(Scopes.SINGLETON);

        // block encodings
        binder.bind(BlockEncodingManager.class).in(Scopes.SINGLETON);
        jsonBinder(binder).addSerializerBinding(Block.class).to(BlockJsonSerde.Serializer.class);
        jsonBinder(binder).addDeserializerBinding(Block.class).to(BlockJsonSerde.Deserializer.class);
        binder.bind(BlockEncodingSerde.class).to(InternalBlockEncodingSerde.class).in(Scopes.SINGLETON);

        // thread visualizer
        jaxrsBinder(binder).bind(ThreadResource.class);

        // PageSorter
        binder.bind(PagesIndexPageSorter.class).in(Scopes.SINGLETON);
        binder.bind(PageSorter.class).to(FlatSortPageSorter.class).in(Scopes.SINGLETON);

        // PageIndexer
        binder.bind(PageIndexerFactory.class).to(GroupByHashPageIndexerFactory.class).in(Scopes.SINGLETON);

        // Finalizer
        binder.bind(FinalizerService.class).in(Scopes.SINGLETON);

        // Spiller
        binder.bind(SpillerFactory.class).to(GenericSpillerFactory.class).in(Scopes.SINGLETON);
        binder.bind(SingleStreamSpillerFactory.class).to(FileSingleStreamSpillerFactory.class).in(Scopes.SINGLETON);
        binder.bind(PartitioningSpillerFactory.class).to(GenericPartitioningSpillerFactory.class).in(Scopes.SINGLETON);
        binder.bind(SpillerStats.class).in(Scopes.SINGLETON);
        newExporter(binder).export(SpillerStats.class).withGeneratedName();
        binder.bind(LocalSpillManager.class).in(Scopes.SINGLETON);
        configBinder(binder).bindConfig(NodeSpillConfig.class);
        configBinder(binder).bindConfig(TieredSpillConfig.class);
        binder.bind(SpillObjectStoreRegistry.class).in(Scopes.SINGLETON);
        newOptionalBinder(binder, SpillSegmentStore.class);
        // The tiered storage serves V2 operators and shared output, so either one needs it.
        SpillableOutputBufferConfig spillableOutputBufferConfig = buildConfigObject(SpillableOutputBufferConfig.class);
        if (buildConfigObject(TieredSpillConfig.class).isEnabled()) {
            if (taskManagerConfig.isV2ExecutionEnabled() || spillableOutputBufferConfig.isEnabled()) {
                install(new TieredSpillModule());
            }
        }
        else if (spillableOutputBufferConfig.isEnabled() && hasLocalSpillPaths()) {
            // Every user of this storage has to share the instance, which knows the files.
            binder.bind(LocalSpillStorage.class).in(Scopes.SINGLETON);
            newOptionalBinder(binder, SpillSegmentStore.class).setBinding().to(LocalSpillStorage.class);
        }

        // Disk space
        binder.bind(DiskSpaceManager.class).to(LocalDiskSpaceManager.class).in(Scopes.SINGLETON);

        // Dynamic Filtering
        configBinder(binder).bindConfig(DynamicFilterConfig.class);

        // dispatcher
        // TODO remove dispatcher from ServerMainModule, and bind dependent components only on coordinators
        newOptionalBinder(binder, DispatchManager.class);

        // Added for RuleStatsSystemTable
        // TODO: remove this when system tables are bound separately for coordinator and worker
        newOptionalBinder(binder, RuleStatsRecorder.class);

        // cleanup
        closingBinder(binder).registerExecutor(Key.get(ScheduledExecutorService.class, ForExchange.class));
        closingBinder(binder).registerExecutor(Key.get(ExecutorService.class, ForAsyncHttp.class));
        closingBinder(binder).registerExecutor(Key.get(ScheduledExecutorService.class, ForAsyncHttp.class));
    }

    private boolean hasLocalSpillPaths()
    {
        // The spill paths that LocalStorageModule sets as defaults are not visible to buildConfigObject
        return !buildConfigObject(FeaturesConfig.class).getSpillerSpillPaths().isEmpty() ||
                !buildConfigObject(LocalStorageConfig.class).getLocalStoragePaths().isEmpty();
    }

    @Provides
    @Singleton
    public static InternalNode currentInternalNode(
            NodeInfo nodeInfo,
            HttpServerInfo httpServerInfo,
            NodeVersion nodeVersion,
            ServerConfig serverConfig,
            InternalCommunicationConfig internalCommunicationConfig)
    {
        return new InternalNode(
                nodeInfo.getNodeId(),
                nodeInfo.getInstanceId(),
                internalCommunicationConfig.isHttpsRequired() ? httpServerInfo.getHttpsUri() : httpServerInfo.getHttpUri(),
                nodeVersion,
                serverConfig.isCoordinator());
    }

    private static class RegisterFunctionBundles
    {
        @Inject
        public RegisterFunctionBundles(GlobalFunctionCatalog globalFunctionCatalog, Set<FunctionBundle> functionBundles)
        {
            for (FunctionBundle functionBundle : functionBundles) {
                globalFunctionCatalog.addFunctions(functionBundle);
            }
        }
    }

    @ProvidesIntoSet
    @Singleton
    public static FunctionBundle systemFunctionBundle(FeaturesConfig featuresConfig, TypeOperators typeOperators, BlockTypeOperators blockTypeOperators, NodeVersion nodeVersion)
    {
        return SystemFunctionBundle.create(featuresConfig, typeOperators, blockTypeOperators, nodeVersion);
    }

    @ProvidesIntoSet
    @Singleton
    // not adding to system function bundle to avoid mutual dependency FunctionManager <-> MetadataManager in testing instance constructors
    public static FunctionBundle jsonFunctionBundle(FunctionManager functionManager, Metadata metadata, TypeManager typeManager)
    {
        return new InternalFunctionBundle(
                new JsonExistsFunction(functionManager, metadata, typeManager),
                new JsonValueFunction(functionManager, metadata, typeManager),
                new JsonQueryFunction(functionManager, metadata, typeManager));
    }

    // working around circular dependency Type <-> TypeManager
    private static class RegisterSqlJsonPathType
    {
        @Inject
        public RegisterSqlJsonPathType(TypeRegistry typeRegistry, JsonCodec<IrJsonPath> jsonCodec)
        {
            typeRegistry.addType(new SqlJsonPathType(jsonCodec));
        }
    }

    @Provides
    @Singleton
    public static TypeOperators createTypeOperators(TypeOperatorsCache typeOperatorsCache)
    {
        return new TypeOperators(typeOperatorsCache);
    }

    @Provides
    @Singleton
    @ForStartup
    public static Executor createStartupExecutor(ServerConfig config)
    {
        if (!config.isConcurrentStartup()) {
            return directExecutor();
        }
        return newThreadPerTaskExecutor(virtualThreadsNamed("startup#v%s"));
    }

    @Provides
    @Singleton
    @ForExchange
    public static ScheduledExecutorService createExchangeExecutor(DirectExchangeClientConfig config)
    {
        return newScheduledThreadPool(config.getClientThreads(), daemonThreadsNamed("exchange-client-%s"));
    }

    @Provides
    @Singleton
    @ForAsyncHttp
    public static ExecutorService createAsyncHttpResponseCoreExecutor()
    {
        return newCachedThreadPool(daemonThreadsNamed("async-http-response-%s"));
    }

    @Provides
    @Singleton
    @ForAsyncHttp
    public static BoundedExecutor createAsyncHttpResponseExecutor(@ForAsyncHttp ExecutorService coreExecutor, TaskManagerConfig config)
    {
        return new BoundedExecutor(coreExecutor, config.getHttpResponseThreads());
    }

    @Provides
    @Singleton
    @ForAsyncHttp
    public static ScheduledExecutorService createAsyncHttpTimeoutExecutor(TaskManagerConfig config)
    {
        return newScheduledThreadPool(config.getHttpTimeoutThreads(), daemonThreadsNamed("async-http-timeout-%s"));
    }
}
