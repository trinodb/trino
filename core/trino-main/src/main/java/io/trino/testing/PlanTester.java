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
package io.trino.testing;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ImmutableSet;
import com.google.common.util.concurrent.ListenableFuture;
import com.google.common.util.concurrent.SettableFuture;
import io.airlift.configuration.secrets.SecretsResolver;
import io.airlift.json.JsonCodec;
import io.airlift.json.JsonCodecFactory;
import io.airlift.json.JsonMapperProvider;
import io.airlift.log.Level;
import io.airlift.log.Logging;
import io.airlift.node.NodeInfo;
import io.airlift.units.Duration;
import io.opentelemetry.api.trace.Span;
import io.opentelemetry.api.trace.Tracer;
import io.trino.FeaturesConfig;
import io.trino.Session;
import io.trino.SystemSessionProperties;
import io.trino.block.BlockJsonSerde;
import io.trino.cache.CacheManagerConfig;
import io.trino.cache.CacheManagerRegistry;
import io.trino.connector.CatalogFactory;
import io.trino.connector.CatalogHandle;
import io.trino.connector.CatalogServiceProviderModule;
import io.trino.connector.ConnectorServicesProvider;
import io.trino.connector.CoordinatorDynamicCatalogManager;
import io.trino.connector.DefaultCatalogFactory;
import io.trino.connector.DefaultNodeManager;
import io.trino.connector.InMemoryCatalogStore;
import io.trino.connector.LazyCatalogFactory;
import io.trino.connector.system.AnalyzePropertiesSystemTable;
import io.trino.connector.system.CatalogSystemTable;
import io.trino.connector.system.ColumnPropertiesSystemTable;
import io.trino.connector.system.GlobalSystemConnector;
import io.trino.connector.system.MaterializedViewPropertiesSystemTable;
import io.trino.connector.system.MaterializedViewSystemTable;
import io.trino.connector.system.NodeSystemTable;
import io.trino.connector.system.SchemaPropertiesSystemTable;
import io.trino.connector.system.TableCommentSystemTable;
import io.trino.connector.system.TablePropertiesSystemTable;
import io.trino.connector.system.TransactionsSystemTable;
import io.trino.cost.CachingTableStatsProvider;
import io.trino.cost.ComposableStatsCalculator;
import io.trino.cost.CostCalculator;
import io.trino.cost.CostCalculatorUsingExchanges;
import io.trino.cost.CostCalculatorWithEstimatedExchanges;
import io.trino.cost.CostComparator;
import io.trino.cost.FilterStatsCalculator;
import io.trino.cost.RuntimeInfoProvider;
import io.trino.cost.ScalarStatsCalculator;
import io.trino.cost.StatsCalculator;
import io.trino.cost.StatsCalculatorModule.StatsRulesProvider;
import io.trino.cost.StatsNormalizer;
import io.trino.cost.TaskCountEstimator;
import io.trino.disk.LocalDiskSpaceManager;
import io.trino.eventlistener.EventListenerConfig;
import io.trino.eventlistener.EventListenerManager;
import io.trino.exchange.ExchangeManagerConfig;
import io.trino.exchange.ExchangeManagerRegistry;
import io.trino.execution.DynamicFilterConfig;
import io.trino.execution.NodeTaskMap;
import io.trino.execution.QueryManagerConfig;
import io.trino.execution.QueryPreparer;
import io.trino.execution.QueryPreparer.PreparedQuery;
import io.trino.execution.ScheduledSplit;
import io.trino.execution.SessionPropertyEvaluator;
import io.trino.execution.SplitAssignment;
import io.trino.execution.TableExecuteContextManager;
import io.trino.execution.TaskManagerConfig;
import io.trino.execution.buffer.SpillableOutputBufferConfig;
import io.trino.execution.querystats.PlanOptimizersStatsCollector;
import io.trino.execution.resourcegroups.NoOpResourceGroupManager;
import io.trino.execution.scheduler.NodeScheduler;
import io.trino.execution.scheduler.NodeSchedulerConfig;
import io.trino.execution.scheduler.StableHostAddressProvider;
import io.trino.execution.scheduler.StableHostAddressProviderConfig;
import io.trino.execution.scheduler.UniformNodeSelectorFactory;
import io.trino.execution.v2.spill.SpillObjectStoreRegistry;
import io.trino.execution.v2.spill.TieredSpillConfig;
import io.trino.execution.warnings.WarningCollector;
import io.trino.jsonpath.ir.IrJsonPath;
import io.trino.memory.MemoryManagerConfig;
import io.trino.memory.NodeMemoryConfig;
import io.trino.metadata.AnalyzePropertyManager;
import io.trino.metadata.BlockEncodingManager;
import io.trino.metadata.BranchPropertyManager;
import io.trino.metadata.CatalogManager;
import io.trino.metadata.ColumnPropertyManager;
import io.trino.metadata.DisabledSystemSecurityMetadata;
import io.trino.metadata.FunctionManager;
import io.trino.metadata.GlobalFunctionCatalog;
import io.trino.metadata.HandleResolver;
import io.trino.metadata.InternalBlockEncodingSerde;
import io.trino.metadata.InternalFunctionBundle;
import io.trino.metadata.LanguageFunctionEngineManager;
import io.trino.metadata.LanguageFunctionManager;
import io.trino.metadata.MaterializedViewPropertyManager;
import io.trino.metadata.Metadata;
import io.trino.metadata.MetadataManager;
import io.trino.metadata.ProcedureRegistry;
import io.trino.metadata.QualifiedObjectName;
import io.trino.metadata.SchemaPropertyManager;
import io.trino.metadata.SessionPropertyManager;
import io.trino.metadata.Split;
import io.trino.metadata.SystemFunctionBundle;
import io.trino.metadata.TableFunctionRegistry;
import io.trino.metadata.TableHandle;
import io.trino.metadata.TableProceduresPropertyManager;
import io.trino.metadata.TableProceduresRegistry;
import io.trino.metadata.TablePropertyManager;
import io.trino.metadata.TypeRegistry;
import io.trino.metadata.ViewPropertyManager;
import io.trino.node.InternalNode;
import io.trino.node.InternalNodeManager;
import io.trino.node.TestingInternalNodeManager;
import io.trino.operator.Driver;
import io.trino.operator.DriverContext;
import io.trino.operator.DriverFactory;
import io.trino.operator.FlatHashStrategyCompiler;
import io.trino.operator.FlatSortCodecCompiler;
import io.trino.operator.FlatSortPageSorter;
import io.trino.operator.GroupByHashPageIndexerFactory;
import io.trino.operator.NullSafeHashCompiler;
import io.trino.operator.OutputFactory;
import io.trino.operator.PagesIndex;
import io.trino.operator.PagesIndexPageSorter;
import io.trino.operator.TaskContext;
import io.trino.operator.TaskStats;
import io.trino.operator.aggregation.builder.FusedAggregationCompiler;
import io.trino.operator.index.IndexJoinLookupStats;
import io.trino.operator.index.IndexManager;
import io.trino.operator.scalar.json.JsonExistsFunction;
import io.trino.operator.scalar.json.JsonQueryFunction;
import io.trino.operator.scalar.json.JsonValueFunction;
import io.trino.operator.table.ExcludeColumnsFunction;
import io.trino.plugin.base.security.AllowAllSystemAccessControl;
import io.trino.plugin.base.util.UncheckedCloser;
import io.trino.security.AllowAllAccessControl;
import io.trino.security.GroupProviderManager;
import io.trino.server.PluginManager;
import io.trino.server.ServerConfig;
import io.trino.server.SessionPropertyDefaults;
import io.trino.server.protocol.spooling.QueryDataEncoders;
import io.trino.server.protocol.spooling.SpoolingEnabledConfig;
import io.trino.server.protocol.spooling.SpoolingManagerRegistry;
import io.trino.server.security.CertificateAuthenticatorManager;
import io.trino.server.security.HeaderAuthenticatorConfig;
import io.trino.server.security.HeaderAuthenticatorManager;
import io.trino.server.security.PasswordAuthenticatorConfig;
import io.trino.server.security.PasswordAuthenticatorManager;
import io.trino.simd.BlockEncodingSimdSupport;
import io.trino.spi.NodeVersion;
import io.trino.spi.PageIndexerFactory;
import io.trino.spi.PageSorter;
import io.trino.spi.Plugin;
import io.trino.spi.UncheckedCloseable;
import io.trino.spi.block.Block;
import io.trino.spi.catalog.CatalogName;
import io.trino.spi.connector.Connector;
import io.trino.spi.connector.ConnectorExpressionEvaluator;
import io.trino.spi.connector.ConnectorFactory;
import io.trino.spi.connector.ConnectorName;
import io.trino.spi.connector.ConnectorTableCredentials;
import io.trino.spi.function.FunctionBundle;
import io.trino.spi.type.Type;
import io.trino.spi.type.TypeDescriptor;
import io.trino.spi.type.TypeManager;
import io.trino.spi.type.TypeOperators;
import io.trino.spiller.GenericSpillerFactory;
import io.trino.split.PageSinkManager;
import io.trino.split.PageSourceManager;
import io.trino.split.SplitManager;
import io.trino.split.SplitSource;
import io.trino.sql.PlannerContext;
import io.trino.sql.SessionPropertyResolver;
import io.trino.sql.SqlEnvironmentConfig;
import io.trino.sql.analyzer.Analysis;
import io.trino.sql.analyzer.Analyzer;
import io.trino.sql.analyzer.AnalyzerFactory;
import io.trino.sql.analyzer.QueryExplainerFactory;
import io.trino.sql.analyzer.StatementAnalyzerFactory;
import io.trino.sql.gen.ExpressionCompiler;
import io.trino.sql.gen.JoinCompiler;
import io.trino.sql.gen.JoinFilterFunctionCompiler;
import io.trino.sql.gen.OrderingCompiler;
import io.trino.sql.gen.PageFunctionCompiler;
import io.trino.sql.gen.columnar.ColumnarFilterCompiler;
import io.trino.sql.ir.Expression;
import io.trino.sql.parser.SqlParser;
import io.trino.sql.planner.AdaptivePlanner;
import io.trino.sql.planner.CompilerConfig;
import io.trino.sql.planner.ConnectorTableCredentialsVisitor;
import io.trino.sql.planner.InternalConnectorExpressionEvaluator;
import io.trino.sql.planner.LocalExchangePartitionRewriter;
import io.trino.sql.planner.LocalExecutionPlanner;
import io.trino.sql.planner.LocalExecutionPlanner.LocalExecutionPlan;
import io.trino.sql.planner.LogicalPlanner;
import io.trino.sql.planner.NodePartitioningManager;
import io.trino.sql.planner.OptimizerConfig;
import io.trino.sql.planner.PartitionFunctionProvider;
import io.trino.sql.planner.Plan;
import io.trino.sql.planner.PlanFragmenter;
import io.trino.sql.planner.PlanNodeIdAllocator;
import io.trino.sql.planner.PlanOptimizers;
import io.trino.sql.planner.PlanOptimizersFactory;
import io.trino.sql.planner.RuleStatsRecorder;
import io.trino.sql.planner.SubPlan;
import io.trino.sql.planner.optimizations.AdaptivePlanOptimizer;
import io.trino.sql.planner.optimizations.PlanOptimizer;
import io.trino.sql.planner.plan.OutputNode;
import io.trino.sql.planner.plan.PlanNode;
import io.trino.sql.planner.plan.PlanNodeId;
import io.trino.sql.planner.plan.SimplePlanRewriter;
import io.trino.sql.planner.plan.TableFunctionProcessorNode;
import io.trino.sql.planner.plan.TableScanNode;
import io.trino.sql.planner.sanity.PlanSanityChecker;
import io.trino.sql.rewrite.DescribeInputRewrite;
import io.trino.sql.rewrite.DescribeOutputRewrite;
import io.trino.sql.rewrite.ExplainRewrite;
import io.trino.sql.rewrite.ShowQueriesRewrite;
import io.trino.sql.rewrite.ShowStatsRewrite;
import io.trino.sql.rewrite.StatementRewrite;
import io.trino.testing.NullOutputOperator.NullOutputFactory;
import io.trino.transaction.InMemoryTransactionManager;
import io.trino.transaction.TransactionManager;
import io.trino.transaction.TransactionManagerConfig;
import io.trino.type.BlockTypeOperators;
import io.trino.type.InternalTypeManager;
import io.trino.type.SqlJsonPathType;
import io.trino.type.TypeDescriptorDeserializer;
import io.trino.type.TypeDescriptorKeyDeserializer;
import io.trino.type.TypeDeserializer;
import io.trino.util.FinalizerService;
import org.intellij.lang.annotations.Language;
import tools.jackson.databind.json.JsonMapper;

import java.net.URI;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalInt;
import java.util.Set;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.function.Consumer;
import java.util.function.Function;

import static com.google.common.base.Preconditions.checkState;
import static com.google.common.collect.ImmutableList.toImmutableList;
import static com.google.common.util.concurrent.MoreExecutors.directExecutor;
import static io.airlift.concurrent.MoreFutures.getFutureValue;
import static io.airlift.concurrent.Threads.daemonThreadsNamed;
import static io.airlift.tracing.Tracing.noopTracer;
import static io.opentelemetry.api.OpenTelemetry.noop;
import static io.trino.connector.CatalogServiceProviderModule.createAccessControlProvider;
import static io.trino.connector.CatalogServiceProviderModule.createAnalyzePropertyManager;
import static io.trino.connector.CatalogServiceProviderModule.createBranchPropertyManager;
import static io.trino.connector.CatalogServiceProviderModule.createColumnPropertyManager;
import static io.trino.connector.CatalogServiceProviderModule.createFunctionProvider;
import static io.trino.connector.CatalogServiceProviderModule.createIndexProvider;
import static io.trino.connector.CatalogServiceProviderModule.createMaterializedViewPropertyManager;
import static io.trino.connector.CatalogServiceProviderModule.createNodePartitioningProvider;
import static io.trino.connector.CatalogServiceProviderModule.createPageSinkProvider;
import static io.trino.connector.CatalogServiceProviderModule.createPageSourceProviderFactory;
import static io.trino.connector.CatalogServiceProviderModule.createProceduresProvider;
import static io.trino.connector.CatalogServiceProviderModule.createSchemaPropertyManager;
import static io.trino.connector.CatalogServiceProviderModule.createSplitManagerProvider;
import static io.trino.connector.CatalogServiceProviderModule.createTableFunctionProvider;
import static io.trino.connector.CatalogServiceProviderModule.createTableProceduresPropertyManager;
import static io.trino.connector.CatalogServiceProviderModule.createTableProceduresProvider;
import static io.trino.connector.CatalogServiceProviderModule.createTablePropertyManager;
import static io.trino.connector.CatalogServiceProviderModule.createViewPropertyManager;
import static io.trino.execution.ParameterExtractor.bindParameters;
import static io.trino.execution.querystats.PlanOptimizersStatsCollector.createPlanOptimizersStatsCollector;
import static io.trino.execution.warnings.WarningCollector.NOOP;
import static io.trino.node.TestingInternalNodeManager.CURRENT_NODE;
import static io.trino.spi.connector.Constraint.alwaysTrue;
import static io.trino.spi.connector.DynamicFilter.EMPTY;
import static io.trino.spiller.PartitioningSpillerFactory.unsupportedPartitioningSpillerFactory;
import static io.trino.spiller.SingleStreamSpillerFactory.unsupportedSingleStreamSpillerFactory;
import static io.trino.sql.planner.LogicalPlanner.Stage.OPTIMIZED_AND_VALIDATED;
import static io.trino.sql.planner.optimizations.PlanNodeSearcher.searchFrom;
import static io.trino.sql.testing.TreeAssertions.assertFormattedSql;
import static io.trino.testing.TransactionBuilder.transaction;
import static io.trino.util.EmbedVersion.testingVersionEmbedder;
import static java.lang.Math.min;
import static java.util.Objects.requireNonNull;
import static java.util.concurrent.Executors.newCachedThreadPool;
import static java.util.concurrent.Executors.newScheduledThreadPool;

public class PlanTester
        implements UncheckedCloseable
{
    public static final BlockEncodingManager TESTING_BLOCK_ENCODING_MANAGER = new BlockEncodingManager(new BlockEncodingSimdSupport(true));

    static {
        Logging logging = Logging.initialize();
        logging.setLevel("org.hibernate.validator.internal.util.Version", Level.WARN);
    }

    private final Session defaultSession;
    private final ExecutorService notificationExecutor;
    private final ScheduledExecutorService scheduledExecutor;
    private final FinalizerService finalizerService;

    private final SqlParser sqlParser;
    private final PlanFragmenter planFragmenter;
    private final TypeOperators typeOperators;
    private final BlockTypeOperators blockTypeOperators;
    private final NullSafeHashCompiler hashCompiler;
    private final PlannerContext plannerContext;
    private final GlobalFunctionCatalog globalFunctionCatalog;
    private final StatsCalculator statsCalculator;
    private final ScalarStatsCalculator scalarStatsCalculator;
    private final CostCalculator costCalculator;
    private final CostCalculator estimatedExchangesCostCalculator;
    private final TaskCountEstimator taskCountEstimator;
    private final TestingAccessControlManager accessControl;
    private final SplitManager splitManager;
    private final PageSourceManager pageSourceManager;
    private final IndexManager indexManager;
    private final NodePartitioningManager nodePartitioningManager;
    private final PartitionFunctionProvider partitionFunctionProvider;
    private final PageSinkManager pageSinkManager;
    private final TransactionManager transactionManager;
    private final SessionPropertyManager sessionPropertyManager;
    private final SchemaPropertyManager schemaPropertyManager;
    private final ColumnPropertyManager columnPropertyManager;
    private final TablePropertyManager tablePropertyManager;
    private final ViewPropertyManager viewPropertyManager;
    private final MaterializedViewPropertyManager materializedViewPropertyManager;
    private final AnalyzePropertyManager analyzePropertyManager;
    private final BranchPropertyManager branchPropertyManager;
    private final ProcedureRegistry procedureRegistry;
    private final TestingGroupProviderManager groupProvider;

    private final PageFunctionCompiler pageFunctionCompiler;
    private final ExpressionCompiler expressionCompiler;
    private final JoinFilterFunctionCompiler joinFilterFunctionCompiler;
    private final JoinCompiler joinCompiler;
    private final FlatHashStrategyCompiler hashStrategyCompiler;
    private final FusedAggregationCompiler fusedAggregationCompiler;
    private final OrderingCompiler orderingCompiler;
    private final FlatSortCodecCompiler flatSortCodecCompiler;
    private final CatalogFactory catalogFactory;
    private final CoordinatorDynamicCatalogManager catalogManager;
    private final PluginManager pluginManager;
    private final ExchangeManagerRegistry exchangeManagerRegistry;
    private final LocalDiskSpaceManager diskSpaceManager;
    private final CacheManagerRegistry cacheManagerRegistry;
    private final TaskManagerConfig taskManagerConfig;
    private final OptimizerConfig optimizerConfig;
    private final StatementAnalyzerFactory statementAnalyzerFactory;
    private final JsonCodec<Expression> expressionCodec;
    private final InternalConnectorExpressionEvaluator evaluator;
    private final boolean validateFormattedSql;
    private final Optional<NodeVersion> nodeVersion;

    public static Builder builder(Session defaultSession)
    {
        return new Builder(defaultSession);
    }

    public static PlanTester create(Session defaultSession)
    {
        return builder(defaultSession).build();
    }

    public static PlanTester create(Session defaultSession, int nodeCountForStats)
    {
        return builder(defaultSession)
                .setNodeCountForStats(nodeCountForStats)
                .build();
    }

    private PlanTester(
            Session defaultSession,
            int nodeCountForStats,
            int taskConcurrency,
            OptionalInt taskMaxWriterCount,
            int expressionCacheSize,
            boolean validateFormattedSql,
            Optional<NodeVersion> nodeVersion)
    {
        requireNonNull(defaultSession, "defaultSession is null");
        this.validateFormattedSql = validateFormattedSql;
        this.nodeVersion = requireNonNull(nodeVersion, "nodeVersion is null");
        NodeVersion runtimeNodeVersion = nodeVersion.orElse(CURRENT_NODE.getNodeVersion());

        Tracer tracer = noopTracer();
        this.taskManagerConfig = new TaskManagerConfig().setTaskConcurrency(taskConcurrency);
        taskMaxWriterCount.ifPresent(maxWriterCount -> this.taskManagerConfig
                .setMaxWriterCount(maxWriterCount)
                .setMinWriterCount(min(this.taskManagerConfig.getMinWriterCount(), maxWriterCount)));
        this.notificationExecutor = newCachedThreadPool(daemonThreadsNamed("local-query-runner-executor-%s"));
        this.scheduledExecutor = newScheduledThreadPool(2, daemonThreadsNamed("local-query-runner-scheduler-%s"));
        this.finalizerService = new FinalizerService();
        finalizerService.start();

        this.typeOperators = new TypeOperators();
        this.blockTypeOperators = new BlockTypeOperators(typeOperators);
        this.hashCompiler = new NullSafeHashCompiler(typeOperators);
        this.sqlParser = new SqlParser();
        InternalNodeManager nodeManager = TestingInternalNodeManager.createDefault();
        PageSorter pageSorter = new FlatSortPageSorter(
                new PagesIndexPageSorter(new PagesIndex.TestingFactory(false)),
                new FlatSortCodecCompiler(typeOperators),
                new FeaturesConfig());
        NodeSchedulerConfig nodeSchedulerConfig = new NodeSchedulerConfig().setIncludeCoordinator(true);
        this.optimizerConfig = new OptimizerConfig();
        LazyCatalogFactory catalogFactory = new LazyCatalogFactory();
        this.catalogFactory = catalogFactory;
        SecretsResolver secretsResolver = new SecretsResolver(ImmutableMap.of());
        this.diskSpaceManager = new LocalDiskSpaceManager();
        this.cacheManagerRegistry = new CacheManagerRegistry(noop(), noopTracer(), diskSpaceManager, secretsResolver, new CacheManagerConfig());
        this.catalogManager = new CoordinatorDynamicCatalogManager(new InMemoryCatalogStore(), catalogFactory, cacheManagerRegistry, directExecutor());
        this.transactionManager = InMemoryTransactionManager.create(
                new TransactionManagerConfig().setIdleTimeout(new Duration(1, TimeUnit.DAYS)),
                scheduledExecutor,
                catalogManager,
                notificationExecutor);

        TypeRegistry typeRegistry = new TypeRegistry(typeOperators, new FeaturesConfig());
        TypeManager typeManager = new InternalTypeManager(typeRegistry);
        InternalBlockEncodingSerde blockEncodingSerde = new InternalBlockEncodingSerde(TESTING_BLOCK_ENCODING_MANAGER, typeManager);

        this.globalFunctionCatalog = new GlobalFunctionCatalog(
                () -> getPlannerContext().getMetadata(),
                () -> getPlannerContext().getTypeManager(),
                () -> getPlannerContext().getFunctionManager());
        globalFunctionCatalog.addFunctions(SystemFunctionBundle.create(new FeaturesConfig(), typeOperators, blockTypeOperators, runtimeNodeVersion));
        this.groupProvider = new TestingGroupProviderManager();
        LanguageFunctionManager languageFunctionManager = new LanguageFunctionManager(
                sqlParser,
                typeManager,
                groupProvider,
                blockEncodingSerde,
                new LanguageFunctionEngineManager());
        TableFunctionRegistry tableFunctionRegistry = new TableFunctionRegistry(createTableFunctionProvider(catalogManager));
        Metadata metadata = new MetadataManager(
                new AllowAllAccessControl(),
                new DisabledSystemSecurityMetadata(),
                transactionManager,
                globalFunctionCatalog,
                languageFunctionManager,
                tableFunctionRegistry,
                typeManager,
                catalogManager,
                new FeaturesConfig());
        JsonMapper mapper = new JsonMapperProvider()
                .withJsonDeserializers(ImmutableMap.of(
                        Type.class, new TypeDeserializer(typeManager),
                        TypeDescriptor.class, new TypeDescriptorDeserializer(),
                        Block.class, new BlockJsonSerde.Deserializer(blockEncodingSerde)))
                .withKeyDeserializers(ImmutableMap.of(
                        TypeDescriptor.class, new TypeDescriptorKeyDeserializer()))
                .withJsonSerializers(ImmutableMap.of(
                        Block.class, new BlockJsonSerde.Serializer(blockEncodingSerde)))
                .get();
        JsonCodecFactory codecFactory = new JsonCodecFactory(mapper);
        JsonCodec<IrJsonPath> irJsonPathJsonCodec = codecFactory.jsonCodec(IrJsonPath.class);
        typeRegistry.addType(new SqlJsonPathType(irJsonPathJsonCodec));
        this.expressionCodec = codecFactory.jsonCodec(Expression.class);
        this.joinCompiler = new JoinCompiler(typeOperators);
        this.hashStrategyCompiler = new FlatHashStrategyCompiler(typeOperators, new NullSafeHashCompiler(typeOperators));
        this.fusedAggregationCompiler = new FusedAggregationCompiler();
        this.orderingCompiler = new OrderingCompiler(typeOperators);
        this.flatSortCodecCompiler = new FlatSortCodecCompiler(typeOperators);
        PageIndexerFactory pageIndexerFactory = new GroupByHashPageIndexerFactory(hashStrategyCompiler);
        EventListenerManager eventListenerManager = new EventListenerManager(new EventListenerConfig(), secretsResolver, noop(), tracer, runtimeNodeVersion);
        this.accessControl = new TestingAccessControlManager(transactionManager, eventListenerManager, secretsResolver);
        accessControl.loadSystemAccessControl(AllowAllSystemAccessControl.NAME, ImmutableMap.of());

        FunctionManager functionManager = new FunctionManager(createFunctionProvider(catalogManager), globalFunctionCatalog, languageFunctionManager);
        this.plannerContext = new PlannerContext(metadata, typeOperators, blockEncodingSerde, typeManager, functionManager, languageFunctionManager, tracer, expressionCodec);
        this.evaluator = new InternalConnectorExpressionEvaluator(plannerContext);
        NodeInfo nodeInfo = new NodeInfo("test");
        catalogFactory.setCatalogFactory(new DefaultCatalogFactory(
                metadata,
                accessControl,
                CURRENT_NODE,
                nodeManager,
                pageSorter,
                pageIndexerFactory,
                testingVersionEmbedder(),
                noop(),
                transactionManager,
                typeManager,
                hashStrategyCompiler,
                nodeSchedulerConfig,
                optimizerConfig,
                secretsResolver,
                evaluator,
                cacheManagerRegistry,
                diskSpaceManager));
        this.splitManager = new SplitManager(createSplitManagerProvider(catalogManager), tracer, new QueryManagerConfig());
        this.pageSourceManager = new PageSourceManager(createPageSourceProviderFactory(catalogManager));
        this.pageSinkManager = new PageSinkManager(createPageSinkProvider(catalogManager));
        this.indexManager = new IndexManager(createIndexProvider(catalogManager));
        StableHostAddressProvider stableHostAddressProvider = new StableHostAddressProvider(new DefaultNodeManager(CURRENT_NODE, nodeManager, nodeSchedulerConfig.isIncludeCoordinator()), new StableHostAddressProviderConfig());
        NodeScheduler nodeScheduler = new NodeScheduler(new UniformNodeSelectorFactory(CURRENT_NODE, nodeManager, nodeSchedulerConfig, new NodeTaskMap(finalizerService), stableHostAddressProvider));
        this.sessionPropertyManager = createSessionPropertyManager(catalogManager, taskManagerConfig, optimizerConfig);
        this.nodePartitioningManager = new NodePartitioningManager(nodeScheduler, createNodePartitioningProvider(catalogManager));
        this.partitionFunctionProvider = new PartitionFunctionProvider(hashCompiler, createNodePartitioningProvider(catalogManager));
        TableProceduresRegistry tableProceduresRegistry = new TableProceduresRegistry(createTableProceduresProvider(catalogManager));
        this.schemaPropertyManager = createSchemaPropertyManager(catalogManager);
        this.columnPropertyManager = createColumnPropertyManager(catalogManager);
        this.tablePropertyManager = createTablePropertyManager(catalogManager);
        this.viewPropertyManager = createViewPropertyManager(catalogManager);
        this.materializedViewPropertyManager = createMaterializedViewPropertyManager(catalogManager);
        this.analyzePropertyManager = createAnalyzePropertyManager(catalogManager);
        this.branchPropertyManager = createBranchPropertyManager(catalogManager);
        this.procedureRegistry = new ProcedureRegistry(createProceduresProvider(catalogManager));
        TableProceduresPropertyManager tableProceduresPropertyManager = createTableProceduresPropertyManager(catalogManager);

        accessControl.setConnectorAccessControlProvider(createAccessControlProvider(catalogManager));

        globalFunctionCatalog.addFunctions(new InternalFunctionBundle(
                new JsonExistsFunction(functionManager, metadata, typeManager),
                new JsonValueFunction(functionManager, metadata, typeManager),
                new JsonQueryFunction(functionManager, metadata, typeManager)));

        this.pageFunctionCompiler = new PageFunctionCompiler(functionManager, metadata, typeManager, expressionCacheSize);
        ColumnarFilterCompiler filterCompiler = new ColumnarFilterCompiler(plannerContext, expressionCacheSize);
        this.expressionCompiler = new ExpressionCompiler(pageFunctionCompiler, filterCompiler);
        this.joinFilterFunctionCompiler = new JoinFilterFunctionCompiler(functionManager, metadata, typeManager);

        this.statementAnalyzerFactory = new StatementAnalyzerFactory(
                plannerContext,
                sqlParser,
                accessControl,
                transactionManager,
                groupProvider,
                tableProceduresRegistry,
                tableFunctionRegistry,
                tablePropertyManager,
                analyzePropertyManager,
                tableProceduresPropertyManager);
        this.statsCalculator = createNewStatsCalculator(plannerContext);
        this.scalarStatsCalculator = new ScalarStatsCalculator(plannerContext);
        this.taskCountEstimator = new TaskCountEstimator(() -> nodeCountForStats);
        this.costCalculator = new CostCalculatorUsingExchanges(taskCountEstimator);
        this.estimatedExchangesCostCalculator = new CostCalculatorWithEstimatedExchanges(costCalculator, taskCountEstimator);

        this.planFragmenter = new PlanFragmenter(metadata, transactionManager, catalogManager, languageFunctionManager, new QueryManagerConfig(), new SpillableOutputBufferConfig(), Optional.empty());

        GlobalSystemConnector globalSystemConnector = new GlobalSystemConnector(ImmutableSet.of(
                new NodeSystemTable(nodeManager),
                new CatalogSystemTable(metadata, accessControl),
                new TableCommentSystemTable(metadata, accessControl),
                new MaterializedViewSystemTable(metadata, accessControl),
                new SchemaPropertiesSystemTable(metadata, accessControl, schemaPropertyManager),
                new TablePropertiesSystemTable(metadata, accessControl, tablePropertyManager),
                new MaterializedViewPropertiesSystemTable(metadata, accessControl, materializedViewPropertyManager),
                new ColumnPropertiesSystemTable(metadata, accessControl, columnPropertyManager),
                new AnalyzePropertiesSystemTable(metadata, accessControl, analyzePropertyManager),
                new TransactionsSystemTable(typeManager, transactionManager)),
                ImmutableSet.of(),
                ImmutableSet.of(new ExcludeColumnsFunction()));

        exchangeManagerRegistry = new ExchangeManagerRegistry(noop(), noopTracer(), secretsResolver, new ExchangeManagerConfig());
        SpoolingManagerRegistry spoolingManagerRegistry = new SpoolingManagerRegistry(
                new InternalNode("nodeId", "nodeId-instance", URI.create("http://localhost:8080"), NodeVersion.UNKNOWN, false),
                new ServerConfig(),
                new SpoolingEnabledConfig(),
                noop(),
                noopTracer());
        this.pluginManager = new PluginManager(
                (_, _) -> {},
                Optional.empty(),
                catalogFactory,
                globalFunctionCatalog,
                new LanguageFunctionEngineManager(),
                new NoOpResourceGroupManager(),
                accessControl,
                Optional.of(new PasswordAuthenticatorManager(new PasswordAuthenticatorConfig(), secretsResolver)),
                new CertificateAuthenticatorManager(secretsResolver),
                Optional.of(new HeaderAuthenticatorManager(new HeaderAuthenticatorConfig(), secretsResolver)),
                eventListenerManager,
                new GroupProviderManager(secretsResolver),
                new SessionPropertyDefaults(nodeInfo, secretsResolver),
                typeRegistry,
                TESTING_BLOCK_ENCODING_MANAGER,
                new HandleResolver(),
                exchangeManagerRegistry,
                spoolingManagerRegistry,
                new SpillObjectStoreRegistry(new TieredSpillConfig(), noop(), noopTracer(), secretsResolver),
                cacheManagerRegistry);

        catalogManager.registerGlobalSystemConnector(globalSystemConnector);
        languageFunctionManager.setPlannerContext(plannerContext);

        // rewrite session to use managed SessionPropertyMetadata
        this.defaultSession = new Session(
                defaultSession.getQueryId(),
                Span.getInvalid(),
                defaultSession.getTransactionId(),
                defaultSession.isClientTransactionSupport(),
                defaultSession.getIdentity(),
                defaultSession.getOriginalIdentity(),
                defaultSession.getSource(),
                defaultSession.getCatalog(),
                defaultSession.getSchema(),
                defaultSession.getPath(),
                defaultSession.getTraceToken(),
                defaultSession.getTimeZoneKey(),
                defaultSession.getLocale(),
                defaultSession.getRemoteUserAddress(),
                defaultSession.getUserAgent(),
                defaultSession.getClientInfo(),
                defaultSession.getClientTags(),
                defaultSession.getClientCapabilities(),
                defaultSession.getResourceEstimates(),
                defaultSession.getStart(),
                defaultSession.getSystemProperties(),
                ImmutableSet.of(),
                defaultSession.getCatalogProperties(),
                ImmutableMap.of(),
                sessionPropertyManager,
                defaultSession.getPreparedStatements(),
                defaultSession.getProtocolHeaders(),
                defaultSession.getExchangeEncryptionKey(),
                defaultSession.getQueryDataEncoding());
    }

    private static SessionPropertyManager createSessionPropertyManager(
            ConnectorServicesProvider connectorServicesProvider,
            TaskManagerConfig taskManagerConfig,
            OptimizerConfig optimizerConfig)
    {
        SystemSessionProperties sessionProperties = new SystemSessionProperties(
                new QueryManagerConfig(),
                new SpoolingEnabledConfig(),
                taskManagerConfig,
                new MemoryManagerConfig(),
                new FeaturesConfig(),
                optimizerConfig,
                new NodeMemoryConfig(),
                new DynamicFilterConfig(),
                new NodeSchedulerConfig());
        return CatalogServiceProviderModule.createSessionPropertyManager(ImmutableSet.of(sessionProperties), connectorServicesProvider);
    }

    private static StatsCalculator createNewStatsCalculator(PlannerContext plannerContext)
    {
        StatsNormalizer normalizer = new StatsNormalizer();
        ScalarStatsCalculator scalarStatsCalculator = new ScalarStatsCalculator(plannerContext);
        FilterStatsCalculator filterStatsCalculator = new FilterStatsCalculator(plannerContext, scalarStatsCalculator, normalizer);
        return new ComposableStatsCalculator(new StatsRulesProvider(scalarStatsCalculator, filterStatsCalculator, normalizer).get());
    }

    @Override
    public void close()
    {
        notificationExecutor.shutdownNow();
        scheduledExecutor.shutdownNow();
        catalogManager.stop();
        cacheManagerRegistry.shutdown();
        diskSpaceManager.destroy();
        finalizerService.destroy();
    }

    public TransactionManager getTransactionManager()
    {
        return transactionManager;
    }

    public PlannerContext getPlannerContext()
    {
        return plannerContext;
    }

    public ConnectorExpressionEvaluator getExpressionEvaluator()
    {
        return evaluator;
    }

    public TablePropertyManager getTablePropertyManager()
    {
        return tablePropertyManager;
    }

    public AnalyzePropertyManager getAnalyzePropertyManager()
    {
        return analyzePropertyManager;
    }

    public SchemaPropertyManager getSchemaPropertyManager()
    {
        return schemaPropertyManager;
    }

    public ColumnPropertyManager getColumnPropertyManager()
    {
        return columnPropertyManager;
    }

    public ViewPropertyManager getViewPropertyManager()
    {
        return viewPropertyManager;
    }

    public MaterializedViewPropertyManager getMaterializedViewPropertyManager()
    {
        return materializedViewPropertyManager;
    }

    public BranchPropertyManager getBranchPropertyManager()
    {
        return branchPropertyManager;
    }

    public ProcedureRegistry getProcedureRegistry()
    {
        return procedureRegistry;
    }

    public SessionPropertyManager getSessionPropertyManager()
    {
        return sessionPropertyManager;
    }

    public SqlParser getSqlParser()
    {
        return sqlParser;
    }

    public TestingGroupProviderManager getGroupProvider()
    {
        return groupProvider;
    }

    public ExecutorService getNotificationExecutor()
    {
        return notificationExecutor;
    }

    public ScheduledExecutorService getScheduledExecutor()
    {
        return scheduledExecutor;
    }

    public AnalyzerFactory createAnalyzerFactory()
    {
        return createAnalyzerFactory(createQueryExplainerFactory(getPlanOptimizers(false)));
    }

    public NodePartitioningManager getNodePartitioningManager()
    {
        return nodePartitioningManager;
    }

    public PageSourceManager getPageSourceManager()
    {
        return pageSourceManager;
    }

    public SplitManager getSplitManager()
    {
        return splitManager;
    }

    public StatsCalculator getStatsCalculator()
    {
        return statsCalculator;
    }

    public CostCalculator getCostCalculator()
    {
        return costCalculator;
    }

    public CostCalculator getEstimatedExchangesCostCalculator()
    {
        return estimatedExchangesCostCalculator;
    }

    public TaskCountEstimator getTaskCountEstimator()
    {
        return taskCountEstimator;
    }

    public TestingAccessControlManager getAccessControl()
    {
        return accessControl;
    }

    public Session getDefaultSession()
    {
        return defaultSession;
    }

    public void createCatalog(String catalogName, ConnectorFactory connectorFactory, Map<String, String> properties)
    {
        catalogFactory.addConnectorFactory(connectorFactory);
        catalogManager.createCatalog(new CatalogName(catalogName), new ConnectorName(connectorFactory.getName()), properties, false);
    }

    public void installPlugin(Plugin plugin)
    {
        pluginManager.installPlugin(plugin);
    }

    public void addFunctions(FunctionBundle functionBundle)
    {
        globalFunctionCatalog.addFunctions(functionBundle);
    }

    public void createCatalog(String catalogName, String connectorName, Map<String, String> properties)
    {
        catalogManager.createCatalog(new CatalogName(catalogName), new ConnectorName(connectorName), properties, false);
    }

    public CatalogManager getCatalogManager()
    {
        return catalogManager;
    }

    public Connector getConnector(String catalogName)
    {
        return catalogManager
                .getConnectorServices(getCatalogHandle(catalogName))
                .getConnector();
    }

    public <T> T inTransaction(Function<Session, T> transactionSessionConsumer)
    {
        return inTransaction(getDefaultSession(), transactionSessionConsumer);
    }

    public <T> T inTransaction(Session session, Function<Session, T> transactionSessionConsumer)
    {
        return transaction(getTransactionManager(), getPlannerContext().getMetadata(), getAccessControl())
                .singleStatement()
                .execute(session, transactionSessionConsumer);
    }

    public CatalogHandle getCatalogHandle(String catalogName)
    {
        return inTransaction(transactionSession -> getPlannerContext().getMetadata().getCatalogHandle(transactionSession, catalogName)).orElseThrow();
    }

    public TableHandle getTableHandle(String catalogName, String schemaName, String tableName)
    {
        return inTransaction(transactionSession ->
                getPlannerContext().getMetadata().getTableHandle(
                                transactionSession,
                                new QualifiedObjectName(catalogName, schemaName, tableName))
                        .orElseThrow());
    }

    public void executeStatement(@Language("SQL") String sql)
    {
        executePlan(session -> createPlan(session, sql), new NullOutput());
    }

    public <T> T executePlan(Function<Session, Plan> planFactory, Output<T> output)
    {
        return inTransaction(defaultSession, session -> executePlan(session, planFactory, output));
    }

    public <T> T executePlan(Session session, Function<Session, Plan> planFactory, Output<T> output)
    {
        return executePlan(session, planFactory, output, null);
    }

    public <T> T executePlan(Session session, Function<Session, Plan> planFactory, Output<T> output, Consumer<TaskStats> statsListener)
    {
        accessControl.checkCanExecuteQuery(session.getIdentity(), session.getQueryId());

        try (UncheckedCloser closer = UncheckedCloser.create()) {
            Plan plan = planFactory.apply(session);
            DriverExecution execution = createDrivers(session, plan, output.outputFactory());
            TaskContext taskContext = execution.taskContext();
            List<Driver> drivers = execution.drivers();
            drivers.forEach(closer::register);

            long progressIntervalNanos = TimeUnit.MILLISECONDS.toNanos(150);
            long lastProgressNanos = System.nanoTime();
            if (statsListener != null) {
                statsListener.accept(taskContext.getTaskStats());
            }

            boolean done = false;
            while (!done) {
                boolean processed = false;
                List<ListenableFuture<Void>> blockedFutures = new ArrayList<>();
                for (Driver driver : drivers) {
                    if (!driver.isFinished()) {
                        ListenableFuture<Void> blocked = driver.processForNumberOfIterations(1);
                        if (blocked.isDone()) {
                            processed = true;
                        }
                        else {
                            blockedFutures.add(blocked);
                        }
                    }
                }
                if (statsListener != null) {
                    long now = System.nanoTime();
                    if (now - lastProgressNanos >= progressIntervalNanos) {
                        lastProgressNanos = now;
                        statsListener.accept(taskContext.getTaskStats());
                    }
                }
                if (!processed && !blockedFutures.isEmpty()) {
                    SettableFuture<Void> anyUnblocked = SettableFuture.create();
                    for (ListenableFuture<Void> blocked : blockedFutures) {
                        blocked.addListener(() -> anyUnblocked.set(null), directExecutor());
                    }
                    getFutureValue(anyUnblocked);
                    processed = true;
                }
                done = !processed;
            }

            if (statsListener != null) {
                statsListener.accept(taskContext.getTaskStats());
            }

            return output.result(((OutputNode) plan.getRoot()).getColumnNames());
        }
    }

    public SubPlan createSubPlans(Session session, Plan plan, boolean forceSingleNode)
    {
        plannerContext.getLanguageFunctionManager().tryRegisterQuery(session);
        return planFragmenter.createSubPlans(session, plan, forceSingleNode, NOOP);
    }

    private record DriverExecution(TaskContext taskContext, List<Driver> drivers) {}

    private DriverExecution createDrivers(Session session, Plan plan, OutputFactory outputFactory)
    {
        SubPlan subplan = createSubPlans(session, plan, true);
        if (!subplan.getChildren().isEmpty()) {
            throw new AssertionError("Expected sub-plan to have no children");
        }

        PlanNode planRoot = SimplePlanRewriter.rewriteWith(
                new LocalExchangePartitionRewriter(handle -> nodePartitioningManager.getBucketCount(session, handle)),
                subplan.getFragment().getRoot());

        ImmutableMap.Builder<PlanNodeId, ConnectorTableCredentials> tableCredentialsBuilder = ImmutableMap.builder();
        ConnectorTableCredentialsVisitor visitor = new ConnectorTableCredentialsVisitor(session, plannerContext.getMetadata(), tableCredentialsBuilder);
        planRoot.accept(visitor, null);
        ImmutableMap<PlanNodeId, ConnectorTableCredentials> tableCredentials = tableCredentialsBuilder.buildOrThrow();

        TaskContext taskContext = TestingTaskContext.builder(notificationExecutor, scheduledExecutor, session)
                .setQueryId(session.getQueryId())
                .setTableCredentials(tableCredentials)
                .build();
        TableExecuteContextManager tableExecuteContextManager = new TableExecuteContextManager();
        tableExecuteContextManager.registerTableExecuteContextForQuery(taskContext.getQueryContext().getQueryId());
        LocalExecutionPlanner executionPlanner = new LocalExecutionPlanner(
                plannerContext,
                Optional.empty(),
                pageSourceManager,
                indexManager,
                partitionFunctionProvider,
                pageSinkManager,
                (_, _, _, _, _, _) -> {
                    throw new UnsupportedOperationException();
                },
                expressionCompiler,
                pageFunctionCompiler,
                joinFilterFunctionCompiler,
                new IndexJoinLookupStats(),
                this.taskManagerConfig,
                new GenericSpillerFactory(unsupportedSingleStreamSpillerFactory()),
                new QueryDataEncoders(new SpoolingEnabledConfig(), Set.of()),
                Optional.empty(),
                unsupportedSingleStreamSpillerFactory(),
                unsupportedPartitioningSpillerFactory(),
                new PagesIndex.TestingFactory(false),
                joinCompiler,
                hashStrategyCompiler,
                fusedAggregationCompiler,
                orderingCompiler,
                flatSortCodecCompiler,
                new DynamicFilterConfig(),
                blockTypeOperators,
                typeOperators,
                hashCompiler,
                tableExecuteContextManager,
                exchangeManagerRegistry,
                nodeVersion.orElse(CURRENT_NODE.getNodeVersion()),
                new CompilerConfig());

        // plan query
        LocalExecutionPlan localExecutionPlan = executionPlanner.plan(
                taskContext,
                planRoot,
                subplan.getFragment().getOutputPartitioningScheme().getOutputLayout(),
                subplan.getFragment().getPartitionedSources(),
                outputFactory);

        // generate splitAssignments
        List<SplitAssignment> splitAssignments = new ArrayList<>();
        long sequenceId = 0;
        for (TableScanNode tableScan : findTableScanNodes(planRoot)) {
            TableHandle table = tableScan.getTable();

            try (SplitSource splitSource = splitManager.getSplits(
                    session,
                    Span.getInvalid(),
                    table,
                    EMPTY,
                    alwaysTrue())) {
                ImmutableSet.Builder<ScheduledSplit> scheduledSplits = ImmutableSet.builder();
                while (!splitSource.isFinished()) {
                    for (Split split : getNextBatch(splitSource)) {
                        scheduledSplits.add(new ScheduledSplit(sequenceId++, tableScan.getId(), split));
                    }
                }

                splitSource.getTableExecuteSplitsInfo().ifPresent(info ->
                        tableExecuteContextManager.getTableExecuteContextForQuery(taskContext.getQueryContext().getQueryId()).setSplitsInfo(info));

                splitAssignments.add(new SplitAssignment(tableScan.getId(), scheduledSplits.build(), true));
            }
        }

        for (TableFunctionProcessorNode tableFunction : findLeafTableFunctionNodes(planRoot)) {
            try (SplitSource splitSource = splitManager.getSplits(
                    session,
                    Span.getInvalid(),
                    tableFunction.getHandle())) {
                ImmutableSet.Builder<ScheduledSplit> scheduledSplits = ImmutableSet.builder();
                while (!splitSource.isFinished()) {
                    for (Split split : getNextBatch(splitSource)) {
                        scheduledSplits.add(new ScheduledSplit(sequenceId++, tableFunction.getId(), split));
                    }
                }

                splitAssignments.add(new SplitAssignment(tableFunction.getId(), scheduledSplits.build(), true));
            }
        }

        // create drivers
        List<Driver> drivers = new ArrayList<>();
        Map<PlanNodeId, DriverFactory> driverFactoriesBySource = new HashMap<>();
        for (DriverFactory driverFactory : localExecutionPlan.getDriverFactories()) {
            if (driverFactory.getSourceId().isPresent()) {
                checkState(driverFactoriesBySource.put(driverFactory.getSourceId().get(), driverFactory) == null);
            }
            else {
                for (int i = 0; i < driverFactory.getDriverInstances().orElse(1); i++) {
                    DriverContext driverContext = taskContext.addPipelineContext(driverFactory.getPipelineId(), driverFactory.isInputDriver(), driverFactory.isOutputDriver(), false).addDriverContext();
                    Driver driver = driverFactory.createDriver(driverContext);
                    drivers.add(driver);
                }
            }
        }

        // add split assignments to the drivers
        Set<PlanNodeId> partitionedSources = ImmutableSet.copyOf(subplan.getFragment().getPartitionedSources());
        for (SplitAssignment splitAssignment : splitAssignments) {
            DriverFactory driverFactory = driverFactoriesBySource.get(splitAssignment.getPlanNodeId());
            checkState(driverFactory != null);
            boolean partitioned = partitionedSources.contains(driverFactory.getSourceId().orElseThrow());
            for (ScheduledSplit split : splitAssignment.getSplits()) {
                DriverContext driverContext = taskContext.addPipelineContext(driverFactory.getPipelineId(), driverFactory.isInputDriver(), driverFactory.isOutputDriver(), partitioned).addDriverContext();
                Driver driver = driverFactory.createDriver(driverContext);
                driver.updateSplitAssignment(new SplitAssignment(split.planNodeId(), ImmutableSet.of(split), true));
                drivers.add(driver);
            }
        }

        for (DriverFactory driverFactory : localExecutionPlan.getDriverFactories()) {
            driverFactory.noMoreDrivers();
        }

        return new DriverExecution(taskContext, ImmutableList.copyOf(drivers));
    }

    public Plan createPlan(Session session, @Language("SQL") String sql)
    {
        return createPlan(session, sql, getPlanOptimizers(true), OPTIMIZED_AND_VALIDATED, NOOP, createPlanOptimizersStatsCollector());
    }

    public List<PlanOptimizer> getPlanOptimizers(boolean forceSingleNode)
    {
        return getPlanOptimizersFactory(forceSingleNode).getPlanOptimizers();
    }

    public List<AdaptivePlanOptimizer> getAdaptivePlanOptimizers()
    {
        return getPlanOptimizersFactory(false).getAdaptivePlanOptimizers();
    }

    public PlanOptimizersFactory getPlanOptimizersFactory(boolean forceSingleNode)
    {
        return new PlanOptimizers(
                plannerContext,
                taskManagerConfig,
                forceSingleNode,
                splitManager,
                pageSourceManager,
                statsCalculator,
                scalarStatsCalculator,
                costCalculator,
                estimatedExchangesCostCalculator,
                new CostComparator(optimizerConfig),
                taskCountEstimator,
                nodePartitioningManager,
                new RuleStatsRecorder());
    }

    public Plan createPlan(Session session, @Language("SQL") String sql, List<PlanOptimizer> optimizers, LogicalPlanner.Stage stage, WarningCollector warningCollector, PlanOptimizersStatsCollector planOptimizersStatsCollector)
    {
        // session must be in a transaction registered with the transaction manager in this query runner
        transactionManager.getTransactionInfo(session.getRequiredTransactionId());

        PreparedQuery preparedQuery = new QueryPreparer(sqlParser).prepareQuery(session, sql);

        if (validateFormattedSql) {
            assertFormattedSql(sqlParser, preparedQuery.getStatement());
        }

        PlanNodeIdAllocator idAllocator = new PlanNodeIdAllocator();

        AnalyzerFactory analyzerFactory = createAnalyzerFactory(createQueryExplainerFactory(getPlanOptimizers(false)));
        Analyzer analyzer = analyzerFactory.createAnalyzer(
                session,
                preparedQuery.getParameters(),
                bindParameters(preparedQuery.getStatement(), preparedQuery.getParameters()),
                warningCollector,
                planOptimizersStatsCollector);

        LogicalPlanner logicalPlanner = new LogicalPlanner(
                session,
                optimizers,
                new PlanSanityChecker(true),
                idAllocator,
                getPlannerContext(),
                statsCalculator,
                costCalculator,
                warningCollector,
                planOptimizersStatsCollector,
                new CachingTableStatsProvider(getPlannerContext().getMetadata(), session, () -> false));

        Analysis analysis = analyzer.analyze(preparedQuery.getStatement());
        // make PlanTester always compute plan statistics for test purposes
        return logicalPlanner.plan(analysis, stage);
    }

    public SubPlan createAdaptivePlan(Session session, SubPlan subPlan, List<AdaptivePlanOptimizer> optimizers, WarningCollector warningCollector, PlanOptimizersStatsCollector planOptimizersStatsCollector, RuntimeInfoProvider runtimeInfoProvider)
    {
        AdaptivePlanner adaptivePlanner = new AdaptivePlanner(
                session,
                getPlannerContext(),
                optimizers,
                planFragmenter,
                new PlanSanityChecker(false),
                warningCollector,
                planOptimizersStatsCollector,
                new CachingTableStatsProvider(getPlannerContext().getMetadata(), session, () -> false));
        return adaptivePlanner.optimize(subPlan, runtimeInfoProvider);
    }

    private QueryExplainerFactory createQueryExplainerFactory(List<PlanOptimizer> optimizers)
    {
        return new QueryExplainerFactory(
                createPlanOptimizersFactory(optimizers),
                planFragmenter,
                plannerContext,
                statsCalculator,
                costCalculator,
                nodeVersion.orElseGet(() -> new NodeVersion("test")));
    }

    private PlanOptimizersFactory createPlanOptimizersFactory(List<PlanOptimizer> optimizers)
    {
        return new PlanOptimizersFactory()
        {
            @Override
            public List<PlanOptimizer> getPlanOptimizers()
            {
                return optimizers;
            }

            @Override
            public List<AdaptivePlanOptimizer> getAdaptivePlanOptimizers()
            {
                throw new UnsupportedOperationException();
            }
        };
    }

    private AnalyzerFactory createAnalyzerFactory(QueryExplainerFactory queryExplainerFactory)
    {
        SessionPropertyResolver sessionPropertyResolver = new SessionPropertyResolver(
                new SessionPropertyEvaluator(plannerContext, accessControl, sessionPropertyManager, new SqlEnvironmentConfig()),
                accessControl);

        return new AnalyzerFactory(
                statementAnalyzerFactory,
                new StatementRewrite(ImmutableSet.of(
                        new DescribeInputRewrite(sqlParser),
                        new DescribeOutputRewrite(sqlParser),
                        new ShowQueriesRewrite(
                                new SqlEnvironmentConfig(),
                                plannerContext.getMetadata(),
                                sqlParser,
                                accessControl,
                                sessionPropertyManager,
                                schemaPropertyManager,
                                columnPropertyManager,
                                tablePropertyManager,
                                viewPropertyManager,
                                materializedViewPropertyManager),
                        new ShowStatsRewrite(plannerContext.getMetadata(), queryExplainerFactory, statsCalculator),
                        new ExplainRewrite(queryExplainerFactory, sessionPropertyResolver, new QueryPreparer(sqlParser)))),
                plannerContext.getTracer());
    }

    private static List<Split> getNextBatch(SplitSource splitSource)
    {
        return getFutureValue(splitSource.getNextBatch(1000)).getSplits();
    }

    private static List<TableScanNode> findTableScanNodes(PlanNode node)
    {
        return searchFrom(node)
                .where(TableScanNode.class::isInstance)
                .findAll().stream()
                .map(TableScanNode.class::cast)
                .collect(toImmutableList());
    }

    private static List<TableFunctionProcessorNode> findLeafTableFunctionNodes(PlanNode node)
    {
        return searchFrom(node)
                .where(planNode -> planNode instanceof TableFunctionProcessorNode tableFunction && tableFunction.getSource().isEmpty())
                .findAll().stream()
                .map(TableFunctionProcessorNode.class::cast)
                .collect(toImmutableList());
    }

    public static final class Builder
    {
        private final Session defaultSession;
        private int nodeCountForStats = 1;
        private int taskConcurrency = 4;
        private OptionalInt taskMaxWriterCount = OptionalInt.empty();
        private int expressionCacheSize;
        private boolean validateFormattedSql = true;
        private Optional<NodeVersion> nodeVersion = Optional.empty();

        private Builder(Session defaultSession)
        {
            this.defaultSession = requireNonNull(defaultSession, "defaultSession is null");
        }

        public Builder setNodeCountForStats(int nodeCountForStats)
        {
            this.nodeCountForStats = nodeCountForStats;
            return this;
        }

        public Builder setTaskConcurrency(int taskConcurrency)
        {
            this.taskConcurrency = taskConcurrency;
            return this;
        }

        public Builder setTaskMaxWriterCount(int taskMaxWriterCount)
        {
            this.taskMaxWriterCount = OptionalInt.of(taskMaxWriterCount);
            return this;
        }

        public Builder setExpressionCacheSize(int expressionCacheSize)
        {
            this.expressionCacheSize = expressionCacheSize;
            return this;
        }

        public Builder setValidateFormattedSql(boolean validateFormattedSql)
        {
            this.validateFormattedSql = validateFormattedSql;
            return this;
        }

        public Builder setNodeVersion(NodeVersion nodeVersion)
        {
            this.nodeVersion = Optional.of(requireNonNull(nodeVersion, "nodeVersion is null"));
            return this;
        }

        public PlanTester build()
        {
            return new PlanTester(
                    defaultSession,
                    nodeCountForStats,
                    taskConcurrency,
                    taskMaxWriterCount,
                    expressionCacheSize,
                    validateFormattedSql,
                    nodeVersion);
        }
    }

    public interface Output<T>
    {
        OutputFactory outputFactory();

        T result(List<String> columnNames);
    }

    public static final class NullOutput
            implements Output<Void>
    {
        @Override
        public OutputFactory outputFactory()
        {
            return new NullOutputFactory();
        }

        @Override
        public Void result(List<String> columnNames)
        {
            return null;
        }
    }
}
