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
package io.trino.execution.v2;

import com.google.common.cache.CacheBuilder;
import com.google.common.cache.CacheLoader;
import com.google.common.cache.LoadingCache;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ImmutableSet;
import com.google.common.util.concurrent.ListenableFuture;
import com.google.common.util.concurrent.SettableFuture;
import io.airlift.http.client.testing.TestingHttpClient;
import io.airlift.slice.Slice;
import io.airlift.stats.TestingGcMonitor;
import io.airlift.units.DataSize;
import io.airlift.units.Duration;
import io.opentelemetry.api.trace.Span;
import io.trino.FeaturesConfig.DataIntegrityVerification;
import io.trino.Session;
import io.trino.connector.CatalogServiceProvider;
import io.trino.exchange.DirectExchangeInput;
import io.trino.execution.DynamicFilterConfig;
import io.trino.execution.ScheduledSplit;
import io.trino.execution.SplitAssignment;
import io.trino.execution.SqlTaskExecution;
import io.trino.execution.StageId;
import io.trino.execution.TaskId;
import io.trino.execution.TaskManagerConfig;
import io.trino.execution.TaskState;
import io.trino.execution.TaskStateMachine;
import io.trino.execution.buffer.BufferResult;
import io.trino.execution.buffer.OutputBufferStateMachine;
import io.trino.execution.buffer.PartitionedOutputBuffer;
import io.trino.execution.buffer.PipelinedOutputBuffers;
import io.trino.execution.buffer.PipelinedOutputBuffers.OutputBufferId;
import io.trino.execution.executor.dedicated.ThreadPerDriverTaskExecutor;
import io.trino.execution.executor.scheduler.FairScheduler;
import io.trino.execution.v2.HashJoin.StagingProducer;
import io.trino.execution.v2.TestV2LocalExecutionPlanner.PageSourceFactory;
import io.trino.execution.v2.TestV2LocalExecutionPlanner.TestingControl;
import io.trino.execution.v2.V2LocalExecutionPlanner.Declined;
import io.trino.execution.v2.V2LocalExecutionPlanner.Prepared;
import io.trino.execution.v2.memory.MaintenanceHeadroom;
import io.trino.execution.v2.spill.LocalSpillStorage;
import io.trino.memory.MemoryPool;
import io.trino.memory.QueryContext;
import io.trino.metadata.Split;
import io.trino.metadata.TestingFunctionResolution;
import io.trino.operator.DirectExchangeClient;
import io.trino.operator.DirectExchangeClientSupplier;
import io.trino.operator.DriverYieldScanner;
import io.trino.operator.FlatHashStrategyCompiler;
import io.trino.operator.LimitOperator.LimitOperatorFactory;
import io.trino.operator.NullSafeHashCompiler;
import io.trino.operator.OperatorStats;
import io.trino.operator.PipelineStats;
import io.trino.operator.RetryPolicy;
import io.trino.operator.StreamingDirectExchangeBuffer;
import io.trino.operator.TaskContext;
import io.trino.operator.TaskStats;
import io.trino.operator.TestingExchangeHttpClientHandler;
import io.trino.operator.TestingTaskBuffer;
import io.trino.operator.aggregation.TestingAggregationFunction;
import io.trino.operator.exchange.LocalExchange;
import io.trino.plugin.base.metrics.LongCount;
import io.trino.plugin.base.metrics.TDigestHistogram;
import io.trino.plugin.base.util.Lazy;
import io.trino.plugin.tpch.TpchPartitioningHandle;
import io.trino.plugin.tpch.TpchTransactionHandle;
import io.trino.spi.Page;
import io.trino.spi.PageBuilder;
import io.trino.spi.QueryId;
import io.trino.spi.TrinoException;
import io.trino.spi.block.Block;
import io.trino.spi.connector.DynamicFilter;
import io.trino.spi.connector.FixedPageSource;
import io.trino.spi.connector.SourcePage;
import io.trino.spi.predicate.Domain;
import io.trino.spi.predicate.TupleDomain;
import io.trino.spi.type.ArrayType;
import io.trino.spi.type.DecimalType;
import io.trino.spi.type.FunctionType;
import io.trino.spi.type.MapType;
import io.trino.spi.type.RowType;
import io.trino.spi.type.TypeOperators;
import io.trino.spiller.SpillSpaceTracker;
import io.trino.spiller.SpillerStats;
import io.trino.split.EmptySplit;
import io.trino.split.PageSourceProvider;
import io.trino.split.RemoteSplit;
import io.trino.sql.DynamicFilters.Descriptor;
import io.trino.sql.ir.Call;
import io.trino.sql.ir.Constant;
import io.trino.sql.ir.Expression;
import io.trino.sql.ir.IsNull;
import io.trino.sql.ir.Lambda;
import io.trino.sql.ir.Row;
import io.trino.sql.planner.LocalExecutionPlanner.LocalExecutionPlan;
import io.trino.sql.planner.OrderingScheme;
import io.trino.sql.planner.PartitionFunctionProvider;
import io.trino.sql.planner.Partitioning;
import io.trino.sql.planner.PartitioningHandle;
import io.trino.sql.planner.PartitioningScheme;
import io.trino.sql.planner.PlanFragment;
import io.trino.sql.planner.PlanNodeIdAllocator;
import io.trino.sql.planner.Symbol;
import io.trino.sql.planner.iterative.rule.test.PlanBuilder;
import io.trino.sql.planner.plan.AggregationNode;
import io.trino.sql.planner.plan.AggregationNode.Step;
import io.trino.sql.planner.plan.AssignUniqueId;
import io.trino.sql.planner.plan.Assignments;
import io.trino.sql.planner.plan.DataOrganizationSpecification;
import io.trino.sql.planner.plan.DynamicFilterId;
import io.trino.sql.planner.plan.EnforceSingleRowNode;
import io.trino.sql.planner.plan.ExchangeNode;
import io.trino.sql.planner.plan.FilterNode;
import io.trino.sql.planner.plan.GroupIdNode;
import io.trino.sql.planner.plan.JoinNode.DistributionType;
import io.trino.sql.planner.plan.JoinNode.EquiJoinClause;
import io.trino.sql.planner.plan.JoinType;
import io.trino.sql.planner.plan.LimitNode;
import io.trino.sql.planner.plan.MarkDistinctNode;
import io.trino.sql.planner.plan.PlanFragmentId;
import io.trino.sql.planner.plan.PlanNode;
import io.trino.sql.planner.plan.PlanNodeId;
import io.trino.sql.planner.plan.ProjectNode;
import io.trino.sql.planner.plan.RemoteSourceNode;
import io.trino.sql.planner.plan.RowNumberNode;
import io.trino.sql.planner.plan.SampleNode;
import io.trino.sql.planner.plan.SemiJoinNode;
import io.trino.sql.planner.plan.SortNode;
import io.trino.sql.planner.plan.TableScanNode;
import io.trino.sql.planner.plan.TopNNode;
import io.trino.sql.planner.plan.TopNRankingNode;
import io.trino.sql.planner.plan.UnnestNode;
import io.trino.sql.planner.plan.ValuesNode;
import io.trino.sql.planner.plan.WindowNode;
import io.trino.testing.MaterializedRow;
import io.trino.testing.TestingMetadata.TestingColumnHandle;
import jakarta.annotation.Nullable;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.BitSet;
import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalInt;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BiFunction;
import java.util.function.Consumer;
import java.util.function.LongUnaryOperator;
import java.util.function.ToLongFunction;
import java.util.stream.Stream;

import static com.google.common.collect.ImmutableList.toImmutableList;
import static com.google.common.collect.ImmutableSet.toImmutableSet;
import static com.google.common.collect.Iterables.getOnlyElement;
import static com.google.common.collect.MoreCollectors.onlyElement;
import static com.google.common.io.MoreFiles.listFiles;
import static com.google.common.util.concurrent.Futures.immediateVoidFuture;
import static com.google.common.util.concurrent.MoreExecutors.directExecutor;
import static com.google.common.util.concurrent.MoreExecutors.newDirectExecutorService;
import static io.airlift.concurrent.Threads.daemonThreadsNamed;
import static io.airlift.tracing.Tracing.noopTracer;
import static io.airlift.units.DataSize.Unit.GIGABYTE;
import static io.airlift.units.DataSize.Unit.KILOBYTE;
import static io.airlift.units.DataSize.Unit.MEGABYTE;
import static io.trino.SystemSessionProperties.COLUMNAR_FILTER_EVALUATION_ENABLED;
import static io.trino.SystemSessionProperties.ENABLE_DYNAMIC_ROW_FILTERING;
import static io.trino.SystemSessionProperties.JOIN_SHORT_CIRCUIT_ENABLED;
import static io.trino.SystemSessionProperties.SPILL_ENABLED;
import static io.trino.SystemSessionProperties.TASK_CONCURRENCY;
import static io.trino.SystemSessionProperties.getCharVarcharCoercion;
import static io.trino.SystemSessionProperties.getExchangeCompressionCodec;
import static io.trino.block.BlockAssertions.createIntsBlock;
import static io.trino.block.BlockAssertions.createLongsBlock;
import static io.trino.block.BlockAssertions.createStringsBlock;
import static io.trino.cache.SafeCaches.buildNonEvictableCacheWithWeakInvalidateAll;
import static io.trino.execution.DynamicFiltersCollector.INITIAL_DYNAMIC_FILTERS_VERSION;
import static io.trino.execution.SplitRunner.BlockedReason.OPERATOR;
import static io.trino.execution.TaskTestUtils.DYNAMIC_FILTER_SOURCE_ID;
import static io.trino.execution.TaskTestUtils.PLAN_FRAGMENT;
import static io.trino.execution.TaskTestUtils.PLAN_FRAGMENT_WITH_DYNAMIC_FILTER_SOURCE;
import static io.trino.execution.TaskTestUtils.SPLIT;
import static io.trino.execution.TaskTestUtils.SYMBOL;
import static io.trino.execution.TaskTestUtils.TABLE_SCAN_NODE_ID;
import static io.trino.execution.TaskTestUtils.createTestingPlanner;
import static io.trino.execution.buffer.CompressionCodec.NONE;
import static io.trino.execution.buffer.PagesSerdes.createExchangePagesSerdeFactory;
import static io.trino.execution.buffer.PipelinedOutputBuffers.BufferType.PARTITIONED;
import static io.trino.execution.buffer.TestingPagesSerdes.createTestingPagesSerdeFactory;
import static io.trino.execution.v2.TestV2LocalExecutionPlanner.BUFFER_ID;
import static io.trino.execution.v2.TestV2LocalExecutionPlanner.FIRST;
import static io.trino.execution.v2.TestV2LocalExecutionPlanner.SECOND;
import static io.trino.execution.v2.TestV2LocalExecutionPlanner.TEST_SESSION;
import static io.trino.execution.v2.TestV2LocalExecutionPlanner.aggregate;
import static io.trino.execution.v2.TestV2LocalExecutionPlanner.fragment;
import static io.trino.execution.v2.TestV2LocalExecutionPlanner.masked;
import static io.trino.execution.v2.TestV2LocalExecutionPlanner.outputBuffer;
import static io.trino.execution.v2.TestV2LocalExecutionPlanner.pageSourcePlanner;
import static io.trino.execution.v2.TestV2LocalExecutionPlanner.pageSourceProvider;
import static io.trino.execution.v2.TestV2LocalExecutionPlanner.pages;
import static io.trino.execution.v2.TestV2LocalExecutionPlanner.patternNode;
import static io.trino.execution.v2.TestV2LocalExecutionPlanner.prepared;
import static io.trino.execution.v2.TestV2LocalExecutionPlanner.projectedColocatedJoin;
import static io.trino.execution.v2.TestV2LocalExecutionPlanner.row;
import static io.trino.execution.v2.TestV2LocalExecutionPlanner.run;
import static io.trino.execution.v2.TestingHashAggregation.hashAggregation;
import static io.trino.execution.v2.TestingHashJoins.hashJoin;
import static io.trino.execution.v2.TestingHashJoins.probeFactory;
import static io.trino.execution.v2.TestingV2LocalExecutionPlanner.createTestingV2Planner;
import static io.trino.execution.v2.V2DriverHarness.v2TaskContext;
import static io.trino.execution.v2.V2LocalExecutionPlanner.prepare;
import static io.trino.execution.v2.memory.DynamicQueryBudget.BudgetMode.FAIL_AT_BUDGET;
import static io.trino.execution.v2.memory.DynamicQueryBudget.BudgetMode.SPILL_AT_BUDGET;
import static io.trino.execution.v2.memory.ReclaimPriority.ROUTINE;
import static io.trino.metadata.InternalBlockEncodingSerde.TESTING_BLOCK_ENCODING_SERDE;
import static io.trino.operator.ExchangeOperator.REMOTE_CATALOG_HANDLE;
import static io.trino.operator.OperatorAssertion.toMaterializedResult;
import static io.trino.spi.StandardErrorCode.EXCEEDED_LOCAL_MEMORY_LIMIT;
import static io.trino.spi.connector.SortOrder.ASC_NULLS_LAST;
import static io.trino.spi.connector.SortOrder.DESC_NULLS_FIRST;
import static io.trino.spi.function.OperatorType.ADD;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.BooleanType.BOOLEAN;
import static io.trino.spi.type.DecimalType.createDecimalType;
import static io.trino.spi.type.DoubleType.DOUBLE;
import static io.trino.spi.type.IntegerType.INTEGER;
import static io.trino.spi.type.SqlDecimal.decimal;
import static io.trino.spi.type.VarbinaryType.VARBINARY;
import static io.trino.spi.type.VarcharType.VARCHAR;
import static io.trino.sql.DynamicFilters.createDynamicFilterExpression;
import static io.trino.sql.ir.ComparisonOperator.EQUAL;
import static io.trino.sql.ir.ComparisonOperator.LESS_THAN;
import static io.trino.sql.ir.IrUtils.and;
import static io.trino.sql.ir.TestingIr.comparison;
import static io.trino.sql.planner.SystemPartitioningHandle.FIXED_HASH_DISTRIBUTION;
import static io.trino.sql.planner.SystemPartitioningHandle.SINGLE_DISTRIBUTION;
import static io.trino.sql.planner.SystemPartitioningHandle.SOURCE_DISTRIBUTION;
import static io.trino.sql.planner.TestingPlannerContext.PLANNER_CONTEXT;
import static io.trino.sql.planner.plan.AggregationNode.Step.FINAL;
import static io.trino.sql.planner.plan.AggregationNode.Step.PARTIAL;
import static io.trino.sql.planner.plan.AggregationNode.globalAggregation;
import static io.trino.sql.planner.plan.AggregationNode.groupingSets;
import static io.trino.sql.planner.plan.AggregationNode.singleGroupingSet;
import static io.trino.sql.planner.plan.ExchangeNode.Scope.LOCAL;
import static io.trino.sql.planner.plan.ExchangeNode.Type.GATHER;
import static io.trino.sql.planner.plan.ExchangeNode.Type.REPARTITION;
import static io.trino.sql.planner.plan.ExchangeNode.gatheringExchange;
import static io.trino.sql.planner.plan.ExchangeNode.mergingExchange;
import static io.trino.sql.planner.plan.ExchangeNode.partitionedExchange;
import static io.trino.sql.planner.plan.ExchangeNode.replicatedExchange;
import static io.trino.sql.planner.plan.ExchangeNode.roundRobinExchange;
import static io.trino.sql.planner.plan.FrameBoundType.CURRENT_ROW;
import static io.trino.sql.planner.plan.FrameBoundType.PRECEDING;
import static io.trino.sql.planner.plan.FrameBoundType.UNBOUNDED_FOLLOWING;
import static io.trino.sql.planner.plan.FrameBoundType.UNBOUNDED_PRECEDING;
import static io.trino.sql.planner.plan.FrameExclusion.NO_OTHERS;
import static io.trino.sql.planner.plan.FrameExclusion.TIES;
import static io.trino.sql.planner.plan.JoinType.FULL;
import static io.trino.sql.planner.plan.JoinType.INNER;
import static io.trino.sql.planner.plan.JoinType.LEFT;
import static io.trino.sql.planner.plan.RowsPerMatch.ALL_SHOW_EMPTY;
import static io.trino.sql.planner.plan.TopNRankingNode.RankingType.DENSE_RANK;
import static io.trino.sql.planner.plan.TopNRankingNode.RankingType.RANK;
import static io.trino.sql.planner.plan.TopNRankingNode.RankingType.ROW_NUMBER;
import static io.trino.sql.planner.plan.WindowFrameType.GROUPS;
import static io.trino.sql.planner.plan.WindowFrameType.RANGE;
import static io.trino.sql.planner.plan.WindowFrameType.ROWS;
import static io.trino.sql.planner.plan.WindowNode.Frame.DEFAULT_FRAME;
import static io.trino.testing.TestingHandles.TEST_CATALOG_HANDLE;
import static io.trino.testing.TestingHandles.TEST_TABLE_HANDLE;
import static io.trino.testing.TestingTaskContext.createTaskContext;
import static io.trino.testing.assertions.Assert.assertEqualsIgnoreOrder;
import static io.trino.testing.assertions.Assert.assertEventually;
import static io.trino.util.EmbedVersion.testingVersionEmbedder;
import static java.lang.Math.toIntExact;
import static java.util.concurrent.Executors.newFixedThreadPool;
import static java.util.concurrent.Executors.newScheduledThreadPool;
import static java.util.concurrent.Executors.newSingleThreadScheduledExecutor;
import static java.util.concurrent.TimeUnit.NANOSECONDS;
import static java.util.concurrent.TimeUnit.SECONDS;
import static java.util.function.Function.identity;
import static java.util.stream.IntStream.range;
import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.TestInstance.Lifecycle.PER_METHOD;

@TestInstance(PER_METHOD)
@Timeout(30)
final class TestLocalJoinScheduling
{
    private static final PlanNodeId BUILD = new PlanNodeId("build");
    private static final PlanNodeId JOIN = new PlanNodeId("join");
    private static final TableScanNode PROBE = (TableScanNode) PLAN_FRAGMENT.getRoot();
    private static final DynamicFilterId FILTER = new DynamicFilterId("keys");
    private static final Domain KEYS = Domain.multipleValues(BIGINT, ImmutableList.of(7L, 9L));
    private static final TypeOperators TYPE_OPERATORS = new TypeOperators();
    private static final NullSafeHashCompiler HASH_COMPILER = new NullSafeHashCompiler(TYPE_OPERATORS);
    private static final FlatHashStrategyCompiler HASH_STRATEGY_COMPILER = new FlatHashStrategyCompiler(TYPE_OPERATORS, HASH_COMPILER);
    private static final TestingFunctionResolution FUNCTIONS = new TestingFunctionResolution();
    private static final TestingAggregationFunction COUNT = FUNCTIONS.getAggregateFunction("count", ImmutableList.of());
    // Each probe split holds 1024 rows numbered across the splits, with key 16 * row. Each build
    // holds rows 0 to 65535 by key, a page at a time.
    private static final PlanNodeId PROBE_SCAN = new PlanNodeId("probe_scan");
    private static final int PROBE_SPLITS = 6;
    private static final int PROBE_ROWS = PROBE_SPLITS * 1024;
    private static final long BUILD_ROWS = 65_536;
    private static final Symbol PROBE_KEY = new Symbol(BIGINT, "probe_key");
    private static final Symbol PROBE_ROW = new Symbol(BIGINT, "probe_row");
    private static final Symbol BUILD_KEY = new Symbol(BIGINT, "build_key");
    private static final Symbol BUILD_ROW = new Symbol(BIGINT, "build_row");
    private static final Symbol UPPER_KEY = new Symbol(BIGINT, "upper_key");
    private static final Symbol UPPER_ROW = new Symbol(BIGINT, "upper_row");

    private final ScheduledExecutorService notifications = newSingleThreadScheduledExecutor();
    private final TaskStateMachine state = new TaskStateMachine(TaskId.valueOf("test_query.0.1.0"), notifications);
    private TaskContext task = v2TaskContext(notifications, notifications, TEST_SESSION, state);
    private final ThreadPerDriverTaskExecutor executor = new ThreadPerDriverTaskExecutor(noopTracer(), testingVersionEmbedder(), FairScheduler.newInstance(1), 1, 1, 1);
    private final PartitionedOutputBuffer buffer = new PartitionedOutputBuffer(
            0,
            new OutputBufferStateMachine(task.getTaskId(), notifications),
            PipelinedOutputBuffers.createInitial(PARTITIONED).withBuffer(new OutputBufferId(0), 0).withNoMoreBufferIds(),
            DataSize.of(1, MEGABYTE),
            Lazy.from(() -> task.aggregateUserMemoryContext().newLocalMemoryContext("output")),
            notifications);
    private final AtomicInteger buildOpens = new AtomicInteger();
    private final AtomicInteger buildAtDelay = new AtomicInteger();
    private final CompletableFuture<Void> firstSplit = new CompletableFuture<>();
    private final CompletableFuture<Void> lastSplit = new CompletableFuture<>();
    private final SettableFuture<Void> releaseBuild = SettableFuture.create();
    private final AtomicInteger probeOpens = new AtomicInteger();
    private final List<Long> results = new CopyOnWriteArrayList<>();

    private ListenableFuture<Void> buildReady;

    private record StartedJoin(SqlTaskExecution execution, PipelinePlan writer, PipelinePlan probe) {}

    // Build and probe are split pipelines. Only the gather reader has task lifetime.
    private StartedJoin startJoin(boolean shortCircuit)
    {
        if (!shortCircuit) {
            task = v2TaskContext(notifications, notifications, Session.builder(TEST_SESSION).setSystemProperty(JOIN_SHORT_CIRCUIT_ENABLED, "false").build(), state);
        }
        executor.start();
        var hash = new NullSafeHashCompiler(PLANNER_CONTEXT.getTypeOperators());
        var gather = new LocalExchange(
                new PartitionFunctionProvider(hash, CatalogServiceProvider.fail()),
                task.getSession(),
                1,
                SINGLE_DISTRIBUTION,
                OptionalInt.empty(),
                ImmutableList.of(),
                ImmutableList.of(),
                DataSize.of(1, MEGABYTE),
                task.aggregateUserMemoryContext(),
                hash,
                DataSize.of(32, MEGABYTE),
                () -> task.getMemoryReservation().toBytes());
        var collector = JoinDomainCollector.create(
                task,
                new DynamicFilterConfig(),
                PLANNER_CONTEXT.getTypeOperators(),
                ImmutableMap.of(FILTER, 0),
                ImmutableList.of(BIGINT),
                ImmutableSet.of(FILTER),
                false,
                true);
        var join = hashJoin(new FlatHashStrategyCompiler(PLANNER_CONTEXT.getTypeOperators(), hash), 1, ImmutableList.of(BIGINT), 0, ImmutableList.of(), collector);
        buildReady = join.localBuildReady();
        var writer = buildWriter(gather);
        var reader = buildReader(gather, join);
        var probe = probePipeline(join);
        var execution = new SqlTaskExecution(
                state,
                task,
                Span.getInvalid(),
                buffer,
                ImmutableList.of(writer, reader, probe),
                ImmutableList.of(BUILD, PROBE.getId()),
                executor,
                noopTracer(),
                notifications);
        execution.start();
        return new StartedJoin(execution, writer, probe);
    }

    private void parkProbe()
    {
        var join = startJoin(true);
        var execution = join.execution();
        // A probe delivered first must stay staged even across a gap with no build leaves.
        execution.addSplitAssignments(ImmutableList.of(new SplitAssignment(PROBE.getId(), ImmutableSet.of(SPLIT), true)));
        assertThat(execution.getNoMoreSplits()).isEmpty();
        execution.addSplitAssignments(ImmutableList.of(buildSplit(1, false)));
        assertEventually(() -> {
            assertThat(buildOpens).hasValue(1);
            assertThat(executor.getTotalPendingLeafSplits()).isZero();
            assertThat(executor.getTotalRunningLeafSplits()).isZero();
        });
        assertThat(join.writer().isNoMoreDrivers()).isFalse();

        // Both sources are sealed. The last build scan still owns the only leaf admission.
        execution.addSplitAssignments(ImmutableList.of(buildSplit(2, true)));
        assertThat(execution.getNoMoreSplits()).containsExactlyInAnyOrder(BUILD, PROBE.getId());
        assertEventually(() -> {
            assertThat(buildOpens).hasValue(2);
            assertThat(executor.getInFlightLeafSplits()).isOne();
            assertThat(executor.getTotalRunningLeafSplits()).isOne();
            assertThat(executor.getTotalPendingLeafSplits()).isOne();
        });
        assertThat(join.probe().isNoMoreDrivers()).isFalse();
        lastSplit.complete(null);

        // The probe is bound and parked on the build. The reader can take the only runnable slot.
        assertEventually(() -> {
            assertThat(join.probe().isNoMoreDrivers()).isTrue();
            assertThat(executor.getTotalRunningLeafSplits()).isOne();
            assertThat(executor.getBlockedSplits()).isEqualTo(2);
            assertThat(executor.getInFlightLeafSplits()).isZero();
            assertThat(executor.getConcurrencyControlAvailableSlots()).isOne();
        });
        assertThat(buildReady.isDone()).isFalse();
        assertThat(probeOpens).hasValue(0);
        assertThat(task.getMemoryReservation().toBytes()).isPositive();
    }

    @AfterEach
    void tearDown()
    {
        state.cancel();
        buffer.destroy();
        executor.stop();
        notifications.shutdownNow();
    }

    @Test
    void testBuildCompletesWithProbeParked()
    {
        parkProbe();
        releaseBuild.set(null);
        assertEventually(() -> assertThat(state.getState()).isEqualTo(TaskState.FLUSHING));
        buffer.destroy();
        assertTerminated(TaskState.FINISHED);
        assertThat(probeOpens).hasValue(1);
        assertThat(results).containsExactly(7L, 9L);
        assertThat(task.getCurrentDynamicFilterDomains().getDynamicFilterDomains()).containsEntry(FILTER, KEYS);
    }

    @Test
    void testCancelWhileProbeParked()
    {
        parkProbe();
        state.cancel();
        assertTerminated(TaskState.CANCELED);
        assertThat(releaseBuild.set(null)).isTrue();
        assertTerminated(TaskState.CANCELED);
        assertThat(probeOpens).hasValue(0);
    }

    @Test
    void testBuildFailureWhileProbeParked()
    {
        parkProbe();
        var failure = new IllegalStateException("build failed");
        releaseBuild.setException(failure);
        assertTerminated(TaskState.FAILED);
        assertThat(state.getFailureCauses().peek()).isSameAs(failure);
        assertThat(probeOpens).hasValue(0);
    }

    // A join that may spill lends its table only when asked. As in stock, a probe scan that waits for
    // the join's dynamic filter opens its reader only once the table is lent, staged or not.
    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void testGatedProbeOpensOnceTableIsLent(boolean staged, @TempDir Path spillPath)
            throws Exception
    {
        var session = Session.builder(TEST_SESSION)
                .setSystemProperty(TASK_CONCURRENCY, "4")
                .setSystemProperty(SPILL_ENABLED, "true")
                .setSystemProperty(COLUMNAR_FILTER_EVALUATION_ENABLED, "false")
                .build();
        var colocated = projectedColocatedJoin(false);
        PlanNode join = colocated.getRoot();
        PlanNode gather = join.getSources().get(1);
        PlanNode build = staged ? partitionedExchange(new PlanNodeId("hash"), LOCAL, getOnlyElement(gather.getSources()), ImmutableList.of(FIRST)) : gather;
        var fragment = fragment(join.replaceChildren(ImmutableList.of(join.getSources().getFirst(), build)), colocated.getPartitioning(), colocated.getPartitionedSources());
        var task = new AtomicReference<TaskContext>();
        var lentAtOpen = new AtomicLong(-1);
        PageSourceFactory sources = (columns, _, memory) -> {
            if (columns.size() == 2) {
                return new FixedPageSource(ImmutableList.of(new Page(createLongsBlock(7, 9, 11), createLongsBlock(70, 90, 110))), memory);
            }
            lentAtOpen.set(task.get().getTaskStats().pipelines().stream()
                    .flatMap(pipeline -> pipeline.getOperatorSummaries().stream())
                    .filter(operator -> operator.getOperatorType().equals(staged ? "HashBuildFinalizer" : "HashBuilderSink"))
                    .mapToLong(OperatorStats::getOutputPositions)
                    .sum());
            return new FixedPageSource(ImmutableList.of(new Page(createLongsBlock(7, 7, 11, 9, 9), createStringsBlock("R", "N", "R", null, "R"), createLongsBlock(1, 2, 3, 4, 5))), memory);
        };
        var storage = new LocalSpillStorage(newDirectExecutorService(), TESTING_BLOCK_ENCODING_SERDE, new SpillerStats(), ImmutableList.of(spillPath), 1.0, NONE, false);
        var buildSource = colocated.getPartitionedSources().getFirst();
        List<Page> output = runScheduledHashReaders(
                fragment,
                createTestingV2Planner(pageSourceProvider(sources), new TaskManagerConfig(), storage),
                (state, executor) -> {
                    var query = new QueryContext(new QueryId("test_query"), DataSize.of(64, MEGABYTE), new MemoryPool(DataSize.of(64, MEGABYTE)), new TestingGcMonitor(), directExecutor(), DriverYieldScanner.NOOP, executor, DataSize.of(1, GIGABYTE), new SpillSpaceTracker(DataSize.of(1, GIGABYTE)), new MaintenanceHeadroom(DataSize.of(2, MEGABYTE).toBytes()));
                    task.set(query.addV2TaskContext(state, ImmutableMap.of(), session, () -> {}, true, true, SPILL_AT_BUDGET));
                    return task.get();
                },
                ImmutableList.of(
                        new SplitAssignment(buildSource, ImmutableSet.of(new ScheduledSplit(1, buildSource, SPLIT.split())), true),
                        new SplitAssignment(TABLE_SCAN_NODE_ID, ImmutableSet.of(SPLIT), true)),
                null,
                _ -> {});

        // Both build rows below the static bound were lent before the probe opened
        assertThat(lentAtOpen).hasValue(2);
        assertEqualsIgnoreOrder(
                output.stream().flatMap(page -> range(0, page.getPositionCount()).mapToObj(position -> List.of(BIGINT.getLong(page.getBlock(0), position), BIGINT.getLong(page.getBlock(1), position)))).toList(),
                List.of(List.of(1L, 70L), List.of(5L, 90L)));
    }

    // A probe given only the placeholder empty split reads nothing, so it finishes while its build
    // waits. Short circuit then stops the build early. Without it, the build runs to completion.
    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void testProbeWithoutSplits(boolean shortCircuit)
    {
        var execution = startJoin(shortCircuit).execution();
        var empty = new Split(TEST_CATALOG_HANDLE, new EmptySplit(TEST_CATALOG_HANDLE));
        execution.addSplitAssignments(ImmutableList.of(buildSplit(1, true), new SplitAssignment(PROBE.getId(), ImmutableSet.of(new ScheduledSplit(0, PROBE.getId(), empty)), true)));
        if (!shortCircuit) {
            // Release the build once the probe split has left the only leaf slot
            assertEventually(() -> {
                assertThat(executor.getTotalPendingLeafSplits()).isZero();
                assertThat(executor.getInFlightLeafSplits()).isZero();
            });
            releaseBuild.set(null);
        }
        assertEventually(() -> assertThat(state.getState()).isEqualTo(TaskState.FLUSHING));
        buffer.destroy();
        assertTerminated(TaskState.FINISHED);
        assertThat(buildReady.isCancelled()).isEqualTo(shortCircuit);
        assertThat(task.getCurrentDynamicFilterDomains().getDynamicFilterDomains()).containsExactlyEntriesOf(ImmutableMap.of(FILTER, shortCircuit ? Domain.none(BIGINT) : Domain.singleValue(BIGINT, 7L)));
        assertThat(probeOpens).hasValue(0);
        assertThat(results).isEmpty();
    }

    @Test
    void testScanDriverKeepsPageChurnOutOfThePool()
    {
        // A scan driver that reads equal pages into a sink that never blocks reserves pool memory
        // once, for its page source and a band of headroom that covers its pages, and once more if
        // it yields its quantum.
        executor.start();
        var pages = range(0, 100).mapToObj(_ -> new Page(createLongsBlock(7, 8, 9))).toList();
        var source = scan(PROBE.getId(), DynamicFilter.EMPTY, immediateVoidFuture(), (_, _, _, _, _, _, memory) -> new FixedPageSource(pages, memory));
        var sink = new EndpointFactory<Sink>(1, PROBE.getId(), "Rows", _ -> batch -> {
            for (int position = 0; position < batch.positionCount(); position++) {
                results.add(BIGINT.getLong(batch.block(0), position));
            }
            return true;
        });
        var plan = new PipelinePlan.Builder().build(0, true, true, Optional.of(PROBE.getId()), source, sink, OptionalInt.empty());
        // A V2 task gets its per-node cap, and so the driver's band, from the query budget
        var query = new QueryContext(new QueryId("test_query"), DataSize.of(256, MEGABYTE), task.getQueryContext().getMemoryPool(), new TestingGcMonitor(), directExecutor(), DriverYieldScanner.NOOP, notifications, DataSize.of(1, GIGABYTE), new SpillSpaceTracker(DataSize.of(1, GIGABYTE)));
        TaskContext v2Task = query.addV2TaskContext(state, ImmutableMap.of(), TEST_SESSION, () -> {}, true, true, FAIL_AT_BUDGET);
        AtomicInteger reservations = new AtomicInteger();
        try (MemoryPressureFixture pool = MemoryPressureFixture.on(v2Task)) {
            // Contexts that close report zero-byte reservations. Count only those that grow the task.
            pool.onReserve(current -> {
                if (current.getTaskMemoryReservations().getOrDefault(v2Task.getTaskId(), 0L) > v2Task.getMemoryReservation().toBytes()) {
                    reservations.incrementAndGet();
                }
            });
            var execution = new SqlTaskExecution(state, v2Task, Span.getInvalid(), buffer, ImmutableList.of(plan), ImmutableList.of(PROBE.getId()), executor, noopTracer(), notifications);
            execution.start();
            execution.addSplitAssignments(ImmutableList.of(new SplitAssignment(PROBE.getId(), ImmutableSet.of(SPLIT), true)));
            assertEventually(() -> assertThat(state.getState()).isEqualTo(TaskState.FLUSHING));
            buffer.destroy();
            assertTerminated(TaskState.FINISHED);
            pool.assertReleased();
        }
        assertThat(results).hasSize(300);
        assertThat(reservations.get()).isBetween(1, 2);
    }

    // Covers the tpch/q18 stage-3 shape (PARTIAL -> LOCAL HASH -> FINAL -> HAVING Filter -> HashBuilderSink)
    // on ThreadPerDriverTaskExecutor (the sole executor V2 runs on) with leaf concurrency 1 and 1 scheduler
    // slot, even when every probe split arrives before any build split or build no-more-splits and the
    // parked probe keeps the task's only leaf slot.
    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void testAggregatedBuildProbeArrivesFirstCompletes(boolean staged)
    {
        startAggregatedBuild(staged, false, KEYS);
        releaseBuild.set(null);
        assertEventually(() -> assertThat(state.getState()).isEqualTo(TaskState.FLUSHING));
        buffer.destroy();
        assertTerminated(TaskState.FINISHED);
        assertThat(probeOpens).hasValue(2);
        assertThat(results).containsExactlyInAnyOrder(7L, 9L, 7L, 9L);
        assertThat(task.getCurrentDynamicFilterDomains().getDynamicFilterDomains()).containsEntry(FILTER, KEYS);
    }

    @Test
    void testAggregatedBuildZeroBuildSplits()
    {
        startAggregatedBuild(false, true, Domain.none(BIGINT));
        assertEventually(() -> assertThat(state.getState()).isEqualTo(TaskState.FLUSHING));
        buffer.destroy();
        assertTerminated(TaskState.FINISHED);
        assertThat(buildOpens).hasValue(0);
        // Empty INNER build prunes both probe splits before opening the probe page source.
        assertThat(probeOpens).hasValue(0);
        assertThat(results).isEmpty();
        assertThat(task.getCurrentDynamicFilterDomains().getDynamicFilterDomains()).containsEntry(FILTER, Domain.none(BIGINT));
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void testAggregatedBuildCancelWhileProbeParked(boolean staged)
    {
        startAggregatedBuild(staged, false, KEYS);
        state.cancel();
        assertTerminated(TaskState.CANCELED);
        releaseBuild.set(null);
        assertTerminated(TaskState.CANCELED);
        assertThat(probeOpens).hasValue(0);
    }

    // With task retries, a join's build fragment collects the filters of its own rows before its
    // remote exchange. The coordinator keeps the first report of each task partition, so a task
    // reports once over all of its input, and never from an attempt that ends early.
    @ParameterizedTest
    @CsvSource({
            // The union of the rows of every driver
            "2, FINISHED",
            // No driver read a row, so the filter matches none
            "0, FINISHED",
            // A driver finished its split, but the task failed before its last split
            "1, FAILED",
    })
    void testDynamicFilterSource(int splits, TaskState end)
    {
        executor.start();
        var opens = new AtomicInteger();
        var planner = pageSourcePlanner((_, _, memory) -> new FixedPageSource(ImmutableList.of(new Page(createLongsBlock(opens.incrementAndGet() == 1 ? 7 : 9))), memory));
        var plan = planner.bind(task, prepared(task, PLAN_FRAGMENT_WITH_DYNAMIC_FILTER_SOURCE), buffer);
        var execution = new SqlTaskExecution(state, task, Span.getInvalid(), buffer, plan.pipelines(), plan.partitionedSourceOrder(), executor, noopTracer(), notifications);
        execution.start();
        var assigned = range(0, splits).mapToObj(split -> new ScheduledSplit(split, TABLE_SCAN_NODE_ID, SPLIT.split())).collect(toImmutableSet());
        execution.addSplitAssignments(ImmutableList.of(new SplitAssignment(TABLE_SCAN_NODE_ID, assigned, end == TaskState.FINISHED)));
        if (end == TaskState.FAILED) {
            assertEventually(() -> assertThat(task.getTaskStats().completedDrivers()).isOne());
            state.failed(new IllegalStateException("attempt failed"));
        }
        else {
            assertEventually(() -> assertThat(state.getState()).isEqualTo(TaskState.FLUSHING));
            buffer.destroy();
        }
        assertEventually(() -> assertThat(state.getState()).isEqualTo(end));

        var published = task.getCurrentDynamicFilterDomains();
        if (end == TaskState.FAILED) {
            assertThat(published.getVersion()).isEqualTo(INITIAL_DYNAMIC_FILTERS_VERSION);
            assertThat(published.getDynamicFilterDomains()).isEmpty();
        }
        else {
            assertThat(published.getVersion()).isEqualTo(INITIAL_DYNAMIC_FILTERS_VERSION + 1);
            assertThat(published.getDynamicFilterDomains()).containsExactlyEntriesOf(ImmutableMap.of(DYNAMIC_FILTER_SOURCE_ID, splits == 0 ? Domain.none(BIGINT) : KEYS));
        }
    }

    // A staged build's producers close unfinished, which wakes the parked finalizers
    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void testAggregatedBuildFailureSurfacesOnTask(boolean staged)
    {
        startAggregatedBuild(staged, false, KEYS);
        var failure = new IllegalStateException("aggregated build failed");
        releaseBuild.setException(failure);
        assertTerminated(TaskState.FAILED);
        assertThat(state.getFailureCauses().peek()).isSameAs(failure);
        assertThat(probeOpens).hasValue(0);
    }

    // A scan stages the build itself, one producer per split. With no split, the empty build
    // publishes an empty filter. A split that arrives after the others finished still stages
    // its rows before the finalizers build.
    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void testScanFedStagedBuild(boolean zeroBuildSplits)
    {
        executor.start();
        int buildPartitions = 2;
        var collector = JoinDomainCollector.create(
                task,
                new DynamicFilterConfig(),
                PLANNER_CONTEXT.getTypeOperators(),
                ImmutableMap.of(FILTER, 0),
                ImmutableList.of(BIGINT),
                ImmutableSet.of(FILTER),
                false,
                false);
        var join = hashJoin(HASH_STRATEGY_COMPILER, buildPartitions, ImmutableList.of(BIGINT), 0, ImmutableList.of(), collector);
        buildReady = join.localBuildReady();
        var buildScan = scan(BUILD, DynamicFilter.EMPTY, immediateVoidFuture(), (_, _, _, _, _, _, memory) ->
                new FixedPageSource(ImmutableList.of(new Page(createLongsBlock(buildOpens.incrementAndGet() == 1 ? 7 : 9))), memory));
        var staging = getOnlyElement(join.stagingFactories(JOIN, ImmutableList.of(new StagingProducer(1, ImmutableList.of(0), OptionalInt.empty())), task.aggregateUserMemoryContext()));
        var producers = new PipelinePlan.Builder().build(0, true, false, Optional.of(BUILD), buildScan, staging, OptionalInt.empty());
        var finalizers = new PipelinePlan.Builder().build(1, false, false, Optional.empty(), join.finalizerSourceFactory(0, JOIN), join.finalizerFactory(1, JOIN), OptionalInt.of(buildPartitions));
        var execution = new SqlTaskExecution(
                state,
                task,
                Span.getInvalid(),
                buffer,
                ImmutableList.of(producers, finalizers, probePipeline(join)),
                ImmutableList.of(BUILD, PROBE.getId()),
                executor,
                noopTracer(),
                notifications);
        execution.start();

        if (zeroBuildSplits) {
            execution.addSplitAssignments(ImmutableList.of(new SplitAssignment(BUILD, ImmutableSet.of(), true)));
        }
        else {
            execution.addSplitAssignments(ImmutableList.of(buildSplit(1, false)));
            assertEventually(() -> {
                assertThat(buildOpens).hasValue(1);
                assertThat(executor.getTotalRunningLeafSplits()).isZero();
            });
            assertThat(buildReady.isDone()).isFalse();
            execution.addSplitAssignments(ImmutableList.of(buildSplit(2, true)));
        }
        execution.addSplitAssignments(ImmutableList.of(new SplitAssignment(PROBE.getId(), ImmutableSet.of(SPLIT), true)));
        assertEventually(() -> assertThat(state.getState()).isEqualTo(TaskState.FLUSHING));
        buffer.destroy();
        assertTerminated(TaskState.FINISHED);
        // An empty INNER build prunes the probe split before its page source opens
        assertThat(probeOpens).hasValue(zeroBuildSplits ? 0 : 1);
        assertThat(results).containsExactlyElementsOf(zeroBuildSplits ? List.of() : List.of(7L, 9L));
        assertThat(task.getCurrentDynamicFilterDomains().getDynamicFilterDomains()).containsEntry(FILTER, zeroBuildSplits ? Domain.none(BIGINT) : KEYS);
    }

    private void startAggregatedBuild(boolean staged, boolean zeroBuildSplits, Domain expectedDomain)
    {
        executor.start();
        int buildPartitions = 2;
        var exchange = new LocalExchange(
                new PartitionFunctionProvider(HASH_COMPILER, CatalogServiceProvider.fail()),
                task.getSession(),
                buildPartitions,
                FIXED_HASH_DISTRIBUTION,
                OptionalInt.empty(),
                ImmutableList.of(0),
                ImmutableList.of(BIGINT),
                DataSize.of(1, MEGABYTE),
                task.aggregateUserMemoryContext(),
                HASH_COMPILER,
                DataSize.of(32, MEGABYTE),
                () -> task.getMemoryReservation().toBytes());
        var collector = JoinDomainCollector.create(
                task,
                new DynamicFilterConfig(),
                PLANNER_CONTEXT.getTypeOperators(),
                ImmutableMap.of(FILTER, 0),
                ImmutableList.of(BIGINT),
                ImmutableSet.of(FILTER),
                false,
                buildPartitions == 1);
        var join = hashJoin(HASH_STRATEGY_COMPILER, buildPartitions, ImmutableList.of(BIGINT), 0, ImmutableList.of(), collector);
        buildReady = join.localBuildReady();

        // Pipeline 0 (leaf): build scan -> PARTIAL count() grouped on key -> LOCAL REPARTITION HASH
        var buildScan = scan(BUILD, DynamicFilter.EMPTY, immediateVoidFuture(), (_, _, _, _, _, _, memory) -> {
            int split = buildOpens.incrementAndGet();
            Page data = split == 1
                    ? new Page(createLongsBlock(7, 7, 9))
                    : new Page(createLongsBlock(9, 11));
            return new FixedPageSource(ImmutableList.of(data), memory)
            {
                @Override
                public CompletableFuture<?> isBlocked()
                {
                    return split == 1 ? firstSplit : lastSplit;
                }
            };
        });
        var partialAgg = hashAggregation(
                1,
                new PlanNodeId("partial"),
                ImmutableList.of(BIGINT),
                ImmutableList.of(0),
                PARTIAL,
                ImmutableList.of(COUNT.createAggregatorFactory(PARTIAL, ImmutableList.of(), OptionalInt.empty())),
                16,
                DataSize.of(16, MEGABYTE),
                HASH_STRATEGY_COMPILER);
        var writerBuilder = new PipelinePlan.Builder();
        writerBuilder.add(partialAgg);
        var writer = writerBuilder.build(0, true, false, Optional.of(BUILD), buildScan, LocalExchangeEndpoints.sink(2, JOIN, exchange, identity()), OptionalInt.empty());

        // Pipeline 1 (task-lifecycle intermediate, 2 drivers): LOCAL HASH -> FINAL count() -> HAVING count >= 2 -> delay -> HashBuilderSink
        var finalAgg = hashAggregation(
                1,
                new PlanNodeId("final"),
                ImmutableList.of(BIGINT),
                ImmutableList.of(0),
                FINAL,
                ImmutableList.of(COUNT.createAggregatorFactory(FINAL, ImmutableList.of(1), OptionalInt.empty())),
                16,
                DataSize.of(16, MEGABYTE),
                HASH_STRATEGY_COMPILER);
        var havingAndDelay = new OperatorFactory(2, JOIN, "HavingAndDelayBuild", context -> (batch, output) -> {
            buildAtDelay.incrementAndGet();
            context.await(releaseBuild, OPERATOR);
            PageBuilder filtered = new PageBuilder(ImmutableList.of(BIGINT));
            for (int i = 0; i < batch.positionCount(); i++) {
                if (BIGINT.getLong(batch.block(1), i) >= 2L) {
                    filtered.declarePosition();
                    BIGINT.writeLong(filtered.getBlockBuilder(0), BIGINT.getLong(batch.block(0), i));
                }
            }
            if (!filtered.isEmpty()) {
                return output.emitPage(filtered.build());
            }
            return true;
        });
        var readerBuilder = new PipelinePlan.Builder();
        readerBuilder.add(finalAgg);
        readerBuilder.add(havingAndDelay);
        var buildSink = staged ? getOnlyElement(join.stagingFactories(JOIN, ImmutableList.of(new StagingProducer(3, ImmutableList.of(0), OptionalInt.of(buildPartitions))), task.aggregateUserMemoryContext())) : join.buildFactory(3, JOIN);
        var reader = readerBuilder.build(1, false, false, Optional.empty(), LocalExchangeEndpoints.source(0, JOIN, exchange), buildSink, OptionalInt.of(buildPartitions));
        List<PipelinePlan> pipelines = new ArrayList<>(List.of(writer, reader));
        if (staged) {
            // Pipeline 3 (task-lifecycle, 2 drivers): each finalizer parks until both producers finish
            pipelines.add(new PipelinePlan.Builder().build(3, false, false, Optional.empty(), join.finalizerSourceFactory(0, JOIN), join.finalizerFactory(1, JOIN), OptionalInt.of(buildPartitions)));
        }

        // Pipeline 2 (leaf): probe scan awaiting localBuildReady() -> HashJoinOperator -> Results
        var filter = ScanDynamicFilters.create(task, PROBE, ImmutableList.of(new Descriptor(FILTER, SYMBOL.toSymbolReference())), PLANNER_CONTEXT);
        PageSourceProvider probeProvider = (_, _, _, _, _, dynamicFilter, memory) -> {
            probeOpens.incrementAndGet();
            assertThat(buildReady.isDone()).isTrue();
            assertThat(dynamicFilter.getCurrentPredicate()).isEqualTo(TupleDomain.withColumnDomains(ImmutableMap.of(PROBE.getAssignments().get(SYMBOL), expectedDomain)));
            return new FixedPageSource(ImmutableList.of(new Page(createLongsBlock(7, 8, 9, 11))), memory);
        };
        var probeSource = scan(PROBE.getId(), filter, buildReady, probeProvider);
        var outputSink = new EndpointFactory<Sink>(2, JOIN, "Results", _ -> batch -> {
            for (int position = 0; position < batch.positionCount(); position++) {
                results.add(BIGINT.getLong(batch.block(0), position));
            }
            return true;
        });
        var probeBuilder = new PipelinePlan.Builder();
        probeBuilder.addProbe(probeFactory(join, 1, JOIN, 0, ImmutableList.of(0)), join::noMoreProbes);
        var probe = probeBuilder.build(2, true, true, Optional.of(PROBE.getId()), probeSource, outputSink, OptionalInt.empty());
        pipelines.add(probe);

        var execution = new SqlTaskExecution(
                state,
                task,
                Span.getInvalid(),
                buffer,
                pipelines,
                ImmutableList.of(BUILD, PROBE.getId()),
                executor,
                noopTracer(),
                notifications);
        execution.start();

        // Deliver every probe split and probe no-more-splits BEFORE any build split or build no-more-splits.
        execution.addSplitAssignments(ImmutableList.of(new SplitAssignment(
                PROBE.getId(),
                ImmutableSet.of(
                        new ScheduledSplit(1, PROBE.getId(), SPLIT.split()),
                        new ScheduledSplit(2, PROBE.getId(), SPLIT.split())),
                true)));
        assertThat(execution.getNoMoreSplits()).isEmpty();
        assertThat(probeOpens).hasValue(0);

        if (zeroBuildSplits) {
            execution.addSplitAssignments(ImmutableList.of(new SplitAssignment(BUILD, ImmutableSet.of(), true)));
            assertThat(execution.getNoMoreSplits()).containsExactlyInAnyOrder(BUILD, PROBE.getId());
            return;
        }

        // First build split takes the only leaf slot and blocks while build is still open.
        execution.addSplitAssignments(ImmutableList.of(buildSplit(1, false)));
        assertEventually(() -> {
            assertThat(buildOpens).hasValue(1);
            assertThat(executor.getTotalRunningLeafSplits()).isOne();
            assertThat(executor.getTotalPendingLeafSplits()).isZero();
        });
        assertThat(probeOpens).hasValue(0);
        assertThat(writer.isNoMoreDrivers()).isFalse();

        // Deliver the last build split with no-more-splits while split 1 still holds the leaf slot,
        // leaving TaskEntry.pending holding build split 2 strictly ahead of both probe splits.
        execution.addSplitAssignments(ImmutableList.of(buildSplit(2, true)));
        assertThat(execution.getNoMoreSplits()).containsExactlyInAnyOrder(BUILD, PROBE.getId());
        assertThat(buildOpens).hasValue(1);
        assertThat(probeOpens).hasValue(0);
        assertThat(executor.getTotalRunningLeafSplits()).isOne();
        assertThat(executor.getTotalPendingLeafSplits()).isEqualTo(3);

        // Releasing split 1 relies on FIFO leaf admission: build split 2 must take the freed slot
        // ahead of both queued probe splits (newest-first admission would park a probe and deadlock).
        firstSplit.complete(null);
        assertEventually(() -> {
            assertThat(buildOpens).hasValue(2);
            assertThat(executor.getTotalRunningLeafSplits()).isOne();
            assertThat(executor.getTotalPendingLeafSplits()).isEqualTo(2);
        });
        assertThat(probeOpens).hasValue(0);
        assertThat(probe.isNoMoreDrivers()).isFalse();

        // Completing the last build leaf split finishes PARTIAL, closes LocalExchange so FINAL flushes into
        // HavingAndDelayBuild, and admits probe split 1 which parks on buildReady while holding the single
        // leaf slot (probe split 2 stays pending behind it).
        lastSplit.complete(null);
        assertEventually(() -> {
            assertThat(buildAtDelay.get()).isPositive();
            assertThat(executor.getTotalRunningLeafSplits()).isOne();
            assertThat(executor.getTotalPendingLeafSplits()).isOne();
            assertThat(executor.getInFlightLeafSplits()).isZero();
            assertThat(executor.getConcurrencyControlAvailableSlots()).isOne();
        });
        assertThat(buildReady.isDone()).isFalse();
        assertThat(probeOpens).hasValue(0);
    }

    private void assertTerminated(TaskState expected)
    {
        assertEventually(() -> {
            assertThat(state.getState().isDone()).isTrue();
            assertThat(executor.getTasks()).isZero();
            assertThat(executor.getBlockedSplits()).isZero();
            assertThat(executor.getInFlightLeafSplits()).isZero();
            assertThat(executor.getConcurrencyControlAvailableSlots()).isOne();
            assertThat(task.getQueryContext().getMemoryPool().getReservedBytes()).isZero();
            assertThat(task.getQueryContext().getMemoryPool().getReservedRevocableBytes()).isZero();
        });
        assertThat(state.getState()).isEqualTo(expected);
        if (expected != TaskState.FINISHED) {
            assertThat(buildReady.isCancelled()).isTrue();
            assertThat(task.getCurrentDynamicFilterDomains().getDynamicFilterDomains()).isEmpty();
        }
    }

    private PipelinePlan buildWriter(LocalExchange gather)
    {
        var buildScan = scan(BUILD, DynamicFilter.EMPTY, immediateVoidFuture(), (_, _, _, _, _, _, memory) -> {
            int split = buildOpens.incrementAndGet();
            return new FixedPageSource(ImmutableList.of(new Page(createLongsBlock(split == 1 ? 7 : 9))), memory)
            {
                @Override
                public CompletableFuture<?> isBlocked()
                {
                    return split == 2 ? lastSplit : super.isBlocked();
                }
            };
        });
        var sink = LocalExchangeEndpoints.sink(1, JOIN, gather, identity());
        return new PipelinePlan.Builder().build(0, true, false, Optional.of(BUILD), buildScan, sink, OptionalInt.empty());
    }

    private PipelinePlan buildReader(LocalExchange gather, HashJoin join)
    {
        // Pause after taking a page from the exchange so the probe must wait for the build.
        var source = LocalExchangeEndpoints.source(0, JOIN, gather);
        var builder = new PipelinePlan.Builder();
        builder.add(new OperatorFactory(1, JOIN, "DelayBuild", context -> (page, output) -> {
            context.await(releaseBuild, OPERATOR);
            return output.emit(page);
        }));
        return builder.build(1, false, false, Optional.empty(), source, join.buildFactory(2, JOIN), OptionalInt.of(1));
    }

    private PipelinePlan probePipeline(HashJoin join)
    {
        var filter = ScanDynamicFilters.create(task, PROBE, ImmutableList.of(new Descriptor(FILTER, SYMBOL.toSymbolReference())), PLANNER_CONTEXT);
        PageSourceProvider provider = (_, _, _, _, _, dynamicFilter, memory) -> {
            probeOpens.incrementAndGet();
            assertThat(buildReady.isDone()).isTrue();
            assertThat(dynamicFilter.getCurrentPredicate()).isEqualTo(TupleDomain.withColumnDomains(ImmutableMap.of(PROBE.getAssignments().get(SYMBOL), KEYS)));
            return new FixedPageSource(ImmutableList.of(new Page(createLongsBlock(7, 8, 9))), memory);
        };
        var source = scan(PROBE.getId(), filter, buildReady, provider);
        var output = new EndpointFactory<Sink>(2, JOIN, "Results", _ -> batch -> {
            for (int position = 0; position < batch.positionCount(); position++) {
                results.add(BIGINT.getLong(batch.block(0), position));
            }
            return true;
        });
        var probe = new PipelinePlan.Builder();
        probe.addProbe(probeFactory(join, 1, JOIN, 0, ImmutableList.of(0)), join::noMoreProbes);
        return probe.build(2, true, true, Optional.of(PROBE.getId()), source, output, OptionalInt.empty());
    }

    private EndpointFactory<Source> scan(PlanNodeId id, DynamicFilter filter, ListenableFuture<Void> ready, PageSourceProvider provider)
    {
        return TableScanBatchSource.createOperatorFactory(
                0,
                id,
                (_, _) -> provider,
                PROBE.getTable(),
                Optional.empty(),
                ImmutableList.copyOf(PROBE.getAssignments().values()),
                ImmutableList.of(BIGINT),
                filter,
                task.aggregateUserMemoryContext(),
                ready);
    }

    private static SplitAssignment buildSplit(int sequence, boolean last)
    {
        return new SplitAssignment(BUILD, ImmutableSet.of(new ScheduledSplit(sequence, BUILD, SPLIT.split())), last);
    }

    @Test
    void testGroupedPartialAndFinal()
            throws Exception
    {
        Symbol key = new Symbol(BIGINT, "key");
        Symbol count = new Symbol(BIGINT, "count");
        Symbol sumFirst = new Symbol(BIGINT, "sum_first");
        Symbol sumSecond = new Symbol(BIGINT, "sum_second");
        ValuesNode values = new ValuesNode(new PlanNodeId("values"), ImmutableList.of(FIRST, key, SECOND), ImmutableList.of(
                new Row(ImmutableList.of(new Constant(BIGINT, 11L), new Constant(BIGINT, 3L), new Constant(BIGINT, 1L))),
                new Row(ImmutableList.of(new Constant(BIGINT, 29L), new Constant(BIGINT, 3L), new Constant(BIGINT, 9L)))));
        var metadata = PLANNER_CONTEXT.getMetadata();
        var countFunction = metadata.resolveBuiltinFunction(getCharVarcharCoercion(TEST_SESSION), "count", ImmutableList.of());
        var sumFunction = metadata.resolveBuiltinFunction(getCharVarcharCoercion(TEST_SESSION), "sum", ImmutableList.of(BIGINT));
        AggregationNode partial = new AggregationNode(
                new PlanNodeId("partial"),
                values,
                ImmutableMap.of(count, aggregate(countFunction), sumFirst, aggregate(sumFunction, FIRST), sumSecond, aggregate(sumFunction, SECOND)),
                singleGroupingSet(ImmutableList.of(key)),
                ImmutableList.of(),
                Step.PARTIAL,
                Optional.empty());
        ExchangeNode hash = partitionedExchange(new PlanNodeId("hash"), LOCAL, partial, ImmutableList.of(key));
        AggregationNode result = new AggregationNode(
                new PlanNodeId("final"),
                hash,
                ImmutableMap.of(SECOND, aggregate(sumFunction, sumSecond), count, aggregate(countFunction, count), FIRST, aggregate(sumFunction, sumFirst)),
                singleGroupingSet(ImmutableList.of(key)),
                ImmutableList.of(),
                Step.FINAL,
                Optional.empty());
        Session session = Session.builder(TEST_SESSION).setSystemProperty(TASK_CONCURRENCY, "4").build();
        PlanFragment fragment = fragment(gatheringExchange(new PlanNodeId("gather"), LOCAL, result));
        assertThat(prepare(session, fragment)).isInstanceOf(Prepared.class);
        Page page = getOnlyElement(runScheduledHashReaders(session, fragment));
        assertThat(page.getPositionCount()).isOne();
        assertThat(range(0, page.getChannelCount()).mapToLong(i -> BIGINT.getLong(page.getBlock(i), 0))).containsExactly(3L, 10L, 2L, 40L);

        Session spill = Session.builder(session).setSystemProperty(SPILL_ENABLED, "true").build();
        assertThat(prepare(spill, fragment)).isInstanceOf(Prepared.class);
        var singleOverValues = AggregationNode.builderFrom(partial).setStep(Step.SINGLE).build();
        assertThat(prepare(session, fragment(singleOverValues))).isInstanceOf(Prepared.class);
        assertThat(V2LocalExecutionPlanner.usesFastAggregationPath(session, fragment(singleOverValues), singleOverValues)).isFalse();
        var preGrouped = AggregationNode.builderFrom(partial).setPreGroupedSymbols(ImmutableList.of(key)).build();
        assertThat(prepare(session, fragment(preGrouped))).isInstanceOf(Prepared.class);
        assertThat(V2LocalExecutionPlanner.usesFastAggregationPath(session, fragment(preGrouped), preGrouped)).isFalse();
        var multipleSets = groupingSets(ImmutableList.of(key), 2, ImmutableSet.of(1));
        assertThat(prepare(session, fragment(AggregationNode.builderFrom(partial).setGroupingSets(multipleSets).build()))).isInstanceOf(Declined.class);
        ExchangeNode wrongKey = partitionedExchange(new PlanNodeId("wrong"), LOCAL, partial, ImmutableList.of(count));
        assertThat(prepare(session, fragment(result.replaceChildren(ImmutableList.of(wrongKey))))).isEqualTo(new Declined("Single stream required above exchange wrong"));
    }

    @Test
    void testEmptyAndNullGlobalAggregation()
            throws Exception
    {
        var session = Session.builder(TEST_SESSION).setSystemProperty(TASK_CONCURRENCY, "4").build();
        var metadata = PLANNER_CONTEXT.getMetadata();
        var count = metadata.resolveBuiltinFunction(getCharVarcharCoercion(session), "count", ImmutableList.of());
        var sum = metadata.resolveBuiltinFunction(getCharVarcharCoercion(session), "sum", ImmutableList.of(BIGINT));
        var countColumn = metadata.resolveBuiltinFunction(getCharVarcharCoercion(session), "count", ImmutableList.of(DOUBLE));
        var average = metadata.resolveBuiltinFunction(getCharVarcharCoercion(session), "avg", ImmutableList.of(DOUBLE));
        var price = new Symbol(DOUBLE, "price");
        var averageState = new Symbol(RowType.anonymous(ImmutableList.of(DOUBLE, BIGINT)), "average_state");
        var nonNull = new Symbol(BIGINT, "non_null");
        var columns = ImmutableList.of(SYMBOL, price);
        var empty = new ValuesNode(new PlanNodeId("empty"), columns);
        var allNull = new ValuesNode(new PlanNodeId("null"), columns, ImmutableList.of(new Row(ImmutableList.of(new Constant(BIGINT, null), new Constant(DOUBLE, null)))));
        for (var values : ImmutableList.of(empty, allNull)) {
            var hash = partitionedExchange(new PlanNodeId("hash"), LOCAL, values, ImmutableList.of(SYMBOL));
            var partial = new AggregationNode(
                    new PlanNodeId("partial"),
                    hash,
                    ImmutableMap.of(
                            FIRST, aggregate(count),
                            SECOND, aggregate(sum, SYMBOL),
                            nonNull, aggregate(countColumn, price),
                            averageState, aggregate(average, price)),
                    globalAggregation(),
                    ImmutableList.of(),
                    Step.PARTIAL,
                    Optional.empty());
            var gather = gatheringExchange(new PlanNodeId("gather"), LOCAL, partial);
            var result = new AggregationNode(
                    new PlanNodeId("final"),
                    gather,
                    ImmutableMap.of(
                            SECOND, aggregate(sum, SECOND),
                            FIRST, aggregate(count, FIRST),
                            price, aggregate(average, averageState),
                            nonNull, aggregate(countColumn, nonNull)),
                    globalAggregation(),
                    ImmutableList.of(),
                    Step.FINAL,
                    Optional.empty());
            var intermediate = AggregationNode.builderFrom(result).setStep(Step.INTERMEDIATE).build();
            assertThat(prepare(session, fragment(intermediate))).isInstanceOf(Prepared.class);
            assertThat(V2LocalExecutionPlanner.usesFastAggregationPath(session, fragment(intermediate), intermediate)).isFalse();
            var wrong = partitionedExchange(new PlanNodeId("parallel"), LOCAL, partial, ImmutableList.of(FIRST));
            assertThat(prepare(session, fragment(result.replaceChildren(ImmutableList.of(wrong))))).isEqualTo(new Declined("Single stream required above exchange parallel"));
            Session spill = Session.builder(session).setSystemProperty(SPILL_ENABLED, "true").build();
            assertThat(prepare(spill, fragment(result))).isInstanceOf(Prepared.class);

            Page page = getOnlyElement(runScheduledHashReaders(session, fragment(result)));
            assertThat(page.getPositionCount()).isOne();
            assertThat(page.getBlock(0).isNull(0)).isTrue();
            assertThat(page.getBlock(1).isNull(0)).isFalse();
            assertThat(BIGINT.getLong(page.getBlock(1), 0)).isEqualTo(values.getRowCount());
            assertThat(page.getBlock(2).isNull(0)).isTrue();
            assertThat(page.getBlock(3).isNull(0)).isFalse();
            assertThat(BIGINT.getLong(page.getBlock(3), 0)).isZero();
        }
    }

    @Test
    void testDecimalStates()
            throws Exception
    {
        var session = Session.builder(TEST_SESSION).setSystemProperty(TASK_CONCURRENCY, "4").build();
        var amount = createDecimalType(12, 2);
        var total = createDecimalType(38, 2);
        var price = new Symbol(amount, "price");
        var sumState = new Symbol(VARBINARY, "sum_state");
        var avgState = new Symbol(VARBINARY, "avg_state");
        var values = new ValuesNode(new PlanNodeId("values"), ImmutableList.of(FIRST, price), ImmutableList.of(
                new Row(ImmutableList.of(new Constant(BIGINT, 1L), new Constant(amount, 125L))),
                new Row(ImmutableList.of(new Constant(BIGINT, 1L), new Constant(amount, 375L))),
                new Row(ImmutableList.of(new Constant(BIGINT, 1L), new Constant(amount, null)))));
        var metadata = PLANNER_CONTEXT.getMetadata();
        var sum = metadata.resolveBuiltinFunction(getCharVarcharCoercion(session), "sum", ImmutableList.of(amount));
        var avg = metadata.resolveBuiltinFunction(getCharVarcharCoercion(session), "avg", ImmutableList.of(amount));
        var count = metadata.resolveBuiltinFunction(getCharVarcharCoercion(session), "count", ImmutableList.of(amount));
        var groups = singleGroupingSet(ImmutableList.of(FIRST));
        var partial = new AggregationNode(
                new PlanNodeId("partial"),
                values,
                ImmutableMap.of(sumState, aggregate(sum, price), avgState, aggregate(avg, price), SECOND, aggregate(count, price)),
                groups,
                ImmutableList.of(),
                Step.PARTIAL,
                Optional.empty());
        var hash = partitionedExchange(new PlanNodeId("hash"), LOCAL, partial, ImmutableList.of(FIRST));
        // Read the two VARBINARY states in the opposite order.
        var result = new AggregationNode(
                new PlanNodeId("final"),
                hash,
                ImmutableMap.of(price, aggregate(avg, avgState), new Symbol(total, "total"), aggregate(sum, sumState), SECOND, aggregate(count, SECOND)),
                groups,
                ImmutableList.of(),
                Step.FINAL,
                Optional.empty());
        var gather = gatheringExchange(new PlanNodeId("gather"), LOCAL, result);
        Page page = getOnlyElement(runScheduledHashReaders(session, fragment(gather)));
        assertThat(page.getPositionCount()).isOne();
        assertThat(amount.getObjectValue(page.getBlock(1), 0)).isEqualTo(decimal("2.50", amount));
        assertThat(total.getObjectValue(page.getBlock(2), 0)).isEqualTo(decimal("5.00", total));
        assertThat(BIGINT.getObjectValue(page.getBlock(3), 0)).isEqualTo(2L);
    }

    @Test
    void testUnnestLayout()
            throws Exception
    {
        var session = Session.builder(TEST_SESSION).setSystemProperty(TASK_CONCURRENCY, "4").build();
        var array = new Symbol(new ArrayType(BIGINT), "array");
        var ordinal = new Symbol(BIGINT, "ordinal");
        var values = new ValuesNode(new PlanNodeId("input"), ImmutableList.of(FIRST, array, SECOND), ImmutableList.of(new Row(ImmutableList.of(
                new Constant(BIGINT, 7L),
                new Constant(array.type(), createLongsBlock(11, 13)),
                new Constant(BIGINT, 9L)))));
        var hash = partitionedExchange(new PlanNodeId("hash"), LOCAL, values, ImmutableList.of(FIRST));
        var id = new PlanNodeId("unnest");
        var mapping = new UnnestNode.Mapping(array, ImmutableList.of(SYMBOL));
        var unnest = new UnnestNode(id, hash, ImmutableList.of(SECOND, FIRST), ImmutableList.of(mapping), Optional.of(ordinal), INNER);
        var gather = gatheringExchange(new PlanNodeId("gather"), LOCAL, unnest);
        var page = getOnlyElement(runScheduledHashReaders(session, fragment(gather)));
        assertThat(page.getPositionCount()).isEqualTo(2);
        assertThat(page.getChannelCount()).isEqualTo(4);
        for (int i = 0; i < page.getPositionCount(); i++) {
            assertThat(BIGINT.getLong(page.getBlock(0), i)).isEqualTo(9);
            assertThat(BIGINT.getLong(page.getBlock(1), i)).isEqualTo(7);
            assertThat(BIGINT.getLong(page.getBlock(2), i)).isEqualTo(11 + 2 * i);
            assertThat(BIGINT.getLong(page.getBlock(3), i)).isEqualTo(1 + i);
        }

        var declined = new Declined("Unsupported UnnestNode at unnest");
        assertThat(prepare(session, fragment(new UnnestNode(id, hash, ImmutableList.of(), ImmutableList.of(mapping), Optional.empty(), LEFT)))).isInstanceOf(Prepared.class);
        assertThat(prepare(session, fragment(new UnnestNode(id, hash, ImmutableList.of(), ImmutableList.of(mapping, mapping), Optional.empty(), INNER)))).isEqualTo(declined);
        assertThat(prepare(session, fragment(new UnnestNode(id, hash, ImmutableList.of(), ImmutableList.of(mapping), Optional.of(new Symbol(INTEGER, "wrong")), INNER)))).isEqualTo(declined);
        for (var type : ImmutableList.of(array.type(), new MapType(BIGINT, BIGINT, PLANNER_CONTEXT.getTypeOperators()))) {
            var nested = new Symbol(new ArrayType(type), "nested");
            var input = new ValuesNode(values.getId(), ImmutableList.of(nested));
            var valid = new UnnestNode.Mapping(nested, ImmutableList.of(new Symbol(type, "element")));
            assertThat(prepare(session, fragment(new UnnestNode(id, input, ImmutableList.of(), ImmutableList.of(valid), Optional.empty(), INNER)))).isInstanceOf(Prepared.class);
        }
        var rowType = RowType.anonymous(ImmutableList.of(BIGINT));
        var arrayOfRow = new Symbol(new ArrayType(rowType), "array_of_row");
        var rowInput = new ValuesNode(values.getId(), ImmutableList.of(arrayOfRow));
        var ununpacked = new UnnestNode.Mapping(arrayOfRow, ImmutableList.of(new Symbol(rowType, "row_element")));
        assertThat(prepare(session, fragment(new UnnestNode(id, rowInput, ImmutableList.of(), ImmutableList.of(ununpacked), Optional.empty(), INNER)))).isEqualTo(declined);
        var unpacked = new UnnestNode.Mapping(arrayOfRow, ImmutableList.of(new Symbol(BIGINT, "field")));
        assertThat(prepare(session, fragment(new UnnestNode(id, rowInput, ImmutableList.of(), ImmutableList.of(unpacked), Optional.empty(), INNER)))).isInstanceOf(Prepared.class);
    }

    @Test
    void testGroupIdMappings()
            throws Exception
    {
        var session = Session.builder(TEST_SESSION).setSystemProperty(TASK_CONCURRENCY, "4").build();
        var values = new ValuesNode(new PlanNodeId("values"), ImmutableList.of(FIRST, SECOND), ImmutableList.of(row(7, 19L), row(11, null)));
        var hash = partitionedExchange(new PlanNodeId("hash"), LOCAL, values, ImmutableList.of(FIRST));
        var a = new Symbol(BIGINT, "a");
        var b = new Symbol(BIGINT, "b");
        var groupId = new Symbol(BIGINT, "group_id");
        var id = new PlanNodeId("groups");
        // B precedes A in the output. FIRST is also an argument, including in the empty set.
        List<List<Symbol>> sets = ImmutableList.of(ImmutableList.of(b), ImmutableList.of(a, b), ImmutableList.of());
        var columns = ImmutableMap.of(a, FIRST, b, SECOND);
        var groups = new GroupIdNode(id, hash, sets, columns, ImmutableList.of(FIRST), groupId);
        var gather = gatheringExchange(new PlanNodeId("gather"), LOCAL, groups);
        assertThat(groups.getOutputSymbols()).containsExactly(b, a, FIRST, groupId);
        var rows = ImmutableList.<List<Object>>builder();
        for (Page page : runScheduledHashReaders(session, fragment(gather))) {
            assertThat(page.getChannelCount()).isEqualTo(4);
            for (int i = 0; i < page.getPositionCount(); i++) {
                int position = i;
                rows.add(range(0, 4).mapToObj(channel -> BIGINT.getObjectValue(page.getBlock(channel), position)).toList());
            }
        }
        assertThat(rows.build()).containsExactlyInAnyOrder(
                Arrays.asList(19L, null, 7L, 0L),
                Arrays.asList(19L, 7L, 7L, 1L),
                Arrays.asList(null, null, 7L, 2L),
                Arrays.asList(null, null, 11L, 0L),
                Arrays.asList(null, 11L, 11L, 1L),
                Arrays.asList(null, null, 11L, 2L));

        var declined = new Declined("Unsupported GroupIdNode at groups");
        for (var unsupported : ImmutableList.of(
                new GroupIdNode(id, hash, sets, columns, ImmutableList.of(), new Symbol(INTEGER, "wrong")),
                new GroupIdNode(id, hash, sets, ImmutableMap.of(a, FIRST), ImmutableList.of(), groupId),
                new GroupIdNode(id, hash, ImmutableList.of(ImmutableList.of(a, a)), columns, ImmutableList.of(), groupId))) {
            assertThat(prepare(session, fragment(unsupported))).isEqualTo(declined);
        }
        var aggregation = new AggregationNode(
                new PlanNodeId("multiple"),
                groups,
                ImmutableMap.of(),
                groupingSets(ImmutableList.of(b, a, groupId), 3, ImmutableSet.of(2)),
                ImmutableList.of(),
                Step.PARTIAL,
                Optional.of(groupId));
        assertThat(prepare(session, fragment(aggregation))).isInstanceOf(Prepared.class);
        assertThat(V2LocalExecutionPlanner.usesFastAggregationPath(session, fragment(aggregation), aggregation)).isFalse();
    }

    @Test
    void testDistinctGroupingKeys()
            throws Exception
    {
        var session = Session.builder(TEST_SESSION).setSystemProperty(TASK_CONCURRENCY, "4").build();
        for (List<Symbol> keys : ImmutableList.of(ImmutableList.of(SECOND, FIRST), ImmutableList.of(SECOND, SYMBOL, FIRST))) {
            var inputs = ImmutableList.of(FIRST, SECOND, SYMBOL).subList(0, keys.size());
            var row = new Row(ImmutableList.<Expression>of(new Constant(BIGINT, null), new Constant(BIGINT, 20L), new Constant(BIGINT, 30L)).subList(0, keys.size()));
            var values = new ValuesNode(new PlanNodeId("values"), inputs, ImmutableList.of(row, row));
            var groups = singleGroupingSet(keys);
            var partial = new AggregationNode(new PlanNodeId("partial"), values, ImmutableMap.of(), groups, ImmutableList.of(), Step.PARTIAL, Optional.empty());
            var hash = partitionedExchange(new PlanNodeId("hash"), LOCAL, partial, keys);
            var result = new AggregationNode(new PlanNodeId("final"), hash, ImmutableMap.of(), groups, ImmutableList.of(), Step.FINAL, Optional.empty());
            var gather = gatheringExchange(new PlanNodeId("gather"), LOCAL, result);
            Page page = getOnlyElement(runScheduledHashReaders(session, fragment(gather)));
            assertThat(page.getPositionCount()).isOne();
            assertThat(page.getChannelCount()).isEqualTo(keys.size());
            assertThat(BIGINT.getObjectValue(page.getBlock(0), 0)).isEqualTo(20L);
            if (keys.size() == 3) {
                assertThat(BIGINT.getObjectValue(page.getBlock(1), 0)).isEqualTo(30L);
            }
            assertThat(page.getBlock(keys.size() - 1).isNull(0)).isTrue();
            var empty = partial.replaceChildren(ImmutableList.of(new ValuesNode(values.getId(), inputs)));
            var emptyHash = hash.replaceChildren(ImmutableList.of(empty));
            var emptyResult = result.replaceChildren(ImmutableList.of(emptyHash));
            var emptyGather = gather.replaceChildren(ImmutableList.of(emptyResult));
            assertThat(runScheduledHashReaders(session, fragment(emptyGather))).isEmpty();

            var globalEmpty = AggregationNode.builderFrom(partial).setGroupingSets(globalAggregation()).build();
            assertThat(prepare(session, fragment(globalEmpty))).isInstanceOf(Prepared.class);
            assertThat(V2LocalExecutionPlanner.usesFastAggregationPath(session, fragment(globalEmpty), globalEmpty)).isFalse();
            var intermediateEmpty = AggregationNode.builderFrom(partial).setStep(Step.INTERMEDIATE).build();
            assertThat(prepare(session, fragment(intermediateEmpty))).isInstanceOf(Prepared.class);
            assertThat(V2LocalExecutionPlanner.usesFastAggregationPath(session, fragment(intermediateEmpty), intermediateEmpty)).isFalse();
        }
    }

    @ParameterizedTest
    @CsvSource({
            "1, 5, 3, 101, 102, 1.5",
            "5, 1, 1, -1, -2, -3.0",
            "7, 5, 5, 101, 102, 1.5",
    })
    void testMixedDistinctMaskChannels(int countChannel, int valueChannel, long users, long total, long rows, double average)
            throws Exception
    {
        var session = Session.builder(TEST_SESSION).setSystemProperty(TASK_CONCURRENCY, "4").build();
        var metadata = PLANNER_CONTEXT.getMetadata();
        var coercion = getCharVarcharCoercion(session);
        var count = metadata.resolveBuiltinFunction(coercion, "count", ImmutableList.of(BIGINT));
        var anyLong = metadata.resolveBuiltinFunction(coercion, "any_value", ImmutableList.of(BIGINT));
        var anyDouble = metadata.resolveBuiltinFunction(coercion, "any_value", ImmutableList.of(DOUBLE));
        var key = new Symbol(INTEGER, "region");
        var user = new Symbol(BIGINT, "user");
        var width = new Symbol(DOUBLE, "width");
        var columns = ImmutableList.of(FIRST, new Symbol(BOOLEAN, "distinct_rows"), key, user, width, new Symbol(BOOLEAN, "other_rows"), SECOND, new Symbol(BOOLEAN, "all_rows"));
        // Each shared-mask value comes from a different row. Swapping masks selects
        // the negative values. Counting all rows also counts users 14 and 15.
        var input = new ValuesNode(new PlanNodeId("values"), columns, ImmutableList.of(
                maskedRow(-1L, true, 11L, -3.0, false, -2L),
                maskedRow(null, true, 12L, null, null, null),
                maskedRow(null, true, 13L, null, false, null),
                maskedRow(101L, false, 14L, null, true, null),
                maskedRow(null, null, null, 1.5, true, null),
                maskedRow(null, false, null, null, true, 102L),
                maskedRow(null, null, 15L, null, false, null)));
        var countState = new Symbol(BIGINT, "count_state");
        var sumState = new Symbol(BIGINT, "sum_state");
        var rowsState = new Symbol(BIGINT, "rows_state");
        var avgState = new Symbol(DOUBLE, "avg_state");
        var groups = singleGroupingSet(ImmutableList.of(key));
        var valueMask = columns.get(valueChannel);
        var partial = new AggregationNode(
                new PlanNodeId("partial"),
                input,
                ImmutableMap.of(
                        sumState, masked(anyLong, FIRST, valueMask),
                        countState, masked(count, user, columns.get(countChannel)),
                        avgState, masked(anyDouble, width, valueMask),
                        rowsState, masked(anyLong, SECOND, valueMask)),
                groups,
                ImmutableList.of(),
                Step.PARTIAL,
                Optional.empty());
        var scheme = new PartitioningScheme(Partitioning.create(FIXED_HASH_DISTRIBUTION, ImmutableList.of(key)), ImmutableList.of(rowsState, key, avgState, sumState, countState));
        var result = new AggregationNode(
                new PlanNodeId("final"),
                partitionedExchange(new PlanNodeId("hash"), LOCAL, partial, scheme),
                ImmutableMap.of(user, aggregate(count, countState), FIRST, aggregate(anyLong, sumState), SECOND, aggregate(anyLong, rowsState), width, aggregate(anyDouble, avgState)),
                groups,
                ImmutableList.of(),
                Step.FINAL,
                Optional.empty());
        var output = getOnlyElement(runScheduledHashReaders(session, fragment(gatheringExchange(new PlanNodeId("gather"), LOCAL, result))));
        assertThat(output.getPositionCount()).isOne();
        assertThat(INTEGER.getInt(output.getBlock(0), 0)).isEqualTo(1);
        assertThat(range(1, 4).mapToLong(i -> BIGINT.getLong(output.getBlock(i), 0))).containsExactly(users, total, rows);
        assertThat(DOUBLE.getDouble(output.getBlock(4), 0)).isEqualTo(average);
    }

    private static Row maskedRow(Long total, Boolean distinct, Long user, Double width, Boolean other, Long rows)
    {
        return new Row(ImmutableList.of(
                new Constant(BIGINT, total),
                new Constant(BOOLEAN, distinct),
                new Constant(INTEGER, 1L),
                new Constant(BIGINT, user),
                new Constant(DOUBLE, width),
                new Constant(BOOLEAN, other),
                new Constant(BIGINT, rows),
                new Constant(BOOLEAN, true)));
    }

    @Test
    void testGroupedBooleanCountChannels()
            throws Exception
    {
        var session = Session.builder(TEST_SESSION).setSystemProperty(TASK_CONCURRENCY, "4").build();
        var count = PLANNER_CONTEXT.getMetadata().resolveBuiltinFunction(getCharVarcharCoercion(session), "count", ImmutableList.of(BOOLEAN));
        var key = new Symbol(BIGINT, "key");
        var a = new Symbol(BOOLEAN, "a");
        var b = new Symbol(BOOLEAN, "b");
        var c = new Symbol(BOOLEAN, "c");
        var nullKey = new Constant(BIGINT, null);
        var yes = new Constant(BOOLEAN, true);
        var no = new Constant(BOOLEAN, false);
        var missing = new Constant(BOOLEAN, null);
        var input = new ValuesNode(new PlanNodeId("values"), ImmutableList.of(key, a, b, c), ImmutableList.of(
                new Row(ImmutableList.of(nullKey, yes, missing, no)),
                new Row(ImmutableList.of(nullKey, no, yes, missing)),
                new Row(ImmutableList.of(nullKey, no, missing, yes)),
                new Row(ImmutableList.of(nullKey, missing, missing, missing))));
        var stateA = new Symbol(BIGINT, "state_a");
        var stateB = new Symbol(BIGINT, "state_b");
        var stateC = new Symbol(BIGINT, "state_c");
        var groups = singleGroupingSet(ImmutableList.of(key));
        // Raw inputs A,B,C produce states C,A,B. Reorder them to B,C,A at the exchange.
        var partial = new AggregationNode(
                new PlanNodeId("partial"),
                input,
                ImmutableMap.of(stateC, aggregate(count, c), stateA, aggregate(count, a), stateB, aggregate(count, b)),
                groups,
                ImmutableList.of(),
                Step.PARTIAL,
                Optional.empty());
        var scheme = new PartitioningScheme(Partitioning.create(FIXED_HASH_DISTRIBUTION, ImmutableList.of(key)), ImmutableList.of(key, stateB, stateC, stateA));
        var exchange = partitionedExchange(new PlanNodeId("hash"), LOCAL, partial, scheme);
        var result = new AggregationNode(
                new PlanNodeId("final"),
                exchange,
                ImmutableMap.of(FIRST, aggregate(count, stateA), SECOND, aggregate(count, stateB), SYMBOL, aggregate(count, stateC)),
                groups,
                ImmutableList.of(),
                Step.FINAL,
                Optional.empty());
        var output = getOnlyElement(runScheduledHashReaders(session, fragment(gatheringExchange(new PlanNodeId("gather"), LOCAL, result))));
        assertThat(output.getPositionCount()).isOne();
        assertThat(output.getBlock(0).isNull(0)).isTrue();
        assertThat(range(1, output.getChannelCount()).mapToLong(i -> BIGINT.getLong(output.getBlock(i), 0))).containsExactly(3L, 1L, 2L);
    }

    @Test
    void testScalarRequiresOneDriver()
            throws Exception
    {
        var session = Session.builder(TEST_SESSION).setSystemProperty(TASK_CONCURRENCY, "4").build();
        var remote = new RemoteSourceNode(new PlanNodeId("remote"), new PlanFragmentId("child"), ImmutableList.of(SYMBOL), Optional.empty(), GATHER, RetryPolicy.NONE);
        var values = new ValuesNode(new PlanNodeId("values"), ImmutableList.of(FIRST, SECOND), ImmutableList.of(row(11, 22L)));
        var parallel = partitionedExchange(new PlanNodeId("hash"), LOCAL, values, ImmutableList.of(FIRST));
        var scalar = new EnforceSingleRowNode(new PlanNodeId("scalar"), parallel);
        assertThat(prepare(session, fragment(scalar))).isEqualTo(new Declined("Single stream required above exchange hash"));
        assertThat(prepare(session, fragment(scalar.replaceChildren(ImmutableList.of(remote))))).isEqualTo(new Declined("Single stream required above remote source remote"));
        assertThat(prepare(session, PLAN_FRAGMENT.withRoot(scalar.replaceChildren(ImmutableList.of(PLAN_FRAGMENT.getRoot()))))).isEqualTo(new Declined("Single stream required above scan tableScan"));

        var gather = gatheringExchange(new PlanNodeId("gather"), LOCAL, parallel);
        var result = scalar.replaceChildren(ImmutableList.of(gather));
        var project = new ProjectNode(new PlanNodeId("project"), result, Assignments.identity(ImmutableList.of(SECOND, FIRST)));
        var page = getOnlyElement(runScheduledHashReaders(session, fragment(project)));
        assertThat(page.getPositionCount()).isOne();
        assertThat(BIGINT.getLong(page.getBlock(0), 0)).isEqualTo(22);
        assertThat(BIGINT.getLong(page.getBlock(1), 0)).isEqualTo(11);
    }

    @Test
    void testHashReadersAndGather()
            throws Exception
    {
        List<Expression> rows = range(0, 256)
                .mapToObj(i -> new Row(ImmutableList.of(new Constant(BIGINT, 0L), new Constant(BIGINT, (long) i))))
                .collect(toImmutableList());
        ValuesNode values = new ValuesNode(new PlanNodeId("values"), ImmutableList.of(FIRST, SECOND), rows);
        ExchangeNode hash = partitionedExchange(new PlanNodeId("hash"), LOCAL, values, ImmutableList.of(SECOND));
        LimitNode partial = new LimitNode(new PlanNodeId("partial"), hash, 1, true);
        ExchangeNode gather = gatheringExchange(new PlanNodeId("gather"), LOCAL, partial);
        LimitNode limit = new LimitNode(new PlanNodeId("final"), gather, 2, false);
        assertThat(prepare(TEST_SESSION, fragment(limit))).isInstanceOf(Prepared.class);
        assertThat(prepare(TEST_SESSION, fragment(new LimitNode(new PlanNodeId("invalid"), hash, 2, false))))
                .isEqualTo(new Declined("Single stream required above exchange hash"));

        Session session = Session.builder(TEST_SESSION).setSystemProperty(TASK_CONCURRENCY, "4").build();
        try (var executor = newSingleThreadScheduledExecutor()) {
            TaskContext task = v2TaskContext(executor, executor, session);
            PartitionedOutputBuffer buffer = outputBuffer(task);
            V2LocalExecutionPlan plan = createTestingV2Planner().bind(task, prepared(task, fragment(limit)), buffer);
            assertThat(plan.pipelines()).hasSize(3);
            PipelinePlan producer = plan.pipelines().get(0);
            PipelinePlan readers = plan.pipelines().get(1);
            PipelinePlan result = plan.pipelines().get(2);

            assertThat(readers.source().name()).isEqualTo("LocalExchangeSource");
            assertThat(readers.sink().name()).isEqualTo("LocalExchangeSink");
            assertThat(readers.getSourceId()).isEmpty();
            assertThat(readers.operators()).extracting(OperatorFactory::planNodeId).containsExactly(partial.getId());
            assertThat(result.operators()).extracting(OperatorFactory::planNodeId).containsExactly(limit.getId());

            // The first column is constant. Hashing the wrong channel sends all rows to one reader.
            assertThat(run(task, producer)).containsExactly(256);
            assertThat(run(task, readers)).containsExactly(1, 1, 1, 1);
            assertThat(run(task, result)).containsExactly(2);
            // The gather reader lends both queued rows without waiting, so the task output
            // publishes them together.
            assertThat(pages(buffer)).extracting(Page::getPositionCount).containsExactly(2);

            // The same physical tree must still use the stock implementation by default.
            TaskContext stock = createTaskContext(executor, executor, session);
            LocalExecutionPlan stockPlan = createTestingPlanner().plan(stock, limit, OptionalInt.empty(), fragment(limit).getOutputPartitioningScheme(), OptionalInt.empty(), false, ImmutableList.of(), buffer);
            assertThat(stockPlan.getDriverFactories()).extracting(factory -> factory.getDriverInstances().orElseThrow()).containsExactly(1, 4, 1);
            assertThat(stockPlan.getDriverFactories().get(1).getOperatorFactories().get(1)).isInstanceOf(LimitOperatorFactory.class);
            stockPlan.getDriverFactories().forEach(factory -> factory.noMoreDrivers());
            buffer.destroy();
        }
        // A scheduled gather reader publishes the rows it delivered whenever it waits, so the task
        // output holds either one page per row or both rows in one page.
        assertThat(runScheduledHashReaders(session, fragment(limit))).extracting(Page::getPositionCount).isIn(List.of(1, 1), List.of(2));
    }

    private static List<Page> runScheduledHashReaders(Session session, PlanFragment fragment)
            throws Exception
    {
        return runScheduledHashReaders(fragment, createTestingV2Planner(), (state, executor) -> v2TaskContext(executor, executor, session, state), ImmutableList.of());
    }

    private static List<Page> runScheduledHashReaders(
            PlanFragment fragment,
            V2LocalExecutionPlanner planner,
            BiFunction<TaskStateMachine, ScheduledExecutorService, TaskContext> taskFactory,
            List<SplitAssignment> splits)
            throws Exception
    {
        return runScheduledHashReaders(fragment, planner, taskFactory, splits, List.of(1, 4, 1));
    }

    private static List<Page> runScheduledHashReaders(
            PlanFragment fragment,
            V2LocalExecutionPlanner planner,
            BiFunction<TaskStateMachine, ScheduledExecutorService, TaskContext> taskFactory,
            List<SplitAssignment> splits,
            List<Integer> drivers)
            throws Exception
    {
        return runScheduledHashReaders(fragment, planner, taskFactory, splits, drivers, _ -> {});
    }

    private static List<Page> runScheduledHashReaders(
            PlanFragment fragment,
            V2LocalExecutionPlanner planner,
            BiFunction<TaskStateMachine, ScheduledExecutorService, TaskContext> taskFactory,
            List<SplitAssignment> splits,
            @Nullable List<Integer> drivers,
            Consumer<TaskContext> onStart)
            throws Exception
    {
        try (var executor = newSingleThreadScheduledExecutor()) {
            // The pipelines must drain even when a waiting reader has to give up the only slot.
            var taskExecutor = new ThreadPerDriverTaskExecutor(noopTracer(), testingVersionEmbedder(), FairScheduler.newInstance(1), 1, Integer.MAX_VALUE, 1);
            taskExecutor.start();
            try {
                var state = new TaskStateMachine(new TaskId(new StageId("test_query", 0), 0, 0), executor);
                TaskContext task = taskFactory.apply(state, executor);
                PartitionedOutputBuffer buffer = outputBuffer(task);
                try {
                    V2LocalExecutionPlan plan = planner.bind(task, prepared(task, fragment), buffer);
                    var execution = new SqlTaskExecution(state, task, Span.getInvalid(), buffer, plan.pipelines(), plan.partitionedSourceOrder(), taskExecutor, noopTracer(), executor);
                    execution.start();
                    execution.addSplitAssignments(splits);
                    onStart.accept(task);
                    List<Page> output = drainPages(buffer, state);
                    assertThat(state.getStateChange(TaskState.RUNNING).get(10, SECONDS)).as("failures %s", state.getFailureCauses()).isEqualTo(TaskState.FLUSHING);
                    buffer.destroy(BUFFER_ID);
                    assertThat(state.getStateChange(TaskState.FLUSHING).get(10, SECONDS)).isEqualTo(TaskState.FINISHED);
                    List<PipelineStats> pipelines = task.getTaskStats().pipelines();
                    if (drivers != null) {
                        assertThat(pipelines).extracting(PipelineStats::getTotalDrivers).isEqualTo(drivers);
                        assertThat(pipelines).extracting(PipelineStats::getCompletedDrivers).isEqualTo(drivers);
                    }
                    else {
                        assertThat(pipelines).extracting(PipelineStats::getCompletedDrivers)
                                .isEqualTo(pipelines.stream().map(PipelineStats::getTotalDrivers).toList());
                    }
                    // The task's output comes from the last pipeline and the replay branches beside it
                    String outputSink = pipelines.getLast().getOperatorSummaries().getLast().getOperatorType();
                    assertThat(pipelines.stream().filter(pipeline -> pipeline.getOperatorSummaries().getLast().getOperatorType().equals(outputSink)).mapToLong(PipelineStats::getOutputPositions).sum())
                            .isEqualTo(output.stream().mapToLong(Page::getPositionCount).sum());
                    assertThat(task.getTaskStats().userMemoryReservation().toBytes()).isZero();
                    return output;
                }
                finally {
                    buffer.destroy();
                }
            }
            finally {
                taskExecutor.stop();
            }
        }
    }

    private static List<Page> drainPages(PartitionedOutputBuffer buffer, TaskStateMachine state)
            throws Exception
    {
        state.addStateChangeListener(newState -> {
            if (newState != TaskState.RUNNING && newState != TaskState.FLUSHING && newState != TaskState.FINISHED) {
                buffer.destroy();
            }
        });
        var deserializer = createTestingPagesSerdeFactory(getExchangeCompressionCodec(TEST_SESSION)).createDeserializer(Optional.empty());
        ImmutableList.Builder<Page> output = ImmutableList.builder();
        long token = 0;
        // A spilled window sends no output until its merge finishes, which CI runners reach 4-13x later
        // than a workstation; the class @Timeout still catches a hang
        long deadline = System.nanoTime() + SECONDS.toNanos(25);
        while (true) {
            long remainingNanos = deadline - System.nanoTime();
            if (remainingNanos <= 0) {
                throw new TimeoutException("Timed out waiting for task output; state=" + state.getState() + " failures=" + state.getFailureCauses());
            }
            BufferResult result = buffer.get(BUFFER_ID, token, DataSize.of(1, MEGABYTE)).get(remainingNanos, NANOSECONDS);
            for (Slice page : result.serializedPages()) {
                output.add(deserializer.deserialize(page));
            }
            token = result.nextToken();
            buffer.acknowledge(BUFFER_ID, token);
            if (result.bufferComplete()) {
                return output.build();
            }
        }
    }

    @Test
    void testOrderedExchangeRequiresFixedProducers()
            throws Exception
    {
        OrderingScheme ordering = new OrderingScheme(ImmutableList.of(SYMBOL), ImmutableMap.of(SYMBOL, ASC_NULLS_LAST));
        PlanNodeId mergeId = new PlanNodeId("merge");
        TopNNode perSplit = new TopNNode(new PlanNodeId("perSplit"), PLAN_FRAGMENT.getRoot(), 3, ordering, TopNNode.Step.PARTIAL);
        assertThat(prepare(TEST_SESSION, PLAN_FRAGMENT.withRoot(mergingExchange(mergeId, LOCAL, perSplit, ordering))))
                .isEqualTo(new Declined("Fixed producer count required above scan tableScan"));

        List<Expression> rows = range(0, 256)
                .mapToObj(i -> new Row(ImmutableList.of(new Constant(BIGINT, 255L - i))))
                .collect(toImmutableList());
        ValuesNode values = new ValuesNode(new PlanNodeId("values"), ImmutableList.of(SYMBOL), rows);
        assertThat(prepare(TEST_SESSION, fragment(replicatedExchange(new PlanNodeId("replicate"), LOCAL, values))))
                .isEqualTo(new Declined("Unsupported ExchangeNode at replicate"));
        ExchangeNode hash = partitionedExchange(new PlanNodeId("hash"), LOCAL, values, ImmutableList.of(SYMBOL));
        TopNNode partial = new TopNNode(new PlanNodeId("partial"), hash, 3, ordering, TopNNode.Step.PARTIAL);
        ExchangeNode merge = mergingExchange(mergeId, LOCAL, partial, ordering);
        PlanFragment fragment = fragment(new LimitNode(new PlanNodeId("final"), merge, 3, false));
        assertThat(prepare(TEST_SESSION, fragment)).isInstanceOf(Prepared.class);

        Session session = Session.builder(TEST_SESSION).setSystemProperty(TASK_CONCURRENCY, "4").build();
        try (var executor = newSingleThreadScheduledExecutor()) {
            TaskContext task = v2TaskContext(executor, executor, session);
            PartitionedOutputBuffer buffer = outputBuffer(task);
            var factories = createTestingV2Planner().bind(task, prepared(task, fragment), buffer).pipelines();
            PipelinePlan readers = factories.get(1);
            PipelinePlan result = factories.getLast();
            assertThat(result.source().name()).isEqualTo("LocalMergeSource");
            assertThat(run(task, factories.getFirst())).containsExactly(256);
            assertThat(run(task, readers)).containsExactly(3, 3, 3, 3);
            assertThat(run(task, result)).containsExactly(3);
            Page page = getOnlyElement(pages(buffer));
            assertThat(range(0, 3).mapToLong(i -> BIGINT.getLong(page.getBlock(0), i))).containsExactly(0L, 1L, 2L);
            buffer.destroy();
        }
        Page output = getOnlyElement(runScheduledHashReaders(session, fragment));
        assertThat(range(0, output.getPositionCount()).mapToLong(i -> BIGINT.getLong(output.getBlock(0), i))).containsExactly(0L, 1L, 2L);
    }

    @Test
    void testSortWidthAndLayout()
            throws Exception
    {
        var session = Session.builder(TEST_SESSION).setSystemProperty(TASK_CONCURRENCY, "4").build();
        var order = new OrderingScheme(ImmutableList.of(SECOND, FIRST), ImmutableMap.of(SECOND, DESC_NULLS_FIRST, FIRST, ASC_NULLS_LAST));
        var values = new ValuesNode(new PlanNodeId("values"), ImmutableList.of(FIRST, SECOND), ImmutableList.of(row(9, 7L), row(2, 7L)));
        var sortId = new PlanNodeId("sort");
        var single = fragment(new SortNode(sortId, values, order, false));
        try (var executor = newSingleThreadScheduledExecutor()) {
            var task = v2TaskContext(executor, executor, TEST_SESSION);
            var buffer = outputBuffer(task);
            var pipeline = getOnlyElement(createTestingV2Planner().bind(task, prepared(task, single), buffer).pipelines());
            assertThat(pipeline.operators()).extracting(OperatorFactory::name).containsExactly("OrderByOperator");
            assertThat(run(task, pipeline)).containsExactly(2);
            Page sorted = getOnlyElement(pages(buffer));
            assertThat(range(0, 2).mapToLong(i -> BIGINT.getLong(sorted.getBlock(0), i))).containsExactly(2L, 9L);
            buffer.destroy();
            assertThat(task.getQueryContext().getMemoryPool().getReservedBytes()).isZero();
        }

        var rows = new ValuesNode(new PlanNodeId("rows"), values.getOutputSymbols(), ImmutableList.of(row(9, 7L), row(2, 7L), row(8, null), row(1, 5L), row(4, null)));
        var hash = partitionedExchange(new PlanNodeId("hash"), LOCAL, rows, ImmutableList.of(FIRST));
        assertThat(prepare(session, fragment(new SortNode(sortId, hash, order, false)))).isEqualTo(new Declined("Single stream required above exchange hash"));
        var partial = new SortNode(sortId, hash, order, true);
        var merge = mergingExchange(new PlanNodeId("merge"), LOCAL, partial, order);
        var missingKey = new SortNode(sortId, new ValuesNode(values.getId(), ImmutableList.of(FIRST)), order, false);
        assertThat(prepare(session, fragment(missingKey))).isEqualTo(new Declined("Unsupported SortNode at sort"));
        // A sort that may spill runs on V2 too
        Session spill = Session.builder(session).setSystemProperty(SPILL_ENABLED, "true").build();
        for (Session sorting : List.of(session, spill)) {
            Page result = getOnlyElement(runScheduledHashReaders(sorting, fragment(merge)));
            assertThat(range(0, result.getPositionCount()).mapToLong(i -> BIGINT.getLong(result.getBlock(0), i))).containsExactly(4L, 8L, 2L, 9L, 1L);
        }
    }

    @Test
    void testSpilledSort(@TempDir Path spillPath)
            throws Exception
    {
        // The rows do not fit the query's budget. The sort writes them as runs, and the configured fan-in merges those in pairs.
        var session = Session.builder(TEST_SESSION).setSystemProperty(SPILL_ENABLED, "true").build();
        var builder = new PlanBuilder(new PlanNodeIdAllocator(), PLANNER_CONTEXT, session);
        var scan = builder.tableScan(table -> table.setTableHandle(TEST_TABLE_HANDLE)
                .setNodeId(TABLE_SCAN_NODE_ID)
                .setSymbols(ImmutableList.of(FIRST, SECOND))
                .setAssignmentsForSymbols(ImmutableList.of(FIRST, SECOND)));
        var order = new OrderingScheme(ImmutableList.of(SECOND, FIRST), ImmutableMap.of(SECOND, DESC_NULLS_FIRST, FIRST, ASC_NULLS_LAST));
        var sort = new SortNode(new PlanNodeId("sort"), scan, order, true);
        int rows = 256 * 1024;
        PageSourceFactory scanRows = (_, _, memory) -> new FixedPageSource(
                range(0, 256)
                        .mapToObj(page -> range(page * 1024, (page + 1) * 1024).mapToObj(row -> row * 7919L % rows).toList())
                        .map(keys -> new Page(createLongsBlock(keys), createLongsBlock(keys.stream().map(key -> key % 7).toList())))
                        .iterator(),
                0,
                memory);

        var spillSpace = new SpillSpaceTracker(DataSize.of(1, GIGABYTE));
        // Funds a merge pass, without which the sort does not spill
        long headroomBytes = DataSize.of(16, MEGABYTE).toBytes();
        var headroom = new MaintenanceHeadroom(headroomBytes);
        var storage = new LocalSpillStorage(newDirectExecutorService(), TESTING_BLOCK_ENCODING_SERDE, new SpillerStats(), ImmutableList.of(spillPath), 1.0, NONE, false);
        var task = new AtomicReference<TaskContext>();
        List<Page> output = runScheduledHashReaders(
                fragment(sort, SOURCE_DISTRIBUTION, ImmutableList.of(TABLE_SCAN_NODE_ID)),
                createTestingV2Planner(pageSourceProvider(scanRows), new TaskManagerConfig().setV2SpillMaxMergeFanIn(2), storage),
                (state, executor) -> {
                    var query = new QueryContext(new QueryId("test_query"), DataSize.of(4, MEGABYTE), new MemoryPool(DataSize.of(64, MEGABYTE)), new TestingGcMonitor(), directExecutor(), DriverYieldScanner.NOOP, executor, DataSize.of(1, GIGABYTE), spillSpace, headroom);
                    task.set(query.addV2TaskContext(state, ImmutableMap.of(), session, () -> {}, true, true, SPILL_AT_BUDGET));
                    return task.get();
                },
                ImmutableList.of(new SplitAssignment(TABLE_SCAN_NODE_ID, ImmutableSet.of(SPLIT), true)),
                List.of(1));

        assertThat(output.stream().flatMap(page -> range(0, page.getPositionCount()).mapToObj(position -> List.of(BIGINT.getLong(page.getBlock(1), position), BIGINT.getLong(page.getBlock(0), position)))))
                .hasSize(rows)
                .isSortedAccordingTo(Comparator.<List<Long>>comparingLong(List::getFirst).reversed().thenComparingLong(List::getLast));
        var metrics = task.get().getTaskStats().pipelines().getFirst().getOperatorSummaries().stream()
                .filter(operator -> operator.getOperatorType().equals("OrderByOperator"))
                .collect(onlyElement())
                .getMetrics().getMetrics();
        assertThat(((LongCount) metrics.get("Spill runs written")).getTotal()).isGreaterThan(2);
        assertThat(((LongCount) metrics.get("Spill merge passes")).getTotal()).isPositive();
        assertThat(((TDigestHistogram) metrics.get("Spill max merge fan-in")).getMax()).isEqualTo(2);
        assertThat(listFiles(spillPath)).isEmpty();
        assertThat(spillSpace.getCurrentBytes()).isZero();
        assertThat(headroom.availableBytes()).isEqualTo(headroomBytes);
    }

    @Test
    void testSpilledWindow(@TempDir Path spillPath)
            throws Exception
    {
        // The rows do not fit the query's budget. The window writes them as runs, and merges those on the keys the planner chose.
        var session = Session.builder(TEST_SESSION).setSystemProperty(SPILL_ENABLED, "true").build();
        var builder = new PlanBuilder(new PlanNodeIdAllocator(), PLANNER_CONTEXT, session);
        var group = new Symbol(VARCHAR, "group");
        var scan = builder.tableScan(table -> table.setTableHandle(TEST_TABLE_HANDLE)
                .setNodeId(TABLE_SCAN_NODE_ID)
                .setSymbols(ImmutableList.of(FIRST, group))
                .setAssignmentsForSymbols(ImmutableList.of(FIRST, group))
                .setUseConnectorNodePartitioning(Optional.of(true)));
        var rank = PLANNER_CONTEXT.getMetadata().resolveBuiltinFunction(getCharVarcharCoercion(session), "rank", ImmutableList.of());
        var spec = new DataOrganizationSpecification(ImmutableList.of(group), Optional.of(new OrderingScheme(ImmutableList.of(FIRST), ImmutableMap.of(FIRST, DESC_NULLS_FIRST))));
        var window = new WindowNode(new PlanNodeId("window"), scan, spec, ImmutableMap.of(SYMBOL, new WindowNode.Function(rank, ImmutableList.of(), Optional.empty(), DEFAULT_FRAME, false, false)), ImmutableSet.of(), 0);
        // Each group holds eight consecutive keys, spread over the scan
        int rows = 512 * 1024;
        PageSourceFactory scanRows = (_, _, memory) -> new FixedPageSource(
                range(0, 512)
                        .mapToObj(page -> range(page * 1024, (page + 1) * 1024).mapToObj(row -> row * 7919L % rows).toList())
                        .map(keys -> new Page(createLongsBlock(keys), createStringsBlock(keys.stream().map(key -> String.valueOf(key / 8)).toList())))
                        .iterator(),
                0,
                memory);

        var spillSpace = new SpillSpaceTracker(DataSize.of(1, GIGABYTE));
        // Funds a merge pass, without which the window does not spill
        long headroomBytes = DataSize.of(16, MEGABYTE).toBytes();
        var headroom = new MaintenanceHeadroom(headroomBytes);
        var storage = new LocalSpillStorage(newDirectExecutorService(), TESTING_BLOCK_ENCODING_SERDE, new SpillerStats(), ImmutableList.of(spillPath), 1.0, NONE, false);
        var task = new AtomicReference<TaskContext>();
        var partitioning = new PartitioningHandle(Optional.of(TEST_CATALOG_HANDLE), Optional.of(new TpchTransactionHandle()), new TpchPartitioningHandle("orders", 15000));
        List<Page> output = runScheduledHashReaders(
                fragment(window, partitioning, ImmutableList.of(TABLE_SCAN_NODE_ID)),
                createTestingV2Planner(pageSourceProvider(scanRows), new TaskManagerConfig().setV2SpillMaxMergeFanIn(2), storage),
                (state, executor) -> {
                    var query = new QueryContext(new QueryId("test_query"), DataSize.of(8, MEGABYTE), new MemoryPool(DataSize.of(64, MEGABYTE)), new TestingGcMonitor(), directExecutor(), DriverYieldScanner.NOOP, executor, DataSize.of(1, GIGABYTE), spillSpace, headroom);
                    task.set(query.addV2TaskContext(state, ImmutableMap.of(), session, () -> {}, true, true, SPILL_AT_BUDGET));
                    return task.get();
                },
                ImmutableList.of(new SplitAssignment(TABLE_SCAN_NODE_ID, ImmutableSet.of(SPLIT), true)),
                List.of(1));

        var keys = new BitSet(rows);
        for (Page page : output) {
            for (int position = 0; position < page.getPositionCount(); position++) {
                long key = BIGINT.getLong(page.getBlock(0), position);
                keys.set(toIntExact(key));
                assertThat(BIGINT.getLong(page.getBlock(2), position)).isEqualTo(8 - key % 8);
            }
        }
        assertThat(keys.cardinality()).isEqualTo(rows);
        assertThat(output.stream().mapToInt(Page::getPositionCount).sum()).isEqualTo(rows);
        var metrics = task.get().getTaskStats().pipelines().getFirst().getOperatorSummaries().stream()
                .filter(operator -> operator.getOperatorType().equals("WindowOperator"))
                .collect(onlyElement())
                .getMetrics().getMetrics();
        assertThat(((LongCount) metrics.get("Spill runs written")).getTotal()).isGreaterThan(1);
        assertThat(listFiles(spillPath)).isEmpty();
        assertThat(spillSpace.getCurrentBytes()).isZero();
        assertThat(headroom.availableBytes()).isEqualTo(headroomBytes);
    }

    @Test
    void testJoinFilterOnRepeatedKeys()
            throws Exception
    {
        var session = Session.builder(TEST_SESSION).setSystemProperty(TASK_CONCURRENCY, "4").build();
        var builder = new PlanBuilder(new PlanNodeIdAllocator(), PLANNER_CONTEXT, session);
        var key = new Symbol(BIGINT, "key");
        var payload = new Symbol(BIGINT, "payload");
        var values = new ValuesNode(new PlanNodeId("values"), ImmutableList.of(FIRST, SECOND), ImmutableList.of(row(7, 42L), row(8, 42L)));
        var probe = new ProjectNode(new PlanNodeId("probe"), values, Assignments.of(FIRST, FIRST.toSymbolReference(), SECOND, new Constant(BIGINT, 42L)));
        var rows = new ValuesNode(new PlanNodeId("build"), ImmutableList.of(payload, key), ImmutableList.of(row(8, 42L), row(9, 42L)));
        var build = partitionedExchange(new PlanNodeId("hash"), LOCAL, rows, ImmutableList.of(key));
        var clause = new EquiJoinClause(SECOND, key);
        var filter = comparison(LESS_THAN, FIRST.toSymbolReference(), payload.toSymbolReference());
        var join = builder.join(INNER, probe, build, ImmutableList.of(clause), ImmutableList.of(), ImmutableList.of(payload), Optional.of(filter));
        var marker = createDynamicFilterExpression(PLANNER_CONTEXT.getMetadata(), getCharVarcharCoercion(session), DYNAMIC_FILTER_SOURCE_ID, BIGINT, FIRST.toSymbolReference());
        assertThat(prepare(session, fragment(builder.join(INNER, probe, build, and(marker, filter), clause)))).isInstanceOf(Declined.class);
        assertThat(prepare(session, fragment(builder.join(LEFT, probe, build, filter, clause)))).isInstanceOf(Declined.class);
        // A join that may spill runs on V2 too
        Session spill = Session.builder(session).setSystemProperty(SPILL_ENABLED, "true").build();
        for (Session joining : List.of(session, spill)) {
            var result = getOnlyElement(runScheduledHashReaders(joining, fragment(join)));
            assertThat(result.getChannelCount()).isOne();
            assertThat(range(0, result.getPositionCount()).mapToLong(i -> BIGINT.getLong(result.getBlock(0), i))).containsExactlyInAnyOrder(8L, 9L, 9L);
        }
    }

    @Test
    void testSpilledJoin(@TempDir Path spillPath)
            throws Exception
    {
        // The build does not fit the query's budget. The join spills build partitions and the probe rows
        // that hash to them, then reloads each spilled partition to join those rows.
        var session = Session.builder(TEST_SESSION)
                .setSystemProperty(TASK_CONCURRENCY, "4")
                .setSystemProperty(SPILL_ENABLED, "true")
                .build();
        var builder = new PlanBuilder(new PlanNodeIdAllocator(), PLANNER_CONTEXT, session);
        var payload = new Symbol(BIGINT, "payload");
        var scan = builder.tableScan(table -> table.setTableHandle(TEST_TABLE_HANDLE)
                .setNodeId(TABLE_SCAN_NODE_ID)
                .setSymbols(ImmutableList.of(FIRST, payload))
                .setAssignmentsForSymbols(ImmutableList.of(FIRST, payload)));
        var build = partitionedExchange(new PlanNodeId("hash"), LOCAL, scan, ImmutableList.of(FIRST));
        var probe = new ValuesNode(new PlanNodeId("probe"), ImmutableList.of(SYMBOL, SECOND), range(0, 256).mapToObj(i -> (Expression) row(i * 256L, (long) i)).toList());
        var join = builder.join(INNER, probe, build, ImmutableList.of(new EquiJoinClause(SYMBOL, FIRST)), ImmutableList.of(SECOND), ImmutableList.of(payload), Optional.empty())
                .withSpillable(true);
        // 64k build rows, each key once with its negation as the payload, made a page at a time as the scan reads them
        PageSourceFactory buildRows = (_, _, memory) -> new FixedPageSource(
                range(0, 64)
                        .mapToObj(page -> new Page(createLongsBlock(range(page * 1024, (page + 1) * 1024).mapToObj(Long::valueOf).toList()), createLongsBlock(range(page * 1024, (page + 1) * 1024).mapToObj(key -> (long) -key).toList())))
                        .iterator(),
                0,
                memory);

        var spillSpace = new SpillSpaceTracker(DataSize.of(1, GIGABYTE));
        var headroom = new MaintenanceHeadroom(DataSize.of(2, MEGABYTE).toBytes());
        var storage = new LocalSpillStorage(newDirectExecutorService(), TESTING_BLOCK_ENCODING_SERDE, new SpillerStats(), ImmutableList.of(spillPath), 1.0, NONE, false);
        var task = new AtomicReference<TaskContext>();
        List<Page> output = runScheduledHashReaders(
                fragment(join, SOURCE_DISTRIBUTION, ImmutableList.of(TABLE_SCAN_NODE_ID)),
                // A small local exchange keeps the scan from running ahead of the build drivers
                createTestingV2Planner(pageSourceProvider(buildRows), new TaskManagerConfig().setMaxLocalExchangeBufferSize(DataSize.of(64, KILOBYTE)), storage),
                (state, executor) -> {
                    var query = new QueryContext(new QueryId("test_query"), DataSize.of(2, MEGABYTE), new MemoryPool(DataSize.of(64, MEGABYTE)), new TestingGcMonitor(), directExecutor(), DriverYieldScanner.NOOP, executor, DataSize.of(1, GIGABYTE), spillSpace, headroom);
                    task.set(query.addV2TaskContext(state, ImmutableMap.of(), session, () -> {}, true, true, SPILL_AT_BUDGET));
                    return task.get();
                },
                ImmutableList.of(new SplitAssignment(TABLE_SCAN_NODE_ID, ImmutableSet.of(SPLIT), true)));

        assertThat(task.get().getTaskStats().spilledDataSize().toBytes()).isPositive();
        assertEqualsIgnoreOrder(
                output.stream().flatMap(page -> range(0, page.getPositionCount()).mapToObj(position -> List.of(BIGINT.getLong(page.getBlock(0), position), BIGINT.getLong(page.getBlock(1), position)))).toList(),
                range(0, 256).mapToObj(i -> List.of((long) i, -256L * i)).toList());
        assertThat(listFiles(spillPath)).isEmpty();
        assertThat(spillSpace.getCurrentBytes()).isZero();
    }

    @Test
    void testMidProbeEvictedJoin(@TempDir Path spillPath)
            throws Exception
    {
        // The build fits below the query's budget with zero build spills. Once probing starts,
        // probe-side scan memory pushes past the hard cap, evicting lent build partitions
        // mid-probe so the query completes with exact parity instead of failing at the cap.
        var session = Session.builder(TEST_SESSION)
                .setSystemProperty(TASK_CONCURRENCY, "4")
                .setSystemProperty(SPILL_ENABLED, "true")
                .build();
        var builder = new PlanBuilder(new PlanNodeIdAllocator(), PLANNER_CONTEXT, session);
        var payload = new Symbol(BIGINT, "payload");
        var probePad = new Symbol(BIGINT, "probe_pad");
        var probeScanId = new PlanNodeId("probe_scan");
        var buildScan = builder.tableScan(table -> table.setTableHandle(TEST_TABLE_HANDLE)
                .setNodeId(TABLE_SCAN_NODE_ID)
                .setSymbols(ImmutableList.of(FIRST, payload))
                .setAssignmentsForSymbols(ImmutableList.of(FIRST, payload)));
        var build = partitionedExchange(new PlanNodeId("build_hash"), LOCAL, buildScan, ImmutableList.of(FIRST));
        var probeScan = builder.tableScan(table -> table.setTableHandle(TEST_TABLE_HANDLE)
                .setNodeId(probeScanId)
                .setSymbols(ImmutableList.of(SYMBOL, SECOND, probePad))
                .setAssignmentsForSymbols(ImmutableList.of(SYMBOL, SECOND, probePad)));
        var join = builder.join(INNER, probeScan, build, ImmutableList.of(new EquiJoinClause(SYMBOL, FIRST)), ImmutableList.of(SECOND), ImmutableList.of(payload), Optional.empty())
                .withSpillable(true);

        var spillSpace = new SpillSpaceTracker(DataSize.of(1, GIGABYTE));
        var headroom = new MaintenanceHeadroom(DataSize.of(2, MEGABYTE).toBytes());
        var storage = new LocalSpillStorage(newDirectExecutorService(), TESTING_BLOCK_ENCODING_SERDE, new SpillerStats(), ImmutableList.of(spillPath), 1.0, NONE, false);
        var task = new AtomicReference<TaskContext>();
        PageSourceFactory sources = (columns, _, memory) -> {
            if (columns.size() == 2) {
                return new FixedPageSource(
                        range(0, 64)
                                .mapToObj(page -> new Page(
                                        createLongsBlock(range(page * 1024, (page + 1) * 1024).mapToObj(Long::valueOf).toList()),
                                        createLongsBlock(range(page * 1024, (page + 1) * 1024).mapToObj(key -> (long) -key).toList())))
                                .iterator(),
                        0,
                        memory);
            }
            // Page 0 blocks in HashJoinOperator.prepareProbe until the build finishes in memory and lends.
            // Page 1 then pushes connector memory past the hard cap, forcing mid-probe eviction.
            var probePageIndex = new AtomicInteger();
            return new FixedPageSource(
                    range(0, 8)
                            .mapToObj(page -> new Page(
                                    createLongsBlock(range(page * 1024, (page + 1) * 1024).mapToObj(i -> (long) ((i * 3) % 65_536)).toList()),
                                    createLongsBlock(range(page * 1024, (page + 1) * 1024).mapToObj(Long::valueOf).toList()),
                                    createLongsBlock(range(page * 1024, (page + 1) * 1024).mapToObj(_ -> 0L).toList())))
                            .iterator(),
                    0,
                    memory)
            {
                @Override
                public SourcePage getNextSourcePage()
                {
                    if (probePageIndex.getAndIncrement() == 1) {
                        memory.setBytes(DataSize.of(5, MEGABYTE).toBytes());
                        memory.waitForMemory();
                    }
                    return super.getNextSourcePage();
                }

                @Override
                public void close()
                {
                    memory.setBytes(0);
                    super.close();
                }
            };
        };

        List<Page> output = runScheduledHashReaders(
                fragment(join, SOURCE_DISTRIBUTION, ImmutableList.of(TABLE_SCAN_NODE_ID, probeScanId)),
                createTestingV2Planner(pageSourceProvider(sources), new TaskManagerConfig().setMaxLocalExchangeBufferSize(DataSize.of(64, KILOBYTE)), storage),
                (state, executor) -> {
                    // 6 MiB fits the ~2 MiB build in memory, then 5 MiB probe pressure forces mid-probe eviction
                    var query = new QueryContext(new QueryId("test_query"), DataSize.of(6, MEGABYTE), new MemoryPool(DataSize.of(64, MEGABYTE)), new TestingGcMonitor(), directExecutor(), DriverYieldScanner.NOOP, executor, DataSize.of(1, GIGABYTE), spillSpace, headroom);
                    task.set(query.addV2TaskContext(state, ImmutableMap.of(), session, () -> {}, true, true, SPILL_AT_BUDGET));
                    return task.get();
                },
                ImmutableList.of(
                        new SplitAssignment(TABLE_SCAN_NODE_ID, ImmutableSet.of(SPLIT), true),
                        new SplitAssignment(probeScanId, ImmutableSet.of(new ScheduledSplit(2, probeScanId, SPLIT.split())), true)),
                // The probe split replays the evicted partitions on one more driver
                List.of(1, 4, 1, 1));

        var buildSpilled = task.get().getTaskStats().pipelines().stream()
                .flatMap(pipeline -> pipeline.getOperatorSummaries().stream())
                .filter(operator -> operator.getOperatorType().equals("HashBuilderSink"))
                .mapToLong(operator -> operator.getMetrics().getMetrics().get("Spill runs written") instanceof LongCount c ? c.getTotal() : 0L)
                .sum();
        assertThat(buildSpilled).isZero();
        assertThat(task.get().getTaskStats().spilledDataSize().toBytes()).isPositive();
        assertEqualsIgnoreOrder(
                output.stream().flatMap(page -> range(0, page.getPositionCount()).mapToObj(position -> List.of(BIGINT.getLong(page.getBlock(0), position), BIGINT.getLong(page.getBlock(1), position)))).toList(),
                range(0, 8 * 1024).mapToObj(i -> List.of((long) i, (long) -((i * 3) % 65_536))).toList());
        assertThat(listFiles(spillPath)).isEmpty();
        assertThat(spillSpace.getCurrentBytes()).isZero();
    }

    @ParameterizedTest
    @CsvSource({"1, 2", "2, 2", "1, 64"})
    void testSplitDrivenJoinSpill(int joins, int budgetMegabytes, @TempDir Path spillPath)
            throws Exception
    {
        // The probe's splits outnumber the task's one leaf slot, so a probe split cannot wait for the
        // others to replay the build partitions that do not fit the budget. Each join sets its spilled
        // probe rows aside for one replay driver, which the join binds whether or not it spills.
        var builder = new PlanBuilder(new PlanNodeIdAllocator(), PLANNER_CONTEXT, TEST_SESSION);
        PlanNode root = builder.join(
                INNER,
                scan(builder, PROBE_SCAN, PROBE_KEY, PROBE_ROW),
                joinBuild(builder, "build", BUILD_KEY, BUILD_ROW),
                ImmutableList.of(new EquiJoinClause(PROBE_KEY, BUILD_KEY)),
                ImmutableList.of(PROBE_ROW),
                ImmutableList.of(BUILD_ROW),
                Optional.empty());
        List<List<Long>> expected = referenceJoin(range(0, PROBE_ROWS).mapToObj(row -> List.of((long) row)).toList(), row -> 16 * row.getFirst(), key -> -key);
        List<String> builds = List.of("build_scan");
        if (joins == 2) {
            root = builder.join(
                    INNER,
                    root,
                    joinBuild(builder, "upper", UPPER_KEY, UPPER_ROW),
                    ImmutableList.of(new EquiJoinClause(PROBE_ROW, UPPER_KEY)),
                    ImmutableList.of(PROBE_ROW, BUILD_ROW),
                    ImmutableList.of(UPPER_ROW),
                    Optional.empty());
            expected = referenceJoin(expected, List::getFirst, key -> 7 * key);
            builds = List.of("upper_scan", "build_scan");
        }
        var drivers = joins == 1 ? List.of(1, 4, 1, PROBE_SPLITS) : List.of(1, 4, 1, 4, 1, 1, PROBE_SPLITS);
        var stats = runSplitDrivenJoin(root, builds, budgetMegabytes, spillPath, drivers, expected);

        assertThat(stats.spilledDataSize().toBytes() > 0).isEqualTo(budgetMegabytes == 2);
        assertThat(operatorTypes(stats)).filteredOn("ReplayAndOuterSource"::equals).hasSize(joins);
    }

    @ParameterizedTest
    @ValueSource(ints = {2, 64})
    void testSplitDrivenJoinEarlyStopLimit(int budgetMegabytes, @TempDir Path spillPath)
            throws Exception
    {
        // A partial LIMIT above a split-driven join allows branch replay, and a final LIMIT above
        // a gather stops probe splits and replay early: closing Mode 2 without finish() must leave
        // no spill runs, spill space, or memory behind.
        var session = Session.builder(TEST_SESSION)
                .setSystemProperty(TASK_CONCURRENCY, "4")
                .setSystemProperty(SPILL_ENABLED, "true")
                .build();
        var builder = new PlanBuilder(new PlanNodeIdAllocator(), PLANNER_CONTEXT, session);
        PlanNode join = builder.join(
                INNER,
                scan(builder, PROBE_SCAN, PROBE_KEY, PROBE_ROW),
                joinBuild(builder, "build", BUILD_KEY, BUILD_ROW),
                ImmutableList.of(new EquiJoinClause(PROBE_KEY, BUILD_KEY)),
                ImmutableList.of(PROBE_ROW),
                ImmutableList.of(BUILD_ROW),
                Optional.empty());
        PlanNode partialLimit = new LimitNode(new PlanNodeId("partial_limit"), join, 32, true);
        PlanNode gather = gatheringExchange(new PlanNodeId("gather"), LOCAL, partialLimit);
        PlanNode finalLimit = new LimitNode(new PlanNodeId("final_limit"), gather, 32, false);

        var spillSpace = new SpillSpaceTracker(DataSize.of(1, GIGABYTE));
        var headroom = new MaintenanceHeadroom(DataSize.of(2, MEGABYTE).toBytes());
        var storage = new LocalSpillStorage(newDirectExecutorService(), TESTING_BLOCK_ENCODING_SERDE, new SpillerStats(), ImmutableList.of(spillPath), 1.0, NONE, false);
        var task = new AtomicReference<TaskContext>();
        List<SplitAssignment> splits = ImmutableList.of(
                new SplitAssignment(new PlanNodeId("build_scan"), ImmutableSet.of(new ScheduledSplit(0, new PlanNodeId("build_scan"), SPLIT.split())), true),
                new SplitAssignment(PROBE_SCAN, range(0, PROBE_SPLITS).mapToObj(split -> new ScheduledSplit(split, PROBE_SCAN, SPLIT.split())).collect(toImmutableSet()), true));
        List<Page> output = runScheduledHashReaders(
                fragment(finalLimit, SOURCE_DISTRIBUTION, ImmutableList.of(new PlanNodeId("build_scan"), PROBE_SCAN)),
                createTestingV2Planner(pageSourceProvider(scanJoinSources()), new TaskManagerConfig().setMaxLocalExchangeBufferSize(DataSize.of(64, KILOBYTE)), storage),
                (state, executor) -> {
                    var query = new QueryContext(new QueryId("test_query"), DataSize.of(budgetMegabytes, MEGABYTE), new MemoryPool(DataSize.of(256, MEGABYTE)), new TestingGcMonitor(), directExecutor(), DriverYieldScanner.NOOP, executor, DataSize.of(1, GIGABYTE), spillSpace, headroom);
                    task.set(query.addV2TaskContext(state, ImmutableMap.of(), session, () -> {}, true, true, SPILL_AT_BUDGET));
                    return task.get();
                },
                splits,
                null,
                _ -> {});

        List<List<Long>> rows = output.stream()
                .flatMap(page -> range(0, page.getPositionCount()).mapToObj(position -> List.of(BIGINT.getLong(page.getBlock(0), position), BIGINT.getLong(page.getBlock(1), position))))
                .toList();
        List<List<Long>> validRows = referenceJoin(range(0, PROBE_ROWS).mapToObj(row -> List.of((long) row)).toList(), row -> 16 * row.getFirst(), key -> -key);
        assertThat(rows).hasSize(32);
        assertThat(ImmutableSet.copyOf(rows)).hasSize(32);
        assertThat(validRows).containsAll(rows);
        assertThat(operatorTypes(task.get().getTaskStats())).filteredOn("ReplayAndOuterSource"::equals).hasSize(1);
        assertThat(listFiles(spillPath)).isEmpty();
        assertThat(spillSpace.getCurrentBytes()).isZero();
    }

    @ParameterizedTest
    @ValueSource(ints = {2, 64})
    void testStagedBuildWithBranchReplayProducer(int budgetMegabytes, @TempDir Path spillPath)
            throws Exception
    {
        // A staged build whose producer is a split-driven join attaches the build's staging sink to
        // both the main probe splits and the join's ReplayAndOuterSource branch.
        var builder = new PlanBuilder(new PlanNodeIdAllocator(), PLANNER_CONTEXT, TEST_SESSION);
        PlanNode innerJoin = builder.join(
                INNER,
                scan(builder, PROBE_SCAN, PROBE_KEY, PROBE_ROW),
                joinBuild(builder, "build", BUILD_KEY, BUILD_ROW),
                ImmutableList.of(new EquiJoinClause(PROBE_KEY, BUILD_KEY)),
                ImmutableList.of(PROBE_ROW),
                ImmutableList.of(BUILD_ROW),
                Optional.empty());
        var outerProbe = new ValuesNode(
                new PlanNodeId("outer_probe"),
                ImmutableList.of(UPPER_KEY, UPPER_ROW),
                range(0, 64).mapToObj(i -> (Expression) row(64L * i, (long) i)).toList());
        PlanNode root = builder.join(
                INNER,
                outerProbe,
                partitionedExchange(new PlanNodeId("outer_build_hash"), LOCAL, innerJoin, ImmutableList.of(PROBE_ROW)),
                ImmutableList.of(new EquiJoinClause(UPPER_KEY, PROBE_ROW)),
                ImmutableList.of(UPPER_ROW),
                ImmutableList.of(BUILD_ROW),
                Optional.empty());

        List<List<Long>> expected = range(0, 64).mapToObj(i -> List.of((long) i, -16L * 64 * i)).toList();
        // Pipeline drivers: inner build scan (1), inner finalizer (4), inner ReplayAndOuterSource (1),
        // inner probe splits (6), outer finalizer (4), outer probe (1)
        TaskStats stats = runSplitDrivenJoin(root, List.of("build_scan"), budgetMegabytes, spillPath, List.of(1, 4, 1, PROBE_SPLITS, 4, 1), expected);
        assertThat(stats.spilledDataSize().toBytes() > 0).isEqualTo(budgetMegabytes == 2);
        assertThat(operatorTypes(stats)).filteredOn("ReplayAndOuterSource"::equals).hasSize(1);
        assertThat(operatorTypes(stats)).filteredOn("HashBuildFinalizer"::equals).hasSize(2);
    }

    @ParameterizedTest
    @CsvSource({"FULL, INNER, true", "FULL, FULL, true", "FULL, FULL, false", "INNER, FULL, true"})
    void testFullJoinChains(JoinType firstType, JoinType secondType, boolean spill, @TempDir Path spillPath)
            throws Exception
    {
        // A join above a FULL join runs on both the main probe drivers and the FULL join's outer
        // driver, so it replays on a branch driver instead of parking the main drivers on
        // probesPublished (which would deadlock the outer driver). A FULL join above an INNER join
        // keeps fixed in-driver replay plus LookupOuterSource.
        var session = Session.builder(TEST_SESSION)
                .setSystemProperty(TASK_CONCURRENCY, "4")
                .setSystemProperty(SPILL_ENABLED, "true")
                .build();
        var builder = new PlanBuilder(new PlanNodeIdAllocator(), PLANNER_CONTEXT, session);
        var probeRemoteId = new PlanNodeId("probe_remote");
        var build1RemoteId = new PlanNodeId("build1_remote");
        var build2RemoteId = new PlanNodeId("build2_remote");
        var probeRemote = new RemoteSourceNode(probeRemoteId, new PlanFragmentId("probe"), ImmutableList.of(PROBE_KEY, PROBE_ROW), Optional.empty(), REPARTITION, RetryPolicy.NONE);
        var build1Remote = new RemoteSourceNode(build1RemoteId, new PlanFragmentId("build1"), ImmutableList.of(BUILD_KEY, BUILD_ROW), Optional.empty(), REPARTITION, RetryPolicy.NONE);
        var build2Remote = new RemoteSourceNode(build2RemoteId, new PlanFragmentId("build2"), ImmutableList.of(UPPER_KEY, UPPER_ROW), Optional.empty(), REPARTITION, RetryPolicy.NONE);
        var build1 = partitionedExchange(new PlanNodeId("build1_hash"), LOCAL, build1Remote, ImmutableList.of(BUILD_KEY));
        var build2 = partitionedExchange(new PlanNodeId("build2_hash"), LOCAL, build2Remote, ImmutableList.of(UPPER_KEY));
        var firstJoin = builder.join(
                firstType,
                probeRemote,
                build1,
                ImmutableList.of(new EquiJoinClause(PROBE_KEY, BUILD_KEY)),
                ImmutableList.of(PROBE_ROW),
                ImmutableList.of(BUILD_KEY, BUILD_ROW),
                Optional.empty(),
                Optional.of(DistributionType.PARTITIONED),
                ImmutableMap.of());
        var secondJoin = builder.join(
                secondType,
                firstJoin,
                build2,
                ImmutableList.of(new EquiJoinClause(BUILD_KEY, UPPER_KEY)),
                ImmutableList.of(PROBE_ROW, BUILD_ROW),
                ImmutableList.of(UPPER_ROW),
                Optional.empty(),
                Optional.of(DistributionType.PARTITIONED),
                ImmutableMap.of());

        int probeCount = 1024;
        int buildCount = 64_000;
        var probeTask = new TaskId(new StageId("test_query", 1), 0, 0);
        var build1Task = new TaskId(new StageId("test_query", 2), 0, 0);
        var build2Task = new TaskId(new StageId("test_query", 3), 0, 0);
        LoadingCache<TaskId, TestingTaskBuffer> upstream = buildNonEvictableCacheWithWeakInvalidateAll(
                CacheBuilder.newBuilder(), CacheLoader.from(TestingTaskBuffer::new));
        List<Page> probePages = ImmutableList.of(new Page(
                createLongsBlock(range(0, probeCount).mapToObj(Long::valueOf).toList()),
                createLongsBlock(range(0, probeCount).mapToObj(Long::valueOf).toList())));
        boolean holdProbe = spill && firstType == FULL && secondType == FULL;
        if (!holdProbe) {
            upstream.getUnchecked(probeTask).addPages(probePages, true);
        }
        upstream.getUnchecked(build1Task).addPages(
                range(0, buildCount / 1000).mapToObj(page -> new Page(
                        createLongsBlock(range(page * 1000, (page + 1) * 1000).mapToObj(i -> 2L * i).toList()),
                        createLongsBlock(range(page * 1000, (page + 1) * 1000).mapToObj(i -> -2L * i).toList()))).toList(),
                true);
        upstream.getUnchecked(build2Task).addPages(
                range(0, buildCount / 1000).mapToObj(page -> new Page(
                        createLongsBlock(range(page * 1000, (page + 1) * 1000).mapToObj(i -> 4L * i).toList()),
                        createLongsBlock(range(page * 1000, (page + 1) * 1000).mapToObj(i -> 28L * i).toList()))).toList(),
                true);

        var drivers = firstType == FULL ? List.of(4, 4, 4, 4, 1, 1, 4) : List.of(4, 4, 4, 4, 1, 4);
        List<SplitAssignment> splits = ImmutableList.of(
                remoteSplitAssignment(probeRemoteId, probeTask),
                remoteSplitAssignment(build1RemoteId, build1Task),
                remoteSplitAssignment(build2RemoteId, build2Task));
        var task = new AtomicReference<TaskContext>();
        // Built FULL partitions are non-evictable once lent and lend without waiting for a probe:
        // when both joins are FULL, build under 1 MiB so both spill, then restore 4 MiB before probing.
        Consumer<TaskContext> releaseProbe = taskContext -> {
            if (!holdProbe) {
                return;
            }
            assertEventually(() -> {
                if (taskContext.getState() != TaskState.RUNNING) {
                    return;
                }
                int finishedFinalizers = taskContext.getTaskStats().pipelines().stream()
                        .filter(pipeline -> pipeline.getOperatorSummaries().stream()
                                .anyMatch(operator -> operator.getOperatorType().equals("HashBuildFinalizer")))
                        .mapToInt(PipelineStats::getCompletedDrivers)
                        .sum();
                assertThat(finishedFinalizers).isEqualTo(8);
            });
            taskContext.getQueryContext().getDynamicQueryBudget().orElseThrow()
                    .setBudget(DataSize.of(4, MEGABYTE).toBytes(), ROUTINE);
            upstream.getUnchecked(probeTask).addPages(probePages, true);
        };
        List<Page> output = runRemoteSpillFragment(
                session,
                fragment(secondJoin, FIXED_HASH_DISTRIBUTION, ImmutableList.of()),
                upstream,
                splits,
                holdProbe ? 4 : (spill ? 3 : 64),
                holdProbe ? 1 : (spill ? 3 : 64),
                spillPath,
                drivers,
                task,
                releaseProbe);

        TaskStats stats = task.get().getTaskStats();
        assertThat(stats.spilledDataSize().toBytes() > 0).isEqualTo(spill);
        List<String> operators = operatorTypes(stats);
        assertThat(operators).filteredOn("LookupOuterSource"::equals).hasSize(1);
        assertThat(operators).filteredOn("ReplayAndOuterSource"::equals).hasSize(firstType == FULL ? 1 : 0);

        Map<List<Long>, Integer> expected = new HashMap<>();
        long build1Limit = 2L * buildCount;
        long build2Limit = 4L * buildCount;
        for (long key = 0; key < probeCount; key++) {
            if (key % 2 == 0) {
                if (key % 4 == 0) {
                    expected.merge(Arrays.asList(key, -key, 7L * key), 1, Integer::sum);
                }
                else if (secondType == FULL) {
                    expected.merge(Arrays.asList(key, -key, null), 1, Integer::sum);
                }
            }
            else if (firstType == FULL && secondType == FULL) {
                expected.merge(Arrays.asList(key, null, null), 1, Integer::sum);
            }
        }
        if (firstType == FULL) {
            for (long key = probeCount; key < build1Limit; key += 2) {
                if (key % 4 == 0) {
                    expected.merge(Arrays.asList(null, -key, 7L * key), 1, Integer::sum);
                }
                else if (secondType == FULL) {
                    expected.merge(Arrays.asList(null, -key, null), 1, Integer::sum);
                }
            }
        }
        if (secondType == FULL) {
            long firstUnmatchedBuild2 = firstType == FULL ? build1Limit : probeCount;
            for (long key = firstUnmatchedBuild2; key < build2Limit; key += 4) {
                expected.merge(Arrays.asList(null, null, 7L * key), 1, Integer::sum);
            }
        }
        Map<List<Long>, Integer> actual = new HashMap<>();
        for (Page page : output) {
            for (int pos = 0; pos < page.getPositionCount(); pos++) {
                List<Long> row = Arrays.asList(
                        page.getBlock(0).isNull(pos) ? null : BIGINT.getLong(page.getBlock(0), pos),
                        page.getBlock(1).isNull(pos) ? null : BIGINT.getLong(page.getBlock(1), pos),
                        page.getBlock(2).isNull(pos) ? null : BIGINT.getLong(page.getBlock(2), pos));
                actual.merge(row, 1, Integer::sum);
            }
        }
        assertThat(actual).isEqualTo(expected);
    }

    private enum GuardCase
    {
        // Top-down reliesOnArrivalOrder on a FIXED probe: AssignUniqueId -> chained joins -> StreamingAggregation
        STREAMING_AGGREGATION,
        // Top-down reliesOnArrivalOrder on a FIXED probe: Values -> Join -> RowNumber
        ROW_NUMBER,
        // Top-down reliesOnArrivalOrder on a FIXED probe: Values -> Join -> pre-grouped PatternRecognition
        PATTERN_RECOGNITION,
        // Bottom-up ordered probe on a FIXED probe: Values -> Sort -> Join
        SORTED_PROBE,
        // Non-branch-safe consumer above a split-driven join: TableScan -> Join -> partial Sort
        NON_BRANCH_CONSUMER,
        // PER_SPLIT SINGLE aggregation above a split-driven scan join
        PER_SPLIT_AGGREGATION,
    }

    @ParameterizedTest
    @EnumSource(GuardCase.class)
    void testGuardedJoinDoesNotSpill(GuardCase guardCase, @TempDir Path spillPath)
            throws Exception
    {
        // Each guard disables join spill independently: the plan finishes with zero spill and exact
        // results at 64 MiB, and fails at 1 MiB instead of spilling its ~2 MiB build.
        var session = Session.builder(TEST_SESSION)
                .setSystemProperty(TASK_CONCURRENCY, "4")
                .setSystemProperty(SPILL_ENABLED, "true")
                .build();
        var builder = new PlanBuilder(new PlanNodeIdAllocator(), PLANNER_CONTEXT, session);
        if (guardCase == GuardCase.PER_SPLIT_AGGREGATION) {
            verifyPerSplitGuard(session, builder, spillPath);
            return;
        }
        boolean splitDriven = guardCase == GuardCase.NON_BRANCH_CONSUMER;
        int fixedProbeRows = 64;
        PlanNode fixedProbe = new ValuesNode(
                new PlanNodeId("probe_values"),
                ImmutableList.of(PROBE_KEY, PROBE_ROW),
                range(0, fixedProbeRows).mapToObj(i -> (Expression) row(16L * i, (long) i)).toList());
        var unique = new Symbol(BIGINT, "unique");
        var rowNumber = new Symbol(BIGINT, "rn");
        PlanNode probeInput = switch (guardCase) {
            case STREAMING_AGGREGATION -> new AssignUniqueId(new PlanNodeId("assign"), fixedProbe, unique);
            case SORTED_PROBE -> new SortNode(new PlanNodeId("sort"), fixedProbe, new OrderingScheme(ImmutableList.of(PROBE_ROW), ImmutableMap.of(PROBE_ROW, DESC_NULLS_FIRST)), false);
            case ROW_NUMBER, PATTERN_RECOGNITION -> fixedProbe;
            case NON_BRANCH_CONSUMER -> scan(builder, PROBE_SCAN, PROBE_KEY, PROBE_ROW);
            case PER_SPLIT_AGGREGATION -> throw new AssertionError();
        };
        List<Symbol> probeOutputs = guardCase == GuardCase.STREAMING_AGGREGATION ? ImmutableList.of(unique, PROBE_ROW) : ImmutableList.of(PROBE_ROW);
        PlanNode root = builder.join(
                INNER,
                probeInput,
                joinBuild(builder, "build", BUILD_KEY, BUILD_ROW),
                ImmutableList.of(new EquiJoinClause(PROBE_KEY, BUILD_KEY)),
                probeOutputs,
                ImmutableList.of(BUILD_ROW),
                Optional.empty());
        int probeCount = splitDriven ? PROBE_ROWS : fixedProbeRows;
        List<List<Long>> expected = referenceJoin(range(0, probeCount).mapToObj(row -> List.of((long) row)).toList(), row -> 16 * row.getFirst(), key -> -key);
        List<String> builds = List.of("build_scan");
        List<Integer> drivers = switch (guardCase) {
            case STREAMING_AGGREGATION -> {
                var join2 = builder.join(
                        INNER,
                        root,
                        joinBuild(builder, "upper", UPPER_KEY, UPPER_ROW),
                        ImmutableList.of(new EquiJoinClause(PROBE_ROW, UPPER_KEY)),
                        ImmutableList.of(unique, PROBE_ROW, BUILD_ROW),
                        ImmutableList.of(UPPER_ROW),
                        Optional.empty());
                var keys = ImmutableList.of(PROBE_ROW, BUILD_ROW, UPPER_ROW, unique);
                root = new AggregationNode(new PlanNodeId("distinct"), join2, ImmutableMap.of(), singleGroupingSet(keys), keys, Step.SINGLE, Optional.empty());
                expected = referenceJoin(expected, List::getFirst, key -> 7 * key);
                builds = List.of("upper_scan", "build_scan");
                yield List.of(1, 4, 1, 4, 1);
            }
            case ROW_NUMBER -> {
                root = new RowNumberNode(new PlanNodeId("row_number"), root, ImmutableList.of(), true, rowNumber, Optional.empty());
                yield List.of(1, 4, 1);
            }
            case PATTERN_RECOGNITION -> {
                root = patternNode("pattern", root, new DataOrganizationSpecification(ImmutableList.of(PROBE_ROW), Optional.empty()), ImmutableSet.of(PROBE_ROW), ImmutableMap.of(), Optional.empty(), ALL_SHOW_EMPTY);
                yield List.of(1, 4, 1);
            }
            case SORTED_PROBE -> List.of(1, 4, 1);
            case NON_BRANCH_CONSUMER -> {
                root = new SortNode(new PlanNodeId("partial_sort"), root, new OrderingScheme(ImmutableList.of(PROBE_ROW), ImmutableMap.of(PROBE_ROW, ASC_NULLS_LAST)), true);
                yield List.of(1, 4, PROBE_SPLITS);
            }
            case PER_SPLIT_AGGREGATION -> throw new AssertionError();
        };
        List<List<Long>> baseExpected = expected;
        List<List<Long>> expectedRows = guardCase == GuardCase.ROW_NUMBER
                ? range(0, baseExpected.size()).mapToObj(i -> Stream.concat(baseExpected.get(i).stream(), Stream.of(i + 1L)).toList()).toList()
                : baseExpected;
        TaskStats stats = runGuardedJoin(root, builds, splitDriven, 64, spillPath, drivers, expectedRows, guardCase == GuardCase.SORTED_PROBE);
        assertThat(stats.spilledDataSize().toBytes()).isZero();
        assertThat(operatorTypes(stats)).doesNotContain("ReplayAndOuterSource");

        // Tight budget below the ~2 MiB build: the guarded join cannot spill and must fail at its budget
        assertGuardedJoinFailsAtBudget(root, builds, splitDriven, 1, spillPath);
    }

    private static void verifyPerSplitGuard(Session session, PlanBuilder builder, Path spillPath)
            throws Exception
    {
        DecimalType priceType = createDecimalType(18, 2);
        var price = new Symbol(priceType, "price");
        var probeColumns = ImmutableList.of(PROBE_KEY, price);
        var probeScan = builder.tableScan(table -> table
                .setTableHandle(TEST_TABLE_HANDLE)
                .setNodeId(PROBE_SCAN)
                .setSymbols(probeColumns)
                .setAssignmentsForSymbols(probeColumns)
                .setUseConnectorNodePartitioning(Optional.of(true)));
        var dfMarker = createDynamicFilterExpression(PLANNER_CONTEXT.getMetadata(), getCharVarcharCoercion(session), DYNAMIC_FILTER_SOURCE_ID, BIGINT, PROBE_KEY.toSymbolReference());
        var probeFilter = new FilterNode(new PlanNodeId("probe_filter"), probeScan, dfMarker);
        var buildRemoteId = new PlanNodeId("per_split_build");
        var buildRemote = new RemoteSourceNode(buildRemoteId, new PlanFragmentId("per_split_build"), ImmutableList.of(BUILD_KEY, BUILD_ROW), Optional.empty(), REPARTITION, RetryPolicy.NONE);
        var build = partitionedExchange(new PlanNodeId("per_split_hash"), LOCAL, buildRemote, ImmutableList.of(BUILD_KEY));
        var join = builder.join(
                INNER,
                probeFilter,
                build,
                ImmutableList.of(new EquiJoinClause(PROBE_KEY, BUILD_KEY)),
                ImmutableList.of(PROBE_KEY, price),
                ImmutableList.of(BUILD_ROW),
                Optional.empty(),
                Optional.of(DistributionType.PARTITIONED),
                ImmutableMap.of(DYNAMIC_FILTER_SOURCE_ID, BUILD_KEY));
        var sum = PLANNER_CONTEXT.getMetadata().resolveBuiltinFunction(getCharVarcharCoercion(session), "sum", ImmutableList.of(priceType));
        var total = new Symbol(sum.signature().getReturnType(), "total");
        var single = new AggregationNode(
                new PlanNodeId("per_split_agg"),
                join,
                ImmutableMap.of(total, aggregate(sum, price)),
                singleGroupingSet(ImmutableList.of(PROBE_KEY, BUILD_ROW)),
                ImmutableList.of(),
                Step.SINGLE,
                Optional.empty());
        var fixed = new PartitioningHandle(Optional.of(TEST_CATALOG_HANDLE), Optional.of(new TpchTransactionHandle()), new TpchPartitioningHandle("orders", 15000));
        var planFragment = fragment(single, fixed, ImmutableList.of(PROBE_SCAN));

        var buildTask = new TaskId(new StageId("test_query", 1), 0, 0);
        LoadingCache<TaskId, TestingTaskBuffer> upstream = buildNonEvictableCacheWithWeakInvalidateAll(
                CacheBuilder.newBuilder(), CacheLoader.from(TestingTaskBuffer::new));
        upstream.getUnchecked(buildTask).addPages(
                range(0, toIntExact(BUILD_ROWS / 1024)).mapToObj(page -> new Page(
                        createLongsBlock(range(page * 1024, (page + 1) * 1024).mapToObj(Long::valueOf).toList()),
                        createLongsBlock(range(page * 1024, (page + 1) * 1024).mapToObj(key -> (long) -key).toList()))).toList(),
                true);
        // One split per disjoint key range so each split owns complete groups
        var splitCounter = new AtomicInteger();
        PageSourceFactory probeSource = (_, _, memory) -> {
            int start = splitCounter.getAndIncrement() * 16;
            return new FixedPageSource(
                    ImmutableList.of(new Page(
                            createLongsBlock(range(start, start + 16).mapToObj(i -> (long) (i / 2)).toList()),
                            createLongsBlock(range(start, start + 16).mapToObj(_ -> 100L).toList()))),
                    memory);
        };
        List<SplitAssignment> splits = ImmutableList.of(
                remoteSplitAssignment(buildRemoteId, buildTask),
                new SplitAssignment(PROBE_SCAN, range(0, 4).mapToObj(s -> new ScheduledSplit(s, PROBE_SCAN, SPLIT.split())).collect(toImmutableSet()), true));

        var task = new AtomicReference<TaskContext>();
        List<Page> output = runRemoteAndScanSpillFragment(session, planFragment, probeSource, upstream, splits, 64, spillPath, List.of(4, 4, 4), task);
        TaskStats stats = task.get().getTaskStats();
        assertThat(stats.spilledDataSize().toBytes()).isZero();
        assertThat(operatorTypes(stats)).doesNotContain("ReplayAndOuterSource");
        assertEqualsIgnoreOrder(
                toMaterializedResult(ImmutableList.of(BIGINT, BIGINT, sum.signature().getReturnType()), output).getMaterializedRows().stream()
                        .map(MaterializedRow::getFields)
                        .toList(),
                range(0, 32).mapToObj(k -> List.<Object>of((long) k, (long) -k, decimal("2.00", (DecimalType) sum.signature().getReturnType()))).toList());

        // Under a 1 MiB budget the guarded join cannot spill its ~2 MiB build and fails at the budget
        LoadingCache<TaskId, TestingTaskBuffer> tightUpstream = buildNonEvictableCacheWithWeakInvalidateAll(
                CacheBuilder.newBuilder(), CacheLoader.from(TestingTaskBuffer::new));
        tightUpstream.getUnchecked(buildTask).addPages(
                range(0, toIntExact(BUILD_ROWS / 1024)).mapToObj(page -> new Page(
                        createLongsBlock(range(page * 1024, (page + 1) * 1024).mapToObj(Long::valueOf).toList()),
                        createLongsBlock(range(page * 1024, (page + 1) * 1024).mapToObj(key -> (long) -key).toList()))).toList(),
                true);
        assertRemoteAndScanFailsAtBudget(session, planFragment, probeSource, tightUpstream, splits, 1, spillPath);
    }

    private static SplitAssignment remoteSplitAssignment(PlanNodeId nodeId, TaskId upstreamTaskId)
    {
        Split split = new Split(REMOTE_CATALOG_HANDLE, new RemoteSplit(new DirectExchangeInput(upstreamTaskId, "http://localhost/" + upstreamTaskId, "node-instance")));
        return new SplitAssignment(nodeId, ImmutableSet.of(new ScheduledSplit(0, nodeId, split)), true);
    }

    private static List<Page> runRemoteSpillFragment(
            Session session,
            PlanFragment fragment,
            LoadingCache<TaskId, TestingTaskBuffer> upstream,
            List<SplitAssignment> splits,
            int maxBudgetMegabytes,
            int initialBudgetMegabytes,
            Path spillPath,
            List<Integer> drivers,
            AtomicReference<TaskContext> taskRef,
            Consumer<TaskContext> onStart)
            throws Exception
    {
        return runRemoteAndScanSpillFragment(session, fragment, (_, _, memory) -> new FixedPageSource(ImmutableList.of(), memory), upstream, splits, maxBudgetMegabytes, initialBudgetMegabytes, spillPath, drivers, taskRef, onStart);
    }

    private static List<Page> runRemoteAndScanSpillFragment(
            Session session,
            PlanFragment fragment,
            PageSourceFactory scanFactory,
            LoadingCache<TaskId, TestingTaskBuffer> upstream,
            List<SplitAssignment> splits,
            int budgetMegabytes,
            Path spillPath,
            List<Integer> drivers,
            AtomicReference<TaskContext> taskRef)
            throws Exception
    {
        return runRemoteAndScanSpillFragment(session, fragment, scanFactory, upstream, splits, budgetMegabytes, budgetMegabytes, spillPath, drivers, taskRef, _ -> {});
    }

    private static List<Page> runRemoteAndScanSpillFragment(
            Session session,
            PlanFragment fragment,
            PageSourceFactory scanFactory,
            LoadingCache<TaskId, TestingTaskBuffer> upstream,
            List<SplitAssignment> splits,
            int maxBudgetMegabytes,
            int initialBudgetMegabytes,
            Path spillPath,
            List<Integer> drivers,
            AtomicReference<TaskContext> taskRef,
            Consumer<TaskContext> onStart)
            throws Exception
    {
        return withRemotePlanner(session, scanFactory, upstream, spillPath, (planner, spillSpace, headroom) -> {
            List<Page> output = runScheduledHashReaders(
                    fragment,
                    planner,
                    (state, executor) -> {
                        var query = new QueryContext(new QueryId("test_query"), DataSize.of(maxBudgetMegabytes, MEGABYTE), new MemoryPool(DataSize.of(256, MEGABYTE)), new TestingGcMonitor(), directExecutor(), DriverYieldScanner.NOOP, executor, DataSize.of(1, GIGABYTE), spillSpace, headroom);
                        taskRef.set(query.addV2TaskContext(state, ImmutableMap.of(), session, () -> {}, true, true, SPILL_AT_BUDGET));
                        if (initialBudgetMegabytes != maxBudgetMegabytes) {
                            query.getDynamicQueryBudget().orElseThrow().setBudget(DataSize.of(initialBudgetMegabytes, MEGABYTE).toBytes(), ROUTINE);
                        }
                        return taskRef.get();
                    },
                    splits,
                    drivers,
                    onStart);
            assertThat(listFiles(spillPath)).isEmpty();
            assertThat(spillSpace.getCurrentBytes()).isZero();
            return output;
        });
    }

    private static void assertRemoteAndScanFailsAtBudget(
            Session session,
            PlanFragment fragment,
            PageSourceFactory scanFactory,
            LoadingCache<TaskId, TestingTaskBuffer> upstream,
            List<SplitAssignment> splits,
            int budgetMegabytes,
            Path spillPath)
            throws Exception
    {
        withRemotePlanner(session, scanFactory, upstream, spillPath, (planner, spillSpace, headroom) -> {
            assertTaskFailsAtBudget(fragment, planner, session, splits, budgetMegabytes, spillSpace, headroom);
            assertThat(listFiles(spillPath)).isEmpty();
            assertThat(spillSpace.getCurrentBytes()).isZero();
            return null;
        });
    }

    @FunctionalInterface
    private interface RemotePlannerAction<T>
    {
        T run(V2LocalExecutionPlanner planner, SpillSpaceTracker spillSpace, MaintenanceHeadroom headroom)
                throws Exception;
    }

    private static <T> T withRemotePlanner(
            Session session,
            PageSourceFactory scanFactory,
            LoadingCache<TaskId, TestingTaskBuffer> upstream,
            Path spillPath,
            RemotePlannerAction<T> action)
            throws Exception
    {
        ExecutorService httpExecutor = newFixedThreadPool(2, daemonThreadsNamed("test-join-http-%s"));
        ScheduledExecutorService exchangeExecutor = newScheduledThreadPool(2, daemonThreadsNamed("test-join-exchange-%s"));
        var serde = createExchangePagesSerdeFactory(PLANNER_CONTEXT.getBlockEncodingSerde(), session);
        var http = new TestingHttpClient(new TestingExchangeHttpClientHandler(upstream, serde), httpExecutor);
        DirectExchangeClientSupplier clients = (_, _, _, memory, listener, _) -> new DirectExchangeClient(
                "localhost",
                DataIntegrityVerification.ABORT,
                new StreamingDirectExchangeBuffer(exchangeExecutor, DataSize.of(64, KILOBYTE)),
                DataSize.of(64, KILOBYTE),
                DataSize.of(128, KILOBYTE),
                3,
                new Duration(10, SECONDS),
                false,
                http,
                exchangeExecutor,
                memory,
                exchangeExecutor,
                listener);
        var spillSpace = new SpillSpaceTracker(DataSize.of(1, GIGABYTE));
        var headroom = new MaintenanceHeadroom(DataSize.of(2, MEGABYTE).toBytes());
        var storage = new LocalSpillStorage(newDirectExecutorService(), TESTING_BLOCK_ENCODING_SERDE, new SpillerStats(), ImmutableList.of(spillPath), 1.0, NONE, false);
        try {
            var planner = createTestingV2Planner(pageSourceProvider(scanFactory), clients, new TaskManagerConfig().setMaxLocalExchangeBufferSize(DataSize.of(64, KILOBYTE)), storage);
            return action.run(planner, spillSpace, headroom);
        }
        finally {
            httpExecutor.close();
            http.close();
            exchangeExecutor.close();
        }
    }

    private static PageSourceFactory scanJoinSources()
    {
        var probeSplits = new AtomicInteger();
        return (columns, _, memory) -> {
            List<String> names = columns.stream().map(column -> ((TestingColumnHandle) column).getName()).toList();
            boolean probe = names.contains(PROBE_KEY.name());
            int first = probe ? probeSplits.getAndIncrement() * 1024 : 0;
            return new FixedPageSource(
                    range(0, probe ? 1 : toIntExact(BUILD_ROWS / 1024))
                            .mapToObj(page -> new Page(names.stream()
                                    .map(name -> createLongsBlock(range(first + page * 1024, first + (page + 1) * 1024).mapToObj(row -> scanValue(name, row)).toList()))
                                    .toArray(Block[]::new)))
                            .iterator(),
                    0,
                    memory);
        };
    }

    private static TaskStats runGuardedJoin(
            PlanNode root,
            List<String> builds,
            boolean splitDriven,
            int budgetMegabytes,
            Path spillPath,
            List<Integer> drivers,
            List<List<Long>> expected,
            boolean ordered)
            throws Exception
    {
        var session = Session.builder(TEST_SESSION)
                .setSystemProperty(TASK_CONCURRENCY, "4")
                .setSystemProperty(SPILL_ENABLED, "true")
                .build();
        var splits = ImmutableList.<SplitAssignment>builder();
        builds.forEach(build -> splits.add(new SplitAssignment(new PlanNodeId(build), ImmutableSet.of(new ScheduledSplit(0, new PlanNodeId(build), SPLIT.split())), true)));
        var scans = ImmutableList.<PlanNodeId>builder().addAll(builds.stream().map(PlanNodeId::new).toList());
        if (splitDriven) {
            splits.add(new SplitAssignment(PROBE_SCAN, range(0, PROBE_SPLITS).mapToObj(split -> new ScheduledSplit(split, PROBE_SCAN, SPLIT.split())).collect(toImmutableSet()), true));
            scans.add(PROBE_SCAN);
        }
        var spillSpace = new SpillSpaceTracker(DataSize.of(1, GIGABYTE));
        var headroom = new MaintenanceHeadroom(DataSize.of(2, MEGABYTE).toBytes());
        var storage = new LocalSpillStorage(newDirectExecutorService(), TESTING_BLOCK_ENCODING_SERDE, new SpillerStats(), ImmutableList.of(spillPath), 1.0, NONE, false);
        var task = new AtomicReference<TaskContext>();
        List<Page> output = runScheduledHashReaders(
                fragment(root, SOURCE_DISTRIBUTION, scans.build()),
                createTestingV2Planner(pageSourceProvider(scanJoinSources()), new TaskManagerConfig().setMaxLocalExchangeBufferSize(DataSize.of(64, KILOBYTE)), storage),
                (state, executor) -> {
                    var query = new QueryContext(new QueryId("test_query"), DataSize.of(budgetMegabytes, MEGABYTE), new MemoryPool(DataSize.of(256, MEGABYTE)), new TestingGcMonitor(), directExecutor(), DriverYieldScanner.NOOP, executor, DataSize.of(1, GIGABYTE), spillSpace, headroom);
                    task.set(query.addV2TaskContext(state, ImmutableMap.of(), session, () -> {}, true, true, SPILL_AT_BUDGET));
                    return task.get();
                },
                splits.build(),
                drivers);

        List<List<Long>> rows = output.stream()
                .flatMap(page -> range(0, page.getPositionCount()).mapToObj(position -> range(0, page.getChannelCount())
                        .mapToObj(channel -> BIGINT.getLong(page.getBlock(channel), position))
                        .toList()))
                .toList();
        if (root instanceof AggregationNode) {
            assertThat(rows.stream().map(List::getLast).distinct()).hasSize(rows.size());
            rows = rows.stream().map(row -> row.subList(0, row.size() - 1)).toList();
        }
        if (ordered) {
            assertThat(rows).isEqualTo(expected.reversed());
        }
        else {
            assertEqualsIgnoreOrder(rows, expected);
        }
        assertThat(listFiles(spillPath)).isEmpty();
        assertThat(spillSpace.getCurrentBytes()).isZero();
        return task.get().getTaskStats();
    }

    private static void assertGuardedJoinFailsAtBudget(PlanNode root, List<String> builds, boolean splitDriven, int budgetMegabytes, Path spillPath)
            throws Exception
    {
        var session = Session.builder(TEST_SESSION)
                .setSystemProperty(TASK_CONCURRENCY, "4")
                .setSystemProperty(SPILL_ENABLED, "true")
                .build();
        var splits = ImmutableList.<SplitAssignment>builder();
        builds.forEach(build -> splits.add(new SplitAssignment(new PlanNodeId(build), ImmutableSet.of(new ScheduledSplit(0, new PlanNodeId(build), SPLIT.split())), true)));
        var scans = ImmutableList.<PlanNodeId>builder().addAll(builds.stream().map(PlanNodeId::new).toList());
        if (splitDriven) {
            splits.add(new SplitAssignment(PROBE_SCAN, range(0, PROBE_SPLITS).mapToObj(split -> new ScheduledSplit(split, PROBE_SCAN, SPLIT.split())).collect(toImmutableSet()), true));
            scans.add(PROBE_SCAN);
        }
        var spillSpace = new SpillSpaceTracker(DataSize.of(1, GIGABYTE));
        var headroom = new MaintenanceHeadroom(DataSize.of(2, MEGABYTE).toBytes());
        var storage = new LocalSpillStorage(newDirectExecutorService(), TESTING_BLOCK_ENCODING_SERDE, new SpillerStats(), ImmutableList.of(spillPath), 1.0, NONE, false);
        assertTaskFailsAtBudget(
                fragment(root, SOURCE_DISTRIBUTION, scans.build()),
                createTestingV2Planner(pageSourceProvider(scanJoinSources()), new TaskManagerConfig().setMaxLocalExchangeBufferSize(DataSize.of(64, KILOBYTE)), storage),
                session,
                splits.build(),
                budgetMegabytes,
                spillSpace,
                headroom);
        assertThat(listFiles(spillPath)).isEmpty();
        assertThat(spillSpace.getCurrentBytes()).isZero();
    }

    private static void assertTaskFailsAtBudget(
            PlanFragment fragment,
            V2LocalExecutionPlanner planner,
            Session session,
            List<SplitAssignment> splits,
            int budgetMegabytes,
            SpillSpaceTracker spillSpace,
            MaintenanceHeadroom headroom)
            throws Exception
    {
        try (var executor = newSingleThreadScheduledExecutor()) {
            var taskExecutor = new ThreadPerDriverTaskExecutor(noopTracer(), testingVersionEmbedder(), FairScheduler.newInstance(1), 1, Integer.MAX_VALUE, 1);
            taskExecutor.start();
            try {
                var state = new TaskStateMachine(new TaskId(new StageId("test_query", 0), 0, 0), executor);
                var query = new QueryContext(new QueryId("test_query"), DataSize.of(budgetMegabytes, MEGABYTE), new MemoryPool(DataSize.of(256, MEGABYTE)), new TestingGcMonitor(), directExecutor(), DriverYieldScanner.NOOP, executor, DataSize.of(1, GIGABYTE), spillSpace, headroom);
                TaskContext task = query.addV2TaskContext(state, ImmutableMap.of(), session, () -> {}, true, true, SPILL_AT_BUDGET);
                PartitionedOutputBuffer buffer = outputBuffer(task);
                try {
                    V2LocalExecutionPlan plan = planner.bind(task, prepared(task, fragment), buffer);
                    var execution = new SqlTaskExecution(state, task, Span.getInvalid(), buffer, plan.pipelines(), plan.partitionedSourceOrder(), taskExecutor, noopTracer(), executor);
                    // FAILING lasts only until the cleanup is done, which can be before this thread looks at the state.
                    // So ask for the first change before the task starts, while it is still RUNNING.
                    ListenableFuture<TaskState> firstChange = state.getStateChange(TaskState.RUNNING);
                    execution.start();
                    execution.addSplitAssignments(splits);
                    assertThat(firstChange.get(10, SECONDS)).isEqualTo(TaskState.FAILING);
                    assertThat(state.getStateChange(TaskState.FAILING).get(10, SECONDS)).isEqualTo(TaskState.FAILED);
                    assertThat(state.getFailureCauses())
                            .anySatisfy(failure -> assertThat(failure)
                                    .isInstanceOfSatisfying(TrinoException.class, e -> assertThat(e.getErrorCode()).isEqualTo(EXCEEDED_LOCAL_MEMORY_LIMIT.toErrorCode())));
                    assertEventually(() -> assertThat(task.getTaskStats().userMemoryReservation().toBytes()).isZero());
                    assertThat(task.getTaskStats().spilledDataSize().toBytes()).isZero();
                }
                finally {
                    buffer.destroy();
                }
            }
            finally {
                taskExecutor.stop();
            }
        }
    }

    private static TableScanNode scan(PlanBuilder builder, PlanNodeId id, Symbol... symbols)
    {
        return builder.tableScan(table -> table.setTableHandle(TEST_TABLE_HANDLE)
                .setNodeId(id)
                .setSymbols(ImmutableList.copyOf(symbols))
                .setAssignmentsForSymbols(ImmutableList.copyOf(symbols)));
    }

    private static ExchangeNode joinBuild(PlanBuilder builder, String name, Symbol key, Symbol row)
    {
        return partitionedExchange(new PlanNodeId(name + "_hash"), LOCAL, scan(builder, new PlanNodeId(name + "_scan"), key, row), ImmutableList.of(key));
    }

    private static long scanValue(String column, long row)
    {
        return switch (column) {
            case "probe_key" -> 16 * row;
            case "build_row" -> -row;
            case "upper_row" -> 7 * row;
            default -> row;
        };
    }

    // Each build key holds one row, so a probe row matches at most one
    private static List<List<Long>> referenceJoin(List<List<Long>> probe, ToLongFunction<List<Long>> probeKey, LongUnaryOperator buildRow)
    {
        return probe.stream()
                .filter(row -> probeKey.applyAsLong(row) < BUILD_ROWS)
                .map(row -> Stream.concat(row.stream(), Stream.of(buildRow.applyAsLong(probeKey.applyAsLong(row)))).toList())
                .toList();
    }

    private static TaskStats runSplitDrivenJoin(PlanNode root, List<String> builds, int budgetMegabytes, Path spillPath, List<Integer> drivers, List<List<Long>> expected)
            throws Exception
    {
        return runGuardedJoin(root, builds, true, budgetMegabytes, spillPath, drivers, expected, false);
    }

    private static List<String> operatorTypes(TaskStats stats)
    {
        return stats.pipelines().stream()
                .flatMap(pipeline -> pipeline.getOperatorSummaries().stream())
                .map(OperatorStats::getOperatorType)
                .toList();
    }

    @Test
    void testPartitionedBuild()
            throws Exception
    {
        var session = Session.builder(TEST_SESSION).setSystemProperty(TASK_CONCURRENCY, "4").build();
        var builder = new PlanBuilder(new PlanNodeIdAllocator(), PLANNER_CONTEXT, session);
        var key = new Symbol(BIGINT, "build_key");
        var payload = new Symbol(BIGINT, "payload");
        var probe = new ValuesNode(new PlanNodeId("probe"), ImmutableList.of(FIRST, SECOND), ImmutableList.of(row(7, 42L), row(8, null)));
        var rows = new ValuesNode(new PlanNodeId("build"), ImmutableList.of(payload, key), ImmutableList.of(row(10, 42L), row(11, 42L), row(12, null)));
        var build = partitionedExchange(new PlanNodeId("hash"), LOCAL, rows, ImmutableList.of(key));
        var clause = new EquiJoinClause(SECOND, key);
        var join = builder.join(INNER, probe, build, ImmutableList.of(clause), ImmutableList.of(SECOND, FIRST), ImmutableList.of(payload), Optional.empty());
        var fragment = fragment(join);

        try (var executor = newSingleThreadScheduledExecutor()) {
            TaskContext task = v2TaskContext(executor, executor, session);
            var buffer = outputBuffer(task);
            var plan = createTestingV2Planner().bind(task, prepared(task, fragment), buffer);
            var publisher = plan.pipelines().get(1);
            var reader = plan.pipelines().getLast();
            assertThat(run(task, plan.pipelines().getFirst())).containsExactly(3);
            assertThat(run(task, publisher)).hasSize(4);
            assertThat(task.getMemoryReservation().toBytes()).isPositive();
            // No probe drivers were created. Closing admission must release every shard.
            reader.noMoreDrivers();
            reader.noMoreDrivers();
            assertThat(task.getMemoryReservation().toBytes()).isZero();
            buffer.destroy();
        }

        // Both join keys are in channel 1. Return reversed probe columns and omit the build key.
        // A join that may spill runs on V2 too.
        for (Session joining : List.of(session, Session.builder(session).setSystemProperty(SPILL_ENABLED, "true").build())) {
            Page result = getOnlyElement(runScheduledHashReaders(joining, fragment));
            assertThat(result.getPositionCount()).isEqualTo(2);
            assertThat(result.getChannelCount()).isEqualTo(3);
            for (int position = 0; position < result.getPositionCount(); position++) {
                assertThat(BIGINT.getLong(result.getBlock(0), position)).isEqualTo(42);
                assertThat(BIGINT.getLong(result.getBlock(1), position)).isEqualTo(7);
            }
            assertThat(ImmutableList.of(BIGINT.getLong(result.getBlock(2), 0), BIGINT.getLong(result.getBlock(2), 1))).containsExactlyInAnyOrder(10L, 11L);
        }

        var wrong = partitionedExchange(new PlanNodeId("wrong"), LOCAL, rows, ImmutableList.of(payload));
        var arbitrary = roundRobinExchange(new PlanNodeId("arbitrary"), LOCAL, rows);
        for (var exchange : ImmutableList.of(wrong, arbitrary)) {
            assertThat(prepare(session, fragment(join.replaceChildren(ImmutableList.of(probe, exchange)))))
                    .isEqualTo(new Declined("Single stream required above exchange " + exchange.getId()));
        }
        assertThat(prepare(session, fragment(builder.join(LEFT, probe, build, clause)))).isInstanceOf(Declined.class);
        assertThat(prepare(session, fragment(builder.join(INNER, probe, build, new IsNull(FIRST.toSymbolReference()), clause)))).isInstanceOf(Prepared.class);
        assertThat(prepare(session, fragment(builder.join(INNER, probe, build, clause, new EquiJoinClause(FIRST, payload))))).isInstanceOf(Declined.class);
        var dynamic = builder.join(INNER, probe, build, ImmutableList.of(clause), probe.getOutputSymbols(), build.getOutputSymbols(), Optional.empty(), ImmutableMap.of(DYNAMIC_FILTER_SOURCE_ID, key));
        assertThat(prepare(session, fragment(dynamic))).isInstanceOf(Declined.class);
    }

    @ParameterizedTest
    @CsvSource({"false, false", "false, true", "true, false", "true, true"})
    void testProjectedColocatedProbeWithOneLeafSlot(boolean streamingDistinct, boolean cancel)
            throws Exception
    {
        var fragment = projectedColocatedJoin(streamingDistinct);
        var session = Session.builder(TEST_SESSION)
                .setSystemProperty(TASK_CONCURRENCY, "4")
                .setSystemProperty(COLUMNAR_FILTER_EVALUATION_ENABLED, "false")
                .setSystemProperty(ENABLE_DYNAMIC_ROW_FILTERING, "true")
                .build();
        var domain = Domain.multipleValues(BIGINT, ImmutableList.of(7L, 9L));
        var releaseBuild = new CompletableFuture<Void>();
        var opens = new AtomicInteger();
        var planner = pageSourcePlanner((columns, dynamicFilter, memory) -> {
            if (columns.size() == 2) {
                assertThat(dynamicFilter).isSameAs(DynamicFilter.EMPTY);
                var page = new Page(createLongsBlock(7, 9, 11), createLongsBlock(70, 90, 110));
                return new FixedPageSource(ImmutableList.of(page), memory)
                {
                    @Override
                    public CompletableFuture<?> isBlocked()
                    {
                        return releaseBuild;
                    }
                };
            }
            opens.incrementAndGet();
            assertThat(dynamicFilter.getCurrentPredicate()).isEqualTo(TupleDomain.withColumnDomains(ImmutableMap.of(columns.getFirst(), domain)));
            var page = streamingDistinct ?
                    new Page(createLongsBlock(7, 7, 7, 9, 9, 11), createIntsBlock(1, 2, 3, null, 1, 1), createIntsBlock(2, 3, 1, 2, 2, 2)) :
                    new Page(createLongsBlock(7, 7, 11, 9, 9), createStringsBlock("R", "N", "R", null, "R"), createLongsBlock(1, 2, 3, 4, 5));
            return new FixedPageSource(ImmutableList.of(page), memory);
        });
        var executor = new ThreadPerDriverTaskExecutor(noopTracer(), testingVersionEmbedder(), FairScheduler.newInstance(1), 1, 1, 1);
        executor.start();
        try (var notifications = newSingleThreadScheduledExecutor()) {
            var state = new TaskStateMachine(TaskId.valueOf("test_query.0.1.0"), notifications);
            var task = v2TaskContext(notifications, notifications, session, state);
            var buffer = outputBuffer(task);
            try {
                var plan = planner.bind(task, prepared(task, fragment), buffer);
                assertThat(plan.partitionedSourceOrder()).isEqualTo(fragment.getPartitionedSources());
                var execution = new SqlTaskExecution(state, task, Span.getInvalid(), buffer, plan.pipelines(), plan.partitionedSourceOrder(), executor, noopTracer(), notifications);
                execution.start();
                // Deliver the probe first. It must not occupy the only leaf slot.
                execution.addSplitAssignments(ImmutableList.of(new SplitAssignment(TABLE_SCAN_NODE_ID, ImmutableSet.of(SPLIT), true)));
                assertThat(execution.getNoMoreSplits()).isEmpty();
                var build = plan.partitionedSourceOrder().getFirst();
                execution.addSplitAssignments(ImmutableList.of(new SplitAssignment(build, ImmutableSet.of(new ScheduledSplit(1, build, SPLIT.split())), true)));
                assertEventually(() -> {
                    assertThat(executor.getTotalPendingLeafSplits()).isOne();
                    assertThat(executor.getBlockedSplits()).isEqualTo(2);
                });
                assertThat(opens).hasValue(0);
                if (cancel) {
                    state.cancel();
                    assertEventually(() -> assertThat(state.getState()).isEqualTo(TaskState.CANCELED));
                    assertThat(task.getCurrentDynamicFilterDomains().getDynamicFilterDomains()).isEmpty();
                    assertThat(opens).hasValue(0);
                }
                else {
                    releaseBuild.complete(null);
                    assertThat(state.getStateChange(TaskState.RUNNING).get(10, SECONDS)).isEqualTo(TaskState.FLUSHING);
                    assertThat(opens).hasValue(1);
                    assertThat(task.getCurrentDynamicFilterDomains().getDynamicFilterDomains()).containsExactlyEntriesOf(ImmutableMap.of(DYNAMIC_FILTER_SOURCE_ID, domain));
                    var output = getOnlyElement(pages(buffer));
                    assertThat(output.getPositionCount()).isEqualTo(2);
                    var operators = task.getTaskStats().pipelines().getLast().getOperatorSummaries();
                    if (streamingDistinct) {
                        assertThat(output.getChannelCount()).isOne();
                        assertThat(operators.get(3).getOperatorType()).isEqualTo("StreamingDistinctOperator");
                        assertThat(operators.get(3).getInputPositions()).isEqualTo(3);
                        assertThat(operators.get(3).getOutputPositions()).isEqualTo(2);
                    }
                    else {
                        assertThat(range(0, 2).mapToLong(i -> BIGINT.getLong(output.getBlock(0), i))).containsExactly(1L, 5L);
                        assertThat(operators.get(1).getOperatorType()).isEqualTo("FilterOperator");
                        assertThat(operators.get(1).getOutputPositions()).isEqualTo(2);
                    }
                    var payload = output.getBlock(streamingDistinct ? 0 : 1);
                    assertThat(range(0, 2).mapToLong(i -> BIGINT.getLong(payload, i))).containsExactly(70L, 90L);
                    buffer.destroy(BUFFER_ID);
                    assertThat(state.getStateChange(TaskState.FLUSHING).get(10, SECONDS)).isEqualTo(TaskState.FINISHED);
                }
                assertEventually(() -> {
                    assertThat(executor.getTasks()).isZero();
                    assertThat(executor.getBlockedSplits()).isZero();
                    assertThat(task.getQueryContext().getMemoryPool().getReservedBytes()).isZero();
                    assertThat(task.getQueryContext().getMemoryPool().getReservedRevocableBytes()).isZero();
                });
            }
            finally {
                state.cancel();
                releaseBuild.complete(null);
                buffer.destroy();
            }
        }
        finally {
            executor.stop();
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void testRemoteProbeFinishesBeforeBucketedBuild(boolean shortCircuit, @TempDir Path spillPath)
            throws Exception
    {
        // The probe of another stage ends with no rows while one build split holds the only leaf slot and two wait.
        // Short circuit stops the builders, and the waiting splits end before opening their page sources. Without
        // it, the build drains every split.
        var session = Session.builder(TEST_SESSION)
                .setSystemProperty(TASK_CONCURRENCY, "4")
                .setSystemProperty(JOIN_SHORT_CIRCUIT_ENABLED, Boolean.toString(shortCircuit))
                .build();
        var builder = new PlanBuilder(new PlanNodeIdAllocator(), PLANNER_CONTEXT, session);
        var buildScanId = new PlanNodeId("build_scan");
        var buildScan = builder.tableScan(table -> table
                .setTableHandle(TEST_TABLE_HANDLE)
                .setNodeId(buildScanId)
                .setSymbols(ImmutableList.of(BUILD_KEY))
                .setAssignmentsForSymbols(ImmutableList.of(BUILD_KEY))
                .setUseConnectorNodePartitioning(Optional.of(true)));
        var partial = new AggregationNode(new PlanNodeId("partial"), buildScan, ImmutableMap.of(), singleGroupingSet(ImmutableList.of(BUILD_KEY)), ImmutableList.of(), Step.PARTIAL, Optional.empty());
        var buildHash = partitionedExchange(new PlanNodeId("build_hash"), LOCAL, partial, ImmutableList.of(BUILD_KEY));
        var distinct = new AggregationNode(new PlanNodeId("final"), buildHash, ImmutableMap.of(), singleGroupingSet(ImmutableList.of(BUILD_KEY)), ImmutableList.of(), Step.FINAL, Optional.empty());
        var probeRemoteId = new PlanNodeId("probe_remote");
        var probe = new RemoteSourceNode(probeRemoteId, new PlanFragmentId("probe"), ImmutableList.of(PROBE_KEY), Optional.empty(), REPARTITION, RetryPolicy.NONE);
        var join = builder.join(INNER, DistributionType.PARTITIONED, probe, distinct, new EquiJoinClause(PROBE_KEY, BUILD_KEY));
        var fixed = new PartitioningHandle(Optional.of(TEST_CATALOG_HANDLE), Optional.of(new TpchTransactionHandle()), new TpchPartitioningHandle("orders", 15000));
        var fragment = fragment(join, fixed, ImmutableList.of(buildScanId));

        var probeTask = new TaskId(new StageId("test_query", 1), 0, 0);
        LoadingCache<TaskId, TestingTaskBuffer> upstream = buildNonEvictableCacheWithWeakInvalidateAll(
                CacheBuilder.newBuilder(), CacheLoader.from(TestingTaskBuffer::new));
        upstream.getUnchecked(probeTask).addPages(ImmutableList.of(), true);
        var releaseBuild = new CompletableFuture<Void>();
        var opens = new AtomicInteger();
        PageSourceFactory buildSource = (_, _, memory) -> {
            opens.incrementAndGet();
            return new FixedPageSource(ImmutableList.of(new Page(createLongsBlock(1, 2, 3))), memory)
            {
                @Override
                public CompletableFuture<?> isBlocked()
                {
                    return releaseBuild;
                }
            };
        };
        withRemotePlanner(session, buildSource, upstream, spillPath, (planner, _, _) -> {
            var executor = new ThreadPerDriverTaskExecutor(noopTracer(), testingVersionEmbedder(), FairScheduler.newInstance(1), 1, 1, 1);
            executor.start();
            try (var notifications = newSingleThreadScheduledExecutor()) {
                var state = new TaskStateMachine(TaskId.valueOf("test_query.0.1.0"), notifications);
                var task = v2TaskContext(notifications, notifications, session, state);
                var buffer = outputBuffer(task);
                try {
                    var plan = planner.bind(task, prepared(task, fragment), buffer);
                    var execution = new SqlTaskExecution(state, task, Span.getInvalid(), buffer, plan.pipelines(), plan.partitionedSourceOrder(), executor, noopTracer(), notifications);
                    execution.start();
                    execution.addSplitAssignments(ImmutableList.of(new SplitAssignment(buildScanId, range(0, 3).mapToObj(split -> new ScheduledSplit(split, buildScanId, SPLIT.split())).collect(toImmutableSet()), true)));
                    assertEventually(() -> {
                        assertThat(opens).hasValue(1);
                        assertThat(executor.getTotalPendingLeafSplits()).isEqualTo(2);
                    });
                    execution.addSplitAssignments(ImmutableList.of(remoteSplitAssignment(probeRemoteId, probeTask)));
                    assertEventually(() -> {
                        var probeDrivers = task.getTaskStats().pipelines().getLast();
                        assertThat(probeDrivers.getTotalDrivers()).isPositive();
                        assertThat(probeDrivers.getCompletedDrivers()).isEqualTo(probeDrivers.getTotalDrivers());
                    });
                    if (!shortCircuit) {
                        releaseBuild.complete(null);
                    }
                    assertThat(state.getStateChange(TaskState.RUNNING).get(10, SECONDS)).isEqualTo(TaskState.FLUSHING);
                    buffer.destroy(BUFFER_ID);
                    assertThat(state.getStateChange(TaskState.FLUSHING).get(10, SECONDS)).isEqualTo(TaskState.FINISHED);
                    assertThat(opens).hasValue(shortCircuit ? 1 : 3);
                    var pipelines = task.getTaskStats().pipelines();
                    assertThat(pipelines.getFirst().getTotalDrivers()).isEqualTo(3);
                    assertThat(pipelines.getFirst().getOperatorSummaries().getFirst().getOutputPositions()).isEqualTo(shortCircuit ? 0 : 9);
                    assertThat(pipelines).extracting(PipelineStats::getCompletedDrivers).isEqualTo(pipelines.stream().map(PipelineStats::getTotalDrivers).toList());
                    assertEventually(() -> {
                        assertThat(executor.getTasks()).isZero();
                        assertThat(executor.getTotalPendingLeafSplits()).isZero();
                        assertThat(executor.getBlockedSplits()).isZero();
                        assertThat(task.getQueryContext().getMemoryPool().getReservedBytes()).isZero();
                        assertThat(task.getQueryContext().getMemoryPool().getReservedRevocableBytes()).isZero();
                    });
                }
                finally {
                    state.cancel();
                    releaseBuild.complete(null);
                    buffer.destroy();
                }
            }
            finally {
                executor.stop();
            }
            return null;
        });
    }

    @Test
    void testWindowPartitionAndFrame()
            throws Exception
    {
        var session = Session.builder(TEST_SESSION).setSystemProperty(TASK_CONCURRENCY, "4").build();
        var values = new ValuesNode(new PlanNodeId("values"), ImmutableList.of(FIRST, SECOND), ImmutableList.of(row(9, 1L), row(3, 1L), row(3, 1L)));
        var keys = ImmutableList.of(SECOND);
        var hash = partitionedExchange(new PlanNodeId("hash"), LOCAL, values, keys);
        var ordering = Optional.of(new OrderingScheme(ImmutableList.of(FIRST), ImmutableMap.of(FIRST, ASC_NULLS_LAST)));
        var spec = new DataOrganizationSpecification(keys, ordering);
        var sum = PLANNER_CONTEXT.getMetadata().resolveBuiltinFunction(getCharVarcharCoercion(session), "sum", ImmutableList.of(BIGINT));
        List<Expression> arguments = ImmutableList.of(FIRST.toSymbolReference());
        var function = new WindowNode.Function(sum, arguments, Optional.empty(), DEFAULT_FRAME, false, false);
        var id = new PlanNodeId("window");
        var functions = ImmutableMap.of(SYMBOL, function);
        var window = new WindowNode(id, hash, spec, functions, ImmutableSet.of(), 0);
        var gather = gatheringExchange(new PlanNodeId("gather"), LOCAL, window);
        // A window that may spill runs on V2 too
        Session spill = Session.builder(session).setSystemProperty(SPILL_ENABLED, "true").build();
        for (Session windowing : List.of(session, spill)) {
            var result = getOnlyElement(runScheduledHashReaders(windowing, fragment(gather)));
            assertThat(range(0, result.getPositionCount()).mapToLong(i -> BIGINT.getLong(result.getBlock(2), i))).containsExactly(6L, 6L, 15L);
        }

        var rowsFrame = new WindowNode.Frame(ROWS, UNBOUNDED_PRECEDING, Optional.empty(), Optional.empty(), CURRENT_ROW, Optional.empty(), Optional.empty(), NO_OTHERS);
        var min = PLANNER_CONTEXT.getMetadata().resolveBuiltinFunction(getCharVarcharCoercion(session), "min", ImmutableList.of(BIGINT));
        var max = PLANNER_CONTEXT.getMetadata().resolveBuiltinFunction(getCharVarcharCoercion(session), "max", ImmutableList.of(BIGINT));
        var minSymbol = new Symbol(BIGINT, "running_min");
        var maxSymbol = new Symbol(BIGINT, "running_max");
        var rowsWindow = new WindowNode(
                id,
                hash,
                spec,
                ImmutableMap.of(
                        SYMBOL, new WindowNode.Function(sum, arguments, Optional.empty(), rowsFrame, false, false),
                        minSymbol, new WindowNode.Function(min, arguments, Optional.empty(), rowsFrame, false, false),
                        maxSymbol, new WindowNode.Function(max, arguments, Optional.empty(), rowsFrame, false, false)),
                ImmutableSet.of(),
                0);
        var rowsResult = getOnlyElement(runScheduledHashReaders(session, fragment(gatheringExchange(new PlanNodeId("gather_rows"), LOCAL, rowsWindow))));
        // ROWS distinguishes the two tied 3s (3, 6, 15) whereas RANGE sums both peers (6, 6, 15).
        assertThat(range(0, rowsResult.getPositionCount()).mapToLong(i -> BIGINT.getLong(rowsResult.getBlock(2), i))).containsExactly(3L, 6L, 15L);
        assertThat(range(0, rowsResult.getPositionCount()).mapToLong(i -> BIGINT.getLong(rowsResult.getBlock(3), i))).containsExactly(3L, 3L, 3L);
        assertThat(range(0, rowsResult.getPositionCount()).mapToLong(i -> BIGINT.getLong(rowsResult.getBlock(4), i))).containsExactly(3L, 3L, 9L);

        var declined = new Declined("Unsupported WindowNode at window");
        var unprovenStream = new Declined("Unproven window partition stream at window");
        var singleStream = new Declined("Single stream required above exchange hash");
        var wrong = partitionedExchange(hash.getId(), LOCAL, values, ImmutableList.of(FIRST));
        var arbitrary = roundRobinExchange(hash.getId(), LOCAL, values);
        for (var source : ImmutableList.of(wrong, arbitrary)) {
            assertThat(prepare(session, fragment(window.replaceChildren(ImmutableList.of(source))))).isEqualTo(unprovenStream);
        }
        // AddExchanges guarantees task-level partition ownership for partitioned windows.
        assertThat(prepare(session, fragment(window, FIXED_HASH_DISTRIBUTION, ImmutableList.of()))).isInstanceOf(Prepared.class);
        assertThat(prepare(session, fragment(new WindowNode(id, hash, spec, functions, ImmutableSet.of(SECOND), 1)))).isInstanceOf(Prepared.class);
        var global = new DataOrganizationSpecification(ImmutableList.of(), ordering);
        assertThat(prepare(session, fragment(new WindowNode(id, hash, global, functions, ImmutableSet.of(), 0)))).isEqualTo(singleStream);
        var varcharMin = PLANNER_CONTEXT.getMetadata().resolveBuiltinFunction(getCharVarcharCoercion(session), "min", ImmutableList.of(VARCHAR));
        var text = new Symbol(VARCHAR, "text");
        // Missing input symbol still declines cleanly.
        assertThat(prepare(session, fragment(new WindowNode(id, hash, spec, ImmutableMap.of(SYMBOL, new WindowNode.Function(varcharMin, ImmutableList.of(text.toSymbolReference()), Optional.empty(), rowsFrame, false, false)), ImmutableSet.of(), 0)))).isEqualTo(declined);
    }

    @Test
    void testWindowFunctionsAndFrames()
            throws Exception
    {
        var session = Session.builder(TEST_SESSION).setSystemProperty(TASK_CONCURRENCY, "4").build();
        // The start of a RANGE BETWEEN 5 PRECEDING frame
        var start = new Symbol(BIGINT, "start");
        var values = new ValuesNode(new PlanNodeId("values"), ImmutableList.of(FIRST, SECOND, start), ImmutableList.of(
                new Row(ImmutableList.of(new Constant(BIGINT, 9L), new Constant(BIGINT, 1L), new Constant(BIGINT, 4L))),
                new Row(ImmutableList.of(new Constant(BIGINT, 3L), new Constant(BIGINT, 1L), new Constant(BIGINT, -2L))),
                new Row(ImmutableList.of(new Constant(BIGINT, 3L), new Constant(BIGINT, 1L), new Constant(BIGINT, -2L)))));
        var hash = partitionedExchange(new PlanNodeId("hash"), LOCAL, values, ImmutableList.of(SECOND));
        var ordering = Optional.of(new OrderingScheme(ImmutableList.of(FIRST), ImmutableMap.of(FIRST, ASC_NULLS_LAST)));
        var spec = new DataOrganizationSpecification(ImmutableList.of(SECOND), ordering);
        var metadata = PLANNER_CONTEXT.getMetadata();
        var sum = metadata.resolveBuiltinFunction(getCharVarcharCoercion(session), "sum", ImmutableList.of(BIGINT));
        var count = metadata.resolveBuiltinFunction(getCharVarcharCoercion(session), "count", ImmutableList.of(BIGINT));
        var min = metadata.resolveBuiltinFunction(getCharVarcharCoercion(session), "min", ImmutableList.of(BIGINT));
        var addType = new FunctionType(ImmutableList.of(BIGINT, BIGINT), BIGINT);
        var reduce = metadata.resolveBuiltinFunction(getCharVarcharCoercion(session), "reduce_agg", ImmutableList.of(BIGINT, BIGINT, addType, addType));
        var left = new Symbol(BIGINT, "left");
        var right = new Symbol(BIGINT, "right");
        var plus = metadata.resolveOperator(getCharVarcharCoercion(session), ADD, ImmutableList.of(BIGINT, BIGINT));
        var addition = new Lambda(ImmutableList.of(left, right), new Call(plus, ImmutableList.of(left.toSymbolReference(), right.toSymbolReference())));
        List<Expression> arguments = ImmutableList.of(FIRST.toSymbolReference());

        var running = new WindowNode.Frame(ROWS, UNBOUNDED_PRECEDING, Optional.empty(), Optional.empty(), CURRENT_ROW, Optional.empty(), Optional.empty(), NO_OTHERS);
        var groups = new WindowNode.Frame(GROUPS, UNBOUNDED_PRECEDING, Optional.empty(), Optional.empty(), CURRENT_ROW, Optional.empty(), Optional.empty(), NO_OTHERS);
        var wholePartition = new WindowNode.Frame(ROWS, UNBOUNDED_PRECEDING, Optional.empty(), Optional.empty(), UNBOUNDED_FOLLOWING, Optional.empty(), Optional.empty(), NO_OTHERS);
        var remaining = new WindowNode.Frame(ROWS, CURRENT_ROW, Optional.empty(), Optional.empty(), UNBOUNDED_FOLLOWING, Optional.empty(), Optional.empty(), NO_OTHERS);
        var withoutTies = new WindowNode.Frame(ROWS, UNBOUNDED_PRECEDING, Optional.empty(), Optional.empty(), CURRENT_ROW, Optional.empty(), Optional.empty(), TIES);
        var offset = new WindowNode.Frame(RANGE, PRECEDING, Optional.of(start), Optional.of(FIRST), CURRENT_ROW, Optional.empty(), Optional.empty(), NO_OTHERS);
        // Each function over the values 3, 3, 9
        var functions = ImmutableMap.<WindowNode.Function, List<Long>>builder()
                .put(new WindowNode.Function(sum, arguments, Optional.empty(), groups, false, false), ImmutableList.of(6L, 6L, 15L))
                .put(new WindowNode.Function(sum, arguments, Optional.empty(), wholePartition, false, false), ImmutableList.of(15L, 15L, 15L))
                .put(new WindowNode.Function(sum, arguments, Optional.empty(), withoutTies, false, false), ImmutableList.of(3L, 3L, 15L))
                .put(new WindowNode.Function(sum, arguments, Optional.empty(), offset, false, false), ImmutableList.of(6L, 6L, 9L))
                .put(new WindowNode.Function(sum, arguments, ordering, DEFAULT_FRAME, false, false), ImmutableList.of(6L, 6L, 15L))
                .put(new WindowNode.Function(sum, arguments, Optional.empty(), DEFAULT_FRAME, false, true), ImmutableList.of(3L, 3L, 12L))
                .put(new WindowNode.Function(count, arguments, Optional.empty(), DEFAULT_FRAME, false, false), ImmutableList.of(2L, 2L, 3L))
                .put(new WindowNode.Function(min, arguments, Optional.empty(), remaining, false, false), ImmutableList.of(3L, 3L, 9L))
                // starts from the 1 of the second column
                .put(new WindowNode.Function(reduce, ImmutableList.of(FIRST.toSymbolReference(), SECOND.toSymbolReference(), addition, addition), Optional.empty(), running, false, false), ImmutableList.of(4L, 7L, 16L))
                .buildOrThrow();
        for (var entry : functions.entrySet()) {
            var window = new WindowNode(new PlanNodeId("window"), hash, spec, ImmutableMap.of(SYMBOL, entry.getKey()), ImmutableSet.of(), 0);
            var result = getOnlyElement(runScheduledHashReaders(session, fragment(gatheringExchange(new PlanNodeId("gather"), LOCAL, window))));
            assertThat(range(0, result.getPositionCount()).mapToObj(i -> BIGINT.getLong(result.getBlock(3), i))).as("%s", entry.getKey()).containsExactlyElementsOf(entry.getValue());
        }
    }

    @Test
    void testStackedPrePartitionedWindow()
            throws Exception
    {
        var session = Session.builder(TEST_SESSION).setSystemProperty(TASK_CONCURRENCY, "4").build();
        var year = new Symbol(BIGINT, "year");
        var rankSymbol = new Symbol(BIGINT, "r");
        var avgSymbol = new Symbol(DOUBLE, "avg_val");
        List<Expression> inputRows = ImmutableList.of(
                new Row(ImmutableList.of(new Constant(BIGINT, 10L), new Constant(BIGINT, 1L), new Constant(BIGINT, 1999L))),
                new Row(ImmutableList.of(new Constant(BIGINT, 20L), new Constant(BIGINT, 1L), new Constant(BIGINT, 1999L))),
                new Row(ImmutableList.of(new Constant(BIGINT, 99L), new Constant(BIGINT, 1L), new Constant(BIGINT, 1998L))),
                new Row(ImmutableList.of(new Constant(BIGINT, 40L), new Constant(BIGINT, 2L), new Constant(BIGINT, 1999L))),
                new Row(ImmutableList.of(new Constant(BIGINT, 60L), new Constant(BIGINT, 2L), new Constant(BIGINT, 1999L))));
        var values = new ValuesNode(new PlanNodeId("values"), ImmutableList.of(FIRST, SECOND, year), inputRows);
        var hash = partitionedExchange(new PlanNodeId("hash"), LOCAL, values, ImmutableList.of(SECOND));
        var rank = PLANNER_CONTEXT.getMetadata().resolveBuiltinFunction(getCharVarcharCoercion(session), "rank", ImmutableList.of());
        var avg = PLANNER_CONTEXT.getMetadata().resolveBuiltinFunction(getCharVarcharCoercion(session), "avg", ImmutableList.of(BIGINT));
        var firstWindow = new WindowNode(
                new PlanNodeId("inner_window"),
                hash,
                new DataOrganizationSpecification(ImmutableList.of(SECOND), Optional.of(new OrderingScheme(ImmutableList.of(year, FIRST), ImmutableMap.of(year, ASC_NULLS_LAST, FIRST, ASC_NULLS_LAST)))),
                ImmutableMap.of(rankSymbol, new WindowNode.Function(rank, ImmutableList.of(), Optional.empty(), DEFAULT_FRAME, false, false)),
                ImmutableSet.of(),
                0);
        var filter = new FilterNode(new PlanNodeId("filter"), firstWindow, comparison(EQUAL, year.toSymbolReference(), new Constant(BIGINT, 1999L)));
        var outerSpec = new DataOrganizationSpecification(ImmutableList.of(SECOND, year), Optional.empty());
        var outerId = new PlanNodeId("outer_window");
        var avgFunctions = ImmutableMap.of(avgSymbol, new WindowNode.Function(avg, ImmutableList.of(FIRST.toSymbolReference()), Optional.empty(), DEFAULT_FRAME, false, false));
        var outerWindow = new WindowNode(outerId, filter, outerSpec, avgFunctions, ImmutableSet.of(SECOND, year), 0);
        var gather = gatheringExchange(new PlanNodeId("gather"), LOCAL, outerWindow);
        var rows = toMaterializedResult(ImmutableList.of(BIGINT, BIGINT, BIGINT, BIGINT, DOUBLE), runScheduledHashReaders(session, fragment(gather))).getMaterializedRows();
        assertThat(rows).extracting(MaterializedRow::getFields).containsExactlyInAnyOrder(
                ImmutableList.of(10L, 1L, 1999L, 2L, 15.0),
                ImmutableList.of(20L, 1L, 1999L, 3L, 15.0),
                ImmutableList.of(40L, 2L, 1999L, 1L, 50.0),
                ImmutableList.of(60L, 2L, 1999L, 2L, 50.0));

        // Negative controls: wider hash than outer partitionBy, mutated hash column, and round-robin exchange decline with a window-specific reason.
        var unprovenOuter = new Declined("Unproven window partition stream at outer_window");
        var wideHash = partitionedExchange(new PlanNodeId("wide_hash"), LOCAL, values, ImmutableList.of(SECOND, year));
        var wideInner = new WindowNode(new PlanNodeId("wide_inner"), wideHash, outerSpec, ImmutableMap.of(rankSymbol, new WindowNode.Function(rank, ImmutableList.of(), Optional.empty(), DEFAULT_FRAME, false, false)), ImmutableSet.of(), 0);
        var narrowSpec = new DataOrganizationSpecification(ImmutableList.of(SECOND), Optional.empty());
        assertThat(prepare(session, fragment(new WindowNode(outerId, wideInner, narrowSpec, avgFunctions, ImmutableSet.of(SECOND), 0)))).isEqualTo(unprovenOuter);

        var mutateKey = new ProjectNode(
                new PlanNodeId("mutate"),
                filter,
                Assignments.builder()
                        .putIdentity(FIRST)
                        .put(SECOND, FIRST.toSymbolReference())
                        .putIdentity(year)
                        .putIdentity(rankSymbol)
                        .build());
        assertThat(prepare(session, fragment(new WindowNode(outerId, mutateKey, outerSpec, avgFunctions, ImmutableSet.of(SECOND, year), 0)))).isEqualTo(unprovenOuter);

        var arbitraryInner = new WindowNode(new PlanNodeId("arb_inner"), roundRobinExchange(new PlanNodeId("arb"), LOCAL, values), outerSpec, ImmutableMap.of(rankSymbol, new WindowNode.Function(rank, ImmutableList.of(), Optional.empty(), DEFAULT_FRAME, false, false)), ImmutableSet.of(), 0);
        assertThat(prepare(session, fragment(new WindowNode(outerId, arbitraryInner, outerSpec, avgFunctions, ImmutableSet.of(SECOND, year), 0)))).isEqualTo(new Declined("Unproven window partition stream at arb_inner"));
        var orderedOuterSpec = new DataOrganizationSpecification(ImmutableList.of(SECOND, year), Optional.of(new OrderingScheme(ImmutableList.of(FIRST), ImmutableMap.of(FIRST, ASC_NULLS_LAST))));
        assertThat(prepare(session, fragment(new WindowNode(outerId, filter, orderedOuterSpec, avgFunctions, ImmutableSet.of(SECOND, year), 1)))).isInstanceOf(Prepared.class);

        // Window-scoped stream partitioning passes through UnnestNode only on replicate symbols, and through AssignUniqueId.
        var array = new Symbol(new ArrayType(BIGINT), "arr");
        var element = new Symbol(BIGINT, "elem");
        var unnestValues = new ValuesNode(new PlanNodeId("u_values"), ImmutableList.of(FIRST, SECOND, array));
        var unnestHash = partitionedExchange(new PlanNodeId("u_hash"), LOCAL, unnestValues, ImmutableList.of(SECOND));
        var unnestMapping = new UnnestNode.Mapping(array, ImmutableList.of(element));
        var unnestReplicated = new UnnestNode(new PlanNodeId("unnest_rep"), unnestHash, ImmutableList.of(FIRST, SECOND), ImmutableList.of(unnestMapping), Optional.empty(), INNER);
        var unnestDropped = new UnnestNode(new PlanNodeId("unnest_drop"), unnestHash, ImmutableList.of(FIRST), ImmutableList.of(unnestMapping), Optional.empty(), INNER);
        assertThat(prepare(session, fragment(new WindowNode(outerId, unnestReplicated, narrowSpec, avgFunctions, ImmutableSet.of(), 0)))).isInstanceOf(Prepared.class);
        assertThat(prepare(session, fragment(new WindowNode(outerId, unnestDropped, new DataOrganizationSpecification(ImmutableList.of(element), Optional.empty()), avgFunctions, ImmutableSet.of(), 0))))
                .isEqualTo(unprovenOuter);
        var uniqueId = new AssignUniqueId(new PlanNodeId("uid"), hash, new Symbol(BIGINT, "row_uid"));
        assertThat(prepare(session, fragment(new WindowNode(outerId, uniqueId, narrowSpec, avgFunctions, ImmutableSet.of(), 0)))).isInstanceOf(Prepared.class);

        // Window-scoped stream partitioning also walks SemiJoin source, INNER/LEFT Join probe, FINAL TopNRanking, and covering FINAL Aggregation.
        var semiFilterKey = new Symbol(BIGINT, "semi_key");
        var semiOut = new Symbol(BOOLEAN, "semi_out");
        var semiFilterValues = new ValuesNode(new PlanNodeId("semi_filter"), ImmutableList.of(semiFilterKey));
        var semiOnSource = new SemiJoinNode(new PlanNodeId("semi_src"), hash, semiFilterValues, SECOND, semiFilterKey, semiOut, Optional.of(SemiJoinNode.DistributionType.REPLICATED), Optional.empty());
        assertThat(prepare(session, fragment(new WindowNode(outerId, semiOnSource, narrowSpec, avgFunctions, ImmutableSet.of(), 0)))).isInstanceOf(Prepared.class);
        var semiHashOnFilter = new SemiJoinNode(
                new PlanNodeId("semi_flt_hash"),
                roundRobinExchange(new PlanNodeId("semi_rr"), LOCAL, values),
                partitionedExchange(new PlanNodeId("semi_f_hash"), LOCAL, new ValuesNode(new PlanNodeId("semi_f_vals"), ImmutableList.of(SECOND)), ImmutableList.of(SECOND)),
                SECOND,
                SECOND,
                semiOut,
                Optional.of(SemiJoinNode.DistributionType.REPLICATED),
                Optional.empty());
        assertThat(prepare(session, fragment(new WindowNode(outerId, semiHashOnFilter, narrowSpec, avgFunctions, ImmutableSet.of(), 0)))).isEqualTo(unprovenOuter);

        var builder = new PlanBuilder(new PlanNodeIdAllocator(), PLANNER_CONTEXT, session);
        var buildKey = new Symbol(BIGINT, "build_key");
        var buildValues = new ValuesNode(new PlanNodeId("j_build"), ImmutableList.of(buildKey));
        var buildHash = partitionedExchange(new PlanNodeId("j_build_hash"), LOCAL, buildValues, ImmutableList.of(buildKey));
        var joinClause = new EquiJoinClause(SECOND, buildKey);
        var joinOnProbe = builder.join(INNER, hash, buildHash, ImmutableList.of(joinClause), ImmutableList.of(FIRST, SECOND), ImmutableList.of(buildKey), Optional.empty());
        var windowOverJoin = new WindowNode(outerId, joinOnProbe, narrowSpec, avgFunctions, ImmutableSet.of(), 0);
        assertThat(prepare(session, fragment(windowOverJoin))).isInstanceOf(Prepared.class);
        assertThat(prepare(Session.builder(session).setSystemProperty(SPILL_ENABLED, "true").build(), fragment(windowOverJoin))).isInstanceOf(Prepared.class);
        // Null keys reach every stream
        var replicatedNulls = partitionedExchange(new PlanNodeId("nulls_hash"), LOCAL, values, ImmutableList.of(SECOND), true);
        assertThat(prepare(session, fragment(new WindowNode(outerId, replicatedNulls, narrowSpec, avgFunctions, ImmutableSet.of(), 0)))).isEqualTo(new Declined("Unsupported local exchange at nulls_hash"));
        var joinHashOnBuild = builder.join(
                INNER,
                roundRobinExchange(new PlanNodeId("j_probe_rr"), LOCAL, values),
                buildHash,
                ImmutableList.of(joinClause),
                ImmutableList.of(FIRST, SECOND),
                ImmutableList.of(buildKey),
                Optional.empty());
        assertThat(prepare(session, fragment(joinHashOnBuild))).isInstanceOf(Prepared.class);
        assertThat(prepare(session, fragment(new WindowNode(outerId, joinHashOnBuild, new DataOrganizationSpecification(ImmutableList.of(buildKey), Optional.empty()), avgFunctions, ImmutableSet.of(), 0))))
                .isEqualTo(unprovenOuter);

        var rankingSpec = new DataOrganizationSpecification(ImmutableList.of(SECOND), Optional.of(new OrderingScheme(ImmutableList.of(FIRST), ImmutableMap.of(FIRST, ASC_NULLS_LAST))));
        var topNRanking = new TopNRankingNode(new PlanNodeId("topn_final"), hash, rankingSpec, RANK, rankSymbol, 3, false);
        assertThat(prepare(session, fragment(new WindowNode(outerId, topNRanking, narrowSpec, avgFunctions, ImmutableSet.of(), 0)))).isInstanceOf(Prepared.class);

        var sum = PLANNER_CONTEXT.getMetadata().resolveBuiltinFunction(getCharVarcharCoercion(session), "sum", ImmutableList.of(BIGINT));
        var aggTotal = new Symbol(BIGINT, "agg_total");
        var aggCovered = new AggregationNode(new PlanNodeId("agg_covered"), hash, ImmutableMap.of(aggTotal, aggregate(sum, FIRST)), singleGroupingSet(ImmutableList.of(SECOND)), ImmutableList.of(), Step.FINAL, Optional.empty());
        var aggAvg = ImmutableMap.of(avgSymbol, new WindowNode.Function(avg, ImmutableList.of(aggTotal.toSymbolReference()), Optional.empty(), DEFAULT_FRAME, false, false));
        assertThat(prepare(session, fragment(new WindowNode(outerId, aggCovered, narrowSpec, aggAvg, ImmutableSet.of(), 0)))).isInstanceOf(Prepared.class);
        var aggUncovered = new AggregationNode(new PlanNodeId("agg_uncovered"), hash, ImmutableMap.of(SECOND, aggregate(sum, FIRST)), singleGroupingSet(ImmutableList.of(FIRST)), ImmutableList.of(), Step.FINAL, Optional.empty());
        assertThat(prepare(session, fragment(new WindowNode(outerId, aggUncovered, narrowSpec, avgFunctions, ImmutableSet.of(), 0)))).isEqualTo(unprovenOuter);
        // A single aggregation grouped on the hashed key also keeps the streams above an unnest replicating it, unique ids, and grouping sets that all hold it
        var sums = ImmutableMap.of(aggTotal, aggregate(sum, FIRST));
        assertThat(prepare(session, fragment(new AggregationNode(new PlanNodeId("agg_unnest"), unnestReplicated, sums, singleGroupingSet(ImmutableList.of(SECOND)), ImmutableList.of(), Step.SINGLE, Optional.empty())))).isInstanceOf(Prepared.class);
        assertThat(prepare(session, fragment(new AggregationNode(new PlanNodeId("agg_uid"), uniqueId, sums, singleGroupingSet(ImmutableList.of(SECOND)), ImmutableList.of(), Step.SINGLE, Optional.empty())))).isInstanceOf(Prepared.class);
        var gid = new Symbol(BIGINT, "gid");
        var setKeys = singleGroupingSet(ImmutableList.of(SECOND, year, gid));
        var everySet = new GroupIdNode(new PlanNodeId("gid_every"), hash, ImmutableList.of(ImmutableList.of(SECOND, year), ImmutableList.of(SECOND)), ImmutableMap.of(SECOND, SECOND, year, year), ImmutableList.of(FIRST), gid);
        assertThat(prepare(session, fragment(new AggregationNode(new PlanNodeId("agg_gid"), everySet, sums, setKeys, ImmutableList.of(), Step.SINGLE, Optional.empty())))).isInstanceOf(Prepared.class);
        var oneSet = new GroupIdNode(new PlanNodeId("gid_one"), hash, ImmutableList.of(ImmutableList.of(SECOND, year), ImmutableList.of(year)), ImmutableMap.of(SECOND, SECOND, year, year), ImmutableList.of(FIRST), gid);
        assertThat(prepare(session, fragment(new AggregationNode(new PlanNodeId("agg_gid"), oneSet, sums, setKeys, ImmutableList.of(), Step.SINGLE, Optional.empty()))))
                .isEqualTo(new Declined("Single stream required above exchange hash"));
        assertThat(prepare(session, fragment(new WindowNode(outerId, everySet, narrowSpec, avgFunctions, ImmutableSet.of(), 0)))).isInstanceOf(Prepared.class);
        assertThat(prepare(session, fragment(new WindowNode(outerId, oneSet, narrowSpec, avgFunctions, ImmutableSet.of(), 0)))).isEqualTo(unprovenOuter);
        var markDistinct = new MarkDistinctNode(new PlanNodeId("mark"), hash, new Symbol(BOOLEAN, "distinct"), ImmutableList.of(SECOND, FIRST));
        assertThat(prepare(session, fragment(new WindowNode(outerId, markDistinct, narrowSpec, avgFunctions, ImmutableSet.of(), 0)))).isInstanceOf(Prepared.class);

        var rnSymbol = new Symbol(BIGINT, "rn");
        var rowNumber = new RowNumberNode(new PlanNodeId("rn_node"), hash, ImmutableList.of(SECOND), false, rnSymbol, Optional.empty());
        assertThat(prepare(session, fragment(new WindowNode(outerId, rowNumber, narrowSpec, avgFunctions, ImmutableSet.of(), 0)))).isInstanceOf(Prepared.class);
        assertThat(prepare(session, fragment(new WindowNode(outerId, rowNumber, new DataOrganizationSpecification(ImmutableList.of(rnSymbol), Optional.empty()), avgFunctions, ImmutableSet.of(), 0))))
                .isEqualTo(unprovenOuter);
        // Row numbers and rankings partitioned on the hashed key also keep the streams above a unique id or an unnest replicating it
        assertThat(prepare(session, fragment(new RowNumberNode(new PlanNodeId("rn_uid"), uniqueId, ImmutableList.of(SECOND), false, rnSymbol, Optional.empty())))).isInstanceOf(Prepared.class);
        assertThat(prepare(session, fragment(new TopNRankingNode(new PlanNodeId("topn_unnest"), unnestReplicated, rankingSpec, RANK, rankSymbol, 3, false)))).isInstanceOf(Prepared.class);

        // Connector-partitioned single-split-per-partition scans run partitioned windows and pattern recognition PER_SPLIT across Project/Filter only.
        var fixed = new PartitioningHandle(Optional.of(TEST_CATALOG_HANDLE), Optional.of(new TpchTransactionHandle()), new TpchPartitioningHandle("orders", 15000));
        var partitionedScan = builder.tableScan(table -> table.setTableHandle(TEST_TABLE_HANDLE).setNodeId(PROBE_SCAN).setSymbols(ImmutableList.of(FIRST, SECOND)).setAssignmentsForSymbols(ImmutableList.of(FIRST, SECOND)).setUseConnectorNodePartitioning(Optional.of(true)));
        var scanFilter = new FilterNode(new PlanNodeId("scan_flt"), partitionedScan, comparison(EQUAL, FIRST.toSymbolReference(), new Constant(BIGINT, 1L)));
        var scanProject = new ProjectNode(new PlanNodeId("scan_prj"), scanFilter, Assignments.identity(SECOND, FIRST));
        var scanWindow = new WindowNode(outerId, scanProject, narrowSpec, avgFunctions, ImmutableSet.of(SECOND), 0);
        assertThat(prepare(session, fragment(scanWindow, fixed, ImmutableList.of(PROBE_SCAN)))).isInstanceOf(Prepared.class);
        var scanPattern = patternNode("pattern", scanProject, narrowSpec, ImmutableSet.of(), ImmutableMap.of(), Optional.empty(), ALL_SHOW_EMPTY);
        assertThat(prepare(session, fragment(scanPattern, fixed, ImmutableList.of(PROBE_SCAN)))).isInstanceOf(Prepared.class);
        assertThat(prepare(session, fragment(scanWindow, SOURCE_DISTRIBUTION, ImmutableList.of(PROBE_SCAN)))).isEqualTo(unprovenOuter);
        assertThat(prepare(session, fragment(new WindowNode(outerId, scan(builder, PROBE_SCAN, FIRST, SECOND), narrowSpec, avgFunctions, ImmutableSet.of(), 0), fixed, ImmutableList.of(PROBE_SCAN)))).isEqualTo(unprovenOuter);
        assertThat(prepare(session, fragment(new LimitNode(new PlanNodeId("lim"), scanWindow, 5, false), fixed, ImmutableList.of(PROBE_SCAN)))).isEqualTo(unprovenOuter);
        assertThat(prepare(session, fragment(new WindowNode(outerId, new AssignUniqueId(new PlanNodeId("scan_uid"), partitionedScan, new Symbol(BIGINT, "suid")), narrowSpec, avgFunctions, ImmutableSet.of(), 0), fixed, ImmutableList.of(PROBE_SCAN)))).isEqualTo(unprovenOuter);
        assertThat(prepare(session, fragment(new WindowNode(outerId, partitionedScan, new DataOrganizationSpecification(ImmutableList.of(), Optional.empty()), avgFunctions, ImmutableSet.of(), 0), fixed, ImmutableList.of(PROBE_SCAN))))
                .isEqualTo(new Declined("Unsupported WindowNode at outer_window"));
        // A single-step grouped aggregation over the same scan runs PER_SPLIT too, and only in a connector-partitioned fragment
        var scanAggregation = new AggregationNode(new PlanNodeId("scan_agg"), scanProject, ImmutableMap.of(aggTotal, aggregate(sum, FIRST)), singleGroupingSet(ImmutableList.of(SECOND)), ImmutableList.of(), Step.SINGLE, Optional.empty());
        assertThat(prepare(session, fragment(scanAggregation, fixed, ImmutableList.of(PROBE_SCAN)))).isInstanceOf(Prepared.class);
        assertThat(prepare(session, fragment(scanAggregation, SOURCE_DISTRIBUTION, ImmutableList.of(PROBE_SCAN)))).isEqualTo(new Declined("Single stream required above scan " + PROBE_SCAN));
        // GroupId and SYSTEM sampling stay split-local above the same connector-partitioned scan, while BERNOULLI sampling still declines
        var scanGroupId = new GroupIdNode(new PlanNodeId("scan_gid"), scanProject, ImmutableList.of(ImmutableList.of(SECOND, year), ImmutableList.of(SECOND)), ImmutableMap.of(SECOND, SECOND, year, FIRST), ImmutableList.of(FIRST), gid);
        var scanGroupIdAggregation = new AggregationNode(new PlanNodeId("scan_gid_agg"), scanGroupId, sums, setKeys, ImmutableList.of(), Step.SINGLE, Optional.empty());
        assertThat(prepare(session, fragment(scanGroupIdAggregation, fixed, ImmutableList.of(PROBE_SCAN)))).isInstanceOf(Prepared.class);
        assertThat(prepare(session, fragment(scanGroupIdAggregation, SOURCE_DISTRIBUTION, ImmutableList.of(PROBE_SCAN)))).isEqualTo(new Declined("Single stream required above scan " + PROBE_SCAN));
        var scanSystemSample = new SampleNode(new PlanNodeId("scan_sample"), scanFilter, 0.5, SampleNode.Type.SYSTEM);
        var scanSystemSampleAggregation = new AggregationNode(new PlanNodeId("scan_sample_agg"), scanSystemSample, ImmutableMap.of(aggTotal, aggregate(sum, FIRST)), singleGroupingSet(ImmutableList.of(SECOND)), ImmutableList.of(), Step.SINGLE, Optional.empty());
        assertThat(prepare(session, fragment(scanSystemSampleAggregation, fixed, ImmutableList.of(PROBE_SCAN)))).isInstanceOf(Prepared.class);
        assertThat(prepare(session, fragment(scanSystemSampleAggregation, SOURCE_DISTRIBUTION, ImmutableList.of(PROBE_SCAN)))).isEqualTo(new Declined("Single stream required above scan " + PROBE_SCAN));
        var scanSystemSampleWindow = new WindowNode(outerId, scanSystemSample, narrowSpec, avgFunctions, ImmutableSet.of(SECOND), 0);
        assertThat(prepare(session, fragment(scanSystemSampleWindow, fixed, ImmutableList.of(PROBE_SCAN)))).isInstanceOf(Prepared.class);
        assertThat(prepare(session, fragment(scanSystemSampleWindow, SOURCE_DISTRIBUTION, ImmutableList.of(PROBE_SCAN)))).isEqualTo(unprovenOuter);
        var scanBernoulliSample = new SampleNode(new PlanNodeId("scan_bernoulli"), scanFilter, 0.5, SampleNode.Type.BERNOULLI);
        var scanBernoulliSampleAggregation = new AggregationNode(new PlanNodeId("scan_bernoulli_agg"), scanBernoulliSample, ImmutableMap.of(aggTotal, aggregate(sum, FIRST)), singleGroupingSet(ImmutableList.of(SECOND)), ImmutableList.of(), Step.SINGLE, Optional.empty());
        assertThat(prepare(session, fragment(scanBernoulliSampleAggregation, fixed, ImmutableList.of(PROBE_SCAN)))).isEqualTo(new Declined("Unsupported SampleNode at scan_bernoulli"));
    }

    @Test
    void testBatchWindowPartitionsAndLimit()
            throws Exception
    {
        var session = Session.builder(TEST_SESSION).setSystemProperty(TASK_CONCURRENCY, "4").build();
        var sumSymbol = new Symbol(BIGINT, "running_sum");
        var rankSymbol = new Symbol(BIGINT, "running_rank");
        List<Expression> inputRows = ImmutableList.of(
                new Row(ImmutableList.of(new Constant(BIGINT, 9L), new Constant(BIGINT, 1L), new Constant(BIGINT, 1L))),
                new Row(ImmutableList.of(new Constant(BIGINT, 99L), new Constant(BIGINT, 1L), new Constant(BIGINT, 0L))),
                new Row(ImmutableList.of(new Constant(BIGINT, 4L), new Constant(BIGINT, 2L), new Constant(BIGINT, 1L))),
                new Row(ImmutableList.of(new Constant(BIGINT, 3L), new Constant(BIGINT, 1L), new Constant(BIGINT, 1L))),
                new Row(ImmutableList.of(new Constant(BIGINT, 2L), new Constant(BIGINT, 2L), new Constant(BIGINT, 1L))),
                new Row(ImmutableList.of(new Constant(BIGINT, 3L), new Constant(BIGINT, 1L), new Constant(BIGINT, 1L))),
                new Row(ImmutableList.of(new Constant(BIGINT, 5L), new Constant(BIGINT, 3L), new Constant(BIGINT, 1L))),
                new Row(ImmutableList.of(new Constant(BIGINT, 6L), new Constant(BIGINT, 4L), new Constant(BIGINT, 1L))),
                new Row(ImmutableList.of(new Constant(BIGINT, 7L), new Constant(BIGINT, 5L), new Constant(BIGINT, 1L))));
        var values = new ValuesNode(new PlanNodeId("values"), ImmutableList.of(FIRST, SECOND, SYMBOL), inputRows);
        var filter = new FilterNode(new PlanNodeId("filter"), values, comparison(EQUAL, SYMBOL.toSymbolReference(), new Constant(BIGINT, 1L)));
        var hash = partitionedExchange(new PlanNodeId("hash"), LOCAL, filter, ImmutableList.of(SECOND));
        var ordering = Optional.of(new OrderingScheme(ImmutableList.of(FIRST), ImmutableMap.of(FIRST, ASC_NULLS_LAST)));
        var sum = PLANNER_CONTEXT.getMetadata().resolveBuiltinFunction(getCharVarcharCoercion(session), "sum", ImmutableList.of(BIGINT));
        var rank = PLANNER_CONTEXT.getMetadata().resolveBuiltinFunction(getCharVarcharCoercion(session), "rank", ImmutableList.of());
        var window = new WindowNode(
                new PlanNodeId("window"),
                hash,
                new DataOrganizationSpecification(ImmutableList.of(SECOND), ordering),
                ImmutableMap.of(
                        sumSymbol, new WindowNode.Function(sum, ImmutableList.of(FIRST.toSymbolReference()), Optional.empty(), DEFAULT_FRAME, false, false),
                        rankSymbol, new WindowNode.Function(rank, ImmutableList.of(), Optional.empty(), DEFAULT_FRAME, false, false)),
                ImmutableSet.of(),
                0);
        var project = new ProjectNode(new PlanNodeId("project"), window, Assignments.identity(SECOND, FIRST, sumSymbol, rankSymbol));
        var gather = gatheringExchange(new PlanNodeId("gather"), LOCAL, project);
        var rows = toMaterializedResult(ImmutableList.of(BIGINT, BIGINT, BIGINT, BIGINT), runScheduledHashReaders(session, fragment(gather))).getMaterializedRows();
        assertThat(rows).extracting(MaterializedRow::getFields).containsExactlyInAnyOrder(
                ImmutableList.of(1L, 3L, 6L, 1L),
                ImmutableList.of(1L, 3L, 6L, 1L),
                ImmutableList.of(1L, 9L, 15L, 3L),
                ImmutableList.of(2L, 2L, 2L, 1L),
                ImmutableList.of(2L, 4L, 6L, 2L),
                ImmutableList.of(3L, 5L, 5L, 1L),
                ImmutableList.of(4L, 6L, 6L, 1L),
                ImmutableList.of(5L, 7L, 7L, 1L));

        // A limit above global WindowOperator must not truncate input before ranking all surviving rows.
        var globalWindow = new WindowNode(
                new PlanNodeId("global"),
                filter,
                new DataOrganizationSpecification(ImmutableList.of(), ordering),
                ImmutableMap.of(rankSymbol, new WindowNode.Function(rank, ImmutableList.of(), Optional.empty(), DEFAULT_FRAME, false, false)),
                ImmutableSet.of(),
                0);
        var globalProject = new ProjectNode(new PlanNodeId("global_project"), globalWindow, Assignments.identity(FIRST, rankSymbol));
        var limit = new LimitNode(new PlanNodeId("limit"), globalProject, 2, false);
        try (var executor = newSingleThreadScheduledExecutor()) {
            var task = v2TaskContext(executor, executor, TEST_SESSION);
            var buffer = outputBuffer(task);
            var pipeline = getOnlyElement(createTestingV2Planner().bind(task, prepared(task, fragment(limit)), buffer).pipelines());
            var driver = task.addPipelineContext(pipeline.getPipelineId(), true, true, false).addDriverContext();
            Driver.run(driver, new TestingControl(), pipeline.source(), pipeline.operators(), pipeline.sink(), Optional.empty(), pipeline::noMoreDrivers);
            driver.finished();
            assertThat(driver.getV2Accounting().operators()).extracting(V2OperatorStats::operatorType)
                    .containsExactly("ValuesSource", "FilterOperator", "WindowOperator", "ProjectOperator", "LimitOperator", "TaskOutputSink");
            assertThat(driver.getV2Accounting().operators().get(2).inputPositions()).isEqualTo(8L);
            assertThat(toMaterializedResult(ImmutableList.of(BIGINT, BIGINT), pages(buffer)).getMaterializedRows())
                    .extracting(MaterializedRow::getFields)
                    .containsExactly(ImmutableList.of(2L, 1L), ImmutableList.of(3L, 2L));
            buffer.destroy();
            assertThat(task.getQueryContext().getMemoryPool().getReservedBytes()).isZero();
        }
    }

    @Test
    void testRankingRequiresPartitionedInput()
            throws Exception
    {
        var session = Session.builder(TEST_SESSION).setSystemProperty(TASK_CONCURRENCY, "4").build();
        var id = new PlanNodeId("ranking");
        var rank = new Symbol(BIGINT, "ranking");
        var values = new ValuesNode(new PlanNodeId("values"), ImmutableList.of(FIRST, SECOND), ImmutableList.of(
                row(5, 1L), row(5, 1L), row(4, 1L), row(3, 1L), row(1, 2L)));
        var order = new OrderingScheme(ImmutableList.of(FIRST), ImmutableMap.of(FIRST, DESC_NULLS_FIRST));
        var partition = new DataOrganizationSpecification(ImmutableList.of(SECOND), Optional.of(order));
        var unpartitioned = new DataOrganizationSpecification(ImmutableList.of(), Optional.of(order));
        var declined = new Declined("Unsupported TopNRankingNode at ranking");
        assertThat(prepare(session, fragment(new TopNRankingNode(id, values, partition, DENSE_RANK, rank, 3, true)))).isEqualTo(declined);
        assertThat(prepare(session, fragment(new TopNRankingNode(id, values, unpartitioned, ROW_NUMBER, rank, 3, true)))).isInstanceOf(Prepared.class);
        assertThat(prepare(session, fragment(new TopNRankingNode(id, values, unpartitioned, ROW_NUMBER, rank, 3, false)))).isInstanceOf(Prepared.class);
        var partial = new TopNRankingNode(id, values, partition, RANK, rank, 3, true);
        Session spill = Session.builder(session).setSystemProperty(SPILL_ENABLED, "true").build();
        assertThat(prepare(spill, fragment(partial))).isInstanceOf(Prepared.class);
        var wrongKey = partitionedExchange(new PlanNodeId("wrong"), LOCAL, partial, ImmutableList.of(FIRST));
        var wrong = new TopNRankingNode(new PlanNodeId("final"), wrongKey, partition, ROW_NUMBER, rank, 3, false);
        assertThat(prepare(session, fragment(wrong))).isEqualTo(new Declined("Single stream required above exchange wrong"));

        var hash = partitionedExchange(new PlanNodeId("hash"), LOCAL, partial, ImmutableList.of(SECOND));
        // A FINAL grouped on the partition keys keeps each stream's partitions whole, as in TPC-DS Q70
        var count = PLANNER_CONTEXT.getMetadata().resolveBuiltinFunction(getCharVarcharCoercion(session), "count", ImmutableList.of());
        var total = new Symbol(BIGINT, "total");
        var totals = new AggregationNode(new PlanNodeId("totals"), hash, ImmutableMap.of(total, aggregate(count, FIRST)), singleGroupingSet(ImmutableList.of(SECOND)), ImmutableList.of(), Step.FINAL, Optional.empty());
        var byTotal = new DataOrganizationSpecification(ImmutableList.of(SECOND), Optional.of(new OrderingScheme(ImmutableList.of(total), ImmutableMap.of(total, DESC_NULLS_FIRST))));
        assertThat(prepare(session, fragment(new TopNRankingNode(new PlanNodeId("final"), totals, byTotal, RANK, rank, 3, false)))).isInstanceOf(Prepared.class);

        var result = new TopNRankingNode(new PlanNodeId("final"), hash, partition, RANK, rank, 3, false);
        var gather = gatheringExchange(new PlanNodeId("gather"), LOCAL, result);
        var pages = runScheduledHashReaders(session, fragment(gather));
        assertThat(pages).allSatisfy(page -> assertThat(page.getChannelCount()).isEqualTo(3));
        assertThat(pages.stream().flatMap(page -> range(0, page.getPositionCount())
                .mapToObj(i -> ImmutableList.of(BIGINT.getLong(page.getBlock(0), i), BIGINT.getLong(page.getBlock(1), i), BIGINT.getLong(page.getBlock(2), i)))))
                .containsExactlyInAnyOrder(ImmutableList.of(5L, 1L, 1L), ImmutableList.of(5L, 1L, 1L), ImmutableList.of(4L, 1L, 3L), ImmutableList.of(1L, 2L, 1L));

        // Each stream reads a partition in one run, so a distinct of the partition keys streams as in stock, as in TPC-DS Q70
        var keys = new ProjectNode(new PlanNodeId("keys"), result, Assignments.identity(SECOND));
        var distinctFragment = fragment(gatheringExchange(new PlanNodeId("gather"), LOCAL, distinct(keys, SECOND)));
        try (var executor = newSingleThreadScheduledExecutor()) {
            var task = v2TaskContext(executor, executor, session);
            var plan = createTestingV2Planner().bind(task, prepared(task, distinctFragment), outputBuffer(task));
            assertThat(plan.pipelines().get(1).operators()).extracting(OperatorFactory::name).contains("StreamingAggregationOperator");
        }
        assertThat(runScheduledHashReaders(session, distinctFragment).stream()
                .flatMap(page -> range(0, page.getPositionCount()).mapToObj(i -> BIGINT.getLong(page.getBlock(0), i))))
                .containsExactlyInAnyOrder(1L, 2L);

        // Without a final ranking on the same keys below it, a distinct cannot keep the ranking's streams
        var add = PLANNER_CONTEXT.getMetadata().resolveOperator(getCharVarcharCoercion(session), ADD, ImmutableList.of(BIGINT, BIGINT));
        var increment = new Call(add, ImmutableList.of(SECOND.toSymbolReference(), new Constant(BIGINT, 1L)));
        for (PlanNode ungrouped : ImmutableList.of(
                distinct(new TopNRankingNode(result.getId(), hash, partition, RANK, rank, 3, true), SECOND),
                distinct(result, FIRST),
                distinct(new ProjectNode(keys.getId(), result, Assignments.of(SECOND, increment)), SECOND))) {
            assertThat(prepare(session, fragment(gatheringExchange(new PlanNodeId("gather"), LOCAL, ungrouped))))
                    .isEqualTo(new Declined("Single stream required above exchange hash"));
        }
    }

    // A distinct whose plan calls its input grouped
    private static AggregationNode distinct(PlanNode source, Symbol key)
    {
        return new AggregationNode(new PlanNodeId("distinct"), source, ImmutableMap.of(), singleGroupingSet(ImmutableList.of(key)), ImmutableList.of(key), Step.SINGLE, Optional.empty());
    }
}
