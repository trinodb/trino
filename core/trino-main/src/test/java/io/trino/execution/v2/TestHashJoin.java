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

import com.google.common.collect.ArrayListMultimap;
import com.google.common.collect.HashMultiset;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ImmutableSet;
import com.google.common.collect.Iterables;
import com.google.common.collect.ListMultimap;
import com.google.common.collect.Multiset;
import com.google.common.util.concurrent.ListenableFuture;
import com.google.common.util.concurrent.SettableFuture;
import io.airlift.slice.Slice;
import io.airlift.stats.TestingGcMonitor;
import io.airlift.units.DataSize;
import io.airlift.units.Duration;
import io.trino.Session;
import io.trino.connector.CatalogServiceProvider;
import io.trino.connector.TestingColumnHandle;
import io.trino.execution.DynamicFilterConfig;
import io.trino.execution.StageId;
import io.trino.execution.TaskId;
import io.trino.execution.TaskStateMachine;
import io.trino.execution.buffer.OutputBufferStateMachine;
import io.trino.execution.buffer.PartitionedOutputBuffer;
import io.trino.execution.buffer.PipelinedOutputBuffers;
import io.trino.execution.buffer.PipelinedOutputBuffers.OutputBufferId;
import io.trino.execution.executor.scheduler.FairScheduler;
import io.trino.execution.v2.FailingSpillStorage.SpillFailure;
import io.trino.execution.v2.HashJoin.ProbeBound;
import io.trino.execution.v2.HashJoin.SortedSearchSpec;
import io.trino.execution.v2.HashJoin.StagingProducer;
import io.trino.execution.v2.HashJoinTables.LookupScratch;
import io.trino.execution.v2.HashJoinTables.PartitionRouter;
import io.trino.execution.v2.join.ColumnarGather;
import io.trino.execution.v2.join.JoinKeyHasher;
import io.trino.execution.v2.join.JoinRowFormat;
import io.trino.execution.v2.join.JoinRowFormat.GatherScratch;
import io.trino.execution.v2.join.ProbeScratch;
import io.trino.execution.v2.join.UnchainedJoinTable;
import io.trino.execution.v2.memory.DriverMemoryLease;
import io.trino.execution.v2.memory.DynamicQueryBudget.BudgetMode;
import io.trino.execution.v2.memory.MaintenanceHeadroom;
import io.trino.execution.v2.scheduler.DriverScheduler.DownstreamFinishedException;
import io.trino.execution.v2.spill.LocalSpillStorage;
import io.trino.execution.v2.spill.SpillRunHints;
import io.trino.execution.v2.spill.SpillRunWriter;
import io.trino.execution.v2.spill.SpillStorage;
import io.trino.memory.MemoryPool;
import io.trino.memory.MemoryPoolListener;
import io.trino.memory.QueryContext;
import io.trino.memory.context.AggregatedMemoryContext;
import io.trino.memory.context.LocalMemoryContext;
import io.trino.metadata.TestingFunctionResolution;
import io.trino.operator.DriverContext;
import io.trino.operator.DriverYieldScanner;
import io.trino.operator.FixedSizeRecords;
import io.trino.operator.FlatHashStrategyCompiler;
import io.trino.operator.NullSafeHashCompiler;
import io.trino.operator.OperatorStats;
import io.trino.operator.PipelineContext;
import io.trino.operator.TaskContext;
import io.trino.operator.exchange.LocalExchange;
import io.trino.operator.exchange.LocalPartitionGenerator;
import io.trino.operator.exchange.PageChannelSelector;
import io.trino.operator.join.JoinOperatorInfo;
import io.trino.operator.join.JoinType;
import io.trino.operator.project.InputChannels;
import io.trino.operator.project.PageProjection;
import io.trino.operator.project.SelectedPositions;
import io.trino.plugin.base.metrics.LongCount;
import io.trino.plugin.base.util.Lazy;
import io.trino.spi.Page;
import io.trino.spi.PageBuilder;
import io.trino.spi.QueryId;
import io.trino.spi.TrinoException;
import io.trino.spi.block.ArrayBlock;
import io.trino.spi.block.Block;
import io.trino.spi.block.BlockBuilder;
import io.trino.spi.block.DictionaryBlock;
import io.trino.spi.block.LongArrayBlock;
import io.trino.spi.block.RunLengthEncodedBlock;
import io.trino.spi.block.ValueBlock;
import io.trino.spi.connector.ColumnHandle;
import io.trino.spi.connector.ConnectorSession;
import io.trino.spi.connector.DynamicFilter;
import io.trino.spi.connector.FixedPageSource;
import io.trino.spi.connector.SourcePage;
import io.trino.spi.metrics.Metric;
import io.trino.spi.metrics.Metrics;
import io.trino.spi.predicate.Domain;
import io.trino.spi.predicate.TupleDomain;
import io.trino.spi.type.ArrayType;
import io.trino.spi.type.Int128;
import io.trino.spi.type.Type;
import io.trino.spi.type.TypeOperators;
import io.trino.spiller.SpillSpaceTracker;
import io.trino.spiller.SpillerStats;
import io.trino.split.PageSourceProvider;
import io.trino.sql.DynamicFilters;
import io.trino.sql.gen.JoinFilterFunctionCompiler;
import io.trino.sql.gen.JoinFilterFunctionCompiler.DirectJoinFilterFunctionFactory;
import io.trino.sql.gen.JoinFilterFunctionCompiler.JoinFilterFunctionFactory;
import io.trino.sql.ir.Constant;
import io.trino.sql.ir.Reference;
import io.trino.sql.planner.PartitionFunctionProvider;
import io.trino.sql.planner.PartitioningHandle;
import io.trino.sql.planner.Symbol;
import io.trino.sql.planner.plan.DynamicFilterId;
import io.trino.sql.planner.plan.PlanNodeId;
import io.trino.sql.planner.plan.TableScanNode;
import it.unimi.dsi.fastutil.ints.IntArrayList;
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

import java.io.IOException;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.IdentityHashMap;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.OptionalInt;
import java.util.Set;
import java.util.concurrent.CancellationException;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Function;
import java.util.function.LongSupplier;
import java.util.function.ObjLongConsumer;
import java.util.function.Supplier;
import java.util.stream.IntStream;
import java.util.stream.LongStream;
import java.util.stream.Stream;

import static com.google.common.collect.ImmutableSet.toImmutableSet;
import static com.google.common.collect.Iterables.getOnlyElement;
import static com.google.common.io.MoreFiles.listFiles;
import static com.google.common.reflect.Reflection.newProxy;
import static com.google.common.util.concurrent.MoreExecutors.directExecutor;
import static com.google.common.util.concurrent.MoreExecutors.newDirectExecutorService;
import static io.airlift.concurrent.MoreFutures.getFutureValue;
import static io.airlift.slice.SizeOf.sizeOf;
import static io.airlift.slice.SizeOf.sizeOfIntArray;
import static io.airlift.slice.SizeOf.sizeOfLongArray;
import static io.airlift.slice.Slices.EMPTY_SLICE;
import static io.airlift.slice.Slices.utf8Slice;
import static io.airlift.units.DataSize.Unit.GIGABYTE;
import static io.airlift.units.DataSize.Unit.KILOBYTE;
import static io.airlift.units.DataSize.Unit.MEGABYTE;
import static io.trino.SessionTestUtils.TEST_SESSION;
import static io.trino.SystemSessionProperties.JOIN_SHORT_CIRCUIT_ENABLED;
import static io.trino.SystemSessionProperties.getCharVarcharCoercion;
import static io.trino.block.BlockAssertions.createDoublesBlock;
import static io.trino.block.BlockAssertions.createIntsBlock;
import static io.trino.block.BlockAssertions.createLongRepeatBlock;
import static io.trino.block.BlockAssertions.createLongSequenceBlock;
import static io.trino.block.BlockAssertions.createLongsBlock;
import static io.trino.block.BlockAssertions.createShortDecimalsBlock;
import static io.trino.block.BlockAssertions.createSlicesBlock;
import static io.trino.block.BlockAssertions.createStringsBlock;
import static io.trino.execution.SplitRunner.BlockedReason.MEMORY;
import static io.trino.execution.SplitRunner.BlockedReason.OPERATOR;
import static io.trino.execution.SplitRunner.BlockedReason.OUTPUT;
import static io.trino.execution.SplitRunner.BlockedReason.SOURCE;
import static io.trino.execution.TaskTestUtils.SPLIT;
import static io.trino.execution.TaskTestUtils.TABLE_SCAN_NODE_ID;
import static io.trino.execution.buffer.CompressionCodec.NONE;
import static io.trino.execution.buffer.PipelinedOutputBuffers.BufferType.PARTITIONED;
import static io.trino.execution.buffer.TestingPagesSerdes.createTestingPagesSerdeFactory;
import static io.trino.execution.v2.HashJoin.ROW_BITS;
import static io.trino.execution.v2.HashJoin.SPILL_BUFFER_BYTES;
import static io.trino.execution.v2.HashJoin.blockBuilders;
import static io.trino.execution.v2.TestingHashJoins.hashJoin;
import static io.trino.execution.v2.TestingHashJoins.probeFactory;
import static io.trino.execution.v2.join.JoinVariableWidthData.MAX_PACKED_CHUNKS;
import static io.trino.execution.v2.join.UnchainedJoinTable.NO_POINTER;
import static io.trino.execution.v2.join.UnchainedJoinTable.NO_ROW;
import static io.trino.execution.v2.join.UnchainedJoinTable.WIDE_VAR_THRESHOLD;
import static io.trino.execution.v2.memory.DynamicQueryBudget.BudgetMode.FAIL_AT_BUDGET;
import static io.trino.execution.v2.memory.DynamicQueryBudget.BudgetMode.SPILL_AT_BUDGET;
import static io.trino.execution.v2.memory.ReclaimPriority.EVACUATION;
import static io.trino.execution.v2.memory.ReclaimPriority.ROUTINE;
import static io.trino.memory.MemoryPoolListener.onMemoryReserved;
import static io.trino.metadata.InternalBlockEncodingSerde.TESTING_BLOCK_ENCODING_SERDE;
import static io.trino.operator.InterpretedHashGenerator.createPagePrefixHashGenerator;
import static io.trino.operator.join.JoinType.FULL_OUTER;
import static io.trino.operator.join.JoinType.INNER;
import static io.trino.operator.join.JoinType.LOOKUP_OUTER;
import static io.trino.operator.join.JoinType.PROBE_OUTER;
import static io.trino.operator.project.PageProcessor.MAX_BATCH_SIZE;
import static io.trino.operator.project.SelectedPositions.positionsList;
import static io.trino.operator.project.SelectedPositions.positionsRange;
import static io.trino.spi.StandardErrorCode.DIVISION_BY_ZERO;
import static io.trino.spi.StandardErrorCode.EXCEEDED_LOCAL_MEMORY_LIMIT;
import static io.trino.spi.block.PageBuilderStatus.DEFAULT_MAX_PAGE_SIZE_IN_BYTES;
import static io.trino.spi.function.OperatorType.DIVIDE;
import static io.trino.spi.function.OperatorType.MODULO;
import static io.trino.spi.function.OperatorType.SUBTRACT;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.CharType.createCharType;
import static io.trino.spi.type.DateType.DATE;
import static io.trino.spi.type.DecimalType.createDecimalType;
import static io.trino.spi.type.DoubleType.DOUBLE;
import static io.trino.spi.type.IntegerType.INTEGER;
import static io.trino.spi.type.RealType.REAL;
import static io.trino.spi.type.SmallintType.SMALLINT;
import static io.trino.spi.type.TimestampType.TIMESTAMP_MILLIS;
import static io.trino.spi.type.TypeUtils.writeNativeValue;
import static io.trino.spi.type.VarbinaryType.VARBINARY;
import static io.trino.spi.type.VarcharType.VARCHAR;
import static io.trino.spi.type.VarcharType.createVarcharType;
import static io.trino.sql.ir.ComparisonOperator.EQUAL;
import static io.trino.sql.ir.ComparisonOperator.GREATER_THAN;
import static io.trino.sql.ir.ComparisonOperator.GREATER_THAN_OR_EQUAL;
import static io.trino.sql.ir.ComparisonOperator.LESS_THAN_OR_EQUAL;
import static io.trino.sql.ir.ComparisonOperator.NOT_EQUAL;
import static io.trino.sql.ir.IrExpressions.call;
import static io.trino.sql.ir.IrUtils.and;
import static io.trino.sql.ir.IrUtils.or;
import static io.trino.sql.ir.TestingIr.comparison;
import static io.trino.sql.planner.SystemPartitioningHandle.FIXED_HASH_DISTRIBUTION;
import static io.trino.sql.planner.SystemPartitioningHandle.SINGLE_DISTRIBUTION;
import static io.trino.sql.planner.TestingPlannerContext.PLANNER_CONTEXT;
import static io.trino.testing.TestingHandles.TEST_TABLE_HANDLE;
import static io.trino.testing.assertions.Assert.assertEqualsIgnoreOrder;
import static io.trino.testing.assertions.Assert.assertEventually;
import static io.trino.testing.assertions.TrinoExceptionAssert.assertThatTrinoException;
import static java.lang.Float.floatToRawIntBits;
import static java.lang.Math.max;
import static java.lang.Math.toIntExact;
import static java.util.Collections.nCopies;
import static java.util.concurrent.Executors.newSingleThreadScheduledExecutor;
import static java.util.concurrent.TimeUnit.SECONDS;
import static java.util.function.Function.identity;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.junit.jupiter.api.TestInstance.Lifecycle.PER_METHOD;

@TestInstance(PER_METHOD)
@Timeout(30)
final class TestHashJoin
{
    private static final DynamicFilterId FILTER = new DynamicFilterId("filter");
    private static final PlanNodeId ID = new PlanNodeId("join");
    private static final NullSafeHashCompiler HASH_COMPILER = new NullSafeHashCompiler(new TypeOperators());
    private static final FlatHashStrategyCompiler STRATEGY_COMPILER = new FlatHashStrategyCompiler(new TypeOperators(), HASH_COMPILER);
    private static final Page BUILD = new Page(createLongsBlock(7L, 7L, null, 8L), createLongsBlock(20L, 21L, 22L, null));
    private static final Page PROBE = new Page(createLongsBlock(10, 11, 12, 13), createLongsBlock(7L, 7L, null, 8L));
    // What the pool keeps free while spilled partitions build: room to stage a few pages
    private static final long SPILL_SLACK_BYTES = DataSize.of(192, KILOBYTE).toBytes();

    private final ScheduledExecutorService executor = newSingleThreadScheduledExecutor();
    private final FairScheduler scheduler = FairScheduler.newInstance(1);
    @TempDir
    private Path spillPath;
    private final TaskContext task = V2DriverHarness.v2TaskContext(directExecutor(), executor, TEST_SESSION, DataSize.of(8, MEGABYTE));
    private final PipelineContext builders = task.addPipelineContext(0, true, false, false);
    private final PipelineContext readers = task.addPipelineContext(1, true, true, true);

    @AfterEach
    void tearDown()
    {
        scheduler.close();
        executor.shutdownNow();
        assertReservation(0);
    }

    @Test
    void testReversedBuildAndProbeAdmission()
            throws Exception
    {
        int partitions = 4;
        HashJoin join = join(partitions);
        var build = join.buildFactory(2, ID);
        var probe = probeFactory(join, 1, ID, 1, ImmutableList.of(0, 1));
        var source = exchangeBuild(FIXED_HASH_DISTRIBUTION, partitions, ImmutableList.of(0), ImmutableList.of(BIGINT), BUILD);

        List<Row> rows = new ArrayList<>();
        var first = read(probe, PROBE, _ -> page -> {
            for (int position = 0; position < page.positionCount(); position++) {
                assertThat(BIGINT.getLong(page.block(1), position)).isEqualTo(BIGINT.getLong(page.block(3), position));
                rows.add(new Row(BIGINT.getLong(page.block(0), position), page.block(2).isNull(position) ? null : BIGINT.getLong(page.block(2), position)));
            }
            return true;
        }, () -> {});
        first.assertBlocked(OPERATOR);

        // Pause after claiming the real queue, before the build sink binds.
        // All four builders and the blocked probe share one scheduler slot.
        List<SettableFuture<Void>> gates = new ArrayList<>();
        List<TestingExchangeDriver> drivers = new ArrayList<>();
        for (int i = 0; i < partitions; i++) {
            var gate = SettableFuture.<Void>create();
            gates.add(gate);
            var pause = new OperatorFactory(1, ID, "Pause", context -> {
                context.await(gate, OPERATOR);
                return (page, output) -> output.emit(page);
            });
            var driver = TestingExchangeDriver.submit(scheduler, builders.addDriverContext(), source, ImmutableList.of(pause), build, () -> {});
            driver.assertBlocked(OPERATOR);
            drivers.add(driver);
        }

        long retained = 0;
        for (int partition = partitions - 1; partition >= 0; partition--) {
            first.assertBlocked(OPERATOR);
            gates.get(partition).set(null);
            var builder = drivers.get(partition);
            builder.awaitSuccess();
            retained += output(builder).outputDataSize();
        }
        source.close();
        build.close();
        first.awaitSuccess();
        assertThat(rows).containsExactlyInAnyOrder(new Row(10, 20L), new Row(10, 21L), new Row(11, 20L), new Row(11, 21L), new Row(13, null));
        assertThat(drivers).anySatisfy(driver -> assertThat(output(driver).outputPositions()).isZero());
        assertThat(drivers).allSatisfy(driver -> assertThat(output(driver).outputDataSize()).isPositive());
        assertThat(retained).isPositive();
        assertReservation(retained);

        // No active probe during the gap. Each subsequent split needs a fresh lookup view.
        var credit = SettableFuture.<Void>create();
        var second = read(probe, PROBE, context -> _ -> {
            var left = join.lookup(context);
            var right = join.lookup(context);
            assertThat(left).isNotSameAs(right);
            assertThat(left.rowCount()).isEqualTo(BUILD.getPositionCount());
            assertThat(right.rowCount()).isEqualTo(BUILD.getPositionCount());
            context.await(credit, OUTPUT);
            return true;
        }, () -> {});
        second.assertBlocked(OUTPUT);
        var third = read(probe, PROBE, _ -> _ -> false, join::noMoreProbes);
        third.awaitSuccess();
        assertThat(output(third).inputPositions()).isEqualTo(5);
        assertThat(second.driver().getV2Accounting().operators().getFirst().operatorMemory().primarySlotBytesOpaque()).isEqualTo(PROBE.getRetainedSizeInBytes());
        assertReservation(retained + second.driver().getMemoryUsage());
        credit.set(null);
        second.awaitSuccess();
        assertReservation(0);
    }

    @ParameterizedTest
    @CsvSource({"INNER, 1", "INNER, 4", "LOOKUP_OUTER, 4"})
    void testPartitionedIntegerDynamicFilter(JoinType joinType, int partitions)
            throws Exception
    {
        List<Type> types = ImmutableList.of(BIGINT, INTEGER);
        var collector = JoinDomainCollector.create(task, new DynamicFilterConfig(), new TypeOperators(), ImmutableMap.of(FILTER, 1), types, ImmutableSet.of(), false, partitions == 1);
        var join = hashJoin(STRATEGY_COMPILER, partitions, types, ImmutableList.of(1), ImmutableList.of(0, 1), collector, Optional.empty(), isOuterBuild(joinType));
        Page buildPage = new Page(
                createLongsBlock(20L, 21L, 22L, 23L, null),
                createIntsBlock(Integer.MIN_VALUE, -6, -6, null, Integer.MAX_VALUE));
        var source = exchangeBuild(FIXED_HASH_DISTRIBUTION, partitions, ImmutableList.of(1), ImmutableList.of(INTEGER), buildPage);

        // The build row with a null key matches nothing, so only a RIGHT join emits it
        List<Long> unmatched = new ArrayList<>();
        TestingExchangeDriver outerDriver = null;
        if (isOuterBuild(joinType)) {
            var outer = join.outerFactory(2, ID, ImmutableList.of(BIGINT, INTEGER));
            var output = new EndpointFactory<Sink>(3, ID, "Result", _ -> page -> {
                for (int position = 0; position < page.positionCount(); position++) {
                    unmatched.add(BIGINT.getLong(page.block(2), position));
                }
                return true;
            });
            outerDriver = TestingExchangeDriver.submit(scheduler, readers.addDriverContext(), outer, output, () -> {
                outer.close();
                output.close();
            });
        }

        var probe = probeFactory(join, 1, ID, joinType, ImmutableList.of(0), ImmutableList.of(1, 0));
        Page input = new Page(
                createIntsBlock(Integer.MAX_VALUE, null, -6, 0, Integer.MIN_VALUE, -6),
                createLongsBlock(10, 11, 12, 13, 14, 15));
        // The build reports null to the coordinator. Equality removes it on the probe side.
        List<Long> keys = ImmutableList.of((long) Integer.MIN_VALUE, -6L, (long) Integer.MAX_VALUE);
        var published = ImmutableMap.of(FILTER, Domain.multipleValues(INTEGER, keys, true));
        List<Row> rows = new ArrayList<>();
        var reader = read(probe, input, _ -> page -> {
            // Both probes see the complete domain, published before the lookup is lent.
            assertThat(domains()).isEqualTo(published);
            for (int position = 0; position < page.positionCount(); position++) {
                assertThat(INTEGER.getInt(page.block(1), position)).isEqualTo(INTEGER.getInt(page.block(3), position));
                rows.add(new Row(BIGINT.getLong(page.block(0), position), page.block(2).isNull(position) ? null : BIGINT.getLong(page.block(2), position)));
            }
            return true;
        }, () -> {});

        publishBuild(join, source, reader, partitions == 4 ? ImmutableList.of(0L, 1L, 2L, 2L) : ImmutableList.of(5L));
        join.noMoreProbes();
        if (outerDriver != null) {
            outerDriver.awaitSuccess();
            assertThat(unmatched).containsExactly(23L);
        }
        assertReservation(0);

        assertThat(domains()).isEqualTo(published);
        var equality = new DynamicFilters.Descriptor(FILTER, new Symbol(INTEGER, "probe_key").toSymbolReference());
        assertThat(equality.applyComparison(domains().get(FILTER))).isEqualTo(Domain.multipleValues(INTEGER, keys));
        assertThat(rows).containsExactlyInAnyOrder(new Row(10, null), new Row(12, 21L), new Row(12, 22L), new Row(14, 20L), new Row(15, 21L), new Row(15, 22L));
    }

    @ParameterizedTest
    @ValueSource(ints = {2, 3})
    void testGatheredIntegerKeys(int keyCount)
            throws Exception
    {
        // Build [second, id, first, third] and probe [third, second, id, first].
        // With two criteria the third column is present but must not affect the join.
        var first = new DynamicFilterId("first");
        var second = new DynamicFilterId("second");
        var third = new DynamicFilterId("third");
        var filters = ImmutableMap.<DynamicFilterId, Integer>builder().put(second, 0).put(first, 2);
        if (keyCount == 3) {
            filters.put(third, 3);
        }
        List<Type> types = ImmutableList.of(INTEGER, BIGINT, INTEGER, INTEGER);
        var collector = JoinDomainCollector.create(task, new DynamicFilterConfig(), new TypeOperators(), filters.buildOrThrow(), types, ImmutableSet.of(), false, true);
        var join = hashJoin(STRATEGY_COMPILER, 1, types, ImmutableList.of(2, 0, 3).subList(0, keyCount), ImmutableList.of(1), collector, Optional.empty());
        Page buildPage = new Page(
                createIntsBlock(17, 17, 19, 17, 17, null, 19, 19),
                createLongSequenceBlock(20, 28),
                createIntsBlock(7, 7, 7, 10, null, 7, 7, 10),
                createIntsBlock(31, 31, 31, 31, 31, 31, 37, null));
        var source = exchangeBuild(SINGLE_DISTRIBUTION, 1, ImmutableList.of(), ImmutableList.of(), buildPage);

        var probe = probeFactory(join, 1, ID, ImmutableList.of(3, 1, 0).subList(0, keyCount), ImmutableList.of(2));
        Page input = new Page(
                createIntsBlock(31, 31, 37, 31, 31, 31, null, 41),
                createIntsBlock(17, 17, 19, 17, 17, null, 19, 19),
                createLongSequenceBlock(10, 18),
                createIntsBlock(7, 7, 7, 10, null, 7, 10, 7));
        List<Row> rows = new ArrayList<>();
        var reader = read(probe, input, _ -> page -> {
            assertThat(page.channelCount()).isEqualTo(2);
            for (int position = 0; position < page.positionCount(); position++) {
                rows.add(new Row(BIGINT.getLong(page.block(0), position), BIGINT.getLong(page.block(1), position)));
            }
            return true;
        }, () -> {});
        publishBuild(join, source, reader, ImmutableList.of(8L));
        join.noMoreProbes();
        assertReservation(0);

        var expected = ImmutableList.<Row>builder()
                .add(new Row(10, 20L), new Row(10, 21L), new Row(11, 20L), new Row(11, 21L), new Row(12, 26L), new Row(13, 23L));
        var expectedDomains = ImmutableMap.<DynamicFilterId, Domain>builder()
                .put(first, Domain.multipleValues(INTEGER, ImmutableList.of(7L, 10L), true))
                .put(second, Domain.multipleValues(INTEGER, ImmutableList.of(17L, 19L), true));
        if (keyCount == 2) {
            expected.add(new Row(12, 22L), new Row(16, 27L), new Row(17, 22L), new Row(17, 26L));
        }
        else {
            expectedDomains.put(third, Domain.multipleValues(INTEGER, ImmutableList.of(31L, 37L), true));
        }
        assertEqualsIgnoreOrder(rows, expected.build());
        assertThat(domains()).isEqualTo(expectedDomains.buildOrThrow());
    }

    @Test
    void testPartitionedBigintKeys()
            throws Exception
    {
        int partitions = 4;
        long high = (1L << 32) + 12;
        var second = new DynamicFilterId("second");
        List<Type> types = ImmutableList.of(BIGINT, BIGINT);
        var collector = JoinDomainCollector.create(task, new DynamicFilterConfig(), new TypeOperators(), ImmutableMap.of(FILTER, 1, second, 0), types, ImmutableSet.of(), false, partitions == 1);
        List<Integer> keys = ImmutableList.of(1, 0);
        var join = hashJoin(STRATEGY_COMPILER, partitions, types, keys, ImmutableList.of(), collector, Optional.empty());
        // The two keys with first component 7 differ only above bit 31 and route to different builders.
        var buildPage = new Page(createLongsBlock(12L, 12L, high, 12L), createLongsBlock(7, 7, 7, 10));
        var source = exchangeBuild(FIXED_HASH_DISTRIBUTION, partitions, keys, types, buildPage);
        var probe = probeFactory(join, 1, ID, ImmutableList.of(0, 2), ImmutableList.of(1));
        var input = new Page(createLongsBlock(7, 7, 10, 10), createLongsBlock(10, 11, 12, 13), createLongsBlock(12L, high, 12L, high));
        List<Long> rows = new ArrayList<>();
        var reader = read(probe, input, _ -> page -> {
            assertThat(page.channelCount()).isOne();
            for (int position = 0; position < page.positionCount(); position++) {
                rows.add(BIGINT.getLong(page.block(0), position));
            }
            return true;
        }, () -> {});
        long retained = publishBuild(join, source, reader, ImmutableList.of(0L, 1L, 1L, 2L));

        // A later split uses the single-position lookup for a run of identical composite keys.
        var repeated = new Page(RunLengthEncodedBlock.create(BIGINT, 7L, 2), createLongsBlock(14, 15), RunLengthEncodedBlock.create(BIGINT, high, 2));
        var credit = SettableFuture.<Void>create();
        var last = read(probe, repeated, context -> page -> {
            assertThat(page.positionCount()).isEqualTo(2);
            context.await(credit, OUTPUT);
            return true;
        }, join::noMoreProbes);
        last.assertBlocked(OUTPUT);
        assertReservation(retained + last.driver().getMemoryUsage());
        cancel(last);
        assertThat(credit.isDone()).isFalse();
        assertReservation(0);
        assertThat(rows).containsExactlyInAnyOrder(10L, 10L, 11L, 12L);
        assertThat(domains()).isEqualTo(ImmutableMap.of(
                FILTER, Domain.multipleValues(BIGINT, ImmutableList.of(7L, 10L)),
                second, Domain.multipleValues(BIGINT, ImmutableList.of(12L, high))));
    }

    private long publishBuild(HashJoin join, EndpointFactory<Source> source, TestingExchangeDriver reader, List<Long> expectedPositions)
            throws Exception
    {
        var build = join.buildFactory(1, ID);
        var ready = join.localBuildReady();
        List<Long> positions = new ArrayList<>();
        long retained = 0;
        for (int partition = 0; partition < expectedPositions.size(); partition++) {
            reader.assertBlocked(OPERATOR);
            assertThat(ready.isDone()).isFalse();
            assertThat(domains()).isEmpty();
            var builder = TestingExchangeDriver.submit(scheduler, builders.addDriverContext(), source, build, () -> {});
            builder.awaitSuccess();
            positions.add(output(builder).outputPositions());
            retained += output(builder).outputDataSize();
        }
        source.close();
        build.close();
        ready.get(10, SECONDS);
        reader.awaitSuccess();
        assertEqualsIgnoreOrder(positions, expectedPositions);
        assertThat(retained).isPositive();
        assertReservation(retained);
        return retained;
    }

    @ParameterizedTest
    @CsvSource({"false, false", "true, false", "true, true"})
    void testCompositeLocalFilters(boolean reverseFilters, boolean cancel)
            throws Exception
    {
        int partitions = 4;
        var order = new DynamicFilterId("order");
        var supplier = new DynamicFilterId("supplier");
        var channels = reverseFilters ? ImmutableMap.of(supplier, 2, order, 0) : ImmutableMap.of(order, 0, supplier, 2);
        List<Type> types = ImmutableList.of(BIGINT, createVarcharType(25), BIGINT);
        List<Integer> keys = ImmutableList.of(0, 2);
        var collector = JoinDomainCollector.create(task, new DynamicFilterConfig(), PLANNER_CONTEXT.getTypeOperators(), channels, types, channels.keySet(), false, partitions == 1);
        var join = hashJoin(STRATEGY_COMPILER, partitions, types, keys, ImmutableList.of(1), collector, Optional.empty());
        var ready = join.localBuildReady();

        var orderKey = new Symbol(BIGINT, "orderkey");
        var supplierKey = new Symbol(BIGINT, "suppkey");
        var orderColumn = new TestingColumnHandle("orderkey");
        var supplierColumn = new TestingColumnHandle("suppkey");
        var scan = new TableScanNode(
                TABLE_SCAN_NODE_ID,
                TEST_TABLE_HANDLE,
                ImmutableList.of(orderKey, supplierKey),
                ImmutableMap.of(orderKey, orderColumn, supplierKey, supplierColumn),
                TupleDomain.all(),
                Optional.empty(),
                false,
                Optional.empty());
        DynamicFilter filter = ScanDynamicFilters.create(task, scan, ImmutableList.of(
                new DynamicFilters.Descriptor(order, orderKey.toSymbolReference()),
                new DynamicFilters.Descriptor(supplier, supplierKey.toSymbolReference())), PLANNER_CONTEXT);

        record ScanOpen(TupleDomain<ColumnHandle> predicate, boolean buildReady, boolean filtersComplete) {}

        var opened = new AtomicReference<ScanOpen>();
        PageSourceProvider provider = (_, _, _, _, _, predicate, memory) -> {
            opened.set(new ScanOpen(predicate.getCurrentPredicate(), ready.isDone(), predicate.isComplete()));
            // (13, 103) passes both column predicates but is absent from the build.
            var input = new Page(createLongsBlock(7, 7, 13, 16, 13), createLongsBlock(101, 103, 101, 107, 103));
            return new FixedPageSource(ImmutableList.of(input), memory);
        };
        var input = TableScanBatchSource.createOperatorFactory(
                0,
                scan.getId(),
                (_, _) -> provider,
                scan.getTable(),
                Optional.empty(),
                ImmutableList.of(orderColumn, supplierColumn),
                ImmutableList.of(BIGINT, BIGINT),
                filter,
                task.aggregateUserMemoryContext(),
                ready);
        var probe = probeFactory(join, 1, ID, ImmutableList.of(0, 1), ImmutableList.of(0, 1));

        record Match(long orderKey, long supplierKey, String name) {}

        List<Match> rows = new ArrayList<>();
        var result = new EndpointFactory<Sink>(2, ID, "Result", _ -> page -> {
            for (int position = 0; position < page.positionCount(); position++) {
                rows.add(new Match(
                        BIGINT.getLong(page.block(0), position),
                        BIGINT.getLong(page.block(1), position),
                        VARCHAR.getSlice(page.block(2), position).toStringUtf8()));
            }
            return true;
        });
        var reader = TestingExchangeDriver.submit(scheduler, readers.addDriverContext(1), input, ImmutableList.of(probe), result, Optional.of(SPLIT.split()), () -> {
            input.close();
            result.close();
            join.noMoreProbes();
        });
        reader.assertBlocked(OPERATOR);

        // Only the last partition contributes order 16 and supplier 107.
        var page = new Page(
                createLongsBlock(7, 7, 7, 13, 16),
                createStringsBlock("alpha", "beta", "gamma", "delta", "omega"),
                createLongsBlock(101, 101, 103, 101, 107));
        var source = exchangeBuild(FIXED_HASH_DISTRIBUTION, partitions, keys, ImmutableList.of(BIGINT, BIGINT), page);
        var build = join.buildFactory(2, ID);
        for (int partition = 0; partition < partitions - 1; partition++) {
            var builder = TestingExchangeDriver.submit(scheduler, builders.addDriverContext(), source, build, () -> {});
            builder.awaitSuccess();
            assertThat(output(builder).outputPositions()).isEqualTo(partition == 0 ? 2 : 1);
        }
        var release = SettableFuture.<Void>create();
        var delay = new OperatorFactory(1, ID, "DelayBuild", context -> (lastPage, output) -> {
            assertThat(lastPage.positionCount()).isOne();
            assertThat(BIGINT.getLong(lastPage.block(0), 0)).isEqualTo(16);
            assertThat(BIGINT.getLong(lastPage.block(2), 0)).isEqualTo(107);
            context.await(release, OPERATOR);
            return output.emit(lastPage);
        });
        var last = TestingExchangeDriver.submit(scheduler, builders.addDriverContext(), source, ImmutableList.of(delay), build, () -> {
            source.close();
            build.close();
        });
        last.assertBlocked(OPERATOR);
        reader.assertBlocked(OPERATOR);
        assertThat(ready.isDone()).isFalse();
        assertThat(domains()).isEmpty();
        assertThat(filter.isComplete()).isFalse();
        assertThat(filter.getCurrentPredicate().isAll()).isTrue();
        assertThat(opened.get()).isNull();
        if (cancel) {
            cancel(reader);
            cancel(last);
            assertThat(ready.isCancelled()).isTrue();
            assertThat(domains()).isEmpty();
            assertThat(filter.isComplete()).isFalse();
            assertThat(filter.getCurrentPredicate().isAll()).isTrue();
            assertThat(opened.get()).isNull();
            assertThat(rows).isEmpty();
            return;
        }

        release.set(null);
        last.awaitSuccess();
        reader.awaitSuccess();
        Domain orders = Domain.multipleValues(BIGINT, ImmutableList.of(7L, 13L, 16L));
        Domain suppliers = Domain.multipleValues(BIGINT, ImmutableList.of(101L, 103L, 107L));
        assertThat(domains()).isEqualTo(ImmutableMap.of(order, orders, supplier, suppliers));
        TupleDomain<ColumnHandle> expected = TupleDomain.withColumnDomains(ImmutableMap.of(orderColumn, orders, supplierColumn, suppliers));
        assertThat(opened.get()).isEqualTo(new ScanOpen(expected, true, true));
        var scanStats = reader.driver().getOperatorStats().getFirst();
        assertThat(scanStats.getDynamicFilterSplitsProcessed()).isOne();
        assertThat(scanStats.getOutputPositions()).isEqualTo(5);
        assertThat(rows).containsExactlyInAnyOrder(
                new Match(7, 101, "alpha"),
                new Match(7, 101, "beta"),
                new Match(7, 103, "gamma"),
                new Match(13, 101, "delta"),
                new Match(16, 107, "omega"));
    }

    @Test
    void testGatheredIntegerJoinWithoutOutputColumns()
            throws Exception
    {
        List<Type> types = ImmutableList.of(INTEGER);
        var collector = JoinDomainCollector.create(task, new DynamicFilterConfig(), new TypeOperators(), ImmutableMap.of(FILTER, 0), types, ImmutableSet.of(), false, true);
        var join = hashJoin(STRATEGY_COMPILER, 1, types, 0, ImmutableList.of(), collector);
        var source = exchangeBuild(SINGLE_DISTRIBUTION, 1, ImmutableList.of(), ImmutableList.of(), new Page(createIntsBlock(7, 7, null, 11)));
        var build = join.buildFactory(1, ID);
        TestingExchangeDriver.submit(scheduler, builders.addDriverContext(), source, build, () -> {
            source.close();
            build.close();
        }).awaitSuccess();
        join.localBuildReady().get(10, SECONDS);
        assertThat(domains()).isEqualTo(ImmutableMap.of(FILTER, Domain.multipleValues(INTEGER, ImmutableList.of(7L, 11L), true)));

        // A downstream count(*) needs every match even though neither side projects any columns.
        var probe = probeFactory(join, 1, ID, 0, ImmutableList.of());
        var reader = read(probe, new Page(createIntsBlock(7, 0, null, 11, 7)), _ -> page -> {
            assertThat(page.channelCount()).isZero();
            return true;
        }, join::noMoreProbes);
        reader.awaitSuccess();
        assertThat(output(reader).inputPositions()).isEqualTo(5);
    }

    @ParameterizedTest
    @ValueSource(ints = {1, 4})
    void testResidualFilter(int partitions)
            throws Exception
    {
        var brand = new Symbol(createVarcharType(10), "brand");
        var quantity = new Symbol(createDecimalType(12, 2), "quantity");
        var threshold = new Constant(quantity.type(), 1000L);
        var predicate = or(
                and(comparison(EQUAL, brand.toSymbolReference(), new Constant(brand.type(), utf8Slice("A"))),
                        comparison(LESS_THAN_OR_EQUAL, quantity.toSymbolReference(), threshold)),
                and(comparison(EQUAL, brand.toSymbolReference(), new Constant(brand.type(), utf8Slice("B"))),
                        comparison(GREATER_THAN_OR_EQUAL, quantity.toSymbolReference(), threshold)));
        // Build [id, key, brand] precedes compact probe filter layout [quantity].
        // Probe is [key, quantity, id]; neither filter input is projected.
        var filter = filterCompiler().compileJoinFilterFunction(predicate, ImmutableMap.of(brand, 2, quantity, 3), 3, getCharVarcharCoercion(TEST_SESSION));
        List<Type> types = ImmutableList.of(BIGINT, BIGINT, brand.type());
        var collector = JoinDomainCollector.create(task, new DynamicFilterConfig(), new TypeOperators(), ImmutableMap.of(FILTER, 1), types, ImmutableSet.of(), false, partitions == 1);
        var join = hashJoin(STRATEGY_COMPILER, partitions, types, 1, ImmutableList.of(0), collector, Optional.of(filter));
        Page buildPage = new Page(
                createLongsBlock(20, 21, 22, 23, 24, 25),
                createLongsBlock(7L, 7L, 7L, 7L, null, 11L),
                createStringsBlock("A", "B", "C", null, "A", "C"));
        var source = partitions == 1
                ? exchangeBuild(SINGLE_DISTRIBUTION, 1, ImmutableList.of(), ImmutableList.of(), buildPage)
                : exchangeBuild(FIXED_HASH_DISTRIBUTION, partitions, ImmutableList.of(1), ImmutableList.of(BIGINT), buildPage);
        var build = join.buildFactory(1, ID);
        long retained = 0;
        for (int partition = 0; partition < partitions; partition++) {
            var builder = TestingExchangeDriver.submit(scheduler, builders.addDriverContext(), source, build, () -> {});
            builder.awaitSuccess();
            retained += output(builder).outputDataSize();
        }
        source.close();
        build.close();

        var probe = probeFactory(join, 1, ID, INNER, ImmutableList.of(0), ImmutableList.of(1), ImmutableList.of(2));
        Page rejected = new Page(createLongsBlock(null, 11L, 9L), createLongsBlock(900, 1000, 1100), createLongsBlock(1, 2, 3));
        read(probe, rejected, _ -> _ -> {
            throw new AssertionError("Null, rejected or absent key produced output");
        }, () -> {}).awaitSuccess();
        assertReservation(retained);

        // One, two, one and zero eligible rows for the very same RLE key.
        Page repeated = new Page(RunLengthEncodedBlock.create(BIGINT, 7L, 4), createLongsBlock(900L, 1000L, 1100L, null), createLongsBlock(10, 11, 12, 13));
        List<Row> rows = new ArrayList<>();
        read(probe, repeated, _ -> page -> {
            assertThat(page.channelCount()).isEqualTo(2);
            for (int position = 0; position < page.positionCount(); position++) {
                rows.add(new Row(BIGINT.getLong(page.block(0), position), BIGINT.getLong(page.block(1), position)));
            }
            return true;
        }, join::noMoreProbes).awaitSuccess();
        assertThat(domains()).isEqualTo(ImmutableMap.of(FILTER, Domain.multipleValues(BIGINT, ImmutableList.of(7L, 11L), true)));
        assertThat(rows).containsExactlyInAnyOrder(new Row(10, 20L), new Row(11, 20L), new Row(11, 21L), new Row(12, 21L));
        assertReservation(0);
    }

    @Test
    void testResidualFilterFailure()
            throws Exception
    {
        var numerator = new Symbol(BIGINT, "numerator");
        var denominator = new Symbol(BIGINT, "denominator");
        var coercion = getCharVarcharCoercion(TEST_SESSION);
        var divide = PLANNER_CONTEXT.getMetadata().resolveOperator(coercion, DIVIDE, ImmutableList.of(BIGINT, BIGINT));
        var predicate = comparison(GREATER_THAN, call(divide, numerator.toSymbolReference(), denominator.toSymbolReference()), new Constant(BIGINT, 0L));
        var filter = filterCompiler().compileJoinFilterFunction(predicate, ImmutableMap.of(numerator, 1, denominator, 2), 2, coercion);
        var join = hashJoin(STRATEGY_COMPILER, 1, ImmutableList.of(BIGINT, BIGINT), 0, ImmutableList.of(), Optional.empty(), Optional.of(filter));
        build(join, new Page(createLongsBlock(7), createLongsBlock(10))).awaitSuccess();
        var probe = probeFactory(join, 1, ID, INNER, ImmutableList.of(0), ImmutableList.of(1), ImmutableList.of());
        Page input = new Page(RunLengthEncodedBlock.create(BIGINT, 7L, 2), createLongsBlock(1, 0));
        var reader = read(probe, input, _ -> _ -> {
            throw new AssertionError("Buffered output escaped after a filter failure");
        }, join::noMoreProbes);
        assertThatThrownBy(() -> reader.done().get(10, SECONDS)).cause()
                .satisfies(cause -> assertThatTrinoException(cause).hasErrorCode(DIVISION_BY_ZERO));
        assertThat(reader.driver().getMemoryUsage()).isZero();
        assertReservation(0);
    }

    @Test
    void testResidualFilterCreationFailure()
            throws Exception
    {
        var failure = new IllegalStateException("Cannot create join filter");
        JoinFilterFunctionFactory filter = (_, _, _) -> {
            throw failure;
        };
        var join = hashJoin(STRATEGY_COMPILER, 1, ImmutableList.of(BIGINT, BIGINT), 0, ImmutableList.of(), Optional.empty(), Optional.of(filter));
        var reader = read(probeFactory(join, 1, ID, INNER, ImmutableList.of(1), ImmutableList.of(), ImmutableList.of()), PROBE, _ -> _ -> true, join::noMoreProbes);
        reader.assertBlocked(OPERATOR);
        var builder = build(join, BUILD);
        assertThatThrownBy(() -> builder.done().get(10, SECONDS)).cause().isSameAs(failure);
        assertThatThrownBy(() -> reader.done().get(10, SECONDS)).hasCauseInstanceOf(CancellationException.class);
        assertThat(join.localBuildReady().isCancelled()).isTrue();
        assertReservation(0);
    }

    private static JoinFilterFunctionCompiler filterCompiler()
    {
        return new JoinFilterFunctionCompiler(PLANNER_CONTEXT.getFunctionManager(), PLANNER_CONTEXT.getMetadata(), PLANNER_CONTEXT.getTypeManager());
    }

    private record Row(long id, Long value) {}

    private enum BatchProbe
    {
        DRAIN,
        REFUSE_SELECTION,
        EMPTY_BUILD,
        NO_MATCH,
        CANCEL_BEFORE_BUILD,
        CANCEL_OUTPUT,
    }

    @ParameterizedTest
    @EnumSource(BatchProbe.class)
    void testBorrowedProbe(BatchProbe outcome)
            throws Exception
    {
        var join = hashJoin(STRATEGY_COMPILER, 1, ImmutableList.of(BIGINT, BIGINT), 0, ImmutableList.of(1));
        var probe = probeFactory(join, 1, ID, 1, ImmutableList.of(0));
        var keyRows = new AtomicInteger();
        var payloadRows = new AtomicInteger();
        var source = new EndpointFactory<Source>(0, ID, "Reader", context -> output -> {
            // Load the payload only on demand. Recycle every borrowed buffer
            // both on an accepted selection and when the producer resumes.
            var ids = new AtomicReference<>(createLongSequenceBlock(10, 17));
            Long[] keys = {7L, 7L, null, 9L, 7L, 8L, 8L};
            var buffers = new ArrayList<LongArrayBlock>();
            var memory = context.localMemoryContext();
            Runnable recycle = () -> {
                buffers.forEach(block -> Arrays.fill(block.getRawValues(), -1));
                buffers.clear();
                memory.setBytes(ids.get().getRetainedSizeInBytes());
            };
            memory.setBytes(ids.get().getRetainedSizeInBytes());
            Batch input = Batch.source(7, 3, positions -> {
                if (outcome == BatchProbe.REFUSE_SELECTION) {
                    return false;
                }
                ids.set(ids.get().copyPositions(positions.getPositions(), positions.getOffset(), positions.size()));
                recycle.run();
                return true;
            }, channel -> {
                int size = ids.get().getPositionCount();
                LongArrayBlock block = switch (channel) {
                    case 0 -> {
                        payloadRows.addAndGet(size);
                        yield (LongArrayBlock) ids.get().copyPositions(IntStream.range(0, size).toArray(), 0, size);
                    }
                    case 1 -> {
                        keyRows.addAndGet(size);
                        yield (LongArrayBlock) createLongsBlock(IntStream.range(0, size)
                                .mapToObj(i -> keys[toIntExact(BIGINT.getLong(ids.get(), i)) - 10])
                                .toList());
                    }
                    default -> throw new AssertionError("Unused column loaded");
                };
                buffers.add(block);
                memory.addBytes(block.getRetainedSizeInBytes());
                return block;
            });
            try {
                output.emitFinal(input.select(positionsList(new int[] {-1, 0, 2, 3, 4, 6, -1}, 1, 5)));
            }
            finally {
                input.release();
                recycle.run();
                memory.setBytes(0);
            }
        });
        var credit = SettableFuture.<Void>create();
        var borrowed = new AtomicReference<Batch>();
        List<Row> pairs = new ArrayList<>();
        var sink = new EndpointFactory<Sink>(2, ID, "Result", context -> input -> {
            borrowed.set(input);
            context.await(credit, OUTPUT);
            var ids = input.block(0);
            var values = input.block(1);
            for (int i = 0; i < input.positionCount(); i++) {
                pairs.add(new Row(BIGINT.getLong(ids, i), (Long) BIGINT.getObjectValue(values, i)));
            }
            return true;
        });
        var reader = TestingExchangeDriver.submit(scheduler, readers.addDriverContext(), source, ImmutableList.of(probe), sink, () -> {
            source.close();
            sink.close();
            join.noMoreProbes();
        });
        try {
            reader.assertBlocked(OPERATOR);
            assertThat(keyRows).hasValue(0);
            assertThat(payloadRows).hasValue(0);
            if (outcome == BatchProbe.CANCEL_BEFORE_BUILD) {
                cancel(reader);
                return;
            }
            if (outcome == BatchProbe.EMPTY_BUILD || outcome == BatchProbe.NO_MATCH) {
                if (outcome == BatchProbe.EMPTY_BUILD) {
                    build(join).awaitSuccess();
                }
                else {
                    build(join, new Page(createLongsBlock(100), createLongsBlock(101))).awaitSuccess();
                }
                credit.set(null);
                reader.awaitSuccess();
                assertThat(borrowed).hasValue(null);
                assertThat(keyRows).hasValue(outcome == BatchProbe.EMPTY_BUILD ? 0 : 5);
                assertThat(payloadRows).hasValue(0);
                return;
            }

            var publisher = build(join, BUILD);
            publisher.awaitSuccess();
            reader.assertBlocked(OUTPUT);
            assertThat(keyRows).hasValue(outcome == BatchProbe.REFUSE_SELECTION ? 7 : 5);
            assertThat(payloadRows).hasValue(0);
            long lookup = output(publisher).outputDataSize();
            assertThat(lookup).isPositive();
            assertReservation(lookup + reader.driver().getMemoryUsage());
            var operator = reader.driver().getV2Accounting().operators().get(1);
            assertThat(operator.operatorMemory().primarySlotBytesOpaque()).isZero();
            assertThat(operator.operatorMemory().usedBytesOpaque())
                    .isEqualTo(cursorBytes(5, 5) + sizeOfIntArray(3) + sizeOfIntArray(5) + builtLongBlockBytes(5, true));
            var pool = task.getQueryContext().getMemoryPool();
            TaskId peer = new TaskId(task.getTaskId().stageId(), 1, 0);
            long available = pool.getFreeBytes();
            assertThat(pool.tryReserve(peer, "peer", available + 1)).isFalse();
            assertThat(pool.tryReserve(peer, "peer", available)).isTrue();
            pool.free(peer, "peer", available);
            if (outcome == BatchProbe.CANCEL_OUTPUT) {
                cancel(reader);
                assertThat(payloadRows).hasValue(0);
            }
            else {
                credit.set(null);
                reader.awaitSuccess();
                assertThat(payloadRows).hasValue(outcome == BatchProbe.REFUSE_SELECTION ? 7 : 3);
                assertEqualsIgnoreOrder(pairs, ImmutableList.of(
                        new Row(10, 20L), new Row(10, 21L), new Row(14, 20L), new Row(14, 21L), new Row(16, null)));
            }
            assertThatThrownBy(() -> borrowed.get().block(0)).isInstanceOf(IllegalStateException.class).hasMessage("Batch used outside its call");
            assertReservation(0);
            assertThat(pool.tryReserve(peer, "peer", pool.getMaxBytes())).isTrue();
            pool.free(peer, "peer", pool.getMaxBytes());
        }
        finally {
            credit.set(null);
        }
    }

    // An unfiltered 1-key, 1-partition cursor that has recorded this many output positions
    // and grown its lookup scratch to this many probe positions
    private static long cursorBytes(int positions, int lookupPositions)
    {
        var indices = new IntArrayList();
        for (int position = 0; position < positions; position++) {
            indices.add(position);
        }
        long lookupArrays = lookupPositions == 0 ? 0 : 2L * sizeOfLongArray(lookupPositions) + sizeOfIntArray(lookupPositions);
        return sizeOf(indices.elements()) + HashJoinCursor.initialBytes(1) + lookupArrays;
    }

    private static long builtLongBlockBytes(int positions)
    {
        return builtLongBlockBytes(positions, false);
    }

    private static long builtLongBlockBytes(int positions, boolean withNull)
    {
        var builder = new PageBuilder(ImmutableList.of(BIGINT));
        for (int i = 0; i < positions; i++) {
            builder.declarePosition();
            if (withNull && i == positions - 1) {
                builder.getBlockBuilder(0).appendNull();
            }
            else {
                BIGINT.writeLong(builder.getBlockBuilder(0), i);
            }
        }
        return builder.getBlockBuilder(0).build().getRetainedSizeInBytes();
    }

    private enum SelectionMode
    {
        ACCEPT,
        REFUSE,
        REFUSE_THEN_ACCEPT,
        ACCEPT_THEN_REFUSE,
    }

    private record Selection(List<Integer> relative, List<Integer> physical, boolean accepted) {}

    private record RepeatedStorage(int capacity, long composedArrays, long result) {}

    @ParameterizedTest
    @CsvSource({
            "false, ACCEPT",
            "false, REFUSE",
            "false, REFUSE_THEN_ACCEPT",
            "true, ACCEPT",
            "true, REFUSE",
            "true, REFUSE_THEN_ACCEPT",
            "true, ACCEPT_THEN_REFUSE",
    })
    void testRepeatedProbeStorage(boolean gaps, SelectionMode mode)
            throws Exception
    {
        int fanout = 1024;
        List<Integer> all = IntStream.range(0, 32).boxed().toList();
        List<Integer> sparse = List.of(1, 9, 17, 25, 31);
        List<Integer> matched = gaps ? List.of(1, 17, 31) : sparse;
        int matches = matched.size() * fanout;
        var join = hashJoin(STRATEGY_COMPILER, 1, ImmutableList.of(BIGINT, BIGINT), 0, ImmutableList.of(1));
        var publisher = build(join, new Page(createLongRepeatBlock(7, fanout), createLongSequenceBlock(0, fanout)));
        publisher.awaitSuccess();
        long lookup = output(publisher).outputDataSize();
        assertThat(lookup).isPositive();
        var probe = probeFactory(join, 1, ID, 1, ImmutableList.of(0));

        List<Selection> requests = new ArrayList<>();
        List<List<Integer>> keys = new ArrayList<>();
        List<List<Integer>> payloads = new ArrayList<>();
        var source = new EndpointFactory<Source>(0, ID, "SparseReader", context -> output -> {
            var active = new AtomicReference<>(all);
            var selected = positionsList(new int[] {-1, 1, 9, 17, 25, 31, -1}, 1, sparse.size());
            var memory = context.localMemoryContext();
            memory.setBytes(selected.getRetainedSizeInBytes());
            Batch input = Batch.source(all.size(), 3, positions -> {
                // A reader may change its decision after loading the key.
                boolean accept = switch (mode) {
                    case ACCEPT -> true;
                    case REFUSE -> false;
                    case REFUSE_THEN_ACCEPT -> !keys.isEmpty();
                    case ACCEPT_THEN_REFUSE -> keys.isEmpty();
                };
                var relative = Arrays.stream(positions.getPositions(), positions.getOffset(), positions.getOffset() + positions.size()).boxed().toList();
                var physical = relative.stream().map(active.get()::get).toList();
                requests.add(new Selection(relative, physical, accept));
                if (accept) {
                    active.set(physical);
                    memory.setBytes(selected.getRetainedSizeInBytes());
                }
                return accept;
            }, channel -> {
                var rows = active.get();
                var block = switch (channel) {
                    case 0 -> {
                        payloads.add(rows);
                        yield createLongsBlock(rows.stream().map(row -> 100L + row).toList());
                    }
                    case 1 -> {
                        keys.add(rows);
                        // Excluded rows also match. Miss two interior ordinals in the subset.
                        yield createLongsBlock(rows.stream().map(row -> gaps && (row == 9 || row == 25) ? 8L : 7L).toList());
                    }
                    default -> throw new AssertionError("Unused column loaded");
                };
                memory.addBytes(block.getRetainedSizeInBytes());
                return block;
            });
            try {
                assertThat(output.emitFinal(input.select(selected))).isTrue();
            }
            finally {
                input.release();
                memory.setBytes(0);
            }
        });

        var credit = SettableFuture.<Void>create();
        var storage = new AtomicReference<RepeatedStorage>();
        var sink = new EndpointFactory<Sink>(2, ID, "Result", context -> input -> {
            assertThat(input.positionCount()).isEqualTo(matches);
            var values = input.block(1);
            storage.set(repeatedStorage(input, matched.size(), values.getRetainedSizeInBytes()));
            context.await(credit, OUTPUT);
            var ids = input.block(0);
            // One build driver returns a key's matches in build order. Check every pair in cursor order.
            for (int i = 0; i < matches; i++) {
                if (BIGINT.getLong(ids, i) != 100 + matched.get(i / fanout) || BIGINT.getLong(values, i) != i % fanout) {
                    throw new AssertionError("Wrong probe or build row at position " + i);
                }
            }
            return true;
        });
        var reader = TestingExchangeDriver.submit(scheduler, readers.addDriverContext(), source, ImmutableList.of(probe), sink, () -> {
            source.close();
            sink.close();
            join.noMoreProbes();
        });

        boolean acceptFilter = mode == SelectionMode.ACCEPT || mode == SelectionMode.ACCEPT_THEN_REFUSE;
        boolean acceptMatches = mode == SelectionMode.ACCEPT || mode == SelectionMode.REFUSE_THEN_ACCEPT;
        List<Integer> keyRows = acceptFilter ? sparse : all;
        try {
            reader.assertBlocked(OUTPUT);
            assertThat(keys).containsExactly(keyRows);
            assertThat(payloads).isEmpty();
            var first = new Selection(sparse, sparse, acceptFilter);
            if (acceptFilter && !gaps) {
                assertThat(requests).containsExactly(first);
            }
            else {
                // A refused sparse filter still permits a second offer, even for full matches.
                var relative = acceptFilter ? List.of(0, 2, 4) : matched;
                assertThat(requests).containsExactly(first, new Selection(relative, matched, acceptMatches));
            }

            var operator = reader.driver().getV2Accounting().operators().get(1);
            assertThat(operator.operatorType()).isEqualTo("HashJoinOperator");
            assertThat(operator.operatorMemory().primarySlotBytesOpaque()).isZero();
            assertThat(operator.operatorMemory().usedBytesOpaque())
                    .isEqualTo(cursorBytes(matches, sparse.size()) + sizeOfIntArray(matched.size()) + sizeOfIntArray(matches) + storage.get().result());
            assertThat(storage.get().capacity()).isEqualTo(matched.size());
            assertThat(storage.get().composedArrays()).isEqualTo(sizeOfIntArray(matched.size()) + sizeOfIntArray(matches));
            assertReservation(lookup + reader.driver().getMemoryUsage());
        }
        finally {
            credit.set(null);
            reader.awaitSuccess();
        }
        assertThat(output(reader).inputPositions()).isEqualTo(matches);
        assertThat(keys).containsExactly(keyRows);
        assertThat(payloads).containsExactly(acceptMatches ? matched : keyRows);
        assertReservation(0);
    }

    // Inspect the two borrowed row mappings on the driver thread. Keep only sizes across the wait.
    private static RepeatedStorage repeatedStorage(Batch input, int distinct, long buildBytes)
    {
        Object expanded = field(input, "rows");
        Object narrowed = field(expanded, "parent");
        var positions = (SelectedPositions) field(expanded, "selection");
        var probes = (SelectedPositions) field(narrowed, "selection");
        var absolutePositions = (SelectedPositions) field(expanded, "absolute");
        var absoluteProbes = (SelectedPositions) field(narrowed, "absolute");
        assertThat(positions.getPositions()).hasSize(input.positionCount());
        assertThat(probes.size()).isEqualTo(distinct);
        assertThat(absolutePositions.getPositions()).isNotSameAs(positions.getPositions()).hasSize(input.positionCount());
        assertThat(absoluteProbes.getPositions()).isNotSameAs(probes.getPositions()).hasSize(distinct);
        return new RepeatedStorage(
                probes.getPositions().length,
                sizeOf(absolutePositions.getPositions()) + sizeOf(absoluteProbes.getPositions()),
                buildBytes);
    }

    private static Object field(Object target, String name)
    {
        try {
            var field = target.getClass().getDeclaredField(name);
            field.setAccessible(true);
            return field.get(target);
        }
        catch (ReflectiveOperationException failure) {
            throw new AssertionError(failure);
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void testRepeatedProbeTaskOutput(boolean cancel)
            throws Exception
    {
        int fanout = 32;
        int matches = 2 * fanout;
        var join = hashJoin(STRATEGY_COMPILER, 1, ImmutableList.of(BIGINT, BIGINT), 0, ImmutableList.of(1));
        var publisher = build(join, new Page(createLongRepeatBlock(7, fanout), createLongSequenceBlock(0, fanout)));
        publisher.awaitSuccess();
        var probe = probeFactory(join, 1, ID, 1, ImmutableList.of(2, 0));

        var id = new OutputBufferId(0);
        var buffer = new PartitionedOutputBuffer(
                task.getTaskId().attemptId(),
                new OutputBufferStateMachine(task.getTaskId(), directExecutor()),
                PipelinedOutputBuffers.createInitial(PARTITIONED).withBuffer(id, 0).withNoMoreBufferIds(),
                DataSize.ofBytes(1),
                Lazy.from(() -> task.aggregateUserMemoryContext().newLocalMemoryContext("output")),
                directExecutor());
        var serde = createTestingPagesSerdeFactory();
        long[] values = {7, 9, 7};
        List<Integer> loads = new ArrayList<>();
        var source = new EndpointFactory<Source>(0, ID, "Reader", context -> output -> {
            var memory = context.localMemoryContext();
            Batch input = Batch.source(3, 3, positions -> {
                // Reuse the key array for reader positions, then for the payload after credit.
                assertThat(positions.size()).isEqualTo(2);
                for (int i = 0; i < positions.size(); i++) {
                    values[i] = positions.getPositions()[positions.getOffset() + i];
                }
                return true;
            }, channel -> {
                loads.add(channel);
                LongArrayBlock block = switch (channel) {
                    case 1 -> new LongArrayBlock(3, Optional.empty(), values);
                    case 2 -> {
                        values[0] += 100;
                        values[1] += 100;
                        yield new LongArrayBlock(2, Optional.empty(), values);
                    }
                    default -> throw new AssertionError("Unused probe payload loaded");
                };
                memory.setBytes(block.getRetainedSizeInBytes());
                return block;
            });
            try {
                assertThat(output.emitFinal(input)).isTrue();
                // Only the initial page has been published. The sink must own its pending rows.
                assertThat(buffer.getInfo().totalPagesSent()).isOne();
            }
            finally {
                input.release();
                Arrays.fill(values, -1);
                memory.setBytes(0);
            }
        });

        // The join emits (payload, unused, build). Repeat both visible columns in reverse order.
        var sink = TaskOutputSink.createFactory(
                2,
                ID,
                buffer,
                new PageChannelSelector(2, 0, 2, 0),
                Optional.of(ImmutableList.of(2, 0, 2, 0)),
                nCopies(4, BIGINT),
                serde,
                Optional.empty());
        try (source;
                sink) {
            buffer.enqueue(ImmutableList.of(serde.createSerializer(Optional.empty()).serialize(new Page(createLongsBlock(-1)))));
            var reader = TestingExchangeDriver.submit(scheduler, readers.addDriverContext(), source, ImmutableList.of(probe), sink, join::noMoreProbes);
            reader.assertBlocked(OUTPUT);
            var operator = reader.driver().getV2Accounting().operators().get(1);
            assertThat(operator.operatorType()).isEqualTo("HashJoinOperator");
            assertThat(operator.inputPositions()).isEqualTo(3);
            assertThat(operator.operatorMemory().primarySlotBytesOpaque()).isZero();
            assertThat(operator.operatorMemory().usedBytesOpaque()).isZero();
            assertThat(output(reader).operatorType()).isEqualTo("TaskOutputSink");
            assertThat(output(reader).inputPositions()).isZero();
            assertThat(loads).isEmpty();
            assertThat(values).containsExactly(7, 9, 7);
            assertReservation(output(publisher).outputDataSize() + reader.driver().getMemoryUsage() + buffer.getInfo().totalBufferedBytes());

            if (cancel) {
                cancel(reader);
                assertThat(loads).isEmpty();
                assertThat(output(reader).outputPositions()).isZero();
                buffer.acknowledge(id, 1);
            }
            else {
                buffer.acknowledge(id, 1);
                var result = buffer.get(id, 1, DataSize.of(1, MEGABYTE)).get(10, SECONDS);
                reader.assertBlocked(OUTPUT);
                assertThat(result.serializedPages()).hasSize(1);
                Page page = serde.createDeserializer(Optional.empty()).deserialize(result.serializedPages().getFirst());
                assertThat(page.getChannelCount()).isEqualTo(4);
                assertThat(page.getPositionCount()).isEqualTo(matches);
                // One build driver returns a key's matches in build order.
                for (int i = 0; i < matches; i++) {
                    long build = i % fanout;
                    long payload = i < fanout ? 100 : 102;
                    assertThat(BIGINT.getObjectValue(page.getBlock(0), i)).isEqualTo(build);
                    assertThat(BIGINT.getObjectValue(page.getBlock(1), i)).isEqualTo(payload);
                    assertThat(BIGINT.getObjectValue(page.getBlock(2), i)).isEqualTo(build);
                    assertThat(BIGINT.getObjectValue(page.getBlock(3), i)).isEqualTo(payload);
                }
                buffer.acknowledge(id, 2);
                reader.awaitSuccess();
                assertThat(loads).containsExactly(1, 2);
                assertThat(output(reader).inputPositions()).isEqualTo(matches);
                assertThat(output(reader).outputPositions()).isEqualTo(matches);
            }
            // The probe parks before loading keys while the sink is full; on grant it loads keys, narrowed payload, and the build block.
            int loadedPositions = cancel ? 0 : 3 + 2 + matches;
            assertThat(output(reader).inputDataSize()).isEqualTo((long) loadedPositions * LongArrayBlock.SIZE_IN_BYTES_PER_POSITION);
            assertThat(values).containsExactly(-1, -1, -1);
            assertThat(buffer.getInfo().totalBufferedBytes()).isZero();
            assertThat(reader.driver().getRevocableMemoryUsage()).isZero();
            assertReservation(0);
        }
        finally {
            buffer.destroy();
        }
        assertThat(task.getRevocableMemoryReservation().toBytes()).isZero();
        assertThat(task.getQueryContext().getMemoryPool().getReservedRevocableBytes()).isZero();
    }

    // Where two probe rows of one key read from. Values give a run of one bigint
    // key. A replicated probe borrows a bigint key from its scan. Only a partitioned
    // probe, which reads stable pages from its remote source, can have an integer key.
    private enum ProbeInput
    {
        VALUES,
        BORROWED,
        PARTITIONED,
    }

    @ParameterizedTest
    @CsvSource({
            "0, VALUES",
            "1, VALUES",
            MAX_BATCH_SIZE + ", VALUES",
            (MAX_BATCH_SIZE + 1) + ", VALUES",
            (MAX_BATCH_SIZE + 1) + ", BORROWED",
            (MAX_BATCH_SIZE + 1) + ", PARTITIONED",
    })
    void testProbeAcrossOutputPages(int matches, ProbeInput probe)
            throws Exception
    {
        // Both probe rows match every build row, or, without matches, none
        Type key = probe == ProbeInput.PARTITIONED ? INTEGER : BIGINT;
        var join = hashJoin(STRATEGY_COMPILER, 1, ImmutableList.of(key, BIGINT), 0, ImmutableList.of(1, 0));
        int buildRows = max(1, matches);
        int buildKey = matches == 0 ? 8 : 7;
        Block keys = key == INTEGER ? createIntsBlock(nCopies(buildRows, buildKey)) : createLongRepeatBlock(buildKey, buildRows);
        build(join, new Page(keys, createLongSequenceBlock(0, buildRows))).awaitSuccess();
        var probeFactory = probeFactory(join, 1, ID, 1, ImmutableList.of(0));
        long[] payload = {10, 11};
        var source = probe != ProbeInput.BORROWED
                ? values(new Page(createLongsBlock(10, 11), RunLengthEncodedBlock.create(key, 7L, 2)))
                : new EndpointFactory<Source>(0, ID, "Reader", context -> output -> {
            Page page = new Page(new LongArrayBlock(2, Optional.empty(), payload), RunLengthEncodedBlock.create(key, 7L, 2));
            context.localMemoryContext().setBytes(page.getRetainedSizeInBytes());
            Batch input = TestingBatches.fromPage(page);
            try {
                output.emitFinal(input);
            }
            finally {
                input.release();
                Arrays.fill(payload, -1);
                context.localMemoryContext().setBytes(0);
            }
        });
        // Sinks that retain pages detach borrowed inputs via emitCopy.
        List<Page> pages = new ArrayList<>();
        var sink = new EndpointFactory<Sink>(2, ID, "Result", context -> input -> context.emitCopy(pages::add, input));
        var reader = TestingExchangeDriver.submit(scheduler, readers.addDriverContext(), source, ImmutableList.of(probeFactory), sink, () -> {
            source.close();
            sink.close();
            join.noMoreProbes();
        });
        reader.awaitSuccess();
        if (probe == ProbeInput.BORROWED) {
            assertThat(payload).containsExactly(-1, -1);
        }
        if (matches == MAX_BATCH_SIZE + 1) {
            assertThat(pages).extracting(Page::getPositionCount).containsExactly(MAX_BATCH_SIZE, MAX_BATCH_SIZE, 2);
        }
        assertThat(output(reader).inputPositions()).isEqualTo(2L * matches);
        int[][] counts = new int[2][matches];
        for (Page page : pages) {
            for (int position = 0; position < page.getPositionCount(); position++) {
                int id = toIntExact(BIGINT.getLong(page.getBlock(0), position));
                int value = toIntExact(BIGINT.getLong(page.getBlock(1), position));
                counts[id - 10][value]++;
            }
        }
        int[] expected = new int[matches];
        Arrays.fill(expected, 1);
        assertThat(counts[0]).isEqualTo(expected);
        assertThat(counts[1]).isEqualTo(expected);
    }

    @ParameterizedTest
    @CsvSource({"1,", "2,", "4,", "4, STOP", "4, FAIL"})
    void testProjectedProbeFanoutCharge(int pageCount, Outcome outcome)
            throws Exception
    {
        // One probe row matches enough build rows to fill pageCount result pages
        int matches = pageCount * MAX_BATCH_SIZE - 1;
        var join = hashJoin(STRATEGY_COMPILER, 1, ImmutableList.of(BIGINT, BIGINT), 0, ImmutableList.of(1));
        build(join, new Page(createLongRepeatBlock(7, matches), createLongSequenceBlock(0, matches))).awaitSuccess();

        // The probe input is (id, item). Project (item, id % 1000), which the operator defers.
        var functions = new TestingFunctionResolution();
        var id = new Symbol(BIGINT, "id");
        var item = new Symbol(BIGINT, "item");
        var modulo = call(functions.resolveOperator(MODULO, ImmutableList.of(BIGINT, BIGINT)), id.toSymbolReference(), new Constant(BIGINT, 1000L));
        var project = ProjectOperator.createOperatorFactory(
                1,
                ID,
                functions.getPageFunctionCompiler(),
                functions.getPlannerContext(),
                TEST_SESSION,
                ImmutableList.of(item.toSymbolReference(), modulo),
                ImmutableMap.of(id, 0, item, 1));
        // Append a computed column that numbers each block it loads, and record each release by that number
        Map<Block, Integer> loaded = new IdentityHashMap<>();
        List<Integer> released = new ArrayList<>();
        Batch.Column counted = new Batch.Column()
        {
            @Override
            public Block load(SelectedPositions positions)
            {
                Block block = createLongRepeatBlock(5, positions.size());
                loaded.put(block, loaded.size());
                return block;
            }

            @Override
            public void release(Block block)
            {
                released.add(loaded.getOrDefault(block, -1));
            }
        };
        var append = new OperatorFactory(2, ID, "Append", _ -> (input, output) -> output.emitFinal(input.append(counted)));
        var probe = probeFactory(join, 3, ID, 0, ImmutableList.of(1, 2));
        var driver = readers.addDriverContext();
        LongSupplier charge = () -> driver.getV2Accounting().operators().get(1).operatorMemory().usedBytesOpaque();
        var unwound = new AtomicLong(-1);
        var releasedOnUnwind = new AtomicReference<List<Integer>>();
        var source = new EndpointFactory<Source>(0, ID, "Reader", _ -> output -> {
            Batch input = TestingBatches.fromPage(new Page(createLongsBlock(1234), createLongsBlock(7)));
            try {
                output.emitFinal(input);
            }
            finally {
                releasedOnUnwind.set(List.copyOf(released));
                input.release();
                unwound.set(charge.getAsLong());
            }
        });
        // For each page: the charge on entry, after reading the page, and after also reading its first row
        List<List<Long>> charges = new ArrayList<>();
        List<List<Long>> reachable = new ArrayList<>();
        // Between calls, the batch still caches the last subset read
        var cached = new AtomicLong();
        var rows = new AtomicInteger();
        var failure = new IllegalStateException("sink failed");
        var sink = new EndpointFactory<Sink>(4, ID, "Result", _ -> input -> {
            long entry = charge.getAsLong();
            Block page = input.block(0);
            assertThat(BIGINT.getLong(page, 0)).isEqualTo(234);
            assertThat(input.block(0)).isSameAs(page);
            assertThat(BIGINT.getLong(input.block(1), 0)).isEqualTo(5);
            long pageCharge = charge.getAsLong();
            Batch firstRow = input.select(positionsRange(0, 1));
            Block first = firstRow.block(0);
            firstRow.block(1);
            charges.add(List.of(entry, pageCharge, charge.getAsLong()));
            reachable.add(List.of(cached.get(), page.getRetainedSizeInBytes(), page.getRetainedSizeInBytes() + first.getRetainedSizeInBytes()));
            cached.set(first.getRetainedSizeInBytes());
            rows.addAndGet(input.positionCount());
            if (outcome != null && charges.size() == 2) {
                if (outcome == Outcome.FAIL) {
                    throw failure;
                }
                return false;
            }
            return true;
        });
        var reader = TestingExchangeDriver.submit(scheduler, driver, source, ImmutableList.of(project, append, probe), sink, () -> {
            source.close();
            sink.close();
            join.noMoreProbes();
        });
        if (outcome == Outcome.FAIL) {
            assertThatThrownBy(() -> reader.done().get(10, SECONDS)).cause().isSameAs(failure);
            assertThat(failure.getSuppressed()).isEmpty();
        }
        else {
            reader.awaitSuccess();
        }
        assertThat(charges).isEqualTo(reachable);
        assertThat(charges).hasSize(outcome == null ? pageCount : 2);
        if (outcome == null) {
            assertThat(rows).hasValue(matches);
        }
        assertThat(unwound).hasValue(0);
        // Each page loads the counted column for itself and its first row. Each
        // load is released exactly once, all of them before the source's emit returns.
        assertThat(loaded).hasSize(2 * charges.size());
        assertEqualsIgnoreOrder(releasedOnUnwind.get(), IntStream.range(0, loaded.size()).boxed().toList());
        assertThat(released).isEqualTo(releasedOnUnwind.get());
        long peak = driver.getOperatorStats().get(1).getPeakUserMemoryReservation().toBytes();
        assertThat(peak).isEqualTo(reachable.stream().mapToLong(List::getLast).max().orElseThrow());
    }

    private enum PeerExit
    {
        DRAIN,
        STOP,
        CANCEL,
    }

    @ParameterizedTest
    @EnumSource(PeerExit.class)
    void testSkewedBuildWithBlockedProbe(PeerExit exit)
            throws Exception
    {
        int partitions = 4;
        int matches = MAX_BATCH_SIZE + 1;
        // Every key is zero except for a single row routed to a different partition.
        int[] keys = new int[matches + 1];
        keys[matches] = -6;
        var page = new Page(createLongSequenceBlock(0, keys.length), createLongsBlock(keys));
        var source = exchangeBuild(FIXED_HASH_DISTRIBUTION, partitions, ImmutableList.of(1), ImmutableList.of(BIGINT), page);
        var join = filteredJoin(false, partitions);
        var probe = probeFactory(join, 1, ID, 0, ImmutableList.of());
        var cold = read(probe, new Page(createLongsBlock(-6)), _ -> output -> {
            assertThat(BIGINT.getLong(output.block(0), 0)).isEqualTo(matches);
            return true;
        }, () -> {});

        long retained = publishBuild(join, source, cold, ImmutableList.of(0L, 0L, 1L, (long) matches));
        assertThat(output(cold).inputPositions()).isEqualTo(1);
        assertThat(domains()).isEqualTo(ImmutableMap.of(FILTER, Domain.multipleValues(BIGINT, ImmutableList.of(-6L, 0L))));

        // No active readers during the gap. Then pause two readers in the same chain of matches.
        var credit = SettableFuture.<Void>create();
        int[] counts = new int[matches];
        var reader = read(probe, new Page(createLongsBlock(0)), context -> output -> {
            context.await(credit, OUTPUT);
            countMatches(output, counts);
            return true;
        }, () -> {});
        reader.assertBlocked(OUTPUT);
        var peerCredit = SettableFuture.<Void>create();
        int[] peerCounts = new int[matches];
        var peer = read(probe, new Page(createLongsBlock(0)), context -> output -> {
            context.await(peerCredit, OUTPUT);
            countMatches(output, peerCounts);
            return exit != PeerExit.STOP;
        }, join::noMoreProbes);
        try {
            peer.assertBlocked(OUTPUT);
            assertThat(output(reader).inputPositions()).isEqualTo(MAX_BATCH_SIZE);
            assertThat(output(peer).inputPositions()).isEqualTo(MAX_BATCH_SIZE);
            assertReservation(retained + reader.driver().getMemoryUsage() + peer.driver().getMemoryUsage());

            if (exit == PeerExit.CANCEL) {
                cancel(peer);
                assertThat(peerCredit.isDone()).isFalse();
            }
            else {
                peerCredit.set(null);
                peer.awaitSuccess();
            }
            reader.assertBlocked(OUTPUT);
            assertReservation(retained + reader.driver().getMemoryUsage());
        }
        finally {
            peerCredit.set(null);
            credit.set(null);
            reader.awaitSuccess();
        }
        switch (exit) {
            case DRAIN -> assertThat(peerCounts).containsOnly(1);
            case STOP -> {
                assertThat(output(peer).inputPositions()).isEqualTo(MAX_BATCH_SIZE);
                assertThat(peerCounts).containsOnly(0, 1);
            }
            case CANCEL -> assertThat(peerCounts).containsOnly(0);
        }
        assertThat(output(reader).inputPositions()).isEqualTo(matches);
        assertThat(counts).containsOnly(1);
        assertReservation(0);
    }

    private static void countMatches(Batch batch, int[] counts)
    {
        for (int position = 0; position < batch.positionCount(); position++) {
            counts[toIntExact(BIGINT.getLong(batch.block(0), position))]++;
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void testSingleProbeValue(boolean repeated)
            throws Exception
    {
        long[] data = new long[100_000];
        data[1] = 42;
        var values = new LongArrayBlock(2, Optional.empty(), data);
        var encoded = repeated
                ? RunLengthEncodedBlock.create(values.getRegion(1, 1), 3)
                : DictionaryBlock.create(3, values, new int[] {0, 1, 0});
        var unused = DictionaryBlock.create(3, createLongsBlock(1, 2), new int[] {1, 0, 1});
        var input = new Page(createLongsBlock(8, 7, 9), unused, encoded);
        var build = new Page(createLongsBlock(7), createLongsBlock(42));
        BlockedJoinOutput output = blockedOutput(input, ImmutableList.of(2), build, ImmutableList.of(1), repeated);

        assertThat(output.page().getPositionCount()).isOne();
        var probeCopy = (LongArrayBlock) output.page().getBlock(0);
        assertThat(probeCopy.getRawValues()).isNotSameAs(data);
        assertThat(probeCopy.getLong(0)).isEqualTo(42);
        var buildCopy = (LongArrayBlock) output.page().getBlock(1);
        assertThat(buildCopy.getLong(0)).isEqualTo(42);
        assertThat(buildCopy.getRawValues()).isNotSameAs(data);
        // emitCopy detaches independent leaves per channel, while the join
        // operator itself holds only its single-row build block and cursor index buffer.
        assertThat(output.emitCopyBytes()).isEqualTo(output.page().getRetainedSizeInBytes());
        assertThat(output.operatorBytes()).isEqualTo(cursorBytes(1, 3) + builtLongBlockBytes(1));
    }

    @Test
    void testProbeDictionaryIds()
            throws Exception
    {
        var keys = new LongArrayBlock(1024, Optional.empty(), new long[1024]);
        var first = createLongSequenceBlock(0, 1024);
        var second = createLongSequenceBlock(10, 1034);
        var build = new Page(createLongsBlock(0, 0));
        var channels = ImmutableList.of(1, 2);
        BlockedJoinOutput shared = blockedOutput(new Page(keys, first, second), channels, build, ImmutableList.of(), false);
        assertThat(shared.page().getPositionCount()).isEqualTo(2048);
        assertThat(shared.emitCopyBytes()).isEqualTo(shared.page().getRetainedSizeInBytes());
        assertThat(shared.operatorBytes()).isEqualTo(cursorBytes(2048, 1024) + sizeOfIntArray(1024) + sizeOfIntArray(2048));

        var encoded = DictionaryBlock.create(1024, second, IntStream.range(0, 1024).toArray());
        BlockedJoinOutput independent = blockedOutput(new Page(keys, first, encoded), channels, build, ImmutableList.of(), true);
        assertThat(independent.page().getPositionCount()).isEqualTo(2048);
        assertThat(independent.emitCopyBytes()).isEqualTo(independent.page().getRetainedSizeInBytes());
        assertThat(independent.operatorBytes()).isEqualTo(cursorBytes(2048, 1024) + sizeOfIntArray(1024) + sizeOfIntArray(2048));
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void testBuildOutputMemory(boolean probeOutput)
            throws Exception
    {
        // Both probe rows match the one build row.
        var input = new Page(createLongsBlock(7, 7));
        List<Integer> probeChannels = probeOutput ? ImmutableList.of(0) : ImmutableList.of();
        int buildChannel = probeChannels.size();

        // All-null build columns use Batch.Column.nullRun (zero operator output bytes);
        // emitCopy detaches independent leaves per channel.
        var nulls = createLongsBlock((Long) null);
        BlockedJoinOutput shared = blockedOutput(input, probeChannels, new Page(createLongsBlock(7), nulls, nulls), ImmutableList.of(1, 2), false);
        var first = (RunLengthEncodedBlock) shared.page().getBlock(buildChannel);
        var second = (RunLengthEncodedBlock) shared.page().getBlock(buildChannel + 1);
        assertThat(first.getValue()).isNotSameAs(second.getValue());
        assertThat(shared.emitCopyBytes()).isEqualTo(shared.page().getRetainedSizeInBytes());
        assertThat(shared.operatorBytes()).isEqualTo(cursorBytes(2, 2));

        // Non-null build columns are charged in OperatorMemory alongside the cursor buffer.
        var values = createLongsBlock(20);
        BlockedJoinOutput copies = blockedOutput(input, probeChannels, new Page(createLongsBlock(7), values, values), ImmutableList.of(1, 2), true);
        assertThat(copies.emitCopyBytes()).isEqualTo(copies.page().getRetainedSizeInBytes());
        assertThat(copies.operatorBytes()).isEqualTo(cursorBytes(2, 2) + 2 * builtLongBlockBytes(2));
    }

    private record BlockedJoinOutput(Page page, long emitCopyBytes, long operatorBytes) {}

    private BlockedJoinOutput blockedOutput(Page input, List<Integer> probeChannels, Page buildPage, List<Integer> buildChannels, boolean cancel)
            throws Exception
    {
        var join = hashJoin(STRATEGY_COMPILER, 1, nCopies(buildPage.getChannelCount(), BIGINT), 0, buildChannels);
        var publisher = build(join, buildPage);
        publisher.awaitSuccess();
        long published = output(publisher).outputDataSize();
        assertThat(published).isPositive();
        assertReservation(published);
        var credit = SettableFuture.<Void>create();
        var pending = new AtomicReference<Page>();
        var probe = probeFactory(join, 1, ID, 0, probeChannels);
        var reader = read(probe, input, context -> batch -> context.emitCopy(page -> {
            pending.set(page);
            context.await(credit, OUTPUT);
            return false;
        }, batch), join::noMoreProbes);
        reader.assertBlocked(OUTPUT);
        try {
            var operators = reader.driver().getV2Accounting().operators();
            assertThat(operators.getFirst().operatorMemory().primarySlotBytesOpaque()).isEqualTo(input.getRetainedSizeInBytes());
            long emitCopyBytes = operators.get(2).operatorMemory().emitSlotBytesOpaque();
            long operatorBytes = operators.get(1).operatorMemory().usedBytesOpaque();
            assertThat(operators.get(1).operatorMemory().primarySlotBytesOpaque()).isZero();
            assertReservation(published + input.getRetainedSizeInBytes() + operatorBytes + emitCopyBytes);
            return new BlockedJoinOutput(pending.get(), emitCopyBytes, operatorBytes);
        }
        finally {
            if (cancel) {
                cancel(reader);
            }
            else {
                credit.set(null);
                reader.awaitSuccess();
            }
            assertReservation(0);
        }
    }

    @Test
    void testOutputBuilderIsNotCharged()
            throws Exception
    {
        // As in stock, a probe charges nothing for the page builder that gathers its build columns.
        // One probe row matches every build row. The all-null build columns fill the builder but
        // are emitted as null runs, and the probe has less room than the builder holds.
        var spilling = new SpillTask(FAIL_AT_BUDGET);
        int columns = 8;
        int matches = MAX_BATCH_SIZE - 1;
        Block[] buildBlocks = new Block[columns + 1];
        buildBlocks[0] = createLongRepeatBlock(7, matches);
        Arrays.fill(buildBlocks, 1, columns + 1, RunLengthEncodedBlock.create(BIGINT, null, matches));
        List<Integer> buildOutputs = IntStream.rangeClosed(1, columns).boxed().toList();
        var join = hashJoin(STRATEGY_COMPILER, 1, nCopies(columns + 1, BIGINT), ImmutableList.of(0), buildOutputs, Optional.empty(), Optional.empty(), false, Optional.of(spilling.storage));
        var build = join.buildFactory(1, ID);
        var buildSource = values(new Page(buildBlocks));
        var builder = TestingExchangeDriver.submit(scheduler, spilling.builders.addDriverContext(), buildSource, build, () -> {
            buildSource.close();
            build.close();
        });

        // A row without a match lends the table before the probe's room is set
        var held = spilling.task.aggregateUserMemoryContext().newLocalMemoryContext("held");
        var pool = spilling.task.getQueryContext().getMemoryPool();
        Iterator<Long> keys = List.of(8L, 7L).iterator();
        var probeSource = new EndpointFactory<Source>(0, ID, "Probe", context -> TestingBatches.pageSource(context, () -> {
            if (!keys.hasNext()) {
                return null;
            }
            long key = keys.next();
            if (key == 7) {
                held.setBytes(pool.getFreeBytes() - DataSize.of(256, KILOBYTE).toBytes());
            }
            return new Page(createLongsBlock(key));
        }));
        var rows = new AtomicInteger();
        var output = new EndpointFactory<Sink>(2, ID, "Result", _ -> batch -> {
            rows.addAndGet(batch.positionCount());
            return true;
        });
        var probe = join.probeFactory(1, ID, INNER, ImmutableList.of(BIGINT), ImmutableList.of(0), ImmutableList.of(), ImmutableList.of(0));
        var reader = TestingExchangeDriver.submit(scheduler, spilling.readers.addDriverContext(), probeSource, ImmutableList.of(probe), output, () -> {
            probeSource.close();
            output.close();
            join.noMoreProbes();
        });
        reader.awaitSuccess();
        builder.awaitSuccess();
        assertThat(rows).hasValue(matches);
        held.close();
        spilling.assertReleased();
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void testSpillScratchLifetime(boolean hashRouted)
            throws Exception
    {
        var spilling = new SpillTask(SPILL_AT_BUDGET);
        int key0Rows = MAX_BATCH_SIZE;
        long[] buildKeys = new long[key0Rows + 7];
        Arrays.fill(buildKeys, 0, key0Rows, 0L);
        for (int i = 0; i < 7; i++) {
            buildKeys[key0Rows + i] = i + 1;
        }
        var join = hashJoin(STRATEGY_COMPILER, hashRouted ? 4 : 1, ImmutableList.of(BIGINT), ImmutableList.of(0), ImmutableList.of(0), Optional.empty(), Optional.empty(), false, Optional.of(spilling.storage));
        var buildSource = values(new Page(new LongArrayBlock(buildKeys.length, Optional.empty(), buildKeys)));
        List<TestingExchangeDriver> buildDrivers = new ArrayList<>();
        if (hashRouted) {
            var staging = getOnlyElement(join.stagingFactories(ID, ImmutableList.of(new StagingProducer(1, ImmutableList.of(0), OptionalInt.of(1))), spilling.task.aggregateUserMemoryContext()));
            assertThat(join.isHashRouted()).isTrue();
            var producer = TestingExchangeDriver.submit(scheduler, spilling.builders.addDriverContext(), buildSource, staging, () -> {
                buildSource.close();
                staging.close();
            });
            var finSrc = join.finalizerSourceFactory(0, ID);
            var finSink = join.finalizerFactory(1, ID);
            var started = new AtomicInteger();
            for (int p = 0; p < 4; p++) {
                buildDrivers.add(TestingExchangeDriver.submit(scheduler, spilling.builders.addDriverContext(), finSrc, finSink, () -> {
                    if (started.incrementAndGet() == 4) {
                        finSrc.close();
                        finSink.close();
                    }
                }));
            }
            producer.awaitSuccess();
        }
        else {
            assertThat(join.isHashRouted()).isFalse();
            var build = join.buildFactory(1, ID);
            buildDrivers.add(TestingExchangeDriver.submit(scheduler, spilling.builders.addDriverContext(), buildSource, build, () -> {
                buildSource.close();
                build.close();
            }));
        }

        int probeCount = 512;
        long[] probeKeys = new long[probeCount];
        Arrays.fill(probeKeys, 999L);
        for (int i = 0; i < 8; i++) {
            probeKeys[i] = i;
        }
        var credit = SettableFuture.<Void>create();
        var rows = new AtomicInteger();
        var probeSource = values(new Page(new LongArrayBlock(probeKeys.length, Optional.empty(), probeKeys)));
        var output = new EndpointFactory<Sink>(2, ID, "Result", context -> batch -> {
            if (rows.addAndGet(batch.positionCount()) == key0Rows) {
                context.await(credit, OUTPUT);
            }
            return true;
        });
        var probe = join.probeFactory(1, ID, INNER, ImmutableList.of(BIGINT), ImmutableList.of(0), ImmutableList.of(), ImmutableList.of());
        var reader = TestingExchangeDriver.submit(scheduler, spilling.readers.addDriverContext(), probeSource, ImmutableList.of(probe), output, () -> {
            probeSource.close();
            output.close();
            join.noMoreProbes();
        });

        reader.assertBlocked(OUTPUT);
        assertThat(spilling.taggedMemory()).doesNotContainKey("spill scratch");
        assertThat(reader.driver().getV2Accounting().memoryLease().peakSlotBytes("spill scratch"))
                .isEqualTo(2L * sizeOfIntArray(probeCount) + (hashRouted ? sizeOfLongArray(probeCount) : 0L));
        credit.set(null);
        reader.awaitSuccess();
        for (TestingExchangeDriver driver : buildDrivers) {
            driver.awaitSuccess();
        }
        assertThat(rows).hasValue(key0Rows + 7);
        spilling.assertReleased();
    }

    private enum CapacityCase
    {
        PASS_THROUGH_FULL_THEN_DRAIN,
        BUFFERING_TAIL_NO_STALL,
        SPILLING_JOIN_TAIL_NO_STALL,
        SPILLABLE_UNSPILLED_TAIL_WAITS,
        CANCEL_WHILE_WAITING,
        DOWNSTREAM_STOP_WHILE_WAITING,
        SAME_TASK_LOCAL_EXCHANGE_AND_BUILD,
    }

    @ParameterizedTest
    @EnumSource(CapacityCase.class)
    void testAwaitCapacityContract(CapacityCase testCase)
            throws Exception
    {
        int matches = MAX_BATCH_SIZE + 1;
        var join = hashJoin(STRATEGY_COMPILER, 1, ImmutableList.of(BIGINT, BIGINT), 0, ImmutableList.of(1));
        build(join, new Page(createLongRepeatBlock(7, matches), createLongRepeatBlock(42, matches))).awaitSuccess();
        var probePage = new Page(createLongsBlock(7L));
        var probe = join.probeFactory(1, ID, INNER, ImmutableList.of(BIGINT), ImmutableList.of(0), ImmutableList.of(), ImmutableList.of());

        if (testCase == CapacityCase.SAME_TASK_LOCAL_EXCHANGE_AND_BUILD) {
            var downstream = hashJoin(STRATEGY_COMPILER, 1, ImmutableList.of(BIGINT), 0, ImmutableList.of(0));
            var exchange = new LocalExchange(new PartitionFunctionProvider(HASH_COMPILER, CatalogServiceProvider.fail()), task.getSession(), 1, SINGLE_DISTRIBUTION, OptionalInt.empty(), ImmutableList.of(), ImmutableList.of(), DataSize.of(1, KILOBYTE), task.aggregateUserMemoryContext(), HASH_COMPILER, DataSize.of(1, KILOBYTE), () -> task.getMemoryReservation().toBytes());
            var probeInput = values(probePage);
            var exchangeSink = LocalExchangeEndpoints.sink(2, ID, exchange, identity());
            var probeDriver = TestingExchangeDriver.submit(scheduler, readers.addDriverContext(), probeInput, ImmutableList.of(probe), exchangeSink, () -> {
                probeInput.close();
                exchangeSink.close();
                join.noMoreProbes();
            });
            var buildInput = LocalExchangeEndpoints.source(0, ID, exchange);
            var buildSink = downstream.buildFactory(1, ID);
            var buildDriver = TestingExchangeDriver.submit(scheduler, task.addPipelineContext(2, true, false, false).addDriverContext(), buildInput, buildSink, () -> {
                buildInput.close();
                buildSink.close();
            });
            var rows = new AtomicInteger();
            read(downstream.probeFactory(1, ID, INNER, ImmutableList.of(BIGINT), ImmutableList.of(0), ImmutableList.of(), ImmutableList.of()), new Page(createLongsBlock(42L)), _ -> batch -> {
                rows.addAndGet(batch.positionCount());
                return true;
            }, downstream::noMoreProbes).awaitSuccess();
            probeDriver.awaitSuccess();
            buildDriver.awaitSuccess();
            assertThat(rows).hasValue(matches);
            return;
        }

        var credit = new AtomicReference<>(SettableFuture.<Void>create());
        var emits = new AtomicInteger();
        var rows = new AtomicInteger();
        var gatedSink = new EndpointFactory<Sink>(3, ID, "Gated", context -> new Sink()
        {
            @Override
            public void awaitCapacity(Runnable beforeWait)
            {
                for (ListenableFuture<Void> gate = credit.get(); !gate.isDone(); gate = credit.get()) {
                    beforeWait.run();
                    context.await(gate, OUTPUT);
                }
            }

            @Override
            public boolean emit(Batch batch)
            {
                awaitCapacity(() -> {});
                rows.addAndGet(batch.positionCount());
                if (emits.incrementAndGet() == 1 && testCase == CapacityCase.PASS_THROUGH_FULL_THEN_DRAIN) {
                    credit.set(SettableFuture.create());
                }
                return true;
            }
        });

        if (testCase == CapacityCase.SPILLING_JOIN_TAIL_NO_STALL || testCase == CapacityCase.SPILLABLE_UNSPILLED_TAIL_WAITS) {
            var spilling = new SpillTask(SPILL_AT_BUDGET);
            var upJoin = hashJoin(STRATEGY_COMPILER, 1, ImmutableList.of(BIGINT, BIGINT), 0, ImmutableList.of(1));
            var upBuild = upJoin.buildFactory(1, ID);
            var upSrc = values(new Page(createLongsBlock(7L), createLongsBlock(42L)));
            TestingExchangeDriver.submit(scheduler, spilling.builders.addDriverContext(), upSrc, upBuild, () -> {
                upSrc.close();
                upBuild.close();
            }).awaitSuccess();
            var spillingJoin = hashJoin(STRATEGY_COMPILER, 1, ImmutableList.of(BIGINT), ImmutableList.of(0), ImmutableList.of(0), Optional.empty(), Optional.empty(), false, Optional.of(spilling.storage));
            TestingExchangeDriver spBuildDriver = null;
            if (testCase == CapacityCase.SPILLING_JOIN_TAIL_NO_STALL) {
                buildSpilling(spilling, spillingJoin, ImmutableList.of(ImmutableList.of(new Page(createLongsBlock(42L)), new Page(createLongsBlock(43L)))), SpillTrigger.EVACUATE);
            }
            else {
                var spBuild = spillingJoin.buildFactory(1, ID);
                var spBuildSrc = values(new Page(createLongsBlock(42L)), new Page(createLongsBlock(43L)));
                spBuildDriver = TestingExchangeDriver.submit(scheduler, spilling.builders.addDriverContext(), spBuildSrc, spBuild, () -> {
                    spBuildSrc.close();
                    spBuild.close();
                });
            }
            var spSrc = values(probePage);
            var upProbe = upJoin.probeFactory(1, ID, INNER, ImmutableList.of(BIGINT), ImmutableList.of(0), ImmutableList.of(), ImmutableList.of());
            var spProbe = spillingJoin.probeFactory(2, ID, INNER, ImmutableList.of(BIGINT), ImmutableList.of(0), ImmutableList.of(), ImmutableList.of());
            var reader = TestingExchangeDriver.submit(scheduler, spilling.readers.addDriverContext(), spSrc, ImmutableList.of(upProbe, spProbe), gatedSink, () -> {
                spSrc.close();
                gatedSink.close();
                upJoin.noMoreProbes();
                spillingJoin.noMoreProbes();
            });
            if (testCase == CapacityCase.SPILLING_JOIN_TAIL_NO_STALL) {
                // Spilling downstream join diverts probe rows while sink stays full; only replay in finish() blocks on OUTPUT.
                assertEventually(new Duration(10, SECONDS), () -> assertThat(spillingJoin.probesPublished().isDone()).isTrue());
                assertThat(credit.get().isDone()).isFalse();
                reader.assertBlocked(OUTPUT);
            }
            else {
                // Spillable join with nothing spilled stays pass-through, so the upstream probe waits before allocating.
                reader.assertBlocked(OUTPUT);
                assertThat(emits).hasValue(0);
                assertThat(reader.driver().getV2Accounting().operators().get(1).operatorMemory().usedBytesOpaque()).isZero();
            }
            credit.get().set(null);
            reader.awaitSuccess();
            if (spBuildDriver != null) {
                spBuildDriver.awaitSuccess();
                assertThat(spillingJoin.hasSpilledOrEvicted()).isFalse();
            }
            assertThat(rows).hasValue(1);
            join.noMoreProbes();
            spilling.assertReleased();
            return;
        }

        var absorbed = new AtomicInteger();
        var allAbsorbed = new CountDownLatch(1);
        HashJoin emptyDownstream = testCase == CapacityCase.DOWNSTREAM_STOP_WHILE_WAITING
                ? hashJoin(STRATEGY_COMPILER, 1, ImmutableList.of(BIGINT), 0, ImmutableList.of())
                : null;
        OperatorFactory downstreamOp = switch (testCase) {
            case PASS_THROUGH_FULL_THEN_DRAIN, CANCEL_WHILE_WAITING -> ProjectOperator.createOperatorFactory(
                    2, ID, null, null, null, ImmutableList.of(new Reference(BIGINT, "v")), ImmutableMap.of(new Symbol(BIGINT, "v"), 0));
            case BUFFERING_TAIL_NO_STALL -> new OperatorFactory(2, ID, "Buffering", _ -> new Operator()
            {
                private final List<Page> buffered = new ArrayList<>();

                @Override
                public boolean process(Batch input, OperatorOutput output)
                {
                    buffered.add(TestingBatches.copy(input));
                    if (absorbed.addAndGet(input.positionCount()) == matches) {
                        allAbsorbed.countDown();
                    }
                    return true;
                }

                @Override
                public void finish(OperatorOutput output)
                {
                    buffered.forEach(output::emitPage);
                }
            });
            case DOWNSTREAM_STOP_WHILE_WAITING -> emptyDownstream.probeFactory(2, ID, INNER, ImmutableList.of(BIGINT), ImmutableList.of(0), ImmutableList.of(), ImmutableList.of(0));
            case SPILLING_JOIN_TAIL_NO_STALL, SPILLABLE_UNSPILLED_TAIL_WAITS, SAME_TASK_LOCAL_EXCHANGE_AND_BUILD -> throw new AssertionError();
        };
        var probeInput = values(probePage);
        var reader = TestingExchangeDriver.submit(scheduler, readers.addDriverContext(), probeInput, ImmutableList.of(probe, downstreamOp), gatedSink, () -> {
            probeInput.close();
            gatedSink.close();
            join.noMoreProbes();
            if (emptyDownstream != null) {
                emptyDownstream.noMoreProbes();
            }
        });

        switch (testCase) {
            case PASS_THROUGH_FULL_THEN_DRAIN -> {
                reader.assertBlocked(OUTPUT);
                assertThat(emits).hasValue(0);
                assertThat(reader.driver().getV2Accounting().operators().get(1).operatorMemory().usedBytesOpaque()).isZero();
                credit.get().set(null);
                reader.assertBlocked(OUTPUT);
                assertThat(emits).hasValue(1);
                assertThat(task.getQueryContext().getMemoryPool().getTaggedMemoryAllocations(task.getTaskId().queryId())).doesNotContainKey("output");
                credit.get().set(null);
                reader.awaitSuccess();
                assertThat(rows).hasValue(matches);
            }
            case BUFFERING_TAIL_NO_STALL -> {
                assertThat(allAbsorbed.await(10, SECONDS)).isTrue();
                assertThat(credit.get().isDone()).isFalse();
                assertThat(emits).hasValue(0);
                reader.assertBlocked(OUTPUT);
                credit.get().set(null);
                reader.awaitSuccess();
                assertThat(rows).hasValue(matches);
            }
            case CANCEL_WHILE_WAITING -> {
                reader.assertBlocked(OUTPUT);
                reader.owner().get(10, SECONDS).cancel();
                assertThatThrownBy(() -> reader.done().get(10, SECONDS)).hasCauseInstanceOf(CancellationException.class);
                assertThat(credit.get().isDone()).isFalse();
                assertThat(emits).hasValue(0);
            }
            case DOWNSTREAM_STOP_WHILE_WAITING -> {
                reader.assertBlocked(OUTPUT);
                build(emptyDownstream).awaitSuccess();
                reader.awaitSuccess();
                assertThat(credit.get().isDone()).isFalse();
                assertThat(emits).hasValue(0);
            }
            case SPILLING_JOIN_TAIL_NO_STALL, SPILLABLE_UNSPILLED_TAIL_WAITS, SAME_TASK_LOCAL_EXCHANGE_AND_BUILD -> throw new AssertionError();
        }
    }

    private enum Outcome
    {
        STOP,
        FAIL,
        CANCEL,
    }

    @ParameterizedTest
    @EnumSource(Outcome.class)
    void testInterruptedOutput(Outcome outcome)
            throws Exception
    {
        var join = hashJoin(STRATEGY_COMPILER, 1, ImmutableList.of(BIGINT), 0, ImmutableList.of());
        var publisher = build(join, new Page(createLongRepeatBlock(7, MAX_BATCH_SIZE + 1)));
        publisher.awaitSuccess();
        long retained = output(publisher).outputDataSize();
        var credit = SettableFuture.<Void>create();
        var failure = new IllegalStateException("output failed");
        var pages = new AtomicInteger();
        var probe = probeFactory(join, 1, ID, 1, ImmutableList.of());
        var reader = read(probe, PROBE, context -> new Sink()
        {
            @Override
            public boolean emit(Batch batch)
            {
                assertThat(batch.channelCount()).isZero();
                assertThat(batch.positionCount()).isEqualTo(MAX_BATCH_SIZE);
                pages.incrementAndGet();
                context.await(credit, OUTPUT);
                if (outcome == Outcome.FAIL) {
                    throw failure;
                }
                return false;
            }

            @Override
            public void finish()
            {
                throw new AssertionError("Stopped output was flushed");
            }
        }, join::noMoreProbes);
        reader.assertBlocked(OUTPUT);
        assertThat(reader.driver().getMemoryUsage()).isGreaterThan(PROBE.getRetainedSizeInBytes());
        assertReservation(retained + reader.driver().getMemoryUsage());
        // The first page is full and the cursor still needs the probe key.
        var operator = reader.driver().getV2Accounting().operators().get(1);
        long operatorMemory = operator.operatorMemory().usedBytesOpaque() - operator.operatorMemory().emitSlotBytesOpaque();
        assertThat(operatorMemory)
                .isEqualTo(sizeOfLongArray(PROBE.getPositionCount()) + cursorBytes(MAX_BATCH_SIZE, PROBE.getPositionCount()) + sizeOfIntArray(MAX_BATCH_SIZE));
        switch (outcome) {
            case STOP -> {
                credit.set(null);
                reader.awaitSuccess();
            }
            case FAIL -> {
                credit.set(null);
                assertThatThrownBy(() -> reader.done().get(10, SECONDS)).cause().isSameAs(failure);
            }
            case CANCEL -> {
                reader.owner().get(10, SECONDS).cancel();
                assertThatThrownBy(() -> reader.done().get(10, SECONDS)).hasCauseInstanceOf(CancellationException.class);
                assertThat(credit.isDone()).isFalse();
            }
        }
        assertThat(pages).hasValue(1);
        assertThat(reader.driver().getMemoryUsage()).isZero();
    }

    @ParameterizedTest
    @EnumSource(Outcome.class)
    void testInterruptedBuild(Outcome outcome)
            throws Exception
    {
        HashJoin join = join(2);
        var build = join.buildFactory(1, ID);
        var probe = probeFactory(join, 1, ID, 1, ImmutableList.of(0));
        var reader = read(probe, PROBE, _ -> _ -> {
            throw new AssertionError("Partial build visible");
        }, join::noMoreProbes);
        reader.assertBlocked(OPERATOR);
        var complete = source(0, _ -> () -> null);
        var first = TestingExchangeDriver.submit(scheduler, builders.addDriverContext(), complete, build, complete::close);
        first.awaitSuccess();
        assertThat(output(first).outputDataSize()).isPositive();
        assertThat(output(first).outputPositions()).isZero();
        reader.assertBlocked(OPERATOR);
        assertReservation(output(first).outputDataSize() + PROBE.getRetainedSizeInBytes());

        var pending = SettableFuture.<Void>create();
        var incomplete = source(1, context -> () -> {
            context.await(pending, SOURCE);
            throw new AssertionError("Unreachable");
        });
        var last = TestingExchangeDriver.submit(scheduler, builders.addDriverContext(), incomplete, build, () -> {
            incomplete.close();
            build.close();
        });
        last.assertBlocked(SOURCE);
        switch (outcome) {
            case STOP -> {
                reader.owner().get(10, SECONDS).cancel();
                assertThatThrownBy(() -> last.done().get(10, SECONDS)).hasCauseInstanceOf(DownstreamFinishedException.class);
            }
            case FAIL -> {
                var failure = new IllegalStateException("failed build");
                pending.setException(failure);
                assertThatThrownBy(() -> last.done().get(10, SECONDS)).cause().isSameAs(failure);
            }
            case CANCEL -> {
                last.owner().get(10, SECONDS).cancel();
                assertThatThrownBy(() -> last.done().get(10, SECONDS)).hasCauseInstanceOf(CancellationException.class);
            }
        }
        assertThatThrownBy(() -> reader.done().get(10, SECONDS)).hasCauseInstanceOf(CancellationException.class);
        assertThat(output(last).outputDataSize()).isZero();
    }

    private enum Grant
    {
        // The sink waits for room to copy the first page into its builder
        INITIAL,
        // The sink waits for room to build the table from its staged rows
        CONSTRUCTION,
        // The build is canceled while it waits to build the table
        CANCEL,
        // Every probe closes while the build waits to build the table
        NO_PROBES,
    }

    @ParameterizedTest
    @EnumSource(Grant.class)
    void testBuildMemory(Grant grant)
            throws Exception
    {
        HashJoin join = join(1);
        var build = join.buildFactory(1, ID);
        var pool = task.getQueryContext().getMemoryPool();
        var pressure = task.aggregateUserMemoryContext().newLocalMemoryContext("other");
        var read = new AtomicInteger();
        var input = new Page(createLongRepeatBlock(7, 4096), createLongSequenceBlock(0, 4096));
        var source = new EndpointFactory<Source>(0, ID, "BuildInput", context -> TestingBatches.pageSource(context, () -> {
            if (read.getAndIncrement() == 0) {
                context.localMemoryContext().setBytes(input.getRetainedSizeInBytes());
                context.waitForMemory();
                if (grant == Grant.INITIAL) {
                    // The source hands the page over without its charge, and nothing is left for the copy
                    context.localMemoryContext().setBytes(0);
                    pressure.setBytes(pool.getFreeBytes() - 1);
                }
                return input;
            }
            context.localMemoryContext().setBytes(0);
            if (grant != Grant.INITIAL) {
                pressure.setBytes(pool.getFreeBytes() - 1);
            }
            return null;
        }));

        var probe = probeFactory(join, 1, ID, 1, ImmutableList.of(0));
        var credit = SettableFuture.<Void>create();
        var reader = read(probe, PROBE, context -> _ -> {
            context.await(credit, OUTPUT);
            return true;
        }, join::noMoreProbes);
        reader.assertBlocked(OPERATOR);
        var builder = TestingExchangeDriver.submit(scheduler, builders.addDriverContext(), source, build, () -> {
            source.close();
            build.close();
        });
        try {
            builder.assertBlocked(MEMORY);
            reader.assertBlocked(OPERATOR);
            assertThat(read).hasValue(grant == Grant.INITIAL ? 1 : 2);
            assertThat(output(builder).outputDataSize()).isZero();
            assertThat(pool.getFreeBytes()).isNegative();
            assertThat(join.localBuildReady().isDone()).isFalse();

            // Check the actual charge against a table builder given the same rows,
            // independently of the sink's reported output. The sink reserves what a page
            // adds to its builder before it copies the page.
            var table = new UnchainedJoinTable.Builder(STRATEGY_COMPILER, ImmutableList.of(BIGINT, BIGINT), ImmutableList.of(0), ImmutableList.of(), ImmutableList.of(1, 0), 0, 0, WIDE_VAR_THRESHOLD);
            long copy = table.retainedSizeInBytes() + table.bytesToAdd(input);
            table.addPage(input);
            long peak = table.finalizePeakBytes(false);
            assertReservation(pressure.getBytes() + PROBE.getRetainedSizeInBytes() + (grant == Grant.INITIAL ? copy : peak));
            switch (grant) {
                case CANCEL -> {
                    builder.owner().get(10, SECONDS).cancel();
                    assertThatThrownBy(() -> builder.done().get(10, SECONDS)).hasCauseInstanceOf(CancellationException.class);
                    assertThatThrownBy(() -> reader.done().get(10, SECONDS)).hasCauseInstanceOf(CancellationException.class);
                    assertReservation(pressure.getBytes());
                }
                case NO_PROBES -> {
                    reader.owner().get(10, SECONDS).cancel();
                    assertThatThrownBy(() -> reader.done().get(10, SECONDS)).hasCauseInstanceOf(CancellationException.class);
                    assertThatThrownBy(() -> builder.done().get(10, SECONDS)).hasCauseInstanceOf(DownstreamFinishedException.class);
                    assertReservation(pressure.getBytes());
                }
                case INITIAL, CONSTRUCTION -> {
                    pressure.close();
                    builder.awaitSuccess();
                    reader.assertBlocked(OUTPUT);
                    join.localBuildReady().get(10, SECONDS);
                    var lookup = table.build(false);
                    long retained = lookup.retainedSizeInBytes();
                    lookup.release();
                    assertThat(retained).isLessThan(peak);
                    assertThat(output(builder).outputDataSize()).isEqualTo(retained);
                    assertReservation(retained + reader.driver().getMemoryUsage());
                    credit.set(null);
                    reader.awaitSuccess();
                    assertThat(output(builder).outputPositions()).isEqualTo(4096);
                    assertThat(output(reader).inputPositions()).isEqualTo(8192);
                }
            }
        }
        finally {
            pressure.close();
        }
    }

    @Test
    void testMissingPartition()
            throws Exception
    {
        HashJoin join = join(2);
        var build = join.buildFactory(1, ID);
        var reader = read(probeFactory(join, 1, ID, 1, ImmutableList.of(0)), PROBE, _ -> _ -> true, join::noMoreProbes);
        reader.assertBlocked(OPERATOR);
        var unpartitioned = values(BUILD);
        var builder = TestingExchangeDriver.submit(scheduler, builders.addDriverContext(), unpartitioned, build, unpartitioned::close);
        assertThatThrownBy(() -> builder.done().get(10, SECONDS)).cause().hasMessage("Missing local build partition");
        build.close();
        assertThatThrownBy(() -> reader.done().get(10, SECONDS)).hasCauseInstanceOf(CancellationException.class);
    }

    @Test
    void testMissingBuildDriver()
            throws Exception
    {
        HashJoin join = join(2);
        var build = join.buildFactory(1, ID);
        var reader = read(probeFactory(join, 1, ID, 1, ImmutableList.of(0)), PROBE, _ -> _ -> true, join::noMoreProbes);
        reader.assertBlocked(OPERATOR);
        var source = source(0, _ -> () -> null);
        var builder = TestingExchangeDriver.submit(scheduler, builders.addDriverContext(), source, build, source::close);
        builder.awaitSuccess();
        reader.assertBlocked(OPERATOR);
        assertReservation(output(builder).outputDataSize() + PROBE.getRetainedSizeInBytes());
        build.close();
        assertThatThrownBy(() -> reader.done().get(10, SECONDS)).hasCauseInstanceOf(CancellationException.class);
    }

    @Test
    void testGatheredProbeOuterIntegerKeys()
            throws Exception
    {
        // Both layouts put item before order. Match on (order, item), projecting only price and refund.
        var amount = createDecimalType(7, 2);
        var join = hashJoin(
                STRATEGY_COMPILER,
                1,
                ImmutableList.of(INTEGER, INTEGER, amount),
                ImmutableList.of(1, 0),
                ImmutableList.of(2),
                Optional.empty(),
                Optional.empty());
        var buildPage = new Page(
                createIntsBlock(17, 17, 18, null, 17, 7),
                createIntsBlock(7, 7, 8, 7, null, 17),
                createShortDecimalsBlock("1.01", "1.02", "2.03", "3.04", "3.05", "9.99"));
        var source = exchangeBuild(SINGLE_DISTRIBUTION, 1, ImmutableList.of(), ImmutableList.of(), buildPage);
        var probe = probeFactory(join, 1, ID, PROBE_OUTER, ImmutableList.of(3, 2), ImmutableList.of(4));
        var input = new Page(
                createIntsBlock(1, 2, 3, 4, 5, 6, 7, 8),
                createIntsBlock(11, 12, 13, 14, 15, 16, 17, 18),
                createIntsBlock(17, 17, 18, 17, 18, null, 17, 7),
                createIntsBlock(7, 7, 7, 8, 8, 7, null, 17),
                createShortDecimalsBlock("10.00", "11.00", "12.00", "13.00", "14.00", "15.00", "16.00", "17.00"));

        List<Row> rows = new ArrayList<>();
        var reader = read(probe, input, _ -> page -> {
            assertThat(page.channelCount()).isEqualTo(2);
            for (int position = 0; position < page.positionCount(); position++) {
                rows.add(new Row(amount.getLong(page.block(0), position), page.block(1).isNull(position) ? null : amount.getLong(page.block(1), position)));
            }
            return true;
        }, () -> {});
        long retained = publishBuild(join, source, reader, ImmutableList.of(6L));
        assertEqualsIgnoreOrder(rows, ImmutableList.of(
                new Row(1000, 101L),
                new Row(1000, 102L),
                new Row(1100, 101L),
                new Row(1100, 102L),
                new Row(1200, null),
                new Row(1300, null),
                new Row(1400, 203L),
                new Row(1500, null),
                new Row(1600, null),
                new Row(1700, 999L)));
        var info = (JoinOperatorInfo) reader.driver().getOperatorStats().get(1).getInfo();
        assertThat(info.getJoinType()).isEqualTo(PROBE_OUTER);
        assertThat(info.getLookupSourcePositions()).hasValue(6);
        assertThat(info.getLogHistogramProbes()[0]).isEqualTo(4);

        // The lookup survives the gap and the end of admission until the last reader closes.
        var credit = SettableFuture.<Void>create();
        var last = read(probe, input, context -> _ -> {
            context.await(credit, OUTPUT);
            return true;
        }, join::noMoreProbes);
        last.assertBlocked(OUTPUT);
        assertThat(output(last).inputPositions()).isEqualTo(rows.size());
        var operators = last.driver().getV2Accounting().operators();
        assertThat(operators.getFirst().operatorMemory().primarySlotBytesOpaque()).isEqualTo(input.getRetainedSizeInBytes());
        long probeBytes = operators.get(1).operatorMemory().usedBytesOpaque();
        assertThat(probeBytes).isPositive();
        assertReservation(retained + input.getRetainedSizeInBytes() + probeBytes);
        cancel(last);
        assertThat(credit.isDone()).isFalse();
        assertReservation(0);
    }

    @ParameterizedTest
    @CsvSource({"false, true", "true, true", "true, false"})
    void testProbeOuterNonAdjacentKeys(boolean emptyBuild, boolean shortCircuit)
            throws Exception
    {
        var session = Session.builder(TEST_SESSION).setSystemProperty(JOIN_SHORT_CIRCUIT_ENABLED, Boolean.toString(shortCircuit)).build();
        var context = V2DriverHarness.v2TaskContext(directExecutor(), executor, session);
        var join = hashJoin(
                STRATEGY_COMPILER,
                1,
                ImmutableList.of(INTEGER, BIGINT, INTEGER),
                ImmutableList.of(2, 0),
                ImmutableList.of(1),
                Optional.empty(),
                Optional.empty());
        var source = emptyBuild ? values() : values(new Page(createIntsBlock(17, 17, 18), createLongsBlock(101, 102, 103), createIntsBlock(7, 7, 8)));
        var build = join.buildFactory(1, ID);
        TestingExchangeDriver.submit(scheduler, context.addPipelineContext(0, true, false, false).addDriverContext(), source, build, () -> {
            source.close();
            build.close();
        }).awaitSuccess();

        // The probe stores the keys in the opposite order, with its payload between them.
        // (7, 18) misses on both sides of the flush. The last row matches both (7, 17) build rows.
        int misses = MAX_BATCH_SIZE + 1;
        var items = new ArrayList<>(nCopies(misses, 18));
        items.add(17);
        var input = values(new Page(RunLengthEncodedBlock.create(INTEGER, 7L, items.size()), createLongSequenceBlock(0, items.size()), createIntsBlock(items)));
        var probe = probeFactory(join, 1, ID, PROBE_OUTER, ImmutableList.of(0, 2), ImmutableList.of(1));
        List<Row> rows = new ArrayList<>();
        List<Integer> sizes = new ArrayList<>();
        var output = new EndpointFactory<Sink>(2, ID, "Result", _ -> page -> {
            sizes.add(page.positionCount());
            for (int position = 0; position < page.positionCount(); position++) {
                rows.add(new Row(BIGINT.getLong(page.block(0), position), (Long) BIGINT.getObjectValue(page.block(1), position)));
            }
            return true;
        });
        var reader = TestingExchangeDriver.submit(scheduler, context.addPipelineContext(1, true, true, true).addDriverContext(), input, ImmutableList.of(probe), output, () -> {
            input.close();
            output.close();
            join.noMoreProbes();
        });
        reader.awaitSuccess();
        assertThat(sizes).containsExactly(MAX_BATCH_SIZE, emptyBuild ? 2 : 3);
        var expected = ImmutableList.<Row>builder();
        for (int id = 0; id < misses; id++) {
            expected.add(new Row(id, null));
        }
        if (emptyBuild) {
            expected.add(new Row(misses, null));
        }
        else {
            expected.add(new Row(misses, 101L), new Row(misses, 102L));
        }
        assertEqualsIgnoreOrder(rows, expected.build());
        assertThat(context.getMemoryReservation().toBytes()).isZero();
        assertThat(context.getQueryContext().getMemoryPool().getReservedBytes()).isZero();
    }

    @Test
    void testUnsupportedProbeOuterKeysAndDynamicFilters()
    {
        List<Type> types = ImmutableList.of(INTEGER, INTEGER, BIGINT, BIGINT, INTEGER, new ArrayType(BIGINT), INTEGER);
        List<Integer> keys = ImmutableList.of(1, 0);
        List<Integer> output = ImmutableList.of(2);
        assertThatThrownBy(() -> hashJoin(STRATEGY_COMPILER, 4, types, ImmutableList.of(), output, Optional.empty(), Optional.empty()))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("Zero-key join requires a single partition: 4");
        for (List<Integer> channels : ImmutableList.of(ImmutableList.of(5), ImmutableList.of(0, 1, 4, 6))) {
            var join = hashJoin(STRATEGY_COMPILER, 4, types, channels, output, Optional.empty(), Optional.empty());
            assertProbeOuterRejected(join, channels, "one to three keys of supported types");
        }
        var pair = hashJoin(STRATEGY_COMPILER, 1, types, keys, output, Optional.empty(), Optional.empty());
        assertProbeOuterRejected(pair, ImmutableList.of(1), "key counts differ");
        assertProbeOuterRejected(pair, ImmutableList.of(1, 1), "distinct probe key channels");

        var collector = JoinDomainCollector.create(task, new DynamicFilterConfig(), new TypeOperators(), ImmutableMap.of(FILTER, 1), types, ImmutableSet.of(), false, true);
        assertThatThrownBy(() -> hashJoin(STRATEGY_COMPILER, 1, types, ImmutableList.of(), output, collector, Optional.empty()))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("Zero-key join does not support dynamic filters");
        var dynamic = hashJoin(STRATEGY_COMPILER, 1, types, keys, output, collector, Optional.empty());
        assertProbeOuterRejected(dynamic, keys, "does not support dynamic filters");
    }

    private static void assertProbeOuterRejected(HashJoin join, List<Integer> probeKeys, String message)
    {
        assertThatThrownBy(() -> probeFactory(join, 1, ID, PROBE_OUTER, probeKeys, ImmutableList.of()))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining(message);
    }

    private record OuterRow(Long probe, Long build) {}

    private enum OuterProbeEnd
    {
        COMPLETE,
        STOP,
        CANCEL,
    }

    @ParameterizedTest
    @EnumSource(OuterProbeEnd.class)
    void testFullOuterWaitsForEveryProbe(OuterProbeEnd end)
            throws Exception
    {
        // The outer source waits for the last probe operator, not just the build. A probe that
        // stops early or is canceled leaves the visited rows incomplete, and the outer source ends empty.
        var join = hashJoin(STRATEGY_COMPILER, 1, ImmutableList.of(BIGINT, BIGINT), ImmutableList.of(0), ImmutableList.of(1), Optional.empty(), Optional.empty(), true);
        List<OuterRow> rows = new ArrayList<>();
        var outer = join.outerFactory(2, ID, ImmutableList.of(BIGINT));
        var output = new EndpointFactory<Sink>(3, ID, "Result", _ -> page -> {
            for (int position = 0; position < page.positionCount(); position++) {
                rows.add(new OuterRow((Long) BIGINT.getObjectValue(page.block(0), position), (Long) BIGINT.getObjectValue(page.block(1), position)));
            }
            return true;
        });
        var outerDriver = TestingExchangeDriver.submit(scheduler, readers.addDriverContext(), outer, output, () -> {
            outer.close();
            output.close();
        });
        build(join, new Page(createLongsBlock(7, 8, 9), createLongsBlock(70, 80, 90))).awaitSuccess();
        outerDriver.assertBlocked(OPERATOR);

        var probe = probeFactory(join, 1, ID, FULL_OUTER, ImmutableList.of(1), ImmutableList.of(0));
        read(probe, new Page(createLongsBlock(1), createLongsBlock(7)), _ -> _ -> true, () -> {}).awaitSuccess();
        outerDriver.assertBlocked(OPERATOR);

        // The last probe holds the row matching 8 until its input arrives
        var pending = SettableFuture.<Void>create();
        var sent = new AtomicBoolean();
        var probeSource = new EndpointFactory<Source>(0, ID, "Probe", context -> TestingBatches.pageSource(context, () -> {
            context.await(pending, SOURCE);
            if (sent.getAndSet(true)) {
                return null;
            }
            return new Page(createLongsBlock(2), createLongsBlock(8));
        }));
        var result = new EndpointFactory<Sink>(4, ID, "Result", _ -> _ -> end != OuterProbeEnd.STOP);
        var last = TestingExchangeDriver.submit(scheduler, readers.addDriverContext(), probeSource, ImmutableList.of(probe), result, () -> {
            probeSource.close();
            result.close();
            join.noMoreProbes();
        });
        last.assertBlocked(SOURCE);
        outerDriver.assertBlocked(OPERATOR);
        switch (end) {
            case COMPLETE, STOP -> {
                pending.set(null);
                last.awaitSuccess();
            }
            case CANCEL -> cancel(last);
        }
        outerDriver.awaitSuccess();
        if (end == OuterProbeEnd.COMPLETE) {
            assertThat(rows).containsExactly(new OuterRow(null, 90L));
        }
        else {
            assertThat(rows).isEmpty();
        }
        assertReservation(0);
    }

    @Test
    void testProbePipelinesSurvivePrimaryCloseAndWaitForBranchDriver()
            throws Exception
    {
        // A branch pipeline retains its own probe-pipeline reference across primary close,
        // and each branch driver retains its own operator reference until it finishes and closes.
        var join = hashJoin(STRATEGY_COMPILER, 1, ImmutableList.of(BIGINT, BIGINT), ImmutableList.of(0), ImmutableList.of(1), Optional.empty(), Optional.empty(), true);
        var branchNoMoreProbes = join.addProbePipeline();
        List<OuterRow> rows = new ArrayList<>();
        var outer = join.outerFactory(2, ID, ImmutableList.of(BIGINT));
        var output = new EndpointFactory<Sink>(3, ID, "Result", _ -> page -> {
            for (int position = 0; position < page.positionCount(); position++) {
                rows.add(new OuterRow((Long) BIGINT.getObjectValue(page.block(0), position), (Long) BIGINT.getObjectValue(page.block(1), position)));
            }
            return true;
        });
        var outerDriver = TestingExchangeDriver.submit(scheduler, readers.addDriverContext(), outer, output, () -> {
            outer.close();
            output.close();
        });
        build(join, new Page(createLongsBlock(1, 2, 3), createLongsBlock(10, 20, 30))).awaitSuccess();
        outerDriver.assertBlocked(OPERATOR);

        // The primary pipeline matches key 1 and closes its factory before the branch binds.
        var probe = probeFactory(join, 1, ID, FULL_OUTER, ImmutableList.of(1), ImmutableList.of(0));
        read(probe, new Page(createLongsBlock(100), createLongsBlock(1)), _ -> _ -> true, join::noMoreProbes).awaitSuccess();
        join.noMoreProbes();
        outerDriver.assertBlocked(OPERATOR);

        // The branch binds and parks before producing key 2. Closing its pipeline factory
        // while the driver runs (as noMoreDrivers does) closes the probe factory, while the
        // live operator reference must still hold the outer source until the driver finishes.
        var pending = SettableFuture.<Void>create();
        var sent = new AtomicBoolean();
        var branchSource = new EndpointFactory<Source>(0, ID, "Branch", context -> TestingBatches.pageSource(context, () -> {
            context.await(pending, SOURCE);
            return sent.getAndSet(true) ? null : new Page(createLongsBlock(200), createLongsBlock(2));
        }));
        var branchSink = new EndpointFactory<Sink>(4, ID, "Result", _ -> _ -> true);
        var branchDriver = TestingExchangeDriver.submit(scheduler, readers.addDriverContext(), branchSource, ImmutableList.of(probe), branchSink, () -> {
            branchSource.close();
            branchSink.close();
        });
        branchDriver.assertBlocked(SOURCE);
        branchNoMoreProbes.close();
        branchNoMoreProbes.close();
        assertThatThrownBy(join::addProbePipeline)
                .isInstanceOf(IllegalStateException.class)
                .hasMessage("Probe factory is closed");
        outerDriver.assertBlocked(OPERATOR);

        pending.set(null);
        branchDriver.awaitSuccess();
        outerDriver.awaitSuccess();
        assertThat(rows).containsExactly(new OuterRow(null, 30L));
        assertReservation(0);
    }

    private enum SpillTrigger
    {
        // Other state holds all but a little of the pool, so the build's own growth is refused
        FULL_POOL,
        // The query's budget shrinks below its use while the build waits for input
        SHRINK,
        // The query's budget drops to zero while the build waits for input, then comes back
        EVACUATE,
    }

    @ParameterizedTest
    @CsvSource({
            "INNER, 1, 20000, FULL_POOL, 2, 0", "INNER, 4, 20000, FULL_POOL, 2, 0", "PROBE_OUTER, 1, 20000, FULL_POOL, 2, 0", "PROBE_OUTER, 4, 20000, FULL_POOL, 2, 0",
            "FULL_OUTER, 1, 20000, FULL_POOL, 2, 0", "FULL_OUTER, 4, 20000, FULL_POOL, 2, 0", "FULL_OUTER, 4, 0, FULL_POOL, 0, 0",
            "INNER, 1, 20000, SHRINK, 2, 0", "FULL_OUTER, 4, 20000, EVACUATE, 2, 0",
            "INNER, 32, 20000, FULL_POOL, 2, 0", "FULL_OUTER, 32, 60000, FULL_POOL, 4, 0",
            "FULL_OUTER, 4, 20000, FULL_POOL, 2, 80", "LOOKUP_OUTER, 4, 20000, FULL_POOL, 2, 0",
    })
    void testSpilledPartitionReplay(JoinType joinType, int partitions, int probeRows, SpillTrigger trigger, long expectedProbeRuns, int payloadPad)
            throws Exception
    {
        // Build partitions that cannot fit, or whose memory the query's budget asks for back while
        // they build, spill and lend empty lookups. Each probe sets aside its rows for them and,
        // once every probe has finished its input, joins those rows partition by partition. With
        // several partitions, the first stays resident. A FULL join emits every spilled build row
        // even when no probe read a row, and a RIGHT join drops the probe rows without a match. Padded payloads, stored out of line, reload from several runs.
        var spilling = new SpillTask(SPILL_AT_BUDGET);
        var spill = spillCase(joinType, partitions, probeRows, payloadPad);
        var join = hashJoin(STRATEGY_COMPILER, partitions, ImmutableList.of(BIGINT, payloadPad == 0 ? BIGINT : VARCHAR), ImmutableList.of(0), ImmutableList.of(1), Optional.empty(), Optional.empty(), isOuterBuild(joinType), Optional.of(spilling.storage));
        var probe = join.probeFactory(1, ID, joinType, ImmutableList.of(BIGINT, BIGINT), ImmutableList.of(0), ImmutableList.of(), ImmutableList.of(1));
        List<TestingExchangeDriver> drivers = new ArrayList<>();
        List<OuterRow> outerRows = new ArrayList<>();
        if (isOuterBuild(joinType)) {
            var outer = join.outerFactory(2, ID, ImmutableList.of(BIGINT));
            var output = new EndpointFactory<>(3, ID, "Result", collectOuterRows(outerRows, payloadPad));
            drivers.add(TestingExchangeDriver.submit(scheduler, spilling.readers.addDriverContext(), outer, output, () -> {
                outer.close();
                output.close();
            }));
        }
        List<List<OuterRow>> probeOutputs = new ArrayList<>();
        // The query's memory when the first row comes out after every probe has published
        var atReplay = new AtomicReference<Map<String, Long>>();
        // The scheduler may start the probe drivers in any order. The last to start closes the factory.
        var started = new AtomicInteger();
        for (int reader = 0; reader < spill.probe().size(); reader++) {
            var input = values(spill.probe().get(reader).toArray(Page[]::new));
            List<OuterRow> rows = new ArrayList<>();
            probeOutputs.add(rows);
            var collect = collectOuterRows(rows, payloadPad);
            var output = new EndpointFactory<Sink>(2, ID, "Result", context -> {
                Sink sink = collect.apply(context);
                return batch -> {
                    if (join.probesPublished().isDone()) {
                        atReplay.compareAndSet(null, spilling.taggedMemory());
                    }
                    return sink.emit(batch);
                };
            });
            drivers.add(TestingExchangeDriver.submit(scheduler, spilling.readers.addDriverContext(), input, ImmutableList.of(probe), output, () -> {
                input.close();
                output.close();
                if (started.incrementAndGet() == spill.probe().size()) {
                    join.noMoreProbes();
                }
            }));
        }

        List<V2OperatorStats> builds = buildSpilling(spilling, join, spill.build(), trigger);
        for (TestingExchangeDriver driver : drivers) {
            driver.awaitSuccess();
        }
        // Each probe row comes out of the driver that read it. Unmatched build rows may come from any.
        for (int reader = 0; reader < probeOutputs.size(); reader++) {
            int readerId = reader;
            assertThat(probeOutputs.get(reader))
                    .filteredOn(row -> row.probe() != null)
                    .allSatisfy(row -> assertThat(spill.reader(row.probe())).isEqualTo(readerId));
        }
        assertThat(outerRows).allSatisfy(row -> assertThat(row.probe()).isNull());
        List<OuterRow> rows = new ArrayList<>(outerRows);
        probeOutputs.forEach(rows::addAll);
        assertEqualsIgnoreOrder(rows, spill.expected());
        // A spilled partition lends an empty lookup
        List<Long> positions = builds.stream().map(V2OperatorStats::outputPositions).toList();
        assertThat(positions.subList(firstSpilledPartition(partitions), partitions)).containsOnly(0L);
        assertThat(positions.subList(0, firstSpilledPartition(partitions))).allSatisfy(count -> assertThat(count).isPositive());
        // Once every probe has published, resident tables are drained (for FULL) and freed before any
        // spilled partition loads, leaving 0 B of resident build tables beside SpilledPartition.
        assertThat(atReplay.get()).containsKey("SpilledPartition");
        assertThat(atReplay.get()).doesNotContainKey("HashBuilderSink");
        // The builds count a reclaim only when the query's budget asked for their memory, and an
        // evacuation when it asked for all of it. The probes read the spilled partitions back.
        Map<String, Metric<?>> buildMetrics = builds.stream()
                .map(build -> build.toOperatorStats().getMetrics())
                .reduce(Metrics.EMPTY, Metrics::mergeWith)
                .getMetrics();
        List<V2OperatorStats> probeOperators = drivers.stream()
                .flatMap(driver -> driver.driver().getV2Accounting().operators().stream())
                .filter(operator -> operator.operatorType().equals(HashJoinOperator.class.getSimpleName()))
                .toList();
        Map<String, Metric<?>> probeMetrics = probeOperators.stream()
                .map(operator -> operator.toOperatorStats().getMetrics())
                .reduce(Metrics.EMPTY, Metrics::mergeWith)
                .getMetrics();
        assertThat(count(buildMetrics, "Spill runs written")).isPositive();
        assertThat(count(buildMetrics, "Spill reclaims") > 0).isEqualTo(trigger != SpillTrigger.FULL_POOL);
        assertThat(count(buildMetrics, "Spill evacuations") > 0).isEqualTo(trigger == SpillTrigger.EVACUATE);
        // Each probe flush writes one range-indexed run, and replay reads each partition's range once
        assertThat(count(probeMetrics, "Spill runs written")).isEqualTo(expectedProbeRuns);
        assertThat(count(probeMetrics, "Spill disk bytes read"))
                .isEqualTo(count(buildMetrics, "Spill disk bytes written") + count(probeMetrics, "Spill disk bytes written"));
        if (partitions == 32) {
            // Bounded probe buffer stays strictly below the old P * 64 KiB open-writer footprint
            long oldWriterFootprint = (partitions - firstSpilledPartition(partitions)) * SPILL_BUFFER_BYTES;
            assertThat(probeOperators).allSatisfy(operator ->
                    assertThat(operator.toOperatorStats().getPeakUserMemoryReservation().toBytes())
                            .isLessThan(Math.min(oldWriterFootprint, DataSize.of(1, MEGABYTE).toBytes())));
        }
        spilling.assertReleased();
    }

    @ParameterizedTest
    @CsvSource({
            "4,  0,  192,  0",
            "32, 0,  192,  0",
            // Room for one copy of the wide rows beside their build, but not for a second copy
            "4,  80, 2816, 1774120",
    })
    void testReloadOverBudget(int partitions, int payloadPad, int roomKilobytes, long reloadPeak)
            throws Exception
    {
        // Memory taken once the replay is ready, before any probe resumes to read a spilled
        // partition, leaves a fixed room to load each one, which reserves its build's peak from
        // its run headers before it reads a row. When that does not fit, both probes reach the
        // reload together on two slots, and each fails with the memory-limit error, as stock's
        // unspill does, rather than waiting for memory nothing will free. A refused reload
        // charges nothing.
        var spilling = new SpillTask(SPILL_AT_BUDGET);
        var spill = spillCase(INNER, partitions, 20_000, payloadPad);
        var join = hashJoin(STRATEGY_COMPILER, partitions, ImmutableList.of(BIGINT, payloadPad == 0 ? BIGINT : VARCHAR), ImmutableList.of(0), ImmutableList.of(1), Optional.empty(), Optional.empty(), false, Optional.of(spilling.storage));
        var probe = join.probeFactory(1, ID, INNER, ImmutableList.of(BIGINT, BIGINT), ImmutableList.of(0), ImmutableList.of(), ImmutableList.of(1));
        var pool = spilling.task.getQueryContext().getMemoryPool();
        var held = spilling.task.aggregateUserMemoryContext().newLocalMemoryContext("held");
        // Registered before any probe waits for the replay, so it runs before any probe resumes
        join.replayReady().addListener(() -> held.setBytes(pool.getFreeBytes() - DataSize.of(roomKilobytes, KILOBYTE).toBytes()), directExecutor());
        // The largest charge of any reload
        var reloaded = new AtomicLong();
        var queryId = spilling.task.getTaskId().queryId();
        MemoryPoolListener reloads = onMemoryReserved(reserved -> reloaded.accumulateAndGet(reserved.getTaggedMemoryAllocations(queryId).getOrDefault("SpilledPartition", 0L), Math::max));
        pool.addListener(reloads);
        buildSpilling(spilling, join, spill.build(), SpillTrigger.FULL_POOL);
        List<TestingExchangeDriver> probes = new ArrayList<>();
        List<List<OuterRow>> probeOutputs = new ArrayList<>();
        try (FairScheduler slots = FairScheduler.newInstance(2)) {
            var started = new AtomicInteger();
            for (List<Page> pages : spill.probe()) {
                var input = values(pages.toArray(Page[]::new));
                List<OuterRow> rows = new ArrayList<>();
                probeOutputs.add(rows);
                var output = new EndpointFactory<>(2, ID, "Result", collectOuterRows(rows, payloadPad));
                probes.add(TestingExchangeDriver.submit(slots, spilling.readers.addDriverContext(), input, ImmutableList.of(probe), output, () -> {
                    input.close();
                    output.close();
                    if (started.incrementAndGet() == spill.probe().size()) {
                        join.noMoreProbes();
                    }
                }));
            }
            for (TestingExchangeDriver driver : probes) {
                if (reloadPeak == 0) {
                    assertThatThrownBy(() -> driver.done().get(10, SECONDS)).cause()
                            .satisfies(cause -> assertThatTrinoException(cause).hasErrorCode(EXCEEDED_LOCAL_MEMORY_LIMIT));
                }
                else {
                    driver.awaitSuccess();
                }
            }
        }
        pool.removeListener(reloads);
        // Every partition but the resident first one spilled
        assertThat(join.spilledPartitions())
                .extracting(SpilledPartition::partition)
                .containsExactlyElementsOf(IntStream.range(firstSpilledPartition(partitions), partitions).boxed().toList());
        assertThat(reloaded.get()).isEqualTo(reloadPeak);
        if (reloadPeak > 0) {
            List<OuterRow> rows = new ArrayList<>();
            probeOutputs.forEach(rows::addAll);
            assertEqualsIgnoreOrder(rows, spill.expected());
        }
        List<V2OperatorStats> probeOperators = probes.stream()
                .flatMap(driver -> driver.driver().getV2Accounting().operators().stream())
                .filter(operator -> operator.operatorType().equals(HashJoinOperator.class.getSimpleName()))
                .toList();
        Map<String, Metric<?>> probeMetrics = probeOperators.stream()
                .map(operator -> operator.toOperatorStats().getMetrics())
                .reduce(Metrics.EMPTY, Metrics::mergeWith)
                .getMetrics();
        assertThat(count(probeMetrics, "Spill runs written")).isEqualTo(spill.probe().size());
        if (partitions == 32) {
            long oldWriterFootprint = (partitions - firstSpilledPartition(partitions)) * SPILL_BUFFER_BYTES;
            assertThat(probeOperators).allSatisfy(operator ->
                    assertThat(operator.toOperatorStats().getPeakUserMemoryReservation().toBytes())
                            .isLessThan(Math.min(oldWriterFootprint, DataSize.of(1, MEGABYTE).toBytes())));
        }
        held.close();
        spilling.assertReleased();
    }

    @Test
    void testProbeBufferReclaimRespectsPendingOutput()
            throws Exception
    {
        // A buffered probe does not flush while output is pending (MaintenanceHeadroom rule),
        // and flushes into one run under headroom when reclaimed between batches.
        var spilling = new SpillTask(SPILL_AT_BUDGET);
        var spill = spillCase(INNER, 4, 20_000);
        var join = hashJoin(STRATEGY_COMPILER, 4, ImmutableList.of(BIGINT, BIGINT), ImmutableList.of(0), ImmutableList.of(1), Optional.empty(), Optional.empty(), false, Optional.of(spilling.storage));
        var probe = join.probeFactory(1, ID, INNER, ImmutableList.of(BIGINT, BIGINT), ImmutableList.of(0), ImmutableList.of(), ImmutableList.of(1));
        buildSpilling(spilling, join, spill.build(), SpillTrigger.FULL_POOL);

        var outputCredit = SettableFuture.<Void>create();
        var nextPageGate = SettableFuture.<Void>create();
        List<OuterRow> firstRows = new ArrayList<>();
        List<OuterRow> peerRows = new ArrayList<>();

        Iterator<Page> firstPages = spill.probe().get(0).iterator();
        var pageIndex = new AtomicInteger();
        var firstInput = new EndpointFactory<Source>(0, ID, "Probe", context -> TestingBatches.pageSource(context, () -> {
            if (pageIndex.getAndIncrement() == 1) {
                context.await(nextPageGate, SOURCE);
            }
            return firstPages.hasNext() ? firstPages.next() : null;
        }));
        var collectFirst = collectOuterRows(firstRows);
        var firstOutput = new EndpointFactory<Sink>(2, ID, "Result", context -> {
            Sink sink = collectFirst.apply(context);
            return batch -> {
                context.await(outputCredit, OUTPUT);
                return sink.emit(batch);
            };
        });
        var firstDriver = TestingExchangeDriver.submit(scheduler, spilling.readers.addDriverContext(), firstInput, ImmutableList.of(probe), firstOutput, () -> {
            firstInput.close();
            firstOutput.close();
        });

        var budget = spilling.task.getQueryContext().getDynamicQueryBudget().orElseThrow();
        long budgetBytes = budget.budgetBytes();

        // While output is pending, buffered probe rows stay un-reclaimable even as the lent
        // resident build partition evicts immediately (compute-step pins never span OUTPUT waits).
        firstDriver.assertBlocked(OUTPUT);
        long bufferBefore = spilling.taggedMemory().get("spill buffer");
        assertThat(bufferBefore).isPositive();
        int filesBefore = listFiles(spillPath).size();
        budget.setBudget(0, EVACUATION);
        assertEventually(new Duration(10, SECONDS), () -> {
            assertThat(listFiles(spillPath)).hasSize(filesBefore + 1);
            assertThat(spilling.taggedMemory()).doesNotContainKey("HashBuilderSink");
        });
        assertThat(spilling.taggedMemory().get("spill buffer")).isEqualTo(bufferBefore);
        budget.setBudget(budgetBytes, ROUTINE);

        // Once output finishes and the probe waits on SOURCE, reclaim flushes one range-indexed run
        outputCredit.set(null);
        firstDriver.assertBlocked(SOURCE);
        budget.setBudget(0, EVACUATION);
        assertEventually(new Duration(10, SECONDS), () -> {
            assertThat(listFiles(spillPath)).hasSize(filesBefore + 2);
            assertThat(spilling.taggedMemory()).doesNotContainKey("spill buffer");
        });
        firstDriver.assertBlocked(SOURCE);
        budget.setBudget(budgetBytes, ROUTINE);

        // Start the peer probe after both reclaims so firstDriver is the sole registered
        // eviction owner while the lent build partition and spill buffer are reclaimed.
        Iterator<Page> peerPages = spill.probe().get(1).iterator();
        var peerInput = new EndpointFactory<Source>(0, ID, "Probe", context -> TestingBatches.pageSource(context, () -> peerPages.hasNext() ? peerPages.next() : null));
        var peerOutput = new EndpointFactory<>(2, ID, "Result", collectOuterRows(peerRows));
        var peerDriver = TestingExchangeDriver.submit(scheduler, spilling.readers.addDriverContext(), peerInput, ImmutableList.of(probe), peerOutput, () -> {
            peerInput.close();
            peerOutput.close();
            join.noMoreProbes();
        });
        nextPageGate.set(null);
        firstDriver.awaitSuccess();
        peerDriver.awaitSuccess();
        List<OuterRow> rows = new ArrayList<>(firstRows);
        rows.addAll(peerRows);
        assertEqualsIgnoreOrder(rows, spill.expected());
        Map<String, Metric<?>> firstMetrics = firstDriver.driver().getOperatorStats().stream()
                .filter(operator -> operator.getOperatorType().equals(HashJoinOperator.class.getSimpleName()))
                .findFirst()
                .orElseThrow()
                .getMetrics()
                .getMetrics();
        assertThat(count(firstMetrics, "Spill reclaims")).isEqualTo(2);
        assertThat(count(firstMetrics, "Spill evacuations")).isEqualTo(2);
        assertThat(count(firstMetrics, "Spill runs written")).isEqualTo(3);
        spilling.assertReleased();
    }

    @Test
    void testProbeBufferChargesBeforeGrowing()
            throws Exception
    {
        // A probe reserves its projected buffer bytes before appending rows into the buffer, and
        // streams directly under headroom when even an empty buffer cannot reserve memory.
        var spilling = new SpillTask(SPILL_AT_BUDGET);
        var spill = spillCase(INNER, 4, 0);
        var buildDone = new AtomicBoolean();
        List<Long> bufferAtProbeCreateRun = new ArrayList<>();
        SpillStorage storage = new ForwardingSpillStorage(spilling.storage)
        {
            @Override
            public SpillRunWriter createRun(List<Type> types, long bufferBytes, SpillRunHints hints, ExecutionContext context)
            {
                if (buildDone.get()) {
                    bufferAtProbeCreateRun.add(spilling.taggedMemory().getOrDefault("spill buffer", 0L));
                }
                return super.createRun(types, bufferBytes, hints, context);
            }

            @Override
            public void deleteTaskRuns(TaskId taskId)
            {
                spilling.storage.deleteTaskRuns(taskId);
            }
        };
        var join = hashJoin(STRATEGY_COMPILER, 4, ImmutableList.of(BIGINT, BIGINT), ImmutableList.of(0), ImmutableList.of(1), Optional.empty(), Optional.empty(), false, Optional.of(storage));
        var probe = join.probeFactory(1, ID, INNER, ImmutableList.of(BIGINT, BIGINT, VARCHAR), ImmutableList.of(0), ImmutableList.of(), ImmutableList.of(1, 2));
        buildSpilling(spilling, join, spill.build(), SpillTrigger.FULL_POOL);
        buildDone.set(true);

        String padding = "x".repeat(256);
        int firstCount = 4_000;
        Page firstPage = new Page(
                createLongSequenceBlock(0, firstCount),
                createLongSequenceBlock(0, firstCount),
                createStringsBlock(nCopies(firstCount, padding)));
        // Route all rows of Probe 1 to spilled partitions so resident probing needs no memory while held is set
        var router = new LocalPartitionGenerator(createPagePrefixHashGenerator(ImmutableList.of(BIGINT), HASH_COMPILER), 4);
        long[] secondKeys = new long[1_000];
        int filled = 0;
        for (long key = firstCount; filled < secondKeys.length; key++) {
            if (router.getPartition(new Page(createLongsBlock(key)), 0) != 0) {
                secondKeys[filled++] = key;
            }
        }
        Page secondPage = new Page(
                new LongArrayBlock(secondKeys.length, Optional.empty(), secondKeys),
                new LongArrayBlock(secondKeys.length, Optional.empty(), secondKeys),
                createStringsBlock(nCopies(secondKeys.length, padding)));

        var secondStart = SettableFuture.<Void>create();
        var held = spilling.task.aggregateUserMemoryContext().newLocalMemoryContext("held");
        join.probesPublished().addListener(held::close, directExecutor());
        var firstPublished = SettableFuture.<Void>create();
        var started = new AtomicInteger();

        var firstInput = new EndpointFactory<Source>(0, ID, "Probe", context -> {
            var emitted = new AtomicBoolean();
            return TestingBatches.pageSource(context, () -> {
                if (!emitted.getAndSet(true)) {
                    return firstPage;
                }
                firstPublished.set(null);
                return null;
            });
        });
        List<Long> firstMatches = new ArrayList<>();
        var firstOutput = new EndpointFactory<Sink>(2, ID, "Result", _ -> batch -> {
            for (int i = 0; i < batch.positionCount(); i++) {
                firstMatches.add(BIGINT.getLong(batch.block(0), i));
            }
            return true;
        });
        var firstDriver = TestingExchangeDriver.submit(scheduler, spilling.readers.addDriverContext(), firstInput, ImmutableList.of(probe), firstOutput, () -> {
            firstInput.close();
            firstOutput.close();
            if (started.incrementAndGet() == 2) {
                join.noMoreProbes();
            }
        });

        var secondInput = new EndpointFactory<Source>(0, ID, "Probe", context -> {
            var emitted = new AtomicBoolean();
            return TestingBatches.pageSource(context, () -> {
                context.await(secondStart, SOURCE);
                return emitted.getAndSet(true) ? null : secondPage;
            });
        });
        List<Long> secondMatches = new ArrayList<>();
        var secondOutput = new EndpointFactory<Sink>(2, ID, "Result", _ -> batch -> {
            for (int i = 0; i < batch.positionCount(); i++) {
                secondMatches.add(BIGINT.getLong(batch.block(0), i));
            }
            return true;
        });
        var secondDriver = TestingExchangeDriver.submit(scheduler, spilling.readers.addDriverContext(), secondInput, ImmutableList.of(probe), secondOutput, () -> {
            secondInput.close();
            secondOutput.close();
            if (started.incrementAndGet() == 2) {
                join.noMoreProbes();
            }
        });

        // Probe 0 flushes mid-batch on its very first page: spill buffer must already be charged before createRun
        firstPublished.get(10, SECONDS);
        firstDriver.assertBlocked(OPERATOR);
        assertThat(bufferAtProbeCreateRun).hasSizeGreaterThanOrEqualTo(2);
        assertThat(bufferAtProbeCreateRun.getFirst()).isPositive();

        // Probe 1 runs with less free pool memory than its diverted slice: direct spill under headroom writes 1 run with 0 buffered bytes
        int runsAfterFirst = bufferAtProbeCreateRun.size();
        var pool = spilling.task.getQueryContext().getMemoryPool();
        // Sized on the scheduler's one slot, so it never sees the second probe's lease grant half made
        scheduler.submit(scheduler.createGroup("held"), 0, _ -> held.setBytes(pool.getFreeBytes() - DataSize.of(48, KILOBYTE).toBytes()))
                .get(10, SECONDS);
        secondStart.set(null);

        firstDriver.awaitSuccess();
        secondDriver.awaitSuccess();
        assertThat(bufferAtProbeCreateRun).hasSize(runsAfterFirst + 1);
        assertThat(bufferAtProbeCreateRun.getLast()).isZero();
        assertThat(firstMatches).isNotEmpty();
        List<Long> expectedSecondMatches = Arrays.stream(secondKeys)
                .boxed()
                .flatMap(key -> nCopies(key % 7 == 0 ? 2 : 1, key).stream())
                .toList();
        assertEqualsIgnoreOrder(secondMatches, expectedSecondMatches);
        spilling.assertReleased();
    }

    private enum EarlyStop
    {
        // Before it publishes, while its probe writers are open
        DURING_INPUT,
        // Canceled after it publishes, while it waits for its peer to publish
        AT_BARRIER,
        // On its first emit after every probe has published
        DURING_REPLAY,
        // Canceled while it waits to emit a replayed row
        CANCELED,
    }

    @ParameterizedTest
    @EnumSource(EarlyStop.class)
    void testProbeStopsEarly(EarlyStop stop)
            throws Exception
    {
        // A probe that stops early leaves the replay to its peer, and the join leaves neither memory nor runs
        var spilling = new SpillTask(SPILL_AT_BUDGET);
        var spill = spillCase(INNER, 4, 20_000);
        var join = hashJoin(STRATEGY_COMPILER, 4, ImmutableList.of(BIGINT, BIGINT), ImmutableList.of(0), ImmutableList.of(1), Optional.empty(), Optional.empty(), false, Optional.of(spilling.storage));
        var probe = join.probeFactory(1, ID, INNER, ImmutableList.of(BIGINT, BIGINT), ImmutableList.of(0), ImmutableList.of(), ImmutableList.of(1));
        var credit = SettableFuture.<Void>create();
        Iterator<Page> stopperPages = spill.probe().get(0).iterator();
        var stopperRead = new AtomicBoolean();
        var stopperInput = new EndpointFactory<Source>(0, ID, "Probe", context -> TestingBatches.pageSource(context, () -> {
            if (stopperPages.hasNext()) {
                return stopperPages.next();
            }
            stopperRead.set(true);
            return null;
        }));
        // The first batch matches rows of the resident partition after setting aside the rest
        var stopperOutput = new EndpointFactory<Sink>(2, ID, "Result", context -> _ -> {
            boolean replaying = join.probesPublished().isDone();
            return switch (stop) {
                case DURING_INPUT -> {
                    assertThat(replaying).isFalse();
                    yield false;
                }
                case AT_BARRIER -> true;
                case DURING_REPLAY -> !replaying;
                case CANCELED -> {
                    if (replaying) {
                        context.await(credit, OUTPUT);
                    }
                    yield true;
                }
            };
        });
        // The scheduler may start the two probe drivers in either order. The second closes the factory.
        var started = new AtomicInteger();
        var stopper = TestingExchangeDriver.submit(scheduler, spilling.readers.addDriverContext(), stopperInput, ImmutableList.of(probe), stopperOutput, () -> {
            stopperInput.close();
            stopperOutput.close();
            if (started.incrementAndGet() == 2) {
                join.noMoreProbes();
            }
        });
        // At the barrier, the peer reads its input only once the stopper is canceled
        var peerReadable = SettableFuture.<Void>create();
        if (stop != EarlyStop.AT_BARRIER) {
            peerReadable.set(null);
        }
        Iterator<Page> peerPages = spill.probe().get(1).iterator();
        var peerInput = new EndpointFactory<Source>(0, ID, "Probe", context -> TestingBatches.pageSource(context, () -> {
            context.await(peerReadable, SOURCE);
            return peerPages.hasNext() ? peerPages.next() : null;
        }));
        List<OuterRow> peerRows = new ArrayList<>();
        var peerOutput = new EndpointFactory<>(2, ID, "Result", collectOuterRows(peerRows));
        var peer = TestingExchangeDriver.submit(scheduler, spilling.readers.addDriverContext(), peerInput, ImmutableList.of(probe), peerOutput, () -> {
            peerInput.close();
            peerOutput.close();
            if (started.incrementAndGet() == 2) {
                join.noMoreProbes();
            }
        });

        buildSpilling(spilling, join, spill.build(), SpillTrigger.FULL_POOL);
        switch (stop) {
            case AT_BARRIER -> {
                // Having read all its input, the stopper has published and waits for its peer
                assertEventually(() -> assertThat(stopperRead).isTrue());
                stopper.assertBlocked(OPERATOR);
                cancel(stopper);
                peerReadable.set(null);
            }
            case CANCELED -> {
                stopper.assertBlocked(OUTPUT);
                assertThat(listFiles(spillPath)).isNotEmpty();
                cancel(stopper);
            }
            default -> stopper.awaitSuccess();
        }
        peer.awaitSuccess();
        assertEqualsIgnoreOrder(peerRows, spill.expected().stream().filter(row -> spill.reader(row.probe()) == 1).toList());
        spilling.assertReleased();
    }

    private enum BranchCase
    {
        // Each split probe leaves before the next starts, as when splits outnumber the slots
        SEQUENTIAL,
        // The split probes divert to the shared pool together
        CONCURRENT,
        // The replay waits for the probes, and the query's budget flushes the pool through it
        RECLAIM_WHILE_WAITING,
        // The pool cannot grow, so each probe streams its rows straight to a run
        DIRECT,
        // The first append after a flush fits the estimate but PageBuilder growth overshoots the budget
        OVERSHOOT,
        // The replay's output stops at its first rows
        STOPPED,
        // No build partition spills, so the replay only emits a FULL join's unmatched build rows
        UNSPILLED,
    }

    @ParameterizedTest
    @CsvSource({
            "INNER, SEQUENTIAL", "PROBE_OUTER, SEQUENTIAL", "FULL_OUTER, SEQUENTIAL", "LOOKUP_OUTER, SEQUENTIAL", "INNER, CONCURRENT", "FULL_OUTER, CONCURRENT",
            "INNER, RECLAIM_WHILE_WAITING", "INNER, DIRECT", "INNER, OVERSHOOT", "INNER, STOPPED", "FULL_OUTER, STOPPED", "INNER, UNSPILLED", "FULL_OUTER, UNSPILLED",
    })
    void testBranchReplay(JoinType joinType, BranchCase branchCase)
            throws Exception
    {
        // Split probes divert the rows of spilled partitions to the join's shared pool and leave at
        // the end of their input without waiting for each other. Once every probe has left, the one
        // replay driver joins the pool's rows and, for a RIGHT or FULL join, emits each unmatched build row
        // once. The join leaves neither memory nor runs.
        var spilling = new SpillTask(SPILL_AT_BUDGET);
        int partitions = branchCase == BranchCase.OVERSHOOT ? 1 : 4;
        var spill = spillCase(joinType, partitions, 20_000);
        var join = hashJoin(STRATEGY_COMPILER, partitions, ImmutableList.of(BIGINT, BIGINT), ImmutableList.of(0), ImmutableList.of(1), Optional.empty(), Optional.empty(), isOuterBuild(joinType), Optional.of(spilling.storage));
        var branch = join.branchProbeFactories(1, ID, joinType, ImmutableList.of(BIGINT, BIGINT), ImmutableList.of(0), ImmutableList.of(), ImmutableList.of(1), spilling.task.aggregateUserMemoryContext());
        if (branchCase == BranchCase.UNSPILLED) {
            var build = join.buildFactory(1, ID);
            var created = new AtomicInteger();
            for (int partition = 0; partition < spill.build().size(); partition++) {
                Iterator<Page> pages = spill.build().get(partition).iterator();
                var input = source(partition, _ -> () -> pages.hasNext() ? pages.next() : null);
                TestingExchangeDriver.submit(scheduler, spilling.builders.addDriverContext(), input, build, () -> {
                    input.close();
                    if (created.incrementAndGet() == spill.build().size()) {
                        build.close();
                    }
                });
            }
        }
        else {
            buildSpilling(spilling, join, spill.build(), SpillTrigger.FULL_POOL);
        }
        List<List<Page>> probePages = spill.probe();
        List<OuterRow> expected = spill.expected();
        var held = spilling.task.aggregateUserMemoryContext().newLocalMemoryContext("held");
        join.probesPublished().addListener(held::close, directExecutor());
        if (branchCase == BranchCase.DIRECT) {
            // Only rows of spilled partitions, so a probe needs no memory beyond its scratch
            var router = new LocalPartitionGenerator(createPagePrefixHashGenerator(ImmutableList.of(BIGINT), HASH_COMPILER), 4);
            probePages = probePages.stream()
                    .map(pages -> pages.stream().map(page -> {
                        int[] kept = IntStream.range(0, page.getPositionCount())
                                .filter(position -> !page.getBlock(0).isNull(position) && router.getPartition(page, position) != 0)
                                .toArray();
                        return page.getPositions(kept, 0, kept.length);
                    }).toList())
                    .toList();
            Set<Long> ids = probePages.stream().flatMap(List::stream)
                    .flatMap(page -> IntStream.range(0, page.getPositionCount()).mapToObj(position -> BIGINT.getLong(page.getBlock(1), position)))
                    .collect(toImmutableSet());
            expected = expected.stream().filter(row -> ids.contains(row.probe())).toList();
            held.setBytes(spilling.task.getQueryContext().getMemoryPool().getFreeBytes() - DataSize.of(40, KILOBYTE).toBytes());
        }
        if (branchCase == BranchCase.OVERSHOOT) {
            // Single spilled partition: no resident build is reclaimable. Two 1-row pages each fit
            // the 18-byte logical estimate while a fresh PageBuilder overshoots the remaining
            // budget, so updateCharge must publish reclaimable before calling setBytes.
            List<Page> twoPages = probePages.stream()
                    .flatMap(List::stream)
                    .flatMap(page -> IntStream.range(0, page.getPositionCount())
                            .filter(position -> !page.getBlock(0).isNull(position))
                            .limit(1)
                            .mapToObj(position -> new Page(
                                    createLongsBlock(BIGINT.getLong(page.getBlock(0), position)),
                                    createLongsBlock(BIGINT.getLong(page.getBlock(1), position)))))
                    .limit(2)
                    .toList();
            assertThat(twoPages).hasSize(2);
            Page sample = twoPages.getFirst();
            Block[] sampleBlocks = {sample.getBlock(0), sample.getBlock(1)};
            long estimated = HashJoinOperator.logicalBytes(sampleBlocks);
            long actual = HashJoinOperator.appendToPartition(
                    new PageBuilder[1], 0, ImmutableList.of(BIGINT, BIGINT), sampleBlocks, IntStream.range(0, sample.getPositionCount()).toArray(), 0, sample.getPositionCount());
            assertThat(actual).isGreaterThan(estimated);
            probePages = List.of(twoPages);
            Set<Long> ids = twoPages.stream()
                    .flatMap(page -> IntStream.range(0, page.getPositionCount()).mapToObj(position -> BIGINT.getLong(page.getBlock(1), position)))
                    .collect(toImmutableSet());
            expected = expected.stream().filter(row -> ids.contains(row.probe())).toList();
            held.setBytes(spilling.task.getQueryContext().getMemoryPool().getFreeBytes() - (estimated + actual) / 2);
        }

        List<OuterRow> replayed = new ArrayList<>();
        var replayOutput = new EndpointFactory<Sink>(2, ID, "Result", context -> {
            Sink sink = collectOuterRows(replayed).apply(context);
            return batch -> branchCase != BranchCase.STOPPED && sink.emit(batch);
        });
        var replaySource = branch.replaySource();
        Supplier<TestingExchangeDriver> replay = () -> TestingExchangeDriver.submit(scheduler, spilling.readers.addDriverContext(), replaySource, replayOutput, () -> {
            replaySource.close();
            replayOutput.close();
        });
        TestingExchangeDriver replayDriver = null;
        if (branchCase == BranchCase.RECLAIM_WHILE_WAITING) {
            replayDriver = replay.get();
            replayDriver.assertBlocked(OPERATOR);
        }

        List<List<OuterRow>> probeRows = new ArrayList<>();
        List<TestingExchangeDriver> probes = new ArrayList<>();
        try (FairScheduler slots = FairScheduler.newInstance(2)) {
            for (List<Page> pages : probePages) {
                Iterator<Page> iterator = pages.iterator();
                var input = branchCase == BranchCase.OVERSHOOT
                        ? source(0, _ -> () -> iterator.hasNext() ? iterator.next() : null)
                        : values(pages.toArray(Page[]::new));
                List<OuterRow> rows = new ArrayList<>();
                probeRows.add(rows);
                var output = new EndpointFactory<>(2, ID, "Result", collectOuterRows(rows));
                probes.add(TestingExchangeDriver.submit(branchCase == BranchCase.CONCURRENT ? slots : scheduler, spilling.readers.addDriverContext(), input, ImmutableList.of(branch.probe()), output, () -> {
                    input.close();
                    output.close();
                }));
                if (branchCase != BranchCase.CONCURRENT) {
                    // Without the barrier, the probe leaves before the next split's probe exists
                    probes.getLast().awaitSuccess();
                }
            }
            for (TestingExchangeDriver probe : probes) {
                probe.awaitSuccess();
            }
        }
        if (branchCase == BranchCase.RECLAIM_WHILE_WAITING) {
            // No probe flushed the pool while the replay could, and the budget flushes it through the replay
            long buffered = spilling.taggedMemory().getOrDefault("ProbeSpillPool", 0L);
            assertThat(buffered).isPositive();
            int runs = listFiles(spillPath).size();
            var budget = spilling.task.getQueryContext().getDynamicQueryBudget().orElseThrow();
            // The probes left, so the waiting replay reports the whole pool
            assertThat(budget.reclaimableBytes()).isEqualTo(buffered);
            long budgetBytes = budget.budgetBytes();
            budget.setBudget(0, EVACUATION);
            assertEventually(new Duration(10, SECONDS), () -> {
                assertThat(spilling.taggedMemory().getOrDefault("ProbeSpillPool", 0L)).isZero();
                assertThat(listFiles(spillPath)).hasSize(runs + 1);
            });
            budget.setBudget(budgetBytes, ROUTINE);
            replayDriver.assertBlocked(OPERATOR);
        }
        join.noMoreProbes();
        if (replayDriver == null) {
            replayDriver = replay.get();
        }
        replayDriver.awaitSuccess();

        Map<String, Metric<?>> probeMetrics = Stream.concat(probes.stream(), Stream.of(replayDriver))
                .flatMap(driver -> driver.driver().getOperatorStats().stream())
                .map(OperatorStats::getMetrics)
                .reduce(Metrics.EMPTY, Metrics::mergeWith)
                .getMetrics();
        // The last probe to leave flushes the pool, a probe alone flushes it as it leaves, and a
        // probe that cannot buffer writes a run for each of its pages
        long runs = count(probeMetrics, "Spill runs written");
        switch (branchCase) {
            case SEQUENTIAL, STOPPED, OVERSHOOT -> assertThat(runs).isEqualTo(2);
            case CONCURRENT -> assertThat(runs).isBetween(1L, 2L);
            case RECLAIM_WHILE_WAITING -> assertThat(runs).isEqualTo(1);
            case DIRECT -> assertThat(runs).isGreaterThan(2);
            case UNSPILLED -> assertThat(runs).isZero();
        }
        if (branchCase != BranchCase.STOPPED) {
            List<OuterRow> rows = new ArrayList<>(replayed);
            probeRows.forEach(rows::addAll);
            assertEqualsIgnoreOrder(rows, expected);
        }
        held.close();
        spilling.assertReleased();
    }

    @ParameterizedTest
    @EnumSource(value = JoinType.class, names = {"INNER", "PROBE_OUTER"})
    void testBranchReplayMidChainEviction(JoinType joinType)
            throws Exception
    {
        // Two split probes pause mid-chain on their second hot row, each on its first full output
        // page, when the query's budget evicts the lent partition. Both save their mid-chain rows to
        // the shared pool, divert the rest, and leave. The replay resumes both chains with no
        // duplicate or drop.
        var spilling = new SpillTask(SPILL_AT_BUDGET);
        int hotDuplicates = 5_000;
        List<Long> buildKeys = new ArrayList<>(nCopies(hotDuplicates, 1L));
        List<Long> buildPayloads = new ArrayList<>(IntStream.range(0, hotDuplicates).mapToObj(Long::valueOf).toList());
        buildKeys.add(2L);
        buildPayloads.add(10_000L);
        var join = hashJoin(STRATEGY_COMPILER, 1, ImmutableList.of(BIGINT, BIGINT), ImmutableList.of(0), ImmutableList.of(1), Optional.empty(), Optional.empty(), false, Optional.of(spilling.storage));
        var branch = join.branchProbeFactories(1, ID, joinType, ImmutableList.of(BIGINT, BIGINT), ImmutableList.of(0), ImmutableList.of(), ImmutableList.of(1), spilling.task.aggregateUserMemoryContext());
        var build = join.buildFactory(1, ID);
        var buildSource = values(pages(buildKeys, buildPayloads, 1024).toArray(Page[]::new));
        var builder = TestingExchangeDriver.submit(scheduler, spilling.builders.addDriverContext(), buildSource, build, () -> {
            buildSource.close();
            build.close();
        });
        join.localBuildReady().get(10, SECONDS);

        List<Page> batches = ImmutableList.of(
                new Page(createLongsBlock(1L, 1L, 2L, 999L, null), createLongsBlock(10L, 11L, 12L, 13L, 14L)),
                new Page(createLongsBlock(1L, 1L, 2L, 888L), createLongsBlock(20L, 21L, 22L, 23L)));
        var outputCredit = SettableFuture.<Void>create();
        var blockedProbes = new CountDownLatch(batches.size());
        List<List<OuterRow>> probeRows = new ArrayList<>();
        List<TestingExchangeDriver> probes = new ArrayList<>();
        var created = new AtomicInteger();
        try (FairScheduler slots = FairScheduler.newInstance(2)) {
            for (Page batch : batches) {
                var input = values(batch);
                List<OuterRow> rows = new ArrayList<>();
                probeRows.add(rows);
                var firstPage = new AtomicBoolean(true);
                var output = new EndpointFactory<Sink>(2, ID, "Result", context -> {
                    Sink sink = collectOuterRows(rows).apply(context);
                    return page -> {
                        if (firstPage.getAndSet(false)) {
                            blockedProbes.countDown();
                            context.await(outputCredit, OUTPUT);
                        }
                        return sink.emit(page);
                    };
                });
                probes.add(TestingExchangeDriver.submit(slots, spilling.readers.addDriverContext(), input, ImmutableList.of(branch.probe()), output, () -> {
                    input.close();
                    output.close();
                    if (created.incrementAndGet() == batches.size()) {
                        join.noMoreProbes();
                    }
                }));
            }
            assertThat(blockedProbes.await(10, SECONDS)).isTrue();
            probes.forEach(probe -> probe.assertBlocked(OUTPUT));

            var budget = spilling.task.getQueryContext().getDynamicQueryBudget().orElseThrow();
            long budgetBytes = budget.budgetBytes();
            budget.setBudget(0, EVACUATION);
            assertEventually(new Duration(10, SECONDS), () -> assertThat(spilling.taggedMemory()).doesNotContainKey("HashBuilderSink"));
            budget.setBudget(budgetBytes, ROUTINE);
            outputCredit.set(null);
            for (TestingExchangeDriver probe : probes) {
                probe.awaitSuccess();
            }
        }
        List<OuterRow> replayed = new ArrayList<>();
        var replaySource = branch.replaySource();
        var replayOutput = new EndpointFactory<>(2, ID, "Result", collectOuterRows(replayed));
        TestingExchangeDriver.submit(scheduler, spilling.readers.addDriverContext(), replaySource, replayOutput, () -> {
            replaySource.close();
            replayOutput.close();
        }).awaitSuccess();
        builder.awaitSuccess();

        List<OuterRow> expected = new ArrayList<>();
        for (Page batch : batches) {
            for (int row = 0; row < batch.getPositionCount(); row++) {
                long probeId = BIGINT.getLong(batch.getBlock(1), row);
                Long key = (Long) BIGINT.getObjectValue(batch.getBlock(0), row);
                List<Long> payloads = IntStream.range(0, buildKeys.size()).filter(i -> buildKeys.get(i).equals(key)).mapToObj(buildPayloads::get).toList();
                payloads.forEach(payload -> expected.add(new OuterRow(probeId, payload)));
                if (payloads.isEmpty() && joinType == PROBE_OUTER) {
                    expected.add(new OuterRow(probeId, null));
                }
            }
        }
        // Each probe saved its second hot row mid-chain
        assertThat(replayed).filteredOn(row -> row.probe() == 11L).isNotEmpty();
        assertThat(replayed).filteredOn(row -> row.probe() == 21L).isNotEmpty();
        List<OuterRow> rows = new ArrayList<>(replayed);
        probeRows.forEach(rows::addAll);
        assertEqualsIgnoreOrder(rows, expected);
        spilling.assertReleased();
    }

    @ParameterizedTest
    @EnumSource(Unspillable.class)
    void testUnspillableBuildWritesNoRun(Unspillable reason)
            throws Exception
    {
        // A build that cannot spill gets the memory-limit error even when the join has spill storage
        var spilling = new SpillTask(reason.mode, reason.headroom);
        var join = hashJoin(STRATEGY_COMPILER, 1, ImmutableList.of(BIGINT, BIGINT), ImmutableList.of(0), ImmutableList.of(1), Optional.empty(), Optional.empty(), false, Optional.of(spilling.storage));
        var build = join.buildFactory(1, ID);
        var ballast = spilling.task.aggregateUserMemoryContext().newLocalMemoryContext("ballast");
        ballast.setBytes(spilling.task.getQueryContext().getMaxUserMemory() - SPILL_SLACK_BYTES);
        Iterator<Page> pages = spillCase(INNER, 1, 0).build().getFirst().iterator();
        var source = source(0, _ -> () -> pages.hasNext() ? pages.next() : null);
        var builder = TestingExchangeDriver.submit(scheduler, spilling.builders.addDriverContext(), source, build, source::close);
        assertThatThrownBy(() -> builder.done().get(10, SECONDS))
                .cause()
                .isInstanceOfSatisfying(TrinoException.class, failure -> assertThat(failure.getErrorCode()).isEqualTo(EXCEEDED_LOCAL_MEMORY_LIMIT.toErrorCode()));
        assertThat(listFiles(spillPath)).isEmpty();
        build.close();
        join.noMoreProbes();
        ballast.close();
        spilling.assertReleased();
    }

    private enum Unspillable
    {
        // The query fails at its budget
        FAILS_AT_BUDGET(FAIL_AT_BUDGET, DataSize.of(2, MEGABYTE)),
        // The query spills at its budget, but its headroom cannot fund the smallest spill write
        SMALL_HEADROOM(SPILL_AT_BUDGET, DataSize.of(32, KILOBYTE));

        private final BudgetMode mode;
        private final DataSize headroom;

        Unspillable(BudgetMode mode, DataSize headroom)
        {
            this.mode = mode;
            this.headroom = headroom;
        }
    }

    private enum BuildPeerWait
    {
        DURING_SPILL,
        DURING_STAGE,
        DURING_STAGE_STOPPED,
        DURING_LAZY_LOAD,
        DURING_FINALIZER_RESERVE,
        DURING_FINALIZER_LEND,
        DURING_BUILD_LEND,
    }

    @ParameterizedTest
    @EnumSource(BuildPeerWait.class)
    void testPeerReservationWaitsDuringBuildSpill(BuildPeerWait waitCase)
            throws Exception
    {
        // While a build writes a spill run, actively stages a batch, reserves finalize headroom in
        // a staged finalizer, or builds and lends a lookup table, a peer reservation past the hard
        // cap parks and waits instead of failing the query
        var spilling = new SpillTask(SPILL_AT_BUDGET);
        var paused = SettableFuture.<Void>create();
        var resume = SettableFuture.<Void>create();
        var storage = waitCase == BuildPeerWait.DURING_SPILL ? parkFirstRun(spilling.storage, paused, resume) : spilling.storage;
        var pauseOnLend = new AtomicBoolean(waitCase == BuildPeerWait.DURING_FINALIZER_LEND || waitCase == BuildPeerWait.DURING_BUILD_LEND);
        DirectJoinFilterFunctionFactory filterFactory = pauseOnLend.get()
                ? _ -> {
            if (pauseOnLend.compareAndSet(true, false)) {
                paused.set(null);
                getFutureValue(resume);
            }
            return (_, _, _, _) -> true;
        }
                : null;
        var join = new HashJoin(
                STRATEGY_COMPILER,
                1,
                ImmutableList.of(BIGINT, BIGINT),
                ImmutableList.of(0),
                ImmutableList.of(1),
                Optional.empty(),
                filterFactory,
                ImmutableList.of(),
                false,
                Optional.of(storage),
                true,
                Optional.empty());
        List<Page> buildPages = spillCase(INNER, 1, 0).build().getFirst();
        var budget = spilling.task.getQueryContext().getDynamicQueryBudget().orElseThrow();
        var taskId = spilling.task.getTaskId();

        if (waitCase == BuildPeerWait.DURING_FINALIZER_RESERVE || waitCase == BuildPeerWait.DURING_FINALIZER_LEND || waitCase == BuildPeerWait.DURING_BUILD_LEND) {
            Page first = buildPages.getFirst();
            var stagingDone = new AtomicBoolean();
            var pauseOnReserve = new AtomicBoolean(waitCase == BuildPeerWait.DURING_FINALIZER_RESERVE);
            AggregatedMemoryContext taskMemory = pauseOnReserve.get()
                    ? pauseStagingReserve(spilling.task.aggregateUserMemoryContext(), stagingDone, pauseOnReserve, paused, resume)
                    : spilling.task.aggregateUserMemoryContext();
            try (var parallel = FairScheduler.newInstance(2)) {
                EndpointFactory<Sink> build = null;
                EndpointFactory<Source> finalizerSource = null;
                EndpointFactory<Sink> finalizerFactory = null;
                TestingExchangeDriver buildDriver;
                if (waitCase == BuildPeerWait.DURING_BUILD_LEND) {
                    build = join.buildFactory(1, ID);
                    var source = onePageSource(first);
                    buildDriver = TestingExchangeDriver.submit(parallel, spilling.builders.addDriverContext(), source, build, source::close);
                    join.localBuildReady().get(10, SECONDS);
                }
                else {
                    var staging = getOnlyElement(join.stagingFactories(ID, ImmutableList.of(new StagingProducer(1, ImmutableList.of(0, 1), OptionalInt.of(1))), taskMemory));
                    var source = new EndpointFactory<Source>(0, ID, "Partition", _ -> output -> {
                        output.emitPage(first);
                        stagingDone.set(true);
                    });
                    var producer = TestingExchangeDriver.submit(parallel, spilling.builders.addDriverContext(), source, staging, () -> {
                        source.close();
                        staging.close();
                    });
                    finalizerSource = join.finalizerSourceFactory(0, ID);
                    finalizerFactory = join.finalizerFactory(1, ID);
                    var closeSource = finalizerSource;
                    buildDriver = TestingExchangeDriver.submit(parallel, spilling.builders.addDriverContext(), finalizerSource, finalizerFactory, closeSource::close);
                    producer.awaitSuccess();
                }

                TestingExchangeDriver probeDriver = null;
                var probeRows = new AtomicLong();
                if (waitCase == BuildPeerWait.DURING_FINALIZER_LEND || waitCase == BuildPeerWait.DURING_BUILD_LEND) {
                    if (waitCase == BuildPeerWait.DURING_FINALIZER_LEND) {
                        join.localBuildReady().get(10, SECONDS);
                    }
                    var probeFactory = join.probeFactory(1, ID, INNER, ImmutableList.of(BIGINT, BIGINT), ImmutableList.of(0), ImmutableList.of(), ImmutableList.of(1));
                    var probeSource = onePageSource(first.getRegion(0, 4));
                    var probeSink = new EndpointFactory<Sink>(2, ID, "Sink", _ -> batch -> {
                        probeRows.addAndGet(batch.positionCount());
                        return true;
                    });
                    probeDriver = TestingExchangeDriver.submit(parallel, spilling.readers.addDriverContext(), probeSource, ImmutableList.of(probeFactory), probeSink, () -> {
                        probeSource.close();
                        probeSink.close();
                    });
                }

                paused.get(10, SECONDS);
                long peerBytes = budget.hardCapBytes() - DataSize.of(16, KILOBYTE).toBytes();
                ListenableFuture<Void> peer;
                try {
                    peer = budget.reserveOrWait(taskId, "peer", peerBytes);
                    assertThat(peer).isNotDone();
                }
                finally {
                    resume.set(null);
                }
                peer.get(10, SECONDS);
                budget.free(taskId, "peer", peerBytes);
                if (probeDriver == null) {
                    // Wait until the finalizer is parked in lendWhenAsked() so noMoreProbes()
                    // sets stopBuild before waking it; otherwise a concurrent whenAnyComplete()
                    // can observe probes.getFreeFuture() before stopBuild and exit cleanly.
                    buildDriver.assertBlocked(OPERATOR);
                }
                join.noMoreProbes();

                if (probeDriver != null) {
                    buildDriver.awaitSuccess();
                    probeDriver.awaitSuccess();
                    Map<String, Metric<?>> probeMetrics = probeDriver.driver().getOperatorStats().stream()
                            .filter(operator -> operator.getOperatorType().equals(HashJoinOperator.class.getSimpleName()))
                            .findFirst()
                            .orElseThrow()
                            .getMetrics()
                            .getMetrics();
                    assertThat(count(probeMetrics, "Spill reclaims")).isPositive();
                    assertThat(probeRows.get()).isGreaterThanOrEqualTo(4);
                }
                else {
                    assertThatThrownBy(() -> buildDriver.done().get(10, SECONDS)).hasCauseInstanceOf(DownstreamFinishedException.class);
                    Map<String, Metric<?>> buildMetrics = output(buildDriver).toOperatorStats().getMetrics().getMetrics();
                    assertThat(count(buildMetrics, "Spill reclaims")).isPositive();
                }
                assertThat(budget.hasOutstandingReclaim()).isFalse();
                if (build != null) {
                    build.close();
                }
                if (finalizerFactory != null) {
                    finalizerFactory.close();
                }
            }
            spilling.assertReleased();
            return;
        }

        var build = join.buildFactory(1, ID);
        if (waitCase == BuildPeerWait.DURING_LAZY_LOAD) {
            Page first = buildPages.getFirst();
            EndpointFactory<Source> lazySource = new EndpointFactory<>(0, ID, "Partition", context -> output -> {
                if (output.emitPage(first)) {
                    // Lazy column load waiting on query memory must find the resident builder idle and spillable
                    output.emit(Batch.source(1, 2, _ -> false, channel -> {
                        if (channel == 0) {
                            var loadMemory = context.newLocalMemoryContext("lazyLoad");
                            try {
                                long loadBytes = budget.hardCapBytes() - budget.usedBytes() + DataSize.of(1, KILOBYTE).toBytes();
                                context.await(loadMemory.setBytes(loadBytes), MEMORY);
                            }
                            finally {
                                loadMemory.close();
                            }
                        }
                        return new LongArrayBlock(1, Optional.empty(), new long[] {1});
                    }));
                }
            });
            var builder = TestingExchangeDriver.submit(scheduler, spilling.builders.addDriverContext(), lazySource, build, lazySource::close);
            builder.awaitSuccess();
            Map<String, Metric<?>> metrics = output(builder).toOperatorStats().getMetrics().getMetrics();
            assertThat(count(metrics, "Spill reclaims")).isPositive();
            assertThat(budget.hasOutstandingReclaim()).isFalse();
            build.close();
            join.noMoreProbes();
            spilling.assertReleased();
            return;
        }
        var ballast = spilling.task.aggregateUserMemoryContext().newLocalMemoryContext("ballast");
        EndpointFactory<Source> source;
        if (waitCase == BuildPeerWait.DURING_SPILL) {
            ballast.setBytes(spilling.task.getQueryContext().getMemoryPool().getFreeBytes() - SPILL_SLACK_BYTES);
            Iterator<Page> pages = buildPages.iterator();
            source = source(0, _ -> () -> pages.hasNext() ? pages.next() : null);
        }
        else {
            Page first = buildPages.getFirst();
            var pauseInAdd = new AtomicBoolean(true);
            source = new EndpointFactory<>(0, ID, "Partition", _ -> output -> {
                if (output.emitPage(first)) {
                    // Pause inside builder.addPage() after idleBuilder is taken, without growing the slab
                    ValueBlock delegate = new LongArrayBlock(1, Optional.empty(), new long[] {1});
                    ValueBlock pausing = newProxy(ValueBlock.class, (_, method, arguments) -> {
                        if (method.getName().equals("getUnderlyingValueBlock") && pauseInAdd.compareAndSet(true, false)) {
                            paused.set(null);
                            getFutureValue(resume);
                        }
                        return invokeUnwrapping(method, delegate, arguments);
                    });
                    output.emitFinal(Batch.stable(new Page(pausing, delegate)));
                }
            });
        }
        var builder = TestingExchangeDriver.submit(scheduler, spilling.builders.addDriverContext(), source, build, source::close);
        paused.get(10, SECONDS);
        if (waitCase == BuildPeerWait.DURING_SPILL) {
            builder.assertBlocked(MEMORY);
        }
        else {
            assertThat(spilling.taggedMemory().get("HashBuilderSink")).isPositive();
        }

        long peerBytes = budget.hardCapBytes() - budget.usedBytes() + DataSize.of(1, KILOBYTE).toBytes();
        ListenableFuture<Void> peer;
        try {
            peer = budget.reserveOrWait(taskId, "peer", peerBytes);
            assertThat(peer).isNotDone();
            if (waitCase == BuildPeerWait.DURING_STAGE_STOPPED) {
                join.noMoreProbes();
            }
        }
        finally {
            resume.set(null);
        }
        peer.get(10, SECONDS);
        budget.free(taskId, "peer", peerBytes);

        if (waitCase == BuildPeerWait.DURING_STAGE_STOPPED) {
            assertThatThrownBy(() -> builder.done().get(10, SECONDS)).hasCauseInstanceOf(DownstreamFinishedException.class);
        }
        else {
            builder.awaitSuccess();
        }
        Map<String, Metric<?>> metrics = output(builder).toOperatorStats().getMetrics().getMetrics();
        assertThat(output(builder).outputPositions()).isZero();
        if (waitCase == BuildPeerWait.DURING_STAGE) {
            assertThat(count(metrics, "Spill reclaims")).isPositive();
        }
        else if (waitCase == BuildPeerWait.DURING_STAGE_STOPPED) {
            assertThat(count(metrics, "Spill runs written")).isZero();
        }
        assertThat(budget.hasOutstandingReclaim()).isFalse();
        build.close();
        if (waitCase != BuildPeerWait.DURING_STAGE_STOPPED) {
            join.noMoreProbes();
        }
        ballast.close();
        spilling.assertReleased();
    }

    private static EndpointFactory<Source> onePageSource(Page page)
    {
        return new EndpointFactory<>(0, ID, "Partition", _ -> output -> output.emitPage(page));
    }

    private static AggregatedMemoryContext pauseStagingReserve(
            AggregatedMemoryContext delegate,
            AtomicBoolean stagingDone,
            AtomicBoolean pauseOnReserve,
            SettableFuture<Void> paused,
            SettableFuture<Void> resume)
    {
        return newProxy(AggregatedMemoryContext.class, (_, method, arguments) -> {
            Object result = invokeUnwrapping(method, delegate, arguments);
            if (!method.getName().equals("newLocalMemoryContext") || !"HashBuildStagingSink".equals(arguments[0])) {
                return result;
            }
            LocalMemoryContext local = (LocalMemoryContext) result;
            return newProxy(LocalMemoryContext.class, (_, localMethod, localArgs) -> {
                Object localResult = invokeUnwrapping(localMethod, local, localArgs);
                if (localMethod.getName().equals("trySetBytes") && Boolean.TRUE.equals(localResult) &&
                        stagingDone.get() && pauseOnReserve.compareAndSet(true, false)) {
                    paused.set(null);
                    getFutureValue(resume);
                }
                return localResult;
            });
        });
    }

    private static Object invokeUnwrapping(Method method, Object target, Object[] arguments)
            throws Throwable
    {
        try {
            return method.invoke(target, arguments);
        }
        catch (InvocationTargetException e) {
            throw e.getCause();
        }
    }

    private enum StagingRace
    {
        // The query's budget halves while every producer waits mid-input, and stays low while they
        // stage the rest, so reclaims through any producer race self-spills of the same partitions
        // and top-ups after waits. The last producer keeps the staged rows reclaimable until the
        // finalizers start.
        SHRINK,
        // Other state fills the pool, so the producer spills its partition. While the run is
        // written, a peer reserving past the hard cap waits for it rather than failing.
        OVER_CAP,
        // The query's budget drops to zero, so the staged partitions spill and every producer waits
        // for memory: with one partition, with its rows' charge reserved ahead, and with several,
        // for its routing scratch. Canceling one abandons the build: it and its parked peers return
        // their reservations, and the finalizers end without short-circuit.
        CANCEL,
        // The finalizers start before the producers, so the query's budget asks them first. As the
        // budget halves while the producers wait mid-input, a finalizer spills staged partitions
        // while the producers stage the rest, mid-add or waiting for memory.
        FINALIZER_RECLAIM,
    }

    @ParameterizedTest
    @CsvSource({
            "1,  1,  0,  SHRINK",
            "4,  4,  0,  SHRINK",
            "32, 32, 0,  SHRINK",
            "32, 32, 80, SHRINK",
            "1,  1,  0,  OVER_CAP",
            "4,  1,  0,  CANCEL",
            "32, 32, 0,  CANCEL",
            "32, 32, 80, FINALIZER_RECLAIM",
    })
    void testStagedBuildRaces(int producers, int partitions, int payloadPad, StagingRace race)
            throws Exception
    {
        // Producers route pages of every partition's rows into the shared partition builders,
        // under memory pressure. A padded payload overflows each row into variable-width data,
        // which each producer plans in its own scratch. The join returns the rows of a
        // single-threaded build, the lent charges match the reservations, and nothing stays
        // charged or on disk.
        var session = Session.builder(TEST_SESSION).setSystemProperty(JOIN_SHORT_CIRCUIT_ENABLED, Boolean.toString(race != StagingRace.CANCEL)).build();
        var spilling = new SpillTask(SPILL_AT_BUDGET, DataSize.of(2, MEGABYTE), session);
        var inSpill = SettableFuture.<Void>create();
        var resume = SettableFuture.<Void>create();
        var storage = race == StagingRace.OVER_CAP ? parkFirstRun(spilling.storage, inSpill, resume) : spilling.storage;
        var join = hashJoin(STRATEGY_COMPILER, partitions, ImmutableList.of(BIGINT, payloadPad == 0 ? BIGINT : VARCHAR), ImmutableList.of(0), ImmutableList.of(1), Optional.empty(), Optional.empty(), false, Optional.of(storage));
        var staging = getOnlyElement(join.stagingFactories(ID, ImmutableList.of(new StagingProducer(1, ImmutableList.of(0, 1), OptionalInt.of(producers))), spilling.task.aggregateUserMemoryContext()));
        var budget = spilling.task.getQueryContext().getDynamicQueryBudget().orElseThrow();
        long budgetBytes = budget.budgetBytes();
        // One build in key order, so each page holds rows of every partition
        var spill = spillCase(INNER, 1, 20_000, payloadPad);
        List<Page> pages = spill.build().getFirst();
        try (var parallel = FairScheduler.newInstance(4)) {
            var finalizerSource = join.finalizerSourceFactory(0, ID);
            var finalizer = join.finalizerFactory(1, ID);
            var started = new AtomicInteger();
            List<TestingExchangeDriver> finalizers = new ArrayList<>();
            Runnable startFinalizers = () -> {
                for (int partition = 0; partition < partitions; partition++) {
                    finalizers.add(TestingExchangeDriver.submit(parallel, spilling.builders.addDriverContext(), finalizerSource, finalizer, () -> {
                        if (started.incrementAndGet() == partitions) {
                            finalizerSource.close();
                            finalizer.close();
                        }
                    }));
                }
            };
            if (race == StagingRace.FINALIZER_RECLAIM) {
                startFinalizers.run();
                for (TestingExchangeDriver driver : finalizers) {
                    driver.assertBlocked(OPERATOR);
                }
            }

            // Each producer waits for the rest of its input halfway through
            var rest = SettableFuture.<Void>create();
            var bound = new AtomicInteger();
            List<TestingExchangeDriver> stagers = new ArrayList<>();
            for (int producer = 0; producer < producers; producer++) {
                List<Page> input = new ArrayList<>();
                for (int page = producer; page < pages.size(); page += producers) {
                    input.add(pages.get(page));
                }
                Iterator<Page> remaining = input.iterator();
                var read = new AtomicInteger();
                var source = source(0, context -> () -> {
                    if (read.getAndIncrement() == input.size() / 2) {
                        context.await(rest, SOURCE);
                    }
                    return remaining.hasNext() ? remaining.next() : null;
                });
                stagers.add(TestingExchangeDriver.submit(parallel, spilling.builders.addDriverContext(), source, staging, () -> {
                    source.close();
                    if (bound.incrementAndGet() == producers) {
                        staging.close();
                    }
                }));
            }
            for (TestingExchangeDriver stager : stagers) {
                stager.assertBlocked(SOURCE);
            }
            // Any staging driver can spill the staged rows, but the budget counts them once. Each share rounds up.
            assertThat(budget.reclaimableBytes()).isBetween(1L, budget.usedBytes() + producers);

            var ballast = spilling.task.aggregateUserMemoryContext().newLocalMemoryContext("ballast");
            switch (race) {
                case SHRINK -> {
                    // No finalizer has started, so the producers spill the staged partitions
                    long used = budget.usedBytes();
                    budget.setBudget(used / 2, ROUTINE);
                    assertEventually(new Duration(10, SECONDS), () -> {
                        assertThat(listFiles(spillPath)).isNotEmpty();
                        assertThat(budget.usedBytes()).isLessThanOrEqualTo(used / 2);
                    });
                }
                case OVER_CAP -> ballast.setBytes(spilling.task.getQueryContext().getMemoryPool().getFreeBytes() - SPILL_SLACK_BYTES);
                case CANCEL -> {
                    budget.setBudget(0, EVACUATION);
                    // A detached partition is no longer reclaimable, but its run is written only by the end of its spill
                    assertEventually(new Duration(10, SECONDS), () -> {
                        assertThat(budget.reclaimableBytes()).isZero();
                        assertThat(budget.hasOutstandingReclaim()).isFalse();
                    });
                }
                case FINALIZER_RECLAIM -> budget.setBudget(budget.usedBytes() / 2, ROUTINE);
            }

            if (race == StagingRace.OVER_CAP || race == StagingRace.CANCEL) {
                startFinalizers.run();
            }
            int filesBefore = listFiles(spillPath).size();
            rest.set(null);

            switch (race) {
                case SHRINK -> {
                    assertEventually(new Duration(10, SECONDS), () -> assertThat(stagers).filteredOn(stager -> stager.done().isDone()).hasSize(producers - 1));
                    getOnlyElement(stagers.stream().filter(stager -> !stager.done().isDone()).toList()).assertBlocked(OPERATOR);
                    // The last producer keeps the staged rows reclaimable, unless the halved budget has
                    // already spilled every staged partition, which stops counting once its rows detach
                    if (budget.reclaimableBytes() == 0) {
                        assertEventually(new Duration(10, SECONDS), () -> assertThat(budget.hasOutstandingReclaim()).isFalse());
                        assertThat(listFiles(spillPath)).hasSizeGreaterThan(filesBefore);
                    }
                    budget.setBudget(0, EVACUATION);
                    assertEventually(new Duration(10, SECONDS), () -> assertThat(budget.reclaimableBytes()).isZero());
                    startFinalizers.run();
                }
                case OVER_CAP -> {
                    inSpill.get(10, SECONDS);
                    var taskId = spilling.task.getTaskId();
                    long peerBytes = budget.hardCapBytes() - budget.usedBytes() + DataSize.of(1, KILOBYTE).toBytes();
                    var peer = budget.reserveOrWait(taskId, "peer", peerBytes);
                    assertThat(peer).isNotDone();
                    resume.set(null);
                    peer.get(10, SECONDS);
                    budget.free(taskId, "peer", peerBytes);
                    ballast.close();
                }
                case CANCEL -> {
                    // A producer refused with an empty builder writes no run
                    int runs = listFiles(spillPath).size();
                    for (TestingExchangeDriver stager : stagers) {
                        stager.assertBlocked(MEMORY);
                    }
                    assertThat(listFiles(spillPath)).hasSize(runs);
                    stagers.getFirst().cancel();
                    assertThat(join.localBuildReady().isCancelled()).isTrue();
                    // The peers read the rest of their input, discarded, once the budget allows
                    budget.setBudget(budgetBytes, ROUTINE);
                    for (TestingExchangeDriver driver : Iterables.concat(stagers.subList(1, producers), finalizers)) {
                        driver.awaitSuccess();
                    }
                    join.noMoreProbes();
                    spilling.assertReleased();
                    return;
                }
                case FINALIZER_RECLAIM -> {}
            }
            budget.setBudget(budgetBytes, ROUTINE);

            var probe = join.probeFactory(1, ID, INNER, ImmutableList.of(BIGINT, BIGINT), ImmutableList.of(0), ImmutableList.of(), ImmutableList.of(1));
            List<OuterRow> rows = Collections.synchronizedList(new ArrayList<>());
            var probesBound = new AtomicInteger();
            List<TestingExchangeDriver> readers = new ArrayList<>();
            for (List<Page> probePages : spill.probe()) {
                var input = values(probePages.toArray(Page[]::new));
                var output = new EndpointFactory<>(2, ID, "Result", collectOuterRows(rows, payloadPad));
                readers.add(TestingExchangeDriver.submit(parallel, spilling.readers.addDriverContext(), input, ImmutableList.of(probe), output, () -> {
                    input.close();
                    output.close();
                    if (probesBound.incrementAndGet() == spill.probe().size()) {
                        join.noMoreProbes();
                    }
                }));
            }
            for (TestingExchangeDriver driver : Iterables.concat(stagers, finalizers, readers)) {
                driver.awaitSuccess();
            }
            assertEqualsIgnoreOrder(rows, spill.expected());
            assertThat(budget.hasOutstandingReclaim()).isFalse();
            if (race == StagingRace.FINALIZER_RECLAIM) {
                Map<String, Metric<?>> finalizerMetrics = finalizers.stream()
                        .map(driver -> output(driver).toOperatorStats().getMetrics())
                        .reduce(Metrics.EMPTY, Metrics::mergeWith)
                        .getMetrics();
                assertThat(count(finalizerMetrics, "Spill reclaims")).isPositive();
            }
        }
        spilling.assertReleased();
    }

    @ParameterizedTest
    @EnumSource(SpillFailure.class)
    void testProbeSpillFailureReleasesEverything(SpillFailure failure)
            throws Exception
    {
        // The storage fails one call as the probes write their diverted rows, replay them, or delete their runs
        var spilling = new SpillTask(SPILL_AT_BUDGET);
        var spill = spillCase(INNER, 4, 20_000);
        var failing = new FailingSpillStorage(spilling.storage, failure);
        var join = hashJoin(STRATEGY_COMPILER, 4, ImmutableList.of(BIGINT, BIGINT), ImmutableList.of(0), ImmutableList.of(1), Optional.empty(), Optional.empty(), false, Optional.of(failing));
        var probe = join.probeFactory(1, ID, INNER, ImmutableList.of(BIGINT, BIGINT), ImmutableList.of(0), ImmutableList.of(), ImmutableList.of(1));
        buildSpilling(spilling, join, spill.build(), SpillTrigger.FULL_POOL);
        failing.arm();

        var started = new AtomicInteger();
        List<TestingExchangeDriver> probes = new ArrayList<>();
        for (List<Page> pages : spill.probe()) {
            var input = values(pages.toArray(Page[]::new));
            var output = new EndpointFactory<>(2, ID, "Result", collectOuterRows(new ArrayList<>()));
            probes.add(TestingExchangeDriver.submit(scheduler, spilling.readers.addDriverContext(), input, ImmutableList.of(probe), output, () -> {
                input.close();
                output.close();
                if (started.incrementAndGet() == spill.probe().size()) {
                    join.noMoreProbes();
                }
            }));
        }
        assertOneFailedWith(probes, failing.failure());
        assertThat(spilling.task.getQueryContext().getDynamicQueryBudget().orElseThrow().hasOutstandingReclaim()).isFalse();
        spilling.assertReleased();
    }

    @ParameterizedTest
    @EnumSource(value = SpillFailure.class, names = {"CREATE", "APPEND", "SEAL"})
    void testStagedBuildSpillFailureReleasesEverything(SpillFailure failure)
            throws Exception
    {
        // The storage fails one call as a producer refused memory writes its staged rows
        var spilling = new SpillTask(SPILL_AT_BUDGET);
        var failing = new FailingSpillStorage(spilling.storage, failure);
        failing.arm();
        var join = hashJoin(STRATEGY_COMPILER, 1, ImmutableList.of(BIGINT, BIGINT), ImmutableList.of(0), ImmutableList.of(1), Optional.empty(), Optional.empty(), false, Optional.of(failing));
        var staging = getOnlyElement(join.stagingFactories(ID, ImmutableList.of(new StagingProducer(1, ImmutableList.of(0, 1), OptionalInt.of(1))), spilling.task.aggregateUserMemoryContext()));
        var ballast = spilling.task.aggregateUserMemoryContext().newLocalMemoryContext("ballast");
        ballast.setBytes(spilling.task.getQueryContext().getMemoryPool().getFreeBytes() - SPILL_SLACK_BYTES);
        Iterator<Page> pages = spillCase(INNER, 1, 0).build().getFirst().iterator();
        var source = source(0, _ -> () -> pages.hasNext() ? pages.next() : null);
        var producer = TestingExchangeDriver.submit(scheduler, spilling.builders.addDriverContext(), source, staging, () -> {
            source.close();
            staging.close();
        });
        producer.assertFailedWith(failing.failure());
        ballast.close();
        join.noMoreProbes();
        assertThat(spilling.task.getQueryContext().getDynamicQueryBudget().orElseThrow().hasOutstandingReclaim()).isFalse();
        spilling.assertReleased();
    }

    // The failing driver keeps its failure, and its peers end one way or the other
    private static void assertOneFailedWith(List<TestingExchangeDriver> drivers, Throwable expected)
            throws Exception
    {
        List<Throwable> failures = new ArrayList<>();
        for (TestingExchangeDriver driver : drivers) {
            try {
                driver.done().get(10, SECONDS);
            }
            catch (ExecutionException e) {
                failures.add(e.getCause());
            }
        }
        assertThat(failures).contains(expected);
    }

    // Spill storage that parks the first run write until resumed
    private static SpillStorage parkFirstRun(SpillStorage storage, SettableFuture<Void> inSpill, ListenableFuture<Void> resume)
    {
        return new ForwardingSpillStorage(storage)
        {
            @Override
            public SpillRunWriter createRun(List<Type> types, long bufferBytes, SpillRunHints hints, ExecutionContext context)
            {
                if (inSpill.set(null)) {
                    context.awaitSpillIo(resume);
                }
                return super.createRun(types, bufferBytes, hints, context);
            }

            @Override
            public void deleteTaskRuns(TaskId taskId)
            {
                storage.deleteTaskRuns(taskId);
            }
        };
    }

    private enum BuiltPartitionEnd
    {
        // A peer past the hard cap spills the partition before any probe row arrives
        RECLAIMED,
        // The probes take the lookup first
        LOOKED_UP,
        // No probe reads a row, so none takes the lookup
        NO_PROBE_ROWS,
    }

    @ParameterizedTest
    @CsvSource({
            "RECLAIMED,     INNER",
            "LOOKED_UP,     INNER",
            "LOOKED_UP,     PROBE_OUTER",
            "LOOKED_UP,     LOOKUP_OUTER",
            "LOOKED_UP,     FULL_OUTER",
            "NO_PROBE_ROWS, INNER",
    })
    void testBuiltPartitionReclaimableBeforeAndAfterLookup(BuiltPartitionEnd end, JoinType joinType)
            throws Exception
    {
        // A resident build partition can spill before a probe takes the lookup, and INNER/LEFT
        // partitions remain evictable mid-probe under hard-cap pressure (q21 shape). RIGHT and FULL joins
        // stay pinned after lookup until matched-row persistence lands.
        var spilling = new SpillTask(SPILL_AT_BUDGET);
        var spill = spillCase(joinType, 1, end == BuiltPartitionEnd.NO_PROBE_ROWS ? 0 : 20_000);
        var join = hashJoin(STRATEGY_COMPILER, 1, ImmutableList.of(BIGINT, BIGINT), ImmutableList.of(0), ImmutableList.of(1), Optional.empty(), Optional.empty(), isOuterBuild(joinType), Optional.of(spilling.storage));
        var probe = join.probeFactory(1, ID, joinType, ImmutableList.of(BIGINT, BIGINT), ImmutableList.of(0), ImmutableList.of(), ImmutableList.of(1));
        var build = join.buildFactory(1, ID);
        Iterator<Page> pages = spill.build().getFirst().iterator();
        var source = source(0, _ -> () -> pages.hasNext() ? pages.next() : null);
        var builder = TestingExchangeDriver.submit(scheduler, spilling.builders.addDriverContext(), source, build, source::close);
        join.localBuildReady().get(10, SECONDS);
        build.close();
        assertThat(spilling.taggedMemory().get("HashBuilderSink")).isPositive();

        var budget = spilling.task.getQueryContext().getDynamicQueryBudget().orElseThrow();
        var taskId = spilling.task.getTaskId();
        if (end == BuiltPartitionEnd.RECLAIMED) {
            long peerBytes = budget.hardCapBytes() - budget.usedBytes() + DataSize.of(1, KILOBYTE).toBytes();
            budget.reserveOrWait(taskId, "peer", peerBytes).get(10, SECONDS);
            budget.free(taskId, "peer", peerBytes);
        }
        List<OuterRow> outerRows = new ArrayList<>();
        TestingExchangeDriver outerDriver = null;
        if (isOuterBuild(joinType)) {
            var outer = join.outerFactory(2, ID, ImmutableList.of(BIGINT));
            var outerOutput = new EndpointFactory<>(3, ID, "Result", collectOuterRows(outerRows));
            outerDriver = TestingExchangeDriver.submit(scheduler, spilling.readers.addDriverContext(), outer, outerOutput, () -> {
                outer.close();
                outerOutput.close();
            });
        }
        // Each probe holds on its first output until credit is granted (with zero compute-step pins held)
        var credit = SettableFuture.<Void>create();
        List<List<OuterRow>> probeOutputs = new ArrayList<>();
        var started = new AtomicInteger();
        List<TestingExchangeDriver> probes = new ArrayList<>();
        for (List<Page> probePages : spill.probe()) {
            var input = values(probePages.toArray(Page[]::new));
            List<OuterRow> probeRows = new ArrayList<>();
            probeOutputs.add(probeRows);
            var collect = collectOuterRows(probeRows);
            var output = new EndpointFactory<Sink>(2, ID, "Result", context -> {
                Sink sink = collect.apply(context);
                return batch -> {
                    context.await(credit, OUTPUT);
                    return sink.emit(batch);
                };
            });
            probes.add(TestingExchangeDriver.submit(scheduler, spilling.readers.addDriverContext(), input, ImmutableList.of(probe), output, () -> {
                input.close();
                output.close();
                if (started.incrementAndGet() == spill.probe().size()) {
                    join.noMoreProbes();
                }
            }));
        }
        if (end == BuiltPartitionEnd.LOOKED_UP) {
            for (TestingExchangeDriver driver : probes) {
                driver.assertBlocked(OUTPUT);
            }
            // Either probe can evict the lent partition, but the budget counts it once
            assertThat(budget.reclaimableBytes()).isLessThanOrEqualTo(budget.usedBytes() + probes.size());
            long peerBytes = budget.hardCapBytes() - budget.usedBytes() + DataSize.of(1, KILOBYTE).toBytes();
            if (isOuterBuild(joinType)) {
                assertThatThrownBy(() -> budget.reserveOrWait(taskId, "peer", peerBytes))
                        .satisfies(failure -> assertThatTrinoException(failure).hasErrorCode(EXCEEDED_LOCAL_MEMORY_LIMIT));
            }
            else {
                budget.reserveOrWait(taskId, "peer", peerBytes).get(10, SECONDS);
                assertThat(spilling.taggedMemory()).doesNotContainKey("HashBuilderSink");
                budget.free(taskId, "peer", peerBytes);
            }
        }
        credit.set(null);
        for (TestingExchangeDriver driver : probes) {
            driver.awaitSuccess();
        }
        if (outerDriver != null) {
            outerDriver.awaitSuccess();
        }
        if (end == BuiltPartitionEnd.NO_PROBE_ROWS) {
            // The last probe to close stops the build driver, which frees the partition
            assertThatThrownBy(() -> builder.done().get(10, SECONDS)).hasCauseInstanceOf(DownstreamFinishedException.class);
        }
        else {
            builder.awaitSuccess();
        }
        List<OuterRow> rows = new ArrayList<>(outerRows);
        probeOutputs.forEach(rows::addAll);
        assertEqualsIgnoreOrder(rows, spill.expected());
        Map<String, Metric<?>> buildMetrics = output(builder).toOperatorStats().getMetrics().getMetrics();
        assertThat(count(buildMetrics, "Spill reclaims")).isEqualTo(end == BuiltPartitionEnd.RECLAIMED ? 1 : 0);
        if (end == BuiltPartitionEnd.LOOKED_UP && !isOuterBuild(joinType)) {
            Map<String, Metric<?>> probeMetrics = probes.stream()
                    .flatMap(driver -> driver.driver().getOperatorStats().stream())
                    .filter(operator -> operator.getOperatorType().equals(HashJoinOperator.class.getSimpleName()))
                    .map(OperatorStats::getMetrics)
                    .reduce(Metrics.EMPTY, Metrics::mergeWith)
                    .getMetrics();
            assertThat(count(probeMetrics, "Spill runs written")).isEqualTo(3);
            assertThat(count(probeMetrics, "Spill reclaims")).isEqualTo(1);
        }
        spilling.assertReleased();
    }

    @ParameterizedTest
    @CsvSource({
            "INNER,       false, false",
            "PROBE_OUTER, false, false",
            "INNER,       true,  false",
            "PROBE_OUTER, true,  false",
            "INNER,       false, true",
            "PROBE_OUTER, false, true",
    })
    void testMidChainEvictionAcrossOutputWait(JoinType joinType, boolean filtered, boolean overflow)
            throws Exception
    {
        // Deterministic mid-chain eviction across an output.emit() wait: a hot key fans out across
        // multiple output pages so the cursor pauses mid-chain on OUTPUT with zero pins held.
        // Eviction completes inline during the OUTPUT wait, the cursor resumes by saving the
        // mid-chain row id and diverting later rows, and replay produces zero duplicates or drops.
        var spilling = new SpillTask(SPILL_AT_BUDGET);
        int hotDuplicates = 2_500;
        int warmDuplicates = 10;
        List<Long> buildKeys = new ArrayList<>(hotDuplicates + warmDuplicates);
        List<Long> buildPayloads = new ArrayList<>(hotDuplicates + warmDuplicates);
        for (int i = 0; i < hotDuplicates; i++) {
            buildKeys.add(1L);
            buildPayloads.add((long) i);
        }
        for (int i = 0; i < warmDuplicates; i++) {
            buildKeys.add(2L);
            buildPayloads.add(10_000L + i);
        }
        Optional<JoinFilterFunctionFactory> filter = filtered
                ? Optional.of((_, _, pages) -> (leftPosition, rightPosition, rightPage) ->
                BIGINT.getLong(pages.getFirst().getBlock(1), leftPosition) >= BIGINT.getLong(rightPage.getBlock(0), rightPosition))
                : Optional.empty();
        var join = hashJoin(
                STRATEGY_COMPILER,
                1,
                ImmutableList.of(BIGINT, overflow ? VARCHAR : BIGINT),
                ImmutableList.of(0),
                ImmutableList.of(1),
                Optional.empty(),
                filter,
                filtered ? ImmutableList.of(1) : ImmutableList.of(),
                false,
                Optional.of(spilling.storage));
        var probe = join.probeFactory(
                1,
                ID,
                joinType,
                ImmutableList.of(BIGINT, BIGINT, BIGINT),
                ImmutableList.of(0),
                filtered ? ImmutableList.of(2) : ImmutableList.of(),
                ImmutableList.of(1));

        // Build finishes completely in memory (zero build spills)
        var build = join.buildFactory(1, ID);
        Page[] buildPages;
        if (overflow) {
            String widePrefix = "v".repeat(WIDE_VAR_THRESHOLD + 8) + "-";
            List<Page> overflowPages = new ArrayList<>();
            for (int start = 0; start < buildKeys.size(); start += 1024) {
                int end = Math.min(start + 1024, buildKeys.size());
                List<String> payloads = buildPayloads.subList(start, end).stream()
                        .map(value -> widePrefix + value)
                        .toList();
                overflowPages.add(new Page(createLongsBlock(buildKeys.subList(start, end)), createStringsBlock(payloads)));
            }
            buildPages = overflowPages.toArray(Page[]::new);
        }
        else {
            buildPages = pages(buildKeys, buildPayloads, 1024).toArray(Page[]::new);
        }
        var buildSource = values(buildPages);
        var builder = TestingExchangeDriver.submit(scheduler, spilling.builders.addDriverContext(), buildSource, build, () -> {
            buildSource.close();
            build.close();
        });
        join.localBuildReady().get(10, SECONDS);

        // Batch 1: hot key (pauses mid-chain on page 1), filter-partial hot key, filter-all-reject hot key,
        // warm key (diverted unprocessed), unmatched key, and NULL key. Batch 2 arrives post-eviction.
        Page batch1 = new Page(
                createLongsBlock(1L, 1L, 1L, 2L, 999L, null),
                createLongsBlock(10L, 11L, 12L, 13L, 14L, 15L),
                createLongsBlock(0L, 1_500L, 9_999L, 10_005L, 0L, 0L));
        Page batch2 = new Page(
                createLongsBlock(1L, 2L, 888L),
                createLongsBlock(20L, 21L, 22L),
                createLongsBlock(2_495L, 0L, 0L));

        var firstOutputBlocked = new CountDownLatch(1);
        var outputCredit = SettableFuture.<Void>create();
        List<OuterRow> actual = new ArrayList<>();
        var input = values(batch1, batch2);
        Function<ExecutionContext, Sink> collect = overflow
                ? _ -> batch -> {
            for (int i = 0; i < batch.positionCount(); i++) {
                String value = (String) VARCHAR.getObjectValue(batch.block(1), i);
                Long decoded = value == null ? null : Long.parseLong(value.substring(value.lastIndexOf('-') + 1));
                actual.add(new OuterRow(BIGINT.getLong(batch.block(0), i), decoded));
            }
            return true;
        }
                : collectOuterRows(actual);
        var firstPage = new AtomicBoolean(true);
        var output = new EndpointFactory<Sink>(2, ID, "Result", context -> {
            Sink sink = collect.apply(context);
            return batch -> {
                if (firstPage.getAndSet(false)) {
                    firstOutputBlocked.countDown();
                    context.await(outputCredit, OUTPUT);
                }
                return sink.emit(batch);
            };
        });
        var probeDriver = TestingExchangeDriver.submit(scheduler, spilling.readers.addDriverContext(), input, ImmutableList.of(probe), output, () -> {
            input.close();
            output.close();
            join.noMoreProbes();
        });

        assertThat(firstOutputBlocked.await(10, SECONDS)).isTrue();
        if (overflow && !filtered) {
            assertThat(join.capturesPackedPointers()).isTrue();
        }
        probeDriver.assertBlocked(OUTPUT);
        assertThat(spilling.taggedMemory().get("HashBuilderSink")).isPositive();

        // Evict while probeDriver is parked mid-chain on output.emit(): must complete inline
        var budget = spilling.task.getQueryContext().getDynamicQueryBudget().orElseThrow();
        long budgetBytes = budget.budgetBytes();
        budget.setBudget(0, EVACUATION);
        assertEventually(new Duration(10, SECONDS), () -> {
            assertThat(spilling.taggedMemory()).doesNotContainKey("HashBuilderSink");
            assertThat(listFiles(spillPath)).hasSize(1);
        });
        budget.setBudget(budgetBytes, ROUTINE);

        outputCredit.set(null);
        probeDriver.awaitSuccess();
        builder.awaitSuccess();

        List<OuterRow> expected = new ArrayList<>();
        for (Page page : List.of(batch1, batch2)) {
            for (int row = 0; row < page.getPositionCount(); row++) {
                long probeId = BIGINT.getLong(page.getBlock(1), row);
                long threshold = BIGINT.getLong(page.getBlock(2), row);
                boolean matched = false;
                if (!page.getBlock(0).isNull(row)) {
                    long key = BIGINT.getLong(page.getBlock(0), row);
                    for (int i = 0; i < buildKeys.size(); i++) {
                        if (buildKeys.get(i) == key && (!filtered || buildPayloads.get(i) >= threshold)) {
                            expected.add(new OuterRow(probeId, buildPayloads.get(i)));
                            matched = true;
                        }
                    }
                }
                if (!matched && joinType == PROBE_OUTER) {
                    expected.add(new OuterRow(probeId, null));
                }
            }
        }
        assertEqualsIgnoreOrder(actual, expected);
        assertThat(count(output(builder).toOperatorStats().getMetrics().getMetrics(), "Spill runs written")).isZero();
        spilling.assertReleased();
    }

    @ParameterizedTest
    @ValueSource(strings = {"NO_SPILL", "PRE_PROBE_SPILL", "MID_PROBE_PRESSURE"})
    void testNondeterministicFilterEvaluatesOncePerVisitedPair(String mode)
            throws Exception
    {
        // A nondeterministic join filter must evaluate once per visited key-matching pair,
        // without mid-probe eviction discarding and replaying a filtered micro-batch, while
        // still allowing pre-probe build spill.
        var spilling = new SpillTask(SPILL_AT_BUDGET);
        int hotDuplicates = 4_000;
        List<Long> buildKeys = Collections.nCopies(hotDuplicates, 1L);
        List<Long> buildPayloads = LongStream.range(0, hotDuplicates).boxed().toList();
        var evaluations = new AtomicInteger();
        Optional<JoinFilterFunctionFactory> filter = Optional.of((_, _, pages) -> (leftPosition, rightPosition, rightPage) -> {
            evaluations.incrementAndGet();
            return BIGINT.getLong(pages.getFirst().getBlock(1), leftPosition) >= BIGINT.getLong(rightPage.getBlock(0), rightPosition);
        });
        var join = hashJoin(
                STRATEGY_COMPILER,
                1,
                ImmutableList.of(BIGINT, BIGINT),
                ImmutableList.of(0),
                ImmutableList.of(1),
                Optional.empty(),
                filter,
                ImmutableList.of(1),
                false,
                mode.equals("NO_SPILL") ? Optional.empty() : Optional.of(spilling.storage),
                false);
        assertThat(join.canEvictMidProbe()).isFalse();
        var probe = join.probeFactory(1, ID, PROBE_OUTER, ImmutableList.of(BIGINT, BIGINT, BIGINT), ImmutableList.of(0), ImmutableList.of(2), ImmutableList.of(1));

        Page batch1 = new Page(createLongsBlock(1L, 1L, 999L, null), createLongsBlock(10L, 11L, 12L, 13L), createLongsBlock(0L, 2_500L, 0L, 0L));
        Page batch2 = new Page(createLongsBlock(1L), createLongsBlock(20L), createLongsBlock(3_995L));
        List<Page> buildPages = pages(buildKeys, buildPayloads, 1024);

        var firstOutputBlocked = new CountDownLatch(1);
        var outputCredit = SettableFuture.<Void>create();
        List<OuterRow> actual = new ArrayList<>();
        var input = values(batch1, batch2);
        var collect = collectOuterRows(actual);
        var firstPage = new AtomicBoolean(true);
        var output = new EndpointFactory<Sink>(2, ID, "Result", context -> {
            Sink sink = collect.apply(context);
            return batch -> {
                if (mode.equals("MID_PROBE_PRESSURE") && firstPage.getAndSet(false)) {
                    firstOutputBlocked.countDown();
                    context.await(outputCredit, OUTPUT);
                }
                return sink.emit(batch);
            };
        });
        var probeDriver = TestingExchangeDriver.submit(scheduler, spilling.readers.addDriverContext(), input, ImmutableList.of(probe), output, () -> {
            input.close();
            output.close();
            join.noMoreProbes();
        });

        List<V2OperatorStats> builds;
        if (mode.equals("PRE_PROBE_SPILL")) {
            builds = buildSpilling(spilling, join, ImmutableList.of(buildPages), SpillTrigger.EVACUATE);
        }
        else {
            var build = join.buildFactory(1, ID);
            var buildSource = values(buildPages.toArray(Page[]::new));
            var builder = TestingExchangeDriver.submit(scheduler, spilling.builders.addDriverContext(), buildSource, build, () -> {
                buildSource.close();
                build.close();
            });
            join.localBuildReady().get(10, SECONDS);
            if (mode.equals("MID_PROBE_PRESSURE")) {
                assertThat(firstOutputBlocked.await(10, SECONDS)).isTrue();
                probeDriver.assertBlocked(OUTPUT);
                var budget = spilling.task.getQueryContext().getDynamicQueryBudget().orElseThrow();
                long budgetBytes = budget.budgetBytes();
                budget.setBudget(0, EVACUATION);
                assertThat(join.reclaimableResidentBytes()).isZero();
                assertThat(spilling.taggedMemory().get("HashBuilderSink")).isPositive();
                assertThat(listFiles(spillPath)).isEmpty();
                budget.setBudget(budgetBytes, ROUTINE);
                outputCredit.set(null);
            }
            builder.awaitSuccess();
            builds = ImmutableList.of(output(builder));
        }
        probeDriver.awaitSuccess();

        List<OuterRow> expected = new ArrayList<>();
        LongStream.range(0, hotDuplicates).forEach(v -> expected.add(new OuterRow(10L, v)));
        LongStream.range(2_500, hotDuplicates).forEach(v -> expected.add(new OuterRow(11L, v)));
        expected.add(new OuterRow(12L, null));
        expected.add(new OuterRow(13L, null));
        LongStream.range(3_995, hotDuplicates).forEach(v -> expected.add(new OuterRow(20L, v)));
        assertEqualsIgnoreOrder(actual, expected);
        assertThat(evaluations.get()).isEqualTo(3 * hotDuplicates);
        long spillRuns = count(getOnlyElement(builds).toOperatorStats().getMetrics().getMetrics(), "Spill runs written");
        assertThat(spillRuns > 0).isEqualTo(mode.equals("PRE_PROBE_SPILL"));
        if (!mode.equals("PRE_PROBE_SPILL")) {
            assertThat(listFiles(spillPath)).isEmpty();
        }
        spilling.assertReleased();
    }

    @ParameterizedTest
    @EnumSource(value = JoinType.class, names = {"INNER", "PROBE_OUTER"})
    void testMidStepReclaimWhilePinnedAndRacingProbes(JoinType joinType)
            throws Exception
    {
        // Probe B pauses inside a compute step (holding a pin on partition 0) while a peer reserves
        // past the hard cap. Idle Probe A marks partition 0 EVICTING with beginSpill() open and
        // returns 0 without waiting or causing false OOM. Once Probe B unpins, Phase 2 frees the
        // partition, unblocks the peer, and both racing probes divert and replay with exact parity.
        var spilling = new SpillTask(SPILL_AT_BUDGET);
        int buildRows = 8_000;
        List<Long> buildKeys = new ArrayList<>(buildRows);
        List<Long> buildPayloads = new ArrayList<>(buildRows);
        for (int i = 0; i < buildRows; i++) {
            buildKeys.add((long) i);
            buildPayloads.add(i * 10L);
        }
        var pinnedInStep = new CountDownLatch(1);
        var releaseStep = new CountDownLatch(1);
        var latchedOnce = new AtomicBoolean();
        JoinFilterFunctionFactory latchingFilter = (_, _, pages) -> (leftPosition, rightPosition, rightPage) -> {
            if (latchedOnce.compareAndSet(false, true)) {
                pinnedInStep.countDown();
                try {
                    assertThat(releaseStep.await(10, SECONDS)).isTrue();
                }
                catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    throw new RuntimeException(e);
                }
            }
            return BIGINT.getLong(pages.getFirst().getBlock(1), leftPosition) >= BIGINT.getLong(rightPage.getBlock(0), rightPosition);
        };
        var join = hashJoin(
                STRATEGY_COMPILER,
                1,
                ImmutableList.of(BIGINT, BIGINT),
                ImmutableList.of(0),
                ImmutableList.of(1),
                Optional.empty(),
                Optional.of(latchingFilter),
                ImmutableList.of(1),
                false,
                Optional.of(spilling.storage));
        var probe = join.probeFactory(
                1,
                ID,
                joinType,
                ImmutableList.of(BIGINT, BIGINT, BIGINT),
                ImmutableList.of(0),
                ImmutableList.of(2),
                ImmutableList.of(1));

        try (var concurrent = FairScheduler.newInstance(2)) {
            var build = join.buildFactory(1, ID);
            var buildSource = values(pages(buildKeys, buildPayloads, 1024).toArray(Page[]::new));
            var builder = TestingExchangeDriver.submit(concurrent, spilling.builders.addDriverContext(), buildSource, build, () -> {
                buildSource.close();
                build.close();
            });
            join.localBuildReady().get(10, SECONDS);

            // Probe A starts with 1 warm-up row to acquire the lookup, then parks on SOURCE
            var probeAGate = SettableFuture.<Void>create();
            Page probeAPage1 = new Page(createLongsBlock(99_999L), createLongsBlock(1L), createLongsBlock(0L));
            Page probeAPage2 = new Page(createLongsBlock(10L, 20L, 88_888L, null), createLongsBlock(2L, 3L, 4L, 5L), createLongsBlock(0L, 999_999L, 0L, 0L));
            var probeAIndex = new AtomicInteger();
            var probeAInput = new EndpointFactory<Source>(0, ID, "ProbeA", context -> TestingBatches.pageSource(context, () -> switch (probeAIndex.getAndIncrement()) {
                case 0 -> probeAPage1;
                case 1 -> {
                    context.await(probeAGate, SOURCE);
                    yield probeAPage2;
                }
                default -> null;
            }));
            List<OuterRow> probeARows = new ArrayList<>();
            var probeAOutput = new EndpointFactory<>(2, ID, "ResultA", collectOuterRows(probeARows));
            var started = new AtomicInteger();
            var probeA = TestingExchangeDriver.submit(concurrent, spilling.readers.addDriverContext(), probeAInput, ImmutableList.of(probe), probeAOutput, () -> {
                probeAInput.close();
                probeAOutput.close();
                if (started.incrementAndGet() == 2) {
                    join.noMoreProbes();
                }
            });
            probeA.assertBlocked(SOURCE);

            // Probe B enters its compute step and pauses in latchingFilter while holding pin = 1
            Page probeBPage1 = new Page(createLongsBlock(100L, 200L, 77_777L), createLongsBlock(10L, 11L, 12L), createLongsBlock(0L, 999_999L, 0L));
            Page probeBPage2 = new Page(createLongsBlock(300L, 400L, null), createLongsBlock(13L, 14L, 15L), createLongsBlock(0L, 0L, 0L));
            var probeBInput = values(probeBPage1, probeBPage2);
            List<OuterRow> probeBRows = new ArrayList<>();
            var probeBOutput = new EndpointFactory<>(2, ID, "ResultB", collectOuterRows(probeBRows));
            var probeB = TestingExchangeDriver.submit(concurrent, spilling.readers.addDriverContext(), probeBInput, ImmutableList.of(probe), probeBOutput, () -> {
                probeBInput.close();
                probeBOutput.close();
                if (started.incrementAndGet() == 2) {
                    join.noMoreProbes();
                }
            });
            assertThat(pinnedInStep.await(10, SECONDS)).isTrue();

            // Peer exceeds hard cap by more than Probe B's non-reclaimable memory (lease slack + cursor scratch)
            // while Probe B holds pin = 1, so trim alone cannot cover the overshoot and peerWait can only resolve
            // after Phase 2 frees HashBuilderSink. Probe A runs Phase 1 (returns 0 with beginSpill() open),
            // keeping peerWait pending without OOM.
            var budget = spilling.task.getQueryContext().getDynamicQueryBudget().orElseThrow();
            var taskId = spilling.task.getTaskId();
            long leaseSlack = spilling.taggedMemory().getOrDefault(DriverMemoryLease.LEASE_SLACK_TAG, 0L);
            long peerBytes = budget.hardCapBytes() - budget.usedBytes() + leaseSlack + DataSize.of(128, KILOBYTE).toBytes();
            var peerWait = budget.reserveOrWait(taskId, "peer", peerBytes);
            assertEventually(new Duration(10, SECONDS), () -> {
                assertThat(budget.reclaimableBytes()).isZero();
                assertThat(budget.hasOutstandingReclaim()).isTrue();
            });
            assertThat(peerWait.isDone()).isFalse();
            assertThat(listFiles(spillPath)).isEmpty();
            assertThat(spilling.taggedMemory().get("HashBuilderSink")).isPositive();

            // Release Probe B's compute step so Phase 2 completes on unpin and resolves peerWait.
            // Keep Probe A parked on SOURCE until peerBytes is freed so replay never reloads under peer pressure.
            releaseStep.countDown();
            peerWait.get(10, SECONDS);
            assertThat(spilling.taggedMemory()).doesNotContainKey("HashBuilderSink");
            budget.free(taskId, "peer", peerBytes);
            probeAGate.set(null);

            probeA.awaitSuccess();
            probeB.awaitSuccess();
            builder.awaitSuccess();

            List<OuterRow> actual = new ArrayList<>(probeARows);
            actual.addAll(probeBRows);
            List<OuterRow> expected = new ArrayList<>();
            for (Page page : List.of(probeAPage1, probeAPage2, probeBPage1, probeBPage2)) {
                for (int row = 0; row < page.getPositionCount(); row++) {
                    long probeId = BIGINT.getLong(page.getBlock(1), row);
                    long threshold = BIGINT.getLong(page.getBlock(2), row);
                    boolean matched = false;
                    if (!page.getBlock(0).isNull(row)) {
                        long key = BIGINT.getLong(page.getBlock(0), row);
                        if (key >= 0 && key < buildRows && key * 10L >= threshold) {
                            expected.add(new OuterRow(probeId, key * 10L));
                            matched = true;
                        }
                    }
                    if (!matched && joinType == PROBE_OUTER) {
                        expected.add(new OuterRow(probeId, null));
                    }
                }
            }
            assertEqualsIgnoreOrder(actual, expected);
            spilling.assertReleased();
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void testDirectFilterOutOfOrderMixedTypesAndSortedReload(boolean spillAndReload)
            throws Exception
    {
        // Build [key(0:BIGINT), unused(1:VARCHAR), bTag(2:VARCHAR), bPrice(3:DOUBLE), bCost(4:DECIMAL)]
        // Filter reads build channels [3, 2] (out of order, DOUBLE then VARCHAR) and
        // probe channels [3, 2] from [unused(0:VARCHAR), key(1:BIGINT), pPrice(2:DOUBLE), pTag(3:VARCHAR)]
        // (out of order, VARCHAR then DOUBLE), sorted on bPrice (3) with residual bTag <> pTag.
        var cost = createDecimalType(12, 2);
        var bPrice = new Symbol(DOUBLE, "bPrice");
        var bTag = new Symbol(VARCHAR, "bTag");
        var pTag = new Symbol(VARCHAR, "pTag");
        var pPrice = new Symbol(DOUBLE, "pPrice");
        var coercion = getCharVarcharCoercion(TEST_SESSION);
        var predicate = and(
                comparison(NOT_EQUAL, bTag.toSymbolReference(), pTag.toSymbolReference()),
                comparison(GREATER_THAN_OR_EQUAL, bPrice.toSymbolReference(), pPrice.toSymbolReference()));
        Map<Symbol, Integer> layout = ImmutableMap.of(bPrice, 0, bTag, 1, pTag, 2, pPrice, 3);
        DirectJoinFilterFunctionFactory filterFactory = filterCompiler().compileDirectJoinFilterFunction(predicate, layout, 2, coercion);

        var spilling = spillAndReload ? new SpillTask(SPILL_AT_BUDGET) : null;
        var typeOperators = new TypeOperators();
        var sortedSpec = new SortedSearchSpec(3, typeOperators, ImmutableList.of(ProbeBound.channel(1, false, true)));
        var join = new HashJoin(
                STRATEGY_COMPILER,
                1,
                ImmutableList.of(BIGINT, VARCHAR, VARCHAR, DOUBLE, cost),
                ImmutableList.of(0),
                ImmutableList.of(2, 3, 4),
                Optional.empty(),
                filterFactory,
                ImmutableList.of(3, 2),
                false,
                spillAndReload ? Optional.of(spilling.storage) : Optional.empty(),
                true,
                Optional.of(sortedSpec));

        Page buildPage1 = new Page(
                createLongsBlock(1L, 1L),
                createStringsBlock("x0", "x1"),
                createStringsBlock("skip", "keepA"),
                createDoublesBlock(50.0, 30.0),
                createShortDecimalsBlock("5.50", "3.50"));
        Page buildPage2 = new Page(
                createLongsBlock(1L, 1L),
                createStringsBlock("x2", "x3"),
                createStringsBlock("keepB", "skip"),
                createDoublesBlock(10.0, 20.0),
                createShortDecimalsBlock("1.50", "2.50"));
        Page probePage = new Page(
                createStringsBlock("unused0", "unused1"),
                createLongsBlock(1L, 1L),
                createDoublesBlock(15.0, 25.0),
                createStringsBlock("skip", "keepA"));
        var probe = join.probeFactory(
                1,
                ID,
                PROBE_OUTER,
                ImmutableList.of(VARCHAR, BIGINT, DOUBLE, VARCHAR),
                ImmutableList.of(1),
                ImmutableList.of(3, 2),
                ImmutableList.of(2, 3));

        List<String> actual = new ArrayList<>();
        Function<ExecutionContext, Sink> collect = _ -> batch -> {
            for (int i = 0; i < batch.positionCount(); i++) {
                actual.add("%s:%s:%s:%s:%s".formatted(
                        DOUBLE.getObjectValue(batch.block(0), i),
                        VARCHAR.getObjectValue(batch.block(1), i),
                        VARCHAR.getObjectValue(batch.block(2), i),
                        DOUBLE.getObjectValue(batch.block(3), i),
                        cost.getObjectValue(batch.block(4), i)));
            }
            return true;
        };

        if (spillAndReload) {
            var input = values(probePage);
            var output = new EndpointFactory<Sink>(2, ID, "Result", collect);
            var reader = TestingExchangeDriver.submit(scheduler, spilling.readers.addDriverContext(), input, ImmutableList.of(probe), output, () -> {
                input.close();
                output.close();
                join.noMoreProbes();
            });
            buildSpilling(spilling, join, ImmutableList.of(ImmutableList.of(buildPage1, buildPage2)), SpillTrigger.EVACUATE);
            reader.awaitSuccess();
            spilling.assertReleased();
        }
        else {
            build(join, buildPage1, buildPage2).awaitSuccess();
            read(probe, probePage, collect, join::noMoreProbes).awaitSuccess();
            assertReservation(0);
        }

        // Probe row 0 (pPrice=15.0, pTag=skip): sorted bPrice>=15 -> 20(skip), 30(keepA), 50(skip) => only 30:keepA
        // Probe row 1 (pPrice=25.0, pTag=keepA): sorted bPrice>=25 -> 30(keepA), 50(skip) => only 50:skip
        assertEqualsIgnoreOrder(actual, ImmutableList.of("15.0:skip:keepA:30.0:3.50", "25.0:keepA:skip:50.0:5.50"));
    }

    @Test
    void testFilterPagesReservationTipsBuildIntoSpill()
            throws Exception
    {
        // Wide VARCHAR filter column: filterPages reservation adds ~1.6 MiB at finalize.
        // Under a tight budget that fits the unfiltered build in memory, the filtered build
        // reserves filterPages before materializing and tips cleanly into spill.
        List<Type> types = ImmutableList.of(BIGINT, VARCHAR);
        List<Page> buildPages = IntStream.range(0, 4)
                .mapToObj(p -> new Page(createLongSequenceBlock(p * 1024, (p + 1) * 1024), createStringsBlock(nCopies(1024, "f".repeat(400)))))
                .toList();
        var unfilteredBuilder = new UnchainedJoinTable.Builder(STRATEGY_COMPILER, types, ImmutableList.of(0), ImmutableList.of(), ImmutableList.of(1), 0, 0, WIDE_VAR_THRESHOLD);
        var filteredBuilder = new UnchainedJoinTable.Builder(STRATEGY_COMPILER, types, ImmutableList.of(0), ImmutableList.of(1), ImmutableList.of(1), 0, 0, WIDE_VAR_THRESHOLD);
        buildPages.forEach(unfilteredBuilder::addPage);
        buildPages.forEach(filteredBuilder::addPage);
        long unfilteredPeak = unfilteredBuilder.finalizePeakBytes(false);
        long filteredPeak = filteredBuilder.finalizePeakBytes(false);
        UnchainedJoinTable refTable = filteredBuilder.build(false);
        long filterPagesBytes = refTable.filterPagesRetainedSizeInBytes();
        refTable.release();
        assertThat(filterPagesBytes).isGreaterThan(DataSize.of(1, MEGABYTE).toBytes());
        assertThat(filteredPeak).isGreaterThan(unfilteredPeak + filterPagesBytes / 2);

        var spilling = new SpillTask(SPILL_AT_BUDGET);
        DirectJoinFilterFunctionFactory filterFactory = _ -> (leftPos, leftPage, _, _) -> VARCHAR.getSlice(leftPage.getBlock(0), leftPos).length() == 400;
        var join = new HashJoin(STRATEGY_COMPILER, 1, types, ImmutableList.of(0), ImmutableList.of(1), Optional.empty(), filterFactory, ImmutableList.of(1), false, Optional.of(spilling.storage), true, Optional.empty());
        // Leave headroom above unfilteredPeak but strictly below filteredPeak so filterPages tips into spill
        long margin = (filteredPeak - unfilteredPeak) / 2;
        var ballast = spilling.task.aggregateUserMemoryContext().newLocalMemoryContext("ballast");
        ballast.setBytes(spilling.task.getQueryContext().getMemoryPool().getFreeBytes() - (unfilteredPeak + margin));
        try {
            var build = join.buildFactory(1, ID);
            var buildSource = values(buildPages.toArray(Page[]::new));
            var builder = TestingExchangeDriver.submit(scheduler, spilling.builders.addDriverContext(), buildSource, build, () -> {
                buildSource.close();
                build.close();
            });
            builder.awaitSuccess();
            assertThat(count(output(builder).toOperatorStats().getMetrics().getMetrics(), "Spill runs written")).isPositive();
            // Release build ballast before submitting the probe so replay never races it during loadLookup
            ballast.setBytes(0);

            List<Long> matched = new ArrayList<>();
            var probe = join.probeFactory(1, ID, INNER, ImmutableList.of(BIGINT), ImmutableList.of(0), ImmutableList.of(), ImmutableList.of(0));
            var probeSource = values(new Page(createLongsBlock(0L, 2048L, 99999L)));
            var output = new EndpointFactory<Sink>(2, ID, "Result", _ -> batch -> {
                for (int i = 0; i < batch.positionCount(); i++) {
                    matched.add(BIGINT.getLong(batch.block(0), i));
                }
                return true;
            });
            var reader = TestingExchangeDriver.submit(scheduler, spilling.readers.addDriverContext(), probeSource, ImmutableList.of(probe), output, () -> {
                probeSource.close();
                output.close();
                join.noMoreProbes();
            });
            reader.awaitSuccess();
            assertEqualsIgnoreOrder(matched, ImmutableList.of(0L, 2048L));
        }
        finally {
            ballast.close();
        }
        spilling.assertReleased();
    }

    @Test
    void testSinglePassFilterYieldAndFinalizedReloadEvaluatesOncePerPair()
            throws Exception
    {
        // Sorted equal-key chain of 2,500 rows (inserted reversed) where only row 2,400 passes
        // the residual filter. At eval 500, force a yield and request EVACUATION. The 1,024-reject
        // yield check unpins partition 0 at eval 1,024 (before the match at 2,401), allowing mid-chain
        // EVACUATION to spill the finalized table and save nextBuildRow=1,024; replay reloads sorted
        // filterPages via fromRecords and evaluates the remaining 1,476 rows once each.
        var spilling = new SpillTask(SPILL_AT_BUDGET);
        var budget = spilling.task.getQueryContext().getDynamicQueryBudget().orElseThrow();
        long budgetBytes = budget.budgetBytes();
        int rows = 2_500;
        List<Double> prices = new ArrayList<>(rows);
        List<String> tags = new ArrayList<>(rows);
        for (int i = 0; i < rows; i++) {
            int val = rows - 1 - i;
            prices.add((double) val);
            tags.add(val == 2_400 ? "hit" : "miss");
        }
        Page buildPage = new Page(createLongRepeatBlock(1, rows), createDoublesBlock(prices), createStringsBlock(tags));
        var evals = new AtomicInteger();
        var probeContext = new AtomicReference<DriverContext>();
        DirectJoinFilterFunctionFactory countingFilter = _ -> (leftPos, leftPage, rightPos, rightPage) -> {
            int count = evals.incrementAndGet();
            if (count == 500) {
                probeContext.get().getYieldSignal().forceYieldForTesting();
                budget.setBudget(0, EVACUATION);
            }
            double bPrice = DOUBLE.getDouble(leftPage.getBlock(0), leftPos);
            double pPrice = DOUBLE.getDouble(rightPage.getBlock(0), rightPos);
            return bPrice >= pPrice && VARCHAR.getSlice(leftPage.getBlock(1), leftPos).toStringUtf8().equals("hit");
        };
        var typeOperators = new TypeOperators();
        var sortedSpec = new SortedSearchSpec(1, typeOperators, ImmutableList.of(ProbeBound.channel(0, false, true)));
        var join = new HashJoin(
                STRATEGY_COMPILER,
                1,
                ImmutableList.of(BIGINT, DOUBLE, VARCHAR),
                ImmutableList.of(0),
                ImmutableList.of(1),
                Optional.empty(),
                countingFilter,
                ImmutableList.of(1, 2),
                false,
                Optional.of(spilling.storage),
                true,
                Optional.of(sortedSpec));
        var build = join.buildFactory(1, ID);
        var buildSource = values(buildPage);
        var builder = TestingExchangeDriver.submit(scheduler, spilling.builders.addDriverContext(), buildSource, build, () -> {
            buildSource.close();
            build.close();
        });
        join.localBuildReady().get(10, SECONDS);

        Page probePage = new Page(createLongsBlock(1L), createDoublesBlock(0.0));
        var probeSource = values(probePage);
        var probe = join.probeFactory(1, ID, INNER, ImmutableList.of(BIGINT, DOUBLE), ImmutableList.of(0), ImmutableList.of(1), ImmutableList.of(0));
        List<Double> matched = new ArrayList<>();
        var output = new EndpointFactory<Sink>(2, ID, "Result", _ -> batch -> {
            for (int i = 0; i < batch.positionCount(); i++) {
                matched.add(DOUBLE.getDouble(batch.block(1), i));
            }
            return true;
        });
        DriverContext driverContext = spilling.readers.addDriverContext();
        probeContext.set(driverContext);
        var reader = TestingExchangeDriver.submit(scheduler, driverContext, probeSource, ImmutableList.of(probe), output, () -> {
            probeSource.close();
            output.close();
            join.noMoreProbes();
        });

        // Wait until the 1,024-reject yield unpins partition 0 and EVACUATION spills it to disk;
        // replay blocks on MEMORY until budget is restored, pinning the exact evaluation count at eviction.
        assertEventually(new Duration(10, SECONDS), () -> {
            assertThat(spilling.taggedMemory()).doesNotContainKey("HashBuilderSink");
            assertThat(listFiles(spillPath)).hasSize(1);
        });
        assertThat(evals.get()).isEqualTo(1_024);
        driverContext.getYieldSignal().resetYieldForTesting();
        budget.setBudget(budgetBytes, ROUTINE);

        builder.awaitSuccess();
        reader.awaitSuccess();

        assertThat(matched).containsExactly(2_400.0);
        assertThat(evals.get()).isEqualTo(rows);
        spilling.assertReleased();
    }

    @ParameterizedTest
    @EnumSource(value = JoinType.class, names = {"INNER", "PROBE_OUTER"})
    void testFilteredEvictionAfterLastMatchBeforeClosingNoRow(JoinType joinType)
            throws Exception
    {
        // Probe row 0 has 3 wide (~360 KiB) matches; the last match fills the 1 MiB output page
        // with joinPosition already advanced to NO_ROW and pauses on OUTPUT while partition 0
        // evicts. Probe row 1 in partition 0 triggers evictPartitions, which must leave the
        // completed row 0 undiverted so replay emits no duplicate rows.
        var spilling = new SpillTask(SPILL_AT_BUDGET);
        String wide0 = "b" + "0".repeat(360_000);
        String wide1 = "b" + "1".repeat(360_000);
        String wide2 = "b" + "2".repeat(360_000);
        Page buildPage = new Page(
                createLongsBlock(1L, 1L, 1L, 2L, 2L),
                createStringsBlock(wide0, wide1, wide2, "b2-pass", "a2-fail"));
        JoinFilterFunctionFactory prefixFilter = (_, _, pages) ->
                (leftPosition, _, _) -> VARCHAR.getSlice(pages.getFirst().getBlock(1), leftPosition).getByte(0) == 'b';
        var join = hashJoin(
                STRATEGY_COMPILER,
                1,
                ImmutableList.of(BIGINT, VARCHAR),
                ImmutableList.of(0),
                ImmutableList.of(1),
                Optional.empty(),
                Optional.of(prefixFilter),
                ImmutableList.of(1),
                false,
                Optional.of(spilling.storage));
        var probe = join.probeFactory(
                1,
                ID,
                joinType,
                ImmutableList.of(BIGINT, BIGINT),
                ImmutableList.of(0),
                ImmutableList.of(),
                ImmutableList.of(1));
        var build = join.buildFactory(1, ID);
        var buildSource = values(buildPage);
        var builder = TestingExchangeDriver.submit(scheduler, spilling.builders.addDriverContext(), buildSource, build, () -> {
            buildSource.close();
            build.close();
        });
        join.localBuildReady().get(10, SECONDS);

        Page probePage = new Page(createLongsBlock(1L, 2L, 99L), createLongsBlock(10L, 20L, 30L));
        var firstOutputBlocked = new CountDownLatch(1);
        var outputCredit = SettableFuture.<Void>create();
        var firstPage = new AtomicBoolean(true);
        List<List<Object>> rows = new ArrayList<>();
        var input = values(probePage);
        var output = new EndpointFactory<Sink>(2, ID, "Result", context -> page -> {
            if (firstPage.getAndSet(false)) {
                firstOutputBlocked.countDown();
                context.await(outputCredit, OUTPUT);
            }
            for (int position = 0; position < page.positionCount(); position++) {
                List<Object> row = new ArrayList<>(2);
                row.add(BIGINT.getLong(page.block(0), position));
                row.add(page.block(1).isNull(position) ? null : VARCHAR.getSlice(page.block(1), position).toStringUtf8());
                rows.add(row);
            }
            return true;
        });
        var reader = TestingExchangeDriver.submit(scheduler, spilling.readers.addDriverContext(), input, ImmutableList.of(probe), output, () -> {
            input.close();
            output.close();
            join.noMoreProbes();
        });

        assertThat(firstOutputBlocked.await(10, SECONDS)).isTrue();
        reader.assertBlocked(OUTPUT);
        assertThat(spilling.taggedMemory().get("HashBuilderSink")).isPositive();

        var budget = spilling.task.getQueryContext().getDynamicQueryBudget().orElseThrow();
        long budgetBytes = budget.budgetBytes();
        budget.setBudget(0, EVACUATION);
        assertEventually(new Duration(10, SECONDS), () -> {
            assertThat(spilling.taggedMemory()).doesNotContainKey("HashBuilderSink");
            assertThat(listFiles(spillPath)).hasSize(1);
        });
        budget.setBudget(budgetBytes, ROUTINE);

        outputCredit.set(null);
        reader.awaitSuccess();
        builder.awaitSuccess();

        List<List<Object>> expected = new ArrayList<>();
        expected.add(List.of(10L, wide0));
        expected.add(List.of(10L, wide1));
        expected.add(List.of(10L, wide2));
        expected.add(List.of(20L, "b2-pass"));
        if (joinType == PROBE_OUTER) {
            expected.add(Arrays.asList(30L, null));
        }
        assertEqualsIgnoreOrder(rows, expected);
        spilling.assertReleased();
    }

    @Test
    void testWideBuildStagesOneCopy()
            throws Exception
    {
        // A partition copies its rows once, into its table's slabs, and builds the table from them.
        // Wide rows that fit once beside the table's build stay resident, though two copies would not.
        var spilling = new SpillTask(SPILL_AT_BUDGET);
        List<Type> types = ImmutableList.of(BIGINT, VARCHAR);
        var join = hashJoin(STRATEGY_COMPILER, 1, types, ImmutableList.of(0), ImmutableList.of(1), Optional.empty(), Optional.empty(), false, Optional.of(spilling.storage));
        List<Page> pages = IntStream.range(0, 8)
                .mapToObj(page -> new Page(createLongSequenceBlock(page * 1024, (page + 1) * 1024), createStringsBlock(nCopies(1024, "x".repeat(400)))))
                .toList();
        var staged = new UnchainedJoinTable.Builder(STRATEGY_COMPILER, types, ImmutableList.of(0), ImmutableList.of(), ImmutableList.of(1), 0, 0, WIDE_VAR_THRESHOLD);
        pages.forEach(staged::addPage);
        long peak = staged.finalizePeakBytes(false);
        var ballast = spilling.task.aggregateUserMemoryContext().newLocalMemoryContext("ballast");
        ballast.setBytes(spilling.task.getQueryContext().getMemoryPool().getFreeBytes() - peak - DataSize.of(1, MEGABYTE).toBytes());
        var build = join.buildFactory(1, ID);
        Iterator<Page> input = pages.iterator();
        var source = source(0, _ -> () -> input.hasNext() ? input.next() : null);
        var builder = TestingExchangeDriver.submit(scheduler, spilling.builders.addDriverContext(), source, build, source::close);
        // Resident, the partition holds its build's peak until a probe asks for the lookup
        join.localBuildReady().get(10, SECONDS);
        assertThat(spilling.taggedMemory().get("HashBuilderSink")).isEqualTo(peak);
        assertThat(listFiles(spillPath)).isEmpty();
        builder.assertBlocked(OPERATOR);
        build.close();
        join.noMoreProbes();
        assertThatThrownBy(() -> builder.done().get(10, SECONDS)).hasCauseInstanceOf(DownstreamFinishedException.class);
        ballast.close();
        spilling.assertReleased();
    }

    @Test
    void testCanceledBuiltPartitionAbandonsBuild()
            throws Exception
    {
        // A built partition that waits for a probe to ask for its lookup is still part of the build.
        // Canceling its driver abandons the build, so the probe waiting for the lookup unwinds rather
        // than waiting for a partition that never lends, and the other partition stops.
        var spilling = new SpillTask(SPILL_AT_BUDGET);
        var spill = spillCase(INNER, 2, 20_000);
        var join = hashJoin(STRATEGY_COMPILER, 2, ImmutableList.of(BIGINT, BIGINT), ImmutableList.of(0), ImmutableList.of(1), Optional.empty(), Optional.empty(), false, Optional.of(spilling.storage));
        var probe = join.probeFactory(1, ID, INNER, ImmutableList.of(BIGINT, BIGINT), ImmutableList.of(0), ImmutableList.of(), ImmutableList.of(1));
        var input = values(spill.probe().getFirst().toArray(Page[]::new));
        var output = new EndpointFactory<>(2, ID, "Result", collectOuterRows(new ArrayList<>()));
        var reader = TestingExchangeDriver.submit(scheduler, spilling.readers.addDriverContext(), input, ImmutableList.of(probe), output, () -> {
            input.close();
            output.close();
            join.noMoreProbes();
        });
        reader.assertBlocked(OPERATOR);

        var build = join.buildFactory(1, ID);
        List<TestingExchangeDriver> builders = new ArrayList<>();
        for (int partition = 0; partition < 2; partition++) {
            Iterator<Page> pages = spill.build().get(partition).iterator();
            var source = source(partition, _ -> () -> pages.hasNext() ? pages.next() : null);
            boolean last = partition == 1;
            builders.add(TestingExchangeDriver.submit(scheduler, spilling.builders.addDriverContext(), source, build, () -> {
                source.close();
                if (last) {
                    build.close();
                }
            }));
            if (!last) {
                // The first partition is built and resident
                builders.getFirst().assertBlocked(OPERATOR);
                builders.getFirst().cancel();
            }
        }
        assertThatThrownBy(() -> reader.done().get(10, SECONDS)).hasCauseInstanceOf(CancellationException.class);
        assertThat(join.localBuildReady().isCancelled()).isTrue();
        assertThatThrownBy(() -> builders.getLast().done().get(10, SECONDS)).hasCauseInstanceOf(DownstreamFinishedException.class);
        spilling.assertReleased();
    }

    @Test
    void testTablesLentGateOpensWhenNoProbeAsks()
            throws Exception
    {
        // A built partition that waits for a probe to ask for its lookup never lends once every probe
        // has closed. Without short circuit the build still finishes, and a scan waiting for the lent
        // tables then opens instead of waiting forever.
        var spilling = new SpillTask(SPILL_AT_BUDGET, DataSize.of(2, MEGABYTE), Session.builder(TEST_SESSION).setSystemProperty(JOIN_SHORT_CIRCUIT_ENABLED, "false").build());
        var spill = spillCase(INNER, 2, 0);
        var join = hashJoin(STRATEGY_COMPILER, 2, ImmutableList.of(BIGINT, BIGINT), ImmutableList.of(0), ImmutableList.of(1), Optional.empty(), Optional.empty(), false, Optional.of(spilling.storage));
        var tablesLent = join.localTablesLent();
        var build = join.buildFactory(1, ID);
        List<TestingExchangeDriver> builders = new ArrayList<>();
        for (int partition = 0; partition < 2; partition++) {
            Iterator<Page> pages = ImmutableList.of(spill.build().get(partition).getFirst()).iterator();
            var source = source(partition, _ -> () -> pages.hasNext() ? pages.next() : null);
            boolean last = partition == 1;
            builders.add(TestingExchangeDriver.submit(scheduler, spilling.builders.addDriverContext(), source, build, () -> {
                source.close();
                if (last) {
                    build.close();
                }
            }));
            if (!last) {
                // The first partition is built and resident when every probe closes
                builders.getFirst().assertBlocked(OPERATOR);
                join.noMoreProbes();
                builders.getFirst().awaitSuccess();
                assertThat(tablesLent.isDone()).isFalse();
            }
        }
        tablesLent.get(10, SECONDS);
        builders.getLast().awaitSuccess();
        spilling.assertReleased();
    }

    @Test
    void testTablesLentGateCancelledWhenLendFails()
            throws Exception
    {
        // A partition that may spill is ready before it lends, and the gate asks for its table then. A
        // lend that fails abandons the build and cancels the gate, as a build that fails sooner does.
        var spilling = new SpillTask(SPILL_AT_BUDGET);
        var failure = new IllegalStateException("Cannot create join filter");
        DirectJoinFilterFunctionFactory filter = _ -> {
            throw failure;
        };
        var join = new HashJoin(STRATEGY_COMPILER, 1, ImmutableList.of(BIGINT, BIGINT), ImmutableList.of(0), ImmutableList.of(1), Optional.empty(), filter, ImmutableList.of(), false, Optional.of(spilling.storage), true, Optional.empty());
        var tablesLent = join.localTablesLent();
        var build = join.buildFactory(1, ID);
        var source = onePageSource(new Page(createLongsBlock(7, 9), createLongsBlock(70, 90)));
        var builder = TestingExchangeDriver.submit(scheduler, spilling.builders.addDriverContext(), source, build, () -> {
            source.close();
            build.close();
        });
        assertThatThrownBy(() -> builder.done().get(10, SECONDS)).cause().isSameAs(failure);
        // The build was ready before it failed
        assertThat(join.localBuildReady().isDone()).isTrue();
        assertThat(join.localBuildReady().isCancelled()).isFalse();
        assertThatThrownBy(() -> tablesLent.get(10, SECONDS)).isInstanceOf(CancellationException.class);
        join.noMoreProbes();
        spilling.assertReleased();
    }

    // A task of a query with maintenance headroom and local spill storage, in an 8 MB pool
    private final class SpillTask
    {
        private final SpillSpaceTracker spillSpace = new SpillSpaceTracker(DataSize.of(1, GIGABYTE));
        private final MaintenanceHeadroom headroom;
        private final LocalSpillStorage storage = new LocalSpillStorage(newDirectExecutorService(), TESTING_BLOCK_ENCODING_SERDE, new SpillerStats(), ImmutableList.of(spillPath), 1.0, NONE, false);
        private final TaskContext task;
        private final PipelineContext builders;
        private final PipelineContext readers;

        private SpillTask(BudgetMode mode)
        {
            this(mode, DataSize.of(2, MEGABYTE));
        }

        private SpillTask(BudgetMode mode, DataSize headroomSize)
        {
            this(mode, headroomSize, TEST_SESSION);
        }

        private SpillTask(BudgetMode mode, DataSize headroomSize, Session session)
        {
            headroom = new MaintenanceHeadroom(headroomSize.toBytes());
            var query = new QueryContext(new QueryId("spill_query"), DataSize.of(8, MEGABYTE), new MemoryPool(DataSize.of(8, MEGABYTE)), new TestingGcMonitor(), directExecutor(), DriverYieldScanner.NOOP, executor, DataSize.of(1, GIGABYTE), spillSpace, headroom);
            task = query.addV2TaskContext(new TaskStateMachine(new TaskId(new StageId("spill_query", 0), 0, 0), directExecutor()), ImmutableMap.of(), session, () -> {}, true, true, mode);
            builders = task.addPipelineContext(0, true, false, false);
            readers = task.addPipelineContext(1, true, true, true);
        }

        // The query's memory by allocation tag
        private Map<String, Long> taggedMemory()
        {
            return task.getQueryContext().getMemoryPool().getTaggedMemoryAllocations(task.getTaskId().queryId());
        }

        // No run files, spill space, headroom or memory remain
        private void assertReleased()
                throws IOException
        {
            assertThat(listFiles(spillPath)).isEmpty();
            assertThat(spillSpace.getCurrentBytes()).isZero();
            assertThat(headroom.availableBytes()).isEqualTo(headroom.maxBytes());
            assertThat(task.getMemoryReservation().toBytes()).isZero();
            assertThat(task.getQueryContext().getMemoryPool().getReservedBytes()).isZero();
        }
    }

    // Collects [probe id, build payload] rows
    private static Function<ExecutionContext, Sink> collectOuterRows(List<OuterRow> rows)
    {
        return collectOuterRows(rows, 0);
    }

    // Collects [probe id, build payload] rows, reading each payload with the given pad
    private static Function<ExecutionContext, Sink> collectOuterRows(List<OuterRow> rows, int payloadPad)
    {
        return _ -> page -> {
            Block payloads = page.block(1);
            for (int position = 0; position < page.positionCount(); position++) {
                Long payload = null;
                if (!payloads.isNull(position)) {
                    payload = payloadPad == 0 ? BIGINT.getLong(payloads, position) : Long.parseLong(VARCHAR.getSlice(payloads, position).toStringUtf8().substring(payloadPad));
                }
                rows.add(new OuterRow((Long) BIGINT.getObjectValue(page.block(0), position), payload));
            }
            return true;
        };
    }

    private record SpillCase(List<List<Page>> build, List<List<Page>> probe, List<OuterRow> expected)
    {
        // The probe that reads a probe id
        int reader(long id)
        {
            return (int) (id % probe.size());
        }
    }

    private static boolean isOuterBuild(JoinType joinType)
    {
        return joinType == LOOKUP_OUTER || joinType == FULL_OUTER;
    }

    private static SpillCase spillCase(JoinType joinType, int partitions, int probeRows)
    {
        return spillCase(joinType, partitions, probeRows, 0);
    }

    // Build partition p holds the [key, payload] rows whose key routes to it, as the local exchange
    // routes them. With several partitions, the first is small. Two probes read [key, id]. With a
    // pad, a payload is a VARCHAR of that many bytes followed by its number.
    private static SpillCase spillCase(JoinType joinType, int partitions, int probeRows, int payloadPad)
    {
        int keys = Math.max(48_000, partitions * 8_000);
        var router = new LocalPartitionGenerator(createPagePrefixHashGenerator(ImmutableList.of(BIGINT), HASH_COMPILER), partitions);
        int[] routes = new int[keys];
        router.getPartitions(new Page(createLongSequenceBlock(0, keys)), 0, keys, routes);
        List<List<Long>> buildKeys = new ArrayList<>();
        List<List<Long>> buildPayloads = new ArrayList<>();
        for (int partition = 0; partition < partitions; partition++) {
            buildKeys.add(new ArrayList<>());
            buildPayloads.add(new ArrayList<>());
        }
        ListMultimap<Long, Long> matches = ArrayListMultimap.create();
        List<Long> unmatchable = new ArrayList<>();
        for (int key = 0; key < keys; key++) {
            int partition = routes[key];
            if (partition == 0 && partitions > 1 && key % 8 != 0) {
                continue;
            }
            int copies = key % 7 == 0 ? 2 : 1;
            for (int copy = 0; copy < copies; copy++) {
                long payload = key * 10L + copy;
                buildKeys.get(partition).add((long) key);
                buildPayloads.get(partition).add(payload);
                matches.put((long) key, payload);
            }
        }
        // A null build key matches nothing
        int nullRoute = router.getPartition(new Page(createLongsBlock((Long) null)), 0);
        buildKeys.get(nullRoute).add(null);
        buildPayloads.get(nullRoute).add(-1L);
        unmatchable.add(-1L);
        List<List<Page>> build = new ArrayList<>();
        for (int partition = 0; partition < partitions; partition++) {
            build.add(pages(buildKeys.get(partition), buildPayloads.get(partition), 1024, payloadPad));
        }

        // Two probes, with misses on both sides of the build keys and a null key in every 50 rows
        List<List<Long>> probeKeys = ImmutableList.of(new ArrayList<>(), new ArrayList<>());
        List<List<Long>> probeIds = ImmutableList.of(new ArrayList<>(), new ArrayList<>());
        List<OuterRow> expected = new ArrayList<>();
        Set<Long> matched = new HashSet<>();
        for (long id = 0; id < probeRows; id++) {
            Long key = null;
            if (id % 50 != 0) {
                key = (id * 37) % (keys + keys / 4) - keys / 8;
            }
            probeKeys.get((int) (id % 2)).add(key);
            probeIds.get((int) (id % 2)).add(id);
            List<Long> payloads = key == null ? ImmutableList.of() : matches.get(key);
            for (long payload : payloads) {
                expected.add(new OuterRow(id, payload));
            }
            if (payloads.isEmpty() && (joinType == PROBE_OUTER || joinType == FULL_OUTER)) {
                expected.add(new OuterRow(id, null));
            }
            if (!payloads.isEmpty()) {
                matched.add(key);
            }
        }
        if (isOuterBuild(joinType)) {
            matches.entries().stream()
                    .filter(entry -> !matched.contains(entry.getKey()))
                    .forEach(entry -> expected.add(new OuterRow(null, entry.getValue())));
            unmatchable.forEach(payload -> expected.add(new OuterRow(null, payload)));
        }
        List<List<Page>> probe = ImmutableList.of(pages(probeKeys.get(0), probeIds.get(0), 2000), pages(probeKeys.get(1), probeIds.get(1), 2000));
        return new SpillCase(build, probe, expected);
    }

    private static List<Page> pages(List<Long> first, List<Long> second, int pageSize)
    {
        return pages(first, second, pageSize, 0);
    }

    // Pages of [first, second] rows, with each second value a VARCHAR of the pad and its number when padded
    private static List<Page> pages(List<Long> first, List<Long> second, int pageSize, int secondPad)
    {
        List<Page> pages = new ArrayList<>();
        for (int offset = 0; offset < first.size(); offset += pageSize) {
            int end = Math.min(offset + pageSize, first.size());
            List<Long> values = second.subList(offset, end);
            Block secondBlock = secondPad == 0
                    ? createLongsBlock(values)
                    : createStringsBlock(values.stream().map(value -> "x".repeat(secondPad) + value).toList());
            pages.add(new Page(createLongsBlock(first.subList(offset, end)), secondBlock));
        }
        return pages;
    }

    private static int firstSpilledPartition(int partitions)
    {
        return Math.min(1, partitions - 1);
    }

    // Build each partition in turn, and spill each from the first spilled partition on. With a full
    // pool, other state holds all but a little of the pool until the build is done. Otherwise the
    // partition waits for the second half of its input while the query's budget asks for its memory
    // back, and the budget is restored before that input arrives. Returns each build's sink.
    private enum OuterDrainCase
    {
        IN_PROBE,
        BRANCH_REPLAY,
        IN_PROBE_SINGLE_THREAD,
        IN_PROBE_EARLY_STOP,
    }

    @ParameterizedTest
    @EnumSource(OuterDrainCase.class)
    void testOuterDrainsResidentTablesBeforeReplay(OuterDrainCase drainCase)
            throws Exception
    {
        // Two resident partitions stay lent while two spill; a tight replay cap sits below
        // (resident + reload peak), so reload succeeds only because resident tables drain and
        // release before the first spilled partition loads.
        var spilling = new SpillTask(SPILL_AT_BUDGET);
        var spill = spillCase(FULL_OUTER, 4, 20_000, 80);
        var join = hashJoin(STRATEGY_COMPILER, 4, ImmutableList.of(BIGINT, VARCHAR), ImmutableList.of(0), ImmutableList.of(1), Optional.empty(), Optional.empty(), true, Optional.of(spilling.storage));
        var hardCap = spilling.task.getQueryContext().getDynamicQueryBudget().orElseThrow().hardCapBytes();
        var ballast = spilling.task.aggregateUserMemoryContext().newLocalMemoryContext("replay_cap");
        List<OuterRow> outerRows = new ArrayList<>();
        List<List<OuterRow>> probeOutputs = new ArrayList<>();
        List<TestingExchangeDriver> drivers = new ArrayList<>();
        boolean branchReplay = drainCase == OuterDrainCase.BRANCH_REPLAY;
        boolean earlyStop = drainCase == OuterDrainCase.IN_PROBE_EARLY_STOP;
        // Whether the branch replay waited for output capacity after its last page
        var waitedAfterLastPage = new AtomicBoolean();

        List<V2OperatorStats> builds = buildSpilling(spilling, join, spill.build(), SpillTrigger.FULL_POOL, 2);
        List<Long> positions = builds.stream().map(V2OperatorStats::outputPositions).toList();
        assertThat(positions.subList(0, 2)).allSatisfy(count -> assertThat(count).isPositive());
        assertThat(positions.subList(2, 4)).containsOnly(0L);
        long residentBytes = spilling.taggedMemory().get("HashBuilderSink");
        if (!earlyStop) {
            // Leaves room for the two resident tables during probe/drain OR one reloaded spilled
            // partition during replay, but strictly less than resident + reload peak together.
            ballast.setBytes(hardCap - residentBytes - DataSize.of(1400, KILOBYTE).toBytes());
        }

        try (FairScheduler exec = drainCase == OuterDrainCase.IN_PROBE_SINGLE_THREAD ? FairScheduler.newInstance(1) : null) {
            FairScheduler target = exec != null ? exec : scheduler;
            if (branchReplay) {
                var branch = join.branchProbeFactories(1, ID, FULL_OUTER, ImmutableList.of(BIGINT, BIGINT), ImmutableList.of(0), ImmutableList.of(), ImmutableList.of(1), spilling.task.aggregateUserMemoryContext());
                var replayOut = new EndpointFactory<Sink>(2, ID, "Result", context -> {
                    Sink sink = collectOuterRows(outerRows, 80).apply(context);
                    return new Sink()
                    {
                        @Override
                        public void awaitCapacity(Runnable beforeWait)
                        {
                            waitedAfterLastPage.set(true);
                        }

                        @Override
                        public boolean emit(Batch batch)
                        {
                            waitedAfterLastPage.set(false);
                            return sink.emit(batch);
                        }
                    };
                });
                drivers.add(TestingExchangeDriver.submit(target, spilling.readers.addDriverContext(), branch.replaySource(), replayOut, () -> {
                    branch.replaySource().close();
                    replayOut.close();
                }));
                submitOuterProbes(target, spilling, join, branch.probe(), spill.probe(), probeOutputs, drivers, false, 80);
            }
            else {
                var probe = join.probeFactory(1, ID, FULL_OUTER, ImmutableList.of(BIGINT, BIGINT), ImmutableList.of(0), ImmutableList.of(), ImmutableList.of(1));
                var outer = join.outerFactory(2, ID, ImmutableList.of(BIGINT));
                var outerOut = new EndpointFactory<>(3, ID, "Result", collectOuterRows(outerRows, 80));
                drivers.add(TestingExchangeDriver.submit(target, spilling.readers.addDriverContext(), outer, outerOut, () -> {
                    outer.close();
                    outerOut.close();
                }));
                submitOuterProbes(target, spilling, join, probe, spill.probe(), probeOutputs, drivers, earlyStop, 80);
            }
            for (TestingExchangeDriver driver : drivers) {
                driver.awaitSuccess();
            }
        }
        finally {
            ballast.close();
        }
        if (branchReplay) {
            // A wait for output after the last unmatched row would hold the last loaded partition longer
            assertThat(waitedAfterLastPage).isFalse();
        }
        if (earlyStop) {
            assertThat(outerRows).isEmpty();
        }
        else {
            List<OuterRow> rows = new ArrayList<>(outerRows);
            probeOutputs.forEach(rows::addAll);
            assertEqualsIgnoreOrder(rows, spill.expected());
        }
        spilling.assertReleased();
    }

    private void submitOuterProbes(
            FairScheduler target,
            SpillTask spilling,
            HashJoin join,
            OperatorFactory probe,
            List<List<Page>> probePages,
            List<List<OuterRow>> probeOutputs,
            List<TestingExchangeDriver> drivers,
            boolean earlyStopFirst,
            int payloadPad)
    {
        var started = new AtomicInteger();
        for (int reader = 0; reader < probePages.size(); reader++) {
            boolean stop = earlyStopFirst && reader == 0;
            var input = values(probePages.get(reader).toArray(Page[]::new));
            List<OuterRow> rows = new ArrayList<>();
            probeOutputs.add(rows);
            var collect = collectOuterRows(rows, payloadPad);
            var output = new EndpointFactory<Sink>(2, ID, "Result", context -> {
                Sink sink = collect.apply(context);
                return batch -> !stop && sink.emit(batch);
            });
            drivers.add(TestingExchangeDriver.submit(target, spilling.readers.addDriverContext(), input, ImmutableList.of(probe), output, () -> {
                input.close();
                output.close();
                if (started.incrementAndGet() == probePages.size()) {
                    join.noMoreProbes();
                }
            }));
        }
    }

    private List<V2OperatorStats> buildSpilling(SpillTask spilling, HashJoin join, List<List<Page>> partitions, SpillTrigger trigger)
            throws Exception
    {
        return buildSpilling(spilling, join, partitions, trigger, firstSpilledPartition(partitions.size()));
    }

    private List<V2OperatorStats> buildSpilling(SpillTask spilling, HashJoin join, List<List<Page>> partitions, SpillTrigger trigger, int firstSpilled)
            throws Exception
    {
        var build = join.buildFactory(1, ID);
        var ballast = spilling.task.aggregateUserMemoryContext().newLocalMemoryContext("ballast");
        // The last build driver frees it as the lookup becomes ready, holding the scheduler's only
        // slot, so no probe can load a spilled partition while it remains
        join.localBuildReady().addListener(ballast::close, directExecutor());
        var budget = spilling.task.getQueryContext().getDynamicQueryBudget().orElseThrow();
        long budgetBytes = budget.budgetBytes();
        List<V2OperatorStats> builds = new ArrayList<>();
        for (int partition = 0; partition < partitions.size(); partition++) {
            if (trigger == SpillTrigger.FULL_POOL && partition == firstSpilled) {
                // Every driver here makes and publishes its lease grants only while holding the scheduler's
                // one slot, so a ballast sized and reserved on that slot never sees a grant half made
                scheduler.submit(scheduler.createGroup("ballast"), 0, _ -> ballast.setBytes(spilling.task.getQueryContext().getMemoryPool().getFreeBytes() - SPILL_SLACK_BYTES))
                        .get(10, SECONDS);
            }
            Iterator<Page> pages = partitions.get(partition).iterator();
            // The page at which a partition the budget spills waits for the rest of its input
            int held = trigger != SpillTrigger.FULL_POOL && partition >= firstSpilled ? partitions.get(partition).size() / 2 : -1;
            var read = new AtomicInteger();
            var rest = SettableFuture.<Void>create();
            var source = source(partition, context -> () -> {
                if (read.getAndIncrement() == held) {
                    context.await(rest, SOURCE);
                }
                return pages.hasNext() ? pages.next() : null;
            });
            var builder = TestingExchangeDriver.submit(scheduler, spilling.builders.addDriverContext(), source, build, source::close);
            if (held >= 0) {
                // With memory to spare, only the budget's request can write a run while the build waits
                builder.assertBlocked(SOURCE);
                int runs = listFiles(spillPath).size();
                long used = budget.usedBytes();
                if (trigger == SpillTrigger.SHRINK) {
                    budget.setBudget(used / 2, ROUTINE);
                }
                else {
                    budget.setBudget(0, EVACUATION);
                }
                assertEventually(new Duration(10, SECONDS), () -> {
                    assertThat(listFiles(spillPath)).hasSize(runs + 1);
                    assertThat(budget.usedBytes()).isLessThan(used);
                });
                builder.assertBlocked(SOURCE);
                budget.setBudget(budgetBytes, ROUTINE);
                rest.set(null);
            }
            // A resident partition waits for the first probe to ask for its lookup
            assertEventually(new Duration(10, SECONDS), () -> assertThat(builder.done().isDone() || builder.blocked().get() == OPERATOR).isTrue());
            if (builder.done().isDone()) {
                builder.awaitSuccess();
            }
            builds.add(output(builder));
        }
        build.close();
        return builds;
    }

    @Test
    void testUnsupportedFullOuter()
            throws Exception
    {
        List<Type> types = ImmutableList.of(INTEGER, DATE, BIGINT, new ArrayType(BIGINT), INTEGER, INTEGER);
        List<Integer> keys = ImmutableList.of(0, 1);
        List<Integer> output = ImmutableList.of(2);
        var inner = hashJoin(STRATEGY_COMPILER, 1, types, keys, output, Optional.empty(), Optional.empty());
        assertThatThrownBy(() -> probeFactory(inner, 1, ID, FULL_OUTER, keys, output))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("Unsupported join type: FULL_OUTER");
        assertThatThrownBy(() -> inner.outerFactory(2, ID, ImmutableList.of()))
                .isInstanceOf(IllegalStateException.class)
                .hasMessage("Not an outer build join");

        var full = hashJoin(STRATEGY_COMPILER, 1, types, keys, output, Optional.empty(), Optional.empty(), true);
        for (JoinType joinType : ImmutableList.of(INNER, PROBE_OUTER)) {
            assertThatThrownBy(() -> probeFactory(full, 1, ID, joinType, keys, output))
                    .isInstanceOf(IllegalArgumentException.class)
                    .hasMessage("Unsupported join type: " + joinType);
        }
        for (List<Integer> channels : ImmutableList.of(ImmutableList.of(3), ImmutableList.of(0, 1, 4, 5))) {
            var unsupported = hashJoin(STRATEGY_COMPILER, 1, types, channels, output, Optional.empty(), Optional.empty(), true);
            assertThatThrownBy(() -> probeFactory(unsupported, 1, ID, FULL_OUTER, channels, output))
                    .isInstanceOf(IllegalArgumentException.class)
                    .hasMessage("Outer build join requires one to three keys of supported types");
        }
        assertThatThrownBy(() -> probeFactory(full, 1, ID, FULL_OUTER, ImmutableList.of(0, 0), output))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("Outer build join requires distinct probe key channels");
        var collector = JoinDomainCollector.create(task, new DynamicFilterConfig(), new TypeOperators(), ImmutableMap.of(FILTER, 2), types, ImmutableSet.of(), false, true);
        var dynamic = hashJoin(STRATEGY_COMPILER, 1, types, keys, output, collector, Optional.empty(), true);
        assertThatThrownBy(() -> probeFactory(dynamic, 1, ID, FULL_OUTER, keys, output))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("Full outer join does not support dynamic filters");

        // One driver emits the unmatched rows
        var join = hashJoin(STRATEGY_COMPILER, 1, ImmutableList.of(BIGINT, BIGINT), ImmutableList.of(0), ImmutableList.of(1), Optional.empty(), Optional.empty(), true);
        var outer = join.outerFactory(2, ID, ImmutableList.of(BIGINT));
        var result = new EndpointFactory<Sink>(3, ID, "Result", _ -> _ -> true);
        var first = TestingExchangeDriver.submit(scheduler, readers.addDriverContext(), outer, result, () -> {});
        first.assertBlocked(OPERATOR);
        var second = TestingExchangeDriver.submit(scheduler, readers.addDriverContext(), outer, result, () -> {});
        assertThatThrownBy(() -> second.done().get(10, SECONDS)).hasStackTraceContaining("Too many outer drivers");
        outer.close();
        result.close();
        join.noMoreProbes();
        build(join).awaitSuccess();
        first.awaitSuccess();
    }

    @Test
    void testProbeOuterAcrossOutputPages()
            throws Exception
    {
        // A miss before the duplicates puts the final match on the next output page.
        // The extra build row has a null key and must not match the null probe.
        Long[] keys = new Long[MAX_BATCH_SIZE + 1];
        Arrays.fill(keys, 0, MAX_BATCH_SIZE, 7L);
        Long[] values = new Long[keys.length];
        values[0] = 42L;
        var buildPage = new Page(createLongsBlock(values), createLongsBlock(keys), createLongSequenceBlock(0, keys.length));
        var source = exchangeBuild(SINGLE_DISTRIBUTION, 1, ImmutableList.of(), ImmutableList.of(), buildPage);
        var join = hashJoin(STRATEGY_COMPILER, 1, ImmutableList.of(BIGINT, BIGINT, BIGINT), 1, ImmutableList.of(2, 0));
        var probe = probeFactory(join, 1, ID, PROBE_OUTER, ImmutableList.of(1), ImmutableList.of(0));
        var input = new Page(createLongsBlock(10L, null, 12L), createLongsBlock(8L, 7L, null));

        record Result(Long probeValue, Long buildId, Long buildValue) {}

        List<Result> rows = new ArrayList<>();
        List<Integer> sizes = new ArrayList<>();
        var reader = read(probe, input, _ -> page -> {
            assertThat(page.channelCount()).isEqualTo(3);
            sizes.add(page.positionCount());
            for (int position = 0; position < page.positionCount(); position++) {
                rows.add(new Result(
                        (Long) BIGINT.getObjectValue(page.block(0), position),
                        (Long) BIGINT.getObjectValue(page.block(1), position),
                        (Long) BIGINT.getObjectValue(page.block(2), position)));
            }
            return true;
        }, () -> {});
        publishBuild(join, source, reader, ImmutableList.of((long) keys.length));
        join.noMoreProbes();
        assertReservation(0);

        assertThat(sizes).containsExactly(MAX_BATCH_SIZE, 2);
        List<Result> expected = new ArrayList<>();
        expected.add(new Result(10L, null, null));
        expected.add(new Result(12L, null, null));
        for (int id = 0; id < MAX_BATCH_SIZE; id++) {
            expected.add(new Result(null, (long) id, values[id]));
        }
        assertEqualsIgnoreOrder(rows, expected);
        var info = (JoinOperatorInfo) reader.driver().getOperatorStats().get(1).getInfo();
        assertThat(info.getJoinType()).isEqualTo(PROBE_OUTER);
        assertThat(info.getLookupSourcePositions()).hasValue(keys.length);
        assertThat(info.getLogHistogramProbes()[0]).isEqualTo(2);
    }

    @ParameterizedTest
    @CsvSource({"true, false", "true, true", "false, false", "false, true"})
    void testPayloadTypes(boolean packed, boolean spilled)
            throws Exception
    {
        // Rows pack any column whose blocks hold longs, ints or variable-width values, and give it back in blocks of its type
        var amount = createDecimalType(12, 2);
        var code = createCharType(8);
        ImmutableList.Builder<Type> typesBuilder = ImmutableList.<Type>builder()
                .add(BIGINT, amount, code, TIMESTAMP_MILLIS, REAL, DATE, DOUBLE, VARBINARY, createVarcharType(10), INTEGER, VARCHAR);
        // The last two of these columns hold only NULL
        Set<Integer> nullChannels = ImmutableSet.of(9, 10);
        if (!packed) {
            typesBuilder.add(createDecimalType(38, 2), SMALLINT, new ArrayType(BIGINT));
        }
        List<Type> types = typesBuilder.build();
        int buildRows = 600;
        PageBuilder pageBuilder = new PageBuilder(types);
        for (int row = 0; row < buildRows; row++) {
            pageBuilder.declarePosition();
            BIGINT.writeLong(pageBuilder.getBlockBuilder(0), row % 400);
            for (int channel = 1; channel < types.size(); channel++) {
                boolean isNull = nullChannels.contains(channel) || (row + channel) % 7 == 0;
                writeNativeValue(types.get(channel), pageBuilder.getBlockBuilder(channel), isNull ? null : payloadValue(types.get(channel), row));
            }
        }
        Page buildPage = pageBuilder.build();

        // The filter reads build columns through their types
        JoinFilterFunctionFactory filter = (_, _, pages) -> (buildPosition, _, _) -> {
            Block amounts = pages.getFirst().getBlock(1);
            Block codes = pages.getFirst().getBlock(2);
            return !amounts.isNull(buildPosition) && amount.getLong(amounts, buildPosition) % 2 == 0 &&
                    !codes.isNull(buildPosition) && !code.getSlice(codes, buildPosition).toStringUtf8().endsWith("4");
        };
        Multiset<List<Object>> expected = HashMultiset.create();
        boolean[] matched = new boolean[buildRows];
        int probeRows = 500;
        for (int id = 0; id < probeRows; id++) {
            boolean joined = false;
            for (int row = 0; row < buildRows; row++) {
                // The filter passes a row with an even amount and a code that does not end in 4, neither of them NULL
                boolean passesFilter = row % 2 == 0 && row % 10 != 4 && (row + 1) % 7 != 0 && (row + 2) % 7 != 0;
                if (row % 400 == id && passesFilter) {
                    joined = true;
                    matched[row] = true;
                    expected.add(outputRow((long) id, types, buildPage, row));
                }
            }
            if (!joined) {
                expected.add(outputRow((long) id, types, null, 0));
            }
        }
        for (int row = 0; row < buildRows; row++) {
            if (!matched[row]) {
                expected.add(outputRow(null, types, buildPage, row));
            }
        }

        var spilling = new SpillTask(SPILL_AT_BUDGET);
        int partitions = spilled ? 1 : 2;
        List<Integer> outputChannels = IntStream.range(0, types.size()).boxed().toList();
        var join = hashJoin(STRATEGY_COMPILER, partitions, types, ImmutableList.of(0), outputChannels, Optional.empty(), Optional.of(filter), ImmutableList.of(1, 2), true, Optional.of(spilling.storage));
        List<List<Object>> actual = Collections.synchronizedList(new ArrayList<>());
        Function<ExecutionContext, Sink> collect = _ -> page -> {
            for (int channel = 0; channel < types.size(); channel++) {
                assertThat(page.block(channel + 1).getUnderlyingValueBlock()).isInstanceOf(types.get(channel).getValueBlockType());
            }
            Page build = new Page(IntStream.rangeClosed(1, types.size()).mapToObj(page::block).toArray(Block[]::new));
            for (int position = 0; position < page.positionCount(); position++) {
                actual.add(outputRow((Long) BIGINT.getObjectValue(page.block(0), position), types, build, position));
            }
            return true;
        };
        var outer = join.outerFactory(2, ID, ImmutableList.of(BIGINT));
        var outerOutput = new EndpointFactory<>(3, ID, "Result", collect);
        List<TestingExchangeDriver> drivers = new ArrayList<>();
        drivers.add(TestingExchangeDriver.submit(scheduler, spilling.readers.addDriverContext(), outer, outerOutput, () -> {
            outer.close();
            outerOutput.close();
        }));
        var source = values(new Page(createLongSequenceBlock(0, probeRows)));
        var probe = join.probeFactory(1, ID, FULL_OUTER, ImmutableList.of(BIGINT), ImmutableList.of(0), ImmutableList.of(), ImmutableList.of(0));
        var output = new EndpointFactory<>(2, ID, "Result", collect);
        drivers.add(TestingExchangeDriver.submit(scheduler, spilling.readers.addDriverContext(), source, ImmutableList.of(probe), output, () -> {
            source.close();
            output.close();
            join.noMoreProbes();
        }));
        List<Page> buildPages = ImmutableList.of(buildPage.getRegion(0, 250), buildPage.getRegion(250, buildRows - 250));
        if (spilled) {
            buildSpilling(spilling, join, ImmutableList.of(buildPages), SpillTrigger.EVACUATE);
        }
        else {
            drivers.addAll(submitStagers(spilling.builders, spilling.task, join, buildPages, outputChannels));
            drivers.addAll(submitFinalizers(spilling.builders, join, partitions));
        }
        for (TestingExchangeDriver driver : drivers) {
            driver.awaitSuccess();
        }
        assertThat(HashMultiset.create(actual)).isEqualTo(expected);
        assertThat(join.hasSpilledOrEvicted()).isEqualTo(spilled);
        if (!spilled) {
            assertThat(join.usesSharedGather()).isEqualTo(packed);
        }
        spilling.assertReleased();
    }

    private static Object payloadValue(Type type, int row)
    {
        if (type.equals(REAL)) {
            return switch (row % 5) {
                // A NaN other than the one Java creates
                case 0 -> (long) 0x7FC0_0001;
                case 1 -> (long) floatToRawIntBits(-0.0f);
                default -> (long) floatToRawIntBits(row + 0.5f);
            };
        }
        if (type.equals(TIMESTAMP_MILLIS)) {
            return row * 1000L;
        }
        if (type.getJavaType() == long.class) {
            return (long) row;
        }
        if (type.getJavaType() == double.class) {
            return row + 0.5;
        }
        if (type.getJavaType() == Slice.class) {
            return switch (row % 5) {
                case 0 -> EMPTY_SLICE;
                case 1 -> utf8Slice("ab");
                default -> utf8Slice("value" + row);
            };
        }
        if (type.getJavaType() == Int128.class) {
            return Int128.valueOf(row);
        }
        return createLongsBlock((long) row, null);
    }

    // The probe id, then the build columns, NULL without a build page. A REAL is its bits, as all NaN are equal.
    private static List<Object> outputRow(Long probeId, List<Type> types, @Nullable Page build, int position)
    {
        List<Object> row = new ArrayList<>();
        row.add(probeId);
        for (int channel = 0; channel < types.size(); channel++) {
            Type type = types.get(channel).equals(REAL) ? INTEGER : types.get(channel);
            row.add(build == null ? null : type.getObjectValue(build.getBlock(channel), position));
        }
        return row;
    }

    private enum WideGather
    {
        OUTPUT,
        UNMATCHED,
        // An ARRAY output column keeps the rows from being packed, so their pages are built through block builders
        UNMATCHED_NOT_PACKED,
    }

    @ParameterizedTest
    @EnumSource(WideGather.class)
    void testWideBuildValuesGatherWithinPageLimit(WideGather gather)
            throws Exception
    {
        // Each build value is half an output page, so the second fills a page: an output page
        // holds two rows, then one
        int half = DEFAULT_MAX_PAGE_SIZE_IN_BYTES / 2;
        List<Type> types = ImmutableList.of(BIGINT, VARCHAR);
        Page buildPage = new Page(createLongRepeatBlock(7, 3), createStringsBlock("a".repeat(half), "b".repeat(half), "c".repeat(half)));
        List<Integer> sizes = new ArrayList<>();
        List<String> lastLetters = new ArrayList<>();
        Function<ExecutionContext, Sink> collect = _ -> page -> {
            sizes.add(page.positionCount());
            Block values = page.block(gather == WideGather.OUTPUT ? 0 : 1);
            for (int position = 0; position < page.positionCount(); position++) {
                lastLetters.add(VARCHAR.getSlice(values, position).toStringUtf8().substring(half - 1));
            }
            return true;
        };
        switch (gather) {
            case OUTPUT -> {
                var join = hashJoin(STRATEGY_COMPILER, 1, types, 0, ImmutableList.of(1));
                build(join, buildPage).awaitSuccess();
                read(probeFactory(join, 1, ID, 0, ImmutableList.of()), new Page(createLongsBlock(7)), collect, join::noMoreProbes).awaitSuccess();
            }
            case UNMATCHED, UNMATCHED_NOT_PACKED -> {
                List<Integer> outputChannels = ImmutableList.of(1);
                if (gather == WideGather.UNMATCHED_NOT_PACKED) {
                    var arrayType = new ArrayType(BIGINT);
                    types = ImmutableList.of(BIGINT, VARCHAR, arrayType);
                    buildPage = buildPage.appendColumn(RunLengthEncodedBlock.create(arrayType, null, buildPage.getPositionCount()));
                    outputChannels = ImmutableList.of(1, 2);
                }
                var join = hashJoin(STRATEGY_COMPILER, 1, types, ImmutableList.of(0), outputChannels, Optional.empty(), Optional.empty(), true);
                var outer = join.outerFactory(2, ID, ImmutableList.of(BIGINT));
                var output = new EndpointFactory<>(3, ID, "Result", collect);
                var outerDriver = TestingExchangeDriver.submit(scheduler, readers.addDriverContext(), outer, output, () -> {
                    outer.close();
                    output.close();
                });
                build(join, buildPage).awaitSuccess();
                var probe = probeFactory(join, 1, ID, FULL_OUTER, ImmutableList.of(0), ImmutableList.of(0));
                read(probe, new Page(createLongsBlock(8)), _ -> _ -> true, join::noMoreProbes).awaitSuccess();
                outerDriver.awaitSuccess();
            }
        }
        assertThat(sizes).containsExactly(2, 1);
        assertThat(lastLetters).containsExactlyInAnyOrder("a", "b", "c");
        assertReservation(0);
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void testRepeatedNullProbeOuter(boolean cancel)
            throws Exception
    {
        var join = hashJoin(STRATEGY_COMPILER, 1, ImmutableList.of(BIGINT, BIGINT), 0, ImmutableList.of(1));
        var builder = build(join, BUILD);
        builder.awaitSuccess();
        long retained = output(builder).outputDataSize();
        String payload = "x".repeat(DEFAULT_MAX_PAGE_SIZE_IN_BYTES);
        var input = new Page(createStringsBlock(payload + "a", payload + "b"), RunLengthEncodedBlock.create(BIGINT, null, 2));
        var probe = probeFactory(join, 1, ID, PROBE_OUTER, ImmutableList.of(1), ImmutableList.of(0));
        var credit = SettableFuture.<Void>create();
        List<Page> pages = new ArrayList<>();
        var reader = read(probe, input, context -> batch -> context.emitCopy(page -> {
            pages.add(page);
            context.await(credit, OUTPUT);
            return true;
        }, batch), join::noMoreProbes);
        reader.assertBlocked(OUTPUT);
        try {
            var operators = reader.driver().getV2Accounting().operators();
            assertThat(operators.getFirst().operatorMemory().primarySlotBytesOpaque()).isEqualTo(input.getRetainedSizeInBytes());
            // The cursor is between rows (deferred builder reset) and still owns the one-entry RLE
            // lookup cache; the sink detaches an independent copy via emitCopy.
            long cursor = sizeOfLongArray(1) + cursorBytes(1, 1);
            long emitCopy = pages.getFirst().getRetainedSizeInBytes();
            assertThat(operators.get(1).operatorMemory().primarySlotBytesOpaque()).isZero();
            assertThat(operators.get(1).operatorMemory().usedBytesOpaque()).isEqualTo(cursor);
            assertThat(operators.get(2).operatorMemory().emitSlotBytesOpaque()).isEqualTo(emitCopy);
            assertReservation(retained + input.getRetainedSizeInBytes() + cursor + emitCopy);
        }
        finally {
            if (cancel) {
                cancel(reader);
                assertThat(credit.isDone()).isFalse();
            }
            else {
                credit.set(null);
                reader.awaitSuccess();
            }
        }
        assertReservation(0);
        assertThat(pages).hasSize(cancel ? 1 : 2);
        for (Page page : pages) {
            assertThat(page.getPositionCount()).isOne();
            assertThat(page.getBlock(1).isNull(0)).isTrue();
        }
        assertThat(VARCHAR.getSlice(pages.getFirst().getBlock(0), 0)).isEqualTo(utf8Slice(payload + "a"));
        if (!cancel) {
            assertThat(VARCHAR.getSlice(pages.getLast().getBlock(0), 0)).isEqualTo(utf8Slice(payload + "b"));
        }
    }

    @ParameterizedTest
    @CsvSource({"INNER, true", "INNER, false", "PROBE_OUTER, true", "PROBE_OUTER, false"})
    void testEmptyBuild(JoinType joinType, boolean shortCircuit)
            throws Exception
    {
        var session = Session.builder(TEST_SESSION).setSystemProperty(JOIN_SHORT_CIRCUIT_ENABLED, Boolean.toString(shortCircuit)).build();
        var context = V2DriverHarness.v2TaskContext(directExecutor(), executor, session);
        HashJoin join = join(1);
        var empty = values();
        var build = join.buildFactory(1, ID);
        TestingExchangeDriver.submit(scheduler, context.addPipelineContext(0, true, false, false).addDriverContext(), empty, build, () -> {
            empty.close();
            build.close();
        }).awaitSuccess();

        var probe = probeFactory(join, 1, ID, joinType, ImmutableList.of(1), ImmutableList.of(0));
        var input = values(PROBE, new Page(createLongsBlock(14, 15), createLongsBlock(8L, null)));
        List<Long> rows = new ArrayList<>();
        var output = new EndpointFactory<Sink>(2, ID, "Result", _ -> page -> {
            for (int position = 0; position < page.positionCount(); position++) {
                assertThat(page.block(1).isNull(position)).isTrue();
                assertThat(page.block(2).isNull(position)).isTrue();
                rows.add(BIGINT.getLong(page.block(0), position));
            }
            return true;
        });
        var reader = TestingExchangeDriver.submit(scheduler, context.addPipelineContext(1, true, true, true).addDriverContext(), input, ImmutableList.of(probe), output, () -> {
            input.close();
            output.close();
            join.noMoreProbes();
        });
        reader.awaitSuccess();
        var info = (JoinOperatorInfo) reader.driver().getOperatorStats().get(1).getInfo();
        assertThat(info.getJoinType()).isEqualTo(joinType);
        assertThat(info.getLookupSourcePositions()).hasValue(0);
        boolean stopped = joinType == INNER && shortCircuit;
        assertThat(reader.driver().getV2Accounting().operators().getFirst().outputPositions()).isEqualTo(stopped ? 0 : 6);
        assertThat(info.getTotalProbes()).isEqualTo(stopped ? 0 : 2);
        if (joinType == PROBE_OUTER) {
            assertThat(rows).containsExactly(10L, 11L, 12L, 13L, 14L, 15L);
        }
        else {
            assertThat(rows).isEmpty();
        }
        assertThat(context.getMemoryReservation().toBytes()).isZero();
        assertThat(context.getQueryContext().getMemoryPool().getReservedBytes()).isZero();
    }

    private enum ProbeEnd
    {
        EMPTY,
        CANCEL,
        FAIL,
    }

    @ParameterizedTest
    @EnumSource(ProbeEnd.class)
    void testPartitionedAbandonment(ProbeEnd end)
            throws Exception
    {
        var join = filteredJoin(false, 1);
        var build = join.buildFactory(1, ID);
        var keyReady = SettableFuture.<Void>create();
        var source = source(0, context -> () -> {
            context.await(keyReady, SOURCE);
            return null;
        });
        var publisher = TestingExchangeDriver.submit(scheduler, builders.addDriverContext(), source, build, () -> {
            source.close();
            build.close();
        });
        publisher.assertBlocked(SOURCE);
        emptyProbe(join, () -> {}).awaitSuccess();
        publisher.assertBlocked(SOURCE);
        assertThat(domains()).isEmpty();

        if (end == ProbeEnd.EMPTY) {
            emptyProbe(join, join::noMoreProbes).awaitSuccess();
            assertThatThrownBy(() -> publisher.done().get(10, SECONDS)).hasCauseInstanceOf(DownstreamFinishedException.class);
            assertThat(domains()).isEqualTo(ImmutableMap.of(FILTER, Domain.none(BIGINT)));
            return;
        }
        var pending = SettableFuture.<Void>create();
        var probeSource = new EndpointFactory<Source>(0, ID, "Probe", context -> _ -> context.await(pending, SOURCE));
        var probe = probeFactory(join, 1, ID, 1, ImmutableList.of(0));
        var result = new EndpointFactory<Sink>(2, ID, "Result", _ -> _ -> true);
        var reader = TestingExchangeDriver.submit(scheduler, readers.addDriverContext(), probeSource, ImmutableList.of(probe), result, () -> {
            probeSource.close();
            result.close();
            join.noMoreProbes();
        });
        reader.assertBlocked(SOURCE);
        if (end == ProbeEnd.CANCEL) {
            cancel(reader);
        }
        else {
            var failure = new IllegalStateException("probe failed");
            pending.setException(failure);
            assertThatThrownBy(() -> reader.done().get(10, SECONDS)).cause().isSameAs(failure);
        }
        cancel(publisher);
        assertThat(domains()).isEmpty();
    }

    private enum CollectorGrant
    {
        INITIAL,
        LAST_PAGE,
        CANCEL,
    }

    @ParameterizedTest
    @EnumSource(CollectorGrant.class)
    void testFilterOnlyMemory(CollectorGrant grant)
            throws Exception
    {
        var join = filteredJoin(true, 1);
        // A probe stopped before it finished, as under a LIMIT, leaves the build to run for its filter alone
        var stopped = read(probeFactory(join, 1, ID, 1, ImmutableList.of(0)), PROBE, _ -> _ -> true, join::noMoreProbes);
        stopped.assertBlocked(OPERATOR);
        cancel(stopped);
        var build = join.buildFactory(1, ID);
        var pool = task.getQueryContext().getMemoryPool();
        var pressure = task.aggregateUserMemoryContext().newLocalMemoryContext("other");
        var input = new Page(RunLengthEncodedBlock.create(BIGINT, 100L, 1024), createLongSequenceBlock(0, 1024));
        var reads = new AtomicInteger();
        var source = source(0, context -> () -> {
            var memory = context.localMemoryContext();
            if (reads.getAndIncrement() > 0) {
                memory.setBytes(0);
                return null;
            }
            memory.setBytes(input.getRetainedSizeInBytes());
            context.waitForMemory();
            if (grant != CollectorGrant.INITIAL) {
                pressure.setBytes(pool.getFreeBytes() - 1);
            }
            return input;
        });
        if (grant == CollectorGrant.INITIAL) {
            pressure.setBytes(pool.getFreeBytes() - 1);
        }
        var publisher = TestingExchangeDriver.submit(scheduler, builders.addDriverContext(), source, build, () -> {
            source.close();
            build.close();
        });
        try {
            publisher.assertBlocked(MEMORY);
            assertThat(reads).hasValue(grant == CollectorGrant.INITIAL ? 0 : 2);
            assertThat(domains()).isEmpty();
            long shardBytes = output(publisher).operatorMemory().usedBytesOpaque();
            assertThat(shardBytes).isPositive();
            assertReservation(pressure.getBytes() + shardBytes);
            if (grant == CollectorGrant.CANCEL) {
                cancel(publisher);
                assertReservation(pressure.getBytes());
                assertThat(domains()).isEmpty();
            }
            else {
                pressure.close();
                publisher.awaitSuccess();
                assertThat(output(publisher).outputDataSize()).isZero();
                assertThat(domains().get(FILTER).includesNullableValue(1023L)).isTrue();
            }
        }
        finally {
            pressure.close();
        }
    }

    @ParameterizedTest
    @ValueSource(ints = {0, 1})
    void testLocalBuildWaitsForSynchronousDelivery(int lastPartition)
            throws Exception
    {
        var key = new Symbol(BIGINT, "probe_key");
        var column = new TestingColumnHandle("probe_key");
        var filters = task.getLocalDynamicFiltersCollector();
        filters.register(ImmutableSet.of(FILTER));
        DynamicFilter filter = filters.createDynamicFilter(
                ImmutableList.of(new DynamicFilters.Descriptor(FILTER, key.toSymbolReference())),
                ImmutableMap.of(key, column),
                PLANNER_CONTEXT);
        List<Type> types = ImmutableList.of(BIGINT);
        var collector = JoinDomainCollector.create(task, new DynamicFilterConfig(), new TypeOperators(), ImmutableMap.of(FILTER, 0), types, ImmutableSet.of(FILTER), true, false);
        var join = hashJoin(STRATEGY_COMPILER, 2, types, 0, ImmutableList.of(), collector);
        var build = join.buildFactory(1, ID);
        var ready = join.localBuildReady();
        // Cancelling one waiter must not cancel the shared signal.
        join.localBuildReady().cancel(false);
        assertThat(ready.isDone()).isFalse();

        var empty = source(1 - lastPartition, _ -> () -> null);
        TestingExchangeDriver.submit(scheduler, builders.addDriverContext(), empty, build, empty::close).awaitSuccess();
        assertThat(ready.isDone()).isFalse();
        assertThat(filter.isComplete()).isFalse();

        // Hold the final shard inside its synchronous local consumer. The
        // predicate has changed but the call to Shard.finish has not returned.
        var release = SettableFuture.<Void>create();
        var callback = new AtomicReference<CompletableFuture<Void>>();
        var input = source(lastPartition, context -> {
            callback.set(filter.isBlocked().thenRun(() -> context.await(release, OPERATOR)));
            var pages = ImmutableList.of(new Page(createLongsBlock(7))).iterator();
            return () -> {
                if (!pages.hasNext()) {
                    return null;
                }
                Page page = pages.next();
                context.localMemoryContext().setBytes(page.getRetainedSizeInBytes());
                context.waitForMemory();
                return page;
            };
        });
        var last = TestingExchangeDriver.submit(scheduler, builders.addDriverContext(), input, build, () -> {
            input.close();
            build.close();
        });
        last.assertBlocked(OPERATOR);
        assertThat(filter.getCurrentPredicate()).isEqualTo(TupleDomain.withColumnDomains(ImmutableMap.of(column, Domain.singleValue(BIGINT, 7L))));
        assertThat(callback.get()).isNotDone();
        assertThat(ready.isDone()).isFalse();
        assertThat(output(last).outputDataSize()).isZero();

        release.set(null);
        ready.get(10, SECONDS);
        assertThat(callback.get()).isCompleted();
        last.awaitSuccess();
        assertThat(domains()).isEqualTo(ImmutableMap.of(FILTER, Domain.singleValue(BIGINT, 7L)));
        join.noMoreProbes();
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void testBuildAbortedBeforeScanWait(boolean cancel)
            throws Exception
    {
        var join = filteredJoin(true, 1);
        var build = join.buildFactory(1, ID);
        var pending = SettableFuture.<Void>create();
        var input = source(0, context -> () -> {
            context.await(pending, SOURCE);
            return null;
        });
        var publisher = TestingExchangeDriver.submit(scheduler, builders.addDriverContext(), input, build, () -> {
            input.close();
            build.close();
        });
        publisher.assertBlocked(SOURCE);
        if (cancel) {
            cancel(publisher);
        }
        else {
            var failure = new IllegalStateException("build failed");
            pending.setException(failure);
            assertThatThrownBy(() -> publisher.done().get(10, SECONDS)).cause().isSameAs(failure);
        }
        assertThat(domains()).isEmpty();
        var ready = join.localBuildReady();
        assertThat(ready.isCancelled()).isTrue();
        var scan = new EndpointFactory<Source>(0, ID, "WaitingScan", context -> _ -> {
            context.await(ready, OPERATOR);
            throw new AssertionError("Opened scan after build was aborted");
        });
        var result = new EndpointFactory<Sink>(2, ID, "Result", _ -> _ -> true);
        var probe = probeFactory(join, 1, ID, 0, ImmutableList.of(0));
        var reader = TestingExchangeDriver.submit(scheduler, readers.addDriverContext(), scan, ImmutableList.of(probe), result, () -> {
            scan.close();
            result.close();
            join.noMoreProbes();
        });
        assertThatThrownBy(() -> reader.done().get(10, SECONDS)).hasCauseInstanceOf(CancellationException.class);
    }

    @Test
    void testScanFeedingStoppedProbeEndsAfterBuild()
            throws Exception
    {
        // A scan feeds the probe through a local exchange and waits for the build. A LIMIT stops the
        // probe reader first, and the scan wakes only once the build has finished with no probe left.
        var join = filteredJoin(false, 1);
        var exchange = exchange(SINGLE_DISTRIBUTION, 1, ImmutableList.of(), ImmutableList.of());
        var scanInput = new EndpointFactory<Source>(0, ID, "WaitingScan", context -> _ -> {
            context.await(join.localBuildReady(), OPERATOR);
            throw new AssertionError("Opened scan after its readers stopped");
        });
        var scanOutput = LocalExchangeEndpoints.sink(1, ID, exchange, identity());
        try (var scans = FairScheduler.newInstance(1)) {
            var scan = TestingExchangeDriver.submit(scans, task.addPipelineContext(2, true, true, false).addDriverContext(), scanInput, scanOutput, () -> {
                scanInput.close();
                scanOutput.close();
            });
            scan.assertBlocked(OPERATOR);

            var limitReached = SettableFuture.<Void>create();
            var probeInput = LocalExchangeEndpoints.source(0, ID, exchange);
            var probeOutput = new EndpointFactory<Sink>(2, ID, "Limit", context -> new Sink()
            {
                @Override
                public void start()
                {
                    context.control().stopWhen(limitReached);
                }

                @Override
                public boolean emit(Batch batch)
                {
                    throw new AssertionError("Probe emitted before the build finished");
                }
            });
            var probe = TestingExchangeDriver.submit(scheduler, readers.addDriverContext(), probeInput, ImmutableList.of(probeFactory(join, 1, ID, 1, ImmutableList.of(0))), probeOutput, () -> {
                probeInput.close();
                probeOutput.close();
                join.noMoreProbes();
            });
            probe.assertBlocked(SOURCE);

            var release = SettableFuture.<Void>create();
            var pages = ImmutableList.of(BUILD).iterator();
            var buildInput = source(0, context -> () -> {
                context.await(release, SOURCE);
                return pages.hasNext() ? pages.next() : null;
            });
            var build = join.buildFactory(1, ID);
            var builder = TestingExchangeDriver.submit(scheduler, builders.addDriverContext(), buildInput, build, () -> {
                buildInput.close();
                build.close();
            });
            builder.assertBlocked(SOURCE);

            // The stopped reader finishes the exchange, but the scan's wakeup waits for its scheduler
            scans.pause();
            limitReached.set(null);
            assertThatThrownBy(() -> probe.done().get(10, SECONDS)).hasCauseInstanceOf(DownstreamFinishedException.class);
            release.set(null);
            builder.awaitSuccess();
            assertThat(join.localBuildReady().isDone()).isTrue();

            // The scan stops cleanly instead of failing on the build
            scans.resume();
            assertThatThrownBy(() -> scan.done().get(10, SECONDS)).cause()
                    .isInstanceOf(DownstreamFinishedException.class)
                    .hasNoSuppressedExceptions();
            assertThat(scan.driver().getMemoryUsage()).isZero();
        }
        assertReservation(0);
    }

    private HashJoin filteredJoin(boolean replicated, int partitions)
    {
        List<Type> types = ImmutableList.of(BIGINT, BIGINT);
        var collector = JoinDomainCollector.create(task, new DynamicFilterConfig(), new TypeOperators(), ImmutableMap.of(FILTER, 1), types, ImmutableSet.of(), replicated, partitions == 1);
        return hashJoin(STRATEGY_COMPILER, partitions, types, 1, ImmutableList.of(0), collector);
    }

    private Map<DynamicFilterId, Domain> domains()
    {
        return task.getCurrentDynamicFilterDomains().getDynamicFilterDomains();
    }

    private TestingExchangeDriver emptyProbe(HashJoin join, Runnable bound)
    {
        var probe = probeFactory(join, 1, ID, 1, ImmutableList.of(0));
        var source = values();
        var output = new EndpointFactory<Sink>(2, ID, "Result", _ -> _ -> true);
        return TestingExchangeDriver.submit(scheduler, readers.addDriverContext(), source, ImmutableList.of(probe), output, () -> {
            source.close();
            output.close();
            bound.run();
        });
    }

    private static void cancel(TestingExchangeDriver driver)
            throws Exception
    {
        driver.owner().get(10, SECONDS).cancel();
        assertThatThrownBy(() -> driver.done().get(10, SECONDS)).hasCauseInstanceOf(CancellationException.class);
        assertThat(driver.driver().isFullyBlocked()).isFalse();
        assertThat(driver.driver().getMemoryUsage()).isZero();
    }

    private static HashJoin join(int partitions)
    {
        return hashJoin(STRATEGY_COMPILER, partitions, ImmutableList.of(BIGINT, BIGINT), 0, ImmutableList.of(1, 0));
    }

    private static EndpointFactory<Source> values(Page... pages)
    {
        return ValuesSource.createOperatorFactory(0, ID, ImmutableList.copyOf(pages));
    }

    private static EndpointFactory<Source> source(int partition, Function<ExecutionContext, Supplier<Page>> factory)
    {
        return new EndpointFactory<>(0, ID, "Partition", context -> new Source()
        {
            private final Supplier<Page> pages = factory.apply(context);

            @Override
            public OptionalInt localPartition()
            {
                return OptionalInt.of(partition);
            }

            @Override
            public void produce(OperatorOutput output)
            {
                while (true) {
                    Page page = pages.get();
                    if (page == null || !output.emitPage(page)) {
                        return;
                    }
                    context.checkpoint();
                }
            }
        });
    }

    private LocalExchange exchange(PartitioningHandle distribution, int partitions, List<Integer> channels, List<Type> keyTypes)
    {
        return new LocalExchange(
                new PartitionFunctionProvider(HASH_COMPILER, CatalogServiceProvider.fail()),
                task.getSession(),
                partitions,
                distribution,
                OptionalInt.empty(),
                channels,
                keyTypes,
                DataSize.of(1, MEGABYTE),
                task.aggregateUserMemoryContext(),
                HASH_COMPILER,
                DataSize.of(32, MEGABYTE),
                () -> task.getMemoryReservation().toBytes());
    }

    private EndpointFactory<Source> exchangeBuild(PartitioningHandle distribution, int partitions, List<Integer> channels, List<Type> keyTypes, Page... pages)
            throws Exception
    {
        var exchange = exchange(distribution, partitions, channels, keyTypes);
        var source = LocalExchangeEndpoints.source(0, ID, exchange);
        var writer = LocalExchangeEndpoints.sink(1, ID, exchange, identity());
        var input = values(pages);
        TestingExchangeDriver.submit(scheduler, task.addPipelineContext(2, true, false, false).addDriverContext(), input, writer, () -> {
            input.close();
            writer.close();
        }).awaitSuccess();
        return source;
    }

    private TestingExchangeDriver build(HashJoin join, Page... pages)
    {
        var input = values(pages);
        var build = join.buildFactory(1, ID);
        return TestingExchangeDriver.submit(scheduler, builders.addDriverContext(), input, build, () -> {
            input.close();
            build.close();
        });
    }

    private TestingExchangeDriver read(OperatorFactory probe, Page page, Function<ExecutionContext, Sink> factory, Runnable bound)
    {
        var input = values(page);
        var output = new EndpointFactory<>(2, ID, "Result", factory);
        return TestingExchangeDriver.submit(scheduler, readers.addDriverContext(), input, ImmutableList.of(probe), output, () -> {
            input.close();
            output.close();
            bound.run();
        });
    }

    private static long count(Map<String, Metric<?>> metrics, String name)
    {
        return metrics.containsKey(name) ? ((LongCount) metrics.get(name)).getTotal() : 0;
    }

    private static V2OperatorStats output(TestingExchangeDriver driver)
    {
        return driver.driver().getV2Accounting().operators().getLast();
    }

    private void assertReservation(long bytes)
    {
        assertThat(task.getMemoryReservation().toBytes()).isEqualTo(bytes);
        assertThat(task.getQueryContext().getMemoryPool().getReservedBytes()).isEqualTo(bytes);
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void testOwnedBytesUnchangedAcrossConsecutivePages(boolean batch)
            throws Exception
    {
        var nulls = createLongsBlock((Long) null);
        var join = hashJoin(STRATEGY_COMPILER, 1, nCopies(3, BIGINT), 0, ImmutableList.of(1, 2));
        build(join, new Page(createLongsBlock(7), nulls, nulls)).awaitSuccess();
        OperatorFactory probe = probeFactory(join, 1, ID, 0, ImmutableList.of(1));

        List<Long> observed = new ArrayList<>();
        var expected = new AtomicLong(-1);
        var input = values(
                new Page(createLongsBlock(7, 7), createLongsBlock(10, 20)),
                new Page(createLongsBlock(7, 7), createLongsBlock(30, 40)),
                new Page(createLongsBlock(7, 7), createLongsBlock(50, 60)));
        var output = new EndpointFactory<Sink>(2, ID, "Result", context -> {
            if (batch) {
                return batchPage -> {
                    assertThat(batchPage.block(1)).isInstanceOf(RunLengthEncodedBlock.class);
                    expected.compareAndSet(-1, cursorBytes(2, 2));
                    observed.add(context.driverContext().getV2Accounting().operators().get(1).operatorMemory().usedBytesOpaque());
                    return true;
                };
            }
            return batchPage -> context.emitCopy(page -> {
                assertThat(page.getBlock(1)).isInstanceOf(RunLengthEncodedBlock.class);
                expected.compareAndSet(-1, cursorBytes(2, 2) + page.getRetainedSizeInBytes());
                observed.add(
                        context.driverContext().getV2Accounting().operators().get(1).operatorMemory().usedBytesOpaque()
                                + context.operatorMemory().emitSlotBytesOpaque());
                return true;
            }, batchPage);
        });
        TestingExchangeDriver.submit(scheduler, readers.addDriverContext(), input, ImmutableList.of(probe), output, () -> {
            input.close();
            output.close();
            join.noMoreProbes();
        }).awaitSuccess();

        assertThat(observed).containsExactly(expected.get(), expected.get(), expected.get());
        assertReservation(0);
    }

    @Test
    void testProbeDoesNotWalkRetainedBytesForEachPart()
            throws Exception
    {
        var nulls = createLongsBlock((Long) null);
        var join = hashJoin(STRATEGY_COMPILER, 1, nCopies(3, BIGINT), 0, ImmutableList.of(1, 2));
        build(join, new Page(createLongsBlock(7), nulls, nulls)).awaitSuccess();
        var probe = probeFactory(join, 1, ID, 0, ImmutableList.of(1));
        ValueBlock guarded = failingRetentionBlock(createLongsBlock(10, 20), new IllegalStateException("retainedBytesForEachPart must not run"));
        List<Long> ids = new ArrayList<>();
        var input = values(new Page(createLongsBlock(7, 7), guarded));
        var output = new EndpointFactory<Sink>(2, ID, "Result", _ -> batch -> {
            Block col = batch.block(0);
            for (int i = 0; i < batch.positionCount(); i++) {
                ids.add(BIGINT.getLong(col, i));
                assertThat(batch.block(1).isNull(i)).isTrue();
                assertThat(batch.block(2).isNull(i)).isTrue();
            }
            return true;
        });
        TestingExchangeDriver.submit(scheduler, readers.addDriverContext(), input, ImmutableList.of(probe), output, () -> {
            input.close();
            output.close();
            join.noMoreProbes();
        }).awaitSuccess();
        assertThat(ids).containsExactly(10L, 20L);
        assertReservation(0);
    }

    @Test
    void testFullOuterZeroBuildOutputsMarksVisited()
            throws Exception
    {
        // FULL_OUTER with zero build output columns must still call LookupSource.appendTo
        // so OuterPositionTracker marks matched build rows visited.
        var join = hashJoin(STRATEGY_COMPILER, 1, ImmutableList.of(BIGINT), ImmutableList.of(0), ImmutableList.of(), Optional.empty(), Optional.empty(), true);
        build(join, new Page(createLongsBlock(7, 9))).awaitSuccess();
        var probe = probeFactory(join, 1, ID, FULL_OUTER, ImmutableList.of(0), ImmutableList.of(1));
        var outer = join.outerFactory(2, ID, ImmutableList.of(BIGINT));
        List<Long> probed = new ArrayList<>();
        read(probe, new Page(createLongsBlock(7, 8), createLongsBlock(10, 20)), _ -> page -> {
            for (int i = 0; i < page.positionCount(); i++) {
                probed.add(BIGINT.getLong(page.block(0), i));
            }
            return true;
        }, join::noMoreProbes).awaitSuccess();
        var outerRows = new AtomicInteger();
        var sink = new EndpointFactory<Sink>(3, ID, "Outer", _ -> page -> {
            assertThat(page.channelCount()).isOne();
            for (int i = 0; i < page.positionCount(); i++) {
                assertThat(page.block(0).isNull(i)).isTrue();
                outerRows.incrementAndGet();
            }
            return true;
        });
        TestingExchangeDriver.submit(scheduler, readers.addDriverContext(), outer, ImmutableList.of(), sink, () -> {
            outer.close();
            sink.close();
        }).awaitSuccess();
        assertThat(probed).containsExactly(10L, 20L);
        // Only build key 9 was unmatched; key 7 must not reappear as an unmatched build row.
        assertThat(outerRows).hasValue(1);
        assertReservation(0);
    }

    @Test
    void testRleSingleRowRepeatEmptyBuildNullRunAndYieldReentry()
            throws Exception
    {
        // 1. RLE single-build-row match uses Batch.Column.singleRow (RLE in Sink).
        var single = hashJoin(STRATEGY_COMPILER, 1, ImmutableList.of(BIGINT, BIGINT), 0, ImmutableList.of(1));
        build(single, new Page(createLongsBlock(7), createLongsBlock(42))).awaitSuccess();
        var singleInput = values(new Page(createLongsBlock(1, 2, 3), RunLengthEncodedBlock.create(BIGINT, 7L, 3)));
        var singleBuildBlocks = new ArrayList<Block>();
        var singleSink = new EndpointFactory<Sink>(2, ID, "Result", _ -> batch -> {
            singleBuildBlocks.add(batch.block(1));
            assertThat(batch.positionCount()).isEqualTo(3);
            for (int i = 0; i < 3; i++) {
                assertThat(BIGINT.getLong(batch.block(0), i)).isEqualTo(i + 1L);
                assertThat(BIGINT.getLong(batch.block(1), i)).isEqualTo(42L);
            }
            return true;
        });
        TestingExchangeDriver.submit(scheduler, readers.addDriverContext(), singleInput, ImmutableList.of(probeFactory(single, 1, ID, 1, ImmutableList.of(0))), singleSink, () -> {
            singleInput.close();
            singleSink.close();
            single.noMoreProbes();
        }).awaitSuccess();
        assertThat(singleBuildBlocks).singleElement().isInstanceOf(RunLengthEncodedBlock.class);

        // 2. Empty-build PROBE_OUTER skips loading the probe key and emits Batch.Column.nullRun.
        var emptyOuter = hashJoin(STRATEGY_COMPILER, 1, ImmutableList.of(BIGINT, BIGINT), 0, ImmutableList.of(1));
        build(emptyOuter).awaitSuccess();
        var keyLoaded = new AtomicBoolean();
        var emptySource = new EndpointFactory<Source>(0, ID, "Reader", _ -> output -> {
            Batch batch = Batch.source(3, 2, _ -> false, channel -> {
                if (channel == 1) {
                    keyLoaded.set(true);
                    throw new AssertionError("Empty outer build must not load probe key");
                }
                return createLongsBlock(10, 20, 30);
            });
            try {
                assertThat(output.emitFinal(batch)).isTrue();
            }
            finally {
                batch.release();
            }
        });
        var emptySink = new EndpointFactory<Sink>(2, ID, "Result", _ -> batch -> {
            assertThat(batch.positionCount()).isEqualTo(3);
            assertThat(batch.block(1)).isInstanceOf(RunLengthEncodedBlock.class);
            assertThat(batch.block(1).isNull(0)).isTrue();
            return true;
        });
        TestingExchangeDriver.submit(scheduler, readers.addDriverContext(), emptySource, ImmutableList.of(probeFactory(emptyOuter, 1, ID, PROBE_OUTER, ImmutableList.of(1), ImmutableList.of(0))), emptySink, () -> {
            emptySource.close();
            emptySink.close();
            emptyOuter.noMoreProbes();
        }).awaitSuccess();
        assertThat(keyLoaded).isFalse();

        // 3. Re-entry after isFull() in PROBE_OUTER with MAX_BATCH_SIZE+1 unmatched rows emits
        //    each unmatched row once (no duplicate null) and records exact probe histogram.
        int unmatched = MAX_BATCH_SIZE + 1;
        var fullOuter = hashJoin(STRATEGY_COMPILER, 1, ImmutableList.of(BIGINT, BIGINT), 0, ImmutableList.of(1));
        build(fullOuter, new Page(createLongsBlock(-1L), createLongsBlock(1))).awaitSuccess();
        var outerRows = new AtomicInteger();
        var outerDriver = read(
                probeFactory(fullOuter, 1, ID, PROBE_OUTER, ImmutableList.of(0), ImmutableList.of(0)),
                new Page(createLongSequenceBlock(0, unmatched)),
                _ -> page -> {
                    for (int i = 0; i < page.positionCount(); i++) {
                        assertThat(page.block(1).isNull(i)).isTrue();
                        outerRows.incrementAndGet();
                    }
                    return true;
                },
                fullOuter::noMoreProbes);
        outerDriver.awaitSuccess();
        assertThat(outerRows).hasValue(unmatched);
        var info = (JoinOperatorInfo) outerDriver.driver().getOperatorStats().get(1).getInfo();
        assertThat(info.getLogHistogramProbes()[0]).isEqualTo(unmatched);
        assertReservation(0);
    }

    @Test
    void testCompactFilterOrderLazyPayloadAndRepeatedProbeKey()
            throws Exception
    {
        // Build [x(0), y(1), threshold(2), id(3)]. Probe [payload(0), a(1), b(2), key(3)].
        // Repeated probe key (key = x AND key = y) with asymmetric out-of-order filter (b - a > threshold).
        var a = new Symbol(BIGINT, "a");
        var b = new Symbol(BIGINT, "b");
        var threshold = new Symbol(BIGINT, "threshold");
        var coercion = getCharVarcharCoercion(TEST_SESSION);
        var subtract = PLANNER_CONTEXT.getMetadata().resolveOperator(coercion, SUBTRACT, ImmutableList.of(BIGINT, BIGINT));
        var predicate = comparison(GREATER_THAN, call(subtract, b.toSymbolReference(), a.toSymbolReference()), threshold.toSymbolReference());
        // Compact probe filter order [b -> slot 0 (channel 2), a -> slot 1 (channel 1)], out of probe layout order.
        var filter = filterCompiler().compileJoinFilterFunction(predicate, ImmutableMap.of(threshold, 2, b, 4, a, 5), 4, coercion);
        var join = hashJoin(
                STRATEGY_COMPILER,
                1,
                nCopies(4, BIGINT),
                ImmutableList.of(0, 1),
                ImmutableList.of(3),
                Optional.empty(),
                Optional.of(filter));
        // Only (7, 7) matches repeated probe key 7; (7, 8) must miss.
        build(join, new Page(createLongsBlock(7, 7), createLongsBlock(7, 8), createLongsBlock(5, 0), createLongsBlock(100, 200))).awaitSuccess();

        var keyLoads = new AtomicInteger();
        var payloadLoaded = new AtomicBoolean();
        var source = new EndpointFactory<Source>(0, ID, "Reader", _ -> output -> {
            // Row 0: b - a = 20 - 10 = 10 > 5 (match); Row 1: b - a = 10 - 20 = -10 <= 5 (reject; reversed a - b would match!).
            Batch input = Batch.source(2, 4, _ -> false, channel -> switch (channel) {
                case 0 -> {
                    payloadLoaded.set(true);
                    throw new AssertionError("Unreferenced probe payload column must stay lazy");
                }
                case 1 -> createLongsBlock(10, 20);
                case 2 -> createLongsBlock(20, 10);
                case 3 -> {
                    keyLoads.incrementAndGet();
                    yield createLongsBlock(7, 7);
                }
                default -> throw new AssertionError(channel);
            });
            try {
                assertThat(output.emitFinal(input)).isTrue();
            }
            finally {
                input.release();
            }
        });
        List<Row> rows = new ArrayList<>();
        // Project only a (channel 1) and build id (channel 3); payload (channel 0) is never read.
        var sink = new EndpointFactory<Sink>(2, ID, "Result", _ -> batch -> {
            for (int i = 0; i < batch.positionCount(); i++) {
                rows.add(new Row(BIGINT.getLong(batch.block(0), i), BIGINT.getLong(batch.block(1), i)));
            }
            return true;
        });
        var probe = probeFactory(join, 1, ID, INNER, ImmutableList.of(3, 3), ImmutableList.of(2, 1), ImmutableList.of(1));
        TestingExchangeDriver.submit(scheduler, readers.addDriverContext(), source, ImmutableList.of(probe), sink, () -> {
            source.close();
            sink.close();
            join.noMoreProbes();
        }).awaitSuccess();

        assertThat(payloadLoaded).isFalse();
        assertThat(keyLoads).hasValue(1);
        assertThat(rows).containsExactly(new Row(10, 100L));
        assertReservation(0);
    }

    @Test
    void testBorrowedBatchBuildDetachLazyFilterOnlyAndDiscardOnMemoryWait()
            throws Exception
    {
        // 1. A borrowed Source feeding HashBuilderSink directly detaches before the reader reuses storage.
        var join = join(1);
        long[] keys = {7L, 9L};
        long[] values = {70L, 90L};
        var buildSource = new EndpointFactory<Source>(0, ID, "Reader", _ -> output -> {
            Batch batch = Batch.source(2, 2, _ -> false, channel -> new LongArrayBlock(2, Optional.empty(), channel == 0 ? keys : values));
            try {
                assertThat(output.emitFinal(batch)).isTrue();
            }
            finally {
                batch.release();
            }
            Arrays.fill(keys, -1L);
            Arrays.fill(values, -1L);
        });
        var build = join.buildFactory(1, ID);
        TestingExchangeDriver.submit(scheduler, builders.addDriverContext(), buildSource, build, () -> {
            buildSource.close();
            build.close();
        }).awaitSuccess();
        List<Row> rows = new ArrayList<>();
        read(probeFactory(join, 1, ID, 1, ImmutableList.of(0)), new Page(createLongsBlock(1, 2), createLongsBlock(7, 9)), _ -> page -> {
            for (int i = 0; i < page.positionCount(); i++) {
                rows.add(new Row(BIGINT.getLong(page.block(0), i), BIGINT.getLong(page.block(1), i)));
            }
            return true;
        }, join::noMoreProbes).awaitSuccess();
        assertThat(rows).containsExactly(new Row(1, 70L), new Row(2, 90L));
        assertReservation(0);

        // 2. When a probe stops early while a replicated DF build is waiting for memory to stage a page,
        // the build drops its builder, closes its memory, and continues DF-only without loading unused columns.
        var replicated = filteredJoin(true, 1);
        var stopped = read(probeFactory(replicated, 1, ID, 1, ImmutableList.of(0)), PROBE, _ -> _ -> true, replicated::noMoreProbes);
        stopped.assertBlocked(OPERATOR);
        var pool = task.getQueryContext().getMemoryPool();
        var pressure = task.aggregateUserMemoryContext().newLocalMemoryContext("pressure");
        var dfSource = new EndpointFactory<Source>(0, ID, "Reader", _ -> output -> {
            Batch first = Batch.source(1, 2, _ -> false, channel -> createLongsBlock(channel == 0 ? 100L : 10L));
            try {
                assertThat(output.emitFinal(first)).isTrue();
            }
            finally {
                first.release();
            }
            pressure.setBytes(pool.getFreeBytes() - 1);
            // 1024 rows exceed the 1 byte left in the pool, blocking the copy into the builder on MEMORY.
            Batch second = Batch.source(1024, 2, _ -> false, channel -> channel == 0 ? createLongRepeatBlock(200, 1024) : createLongRepeatBlock(20, 1024));
            try {
                assertThat(output.emitFinal(second)).isTrue();
            }
            finally {
                second.release();
            }
            // After the builder is discarded, batch 3 runs DF-only and must never load channel 0 (payload).
            Batch third = Batch.source(1, 2, _ -> false, channel -> {
                if (channel == 0) {
                    throw new AssertionError("Unused build column loaded after the builder was discarded");
                }
                return createLongsBlock(30L);
            });
            try {
                assertThat(output.emitFinal(third)).isTrue();
            }
            finally {
                third.release();
            }
        });
        var dfBuild = replicated.buildFactory(1, ID);
        var publisher = TestingExchangeDriver.submit(scheduler, builders.addDriverContext(), dfSource, dfBuild, () -> {
            dfSource.close();
            dfBuild.close();
        });
        try {
            publisher.assertBlocked(MEMORY);
            assertThat(domains()).isEmpty();
            // The probe stops before it finishes, as under a LIMIT, while batch 2 is waiting for memory;
            // discarding the builder frees its reservation immediately.
            cancel(stopped);
            publisher.awaitSuccess();
            assertThat(domains()).isEqualTo(ImmutableMap.of(FILTER, Domain.multipleValues(BIGINT, ImmutableList.of(10L, 20L, 30L))));
        }
        finally {
            pressure.close();
        }
        assertReservation(0);
    }

    @Test
    void testLookupOuterBatchNullRunZeroBuildChunkingAndStop()
            throws Exception
    {
        // 1. Probe columns arrive as NullRun RLE blocks in Sink, and early stop releases all memory.
        var join = hashJoin(STRATEGY_COMPILER, 1, ImmutableList.of(BIGINT, BIGINT), ImmutableList.of(0), ImmutableList.of(1), Optional.empty(), Optional.empty(), true);
        var outer = join.outerFactory(2, ID, ImmutableList.of(BIGINT, VARCHAR));
        build(join, new Page(createLongSequenceBlock(0, MAX_BATCH_SIZE + 3), createLongSequenceBlock(100, 100 + MAX_BATCH_SIZE + 3))).awaitSuccess();
        join.noMoreProbes();
        var batchSizes = new ArrayList<Integer>();
        var sink = new EndpointFactory<Sink>(3, ID, "BatchOuter", _ -> batch -> {
            batchSizes.add(batch.positionCount());
            assertThat(batch.block(0)).isInstanceOf(RunLengthEncodedBlock.class);
            assertThat(batch.block(1)).isInstanceOf(RunLengthEncodedBlock.class);
            assertThat(batch.block(0).isNull(0)).isTrue();
            assertThat(batch.block(1).isNull(0)).isTrue();
            assertThat(BIGINT.getLong(batch.block(2), 0)).isEqualTo(100L);
            // Stop after the first batch while unmatched rows remain.
            return false;
        });
        TestingExchangeDriver.submit(scheduler, readers.addDriverContext(), outer, sink, () -> {
            outer.close();
            sink.close();
        }).awaitSuccess();
        assertThat(batchSizes).containsExactly(MAX_BATCH_SIZE);
        assertReservation(0);

        // 2. Zero build output columns still chunks at MAX_BATCH_SIZE and excludes matched build rows.
        var zeroBuild = hashJoin(STRATEGY_COMPILER, 1, ImmutableList.of(BIGINT), ImmutableList.of(0), ImmutableList.of(), Optional.empty(), Optional.empty(), true);
        var zeroOuter = zeroBuild.outerFactory(2, ID, ImmutableList.of(BIGINT));
        build(zeroBuild, new Page(createLongSequenceBlock(0, MAX_BATCH_SIZE + 3))).awaitSuccess();
        var probe = probeFactory(zeroBuild, 1, ID, FULL_OUTER, ImmutableList.of(0), ImmutableList.of(0));
        read(probe, new Page(createLongsBlock(0)), _ -> _ -> true, zeroBuild::noMoreProbes).awaitSuccess();
        var zeroSizes = new ArrayList<Integer>();
        var zeroSink = new EndpointFactory<Sink>(3, ID, "BatchOuter", _ -> batch -> {
            zeroSizes.add(batch.positionCount());
            assertThat(batch.channelCount()).isOne();
            assertThat(batch.block(0)).isInstanceOf(RunLengthEncodedBlock.class);
            assertThat(batch.block(0).isNull(0)).isTrue();
            return true;
        });
        TestingExchangeDriver.submit(scheduler, readers.addDriverContext(), zeroOuter, zeroSink, () -> {
            zeroOuter.close();
            zeroSink.close();
        }).awaitSuccess();
        assertThat(zeroSizes).containsExactly(MAX_BATCH_SIZE, 2);
        assertReservation(0);
    }

    private enum GatherLayout
    {
        SHARED_INLINE,
        SHARED_OVERFLOW,
        SHARED_WIDE_POINTER,
        VARCHAR_KEY,
        // Long keys still lie in the entries, ahead of the values that are output
        VARCHAR_KEY_NOT_OUTPUT,
        MIXED_WIDE_POINTER,
        NON_PACKED,
    }

    @ParameterizedTest
    @EnumSource(GatherLayout.class)
    void testCrossPartitionGatherLayouts(GatherLayout layout)
    {
        boolean nonPacked = layout == GatherLayout.NON_PACKED;
        boolean varcharKey = layout == GatherLayout.VARCHAR_KEY || layout == GatherLayout.VARCHAR_KEY_NOT_OUTPUT;
        List<Type> buildTypes = ImmutableList.of(BIGINT, VARCHAR, BIGINT, INTEGER, DOUBLE, nonPacked ? VARBINARY : VARCHAR);
        List<Integer> keyChannels = ImmutableList.of(varcharKey ? 1 : 0);
        List<Integer> filterChannels = ImmutableList.of(1, 0);
        // Repeat channel 5 and include inline filter channel 1 to exercise both replicated and inline reads
        List<Integer> outputChannels = layout == GatherLayout.VARCHAR_KEY_NOT_OUTPUT ? ImmutableList.of(5, 2, 3, 4, 5) : ImmutableList.of(5, 2, 3, 4, 5, 1);

        int rowsPerPartition = 70;
        int partitionCount = switch (layout) {
            case SHARED_INLINE, SHARED_OVERFLOW, VARCHAR_KEY, VARCHAR_KEY_NOT_OUTPUT -> 4;
            case SHARED_WIDE_POINTER -> 3;
            case MIXED_WIDE_POINTER, NON_PACKED -> 2;
        };
        int populatedPartitions = switch (layout) {
            case SHARED_INLINE, SHARED_OVERFLOW, VARCHAR_KEY, VARCHAR_KEY_NOT_OUTPUT -> 3; // leave partition 3 empty
            case SHARED_WIDE_POINTER -> 2; // leave partition 2 empty
            case MIXED_WIDE_POINTER, NON_PACKED -> 2;
        };

        UnchainedJoinTable[] rawTables = new UnchainedJoinTable[partitionCount];
        for (int p = 0; p < partitionCount; p++) {
            boolean widePayload = switch (layout) {
                case SHARED_OVERFLOW, SHARED_WIDE_POINTER -> true;
                case SHARED_INLINE, VARCHAR_KEY, VARCHAR_KEY_NOT_OUTPUT, MIXED_WIDE_POINTER, NON_PACKED -> false;
            };
            var builder = new UnchainedJoinTable.Builder(
                    STRATEGY_COMPILER,
                    buildTypes,
                    keyChannels,
                    filterChannels,
                    outputChannels,
                    0,
                    0,
                    WIDE_VAR_THRESHOLD);
            if (p < populatedPartitions) {
                String prefix = widePayload ? "w".repeat(WIDE_VAR_THRESHOLD + 16) : "s";
                List<Long> keys = new ArrayList<>(rowsPerPartition);
                List<String> filters = new ArrayList<>(rowsPerPartition);
                List<Long> longs = new ArrayList<>(rowsPerPartition);
                List<Integer> ints = new ArrayList<>(rowsPerPartition);
                List<Double> doubles = new ArrayList<>(rowsPerPartition);
                List<String> strings = new ArrayList<>(rowsPerPartition);
                for (int r = 0; r < rowsPerPartition; r++) {
                    long key = p * 1000L + r;
                    keys.add(key);
                    if (varcharKey) {
                        // A key of up to three bytes is in the record, a longer one in the row's entry
                        String letter = String.valueOf((char) ('a' + r % 26));
                        filters.add(switch (r % 7) {
                            case 0 -> null;
                            case 1 -> "";
                            case 2 -> letter;
                            case 3 -> letter.repeat(3);
                            case 4 -> letter.repeat(4);
                            default -> letter.repeat(20);
                        });
                    }
                    else {
                        filters.add(r % 7 == 0 ? null : "f-" + key);
                    }
                    longs.add(r % 5 == 0 ? null : key * 10);
                    ints.add(r % 6 == 0 ? null : p * 100 + r);
                    doubles.add(r % 8 == 0 ? null : key + 0.5);
                    strings.add(r % 9 == 0 ? null : prefix + "-" + key);
                }
                Block payload = nonPacked
                        ? createSlicesBlock(strings.stream().map(s -> s == null ? null : utf8Slice(s)).toList())
                        : createStringsBlock(strings);
                builder.addPage(new Page(
                        createLongsBlock(keys),
                        createStringsBlock(filters),
                        createLongsBlock(longs),
                        createIntsBlock(ints),
                        createDoublesBlock(doubles),
                        payload));
            }
            UnchainedJoinTable built = builder.build(false);
            boolean widen = layout == GatherLayout.SHARED_WIDE_POINTER || (layout == GatherLayout.MIXED_WIDE_POINTER && p == 1);
            rawTables[p] = widen && p < populatedPartitions ? widenPointers(built) : built;
        }

        switch (layout) {
            case MIXED_WIDE_POINTER -> {
                assertThat(rawTables[0].format().widePointer()).isFalse();
                assertThat(rawTables[1].format().widePointer()).isTrue();
            }
            case SHARED_WIDE_POINTER -> {
                assertThat(rawTables[0].format().widePointer()).isTrue();
                assertThat(rawTables[1].format().widePointer()).isTrue();
            }
            case SHARED_INLINE, SHARED_OVERFLOW, VARCHAR_KEY, VARCHAR_KEY_NOT_OUTPUT, NON_PACKED -> {}
        }

        HashJoinTables tables = createTables(rawTables, null, 0);
        boolean expectShared = switch (layout) {
            case SHARED_INLINE, SHARED_OVERFLOW, SHARED_WIDE_POINTER, VARCHAR_KEY, VARCHAR_KEY_NOT_OUTPUT -> true;
            case MIXED_WIDE_POINTER, NON_PACKED -> false;
        };
        assertThat(tables.usesSharedGather()).isEqualTo(expectShared);

        // Interleave partitions and NO_ROW across > 2 tiles (> 256 rows)
        int totalOutput = 280;
        long[] outputRows = new long[totalOutput];
        long[] filterRows = new long[260];
        int filterCount = 0;
        for (int i = 0; i < totalOutput; i++) {
            if (i % 13 == 0) {
                outputRows[i] = NO_ROW;
            }
            else {
                int p = i % populatedPartitions;
                int r = (i * 11) % rowsPerPartition;
                outputRows[i] = (long) p << ROW_BITS | r;
                if (filterCount < filterRows.length) {
                    filterRows[filterCount++] = outputRows[i];
                }
            }
        }

        List<Type> outputTypes = outputChannels.stream().map(buildTypes::get).toList();
        List<Type> filterTypes = filterChannels.stream().map(buildTypes::get).toList();
        GatherScratch scratch = new GatherScratch();

        PageBuilder actualOut = new PageBuilder(outputTypes);
        tables.appendOutput(outputRows, 0, totalOutput, blockBuilders(actualOut, outputTypes.size()), scratch);
        actualOut.declarePositions(totalOutput);

        PageBuilder expectedOut = new PageBuilder(outputTypes);
        BlockBuilder[] expectedOutBuilders = blockBuilders(expectedOut, outputTypes.size());
        for (int i = 0; i < totalOutput; i++) {
            long row = outputRows[i];
            if (row == NO_ROW) {
                for (BlockBuilder builder : expectedOutBuilders) {
                    builder.appendNull();
                }
            }
            else {
                rawTables[(int) (row >>> ROW_BITS)].appendOutput(row, expectedOutBuilders);
            }
        }
        expectedOut.declarePositions(totalOutput);
        assertPageEquals(outputTypes, actualOut.build(), expectedOut.build());
        if (expectShared && layout != GatherLayout.SHARED_WIDE_POINTER) {
            assertColumnarGather(rawTables, filterRows, filterCount, outputTypes);
        }

        PageBuilder actualFilter = new PageBuilder(filterTypes);
        appendFilter(rawTables, filterRows, filterCount, blockBuilders(actualFilter, filterTypes.size()), scratch);
        actualFilter.declarePositions(filterCount);

        PageBuilder expectedFilter = new PageBuilder(filterTypes);
        BlockBuilder[] expectedFilterBuilders = blockBuilders(expectedFilter, filterTypes.size());
        for (int i = 0; i < filterCount; i++) {
            long row = filterRows[i];
            rawTables[(int) (row >>> ROW_BITS)].appendFilter(row, expectedFilterBuilders);
        }
        expectedFilter.declarePositions(filterCount);
        assertPageEquals(filterTypes, actualFilter.build(), expectedFilter.build());

        for (UnchainedJoinTable table : rawTables) {
            table.release();
        }
    }

    // Copying a column at a time gathers what the tables append one row at a time
    private static void assertColumnarGather(UnchainedJoinTable[] tables, long[] rows, int count, List<Type> outputTypes)
    {
        PageBuilder expected = new PageBuilder(outputTypes);
        BlockBuilder[] builders = blockBuilders(expected, outputTypes.size());
        for (int i = 0; i < count; i++) {
            tables[(int) (rows[i] >>> ROW_BITS)].appendOutput(rows[i], builders);
        }
        expected.declarePositions(count);
        ColumnarGather gather = ColumnarGather.create(tables[0].format(), tables);
        Block[] actual = new Block[outputTypes.size()];
        assertThat(gather.gather(rows, count, DEFAULT_MAX_PAGE_SIZE_IN_BYTES, new ColumnarGather.Scratch(count), actual)).isEqualTo(count);
        assertPageEquals(outputTypes, new Page(actual), expected.build());
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void testNarrowAndWidePartitionsShareLayout(boolean staged)
            throws Exception
    {
        // A staged build routes rows to partitions by their hash, any other build by the partitioning of its exchange
        var keyHasher = new JoinKeyHasher(STRATEGY_COMPILER, ImmutableList.of(BIGINT));
        var router = staged
                ? PartitionRouter.hashRouted(keyHasher, 2)
                : PartitionRouter.stock(keyHasher, 2, () -> new LocalPartitionGenerator(createPagePrefixHashGenerator(ImmutableList.of(BIGINT), HASH_COMPILER), 2));
        int[] partitions = new int[200];
        router.route(new Block[] {createLongSequenceBlock(0, partitions.length)}, partitions.length, new long[partitions.length], partitions, -1);
        List<Long> part0Keys = LongStream.range(0, partitions.length).filter(key -> partitions[(int) key] == 0).limit(20).boxed().toList();
        List<Long> part1Keys = LongStream.range(0, partitions.length).filter(key -> partitions[(int) key] == 1).limit(20).boxed().toList();
        String wide = "w".repeat(WIDE_VAR_THRESHOLD + 24);
        // Alone, the rows of each partition would have a layout of their own
        Page build0 = new Page(createLongsBlock(part0Keys), createStringsBlock(part0Keys.stream().map(k -> "s" + k).toList()));
        Page build1 = new Page(createLongsBlock(part1Keys), createStringsBlock(part1Keys.stream().map(k -> wide + k).toList()));

        var join = hashJoin(STRATEGY_COMPILER, 2, ImmutableList.of(BIGINT, VARCHAR), 0, ImmutableList.of(1));
        if (staged) {
            List<TestingExchangeDriver> stagers = submitStagers(builders, task, join, ImmutableList.of(build0, build1), ImmutableList.of(0, 1));
            for (TestingExchangeDriver driver : Iterables.concat(stagers, submitFinalizers(builders, join, 2))) {
                driver.awaitSuccess();
            }
        }
        else {
            var buildFactory = join.buildFactory(1, ID);
            var s0 = source(0, _ -> {
                Iterator<Page> pages = ImmutableList.of(build0).iterator();
                return () -> pages.hasNext() ? pages.next() : null;
            });
            var s1 = source(1, _ -> {
                Iterator<Page> pages = ImmutableList.of(build1).iterator();
                return () -> pages.hasNext() ? pages.next() : null;
            });
            var b0 = TestingExchangeDriver.submit(scheduler, builders.addDriverContext(), s0, buildFactory, s0::close);
            var b1 = TestingExchangeDriver.submit(scheduler, builders.addDriverContext(), s1, buildFactory, s1::close);
            b0.awaitSuccess();
            b1.awaitSuccess();
            buildFactory.close();
        }
        assertThat(join.usesSharedGather()).isTrue();

        List<Long> probeKeys = new ArrayList<>();
        Map<Long, String> expected = new HashMap<>();
        for (int i = 0; i < 20; i++) {
            long k0 = part0Keys.get(i);
            long k1 = part1Keys.get(i);
            probeKeys.add(k0);
            probeKeys.add(k1);
            probeKeys.add(100_000L + i); // unmatched
            expected.put(k0, "s" + k0);
            expected.put(k1, wide + k1);
            expected.put(100_000L + i, null);
        }
        Map<Long, String> actual = new HashMap<>();
        var probe = probeFactory(join, 1, ID, PROBE_OUTER, ImmutableList.of(0), ImmutableList.of(0));
        read(probe, new Page(createLongsBlock(probeKeys)), _ -> batch -> {
            for (int i = 0; i < batch.positionCount(); i++) {
                actual.put(BIGINT.getLong(batch.block(0), i), (String) VARCHAR.getObjectValue(batch.block(1), i));
            }
            return true;
        }, join::noMoreProbes).awaitSuccess();
        assertThat(actual).isEqualTo(expected);
        assertReservation(0);
    }

    @Test
    void testLookupScratchReuseAndGrowth()
    {
        int partitions = 4;
        var router = new LocalPartitionGenerator(createPagePrefixHashGenerator(ImmutableList.of(BIGINT), HASH_COMPILER), partitions);
        @SuppressWarnings("unchecked")
        List<Long>[] partitionKeys = new List[partitions];
        for (int p = 0; p < partitions; p++) {
            partitionKeys[p] = new ArrayList<>();
        }
        for (long key = 1; key <= 64; key++) {
            partitionKeys[router.getPartition(new Page(createLongsBlock(key)), 0)].add(key);
        }
        UnchainedJoinTable[] rawTables = new UnchainedJoinTable[partitions];
        for (int p = 0; p < partitions; p++) {
            var builder = new UnchainedJoinTable.Builder(STRATEGY_COMPILER, ImmutableList.of(BIGINT), ImmutableList.of(0), 0, 0);
            builder.addPage(new Page(createLongsBlock(partitionKeys[p])));
            rawTables[p] = builder.build(false);
        }
        HashJoinTables tables = createTables(rawTables, router, 0);
        LookupScratch scratch = new LookupScratch(partitions);
        long initial = scratch.retainedBytes();
        assertThat(initial).isEqualTo(LookupScratch.initialBytes(partitions));

        // Batch 1 (5 rows, including NULL and miss): allocates exact 5-element buffers
        long[] result1 = new long[5];
        long growth1 = scratch.bytesToLookup(5, true, true);
        tables.lookup(new Block[] {createLongsBlock(1L, null, 2L, 999L, 3L)}, 5, result1, scratch);
        long after1 = scratch.retainedBytes();
        assertThat(after1 - initial).isEqualTo(growth1 - sizeOfLongArray(5));
        assertThat(result1[0]).isNotEqualTo(NO_ROW);
        assertThat(result1[1]).isEqualTo(NO_ROW);
        assertThat(result1[2]).isNotEqualTo(NO_ROW);
        assertThat(result1[3]).isEqualTo(NO_ROW);
        assertThat(result1[4]).isNotEqualTo(NO_ROW);

        // Batch 2 (5 rows again): reuses all arrays without growing, zeroing starts cleanly
        long[] hashesRef = scratch.positionHashes;
        int[] partitionsRef = scratch.partitions;
        assertThat(scratch.bytesToLookup(5, true, true)).isEqualTo(sizeOfLongArray(5));
        long[] result2 = new long[5];
        tables.lookup(new Block[] {createLongsBlock(10L, 20L, null, 30L, 40L)}, 5, result2, scratch);
        assertThat(scratch.positionHashes).isSameAs(hashesRef);
        assertThat(scratch.partitions).isSameAs(partitionsRef);
        assertThat(scratch.retainedBytes()).isEqualTo(after1);
        assertThat(result2[0]).isNotEqualTo(NO_ROW);
        assertThat(result2[1]).isNotEqualTo(NO_ROW);
        assertThat(result2[2]).isEqualTo(NO_ROW);
        assertThat(result2[3]).isNotEqualTo(NO_ROW);
        assertThat(result2[4]).isNotEqualTo(NO_ROW);

        // Batch 3 (20 rows): grows buffers and stays within bytesToLookup bound
        List<Long> keys3 = new ArrayList<>();
        for (long key = 1; key <= 20; key++) {
            keys3.add(key % 5 == 0 ? null : (key % 3 == 0 ? 10_000L + key : key));
        }
        long growth3 = scratch.bytesToLookup(20, true, true);
        long[] result3 = new long[20];
        tables.lookup(new Block[] {createLongsBlock(keys3)}, 20, result3, scratch);
        assertThat(scratch.retainedBytes()).isEqualTo(initial + growth3 - sizeOfLongArray(20));
        for (int i = 0; i < 20; i++) {
            Long key = keys3.get(i);
            if (key == null || key > 64) {
                assertThat(result3[i]).isEqualTo(NO_ROW);
            }
            else {
                assertThat(result3[i]).isNotEqualTo(NO_ROW);
                int expectedPartition = router.getPartition(new Page(createLongsBlock(key)), 0);
                assertThat((int) (result3[i] >>> ROW_BITS)).isEqualTo(expectedPartition);
            }
        }
        for (UnchainedJoinTable table : rawTables) {
            table.release();
        }
    }

    private enum TiledLookupCase
    {
        UNPARTITIONED_NO_NULLS,
        UNPARTITIONED_WITH_NULLS_AND_PRECOMPUTED,
        PARTITIONED_STOCK_ROUTER,
        PARTITIONED_HASH_ROUTED,
    }

    @ParameterizedTest
    @EnumSource(TiledLookupCase.class)
    void testLookupTilesAcrossBoundaries(TiledLookupCase testCase)
            throws Exception
    {
        int tile = ProbeScratch.BATCH_SIZE;
        int count = tile * 2 + 37;
        if (testCase == TiledLookupCase.PARTITIONED_HASH_ROUTED) {
            var spilling = new SpillTask(SPILL_AT_BUDGET);
            var join = hashJoin(STRATEGY_COMPILER, 4, ImmutableList.of(BIGINT, BIGINT), ImmutableList.of(0), ImmutableList.of(1), Optional.empty(), Optional.empty(), false, Optional.of(spilling.storage));
            long[] buildKeys = new long[64];
            long[] buildVals = new long[64];
            for (int i = 0; i < 64; i++) {
                buildKeys[i] = i + 1;
                buildVals[i] = (i + 1) * 10L;
            }
            var buildSource = values(new Page(new LongArrayBlock(64, Optional.empty(), buildKeys), new LongArrayBlock(64, Optional.empty(), buildVals)));
            var staging = getOnlyElement(join.stagingFactories(ID, ImmutableList.of(new StagingProducer(1, ImmutableList.of(0, 1), OptionalInt.of(1))), spilling.task.aggregateUserMemoryContext()));
            assertThat(join.isHashRouted()).isTrue();
            var producer = TestingExchangeDriver.submit(scheduler, spilling.builders.addDriverContext(), buildSource, staging, () -> {
                buildSource.close();
                staging.close();
            });
            var finSrc = join.finalizerSourceFactory(0, ID);
            var finSink = join.finalizerFactory(1, ID);
            var started = new AtomicInteger();
            List<TestingExchangeDriver> finalizers = new ArrayList<>();
            for (int part = 0; part < 4; part++) {
                finalizers.add(TestingExchangeDriver.submit(scheduler, spilling.builders.addDriverContext(), finSrc, finSink, () -> {
                    if (started.incrementAndGet() == 4) {
                        finSrc.close();
                        finSink.close();
                    }
                }));
            }
            producer.awaitSuccess();

            var pool = spilling.task.getQueryContext().getMemoryPool();
            var queryId = spilling.task.getTaskId().queryId();
            var peakCursor = new AtomicLong();
            MemoryPoolListener listener = onMemoryReserved(reserved ->
                    peakCursor.accumulateAndGet(reserved.getTaggedMemoryAllocations(queryId).getOrDefault("cursor", 0L), Math::max));
            pool.addListener(listener);

            List<Long> probeKeys = new ArrayList<>(count);
            List<Long> expectedVals = new ArrayList<>();
            for (int i = 0; i < count; i++) {
                if (i % 19 == 0) {
                    probeKeys.add(null);
                }
                else if (i % 7 == 0) {
                    probeKeys.add(10_000L + i);
                }
                else {
                    long key = (i % 64) + 1;
                    probeKeys.add(key);
                    expectedVals.add(key * 10L);
                }
            }
            List<Long> actualVals = new ArrayList<>();
            var probeSource = values(new Page(createLongsBlock(probeKeys)));
            var sink = new EndpointFactory<Sink>(2, ID, "Collect", _ -> batch -> {
                Block values = batch.block(0);
                for (int i = 0; i < batch.positionCount(); i++) {
                    actualVals.add(BIGINT.getLong(values, i));
                }
                return true;
            });
            var probe = join.probeFactory(1, ID, INNER, ImmutableList.of(BIGINT), ImmutableList.of(0), ImmutableList.of(), ImmutableList.of());
            TestingExchangeDriver.submit(scheduler, spilling.readers.addDriverContext(), probeSource, ImmutableList.of(probe), sink, () -> {
                probeSource.close();
                sink.close();
                join.noMoreProbes();
            }).awaitSuccess();
            for (TestingExchangeDriver driver : finalizers) {
                driver.awaitSuccess();
            }
            pool.removeListener(listener);
            assertThat(actualVals).containsExactlyElementsOf(expectedVals);
            long maxTiledCursor = HashJoinCursor.initialBytes(4)
                    + 2L * sizeOfLongArray(tile)
                    + 2L * sizeOfIntArray(tile)
                    + sizeOfLongArray(count)
                    + sizeOfIntArray(count * 2);
            assertThat(peakCursor.get()).isLessThanOrEqualTo(maxTiledCursor);
            spilling.assertReleased();
            return;
        }

        boolean partitioned = testCase == TiledLookupCase.PARTITIONED_STOCK_ROUTER;
        int partitions = partitioned ? 4 : 1;
        var router = partitioned
                ? new LocalPartitionGenerator(createPagePrefixHashGenerator(ImmutableList.of(BIGINT), HASH_COMPILER), partitions)
                : null;
        @SuppressWarnings("unchecked")
        List<Long>[] partitionKeys = new List[partitions];
        for (int p = 0; p < partitions; p++) {
            partitionKeys[p] = new ArrayList<>();
        }
        for (long key = 1; key <= 64; key++) {
            partitionKeys[partitioned ? router.getPartition(new Page(createLongsBlock(key)), 0) : 0].add(key);
        }
        UnchainedJoinTable[] rawTables = new UnchainedJoinTable[partitions];
        for (int p = 0; p < partitions; p++) {
            var builder = new UnchainedJoinTable.Builder(STRATEGY_COMPILER, ImmutableList.of(BIGINT), ImmutableList.of(0), 0, 0);
            builder.addPage(new Page(createLongsBlock(partitionKeys[p])));
            rawTables[p] = builder.build(false);
        }
        try {
            HashJoinTables tables = createTables(rawTables, router, 0);
            List<Long> keys = new ArrayList<>(count);
            for (int i = 0; i < count; i++) {
                if (testCase != TiledLookupCase.UNPARTITIONED_NO_NULLS && i % 17 == 0) {
                    keys.add(null);
                }
                else if (i % 11 == 0) {
                    keys.add(10_000L + i);
                }
                else {
                    keys.add((long) ((i % 64) + 1));
                }
            }
            Block keyBlock = createLongsBlock(keys);
            LookupScratch scratch = new LookupScratch(partitions);
            long[] result = new long[count];
            tables.lookup(new Block[] {keyBlock}, count, result, scratch);

            long expectedRetained = LookupScratch.initialBytes(partitions)
                    + 2L * sizeOfLongArray(tile)
                    + (partitioned ? 2L : 1L) * sizeOfIntArray(tile);
            assertThat(scratch.retainedBytes()).isEqualTo(expectedRetained);
            assertThat(scratch.bytesToLookup(count * 4, partitioned, partitioned))
                    .isEqualTo(partitioned ? sizeOfLongArray(tile) : 0L);

            long[] single = new long[1];
            LookupScratch refScratch = new LookupScratch(partitions);
            for (int i = 0; i < count; i++) {
                Long key = keys.get(i);
                if (key == null || key > 64) {
                    assertThat(result[i]).isEqualTo(NO_ROW);
                }
                else {
                    tables.lookup(new Block[] {createLongsBlock(key)}, 1, single, refScratch);
                    assertThat(result[i]).isEqualTo(single[0]);
                }
            }

            if (testCase == TiledLookupCase.UNPARTITIONED_WITH_NULLS_AND_PRECOMPUTED) {
                long[] fullHashes = new long[count * 2];
                int[] selected = new int[count];
                for (int i = 0; i < count; i++) {
                    selected[i] = i * 2;
                    Long key = keys.get(i);
                    fullHashes[i * 2] = key == null ? 0L : rawTables[0].format().keyHasher().hash(new Block[] {keyBlock}, i);
                }
                long[] precomputedResult = new long[count];
                tables.lookup(new Block[] {keyBlock}, count, fullHashes, selected, precomputedResult, null, scratch);
                assertThat(precomputedResult).containsExactly(result);
                assertThat(scratch.retainedBytes()).isEqualTo(expectedRetained);
            }
        }
        finally {
            for (UnchainedJoinTable table : rawTables) {
                table.release();
            }
        }
    }

    private static HashJoinTables createTables(UnchainedJoinTable[] tables, @Nullable LocalPartitionGenerator stockRouter, int onlyPartition)
    {
        JoinKeyHasher hasher = Arrays.stream(tables)
                .filter(Objects::nonNull)
                .findFirst().orElseThrow()
                .format().keyHasher();
        return new HashJoinTables(tables, PartitionRouter.forTest(hasher, stockRouter), stockRouter != null, onlyPartition);
    }

    // Gathers the filter columns of tagged rows, in one pass across the partitions when they share a packed layout
    private static void appendFilter(UnchainedJoinTable[] tables, long[] rows, int count, BlockBuilder[] builders, GatherScratch scratch)
    {
        JoinRowFormat shared = HashJoinTables.sharedPackedFormat(tables);
        if (shared != null) {
            shared.appendFilter(tables, ROW_BITS, rows, 0, count, builders, scratch);
            return;
        }
        for (int i = 0; i < count; i++) {
            tables[(int) (rows[i] >>> ROW_BITS)].appendFilter(rows, i, 1, builders, scratch);
        }
    }

    private static UnchainedJoinTable widenPointers(UnchainedJoinTable source)
    {
        JoinRowFormat narrow = source.format();
        JoinRowFormat wide = narrow.withWidePointer(true);
        FixedSizeRecords records = new FixedSizeRecords(wide.recordSize(), source.rowCount());
        records.appendRows(source.rowCount());
        for (int row = 0; row < source.rowCount(); row++) {
            wide.copyRecord(narrow, source.records().slab(row), source.records().offset(row), records.slab(row), records.offset(row), 0);
        }
        return UnchainedJoinTable.fromRecords(wide, records, source.variableData(), source.indexCapacity(), 0, false);
    }

    private static void assertPageEquals(List<Type> types, Page actual, Page expected)
    {
        assertThat(actual.getPositionCount()).isEqualTo(expected.getPositionCount());
        for (int channel = 0; channel < types.size(); channel++) {
            Type type = types.get(channel);
            Block actualBlock = actual.getBlock(channel);
            Block expectedBlock = expected.getBlock(channel);
            for (int pos = 0; pos < actual.getPositionCount(); pos++) {
                assertThat(type.getObjectValue(actualBlock, pos)).isEqualTo(type.getObjectValue(expectedBlock, pos));
            }
        }
    }

    @Test
    void testCapturedPointerGather()
            throws Exception
    {
        // Overflow-only output (key not in outputChannels) captures packed pointers for BIGINT and VARCHAR keys
        String wide = "p".repeat(WIDE_VAR_THRESHOLD + 20);
        int partitions = 4;
        var router = new LocalPartitionGenerator(createPagePrefixHashGenerator(ImmutableList.of(BIGINT), HASH_COMPILER), partitions);
        @SuppressWarnings("unchecked")
        List<Long>[] partKeys = new List[partitions];
        @SuppressWarnings("unchecked")
        List<String>[] partA = new List[partitions];
        @SuppressWarnings("unchecked")
        List<String>[] partB = new List[partitions];
        for (int p = 0; p < partitions; p++) {
            partKeys[p] = new ArrayList<>();
            partA[p] = new ArrayList<>();
            partB[p] = new ArrayList<>();
        }
        for (long key = 1; key <= 120; key++) {
            int p = router.getPartition(new Page(createLongsBlock(key)), 0);
            int copies = key % 5 == 0 ? 3 : 1; // mix unique keys and duplicate chains
            for (int c = 0; c < copies; c++) {
                partKeys[p].add(key);
                partA[p].add(key % 7 == 0 && c == 0 ? null : wide + "-a-" + key + "-" + c);
                partB[p].add(wide + "-b-" + key + "-" + c);
            }
        }
        UnchainedJoinTable[] rawTables = new UnchainedJoinTable[partitions];
        for (int p = 0; p < partitions; p++) {
            var builder = new UnchainedJoinTable.Builder(
                    STRATEGY_COMPILER,
                    ImmutableList.of(BIGINT, VARCHAR, VARCHAR),
                    ImmutableList.of(0),
                    ImmutableList.of(),
                    ImmutableList.of(1, 2),
                    0,
                    0,
                    WIDE_VAR_THRESHOLD);
            builder.addPage(new Page(createLongsBlock(partKeys[p]), createStringsBlock(partA[p]), createStringsBlock(partB[p])));
            rawTables[p] = builder.build(false);
        }
        try {
            HashJoinTables tables = createTables(rawTables, router, 0);
            assertThat(tables.capturesPackedPointers()).isTrue();

            int probeCount = 150;
            List<Long> probeKeys = new ArrayList<>(probeCount);
            for (int i = 0; i < probeCount; i++) {
                probeKeys.add(i % 11 == 0 ? null : (i % 9 == 0 ? 99_000L + i : (long) (i % 120) + 1));
            }
            long[] rows = new long[probeCount];
            int[] pointers = new int[probeCount];
            LookupScratch lookupScratch = new LookupScratch(partitions);
            tables.lookup(new Block[] {createLongsBlock(probeKeys)}, probeCount, rows, pointers, lookupScratch);

            // Expand duplicate chains (first match uses captured pointer; chain continuations and misses use NO_POINTER)
            List<Long> allRows = new ArrayList<>();
            List<Integer> allPointers = new ArrayList<>();
            for (int i = 0; i < probeCount; i++) {
                long row = rows[i];
                if (row == NO_ROW) {
                    assertThat(pointers[i]).isEqualTo(NO_POINTER);
                    allRows.add(NO_ROW);
                    allPointers.add(NO_POINTER);
                }
                else {
                    assertThat(pointers[i]).isNotEqualTo(NO_POINTER);
                    allRows.add(row);
                    allPointers.add(pointers[i]);
                    for (long next = tables.next(row); next != NO_ROW; next = tables.next(next)) {
                        allRows.add(next);
                        allPointers.add(NO_POINTER);
                    }
                }
            }
            int total = allRows.size();
            long[] rowArr = allRows.stream().mapToLong(Long::longValue).toArray();
            int[] ptrArr = allPointers.stream().mapToInt(Integer::intValue).toArray();
            List<Type> outTypes = ImmutableList.of(VARCHAR, VARCHAR);
            GatherScratch gatherScratch = new GatherScratch();

            PageBuilder capturedOut = new PageBuilder(outTypes);
            tables.appendOutput(rowArr, ptrArr, 0, total, blockBuilders(capturedOut, 2), gatherScratch);
            capturedOut.declarePositions(total);

            PageBuilder twoPassOut = new PageBuilder(outTypes);
            tables.appendOutput(rowArr, null, 0, total, blockBuilders(twoPassOut, 2), gatherScratch);
            twoPassOut.declarePositions(total);

            PageBuilder expectedOut = new PageBuilder(outTypes);
            BlockBuilder[] expBuilders = blockBuilders(expectedOut, 2);
            for (int i = 0; i < total; i++) {
                if (rowArr[i] == NO_ROW) {
                    expBuilders[0].appendNull();
                    expBuilders[1].appendNull();
                }
                else {
                    rawTables[(int) (rowArr[i] >>> ROW_BITS)].appendOutput(rowArr[i], expBuilders);
                }
            }
            expectedOut.declarePositions(total);

            Page expected = expectedOut.build();
            assertPageEquals(outTypes, capturedOut.build(), expected);
            assertPageEquals(outTypes, twoPassOut.build(), expected);
        }
        finally {
            for (UnchainedJoinTable table : rawTables) {
                table.release();
            }
        }

        // VARCHAR key (probeGeneric pointer capture) with fixed-width overflow output
        var varcharBuilder = new UnchainedJoinTable.Builder(
                STRATEGY_COMPILER,
                ImmutableList.of(VARCHAR, BIGINT, VARCHAR),
                ImmutableList.of(0),
                ImmutableList.of(),
                ImmutableList.of(1),
                0,
                0,
                0);
        varcharBuilder.addPage(new Page(createStringsBlock("k1", "k2", "k3"), createLongsBlock(10L, 20L, 30L), createStringsBlock(wide, wide, wide)));
        UnchainedJoinTable varcharTable = varcharBuilder.build(false);
        try {
            HashJoinTables t = createTables(new UnchainedJoinTable[] {varcharTable}, null, 0);
            assertThat(t.capturesPackedPointers()).isTrue();
            long[] r = new long[3];
            int[] p = new int[3];
            t.lookup(new Block[] {createStringsBlock("k3", "missing", "k1")}, 3, r, p, new LookupScratch(1));
            assertThat(p[0]).isNotEqualTo(NO_POINTER);
            assertThat(p[1]).isEqualTo(NO_POINTER);
            assertThat(p[2]).isNotEqualTo(NO_POINTER);
            PageBuilder out = new PageBuilder(ImmutableList.of(BIGINT));
            t.appendOutput(r, p, 0, 3, blockBuilders(out, 1), new GatherScratch());
            out.declarePositions(3);
            Page page = out.build();
            assertThat(BIGINT.getObjectValue(page.getBlock(0), 0)).isEqualTo(30L);
            assertThat(BIGINT.getObjectValue(page.getBlock(0), 1)).isNull();
            assertThat(BIGINT.getObjectValue(page.getBlock(0), 2)).isEqualTo(10L);
        }
        finally {
            varcharTable.release();
        }

        // VARCHAR key with VARCHAR overflow output needs inline key length -> outputNeedsRecordSlab == true -> capturesPackedPointers == false
        var varcharVarOutBuilder = new UnchainedJoinTable.Builder(
                STRATEGY_COMPILER,
                ImmutableList.of(VARCHAR, VARCHAR),
                ImmutableList.of(0),
                ImmutableList.of(),
                ImmutableList.of(1),
                0,
                0,
                0);
        varcharVarOutBuilder.addPage(new Page(createStringsBlock("k1"), createStringsBlock(wide)));
        UnchainedJoinTable varcharVarOutTable = varcharVarOutBuilder.build(false);
        try {
            assertThat(createTables(new UnchainedJoinTable[] {varcharVarOutTable}, null, 0).capturesPackedPointers()).isFalse();
        }
        finally {
            varcharVarOutTable.release();
        }

        // High-chunk packed pointers (chunkIndex >= 4,096 have bit 31 set, so valid packed pointers are negative)
        int highChunkUnits = 4_097;
        List<UnchainedJoinTable.StagedRows> stagedUnits = new ArrayList<>(highChunkUnits);
        var highChunkBuilder = new UnchainedJoinTable.Builder(
                STRATEGY_COMPILER,
                ImmutableList.of(BIGINT, VARCHAR),
                ImmutableList.of(0),
                ImmutableList.of(),
                ImmutableList.of(1),
                0,
                0,
                0);
        for (int unit = 0; unit < highChunkUnits; unit++) {
            highChunkBuilder.addPage(new Page(createLongsBlock(unit), createStringsBlock(wide + "-u-" + unit)));
            stagedUnits.add(highChunkBuilder.detach());
        }
        UnchainedJoinTable highChunkTable = UnchainedJoinTable.Builder.build(
                stagedUnits,
                highChunkBuilder.format(),
                0,
                MAX_PACKED_CHUNKS,
                false);
        try {
            assertThat(highChunkTable.format().canGatherFromCapturedPointer()).isTrue();
            HashJoinTables highTables = createTables(new UnchainedJoinTable[] {highChunkTable}, null, 0);
            long[] highRows = new long[3];
            int[] highPtrs = new int[3];
            highTables.lookup(new Block[] {createLongsBlock(0L, 4_096L, 999_999L)}, 3, highRows, highPtrs, new LookupScratch(1));
            assertThat(highPtrs[0]).isNotEqualTo(NO_POINTER);
            assertThat(highPtrs[1]).isLessThan(0).isNotEqualTo(NO_POINTER);
            assertThat(highPtrs[2]).isEqualTo(NO_POINTER);

            PageBuilder highCaptured = new PageBuilder(ImmutableList.of(VARCHAR));
            highTables.appendOutput(highRows, highPtrs, 0, 3, blockBuilders(highCaptured, 1), new GatherScratch());
            highCaptured.declarePositions(3);

            PageBuilder highTwoPass = new PageBuilder(ImmutableList.of(VARCHAR));
            highTables.appendOutput(highRows, null, 0, 3, blockBuilders(highTwoPass, 1), new GatherScratch());
            highTwoPass.declarePositions(3);

            Page highExpected = new Page(createStringsBlock(wide + "-u-0", wide + "-u-4096", null));
            assertPageEquals(ImmutableList.of(VARCHAR), highCaptured.build(), highExpected);
            assertPageEquals(ImmutableList.of(VARCHAR), highTwoPass.build(), highExpected);
        }
        finally {
            highChunkTable.release();
        }

        // End-to-end 2-partition PROBE_OUTER join with overflow-only output (exercises HashJoinCursor joinPointers, RLE, duplicate chains, NO_ROW)
        var twoRouter = new LocalPartitionGenerator(createPagePrefixHashGenerator(ImmutableList.of(BIGINT), HASH_COMPILER), 2);
        List<Long> p0Keys = new ArrayList<>();
        List<String> p0A = new ArrayList<>();
        List<String> p0B = new ArrayList<>();
        List<Long> p1Keys = new ArrayList<>();
        List<String> p1A = new ArrayList<>();
        List<String> p1B = new ArrayList<>();
        for (long key = 1; p0Keys.size() < 20 || p1Keys.size() < 20; key++) {
            int part = twoRouter.getPartition(new Page(createLongsBlock(key)), 0);
            if (part == 0 && p0Keys.size() < 20) {
                int copies = p0Keys.size() % 4 == 0 ? 2 : 1; // duplicate chain starting at first key
                for (int c = 0; c < copies; c++) {
                    p0Keys.add(key);
                    p0A.add(wide + "-a-" + key + "-" + c);
                    p0B.add(wide + "-b-" + key + "-" + c);
                }
            }
            else if (part == 1 && p1Keys.size() < 20) {
                p1Keys.add(key);
                p1A.add(wide + "-a-" + key + "-0");
                p1B.add(wide + "-b-" + key + "-0");
            }
        }
        Page e2e0 = new Page(createLongsBlock(p0Keys), createStringsBlock(p0A), createStringsBlock(p0B));
        Page e2e1 = new Page(createLongsBlock(p1Keys), createStringsBlock(p1A), createStringsBlock(p1B));
        var e2eJoin = hashJoin(STRATEGY_COMPILER, 2, ImmutableList.of(BIGINT, VARCHAR, VARCHAR), 0, ImmutableList.of(1, 2));
        var buildFactory = e2eJoin.buildFactory(1, ID);
        var s0 = source(0, _ -> {
            Iterator<Page> pages = ImmutableList.of(e2e0).iterator();
            return () -> pages.hasNext() ? pages.next() : null;
        });
        var s1 = source(1, _ -> {
            Iterator<Page> pages = ImmutableList.of(e2e1).iterator();
            return () -> pages.hasNext() ? pages.next() : null;
        });
        var b0 = TestingExchangeDriver.submit(scheduler, builders.addDriverContext(), s0, buildFactory, s0::close);
        var b1 = TestingExchangeDriver.submit(scheduler, builders.addDriverContext(), s1, buildFactory, s1::close);
        b0.awaitSuccess();
        b1.awaitSuccess();
        buildFactory.close();
        assertThat(e2eJoin.capturesPackedPointers()).isTrue();

        List<Long> e2eProbeKeys = new ArrayList<>();
        List<String> expectedPairs = new ArrayList<>();
        for (long k : p0Keys.stream().distinct().toList()) {
            e2eProbeKeys.add(k);
            long dupCount = p0Keys.stream().filter(x -> x == k).count();
            for (int c = 0; c < dupCount; c++) {
                expectedPairs.add(k + ":" + wide + "-a-" + k + "-" + c + ":" + wide + "-b-" + k + "-" + c);
            }
        }
        for (long k : p1Keys) {
            e2eProbeKeys.add(k);
            expectedPairs.add(k + ":" + wide + "-a-" + k + "-0:" + wide + "-b-" + k + "-0");
        }
        e2eProbeKeys.add(999_999L);
        expectedPairs.add("999999:null:null");
        // Second page: RLE probe key hitting the first duplicate chain 3 times
        long dupKey = p0Keys.getFirst();
        for (int rep = 0; rep < 3; rep++) {
            expectedPairs.add(dupKey + ":" + wide + "-a-" + dupKey + "-0:" + wide + "-b-" + dupKey + "-0");
            expectedPairs.add(dupKey + ":" + wide + "-a-" + dupKey + "-1:" + wide + "-b-" + dupKey + "-1");
        }
        List<String> actualPairs = new ArrayList<>();
        var probe = probeFactory(e2eJoin, 1, ID, PROBE_OUTER, ImmutableList.of(0), ImmutableList.of(0));
        var probeInput = values(new Page(createLongsBlock(e2eProbeKeys)), new Page(RunLengthEncodedBlock.create(BIGINT, dupKey, 3)));
        var probeOutput = new EndpointFactory<Sink>(2, ID, "Result", _ -> batch -> {
            for (int i = 0; i < batch.positionCount(); i++) {
                actualPairs.add(BIGINT.getLong(batch.block(0), i) + ":" + VARCHAR.getObjectValue(batch.block(1), i) + ":" + VARCHAR.getObjectValue(batch.block(2), i));
            }
            return true;
        });
        TestingExchangeDriver.submit(scheduler, readers.addDriverContext(), probeInput, ImmutableList.of(probe), probeOutput, () -> {
            probeInput.close();
            probeOutput.close();
            e2eJoin.noMoreProbes();
        }).awaitSuccess();
        assertThat(actualPairs).containsExactlyElementsOf(expectedPairs);
        assertReservation(0);
    }

    private enum HashRoutingScenario
    {
        VARCHAR_RESIDENT,
        COMPOSITE_PARTIAL_NULL,
        BUILD_PARTIAL_SPILL,
        PROBE_PARTIAL_EVICTION,
    }

    @ParameterizedTest
    @EnumSource(HashRoutingScenario.class)
    void testHashBitRouting(HashRoutingScenario scenario)
            throws Exception
    {
        int partitions = 4;
        String wide = "w".repeat(WIDE_VAR_THRESHOLD + 24);
        switch (scenario) {
            case VARCHAR_RESIDENT -> {
                var join = hashJoin(STRATEGY_COMPILER, partitions, ImmutableList.of(VARCHAR, VARCHAR), ImmutableList.of(0), ImmutableList.of(1), Optional.empty(), Optional.empty(), ImmutableList.of(), false, Optional.empty());
                int distinctKeys = 1_600;
                Map<String, List<String>> expectedByKey = new HashMap<>();
                List<Page> pages = new ArrayList<>(partitions);
                for (int producer = 0; producer < partitions; producer++) {
                    List<String> keys = new ArrayList<>();
                    List<String> vals = new ArrayList<>();
                    for (int i = producer; i < distinctKeys; i += partitions) {
                        String key = "key-" + i;
                        String val = wide + "-v-" + i;
                        keys.add(key);
                        vals.add(val);
                        expectedByKey.computeIfAbsent(key, _ -> new ArrayList<>()).add(val);
                        if (i % 100 == 0) {
                            String dup = wide + "-dup-" + i;
                            keys.add(key);
                            vals.add(dup);
                            expectedByKey.get(key).add(dup);
                        }
                    }
                    if (producer < 2) {
                        keys.add(null);
                        vals.add(wide + "-null-build-" + producer);
                    }
                    pages.add(new Page(createStringsBlock(keys), createStringsBlock(vals)));
                }
                List<TestingExchangeDriver> stagers = submitStagers(builders, task, join, pages, ImmutableList.of(0, 1));
                List<TestingExchangeDriver> finalizers = submitFinalizers(builders, join, partitions);
                assertThat(join.isHashRouted()).isTrue();
                assertThat(join.routeBits()).isEqualTo(2);
                for (TestingExchangeDriver d : Iterables.concat(stagers, finalizers)) {
                    d.awaitSuccess();
                }
                for (int p = 0; p < partitions; p++) {
                    UnchainedJoinTable table = join.lentTable(p);
                    assertThat(table.routeBits()).isEqualTo(2);
                    assertThat(table.rowCount() - table.nonNullRowCount()).isEqualTo(p == 0 ? 2 : 0);
                    int quarter = table.indexCapacity() / 4;
                    for (int q = 0; q < 4; q++) {
                        assertThat(table.directoryRowCount(q * quarter, (q + 1) * quarter)).isPositive();
                    }
                }
                List<String> probeKeys = new ArrayList<>();
                List<String> expected = new ArrayList<>();
                for (int i = 0; i < distinctKeys; i += 2) {
                    String key = "key-" + i;
                    probeKeys.add(key);
                    expectedByKey.get(key).forEach(val -> expected.add(key + ":" + val));
                }
                probeKeys.add("missing-key");
                probeKeys.add(null);
                List<String> actual = new ArrayList<>();
                var probe = probeFactory(join, 1, ID, INNER, ImmutableList.of(0), ImmutableList.of(0));
                read(probe, new Page(createStringsBlock(probeKeys)), _ -> batch -> {
                    for (int i = 0; i < batch.positionCount(); i++) {
                        actual.add(VARCHAR.getObjectValue(batch.block(0), i) + ":" + VARCHAR.getObjectValue(batch.block(1), i));
                    }
                    return true;
                }, join::noMoreProbes).awaitSuccess();
                assertThat(actual).containsExactlyElementsOf(expected);
                assertReservation(0);
            }
            case COMPOSITE_PARTIAL_NULL -> {
                var join = hashJoin(STRATEGY_COMPILER, partitions, ImmutableList.of(BIGINT, BIGINT, VARCHAR), ImmutableList.of(0, 1), ImmutableList.of(2), Optional.empty(), Optional.empty(), ImmutableList.of(), true, Optional.empty());
                List<Page> pages = new ArrayList<>(partitions);
                for (int producer = 0; producer < partitions; producer++) {
                    List<Long> k0 = new ArrayList<>();
                    List<Long> k1 = new ArrayList<>();
                    List<String> vals = new ArrayList<>();
                    for (long i = producer; i < 80; i += partitions) {
                        k0.add(i);
                        k1.add(i * 10);
                        vals.add("v-" + i);
                    }
                    for (long i = producer; i < 64; i += partitions) {
                        k0.add(null);
                        k1.add(1_000 + i);
                        vals.add("nv-" + i);
                    }
                    pages.add(new Page(createLongsBlock(k0), createLongsBlock(k1), createStringsBlock(vals)));
                }
                List<TestingExchangeDriver> stagers = submitStagers(builders, task, join, pages, ImmutableList.of(0, 1, 2));
                List<TestingExchangeDriver> finalizers = submitFinalizers(builders, join, partitions);
                for (TestingExchangeDriver d : Iterables.concat(stagers, finalizers)) {
                    d.awaitSuccess();
                }
                // Partially-null composite build keys (NULL, x) spread across all partitions by x
                long nullPartitions = IntStream.range(0, partitions)
                        .filter(p -> join.lentTable(p).rowCount() > join.lentTable(p).nonNullRowCount())
                        .count();
                assertThat(nullPartitions).isEqualTo(partitions);
                List<Long> p0 = new ArrayList<>();
                List<Long> p1 = new ArrayList<>();
                List<String> expected = new ArrayList<>();
                for (long i = 0; i < 80; i += 2) {
                    p0.add(i);
                    p1.add(i * 10);
                    expected.add(i + ":" + (i * 10) + ":v-" + i);
                }
                p0.add(null);
                p1.add(1_000L);
                expected.add("null:1000:null");
                for (long i = 1; i < 80; i += 2) {
                    expected.add("null:null:v-" + i);
                }
                for (long i = 0; i < 64; i++) {
                    expected.add("null:null:nv-" + i);
                }
                List<String> actual = Collections.synchronizedList(new ArrayList<>());
                var outerFactory = join.outerFactory(2, ID, ImmutableList.of(BIGINT, BIGINT));
                var outerOut = new EndpointFactory<Sink>(3, ID, "Outer", _ -> batch -> {
                    for (int i = 0; i < batch.positionCount(); i++) {
                        actual.add("null:null:" + VARCHAR.getObjectValue(batch.block(2), i));
                    }
                    return true;
                });
                var outerDriver = TestingExchangeDriver.submit(scheduler, readers.addDriverContext(), outerFactory, outerOut, () -> {
                    outerFactory.close();
                    outerOut.close();
                });
                var probe = probeFactory(join, 1, ID, FULL_OUTER, ImmutableList.of(0, 1), ImmutableList.of(0, 1));
                read(probe, new Page(createLongsBlock(p0), createLongsBlock(p1)), _ -> batch -> {
                    for (int i = 0; i < batch.positionCount(); i++) {
                        actual.add(BIGINT.getObjectValue(batch.block(0), i) + ":" + BIGINT.getObjectValue(batch.block(1), i) + ":" + VARCHAR.getObjectValue(batch.block(2), i));
                    }
                    return true;
                }, join::noMoreProbes).awaitSuccess();
                outerDriver.awaitSuccess();
                assertEqualsIgnoreOrder(actual, expected);
                assertReservation(0);
            }
            case BUILD_PARTIAL_SPILL, PROBE_PARTIAL_EVICTION -> {
                boolean buildSpill = scenario == HashRoutingScenario.BUILD_PARTIAL_SPILL;
                List<Page> buildPages = new ArrayList<>(partitions);
                for (int producer = 0; producer < partitions; producer++) {
                    List<Long> keys = new ArrayList<>();
                    List<String> vals = new ArrayList<>();
                    for (long k = producer; k < 2_000; k += partitions) {
                        keys.add(k);
                        vals.add(wide + "-s-" + k);
                    }
                    if (producer == 0) {
                        keys.add(null);
                        vals.add(wide + "-s-null");
                    }
                    buildPages.add(new Page(createLongsBlock(keys), createStringsBlock(vals)));
                }
                List<Long> probeKeys = new ArrayList<>();
                List<String> expected = new ArrayList<>();
                for (long k = 0; k < 2_000; k += 2) {
                    probeKeys.add(k);
                    expected.add(k + ":" + wide + "-s-" + k);
                }
                probeKeys.add(99_999L);
                expected.add("99999:null");
                probeKeys.add(null);
                expected.add("null:null");
                if (buildSpill) {
                    for (long k = 1; k < 2_000; k += 2) {
                        expected.add("null:" + wide + "-s-" + k);
                    }
                    expected.add("null:" + wide + "-s-null");
                }
                var spilling = new SpillTask(SPILL_AT_BUDGET);
                var join = hashJoin(STRATEGY_COMPILER, partitions, ImmutableList.of(BIGINT, VARCHAR), ImmutableList.of(0), ImmutableList.of(1), Optional.empty(), Optional.empty(), ImmutableList.of(), buildSpill, Optional.of(spilling.storage));
                long savedBudget = spilling.task.getQueryContext().getDynamicQueryBudget().orElseThrow().budgetBytes();
                List<TestingExchangeDriver> stagers = submitStagers(spilling.builders, spilling.task, join, buildPages, ImmutableList.of(0, 1));
                List<TestingExchangeDriver> finalizers;
                if (buildSpill) {
                    assertEventually(new Duration(10, SECONDS), () -> {
                        assertThat(stagers).filteredOn(d -> d.done().isDone()).hasSize(partitions - 1);
                        assertThat(stagers).filteredOn(d -> d.blocked().get() == OPERATOR).hasSize(1);
                    });
                    // Spill one partition only so 3 stay resident (exercises setAside in-place hash compaction)
                    evacuateOnePartition(spilling, savedBudget);
                    finalizers = submitFinalizers(spilling.builders, join, partitions);
                }
                else {
                    finalizers = submitFinalizers(spilling.builders, join, partitions);
                    join.localBuildReady().get(10, SECONDS);
                }
                List<String> actual = Collections.synchronizedList(new ArrayList<>());
                List<TestingExchangeDriver> drivers = new ArrayList<>(stagers);
                drivers.addAll(finalizers);
                if (buildSpill) {
                    var outerFactory = join.outerFactory(2, ID, ImmutableList.of(BIGINT));
                    var outerOut = new EndpointFactory<Sink>(3, ID, "SpillOuter", _ -> batch -> {
                        for (int i = 0; i < batch.positionCount(); i++) {
                            actual.add("null:" + VARCHAR.getObjectValue(batch.block(1), i));
                        }
                        return true;
                    });
                    drivers.add(TestingExchangeDriver.submit(scheduler, spilling.readers.addDriverContext(), outerFactory, outerOut, () -> {
                        outerFactory.close();
                        outerOut.close();
                    }));
                }
                var probe = join.probeFactory(1, ID, buildSpill ? FULL_OUTER : PROBE_OUTER, ImmutableList.of(BIGINT), ImmutableList.of(0), ImmutableList.of(), ImmutableList.of(0));
                int half = probeKeys.size() / 2;
                var probeIn = buildSpill
                        ? values(new Page(createLongsBlock(probeKeys)))
                        : values(new Page(createLongsBlock(probeKeys.subList(0, half))), new Page(createLongsBlock(probeKeys.subList(half, probeKeys.size()))));
                var firstBatch = new CountDownLatch(1);
                var resume = SettableFuture.<Void>create();
                var firstOut = new AtomicBoolean(!buildSpill);
                var probeOut = new EndpointFactory<Sink>(2, ID, "SpillResult", context -> batch -> {
                    if (firstOut.getAndSet(false)) {
                        firstBatch.countDown();
                        context.await(resume, OUTPUT);
                    }
                    for (int i = 0; i < batch.positionCount(); i++) {
                        actual.add(BIGINT.getObjectValue(batch.block(0), i) + ":" + VARCHAR.getObjectValue(batch.block(1), i));
                    }
                    return true;
                });
                var probeDriver = TestingExchangeDriver.submit(scheduler, spilling.readers.addDriverContext(), probeIn, ImmutableList.of(probe), probeOut, () -> {
                    probeIn.close();
                    probeOut.close();
                    join.noMoreProbes();
                });
                drivers.add(probeDriver);
                if (!buildSpill) {
                    assertThat(firstBatch.await(10, SECONDS)).isTrue();
                    probeDriver.assertBlocked(OUTPUT);
                    // Wait for build drivers to exit so usedBytes() is quiescent before evacuating one partition
                    for (TestingExchangeDriver d : Iterables.concat(stagers, finalizers)) {
                        d.awaitSuccess();
                    }
                    // Evict one partition only so 3 stay resident (exercises processEvictable selectedPositions + precomputedHashes)
                    evacuateOnePartition(spilling, savedBudget);
                    resume.set(null);
                }
                for (TestingExchangeDriver d : drivers) {
                    d.awaitSuccess();
                }
                assertThat(join.spilledPartitions()).hasSize(1);
                assertThat(join.spilledPartitions().getFirst().loadedRouteBits()).isEqualTo(2);
                assertEqualsIgnoreOrder(actual, expected);
                spilling.assertReleased();
            }
        }
    }

    private enum StagedDynamicFilterCase
    {
        // One skewed producer feeds > per-driver limit unique keys across 8 partitions (SF30 q09 shape)
        SKEWED_UNIQUE_KEYS,
        // Four producers each send the same keys across 4 partitions (deduplicated per hash partition)
        DUPLICATE_KEYS_ACROSS_PRODUCERS,
        // Overflow on one partition publishes ALL and frees all other partitions' shard memory at once
        OVERFLOW_RELEASES_ALL_PARTITIONS,
        // Replicated task-0 build whose probes finish mid-build stops as in stock, publishing nothing for other stages
        REPLICATED_AFTER_PROBES_CLOSE,
        // Short-circuit abandonment publishes none and closes every partition shard's memory
        ABANDON_RELEASES_SHARDS,
        // Borrowed container key column in min/max mode is detached before upstream overwrites backing storage
        CONTAINER_KEY_BORROW_SAFETY,
        // Fewer finalizers than partitions abandon and close every leftover partition shard
        FEWER_FINALIZERS_CLOSES_SHARDS,
        // One finalizer failing while a sibling is mid-shard-finish abandons and closes every shard
        FINALIZER_ABANDON_MID_SHARD_FINISH,
    }

    @ParameterizedTest
    @EnumSource(StagedDynamicFilterCase.class)
    void testStagedBuildDynamicFilterPartitionShards(StagedDynamicFilterCase testCase)
            throws Exception
    {
        switch (testCase) {
            case SKEWED_UNIQUE_KEYS -> {
                int partitions = 8;
                int keyCount = 100;
                // One producer feeds all 100 non-contiguous keys (> 40 distinct and > 60 range rows),
                // while a second producer is empty. Hash-partitioning splits them ~12/partition (< 40).
                DynamicFilterConfig config = new DynamicFilterConfig()
                        .setPartitionedMaxDistinctValuesPerDriver(40)
                        .setPartitionedRangeRowLimitPerDriver(60);
                List<Type> types = ImmutableList.of(BIGINT, BIGINT);
                var collector = JoinDomainCollector.create(task, config, new TypeOperators(), ImmutableMap.of(FILTER, 0), types, ImmutableSet.of(), false, false);
                var join = hashJoin(STRATEGY_COMPILER, partitions, types, 0, ImmutableList.of(1), collector);

                List<Long> keys = IntStream.range(0, keyCount).mapToObj(i -> i * 2L).toList();
                Page fullPage = new Page(createLongsBlock(keys), createLongsBlock(keys));
                Page emptyPage = new Page(createLongsBlock(ImmutableList.of()), createLongsBlock(ImmutableList.of()));
                List<TestingExchangeDriver> stagers = submitStagers(builders, task, join, ImmutableList.of(fullPage, emptyPage), ImmutableList.of(0, 1));
                List<TestingExchangeDriver> finalizers = submitFinalizers(builders, join, partitions);
                for (TestingExchangeDriver driver : Iterables.concat(stagers, finalizers)) {
                    driver.awaitSuccess();
                }
                join.noMoreProbes();

                assertThat(domains()).isEqualTo(ImmutableMap.of(FILTER, Domain.multipleValues(BIGINT, keys)));
                assertReservation(0);
            }
            case DUPLICATE_KEYS_ACROSS_PRODUCERS -> {
                int partitions = 4;
                int keyCount = 32;
                // Each of 4 producers sends all 32 keys (> 20 per-driver limit); per-partition shards
                // deduplicate each hash slice (~8 distinct keys per partition).
                DynamicFilterConfig config = new DynamicFilterConfig()
                        .setPartitionedMaxDistinctValuesPerDriver(20)
                        .setPartitionedRangeRowLimitPerDriver(0);
                List<Type> types = ImmutableList.of(BIGINT, BIGINT);
                var collector = JoinDomainCollector.create(task, config, new TypeOperators(), ImmutableMap.of(FILTER, 0), types, ImmutableSet.of(), false, false);
                var join = hashJoin(STRATEGY_COMPILER, partitions, types, 0, ImmutableList.of(1), collector);

                List<Long> keys = IntStream.range(0, keyCount).mapToObj(i -> i * 2L).toList();
                Page page = new Page(createLongsBlock(keys), createLongsBlock(keys));
                List<TestingExchangeDriver> stagers = submitStagers(builders, task, join, ImmutableList.of(page, page, page, page), ImmutableList.of(0, 1));
                List<TestingExchangeDriver> finalizers = submitFinalizers(builders, join, partitions);
                for (TestingExchangeDriver driver : Iterables.concat(stagers, finalizers)) {
                    driver.awaitSuccess();
                }
                join.noMoreProbes();

                assertThat(domains()).isEqualTo(ImmutableMap.of(FILTER, Domain.multipleValues(BIGINT, keys)));
                assertReservation(0);
            }
            case OVERFLOW_RELEASES_ALL_PARTITIONS -> {
                int partitions = 4;
                DynamicFilterConfig config = new DynamicFilterConfig()
                        .setPartitionedMaxDistinctValuesPerDriver(4)
                        .setPartitionedRangeRowLimitPerDriver(4);
                Session noShortCircuit = Session.builder(TEST_SESSION)
                        .setSystemProperty(JOIN_SHORT_CIRCUIT_ENABLED, "false")
                        .build();
                TaskContext overflowTask = V2DriverHarness.v2TaskContext(
                        executor,
                        executor,
                        noShortCircuit,
                        new TaskStateMachine(new TaskId(new StageId(new QueryId("test_overflow"), 0), 0, 0), executor),
                        DataSize.of(256, MEGABYTE),
                        DataSize.of(1, GIGABYTE));
                PipelineContext overflowBuilders = overflowTask.addPipelineContext(0, true, true, false);
                List<Type> types = ImmutableList.of(BIGINT, BIGINT);
                var collector = JoinDomainCollector.create(overflowTask, config, new TypeOperators(), ImmutableMap.of(FILTER, 0), types, ImmutableSet.of(), false, false);
                var join = hashJoin(STRATEGY_COMPILER, partitions, types, 0, ImmutableList.of(1), collector);

                var gate = SettableFuture.<Void>create();
                List<Long> overflowKeys = IntStream.range(0, 64).mapToObj(i -> i * 2L).toList();
                var staging = getOnlyElement(join.stagingFactories(ID, ImmutableList.of(new StagingProducer(1, ImmutableList.of(0, 1), OptionalInt.of(1))), overflowTask.aggregateUserMemoryContext()));
                var overflowReached = new CountDownLatch(1);
                var src = new EndpointFactory<Source>(0, ID, "OverflowSource", context -> output -> {
                    output.emitFinal(Batch.stable(new Page(createLongsBlock(overflowKeys), createLongsBlock(overflowKeys))));
                    overflowReached.countDown();
                    context.await(gate, SOURCE);
                    // Subsequent batch after ALL must not load or charge DF memory
                    output.emitFinal(Batch.stable(new Page(createLongsBlock(999L), createLongsBlock(999L))));
                });
                var stager = TestingExchangeDriver.submit(scheduler, overflowBuilders.addDriverContext(), src, staging, () -> {
                    src.close();
                    staging.close();
                });
                List<TestingExchangeDriver> finalizers = submitFinalizers(overflowBuilders, join, partitions);
                assertThat(overflowReached.await(10, SECONDS)).isTrue();
                stager.assertBlocked(SOURCE);
                // ALL published immediately during staging; discarding builders leaves zero DF memory across all 4 partitions
                assertThat(overflowTask.getCurrentDynamicFilterDomains().getDynamicFilterDomains()).isEqualTo(ImmutableMap.of(FILTER, Domain.all(BIGINT)));
                join.noMoreProbes();
                assertEventually(new Duration(10, SECONDS), () -> assertThat(overflowTask.getMemoryReservation().toBytes()).isZero());
                gate.set(null);
                stager.awaitSuccess();
                for (TestingExchangeDriver finalizer : finalizers) {
                    finalizer.awaitSuccess();
                }
                assertThat(overflowTask.getCurrentDynamicFilterDomains().getDynamicFilterDomains()).isEqualTo(ImmutableMap.of(FILTER, Domain.all(BIGINT)));
                assertThat(overflowTask.getMemoryReservation().toBytes()).isZero();
            }
            case REPLICATED_AFTER_PROBES_CLOSE, ABANDON_RELEASES_SHARDS -> {
                int partitions = 4;
                boolean replicated = testCase == StagedDynamicFilterCase.REPLICATED_AFTER_PROBES_CLOSE;
                List<Type> types = ImmutableList.of(BIGINT, BIGINT);
                var collector = JoinDomainCollector.create(task, new DynamicFilterConfig(), new TypeOperators(), ImmutableMap.of(FILTER, 0), types, ImmutableSet.of(), replicated, false);
                var join = hashJoin(STRATEGY_COMPILER, partitions, types, 0, ImmutableList.of(1), collector);

                var gate = SettableFuture.<Void>create();
                var firstDelivered = new CountDownLatch(1);
                var staging = getOnlyElement(join.stagingFactories(ID, ImmutableList.of(new StagingProducer(1, ImmutableList.of(0, 1), OptionalInt.of(1))), task.aggregateUserMemoryContext()));
                var src = new EndpointFactory<Source>(0, ID, "AbandonSource", context -> output -> {
                    output.emitFinal(Batch.stable(new Page(createLongsBlock(1L, 3L, 5L, 7L), createLongsBlock(10L, 20L, 30L, 40L))));
                    firstDelivered.countDown();
                    context.await(gate, SOURCE);
                });
                var stager = TestingExchangeDriver.submit(scheduler, builders.addDriverContext(), src, staging, () -> {
                    src.close();
                    staging.close();
                });
                List<TestingExchangeDriver> finalizers = submitFinalizers(builders, join, partitions);
                assertThat(firstDelivered.await(10, SECONDS)).isTrue();
                stager.assertBlocked(SOURCE);
                assertThat(task.getMemoryReservation().toBytes()).isPositive();

                // Probes finish -> short-circuit stops stager + finalizers and releases all shard memory. A partitioned
                // build publishes none, and task 0 of a replicated build no partial domain.
                join.noMoreProbes();
                assertThatThrownBy(() -> stager.done().get(10, SECONDS)).hasCauseInstanceOf(DownstreamFinishedException.class);
                for (TestingExchangeDriver finalizer : finalizers) {
                    assertThatThrownBy(() -> finalizer.done().get(10, SECONDS)).hasCauseInstanceOf(DownstreamFinishedException.class);
                }
                assertThat(domains()).isEqualTo(replicated ? ImmutableMap.of() : ImmutableMap.of(FILTER, Domain.none(BIGINT)));
                assertReservation(0);
            }
            case CONTAINER_KEY_BORROW_SAFETY -> {
                int partitions = 4;
                ArrayType arrayType = new ArrayType(BIGINT);
                DynamicFilterConfig config = new DynamicFilterConfig()
                        .setPartitionedMaxDistinctValuesPerDriver(0)
                        .setPartitionedRangeRowLimitPerDriver(100);
                List<Type> types = ImmutableList.of(arrayType);
                var collector = JoinDomainCollector.create(task, config, new TypeOperators(), ImmutableMap.of(FILTER, 0), types, ImmutableSet.of(), false, false);
                var join = hashJoin(STRATEGY_COMPILER, partitions, types, 0, ImmutableList.of(), collector);

                long[] elements = {1L, 5L, 20L, 30L};
                var staging = getOnlyElement(join.stagingFactories(ID, ImmutableList.of(new StagingProducer(1, ImmutableList.of(0), OptionalInt.of(1))), task.aggregateUserMemoryContext()));
                var src = new EndpointFactory<Source>(0, ID, "BorrowedContainerSource", _ -> output -> {
                    Batch borrowed = Batch.source(2, 1, _ -> false, _ -> ArrayBlock.fromElementBlock(2, Optional.empty(), new int[] {0, 2, 4}, new LongArrayBlock(4, Optional.empty(), elements)))
                            .acquire(true);
                    try {
                        output.emitFinal(borrowed);
                    }
                    finally {
                        borrowed.release();
                    }
                    // Mutate backing storage immediately after emit returns
                    Arrays.fill(elements, 999L);
                });
                var stager = TestingExchangeDriver.submit(scheduler, builders.addDriverContext(), src, staging, () -> {
                    src.close();
                    staging.close();
                });
                List<TestingExchangeDriver> finalizers = submitFinalizers(builders, join, partitions);
                stager.awaitSuccess();
                for (TestingExchangeDriver finalizer : finalizers) {
                    finalizer.awaitSuccess();
                }
                join.noMoreProbes();

                Domain domain = domains().get(FILTER);
                assertThat(domain).isNotNull();
                assertThat(domain.includesNullableValue(createLongsBlock(1L, 5L))).isTrue();
                assertThat(domain.includesNullableValue(createLongsBlock(20L, 30L))).isTrue();
                assertThat(domain.includesNullableValue(createLongsBlock(999L, 999L))).isFalse();
                assertReservation(0);
            }
            case FEWER_FINALIZERS_CLOSES_SHARDS -> {
                int partitions = 4;
                List<Type> types = ImmutableList.of(BIGINT, BIGINT);
                var collector = JoinDomainCollector.create(task, new DynamicFilterConfig(), new TypeOperators(), ImmutableMap.of(FILTER, 0), types, ImmutableSet.of(), false, false);
                var join = hashJoin(STRATEGY_COMPILER, partitions, types, 0, ImmutableList.of(1), collector);

                var gate = SettableFuture.<Void>create();
                var staged = new CountDownLatch(1);
                var staging = getOnlyElement(join.stagingFactories(ID, ImmutableList.of(new StagingProducer(1, ImmutableList.of(0, 1), OptionalInt.of(1))), task.aggregateUserMemoryContext()));
                var src = new EndpointFactory<Source>(0, ID, "FewerFinalizersSource", context -> output -> {
                    output.emitFinal(Batch.stable(new Page(createLongsBlock(1L, 3L, 5L, 7L), createLongsBlock(10L, 20L, 30L, 40L))));
                    staged.countDown();
                    context.await(gate, SOURCE);
                });
                var stager = TestingExchangeDriver.submit(scheduler, builders.addDriverContext(), src, staging, () -> {
                    src.close();
                    staging.close();
                });
                assertThat(staged.await(10, SECONDS)).isTrue();
                stager.assertBlocked(SOURCE);

                var finalizerSrc = join.finalizerSourceFactory(0, ID);
                var finalizerSink = join.finalizerFactory(1, ID);
                var bound = new AtomicInteger();
                List<TestingExchangeDriver> finalizers = new ArrayList<>();
                for (int i = 0; i < 2; i++) {
                    finalizers.add(TestingExchangeDriver.submit(scheduler, builders.addDriverContext(), finalizerSrc, finalizerSink, () -> {
                        if (bound.incrementAndGet() == 2) {
                            finalizerSrc.close();
                            finalizerSink.close();
                        }
                    }));
                }
                assertThatThrownBy(() -> stager.done().get(10, SECONDS)).hasCauseInstanceOf(DownstreamFinishedException.class);
                for (TestingExchangeDriver finalizer : finalizers) {
                    assertThatThrownBy(() -> finalizer.done().get(10, SECONDS)).hasCauseInstanceOf(DownstreamFinishedException.class);
                }
                join.noMoreProbes();
                assertThat(domains()).isEmpty();
                assertReservation(0);
            }
            case FINALIZER_ABANDON_MID_SHARD_FINISH -> {
                List<Type> types = ImmutableList.of(BIGINT, BIGINT);
                var collector = JoinDomainCollector.create(task, new DynamicFilterConfig(), new TypeOperators(), ImmutableMap.of(FILTER, 0), types, ImmutableSet.of(), false, false);
                var join = hashJoin(STRATEGY_COMPILER, 2, types, 0, ImmutableList.of(1), collector);
                var siblingMidFinish = SettableFuture.<Void>create();
                var releaseSibling = SettableFuture.<Void>create();
                var shardContexts = new AtomicInteger();
                AggregatedMemoryContext taskMemory = newProxy(AggregatedMemoryContext.class, (_, method, args) -> {
                    Object result = invokeUnwrapping(method, task.aggregateUserMemoryContext(), args);
                    if (!method.getName().equals("newLocalMemoryContext") || !"JoinDomainCollector".equals(args[0]) || shardContexts.getAndIncrement() != 0) {
                        return result;
                    }
                    LocalMemoryContext local = (LocalMemoryContext) result;
                    return newProxy(LocalMemoryContext.class, (_, localMethod, localArgs) -> {
                        Object localResult = invokeUnwrapping(localMethod, local, localArgs);
                        if (localMethod.getName().equals("setBytes") && localArgs[0].equals(0L) && siblingMidFinish.set(null)) {
                            getFutureValue(releaseSibling);
                        }
                        return localResult;
                    });
                });

                List<Long> keys = IntStream.range(0, 32).mapToObj(i -> i * 2L).toList();
                var staging = getOnlyElement(join.stagingFactories(ID, ImmutableList.of(new StagingProducer(1, ImmutableList.of(0, 1), OptionalInt.of(1))), taskMemory));
                var failure = new IllegalStateException("finalizer failed");
                try (var parallel = FairScheduler.newInstance(3)) {
                    var finalizerSrc = join.finalizerSourceFactory(0, ID);
                    var finalizerSink = join.finalizerFactory(1, ID);
                    var gatedSrc = new EndpointFactory<Source>(0, ID, "GatedFinalizer", context -> {
                        Source delegate = finalizerSrc.create(context);
                        return delegate.localPartition().orElseThrow() == 0 ? delegate : newProxy(Source.class, (_, m, a) -> {
                            Object r = invokeUnwrapping(m, delegate, a);
                            if (m.getName().equals("produce")) {
                                context.await(siblingMidFinish, OPERATOR);
                                throw failure;
                            }
                            return r;
                        });
                    }, finalizerSrc::close);
                    List<TestingExchangeDriver> finalizers = new ArrayList<>();
                    for (int i = 0; i < 2; i++) {
                        var created = new CountDownLatch(1);
                        finalizers.add(TestingExchangeDriver.submit(parallel, builders.addDriverContext(), gatedSrc, finalizerSink, created::countDown));
                        assertThat(created.await(10, SECONDS)).isTrue();
                    }
                    gatedSrc.close();
                    finalizerSink.close();
                    var src = values(new Page(createLongsBlock(keys), createLongsBlock(keys)));
                    var stager = TestingExchangeDriver.submit(parallel, builders.addDriverContext(), src, staging, () -> {
                        src.close();
                        staging.close();
                    });
                    try {
                        stager.awaitSuccess();
                        siblingMidFinish.get(10, SECONDS);
                        finalizers.get(1).assertFailedWith(failure);
                        assertThat(domains()).isEmpty();
                    }
                    finally {
                        releaseSibling.set(null);
                    }
                    finalizers.get(0).awaitSuccess();
                }
                join.noMoreProbes();
                assertThat(domains()).isEmpty();
                assertReservation(0);
            }
        }
    }

    @Test
    void testSortedSearchFilterReductionExceptionSafetyAndSpill()
            throws Exception
    {
        TypeOperators typeOperators = new TypeOperators();
        // 1. Red-on-old observable: counting residual filter invocations proves sorted search
        // drops O(N*M) to O(matches), and handles all-NULL/NaN groups, NULL/NaN probes, and all 4 join types.
        int rowsPerKey = 500;
        List<Long> buildKeys = new ArrayList<>();
        List<Double> buildVals = new ArrayList<>();
        for (long key = 1; key <= 2; key++) {
            for (int v = rowsPerKey - 1; v >= 0; v--) {
                buildKeys.add(key);
                buildVals.add((double) v);
            }
            buildKeys.add(key);
            buildVals.add(null);
            buildKeys.add(key);
            buildVals.add(Double.NaN);
        }
        // Key 99: all-NULL/all-NaN build group (D1)
        buildKeys.add(99L);
        buildVals.add(null);
        buildKeys.add(99L);
        buildVals.add(Double.NaN);
        Page buildPage = new Page(createLongsBlock(buildKeys), createDoublesBlock(buildVals));

        // Probe: 50 rows on key 1, 50 rows on key 2, 1 row on all-NULL key 99, 1 NULL bound on key 1, 1 NaN bound on key 1
        List<Long> probeKeys = new ArrayList<>();
        List<Double> probeLo = new ArrayList<>();
        List<Double> probeHi = new ArrayList<>();
        for (int i = 0; i < 50; i++) {
            double lo = i * 10.0;
            probeKeys.add(1L);
            probeLo.add(lo);
            probeHi.add(lo + 2.0);
            probeKeys.add(2L);
            probeLo.add(lo);
            probeHi.add(lo + 2.0);
        }
        probeKeys.add(99L);
        probeLo.add(0.0);
        probeHi.add(100.0);
        probeKeys.add(1L);
        probeLo.add(null);
        probeHi.add(10.0);
        probeKeys.add(1L);
        probeLo.add(Double.NaN);
        probeHi.add(10.0);
        Page probePage = new Page(createLongsBlock(probeKeys), createDoublesBlock(probeLo), createDoublesBlock(probeHi));

        for (JoinType joinType : ImmutableList.of(INNER, PROBE_OUTER, LOOKUP_OUTER, FULL_OUTER)) {
            boolean outer = isOuterBuild(joinType);
            AtomicLong filterCalls = new AtomicLong();
            JoinFilterFunctionFactory countingFilter = (_, _, pages) -> (leftAddress, rightPosition, rightPage) -> {
                filterCalls.incrementAndGet();
                int buildPos = (int) leftAddress;
                Block bBlock = pages.getFirst().getBlock(1);
                Block loBlock = rightPage.getBlock(0);
                Block hiBlock = rightPage.getBlock(1);
                if (bBlock.isNull(buildPos) || loBlock.isNull(rightPosition) || hiBlock.isNull(rightPosition)) {
                    return false;
                }
                double b = DOUBLE.getDouble(bBlock, buildPos);
                double lo = DOUBLE.getDouble(loBlock, rightPosition);
                double hi = DOUBLE.getDouble(hiBlock, rightPosition);
                return b >= lo && b <= hi;
            };
            SortedSearchSpec spec = new SortedSearchSpec(
                    1,
                    typeOperators,
                    ImmutableList.of(ProbeBound.channel(0, false, true), ProbeBound.channel(1, true, true)));
            var join = hashJoin(
                    STRATEGY_COMPILER,
                    1,
                    ImmutableList.of(BIGINT, DOUBLE),
                    ImmutableList.of(0),
                    ImmutableList.of(1),
                    Optional.empty(),
                    Optional.of(countingFilter),
                    ImmutableList.of(1),
                    outer,
                    Optional.empty(),
                    true,
                    Optional.of(spec));
            build(join, buildPage).awaitSuccess();
            List<String> actual = Collections.synchronizedList(new ArrayList<>());
            TestingExchangeDriver outerDriver = null;
            if (outer) {
                var outerFactory = join.outerFactory(2, ID, ImmutableList.of(BIGINT));
                var outerOut = new EndpointFactory<Sink>(3, ID, "SortedOuter", _ -> batch -> {
                    for (int i = 0; i < batch.positionCount(); i++) {
                        actual.add("null:" + DOUBLE.getObjectValue(batch.block(1), i));
                    }
                    return true;
                });
                outerDriver = TestingExchangeDriver.submit(scheduler, readers.addDriverContext(), outerFactory, outerOut, () -> {
                    outerFactory.close();
                    outerOut.close();
                });
            }
            var probe = join.probeFactory(1, ID, joinType, ImmutableList.of(BIGINT, DOUBLE, DOUBLE), ImmutableList.of(0), ImmutableList.of(1, 2), ImmutableList.of(0));
            read(probe, probePage, _ -> batch -> {
                for (int i = 0; i < batch.positionCount(); i++) {
                    actual.add(BIGINT.getObjectValue(batch.block(0), i) + ":" + DOUBLE.getObjectValue(batch.block(1), i));
                }
                return true;
            }, join::noMoreProbes).awaitSuccess();
            if (outerDriver != null) {
                outerDriver.awaitSuccess();
            }
            // 100 matching probes * 3 matches = 300 filter evaluations (vs >50,000 without sorted links)
            assertThat(filterCalls.get()).as("filter calls for %s", joinType).isEqualTo(300L);
            int expectedMatched = 300;
            int expectedPadded = (joinType == PROBE_OUTER || joinType == FULL_OUTER) ? 3 : 0;
            int expectedUnmatched = outer ? (buildKeys.size() - expectedMatched) : 0;
            assertThat(actual).as("row count for %s", joinType).hasSize(expectedMatched + expectedPadded + expectedUnmatched);
            if (outer) {
                // All 3 NULLs and 3 NaNs on build side (including key 99's all-NULL/NaN group) must emit unmatched
                assertThat(actual.stream().filter("null:null"::equals).count()).isEqualTo(3L);
                assertThat(actual.stream().filter("null:NaN"::equals).count()).isEqualTo(3L);
            }
            assertReservation(0);
        }

        // 2. Exception safety, conjunct order, and InputChannels compaction: computed bound
        // declares InputChannels(1) and reads compacted channel 0 (throwing if evaluated on 0.0),
        // verifying both InputChannels remapping and short-circuiting in conjunct order.
        Supplier<PageProjection> throwingBound = () -> new PageProjection()
        {
            @Override
            public boolean isDeterministic()
            {
                return true;
            }

            @Override
            public InputChannels getInputChannels()
            {
                return new InputChannels(1);
            }

            @Override
            public Block project(ConnectorSession session, SourcePage page, SelectedPositions selectedPositions)
            {
                assertThat(page.getChannelCount()).isEqualTo(1);
                Block src = page.getBlock(0);
                BlockBuilder out = DOUBLE.createBlockBuilder(null, selectedPositions.size());
                int[] positions = selectedPositions.isList() ? selectedPositions.getPositions() : null;
                for (int i = 0; i < selectedPositions.size(); i++) {
                    int pos = positions != null ? positions[selectedPositions.getOffset() + i] : selectedPositions.getOffset() + i;
                    double val = DOUBLE.getDouble(src, pos);
                    if (val == 0.0) {
                        throw new IllegalStateException("Computed bound evaluated on filtered-out probe row");
                    }
                    DOUBLE.writeDouble(out, val + 2.0);
                }
                return out.build();
            }
        };
        JoinFilterFunctionFactory rangeFilter = (_, _, pages) -> (leftAddress, rightPosition, rightPage) -> {
            double b = DOUBLE.getDouble(pages.getFirst().getBlock(1), (int) leftAddress);
            double lo = DOUBLE.getDouble(rightPage.getBlock(0), rightPosition);
            double hiBase = DOUBLE.getDouble(rightPage.getBlock(1), rightPosition);
            return b >= lo && b <= hiBase + 2.0;
        };
        // 2a. Lower bound before computed throwing upper bound (channel 1 -> compacted channel 0)
        var lazyJoin = hashJoin(
                STRATEGY_COMPILER,
                1,
                ImmutableList.of(BIGINT, DOUBLE),
                ImmutableList.of(0),
                ImmutableList.of(1),
                Optional.empty(),
                Optional.of(rangeFilter),
                ImmutableList.of(1),
                false,
                Optional.empty(),
                true,
                Optional.of(new SortedSearchSpec(1, typeOperators, ImmutableList.of(ProbeBound.channel(0, false, true), ProbeBound.computed(throwingBound, true, true)))));
        build(lazyJoin, new Page(createLongsBlock(1L, 1L, 99L), createDoublesBlock(10.0, 20.0, null))).awaitSuccess();
        Page lazyProbe = new Page(
                createLongsBlock(777L, null, 99L, 1L, 1L),
                createDoublesBlock(0.0, 0.0, 0.0, 999.0, 10.0),
                createDoublesBlock(0.0, 0.0, 0.0, 0.0, 19.0));
        List<String> lazyOut = new ArrayList<>();
        read(lazyJoin.probeFactory(1, ID, PROBE_OUTER, ImmutableList.of(BIGINT, DOUBLE, DOUBLE), ImmutableList.of(0), ImmutableList.of(1, 2), ImmutableList.of(0)), lazyProbe, _ -> batch -> {
            for (int i = 0; i < batch.positionCount(); i++) {
                lazyOut.add(BIGINT.getObjectValue(batch.block(0), i) + ":" + DOUBLE.getObjectValue(batch.block(1), i));
            }
            return true;
        }, lazyJoin::noMoreProbes).awaitSuccess();
        assertThat(lazyOut).containsExactly("777:null", "null:null", "99:null", "1:null", "1:10.0", "1:20.0");
        assertReservation(0);

        // 2b. Upper bound before computed throwing lower bound: NULL or too-low upper bound must
        // eliminate the row before the lower bound runs; reversing the order throws.
        JoinFilterFunctionFactory upperFirstFilter = (_, _, pages) -> (leftAddress, rightPosition, rightPage) -> {
            Block hiBlock = rightPage.getBlock(0);
            if (hiBlock.isNull(rightPosition)) {
                return false;
            }
            double b = DOUBLE.getDouble(pages.getFirst().getBlock(1), (int) leftAddress);
            double hi = DOUBLE.getDouble(hiBlock, rightPosition);
            double loBase = DOUBLE.getDouble(rightPage.getBlock(1), rightPosition);
            return b <= hi && b >= loBase + 2.0;
        };
        var upperFirstJoin = hashJoin(
                STRATEGY_COMPILER,
                1,
                ImmutableList.of(BIGINT, DOUBLE),
                ImmutableList.of(0),
                ImmutableList.of(1),
                Optional.empty(),
                Optional.of(upperFirstFilter),
                ImmutableList.of(1),
                false,
                Optional.empty(),
                true,
                Optional.of(new SortedSearchSpec(1, typeOperators, ImmutableList.of(ProbeBound.channel(0, true, true), ProbeBound.computed(throwingBound, false, true)))));
        build(upperFirstJoin, new Page(createLongsBlock(1L, 1L, 1L), createDoublesBlock(10.0, 20.0, 30.0))).awaitSuccess();
        // Rows with loBase=0.0 have hi=NULL or hi=5.0 (< 10.0); surviving row (hi=15.0, loBase=25.0)
        // moves start past hi=15.0 and is eliminated by the post-loop upper-bound re-check.
        Page upperFirstProbe = new Page(
                createLongsBlock(1L, 1L, 1L, 1L),
                createDoublesBlock(null, 5.0, 15.0, 25.0),
                createDoublesBlock(0.0, 0.0, 25.0, 15.0));
        List<String> upperFirstOut = new ArrayList<>();
        read(upperFirstJoin.probeFactory(1, ID, PROBE_OUTER, ImmutableList.of(BIGINT, DOUBLE, DOUBLE), ImmutableList.of(0), ImmutableList.of(1, 2), ImmutableList.of(0)), upperFirstProbe, _ -> batch -> {
            for (int i = 0; i < batch.positionCount(); i++) {
                upperFirstOut.add(BIGINT.getObjectValue(batch.block(0), i) + ":" + DOUBLE.getObjectValue(batch.block(1), i));
            }
            return true;
        }, upperFirstJoin::noMoreProbes).awaitSuccess();
        assertThat(upperFirstOut).containsExactly("1:null", "1:null", "1:null", "1:20.0");
        assertReservation(0);

        // Reversed conjunct order (throwing lower bound first) must throw on the NULL-hi row
        var lowerFirstThrows = hashJoin(
                STRATEGY_COMPILER,
                1,
                ImmutableList.of(BIGINT, DOUBLE),
                ImmutableList.of(0),
                ImmutableList.of(1),
                Optional.empty(),
                Optional.of(upperFirstFilter),
                ImmutableList.of(1),
                false,
                Optional.empty(),
                true,
                Optional.of(new SortedSearchSpec(1, typeOperators, ImmutableList.of(ProbeBound.computed(throwingBound, false, true), ProbeBound.channel(0, true, true)))));
        build(lowerFirstThrows, new Page(createLongsBlock(1L, 1L), createDoublesBlock(10.0, 20.0))).awaitSuccess();
        Page lowerFirstProbe = new Page(createLongsBlock(1L), createDoublesBlock((Double) null), createDoublesBlock(0.0));
        assertThatThrownBy(() -> read(lowerFirstThrows.probeFactory(1, ID, INNER, ImmutableList.of(BIGINT, DOUBLE, DOUBLE), ImmutableList.of(0), ImmutableList.of(1, 2), ImmutableList.of(0)), lowerFirstProbe, _ -> _ -> true, lowerFirstThrows::noMoreProbes).done().get(10, SECONDS))
                .hasRootCauseInstanceOf(IllegalStateException.class)
                .hasRootCauseMessage("Computed bound evaluated on filtered-out probe row");
        assertReservation(0);

        // 3. Spill + mid-probe eviction + SavedRow resume with computed upper bound
        int partitions = 2;
        var spilling = new SpillTask(SPILL_AT_BUDGET);
        AtomicInteger savedRowBoundEvals = new AtomicInteger();
        Supplier<PageProjection> plusFive = () -> new PageProjection()
        {
            @Override
            public boolean isDeterministic()
            {
                return true;
            }

            @Override
            public InputChannels getInputChannels()
            {
                return new InputChannels(0);
            }

            @Override
            public Block project(ConnectorSession session, SourcePage page, SelectedPositions selectedPositions)
            {
                assertThat(page.getChannelCount()).isEqualTo(1);
                Block src = page.getBlock(0);
                BlockBuilder out = DOUBLE.createBlockBuilder(null, selectedPositions.size());
                int[] positions = selectedPositions.isList() ? selectedPositions.getPositions() : null;
                for (int i = 0; i < selectedPositions.size(); i++) {
                    int pos = positions != null ? positions[selectedPositions.getOffset() + i] : selectedPositions.getOffset() + i;
                    if (src.isNull(pos)) {
                        out.appendNull();
                    }
                    else {
                        double val = DOUBLE.getDouble(src, pos);
                        if (val == 100.0) {
                            savedRowBoundEvals.incrementAndGet();
                        }
                        DOUBLE.writeDouble(out, val + 8500.0);
                    }
                }
                return out.build();
            }
        };
        JoinFilterFunctionFactory spillFilter = (_, _, pages) -> (leftAddress, rightPosition, rightPage) -> {
            Block bBlock = pages.getFirst().getBlock(1);
            Block loBlock = rightPage.getBlock(0);
            if (bBlock.isNull((int) leftAddress) || loBlock.isNull(rightPosition)) {
                return false;
            }
            double b = DOUBLE.getDouble(bBlock, (int) leftAddress);
            double lo = DOUBLE.getDouble(loBlock, rightPosition);
            return b >= lo && b <= lo + 8500.0;
        };
        var spillJoin = hashJoin(
                STRATEGY_COMPILER,
                partitions,
                ImmutableList.of(BIGINT, DOUBLE, VARCHAR),
                ImmutableList.of(0),
                ImmutableList.of(1),
                Optional.empty(),
                Optional.of(spillFilter),
                ImmutableList.of(1),
                false,
                Optional.of(spilling.storage),
                true,
                Optional.of(new SortedSearchSpec(1, typeOperators, ImmutableList.of(ProbeBound.channel(0, false, true), ProbeBound.computed(plusFive, true, true)))));
        String pad = "p".repeat(120);
        // Key 0 has 9,500 rows (dominating its partition and exceeding MAX_BATCH_SIZE=8192 so
        // the first output batch pauses mid-chain and largest-first eviction saves a SavedRow,
        // exercising SavedRow + startSavedRow + next on replay)
        List<Page> spillBuildPages = new ArrayList<>();
        {
            List<Long> bKeys = new ArrayList<>();
            List<Double> bVals = new ArrayList<>();
            List<String> bPads = new ArrayList<>();
            for (int v = 9499; v >= 0; v--) {
                bKeys.add(0L);
                bVals.add((double) v);
                bPads.add(pad);
            }
            spillBuildPages.add(new Page(createLongsBlock(bKeys), createDoublesBlock(bVals), createStringsBlock(bPads)));
        }
        {
            List<Long> bKeys = new ArrayList<>();
            List<Double> bVals = new ArrayList<>();
            List<String> bPads = new ArrayList<>();
            for (long key = 1; key < 20; key++) {
                for (int v = 0; v < 5; v++) {
                    bKeys.add(key);
                    bVals.add((double) v);
                    bPads.add(pad);
                }
            }
            spillBuildPages.add(new Page(createLongsBlock(bKeys), createDoublesBlock(bVals), createStringsBlock(bPads)));
        }
        long savedBudget = spilling.task.getQueryContext().getDynamicQueryBudget().orElseThrow().budgetBytes();
        List<TestingExchangeDriver> stagers = submitStagers(spilling.builders, spilling.task, spillJoin, spillBuildPages, ImmutableList.of(0, 1, 2));
        List<TestingExchangeDriver> finalizers = submitFinalizers(spilling.builders, spillJoin, partitions);
        spillJoin.localBuildReady().get(10, SECONDS);

        // Probe key 0 (matches 100..8600 = 8,501 rows > MAX_BATCH_SIZE=8192, pausing mid-chain after
        // the first batch so eviction saves a SavedRow), then another probe page hitting key 0 again
        // (diverted and replayed via startBatch on the reloaded finalized table) plus a miss.
        List<String> expected = new ArrayList<>();
        for (int v = 100; v <= 8600; v++) {
            expected.add("0:" + (double) v);
        }
        for (int v = 9000; v <= 9499; v++) {
            expected.add("0:" + (double) v);
        }
        for (int v = 0; v < 5; v++) {
            expected.add("1:" + (double) v);
        }
        expected.add("999:null");
        var probe = spillJoin.probeFactory(1, ID, PROBE_OUTER, ImmutableList.of(BIGINT, DOUBLE), ImmutableList.of(0), ImmutableList.of(1), ImmutableList.of(0));
        var probeIn = values(
                new Page(createLongsBlock(0L, 1L), createDoublesBlock(100.0, 0.0)),
                new Page(createLongsBlock(0L, 999L), createDoublesBlock(9000.0, 0.0)));
        var firstBatch = new CountDownLatch(1);
        var resume = SettableFuture.<Void>create();
        var firstOut = new AtomicBoolean(true);
        List<String> spillActual = Collections.synchronizedList(new ArrayList<>());
        var probeOut = new EndpointFactory<Sink>(2, ID, "SortedSpillOut", context -> batch -> {
            if (firstOut.getAndSet(false)) {
                firstBatch.countDown();
                context.await(resume, OUTPUT);
            }
            for (int i = 0; i < batch.positionCount(); i++) {
                spillActual.add(BIGINT.getObjectValue(batch.block(0), i) + ":" + DOUBLE.getObjectValue(batch.block(1), i));
            }
            return true;
        });
        var probeDriver = TestingExchangeDriver.submit(scheduler, spilling.readers.addDriverContext(), probeIn, ImmutableList.of(probe), probeOut, () -> {
            probeIn.close();
            probeOut.close();
            spillJoin.noMoreProbes();
        });
        assertThat(firstBatch.await(10, SECONDS)).isTrue();
        probeDriver.assertBlocked(OUTPUT);
        for (TestingExchangeDriver d : Iterables.concat(stagers, finalizers)) {
            d.awaitSuccess();
        }
        evacuateOnePartition(spilling, savedBudget);
        resume.set(null);
        probeDriver.awaitSuccess();
        assertThat(spillJoin.spilledPartitions()).hasSize(1);
        // 100.0 is evaluated once in startBatch and a second time in startSavedRow on mid-chain resume
        assertThat(savedRowBoundEvals.get()).isEqualTo(2);
        assertEqualsIgnoreOrder(spillActual, expected);
        spilling.assertReleased();
    }

    @Test
    void testZeroKeyJoin()
            throws Exception
    {
        // 1. Multi-driver staged build into one partition with empty build output channels (storedChannels empty)
        List<Page> stagedPages = ImmutableList.of(new Page(createLongsBlock(10L, 20L)), new Page(createLongsBlock(30L)));
        var emptyOutJoin = hashJoin(STRATEGY_COMPILER, 1, ImmutableList.of(BIGINT), ImmutableList.of(), ImmutableList.of(), Optional.empty(), Optional.empty(), false);
        List<TestingExchangeDriver> stagers = submitStagers(builders, task, emptyOutJoin, stagedPages, ImmutableList.of(0));
        List<TestingExchangeDriver> finalizers = submitFinalizers(builders, emptyOutJoin, 1);
        emptyOutJoin.localBuildReady().get(10, SECONDS);
        List<Long> matchedProbe = Collections.synchronizedList(new ArrayList<>());
        read(emptyOutJoin.probeFactory(1, ID, INNER, ImmutableList.of(BIGINT), ImmutableList.of(), ImmutableList.of(), ImmutableList.of(0)), new Page(createLongsBlock(1L, 2L)), _ -> batch -> {
            assertThat(batch.channelCount()).isEqualTo(1);
            for (int i = 0; i < batch.positionCount(); i++) {
                matchedProbe.add(BIGINT.getLong(batch.block(0), i));
            }
            return true;
        }, emptyOutJoin::noMoreProbes).awaitSuccess();
        for (TestingExchangeDriver driver : Iterables.concat(stagers, finalizers)) {
            driver.awaitSuccess();
        }
        assertEqualsIgnoreOrder(matchedProbe, ImmutableList.of(1L, 1L, 1L, 2L, 2L, 2L));
        assertReservation(0);

        // 2. FULL_OUTER staged build: empty probe emits all build rows unmatched; non-empty marks all visited
        for (boolean emptyProbe : ImmutableList.of(true, false)) {
            var fullJoin = hashJoin(STRATEGY_COMPILER, 1, ImmutableList.of(BIGINT), ImmutableList.of(), ImmutableList.of(0), Optional.empty(), Optional.empty(), true);
            List<TestingExchangeDriver> fullStagers = submitStagers(builders, task, fullJoin, stagedPages, ImmutableList.of(0));
            List<TestingExchangeDriver> fullFinalizers = submitFinalizers(builders, fullJoin, 1);
            fullJoin.localBuildReady().get(10, SECONDS);
            List<String> actual = Collections.synchronizedList(new ArrayList<>());
            Function<ExecutionContext, Sink> collect = _ -> batch -> {
                for (int i = 0; i < batch.positionCount(); i++) {
                    actual.add(BIGINT.getObjectValue(batch.block(0), i) + ":" + BIGINT.getObjectValue(batch.block(1), i));
                }
                return true;
            };
            var outerFactory = fullJoin.outerFactory(2, ID, ImmutableList.of(BIGINT));
            var outerOut = new EndpointFactory<>(3, ID, "ZeroKeyOuter", collect);
            var outerDriver = TestingExchangeDriver.submit(scheduler, readers.addDriverContext(), outerFactory, outerOut, () -> {
                outerFactory.close();
                outerOut.close();
            });
            Page probePage = emptyProbe ? new Page(0, createLongsBlock(ImmutableList.of())) : new Page(createLongsBlock(7L));
            read(fullJoin.probeFactory(1, ID, FULL_OUTER, ImmutableList.of(BIGINT), ImmutableList.of(), ImmutableList.of(), ImmutableList.of(0)), probePage, collect, fullJoin::noMoreProbes).awaitSuccess();
            outerDriver.awaitSuccess();
            for (TestingExchangeDriver driver : Iterables.concat(fullStagers, fullFinalizers)) {
                driver.awaitSuccess();
            }
            assertEqualsIgnoreOrder(actual, emptyProbe ? ImmutableList.of("null:10", "null:20", "null:30") : ImmutableList.of("7:10", "7:20", "7:30"));
            assertReservation(0);
        }

        // 3. Spilling zero-key PROBE_OUTER with mid-probe eviction and replay (no synthetic key in probe runs). A filter
        // that rejects some pairs reloads with the build, and replay decides each pair once. A join that reads no probe
        // column spills zero-width rows, from a probe's own buffer or the pool of a branch replay
        testZeroKeySpill(false, ImmutableList.of(0), false);
        testZeroKeySpill(true, ImmutableList.of(0), false);
        testZeroKeySpill(false, ImmutableList.of(), false);
        testZeroKeySpill(false, ImmutableList.of(), true);
    }

    private void testZeroKeySpill(boolean filtered, List<Integer> probeOutputs, boolean branchReplay)
            throws Exception
    {
        var spilling = new SpillTask(SPILL_AT_BUDGET);
        Optional<JoinFilterFunctionFactory> filter = filtered
                ? Optional.of((_, _, pages) -> (leftPosition, rightPosition, rightPage) ->
                BIGINT.getLong(pages.getFirst().getBlock(0), leftPosition) >= 3_000 * BIGINT.getLong(rightPage.getBlock(0), rightPosition))
                : Optional.empty();
        List<Integer> filterChannels = filtered ? ImmutableList.of(0) : ImmutableList.of();
        var spillJoin = hashJoin(STRATEGY_COMPILER, 1, ImmutableList.of(BIGINT), ImmutableList.of(), ImmutableList.of(0), Optional.empty(), filter, filterChannels, false, Optional.of(spilling.storage));
        long savedBudget = spilling.task.getQueryContext().getDynamicQueryBudget().orElseThrow().budgetBytes();
        List<TestingExchangeDriver> spillStagers = submitStagers(spilling.builders, spilling.task, spillJoin, ImmutableList.of(new Page(createLongSequenceBlock(0, 9_000))), ImmutableList.of(0));
        List<TestingExchangeDriver> spillFinalizers = submitFinalizers(spilling.builders, spillJoin, 1);
        spillJoin.localBuildReady().get(10, SECONDS);
        var firstBatch = new CountDownLatch(1);
        var resume = SettableFuture.<Void>create();
        var firstOut = new AtomicBoolean(true);
        AtomicLong rows = new AtomicLong();
        AtomicLong firstRowMatches = new AtomicLong();
        Function<ExecutionContext, Sink> count = context -> batch -> {
            if (firstOut.getAndSet(false)) {
                firstBatch.countDown();
                context.await(resume, OUTPUT);
            }
            rows.addAndGet(batch.positionCount());
            for (int i = 0; !probeOutputs.isEmpty() && i < batch.positionCount(); i++) {
                if (BIGINT.getLong(batch.block(0), i) == 1L) {
                    firstRowMatches.incrementAndGet();
                }
            }
            return true;
        };
        OperatorFactory probe;
        Optional<TestingExchangeDriver> replayDriver = Optional.empty();
        if (branchReplay) {
            var branch = spillJoin.branchProbeFactories(1, ID, PROBE_OUTER, ImmutableList.of(BIGINT), ImmutableList.of(), filterChannels, probeOutputs, spilling.task.aggregateUserMemoryContext());
            probe = branch.probe();
            var replayOut = new EndpointFactory<>(3, ID, "ZeroKeyReplayOut", count);
            replayDriver = Optional.of(TestingExchangeDriver.submit(scheduler, spilling.readers.addDriverContext(), branch.replaySource(), replayOut, () -> {
                branch.replaySource().close();
                replayOut.close();
            }));
        }
        else {
            probe = spillJoin.probeFactory(1, ID, PROBE_OUTER, ImmutableList.of(BIGINT), ImmutableList.of(), filterChannels, probeOutputs);
        }
        var probeIn = values(new Page(createLongsBlock(1L)), new Page(createLongsBlock(2L)));
        var probeOut = new EndpointFactory<>(2, ID, "ZeroKeySpillOut", count);
        var probeDriver = TestingExchangeDriver.submit(scheduler, spilling.readers.addDriverContext(), probeIn, ImmutableList.of(probe), probeOut, () -> {
            probeIn.close();
            probeOut.close();
            spillJoin.noMoreProbes();
        });
        assertThat(firstBatch.await(10, SECONDS)).isTrue();
        probeDriver.assertBlocked(OUTPUT);
        for (TestingExchangeDriver driver : Iterables.concat(spillStagers, spillFinalizers)) {
            driver.awaitSuccess();
        }
        evacuateOnePartition(spilling, savedBudget);
        resume.set(null);
        probeDriver.awaitSuccess();
        if (replayDriver.isPresent()) {
            replayDriver.get().awaitSuccess();
        }
        assertThat(spillJoin.spilledPartitions()).hasSize(1);
        assertThat(rows.get()).isEqualTo(filtered ? 9_000L : 18_000L);
        if (!probeOutputs.isEmpty()) {
            assertThat(firstRowMatches.get()).isEqualTo(filtered ? 6_000L : 9_000L);
        }
        spilling.assertReleased();
    }

    private void evacuateOnePartition(SpillTask spilling, long savedBudget)
            throws Exception
    {
        var budget = spilling.task.getQueryContext().getDynamicQueryBudget().orElseThrow();
        long used = budget.usedBytes();
        int runsBefore = listFiles(spillPath).size();
        budget.setBudget(used - 1, EVACUATION);
        assertEventually(new Duration(10, SECONDS), () -> {
            assertThat(budget.usedBytes()).isLessThan(used);
            assertThat(listFiles(spillPath)).hasSize(runsBefore + 1);
        });
        budget.setBudget(savedBudget, ROUTINE);
    }

    private List<TestingExchangeDriver> submitStagers(PipelineContext pipeline, TaskContext taskContext, HashJoin join, List<Page> pages, List<Integer> channels)
    {
        var staging = getOnlyElement(join.stagingFactories(ID, ImmutableList.of(new StagingProducer(1, channels, OptionalInt.of(pages.size()))), taskContext.aggregateUserMemoryContext()));
        var done = new AtomicInteger();
        List<TestingExchangeDriver> drivers = new ArrayList<>(pages.size());
        for (Page page : pages) {
            var src = values(page);
            drivers.add(TestingExchangeDriver.submit(scheduler, pipeline.addDriverContext(), src, staging, () -> {
                src.close();
                if (done.incrementAndGet() == pages.size()) {
                    staging.close();
                }
            }));
        }
        return drivers;
    }

    private List<TestingExchangeDriver> submitFinalizers(PipelineContext pipeline, HashJoin join, int partitions)
    {
        var src = join.finalizerSourceFactory(0, ID);
        var sink = join.finalizerFactory(1, ID);
        var done = new AtomicInteger();
        List<TestingExchangeDriver> drivers = new ArrayList<>(partitions);
        for (int p = 0; p < partitions; p++) {
            drivers.add(TestingExchangeDriver.submit(scheduler, pipeline.addDriverContext(), src, sink, () -> {
                if (done.incrementAndGet() == partitions) {
                    src.close();
                    sink.close();
                }
            }));
        }
        return drivers;
    }

    @SuppressWarnings("unchecked")
    private static ValueBlock failingRetentionBlock(Block delegate, RuntimeException failure)
    {
        return newProxy(ValueBlock.class, (_, method, arguments) -> {
            if (method.getName().equals("retainedBytesForEachPart")) {
                ((ObjLongConsumer<Object>) arguments[0]).accept(new Object(), 100_000L);
                throw failure;
            }
            return method.invoke(delegate, arguments);
        });
    }
}
