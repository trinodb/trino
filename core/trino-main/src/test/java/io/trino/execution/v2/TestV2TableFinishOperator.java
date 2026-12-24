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

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import com.google.common.util.concurrent.ListenableFuture;
import com.google.common.util.concurrent.SettableFuture;
import io.airlift.slice.Slice;
import io.airlift.slice.Slices;
import io.trino.execution.TableExecuteContextManager;
import io.trino.execution.v2.scheduler.DriverScheduler.DownstreamFinishedException;
import io.trino.metadata.TestingFunctionResolution;
import io.trino.operator.FlatHashStrategyCompiler;
import io.trino.operator.NullSafeHashCompiler;
import io.trino.operator.TableFinishInfo;
import io.trino.operator.TableFinishOperator.TableFinisher;
import io.trino.spi.Page;
import io.trino.spi.block.Block;
import io.trino.spi.block.LongArrayBlock;
import io.trino.spi.block.VariableWidthBlock;
import io.trino.spi.statistics.ColumnStatisticMetadata;
import io.trino.spi.statistics.ComputedStatistics;
import io.trino.spi.type.TypeOperators;
import io.trino.sql.planner.plan.PlanNodeId;
import io.trino.sql.planner.plan.StatisticAggregationsDescriptor;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalInt;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import static com.google.common.collect.Iterables.getOnlyElement;
import static com.google.common.util.concurrent.Futures.immediateVoidFuture;
import static io.airlift.slice.Slices.EMPTY_SLICE;
import static io.airlift.slice.Slices.utf8Slice;
import static io.trino.RowPagesBuilder.rowPagesBuilder;
import static io.trino.execution.SplitRunner.BlockedReason.OUTPUT;
import static io.trino.execution.SplitRunner.BlockedReason.SOURCE;
import static io.trino.execution.v2.V2DriverHarness.collect;
import static io.trino.execution.v2.V2DriverHarness.sink;
import static io.trino.execution.v2.V2DriverHarness.source;
import static io.trino.execution.v2.V2DriverHarness.values;
import static io.trino.operator.PageAssertions.assertPageEquals;
import static io.trino.operator.PageAssertions.assertPagesEqual;
import static io.trino.operator.TableWriterOperator.ROW_COUNT_CHANNEL;
import static io.trino.spi.statistics.ColumnStatisticType.MAX_VALUE;
import static io.trino.spi.statistics.ColumnStatisticType.NUMBER_OF_NON_NULL_VALUES;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.VarbinaryType.VARBINARY;
import static io.trino.spi.type.VarcharType.VARCHAR;
import static io.trino.sql.analyzer.TypeDescriptorProvider.fromTypes;
import static io.trino.sql.planner.plan.AggregationNode.Step.FINAL;
import static io.trino.testing.assertions.Assert.assertEqualsIgnoreOrder;
import static java.nio.charset.StandardCharsets.UTF_8;
import static java.util.Objects.requireNonNull;
import static java.util.concurrent.TimeUnit.SECONDS;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

@Timeout(30)
public class TestV2TableFinishOperator
{
    private static final PlanNodeId ID = new PlanNodeId("finish");
    private static final FlatHashStrategyCompiler HASH_STRATEGY_COMPILER = new FlatHashStrategyCompiler(new TypeOperators(), new NullSafeHashCompiler(new TypeOperators()));

    private final V2DriverHarness harness = V2DriverHarness.create();
    private final TableExecuteContextManager tableExecuteContextManager = new TableExecuteContextManager();
    private final AtomicInteger finishes = new AtomicInteger();
    private final AtomicReference<List<Slice>> finishedFragments = new AtomicReference<>();

    @BeforeEach
    public void setUp()
    {
        tableExecuteContextManager.registerTableExecuteContextForQuery(harness.task().getQueryContext().getQueryId());
    }

    @AfterEach
    public void tearDown()
    {
        harness.close();
    }

    @Test
    public void testFinishOnceAfterInput()
            throws Exception
    {
        // The middle writer wrote nothing
        List<Page> input = rowPagesBuilder(BIGINT, VARBINARY)
                .row(2L, null)
                .row(null, utf8Slice("first"))
                .pageBreak()
                .row(0L, null)
                .pageBreak()
                .row(1L, null)
                .row(null, utf8Slice("second"))
                .row(null, utf8Slice("third"))
                .build();
        var credit = SettableFuture.<Void>create();
        List<Page> published = new ArrayList<>();
        var output = sink(2, context -> batch -> {
            context.await(credit, OUTPUT);
            return published.add(requireNonNull(batch.stablePage()));
        });
        var finish = submit(new ArrayDeque<>(input), immediateVoidFuture(), Optional.empty(), output);
        finish.assertBlocked(OUTPUT);
        // The connector finished before the count was published, and released the fragments
        assertThat(finishes.get()).isOne();
        assertThat(finishedFragments.get()).containsExactly(utf8Slice("first"), utf8Slice("second"), utf8Slice("third"));
        var operator = finish.driver().getV2Accounting().operators().get(1);
        long waiting = finish.operatorBytes(1);

        credit.set(null);
        finish.awaitSuccess();
        assertThat(finishes.get()).isOne();
        assertThat(published).singleElement().satisfies(page -> {
            assertPageEquals(ImmutableList.of(BIGINT), page, rowPagesBuilder(BIGINT).row(3L).buildPage());
            assertThat(waiting).isEqualTo(page.getRetainedSizeInBytes());
        });
        assertThat(operator.toOperatorStats().getInfo()).isInstanceOfSatisfying(TableFinishInfo.class, info ->
                assertThat(info.getConnectorOutputMetadata()).isEqualTo("\"written\""));
    }

    /**
     * The connector's finish reads the fragments after input ends, so the
     * fragments of input whose reader reuses its storage once the call
     * returns are copied, and only the copies are charged.
     */
    @Test
    public void testCopiesBorrowedFragments()
            throws Exception
    {
        byte[] bytes = "firstsecond".getBytes(UTF_8);
        var endOfInput = SettableFuture.<Void>create();
        var source = source(context -> output -> {
            Block rowCounts = new LongArrayBlock(3, Optional.of(new long[] {0b001}), new long[] {2, 0, 0});
            Block fragments = new VariableWidthBlock(3, Slices.wrappedBuffer(bytes), new int[] {0, 0, 5, 11}, Optional.of(new long[] {0b110}));
            assertThat(output.emitFinal(Batch.source(3, 2, _ -> false, channel -> channel == ROW_COUNT_CHANNEL ? rowCounts : fragments))).isTrue();
            Arrays.fill(bytes, (byte) 'x');
            context.await(endOfInput, SOURCE);
        });
        List<Page> published = new ArrayList<>();
        var finish = submit(source, Optional.empty(), collect(2, published));
        finish.assertBlocked(SOURCE);
        assertThat(finish.operatorBytes(1)).isEqualTo(utf8Slice("first").getRetainedSize() + utf8Slice("second").getRetainedSize());
        endOfInput.set(null);
        finish.awaitSuccess();
        assertThat(finishedFragments.get()).containsExactly(utf8Slice("first"), utf8Slice("second"));
        assertThat(published).singleElement().satisfies(page -> assertPageEquals(ImmutableList.of(BIGINT), page, rowPagesBuilder(BIGINT).row(2L).buildPage()));
    }

    /**
     * A final state may keep a view of its input, as max of varchar does, so the
     * statistics rows of input whose reader reuses its storage are copied first.
     */
    @Test
    public void testFinalStatisticsCopyBorrowedRows()
            throws Exception
    {
        byte[] bytes = "bc".getBytes(UTF_8);
        var endOfInput = SettableFuture.<Void>create();
        var source = source(context -> output -> {
            // A row count, then the partial maximums of two writers
            Block rowCounts = new LongArrayBlock(3, Optional.of(new long[] {0b001}), new long[] {2, 0, 0});
            Block fragments = new VariableWidthBlock(3, EMPTY_SLICE, new int[] {0, 0, 0, 0}, Optional.of(new long[] {0}));
            Block maximums = new VariableWidthBlock(3, Slices.wrappedBuffer(bytes), new int[] {0, 0, 1, 2}, Optional.of(new long[] {0b110}));
            Block[] blocks = {rowCounts, fragments, maximums};
            assertThat(output.emitFinal(Batch.source(3, 3, _ -> false, channel -> blocks[channel]))).isTrue();
            Arrays.fill(bytes, (byte) 'a');
            context.await(endOfInput, SOURCE);
        });
        var maximum = new ColumnStatisticMetadata("name", MAX_VALUE);
        StatisticAggregationsDescriptor.Builder<Integer> descriptor = StatisticAggregationsDescriptor.builder();
        descriptor.addColumnStatistic(maximum, 0);
        var max = new TestingFunctionResolution().getAggregateFunction("max", fromTypes(VARCHAR)).createAggregatorFactory(FINAL, ImmutableList.of(2), OptionalInt.empty());
        AtomicReference<List<ComputedStatistics>> statistics = new AtomicReference<>();
        TableFinisher finisher = (_, computed, _) -> {
            statistics.set(ImmutableList.copyOf(computed));
            return Optional.empty();
        };
        List<Page> published = new ArrayList<>();
        var finish = harness.submit(source, ImmutableList.of(TableFinishOperator.createOperatorFactory(1, ID, finisher, ImmutableList.of(max), ImmutableList.of(), ImmutableList.of(), HASH_STRATEGY_COMPILER, descriptor.build(), tableExecuteContextManager, true)), collect(2, published));
        finish.assertBlocked(SOURCE);
        endOfInput.set(null);
        finish.awaitSuccess();
        assertThat(statistics.get()).singleElement().satisfies(computed ->
                assertThat(VARCHAR.getSlice(computed.getColumnStatistics().get(maximum), 0)).isEqualTo(utf8Slice("c")));
        assertThat(published).singleElement().satisfies(page -> assertPageEquals(ImmutableList.of(BIGINT), page, rowPagesBuilder(BIGINT).row(2L).buildPage()));
    }

    /**
     * Statistics grouped by partition combine the partial rows of every writer into one
     * result for each partition, and none when no writer wrote a row. The keys outlive
     * input whose reader reuses its storage, and the state is released before the
     * connector's finish.
     */
    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    public void testGroupedStatistics(boolean empty)
            throws Exception
    {
        byte[] partitions = "aba".getBytes(UTF_8);
        var source = source(_ -> output -> {
            if (empty) {
                return;
            }
            // A row count, then the partial counts of two writers of partition a and one of b
            Block rowCounts = new LongArrayBlock(4, Optional.of(new long[] {0b0001}), new long[] {6, 0, 0, 0});
            Block fragments = new VariableWidthBlock(4, EMPTY_SLICE, new int[] {0, 0, 0, 0, 0}, Optional.of(new long[] {0}));
            Block keys = new VariableWidthBlock(4, Slices.wrappedBuffer(partitions), new int[] {0, 0, 1, 2, 3}, Optional.of(new long[] {0b1110}));
            Block counts = new LongArrayBlock(4, Optional.of(new long[] {0b1110}), new long[] {0, 2, 1, 3});
            Block[] blocks = {rowCounts, fragments, keys, counts};
            assertThat(output.emitFinal(Batch.source(4, 4, _ -> false, channel -> blocks[channel]))).isTrue();
            Arrays.fill(partitions, (byte) 'x');
        });
        var nonNull = new ColumnStatisticMetadata("name", NUMBER_OF_NON_NULL_VALUES);
        StatisticAggregationsDescriptor.Builder<Integer> descriptor = StatisticAggregationsDescriptor.builder();
        descriptor.addGrouping("partition", 0);
        descriptor.addColumnStatistic(nonNull, 1);
        var count = new TestingFunctionResolution().getAggregateFunction("count", fromTypes()).createAggregatorFactory(FINAL, ImmutableList.of(3), OptionalInt.empty());
        AtomicReference<List<ComputedStatistics>> statistics = new AtomicReference<>();
        TableFinisher finisher = (_, computed, _) -> {
            assertThat(harness.task().getMemoryReservation().toBytes()).isZero();
            statistics.set(ImmutableList.copyOf(computed));
            return Optional.empty();
        };
        List<Page> published = new ArrayList<>();
        var finish = TableFinishOperator.createOperatorFactory(1, ID, finisher, ImmutableList.of(count), ImmutableList.of(VARCHAR), ImmutableList.of(2), HASH_STRATEGY_COMPILER, descriptor.build(), tableExecuteContextManager, true);
        harness.submit(source, ImmutableList.of(finish), collect(2, published)).awaitSuccess();
        List<Map.Entry<String, Long>> counts = statistics.get().stream()
                .map(computed -> Map.entry(VARCHAR.getSlice(getOnlyElement(computed.getGroupingValues()), 0).toStringUtf8(), BIGINT.getLong(computed.getColumnStatistics().get(nonNull), 0)))
                .toList();
        assertEqualsIgnoreOrder(counts, empty ? ImmutableList.of() : ImmutableList.of(Map.entry("a", 5L), Map.entry("b", 1L)));
        assertThat(published).singleElement().satisfies(page -> assertPageEquals(ImmutableList.of(BIGINT), page, rowPagesBuilder(BIGINT).row(empty ? 0L : 6L).buildPage()));
    }

    /**
     * As in stock, a table procedure reports the metrics of its finish in place of a row count
     */
    @ParameterizedTest
    @EnumSource(Metrics.class)
    public void testTableExecuteMetrics(Metrics metrics)
            throws Exception
    {
        TableFinisher finisher = (_, _, tableExecuteContext) -> {
            switch (metrics) {
                case NONE -> {}
                case EMPTY -> tableExecuteContext.setMetrics(ImmutableMap.of());
                case REPORTED -> tableExecuteContext.setMetrics(ImmutableMap.of("files", 3L, "rows", 5L));
            }
            return Optional.empty();
        };
        List<Page> published = new ArrayList<>();
        var finish = TableFinishOperator.createOperatorFactory(1, ID, finisher, ImmutableList.of(), ImmutableList.of(), ImmutableList.of(), HASH_STRATEGY_COMPILER, StatisticAggregationsDescriptor.empty(), tableExecuteContextManager, false);
        harness.submit(values(rowPagesBuilder(BIGINT, VARBINARY).row(2L, null).build()), ImmutableList.of(finish), collect(2, published)).awaitSuccess();
        assertPagesEqual(ImmutableList.of(VARCHAR, BIGINT), published, metrics == Metrics.REPORTED ?
                rowPagesBuilder(VARCHAR, BIGINT).row("files", 3L).row("rows", 5L).build() :
                ImmutableList.of());
    }

    enum Metrics
    {
        NONE, EMPTY, REPORTED
    }

    enum Outcome
    {
        CANCELLED(0),
        INPUT_FAILED(0),
        DOWNSTREAM_FINISHED(0),
        FINISHER_FAILED(1);

        private final int finishes;

        Outcome(int finishes)
        {
            this.finishes = finishes;
        }
    }

    @ParameterizedTest
    @EnumSource(Outcome.class)
    public void testNoFinishWithoutSuccessfulInput(Outcome outcome)
            throws Exception
    {
        Page input = rowPagesBuilder(BIGINT, VARBINARY)
                .row(1L, null)
                .row(null, utf8Slice("first"))
                .buildPage();
        var failed = new IllegalStateException("failed");
        var endOfInput = SettableFuture.<Void>create();
        var lastReader = SettableFuture.<Void>create();
        List<Page> published = new ArrayList<>();
        var output = sink(2, context -> new Sink()
        {
            @Override
            public void start()
            {
                context.control().stopWhen(lastReader);
            }

            @Override
            public boolean emit(Batch batch)
            {
                return published.add(requireNonNull(batch.stablePage()));
            }
        });
        var finish = submit(new ArrayDeque<>(List.of(input)), endOfInput, outcome == Outcome.FINISHER_FAILED ? Optional.of(failed) : Optional.empty(), output);
        finish.assertBlocked(SOURCE);
        assertThat(finish.operatorBytes(1)).isEqualTo(input.getBlock(1).getRetainedSizeInBytes());

        switch (outcome) {
            case CANCELLED -> finish.cancel();
            case INPUT_FAILED -> {
                endOfInput.setException(failed);
                assertThatThrownBy(() -> finish.done().get(10, SECONDS)).rootCause().isSameAs(failed);
            }
            case DOWNSTREAM_FINISHED -> {
                lastReader.set(null);
                assertThatThrownBy(() -> finish.done().get(10, SECONDS)).hasCauseInstanceOf(DownstreamFinishedException.class);
            }
            case FINISHER_FAILED -> {
                endOfInput.set(null);
                assertThatThrownBy(() -> finish.done().get(10, SECONDS)).rootCause().isSameAs(failed);
            }
        }
        assertThat(finishes.get()).isEqualTo(outcome.finishes);
        assertThat(published).isEmpty();
        assertThat(finish.driver().getMemoryUsage()).isZero();
    }

    private TestingExchangeDriver submit(ArrayDeque<Page> input, ListenableFuture<Void> endOfInput, Optional<RuntimeException> finisherFailure, EndpointFactory<Sink> output)
    {
        // Each page is one writer's output, then the source waits for the end of input
        var source = source(context -> out -> {
            Page page;
            while ((page = input.poll()) != null) {
                if (!out.emitPage(page)) {
                    return;
                }
            }
            context.await(endOfInput, SOURCE);
        });
        return submit(source, finisherFailure, output);
    }

    private TestingExchangeDriver submit(EndpointFactory<Source> source, Optional<RuntimeException> finisherFailure, EndpointFactory<Sink> output)
    {
        TableFinisher finisher = (fragments, statistics, _) -> {
            finishes.incrementAndGet();
            finishedFragments.set(ImmutableList.copyOf(fragments));
            assertThat(statistics).isEmpty();
            finisherFailure.ifPresent(failure -> {
                throw failure;
            });
            return Optional.of(() -> "written");
        };
        var finish = TableFinishOperator.createOperatorFactory(1, ID, finisher, ImmutableList.of(), ImmutableList.of(), ImmutableList.of(), HASH_STRATEGY_COMPILER, StatisticAggregationsDescriptor.empty(), tableExecuteContextManager, true);
        return harness.submit(source, ImmutableList.of(finish), output);
    }
}
