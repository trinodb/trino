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
import com.google.common.util.concurrent.ListenableFuture;
import io.airlift.units.DataSize;
import io.opentelemetry.sdk.testing.exporter.InMemorySpanExporter;
import io.opentelemetry.sdk.trace.SdkTracerProvider;
import io.opentelemetry.sdk.trace.data.EventData;
import io.opentelemetry.sdk.trace.export.SimpleSpanProcessor;
import io.trino.ExceededMemoryLimitException;
import io.trino.execution.SplitRunner.BlockedReason;
import io.trino.metadata.Split;
import io.trino.operator.DriverContext;
import io.trino.operator.PageOrdering;
import io.trino.spi.Page;
import io.trino.spi.block.Block;
import io.trino.spi.block.LongArrayBlock;
import io.trino.spi.block.RunLengthEncodedBlock;
import io.trino.sql.planner.plan.PlanNodeId;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.OptionalInt;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;
import java.util.function.Function;

import static io.airlift.concurrent.MoreFutures.getDone;
import static io.airlift.concurrent.Threads.daemonThreadsNamed;
import static io.airlift.slice.Slices.allocate;
import static io.airlift.slice.Slices.utf8Slice;
import static io.airlift.units.DataSize.Unit.GIGABYTE;
import static io.trino.SessionTestUtils.TEST_SESSION;
import static io.trino.block.BlockAssertions.createLongSequenceBlock;
import static io.trino.execution.SplitRunner.BlockedReason.MEMORY;
import static io.trino.execution.TaskTestUtils.SPLIT;
import static io.trino.execution.v2.TestingBatches.collectPages;
import static io.trino.execution.v2.TestingBatches.copy;
import static io.trino.execution.v2.TestingBatches.pageSource;
import static io.trino.execution.v2.V2DriverHarness.v2TaskContext;
import static io.trino.operator.project.SelectedPositions.positionsRange;
import static io.trino.spi.block.PageBuilderStatus.DEFAULT_MAX_PAGE_SIZE_IN_BYTES;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.VarcharType.VARCHAR;
import static java.util.concurrent.Executors.newSingleThreadScheduledExecutor;
import static java.util.concurrent.TimeUnit.SECONDS;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.junit.jupiter.api.TestInstance.Lifecycle.PER_METHOD;

@TestInstance(PER_METHOD)
public class TestV2Driver
{
    private final ScheduledExecutorService executor = newSingleThreadScheduledExecutor(daemonThreadsNamed("test-v2-driver-%s"));
    private final DriverContext driver = v2TaskContext(executor, executor, TEST_SESSION)
            .addPipelineContext(0, true, true, false)
            .addDriverContext();
    private final TestingDriverControl control = new TestingDriverControl();

    @AfterEach
    public void tearDown()
    {
        executor.shutdownNow();
        assertThat(driver.getMemoryUsage()).isZero();
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    public void testLimitBeforeCount(boolean buffer)
    {
        var input = new ArrayDeque<>(ImmutableList.of(new Page(0), new Page(3), new Page(5)));
        var events = new ArrayList<String>();
        var producer = factory(1, _ -> new Operator()
        {
            @Override
            public boolean process(Batch input, OperatorOutput output)
            {
                return buffer || output.emit(input);
            }

            @Override
            public void finish(OperatorOutput output)
            {
                events.add("flush");
                assertThat(output.emitPage(new Page(3))).isFalse();
            }

            @Override
            public void close()
            {
                events.add("close");
            }
        });
        var count = factory(3, _ -> new Count());
        List<Page> result = new ArrayList<>();
        var source = new EndpointFactory<Source>(0, new PlanNodeId("source"), "source", context -> pageSource(context, input::poll));
        Driver.run(driver, control, source, ImmutableList.of(producer, limit(2, 2), count), sink(4, collectPages(result)), Optional.empty(), () -> {});

        if (buffer) {
            assertThat(input).isEmpty();
            assertThat(events).containsExactly("flush", "close");
        }
        else {
            assertThat(input).extracting(Page::getPositionCount).containsExactly(5);
            assertThat(events).containsExactly("close");
        }
        assertThat(result).singleElement().satisfies(page -> assertThat(BIGINT.getLong(page.getBlock(0), 0)).isEqualTo(2));
        assertThat(driver.getV2Accounting().operators()).extracting(V2OperatorStats::outputPositions).containsExactly(buffer ? 8L : 3L, 3L, 2L, 1L, 0L);
    }

    /**
     * A limit asks only for the rows it can still pass and hands its prefix on as a
     * last use, so the reader decodes no row past the limit and is not read again.
     */
    @Test
    public void testLimitNarrowsReaderToDemand()
    {
        List<Long> demands = new ArrayList<>();
        List<Integer> decoded = new ArrayList<>();
        var source = new EndpointFactory<Source>(0, new PlanNodeId("source"), "source", _ -> output -> {
            for (int first = 0; ; first += 10) {
                demands.add(output.demand());
                var reader = new AtomicReference<Block>(createLongSequenceBlock(first, first + 3));
                Batch batch = Batch.source(3, 1, positions -> {
                    reader.set(positions.select(reader.get()));
                    return true;
                }, _ -> {
                    decoded.add(reader.get().getPositionCount());
                    return reader.get();
                });
                if (!output.emitFinal(batch)) {
                    return;
                }
            }
        });
        List<Long> rows = new ArrayList<>();
        Sink sink = input -> {
            Block block = input.block(0);
            for (int position = 0; position < input.positionCount(); position++) {
                rows.add(BIGINT.getLong(block, position));
            }
            return true;
        };
        Driver.run(driver, control, source, ImmutableList.of(limit(1, 5)), sink(2, sink), Optional.empty(), () -> {});

        assertThat(demands).containsExactly(5L, 2L);
        assertThat(decoded).containsExactly(3, 2);
        assertThat(rows).containsExactly(0L, 1L, 2L, 10L, 11L);
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    public void testZeroLimitSkipsSourceButFinishesCount(boolean ordered)
    {
        OperatorFactory zero = ordered ? topN(0) : limit(1, 0);
        var events = new ArrayList<String>();
        var source = new EndpointFactory<Source>(0, new PlanNodeId("source"), "source", _ -> new Source()
        {
            @Override
            public void start(Optional<Split> split)
            {
                throw new AssertionError("unexpected start");
            }

            @Override
            public void produce(OperatorOutput output)
            {
                throw new AssertionError("unexpected read");
            }

            @Override
            public void close()
            {
                events.add("close source");
            }
        });
        List<Page> result = new ArrayList<>();
        var sink = new EndpointFactory<Sink>(3, new PlanNodeId("sink"), "sink", _ -> new Sink()
        {
            @Override
            public boolean emit(Batch batch)
            {
                events.add("emit");
                return result.add(batch.stablePage());
            }

            @Override
            public void finish()
            {
                events.add("finish");
            }
        });
        Driver.run(driver, control, source, ImmutableList.of(zero, factory(2, _ -> new Count())), sink, Optional.empty(), () -> events.add("bound"));
        assertThat(events).containsExactly("bound", "close source", "emit", "finish");
        assertThat(result).singleElement().satisfies(page -> assertThat(BIGINT.getLong(page.getBlock(0), 0)).isZero());
    }

    @Test
    public void testDriverEventWithoutNativeOperators()
    {
        var exporter = InMemorySpanExporter.create();
        try (var provider = SdkTracerProvider.builder()
                .addSpanProcessor(SimpleSpanProcessor.create(exporter))
                .build()) {
            var span = provider.get("test").spanBuilder("pipeline").startSpan();
            try (var _ = span.makeCurrent()) {
                // Pages without columns, as for a VALUES node whose columns are all pruned
                var source = ValuesSource.createOperatorFactory(0, new PlanNodeId("values"), ImmutableList.of(new Page(2), new Page(4)));
                List<Integer> rows = new ArrayList<>();
                Sink sink = batch -> rows.add(batch.positionCount());
                Driver.run(driver, control, source, ImmutableList.of(), sink(1, sink), Optional.empty(), () -> {});
                assertThat(rows).containsExactly(2, 4);
                assertThat(driver.getV2Accounting().operators()).extracting(V2OperatorStats::inputPositions).containsExactly(6L, 6L);
                assertThat(driver.getOperatorStats().getFirst().getSourceId()).isEmpty();
            }
            finally {
                span.end();
            }
            assertThat(exporter.getFinishedSpanItems()).singleElement().satisfies(pipeline ->
                    assertThat(pipeline.getEvents()).extracting(EventData::getName).containsExactly("v2-driver-started"));
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    public void testBatchStopFinishesOnlyTheSuffix(boolean sinkStops)
    {
        List<String> events = new ArrayList<>();
        long[] values = {11, 22, 33};
        var source = new EndpointFactory<Source>(0, new PlanNodeId("input"), "source", context -> new Source()
        {
            @Override
            public void produce(OperatorOutput output)
            {
                Page page = new Page(new LongArrayBlock(3, Optional.empty(), values));
                context.localMemoryContext().setBytes(page.getRetainedSizeInBytes());
                assertThat(output.emitFinal(TestingBatches.fromPage(page))).isFalse();
                values[1] = -1;
            }

            @Override
            public void close()
            {
                events.add("close source");
            }
        });
        Operator stop = new Operator()
        {
            @Override
            public boolean process(Batch input, OperatorOutput output)
            {
                assertThat(output.emitFinal(input.select(positionsRange(1, 1)))).isTrue();
                return false;
            }

            @Override
            public void finish(OperatorOutput output)
            {
                throw new AssertionError("Stopped prefix was finished");
            }
        };
        var suffix = factory(3, context -> new Operator()
        {
            private Page retained;

            @Override
            public boolean process(Batch input, OperatorOutput output)
            {
                retained = copy(input);
                context.localMemoryContext().setBytes(retained.getRetainedSizeInBytes());
                context.waitForMemory();
                return true;
            }

            @Override
            public void finish(OperatorOutput output)
            {
                events.add("finish suffix");
                assertThat(output.emitPage(retained)).isEqualTo(!sinkStops);
            }
        });
        Sink sink = new Sink()
        {
            @Override
            public boolean emit(Batch input)
            {
                events.add("emit");
                assertThat(values[1]).isEqualTo(-1);
                assertThat(BIGINT.getLong(input.block(0), 0)).isEqualTo(22);
                return !sinkStops;
            }

            @Override
            public void finish()
            {
                events.add("finish sink");
            }
        };
        var operators = ImmutableList.of(tracking(1, events), factory(2, _ -> stop), suffix);
        Driver.run(driver, control, source, operators, sink(4, sink), Optional.empty(), () -> {});
        if (sinkStops) {
            assertThat(events).containsExactly("close source", "close 1", "finish suffix", "emit");
        }
        else {
            assertThat(events).containsExactly("close source", "close 1", "finish suffix", "emit", "finish sink");
        }
        assertThat(driver.getV2Accounting().operators()).extracting(V2OperatorStats::inputPositions).containsExactly(3L, 3L, 3L, 1L, 1L);
    }

    @Test
    public void testBindOrderAndSplitDelivery()
    {
        var events = new ArrayList<String>();
        var source = new EndpointFactory<Source>(0, SPLIT.planNodeId(), "scan", _ -> new Source()
        {
            @Override
            public void start(Optional<Split> split)
            {
                assertThat(split).containsSame(SPLIT.split());
                events.add("start source");
            }

            @Override
            public void produce(OperatorOutput output)
            {
                while (true) {
                    events.add("read");
                    if (!output.emitPage(new Page(3))) {
                        return;
                    }
                }
            }

            @Override
            public void close()
            {
                events.add("close source");
            }
        }, () -> events.add("no more readers"));
        var sink = new EndpointFactory<Sink>(2, new PlanNodeId("sink"), "sink", context -> new Sink()
        {
            @Override
            public void start()
            {
                events.add("start sink");
            }

            @Override
            public boolean emit(Batch batch)
            {
                events.add("emit");
                context.recordOutput(42, batch.positionCount());
                return true;
            }

            @Override
            public void finish()
            {
                events.add("finish");
            }

            @Override
            public void close()
            {
                events.add("close sink");
            }
        }, () -> events.add("no more writers"));

        Driver.run(driver, control, source, ImmutableList.of(limit(1, 2)), sink, Optional.of(SPLIT.split()), () -> {
            assertThat(driver.getV2Accounting().operators()).extracting(V2OperatorStats::operatorId).containsExactly(0, 1, 2);
            source.close();
            sink.close();
        });
        source.close();
        sink.close();
        assertThat(events).containsExactly("no more readers", "no more writers", "start sink", "start source", "read", "emit", "close source", "finish", "close sink");
        assertThat(driver.getOperatorStats().getFirst().getSourceId()).contains(SPLIT.planNodeId());
        assertThat(driver.getDriverStats().getProcessedInputPositions()).isEqualTo(3);
        assertThat(driver.getDriverStats().getOutputPositions()).isEqualTo(2);
        assertThat(driver.getDriverStats().getOutputDataSize().toBytes()).isEqualTo(42);
    }

    @Test
    public void testUnusedFactoriesRetireWithoutCreatingEndpoints()
    {
        var events = new ArrayList<String>();
        var source = new EndpointFactory<Source>(0, SPLIT.planNodeId(), "filtered", _ -> {
            throw new AssertionError("unexpected reader");
        }, () -> events.add("retire readers"));
        var sink = new EndpointFactory<Sink>(1, new PlanNodeId("sink"), "sink", _ -> {
            throw new AssertionError("unexpected writer");
        }, () -> events.add("retire writers"));
        source.close();
        sink.close();
        source.close();
        sink.close();
        assertThat(events).containsExactly("retire readers", "retire writers");
        assertThatThrownBy(() -> Driver.run(driver, control, source, ImmutableList.of(), sink, Optional.empty(), () -> {}))
                .isInstanceOf(IllegalStateException.class)
                .hasMessage("Endpoint factory is closed");
    }

    @Test
    public void testEmptyValuesFinishesSink()
    {
        var source = ValuesSource.createOperatorFactory(0, new PlanNodeId("values"), ImmutableList.of());
        var events = new ArrayList<String>();
        var sink = new EndpointFactory<Sink>(1, new PlanNodeId("sink"), "sink", _ -> new Sink()
        {
            @Override
            public void start(OptionalInt localPartition)
            {
                assertThat(localPartition).isEmpty();
                events.add("start");
            }

            @Override
            public boolean emit(Batch batch)
            {
                throw new AssertionError("unexpected output");
            }

            @Override
            public void finish()
            {
                events.add("finish");
            }

            @Override
            public void close()
            {
                events.add("close");
            }
        });
        Driver.run(driver, control, source, ImmutableList.of(), sink, Optional.empty(), () -> events.add("bound"));
        assertThat(events).containsExactly("bound", "start", "finish", "close");
    }

    @Test
    public void testEmptyChainStopsAtSink()
    {
        var input = new ArrayDeque<>(ImmutableList.of(new Page(3), new Page(5)));
        run(driver, pageSource(input::poll), ImmutableList.of(), new Sink()
        {
            @Override
            public boolean emit(Batch batch)
            {
                return false;
            }

            @Override
            public void finish()
            {
                throw new AssertionError("unexpected finish");
            }
        });
        assertThat(input).extracting(Page::getPositionCount).containsExactly(5);
    }

    @Test
    public void testMultipleOutputsAndStopDuringFinish()
    {
        var events = new ArrayList<String>();
        var producer = factory(1, _ -> new Operator()
        {
            @Override
            public boolean process(Batch input, OperatorOutput output)
            {
                if (!output.emit(input)) {
                    return false;
                }
                return output.emit(input);
            }

            @Override
            public void finish(OperatorOutput output)
            {
                assertThat(output.emitPage(new Page(4))).isFalse();
            }
        });
        var input = new ArrayDeque<>(ImmutableList.of(new Page(2)));
        run(driver, pageSource(input::poll), ImmutableList.of(producer, tracking(2, events)), batch -> {
            events.add("sink " + batch.positionCount());
            return batch.positionCount() < 4;
        });
        assertThat(events).containsExactly("sink 2", "sink 2", "sink 4", "close 2");
    }

    /**
     * As in the stock driver, a flushed operator is closed before the next one
     * flushes, so a blocked downstream flush cannot pin state such as a join's lookup.
     */
    @Test
    public void testFlushedOperatorsCloseBeforeLaterFlushes()
    {
        var events = new ArrayList<String>();
        var input = new ArrayDeque<>(ImmutableList.of(new Page(2)));
        run(driver, pageSource(input::poll), ImmutableList.of(tracking(1, events), tracking(2, events)), new Sink()
        {
            @Override
            public boolean emit(Batch batch)
            {
                return true;
            }

            @Override
            public void finish()
            {
                events.add("finish sink");
                assertThat(driver.getMemoryUsage()).isZero();
            }
        });
        assertThat(events).containsExactly("finish 1", "close 1", "finish 2", "close 2", "finish sink");
    }

    private enum FailurePoint
    {
        BIND_SOURCE,
        BIND_SINK,
        DRIVER_CREATED,
        START_SINK,
        START_SOURCE,
        READ,
        CLOSE_SOURCE,
        FINISH_SINK,
    }

    @ParameterizedTest
    @EnumSource(FailurePoint.class)
    public void testEndpointFailureReleasesAllBoundResources(FailurePoint point)
    {
        var failure = new IllegalStateException(point.name());
        Consumer<FailurePoint> failAt = stage -> {
            if (point == stage) {
                throw failure;
            }
        };
        var events = new ArrayList<String>();
        var source = new EndpointFactory<Source>(0, new PlanNodeId("source"), "source", context -> {
            context.localMemoryContext().setBytes(16);
            failAt.accept(FailurePoint.BIND_SOURCE);
            return new Source()
            {
                @Override
                public void start(Optional<Split> split)
                {
                    failAt.accept(FailurePoint.START_SOURCE);
                }

                @Override
                public void produce(OperatorOutput output)
                {
                    failAt.accept(FailurePoint.READ);
                }

                @Override
                public void close()
                {
                    events.add("close source");
                    failAt.accept(FailurePoint.CLOSE_SOURCE);
                }
            };
        });
        var sink = new EndpointFactory<Sink>(2, new PlanNodeId("sink"), "sink", context -> {
            context.localMemoryContext().setBytes(32);
            failAt.accept(FailurePoint.BIND_SINK);
            return new Sink()
            {
                @Override
                public void start()
                {
                    failAt.accept(FailurePoint.START_SINK);
                }

                @Override
                public boolean emit(Batch batch)
                {
                    throw new AssertionError("unexpected output");
                }

                @Override
                public void finish()
                {
                    events.add("finish sink");
                    failAt.accept(FailurePoint.FINISH_SINK);
                }

                @Override
                public void close()
                {
                    events.add("close sink");
                }
            };
        });
        assertThatThrownBy(() -> Driver.run(driver, control, source, ImmutableList.of(tracking(1, events)), sink, Optional.empty(), () -> failAt.accept(FailurePoint.DRIVER_CREATED)))
                .isSameAs(failure);

        switch (point) {
            case BIND_SOURCE -> assertThat(events).isEmpty();
            case BIND_SINK -> assertThat(events).containsExactly("close source", "close 1");
            case DRIVER_CREATED, START_SINK, START_SOURCE, READ, CLOSE_SOURCE -> assertThat(events).containsExactly("close source", "close sink", "close 1");
            case FINISH_SINK -> assertThat(events).containsExactly("close source", "finish 1", "close 1", "finish sink", "close sink");
        }
    }

    @Test
    public void testFailedBindingClosesPrefixAndReleasesFailingContext()
    {
        var events = new ArrayList<String>();
        var failure = new IllegalStateException("bind");
        var failing = factory(2, context -> {
            context.localMemoryContext().setBytes(32);
            throw failure;
        });
        assertThatThrownBy(() -> run(driver, _ -> {}, ImmutableList.of(tracking(1, events), failing), _ -> true))
                .isSameAs(failure);
        assertThat(events).containsExactly("close 1");
    }

    @Test
    public void testFailureDuringFlushClosesAllAndPreservesFailure()
    {
        var failure = new IllegalStateException("sink");
        var closeFailure = new IllegalStateException("close");
        var events = new ArrayList<String>();
        var failing = factory(3, _ -> new Operator()
        {
            @Override
            public boolean process(Batch input, OperatorOutput output)
            {
                return output.emit(input);
            }

            @Override
            public void close()
            {
                events.add("close 3");
                throw closeFailure;
            }
        });
        var operators = ImmutableList.of(factory(1, _ -> new Count()), tracking(2, events), failing);
        assertThatThrownBy(() -> run(driver, _ -> {}, operators, _ -> {
            throw failure;
        }))
                .isSameAs(failure)
                .hasSuppressedException(closeFailure);
        assertThat(events).containsExactly("close 3", "close 2");
    }

    @Test
    public void testProducerFailureAtEndOfInputPreventsFinish()
    {
        var events = new ArrayList<String>();
        var failure = new IllegalStateException("producer");
        assertThatThrownBy(() -> run(driver, _ -> control.failure = failure, ImmutableList.of(tracking(1, events)), _ -> true))
                .isSameAs(failure);
        assertThat(events).containsExactly("close 1");
    }

    @Test
    public void testTopNRetainsStableBlocksAndCompactsItsOwnPage()
    {
        long[] values = new long[1_000_000];
        values[0] = 4;
        values[1] = 2;
        var keys = new LongArrayBlock(2, Optional.empty(), values);
        Page first = new Page(keys, RunLengthEncodedBlock.create(VARCHAR, utf8Slice("first"), 2));
        Page second = new Page(new LongArrayBlock(2, Optional.empty(), new long[] {3, 1}), RunLengthEncodedBlock.create(VARCHAR, utf8Slice("second"), 2));
        var input = new ArrayDeque<>(ImmutableList.of(first, second));
        List<Page> result = new ArrayList<>();
        run(driver, pageSource(() -> {
            if (input.size() == 1) {
                // Both first-page rows survived. The heap compacted their oversized
                // array while the source is still entitled to the original block.
                assertThat(first.getBlock(0)).isSameAs(keys);
                assertThat(driver.getMemoryUsage()).isPositive().isLessThan(first.getRetainedSizeInBytes());
                assertThat(result).isEmpty();
            }
            return input.poll();
        }), ImmutableList.of(topN(2)), collectPages(result));

        assertThat(result).singleElement().satisfies(page -> {
            assertThat(page.getPositionCount()).isEqualTo(2);
            assertThat(BIGINT.getLong(page.getBlock(0), 0)).isEqualTo(1);
            assertThat(VARCHAR.getSlice(page.getBlock(1), 0).toStringUtf8()).isEqualTo("second");
            assertThat(BIGINT.getLong(page.getBlock(0), 1)).isEqualTo(2);
            assertThat(VARCHAR.getSlice(page.getBlock(1), 1).toStringUtf8()).isEqualTo("first");
        });
        assertThat(control.waits).containsOnly(MEMORY);
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    public void testTopNFlush(boolean stop)
    {
        var input = new ArrayDeque<>(ImmutableList.of(new Page(
                new LongArrayBlock(3, Optional.empty(), new long[] {2, 1, 3}),
                RunLengthEncodedBlock.create(VARCHAR, allocate(DEFAULT_MAX_PAGE_SIZE_IN_BYTES), 3))));
        List<Long> result = new ArrayList<>();
        run(driver, pageSource(input::poll), ImmutableList.of(topN(3)), batch -> {
            Page page = batch.stablePage();
            assertThat(page.getPositionCount()).isOne();
            assertThat(driver.getV2Accounting().operators().get(1).operatorMemory().primarySlotBytesOpaque()).isEqualTo(page.getRetainedSizeInBytes());
            result.add(BIGINT.getLong(page.getBlock(0), 0));
            return !stop;
        });
        if (stop) {
            assertThat(result).containsExactly(1L);
        }
        else {
            assertThat(result).containsExactly(1L, 2L, 3L);
        }
    }

    @Test
    public void testRejectedOutputReservationLeavesLiveStateIntact()
    {
        var task = driver.getPipelineContext().getTaskContext();
        task.getQueryContext().initializeMemoryLimits(false, 1);
        var context = V2DriverHarness.executionContext(driver, 0, new PlanNodeId("producer"), "producer", control);
        try {
            Page page = new Page(1);
            context.localMemoryContext().setBytes(1);
            assertThatThrownBy(() -> context.emitOwned(_ -> {
                throw new AssertionError("unexpected output");
            }, page, page.getRetainedSizeInBytes())).isInstanceOf(ExceededMemoryLimitException.class);
            assertThat(driver.getMemoryUsage()).isOne();
            assertThat(control.waits).isEmpty();
        }
        finally {
            context.localMemoryContext().setBytes(0);
            V2DriverHarness.closeLeaseAfterRelease(context);
        }
    }

    @Test
    public void testTopNMemoryFailure()
    {
        DriverContext limited = v2TaskContext(executor, executor, TEST_SESSION, DataSize.ofBytes(1), DataSize.of(1, GIGABYTE))
                .addPipelineContext(0, true, true, false)
                .addDriverContext();
        var input = new ArrayDeque<>(ImmutableList.of(new Page(
                new LongArrayBlock(1, Optional.empty(), new long[] {1}),
                RunLengthEncodedBlock.create(VARCHAR, utf8Slice("value"), 1))));
        assertThatThrownBy(() -> run(limited, pageSource(input::poll), ImmutableList.of(topN(1)), _ -> {
            throw new AssertionError("unexpected output");
        })).isInstanceOf(ExceededMemoryLimitException.class);
        assertThat(limited.getMemoryUsage()).isZero();
    }

    @Test
    public void testFactoriesCreateIndependentValuesAndLimits()
    {
        var source = ValuesSource.createOperatorFactory(0, new PlanNodeId("values"), ImmutableList.of(new Page(3), new Page(5)));
        var operators = ImmutableList.of(limit(1, 2));
        var peer = driver.getPipelineContext().addDriverContext();
        for (DriverContext current : ImmutableList.of(driver, peer)) {
            List<Page> result = new ArrayList<>();
            Driver.run(current, control, source, operators, sink(2, collectPages(result)), Optional.empty(), () -> {});
            assertThat(current.getDriverStats().getProcessedInputPositions()).isEqualTo(3);
            assertThat(result).extracting(Page::getPositionCount).containsExactly(2);
        }
    }

    @Test
    public void testOnlyOwnerCanEmit()
    {
        var operator = factory(1, _ -> (page, output) -> {
            var callback = executor.submit(() -> output.emit(page));
            assertThatThrownBy(() -> callback.get(10, SECONDS))
                    .cause()
                    .isInstanceOf(IllegalStateException.class)
                    .hasMessage("Output used outside its producing call");
            return output.emit(page);
        });
        var input = new ArrayDeque<>(ImmutableList.of(new Page(1)));
        List<Page> result = new ArrayList<>();
        run(driver, pageSource(input::poll), ImmutableList.of(operator), collectPages(result));
        assertThat(result).hasSize(1);
    }

    @Test
    public void testCannotEmitAfterConsumerStops()
    {
        var operator = factory(1, _ -> (page, output) -> {
            assertThat(output.emit(page)).isFalse();
            return output.emit(page);
        });
        var input = new ArrayDeque<>(ImmutableList.of(new Page(1)));
        assertThatThrownBy(() -> run(driver, pageSource(input::poll), ImmutableList.of(operator), _ -> false))
                .isInstanceOf(IllegalStateException.class)
                .hasMessage("Output used after stop");
    }

    @Test
    public void testOutputCannotEscapeCall()
    {
        var escaped = new AtomicReference<OperatorOutput>();
        var operator = factory(1, _ -> (_, output) -> {
            escaped.set(output);
            return false;
        });
        run(driver, output -> output.emitPage(new Page(1)), ImmutableList.of(operator), _ -> {
            throw new AssertionError("unexpected output");
        });
        assertThatThrownBy(() -> escaped.get().emitPage(new Page(1)))
                .isInstanceOf(IllegalStateException.class)
                .hasMessage("Output used outside its producing call");
    }

    private void run(DriverContext driver, Source source, List<OperatorFactory> operators, Sink sink)
    {
        var input = new EndpointFactory<Source>(0, new PlanNodeId("source"), "source", _ -> source);
        Driver.run(driver, control, input, operators, sink(operators.size() + 1, sink), Optional.empty(), () -> {});
    }

    private static EndpointFactory<Sink> sink(int id, Sink sink)
    {
        return new EndpointFactory<>(id, new PlanNodeId("sink"), "sink", _ -> sink);
    }

    private static OperatorFactory topN(int count)
    {
        return TopNOperator.createOperatorFactory(
                1,
                new PlanNodeId("top"),
                ImmutableList.of(BIGINT, VARCHAR),
                ImmutableList.of(0),
                count,
                PageOrdering.comparatorOnly((left, leftPosition, right, rightPosition) ->
                        Long.compare(BIGINT.getLong(left.getBlock(0), leftPosition), BIGINT.getLong(right.getBlock(0), rightPosition))));
    }

    private static OperatorFactory limit(int id, long rows)
    {
        return factory(id, _ -> new LimitOperator(rows));
    }

    private static OperatorFactory tracking(int id, List<String> events)
    {
        return factory(id, context -> {
            context.localMemoryContext().setBytes(64);
            return new Operator()
            {
                @Override
                public boolean process(Batch input, OperatorOutput output)
                {
                    return output.emit(input);
                }

                @Override
                public void finish(OperatorOutput output)
                {
                    events.add("finish " + id);
                }

                @Override
                public void close()
                {
                    events.add("close " + id);
                }
            };
        });
    }

    private static OperatorFactory factory(int id, Function<ExecutionContext, Operator> factory)
    {
        return new OperatorFactory(id, new PlanNodeId("node_" + id), "test", factory);
    }

    private static class Count
            implements Operator
    {
        private long count;

        @Override
        public boolean process(Batch input, OperatorOutput output)
        {
            count += input.positionCount();
            return true;
        }

        @Override
        public void finish(OperatorOutput output)
        {
            var result = BIGINT.createFixedSizeBlockBuilder(1);
            BIGINT.writeLong(result, count);
            output.emitPage(new Page(result.build()));
        }
    }

    private static class TestingDriverControl
            implements DriverControl
    {
        private final List<BlockedReason> waits = new ArrayList<>();
        private RuntimeException failure;

        @Override
        public void checkpoint()
        {
            if (failure != null) {
                throw failure;
            }
        }

        @Override
        public void await(ListenableFuture<?> future, BlockedReason reason)
        {
            checkpoint();
            waits.add(reason);
            getDone(future);
        }

        @Override
        public void observe(ListenableFuture<?> future)
        {
            throw new AssertionError("unexpected observation");
        }
    }
}
