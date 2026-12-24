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
import com.google.common.util.concurrent.SettableFuture;
import io.airlift.slice.Slice;
import io.airlift.slice.Slices;
import io.trino.RowPagesBuilder;
import io.trino.Session;
import io.trino.connector.CatalogServiceProvider;
import io.trino.metadata.OutputTableHandle;
import io.trino.metadata.TestingFunctionResolution;
import io.trino.operator.DriverContext;
import io.trino.operator.FlatHashStrategyCompiler;
import io.trino.operator.NullSafeHashCompiler;
import io.trino.operator.TableWriterOperator.TableWriterInfo;
import io.trino.operator.TaskContext;
import io.trino.operator.aggregation.AggregatorFactory;
import io.trino.spi.Page;
import io.trino.spi.block.LongArrayBlock;
import io.trino.spi.block.VariableWidthBlock;
import io.trino.spi.connector.ConnectorInsertTableHandle;
import io.trino.spi.connector.ConnectorOutputTableHandle;
import io.trino.spi.connector.ConnectorPageSink;
import io.trino.spi.connector.ConnectorPageSinkId;
import io.trino.spi.connector.ConnectorPageSinkProvider;
import io.trino.spi.connector.ConnectorSession;
import io.trino.spi.connector.ConnectorTableCredentials;
import io.trino.spi.connector.ConnectorTransactionHandle;
import io.trino.spi.connector.SchemaTableName;
import io.trino.spi.connector.WriterScalingOptions;
import io.trino.spi.type.Type;
import io.trino.spi.type.TypeOperators;
import io.trino.split.PageSinkManager;
import io.trino.sql.planner.plan.PlanNodeId;
import io.trino.sql.planner.plan.TableWriterNode.CreateTarget;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.List;
import java.util.Optional;
import java.util.OptionalInt;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.ScheduledThreadPoolExecutor;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Supplier;

import static com.google.common.collect.ImmutableList.toImmutableList;
import static com.google.common.collect.Iterables.getOnlyElement;
import static com.google.common.util.concurrent.MoreExecutors.directExecutor;
import static io.airlift.concurrent.Threads.daemonThreadsNamed;
import static io.airlift.slice.Slices.utf8Slice;
import static io.trino.RowPagesBuilder.rowPagesBuilder;
import static io.trino.SessionTestUtils.TEST_SESSION;
import static io.trino.SystemSessionProperties.CLOSE_IDLE_WRITERS_TRIGGER_DURATION;
import static io.trino.SystemSessionProperties.IDLE_WRITER_MIN_DATA_SIZE_THRESHOLD;
import static io.trino.execution.SplitRunner.BlockedReason.OPERATOR;
import static io.trino.execution.SplitRunner.BlockedReason.OUTPUT;
import static io.trino.execution.SplitRunner.BlockedReason.SOURCE;
import static io.trino.execution.v2.V2DriverHarness.batches;
import static io.trino.execution.v2.V2DriverHarness.executionContext;
import static io.trino.execution.v2.V2DriverHarness.sink;
import static io.trino.execution.v2.V2DriverHarness.source;
import static io.trino.execution.v2.V2DriverHarness.syncControl;
import static io.trino.execution.v2.V2DriverHarness.v2TaskContext;
import static io.trino.execution.v2.V2DriverHarness.values;
import static io.trino.operator.PageAssertions.assertPageEquals;
import static io.trino.operator.PageAssertions.assertPagesEqual;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.VarbinaryType.VARBINARY;
import static io.trino.spi.type.VarcharType.VARCHAR;
import static io.trino.sql.analyzer.TypeDescriptorProvider.fromTypes;
import static io.trino.sql.planner.plan.AggregationNode.Step.PARTIAL;
import static io.trino.testing.TestingHandles.TEST_CATALOG_HANDLE;
import static io.trino.testing.assertions.Assert.assertEventually;
import static java.nio.charset.StandardCharsets.UTF_8;
import static java.util.Objects.requireNonNull;
import static java.util.concurrent.TimeUnit.SECONDS;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

@Timeout(30)
public class TestV2TableWriterOperator
{
    private static final PlanNodeId ID = new PlanNodeId("writer");
    private static final SchemaTableName TABLE = new SchemaTableName("schema", "table");
    private static final List<Slice> FRAGMENTS = ImmutableList.of(utf8Slice("first"), utf8Slice("second"));
    private static final List<Page> INPUT = rowPagesBuilder(BIGINT, VARCHAR)
            .row(1L, "a")
            .row(2L, "b")
            .pageBreak()
            .row(3L, "c")
            .build();
    // The page of written columns
    private static final List<Type> COLUMNS = ImmutableList.of(VARCHAR, BIGINT);
    private static final FlatHashStrategyCompiler HASH_STRATEGY_COMPILER = new FlatHashStrategyCompiler(new TypeOperators(), new NullSafeHashCompiler(new TypeOperators()));

    private final V2DriverHarness harness = V2DriverHarness.create();
    // Runs only the idle timers of the writers in its task, and drops a timer once cancelled
    private final ScheduledThreadPoolExecutor timer = idleTimer();
    private final TaskContext timedTask = v2TaskContext(directExecutor(), timer, TEST_SESSION);

    @AfterEach
    public void tearDown()
    {
        harness.close();
        timer.shutdownNow();
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    public void testWriteAndFinish(boolean empty)
            throws Exception
    {
        var append = new CompletableFuture<Void>();
        var finish = new CompletableFuture<Collection<Slice>>();
        var sink = new TestingPageSink(() -> append, () -> finish);
        List<Page> input = empty ? ImmutableList.of() : INPUT;
        harness.task().setMaxWriterCount(1);
        List<Page> results = new ArrayList<>();
        var writer = submit(input, sink, sink(2, _ -> batch -> {
            Page page = requireNonNull(batch.stablePage());
            // The finished sink released its buffers. Only the fragments stay charged.
            assertThat(harness.task().getMemoryReservation().toBytes()).isEqualTo(page.getRetainedSizeInBytes());
            return results.add(page);
        }));
        if (!empty) {
            writer.assertBlocked(OPERATOR);
            assertThat(sink.pages).hasSize(1);
            assertThat(writer.operatorBytes(1)).isEqualTo(sink.getMemoryUsage());
            // The task reports the written input the scaled writer scheduler polls while the writer runs
            assertThat(harness.task().getWriterInputDataSize()).isEqualTo(sink.pages.getFirst().getSizeInBytes());
            append.complete(null);
        }

        // Wait for the call so the blocked state belongs to finish
        assertEventually(() -> assertThat(sink.finishes.get()).isOne());
        writer.assertBlocked(OPERATOR);
        assertThat(results).isEmpty();
        var operator = writer.driver().getV2Accounting().operators().get(1);
        finish.complete(FRAGMENTS);
        writer.awaitSuccess();

        assertThat(sink.finishes.get()).isOne();
        assertThat(sink.aborts.get()).isZero();
        assertThat(results).singleElement().satisfies(page -> assertPageEquals(ImmutableList.of(BIGINT, VARBINARY), page, rowPagesBuilder(BIGINT, VARBINARY)
                .row(empty ? 0L : 3L, null)
                .row(null, FRAGMENTS.get(0))
                .row(null, FRAGMENTS.get(1))
                .buildPage()));
        assertThat(sink.pages).hasSize(input.size());
        long inputBytes = 0;
        for (int index = 0; index < input.size(); index++) {
            Page expected = input.get(index).getColumns(1, 0);
            assertPageEquals(ImmutableList.of(VARCHAR, BIGINT), sink.pages.get(index), expected);
            // A producer never reuses a stable page, so the sink keeps its blocks uncopied
            assertThat(sink.pages.get(index).getBlock(0)).isSameAs(expected.getBlock(0));
            inputBytes += expected.getSizeInBytes();
        }
        assertThat(operator.writerInputDataSize()).isEqualTo(inputBytes);
        assertThat(operator.physicalWrittenDataSize()).isEqualTo(inputBytes);
        // The one byte threshold lets every append close idle writers
        assertThat(sink.idleCloses.get()).isEqualTo(input.size());
        assertThat(operator.toOperatorStats().getInfo()).isInstanceOfSatisfying(TableWriterInfo.class, info ->
                assertThat(info.getPageSinkPeakMemoryUsage()).isEqualTo(sink.pages.stream().mapToLong(Page::getRetainedSizeInBytes).sum()));
    }

    @Test
    public void testCompletedBytesShrinkOnFinish()
            throws Exception
    {
        // File writers report buffered uncompressed estimates that drop when compressed stripes/files flush on finish.
        var finished = new AtomicBoolean();
        var sink = new TestingPageSink(
                () -> CompletableFuture.completedFuture(null),
                () -> {
                    finished.set(true);
                    return CompletableFuture.completedFuture(FRAGMENTS);
                })
        {
            @Override
            public long getCompletedBytes()
            {
                long buffered = super.getCompletedBytes();
                return finished.get() ? buffered / 2 : buffered;
            }
        };
        harness.task().setMaxWriterCount(1);
        var writer = submit(INPUT, sink, sink(2, _ -> _ -> true));
        writer.awaitSuccess();

        long inputBytes = INPUT.stream().mapToLong(page -> page.getColumns(1, 0).getSizeInBytes()).sum();
        var operator = writer.driver().getV2Accounting().operators().get(1);
        assertThat(operator.writerInputDataSize()).isEqualTo(inputBytes);
        assertThat(operator.physicalWrittenDataSize()).isEqualTo(inputBytes / 2);
    }

    /**
     * A sink may keep the pages it is given until it finishes, so input whose
     * reader reuses its storage once the call returns is written as a detached
     * copy, charged until the sink accepts it.
     */
    @Test
    public void testDetachesBorrowedInput()
            throws Exception
    {
        long[] keys = {1, 2, 3};
        byte[] names = "abc".getBytes(UTF_8);
        var input = TestingBatchSource.of(new Page(
                        new LongArrayBlock(keys.length, Optional.empty(), keys),
                        new VariableWidthBlock(names.length, Slices.wrappedBuffer(names), new int[] {0, 1, 2, 3}, Optional.empty())))
                .overwriteLongsOnRelease(-1, keys)
                .onRelease(() -> Arrays.fill(names, (byte) 'x'));
        var append = new CompletableFuture<Void>();
        var sink = new TestingPageSink(() -> append, () -> CompletableFuture.completedFuture(FRAGMENTS));
        harness.task().setMaxWriterCount(1);
        var writer = submit(batches(input), sink, sink(2, _ -> _ -> true));
        writer.assertBlocked(OPERATOR);
        Page copy = getOnlyElement(sink.pages);
        assertThat(writer.operatorBytes(1)).isEqualTo(sink.getMemoryUsage() + copy.getRetainedSizeInBytes());
        append.complete(null);
        writer.awaitSuccess();
        assertPageEquals(ImmutableList.of(VARCHAR, BIGINT), getOnlyElement(sink.pages), rowPagesBuilder(VARCHAR, BIGINT)
                .row("a", 1L)
                .row("b", 2L)
                .row("c", 3L)
                .buildPage());
    }

    /**
     * Statistics grouped by a partition column are one partial row for each partition
     * written, after the fragments, with no row count and no fragment. Global statistics are
     * one such row, even when nothing was written. They outlive input whose reader reuses its
     * storage, and their state is released before the last row is published.
     */
    @ParameterizedTest
    @CsvSource({"true,false", "true,true", "false,false", "false,true"})
    public void testStatistics(boolean grouped, boolean empty)
            throws Exception
    {
        long[] keys = {1, 2};
        byte[] names = "ab".getBytes(UTF_8);
        Page page = new Page(new LongArrayBlock(2, Optional.empty(), keys), new VariableWidthBlock(2, Slices.wrappedBuffer(names), new int[] {0, 1, 2}, Optional.empty()));
        var source = source(_ -> output -> {
            if (empty) {
                return;
            }
            // The reader refills its storage for the next page, with the partitions interleaved
            output.emitFinal(Batch.source(2, 2, _ -> false, page::getBlock));
            keys[0] = 3;
            keys[1] = 4;
            names[0] = 'b';
            names[1] = 'a';
            output.emitFinal(Batch.source(2, 2, _ -> false, page::getBlock));
            Arrays.fill(names, (byte) 'x');
        });
        var sink = new TestingPageSink(() -> CompletableFuture.completedFuture(null), () -> CompletableFuture.completedFuture(FRAGMENTS));
        var max = new TestingFunctionResolution().getAggregateFunction("max", fromTypes(BIGINT)).createAggregatorFactory(PARTIAL, ImmutableList.of(1), OptionalInt.empty());
        List<Page> results = new ArrayList<>();
        List<Long> reservations = new ArrayList<>();
        var writer = submit(harness.newDriver(), TEST_SESSION, source, sink, ImmutableList.of(max), grouped ? ImmutableList.of(0) : ImmutableList.of(), sink(2, _ -> batch -> {
            reservations.add(harness.task().getMemoryReservation().toBytes());
            return results.add(requireNonNull(batch.stablePage()));
        }));
        writer.awaitSuccess();

        assertThat(writer.driver().getMemoryUsage()).isZero();
        if (!grouped) {
            List<Type> types = ImmutableList.of(BIGINT, VARBINARY, BIGINT);
            assertPagesEqual(types, results, rowPagesBuilder(types)
                    .row(empty ? 0L : 4L, null, null)
                    .row(null, FRAGMENTS.get(0), null)
                    .row(null, FRAGMENTS.get(1), null)
                    .row(null, null, empty ? null : 4L)
                    .build());
            assertThat(reservations).containsExactly(getOnlyElement(results).getRetainedSizeInBytes());
            return;
        }
        List<Type> types = ImmutableList.of(BIGINT, VARBINARY, VARCHAR, BIGINT);
        RowPagesBuilder expected = rowPagesBuilder(types)
                .row(empty ? 0L : 4L, null, null, null)
                .row(null, FRAGMENTS.get(0), null, null)
                .row(null, FRAGMENTS.get(1), null, null);
        if (!empty) {
            expected.pageBreak()
                    .row(null, null, "a", 4L)
                    .row(null, null, "b", 3L);
            assertThat(reservations.getLast()).isEqualTo(results.getLast().getRetainedSizeInBytes());
        }
        assertPagesEqual(types, results, expected.build());
    }

    /**
     * Like stock's blocked timeout, a writer whose driver waits for input closes
     * its idle writers once the task wrote enough since the last close, but never
     * while the sink owns an append.
     */
    @Test
    public void testClosesIdleWritersWhileWaitingForInput()
            throws Exception
    {
        var append = new CompletableFuture<Void>();
        var sink = new TestingPageSink(() -> append, () -> CompletableFuture.completedFuture(FRAGMENTS));
        var input = SettableFuture.<Void>create();
        timedTask.setMaxWriterCount(1);
        var writer = submitTimed("10ms", source(context -> output -> {
            output.emitPage(INPUT.getFirst());
            context.await(input, SOURCE);
        }), sink);

        // The driver arms the next timer only after running the hook for the last one
        writer.assertBlocked(OPERATOR);
        long appending = timer.getCompletedTaskCount();
        assertEventually(() -> assertThat(timer.getCompletedTaskCount()).isGreaterThan(appending + 1));
        assertThat(sink.idleCloses.get()).isZero();

        // The accepted page closes idle writers, and nothing more is written while the driver waits
        append.complete(null);
        writer.assertBlocked(SOURCE);
        assertThat(sink.idleCloses.get()).isOne();
        long waiting = timer.getCompletedTaskCount();
        assertEventually(() -> assertThat(timer.getCompletedTaskCount()).isGreaterThan(waiting + 1));
        assertThat(sink.idleCloses.get()).isOne();

        // Another writer driver of the task writes past the threshold
        var peerContext = executionContext(
                timedTask.addPipelineContext(1, true, true, false).addDriverContext(),
                0,
                new PlanNodeId("peer"),
                "TableWriterOperator",
                syncControl());
        peerContext.recordPhysicalWrittenData(2);
        V2DriverHarness.closeLeaseAfterRelease(peerContext);
        assertEventually(() -> assertThat(sink.idleCloses.get()).isEqualTo(2));

        input.set(null);
        writer.awaitSuccess();
        assertThat(sink.idleCloses.get()).isEqualTo(2);
    }

    @Test
    public void testCancelWhileWaitingDisarmsIdleTimer()
            throws Exception
    {
        var input = SettableFuture.<Void>create();
        var sink = new TestingPageSink(CompletableFuture::new, CompletableFuture::new);
        var writer = submitTimed("1h", source(context -> _ -> context.await(input, SOURCE)), sink);
        writer.assertBlocked(SOURCE);
        // Armed only while the driver is parked
        assertEventually(() -> assertThat(timer.getQueue()).hasSize(1));
        writer.cancel();
        assertThat(timer.getQueue()).isEmpty();
    }

    enum Failure
    {
        OUTPUT_CREATION(0, 1),
        APPEND_CANCELLED(0, 1),
        APPEND_FAILED(0, 1),
        APPEND_THROWS(0, 1),
        FINISH_CANCELLED(1, 1),
        FINISH_FAILED(1, 1),
        FINISH_THROWS(1, 1),
        // The coordinator owns the fragments once finish returned them
        OUTPUT_FAILED(1, 0);

        private final int finishes;
        private final int aborts;

        Failure(int finishes, int aborts)
        {
            this.finishes = finishes;
            this.aborts = aborts;
        }
    }

    @ParameterizedTest
    @EnumSource(Failure.class)
    public void testAbortOnlyBeforeFinishIsConsumed(Failure failure)
            throws Exception
    {
        var failed = new IllegalStateException("failed");
        var append = new CompletableFuture<Void>();
        var finish = new CompletableFuture<Collection<Slice>>();
        var sink = new TestingPageSink(
                () -> {
                    if (failure == Failure.APPEND_THROWS) {
                        throw failed;
                    }
                    return append;
                },
                () -> {
                    if (failure == Failure.FINISH_THROWS) {
                        throw failed;
                    }
                    return finish;
                });
        var credit = SettableFuture.<Void>create();
        List<Page> published = new ArrayList<>();
        var output = sink(2, context -> {
            if (failure == Failure.OUTPUT_CREATION) {
                throw failed;
            }
            return batch -> {
                context.await(credit, OUTPUT);
                return published.add(requireNonNull(batch.stablePage()));
            };
        });
        var writer = submit(INPUT.subList(0, 1), sink, output);
        if (failure.finishes > 0) {
            append.complete(null);
        }
        switch (failure) {
            case OUTPUT_CREATION, APPEND_THROWS, FINISH_THROWS -> {}
            case APPEND_CANCELLED -> {
                writer.assertBlocked(OPERATOR);
                writer.cancel();
            }
            case APPEND_FAILED -> append.completeExceptionally(failed);
            case FINISH_CANCELLED -> {
                assertEventually(() -> assertThat(sink.finishes.get()).isOne());
                writer.assertBlocked(OPERATOR);
                writer.cancel();
            }
            case FINISH_FAILED -> finish.completeExceptionally(failed);
            case OUTPUT_FAILED -> {
                finish.complete(FRAGMENTS);
                writer.assertBlocked(OUTPUT);
                credit.setException(failed);
            }
        }

        if (failure == Failure.APPEND_CANCELLED || failure == Failure.FINISH_CANCELLED) {
            // A late completion cannot resume the cancelled writer
            append.complete(null);
            finish.complete(FRAGMENTS);
        }
        else {
            assertThatThrownBy(() -> writer.done().get(10, SECONDS)).rootCause().isSameAs(failed);
        }
        assertThat(sink.finishes.get()).isEqualTo(failure.finishes);
        assertThat(sink.aborts.get()).isEqualTo(failure.aborts);
        assertThat(published).isEmpty();
        assertThat(writer.driver().getMemoryUsage()).isZero();
    }

    private TestingExchangeDriver submit(List<Page> input, ConnectorPageSink pageSink, EndpointFactory<Sink> output)
    {
        return submit(values(input), pageSink, output);
    }

    private TestingExchangeDriver submit(EndpointFactory<Source> source, ConnectorPageSink pageSink, EndpointFactory<Sink> output)
    {
        return submit(harness.newDriver(), TEST_SESSION, source, pageSink, ImmutableList.of(), ImmutableList.of(), output);
    }

    private TestingExchangeDriver submitTimed(String closeIdleWritersTrigger, EndpointFactory<Source> source, ConnectorPageSink pageSink)
    {
        Session session = Session.builder(TEST_SESSION)
                .setSystemProperty(CLOSE_IDLE_WRITERS_TRIGGER_DURATION, closeIdleWritersTrigger)
                .build();
        return submit(timedTask.addPipelineContext(0, true, true, false).addDriverContext(), session, source, pageSink, ImmutableList.of(), ImmutableList.of(), sink(2, _ -> _ -> true));
    }

    private static ScheduledThreadPoolExecutor idleTimer()
    {
        var timer = new ScheduledThreadPoolExecutor(1, daemonThreadsNamed("test-idle-timer-%s"));
        timer.setRemoveOnCancelPolicy(true);
        return timer;
    }

    private TestingExchangeDriver submit(
            DriverContext driver,
            Session session,
            EndpointFactory<Source> source,
            ConnectorPageSink pageSink,
            List<AggregatorFactory> statistics,
            List<Integer> groupingChannels,
            EndpointFactory<Sink> output)
    {
        var target = new CreateTarget(
                new OutputTableHandle(TEST_CATALOG_HANDLE, TABLE, new ConnectorTransactionHandle() {}, new ConnectorOutputTableHandle() {}),
                TABLE,
                false,
                OptionalInt.empty(),
                WriterScalingOptions.DISABLED,
                false);
        Session writerSession = Session.builder(session)
                .setSystemProperty(IDLE_WRITER_MIN_DATA_SIZE_THRESHOLD, "1B")
                .build();
        var writer = TableWriterOperator.createOperatorFactory(
                1,
                ID,
                new PageSinkManager(CatalogServiceProvider.singleton(TEST_CATALOG_HANDLE, new ConstantPageSinkProvider(pageSink))),
                target,
                Optional.empty(),
                ImmutableList.of(1, 0),
                statistics,
                groupingChannels.stream().map(COLUMNS::get).collect(toImmutableList()),
                groupingChannels,
                HASH_STRATEGY_COMPILER,
                writerSession);
        return harness.submit(driver, source, ImmutableList.of(writer), output, Optional.empty());
    }

    private record ConstantPageSinkProvider(ConnectorPageSink pageSink)
            implements ConnectorPageSinkProvider
    {
        @Override
        public ConnectorPageSink createPageSink(
                ConnectorTransactionHandle transactionHandle,
                ConnectorSession session,
                ConnectorOutputTableHandle outputTableHandle,
                Optional<ConnectorTableCredentials> tableCredentials,
                ConnectorPageSinkId pageSinkId)
        {
            return pageSink;
        }

        @Override
        public ConnectorPageSink createPageSink(
                ConnectorTransactionHandle transactionHandle,
                ConnectorSession session,
                ConnectorInsertTableHandle insertTableHandle,
                Optional<ConnectorTableCredentials> tableCredentials,
                ConnectorPageSinkId pageSinkId)
        {
            throw new UnsupportedOperationException();
        }
    }

    private static class TestingPageSink
            implements ConnectorPageSink
    {
        private final Supplier<CompletableFuture<?>> append;
        private final Supplier<CompletableFuture<Collection<Slice>>> finish;
        private final List<Page> pages = new CopyOnWriteArrayList<>();
        private final AtomicInteger finishes = new AtomicInteger();
        private final AtomicInteger aborts = new AtomicInteger();
        private final AtomicInteger idleCloses = new AtomicInteger();

        private TestingPageSink(Supplier<CompletableFuture<?>> append, Supplier<CompletableFuture<Collection<Slice>>> finish)
        {
            this.append = append;
            this.finish = finish;
        }

        @Override
        public CompletableFuture<?> appendPage(Page page)
        {
            CompletableFuture<?> result = append.get();
            pages.add(page);
            return result;
        }

        @Override
        public CompletableFuture<Collection<Slice>> finish()
        {
            finishes.incrementAndGet();
            return finish.get();
        }

        @Override
        public void abort()
        {
            aborts.incrementAndGet();
        }

        @Override
        public void closeIdleWriters()
        {
            idleCloses.incrementAndGet();
        }

        @Override
        public long getCompletedBytes()
        {
            return pages.stream().mapToLong(Page::getSizeInBytes).sum();
        }

        @Override
        public long getMemoryUsage()
        {
            // Like a file writer, finishing closes the writers and frees their buffers
            return finishes.get() > 0 ? 0 : pages.stream().mapToLong(Page::getRetainedSizeInBytes).sum();
        }
    }
}
