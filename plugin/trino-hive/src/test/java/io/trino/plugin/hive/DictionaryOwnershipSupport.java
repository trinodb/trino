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
package io.trino.plugin.hive;

import com.google.common.collect.MapMaker;
import com.google.common.hash.HashCode;
import com.google.common.hash.Hashing;
import com.google.common.util.concurrent.ListenableFuture;
import io.airlift.stats.TestingGcMonitor;
import io.airlift.units.DataSize;
import io.trino.ExceededMemoryLimitException;
import io.trino.Session;
import io.trino.execution.SplitRunner.BlockedReason;
import io.trino.execution.StageId;
import io.trino.execution.TaskId;
import io.trino.execution.TaskStateMachine;
import io.trino.execution.v2.Batch;
import io.trino.execution.v2.Driver;
import io.trino.execution.v2.DriverControl;
import io.trino.execution.v2.EndpointFactory;
import io.trino.execution.v2.Operator;
import io.trino.execution.v2.OperatorFactory;
import io.trino.execution.v2.OperatorOutput;
import io.trino.execution.v2.Sink;
import io.trino.execution.v2.Source;
import io.trino.execution.v2.TopNOperator;
import io.trino.filesystem.Location;
import io.trino.memory.MemoryPool;
import io.trino.memory.QueryContext;
import io.trino.metadata.Split;
import io.trino.operator.DriverContext;
import io.trino.operator.DriverYieldScanner;
import io.trino.operator.GroupedTopNRowNumberBuilder;
import io.trino.operator.PageOrdering;
import io.trino.operator.TableScanOperator;
import io.trino.operator.TaskContext;
import io.trino.operator.TopNProcessor;
import io.trino.plugin.hive.StagedHiveScan.Route;
import io.trino.spi.Page;
import io.trino.spi.QueryId;
import io.trino.spi.block.Block;
import io.trino.spi.block.LongArrayBlock;
import io.trino.spi.block.VariableWidthBlock;
import io.trino.spi.connector.ConnectorPageSource;
import io.trino.spi.connector.MemoryContext;
import io.trino.spi.connector.SortOrder;
import io.trino.spi.connector.SourcePage;
import io.trino.spi.predicate.TupleDomain;
import io.trino.spi.type.Type;
import io.trino.spi.type.TypeOperators;
import io.trino.spiller.SpillSpaceTracker;
import io.trino.split.PageSourceProvider;
import io.trino.sql.gen.OrderingCompiler;
import io.trino.sql.planner.plan.PlanNodeId;
import io.trino.testing.TestingSplit;
import io.trino.testing.TestingTaskContext;
import org.assertj.core.api.ThrowableAssert.ThrowingCallable;

import java.io.Closeable;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.BitSet;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalInt;
import java.util.OptionalLong;
import java.util.Set;
import java.util.concurrent.ScheduledExecutorService;
import java.util.function.Consumer;
import java.util.function.Function;
import java.util.function.Predicate;
import java.util.function.ToLongFunction;

import static com.google.common.io.Files.asByteSource;
import static com.google.common.util.concurrent.MoreExecutors.directExecutor;
import static io.airlift.concurrent.MoreFutures.getFutureValue;
import static io.airlift.slice.SizeOf.sizeOf;
import static io.airlift.slice.Slices.wrappedBuffer;
import static io.airlift.units.DataSize.Unit.GIGABYTE;
import static io.airlift.units.DataSize.Unit.MEGABYTE;
import static io.trino.SystemSessionProperties.TASK_CONCURRENCY;
import static io.trino.memory.context.AggregatedMemoryContext.newSimpleAggregatedMemoryContext;
import static io.trino.plugin.hive.HiveColumnHandle.ColumnType.REGULAR;
import static io.trino.plugin.hive.HiveColumnHandle.createBaseColumn;
import static io.trino.plugin.hive.HiveTestUtils.SESSION;
import static io.trino.plugin.hive.StagedHiveScan.Route.BATCH;
import static io.trino.plugin.hive.StagedHiveScan.Route.STOCK;
import static io.trino.plugin.hive.StagedHiveScan.addExactV2TaskContext;
import static io.trino.plugin.hive.StagedHiveScan.operatorMemoryBytes;
import static io.trino.plugin.hive.StagedHiveScan.read;
import static io.trino.plugin.hive.StagedHiveScan.v2ScanSource;
import static io.trino.plugin.hive.acid.AcidTransaction.NO_ACID_TRANSACTION;
import static io.trino.plugin.hive.util.HiveTypeTranslator.toHiveType;
import static io.trino.spi.StandardErrorCode.EXCEEDED_LOCAL_MEMORY_LIMIT;
import static io.trino.spi.connector.SortOrder.ASC_NULLS_LAST;
import static io.trino.spi.connector.SortOrder.DESC_NULLS_LAST;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.VarcharType.VARCHAR;
import static io.trino.testing.TestingHandles.TEST_CATALOG_HANDLE;
import static io.trino.testing.TestingHandles.TEST_TABLE_HANDLE;
import static io.trino.testing.TestingSession.testSessionBuilder;
import static java.lang.Math.ceilDiv;
import static java.lang.Math.max;
import static java.lang.Math.min;
import static java.lang.Math.toIntExact;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.catchThrowableOfType;

final class DictionaryOwnershipSupport
{
    static final int ROW_GROUP_SIZE = 4096;
    static final int STRIPE_ROWS = 2 * ROW_GROUP_SIZE;
    static final int ROWS = 2 * STRIPE_ROWS;
    static final int ENTRIES = 2048;
    static final int WINNERS = 17;
    static final int DICTIONARY_BYTES = 9_481_101;
    static final DataSize CALIBRATION_LIMIT = DataSize.of(128, MEGABYTE);
    static final List<String> NAMES = List.of("k", "payload");
    static final List<Type> TYPES = List.of(BIGINT, VARCHAR);
    // MemoryContextReservationHandler rounds the connector total once.
    static final long REPORT_GRANULARITY = 1 << 20;
    static final PlanNodeId SCAN = new PlanNodeId("scan");
    static final PlanNodeId TOP_N = new PlanNodeId("top");
    static final Split SPLIT = new Split(TEST_CATALOG_HANDLE, TestingSplit.createLocalSplit());
    static final List<HiveColumnHandle> COLUMNS = List.of(
            createBaseColumn("k", 0, toHiveType(BIGINT), BIGINT, REGULAR, Optional.empty()),
            createBaseColumn("payload", 1, toHiveType(VARCHAR), VARCHAR, REGULAR, Optional.empty()));
    static final OrderingCompiler ORDERING = new OrderingCompiler(new TypeOperators());

    private DictionaryOwnershipSupport() {}

    enum Arrival
    {
        EARLY(ASC_NULLS_LAST),
        REPLACING(DESC_NULLS_LAST);

        final SortOrder order;

        Arrival(SortOrder order)
        {
            this.order = order;
        }

        int key(int rank)
        {
            return this == EARLY ? rank : ROWS - 1 - rank;
        }
    }

    @FunctionalInterface
    interface PageConsumer
    {
        void write(Page page)
                throws IOException;
    }

    record HeapObservation(long liveBytes, int copiedValues, long copiedBytes, boolean sparse) {}

    record PageAccounting(long connector, long unroundedActive, long active, long topN) {}

    static long roundUp64KiB(long bytes)
    {
        return bytes == 0 ? 0 : ((bytes + 65_535L) & ~65_535L);
    }

    record CheckedFile(Path directory, String relativePath, long size, HashCode hash)
    {
        static CheckedFile of(Path directory, String relativePath)
                throws IOException
        {
            Path path = directory.resolve(relativePath);
            return new CheckedFile(directory, relativePath, Files.size(path), asByteSource(path.toFile()).hash(Hashing.sha256()));
        }

        // Hash outside the split accounting, including on exceptional exits.
        Closeable check()
                throws IOException
        {
            verify();
            return this::verify;
        }

        private void verify()
                throws IOException
        {
            Path path = directory.resolve(relativePath);
            try (var entries = Files.list(path.getParent())) {
                assertThat(entries.toList()).containsExactly(path);
            }
            var file = asByteSource(path.toFile());
            assertThat(file.size()).isEqualTo(size);
            assertThat(file.hash(Hashing.sha256())).isEqualTo(hash);
        }
    }

    abstract static class ForwardingWithPageMemory
            implements ConnectorPageSource.WithPageMemory
    {
        protected abstract ConnectorPageSource delegate();

        @Override
        public boolean isFinished()
        {
            return delegate().isFinished();
        }

        @Override
        public long getCompletedBytes()
        {
            return delegate().getCompletedBytes();
        }

        @Override
        public OptionalLong getCompletedPositions()
        {
            return delegate().getCompletedPositions();
        }

        @Override
        public long getReadTimeNanos()
        {
            return delegate().getReadTimeNanos();
        }
    }

    abstract static class DictionarySplitRun
    {
        protected final Route route;
        protected final Arrival arrival;
        protected final DataSize limit;
        protected final TaskContext task;
        protected final DriverContext driver;
        protected final MemoryPool pool;
        protected final PageOrdering ordering;

        // Weak keys compare by identity. Do not keep an input or a replaced winner alive for the census.
        private final Map<Object, Integer> identities = new MapMaker().weakKeys().makeMap();
        private int nextIdentity;
        private final Set<Integer> winnerArrays = new HashSet<>();

        protected long peak;
        protected long peakConnector;
        protected int rows;
        protected int outputRows;
        protected long copiedBytes;
        protected int copiedValues;
        protected boolean sparse;

        protected DictionarySplitRun(ScheduledExecutorService executor, Route route, Arrival arrival, DataSize limit)
        {
            this.route = route;
            this.arrival = arrival;
            this.limit = limit;
            Session session = dictionarySession();
            if (route == STOCK) {
                this.task = TestingTaskContext.builder(directExecutor(), executor, session)
                        .setQueryMaxMemory(limit)
                        .build();
            }
            else {
                QueryId queryId = new QueryId("test_query");
                QueryContext query = new QueryContext(
                        queryId,
                        limit,
                        new MemoryPool(DataSize.of(1, GIGABYTE)),
                        0L,
                        new TestingGcMonitor(),
                        directExecutor(),
                        DriverYieldScanner.NOOP,
                        executor,
                        DataSize.of(1, GIGABYTE),
                        new SpillSpaceTracker(DataSize.of(1, GIGABYTE)));
                this.task = addExactV2TaskContext(query, new TaskStateMachine(new TaskId(new StageId(queryId, 0), 0, 0), directExecutor()), session);
            }
            this.driver = task.addPipelineContext(0, true, true, false).addDriverContext();
            this.pool = task.getQueryContext().getMemoryPool();
            this.pool.addListener(this::reserved);
            this.ordering = ORDERING.compilePageOrdering(List.of(BIGINT), List.of(0), List.of(arrival.order));
        }

        protected abstract boolean enforceActiveBound();

        // MemoryPool notifies synchronously on increases. Read the pool tags here because
        // LocalMemoryContext has not completed its update. Only this split uses the pool.
        private void reserved(MemoryPool memory)
        {
            peak = max(peak, memory.getReservedBytes());
            peakConnector = max(peakConnector, connectorBytes());
            if (enforceActiveBound()) {
                assertThat(activeBytes()).isLessThan(DICTIONARY_BYTES);
            }
        }

        protected final void execute(
                PageSourceProvider provider,
                DriverControl control,
                Consumer<GroupedTopNRowNumberBuilder> observe,
                Consumer<GroupedTopNRowNumberBuilder> beforeOutput)
        {
            if (route == STOCK) {
                runStock(driver, route, provider, ordering, observe, beforeOutput, this::output);
            }
            else {
                runV2(driver, route, provider, ordering, control, observe, beforeOutput, this::output);
            }
        }

        private boolean output(Page page)
        {
            assertThat(page.getChannelCount()).isEqualTo(2);
            for (int position = 0; position < page.getPositionCount(); position++) {
                int key = arrival.key(outputRows++);
                assertThat(BIGINT.getLong(page.getBlock(0), position)).isEqualTo(key);
                assertThat(VARCHAR.getSlice(page.getBlock(1), position).toStringUtf8()).isEqualTo(payload(key));
            }
            return true;
        }

        protected final PageAccounting assertPageAccounting(long readerBytes, SourcePage page, long credit, GroupedTopNRowNumberBuilder builder)
        {
            long connector = connectorBytes();
            assertThat(connector).isEqualTo(ceilDiv(readerBytes, REPORT_GRANULARITY) * REPORT_GRANULARITY);
            long active = activeBytes();
            long expected = route == STOCK ? 0 : page.getRetainedSizeInBytes();
            long unroundedActive = expected - credit;
            assertThat(active).isEqualTo(route == STOCK ? 0 : roundUp64KiB(unroundedActive));
            long top = builder.getEstimatedSizeInBytes();
            assertThat(operatorMemoryBytes(driver, 0)).isEqualTo(connector + active);
            assertThat(operatorMemoryBytes(driver, 1)).isEqualTo(top);
            assertThat(pool.getTaggedMemoryAllocations(task.getTaskId().queryId())).containsEntry(route == STOCK ? "TopNProcessor" : "TopN", top);
            assertThat(driver.getMemoryUsage()).isEqualTo(connector + active + top);
            assertThat(task.getMemoryReservation().toBytes()).isEqualTo(connector + active + top);
            assertThat(pool.getReservedBytes()).isEqualTo(connector + active + top);
            return new PageAccounting(connector, unroundedActive, active, top);
        }

        protected final long assertCompletedRun()
        {
            var stats = driver.getOperatorStats().getFirst();
            assertThat(stats.getPhysicalInputPositions()).isEqualTo(ROWS);
            assertThat(rows).isEqualTo(ROWS);
            assertThat(outputRows).isEqualTo(WINNERS);
            assertThat(sparse).isTrue();
            assertThat(peak).isLessThanOrEqualTo(limit.toBytes());
            return stats.getPhysicalInputDataSize().toBytes();
        }

        protected final void finishDriver(Runnable verifyReaderReleased)
        {
            driver.finished();
            verifyReaderReleased.run();
            assertReleased(driver, task, pool);
        }

        protected final long recordHeap(GroupedTopNRowNumberBuilder builder, int lastPageSize, Consumer<VariableWidthBlock> verifyDetached)
        {
            int winners = min(rows, WINNERS);
            int first = arrival == Arrival.EARLY ? 0 : rows - winners;
            HeapObservation observed = inspectHeap(builder, rows, first, lastPageSize, this::identity, verifyDetached, winnerArrays);
            copiedValues += observed.copiedValues();
            copiedBytes += observed.copiedBytes();
            sparse |= observed.sparse();
            return observed.liveBytes();
        }

        protected final void assertBeforeOutput(GroupedTopNRowNumberBuilder builder, Runnable verifyReaderReleased, Consumer<VariableWidthBlock> verifyDetached)
        {
            verifyReaderReleased.run();
            assertThat(operatorMemoryBytes(driver, 0)).isZero();
            assertThat(pool.getReservedBytes()).isEqualTo(builder.getEstimatedSizeInBytes());
            recordHeap(builder, 0, verifyDetached);
        }

        protected final void assertMemoryRejected(ThrowingCallable run, boolean connector)
        {
            var failure = catchThrowableOfType(ExceededMemoryLimitException.class, run);
            assertThat(failure).isNotNull();
            assertThat(failure.getErrorCode()).isEqualTo(EXCEEDED_LOCAL_MEMORY_LIMIT.toErrorCode());
            assertThat(failure.getSuppressed()).isEmpty();
            List<StackTraceElement> trace = List.of(failure.getStackTrace());
            assertThat(trace.stream().anyMatch(frame -> frame.getClassName().endsWith(".MemoryContextReservationHandler"))).isEqualTo(connector);
            if (!connector) {
                assertThat(trace).anyMatch(frame -> frame.getClassName().equals("io.trino.execution.v2." + route.operatorType())
                        && frame.getMethodName().equals("charge"));
                assertThat(peak).isGreaterThanOrEqualTo(DICTIONARY_BYTES).isLessThanOrEqualTo(limit.toBytes());
            }
        }

        protected final long connectorBytes()
        {
            return pool.getTaggedMemoryAllocations(task.getTaskId().queryId()).getOrDefault(route.connectorTag(), 0L);
        }

        protected final long activeBytes()
        {
            return pool.getTaggedMemoryAllocations(task.getTaskId().queryId()).getOrDefault(route == BATCH ? "active page" : route.operatorType(), 0L);
        }

        protected final long topNBytes()
        {
            return pool.getTaggedMemoryAllocations(task.getTaskId().queryId()).getOrDefault(route == STOCK ? "TopNProcessor" : "TopN", 0L);
        }

        protected final int identity(Object value)
        {
            return identities.computeIfAbsent(value, _ -> ++nextIdentity);
        }
    }

    static ConnectorPageSource openPageSource(HivePageSourceFactory factory, CheckedFile file, HiveStorageFormat format, MemoryContext memory)
    {
        return factory.createPageSource(
                        SESSION,
                        Location.of("local:///" + file.relativePath()),
                        0,
                        file.size(),
                        file.size(),
                        0,
                        new Schema(format.getSerde(), false, Map.of()),
                        COLUMNS,
                        TupleDomain.all(),
                        Optional.empty(),
                        OptionalInt.empty(),
                        false,
                        NO_ACID_TRANSACTION,
                        memory)
                .orElseThrow();
    }

    static String payload(int key)
    {
        int entry = key % ENTRIES;
        return (key / STRIPE_ROWS) + "/" + entry + "/" + "x".repeat(4608 + entry % 31);
    }

    static int verifyDictionaryBytes()
    {
        int dictionaryBytes = 0;
        for (int entry = 0; entry < ENTRIES; entry++) {
            dictionaryBytes += payload(entry).length();
        }
        assertThat(dictionaryBytes).isEqualTo(DICTIONARY_BYTES);
        return dictionaryBytes;
    }

    static void writeWidePages(int batchRows, PageConsumer consumer)
            throws IOException
    {
        for (int start = 0; start < ROWS; start += batchRows) {
            long[] keys = new long[batchRows];
            var values = VARCHAR.createBlockBuilder(null, batchRows);
            for (int position = 0; position < batchRows; position++) {
                keys[position] = (long) start + position;
                VARCHAR.writeString(values, payload(start + position));
            }
            consumer.write(new Page(new LongArrayBlock(keys.length, Optional.empty(), keys), values.build()));
        }
    }

    static VariableWidthBlock assertPartialDictionaryCoverage(VariableWidthBlock original, ToLongFunction<VariableWidthBlock> coveredBytes)
    {
        byte[] data = original.getRawSlice().byteArray();
        int[] offsets = original.getRawOffsets();
        int positions = offsets.length - 1;
        var copy = new VariableWidthBlock(
                positions,
                wrappedBuffer(data.clone()),
                offsets.clone(),
                Optional.ofNullable(original.getRawValueIsValid()).map(words -> words.clone()))
                .getRegion(original.getRawArrayBase(), original.getPositionCount());
        assertThat(copy.getRawSlice().byteArray()).isNotSameAs(data);
        assertThat(copy.getRawOffsets()).isNotSameAs(offsets);
        assertThat(copy.getRetainedSizeInBytes()).isEqualTo(original.getRetainedSizeInBytes());
        assertThat(VARCHAR.getSlice(copy, 0)).isEqualTo(VARCHAR.getSlice(original, 0));
        assertThat(coveredBytes.applyAsLong(copy)).isZero();
        assertThat(coveredBytes.applyAsLong(new VariableWidthBlock(positions, original.getRawSlice(), copy.getRawOffsets(), Optional.empty()))).isEqualTo(sizeOf(data));
        assertThat(coveredBytes.applyAsLong(new VariableWidthBlock(positions, copy.getRawSlice(), offsets, Optional.empty()))).isEqualTo(sizeOf(offsets));
        return copy;
    }

    // Nothing else uses the pool, so the split never waits for memory.
    static DriverControl noopControl()
    {
        return new DriverControl()
        {
            @Override
            public void checkpoint() {}

            @Override
            public void await(ListenableFuture<?> future, BlockedReason reason)
            {
                assertThat(future.isDone()).as("Unexpected wait for %s", reason).isTrue();
                getFutureValue(future);
            }

            @Override
            public void observe(ListenableFuture<?> future)
            {
                assertThat(future.isDone()).isTrue();
                getFutureValue(future);
            }
        };
    }

    private static Session dictionarySession()
    {
        return testSessionBuilder()
                .setCatalog("hive")
                .setSchema("orc_test")
                .setSystemProperty(TASK_CONCURRENCY, "1")
                .build();
    }

    private static void runStock(
            DriverContext driver,
            Route route,
            PageSourceProvider provider,
            PageOrdering ordering,
            Consumer<GroupedTopNRowNumberBuilder> observe,
            Consumer<GroupedTopNRowNumberBuilder> beforeOutput,
            Predicate<Page> output)
    {
        var scanContext = driver.addOperatorContext(0, SCAN, route.operatorType());
        var topContext = driver.addOperatorContext(1, TOP_N, "TopNOperator");
        try (var scan = new TableScanOperator(scanContext, SCAN, provider, TEST_TABLE_HANDLE, Optional.empty(), List.copyOf(COLUMNS))) {
            // This is the processor behind the stock WorkProcessor adapter. SQL separately checks that adapter's route.
            var top = new TopNProcessor(topContext.aggregateUserMemoryContext(), TYPES, WINNERS, ordering);
            var builder = (GroupedTopNRowNumberBuilder) read(top, "topNBuilder");
            scan.addSplit(SPLIT);
            scan.noMoreSplits();
            while (!scan.isFinished()) {
                Page page = scan.getOutput();
                if (page != null) {
                    top.addInput(page);
                    observe.accept(builder);
                }
            }
            beforeOutput.accept(builder);
            while (!top.noMoreOutput()) {
                Page result = top.getOutput();
                if (result != null) {
                    var _ = output.test(result);
                }
            }
            assertEmpty(builder);
        }
        finally {
            scanContext.destroy();
            topContext.destroy();
        }
    }

    private static void runV2(
            DriverContext driver,
            Route route,
            PageSourceProvider provider,
            PageOrdering ordering,
            DriverControl control,
            Consumer<GroupedTopNRowNumberBuilder> observe,
            Consumer<GroupedTopNRowNumberBuilder> beforeOutput,
            Predicate<Page> output)
    {
        EndpointFactory<Source> source = v2ScanSource(route, SCAN, (_, _) -> provider, TEST_TABLE_HANDLE, List.copyOf(COLUMNS), TYPES, newSimpleAggregatedMemoryContext());
        var top = TopNOperator.createOperatorFactory(1, TOP_N, TYPES, List.of(0), WINNERS, ordering);
        // Keep the original final delivery and selection rights. Adding an intermediate
        // pass-through operator here would change the batch's lifetime.
        var observing = new OperatorFactory(1, TOP_N, top.name(), context -> new Operator()
        {
            private final Operator delegate = top.createOperator(context);

            @Override
            public boolean process(Batch input, OperatorOutput batchOutput)
            {
                boolean more = delegate.process(input, batchOutput);
                observe.accept((GroupedTopNRowNumberBuilder) read(delegate, "builder"));
                return more;
            }

            @Override
            public void finish(OperatorOutput batchOutput)
            {
                var builder = (GroupedTopNRowNumberBuilder) read(delegate, "builder");
                beforeOutput.accept(builder);
                delegate.finish(batchOutput);
                assertEmpty(builder);
                assertThat(read(delegate, "builder")).isNull();
                assertThat(context.stats().operatorMemory().usedBytesOpaque()).isZero();
            }

            @Override
            public void close()
            {
                delegate.close();
            }
        });
        try (source;
                var sink = new EndpointFactory<Sink>(2, new PlanNodeId("sink"), "sink", _ -> input -> {
                    Block[] blocks = new Block[input.channelCount()];
                    for (int channel = 0; channel < blocks.length; channel++) {
                        blocks[channel] = input.block(channel);
                    }
                    return output.test(new Page(input.positionCount(), blocks));
                })) {
            Driver.run(driver, control, source, List.of(observing), sink, Optional.of(SPLIT), () -> {});
        }
    }

    // Count each newly installed backing once, even if multiple snapshots see it.
    // This excludes short-lived copy scratch and the independently built output.
    private static HeapObservation inspectHeap(
            GroupedTopNRowNumberBuilder builder,
            int rows,
            int firstWinner,
            int lastPageSize,
            Function<Object, Integer> identity,
            Consumer<VariableWidthBlock> verifyDetached,
            Set<Integer> winnerArrays)
    {
        Set<Integer> liveArrays = new HashSet<>();
        long liveBytes = 0;
        int copiedValues = 0;
        long copiedBytes = 0;
        BitSet keys = new BitSet(rows);
        int winners = min(rows, WINNERS);
        for (Object entry : heapPages(builder)) {
            if (entry == null) {
                continue;
            }
            Page page = (Page) read(entry, "page");
            long[] rowIds = (long[]) read(entry, "rowIds");
            int active = 0;
            for (int position = 0; position < rowIds.length; position++) {
                if (rowIds[position] == -1) {
                    continue;
                }
                int key = toIntExact(BIGINT.getLong(page.getBlock(0), position));
                assertThat(key).isBetween(firstWinner, firstWinner + winners - 1);
                assertThat(keys.get(key)).isFalse();
                assertThat(VARCHAR.getSlice(page.getBlock(1), position).toStringUtf8()).isEqualTo(payload(key));
                keys.set(key);
                active++;
            }
            assertThat(active).isEqualTo((int) read(entry, "activePositions"));
            var values = (VariableWidthBlock) page.getBlock(1).getUnderlyingValueBlock();
            byte[] data = values.getRawSlice().byteArray();
            int array = identity.apply(data);
            verifyDetached.accept(values);
            if (liveArrays.add(array)) {
                liveBytes += data.length;
                if (winnerArrays.add(array)) {
                    int bytes = 0;
                    for (int position = 0; position < values.getPositionCount(); position++) {
                        bytes += values.getSliceLength(position);
                    }
                    assertThat(bytes).isEqualTo(data.length);
                    copiedValues += values.getPositionCount();
                    copiedBytes += bytes;
                }
            }
        }
        assertThat(keys.cardinality()).isEqualTo(winners);
        int fromLastPage = keys.get(rows - lastPageSize, rows).cardinality();
        boolean sparse = fromLastPage > 0 && fromLastPage < lastPageSize;
        // Each page is at least half full after compaction, and every input value is ASCII and under 5 KiB.
        assertThat(liveBytes).isPositive().isLessThanOrEqualTo(2L * winners * 5 * 1024);
        assertThat(builder.getEstimatedSizeInBytes()).isGreaterThanOrEqualTo(liveBytes);
        return new HeapObservation(liveBytes, copiedValues, copiedBytes, sparse);
    }

    static void assertReleased(DriverContext driver, TaskContext task, MemoryPool pool)
    {
        assertThat(driver.getMemoryUsage()).isZero();
        if (driver.getV2Accounting() != null) {
            assertThat(driver.getV2Accounting().operators()).allSatisfy(operator -> assertThat(operator.operatorMemory().usedBytesOpaque()).isZero());
        }
        else {
            assertThat(driver.getOperatorContexts()).allSatisfy(operator -> assertThat(operator.aggregateUserMemoryContext().getBytes()).isZero());
        }
        assertThat(task.getMemoryReservation().toBytes()).isZero();
        assertThat(pool.getReservedBytes()).isZero();
        assertThat(pool.getReservedRevocableBytes()).isZero();
        assertThat(pool.getTaggedMemoryAllocations(task.getTaskId().queryId())).isEmpty();
    }

    private static void assertEmpty(GroupedTopNRowNumberBuilder builder)
    {
        assertThat(heapPages(builder)).allMatch(entry -> entry == null);
    }

    private static List<?> heapPages(GroupedTopNRowNumberBuilder builder)
    {
        return (List<?>) read(read(read(builder, "pageManager"), "pages"), "objects");
    }
}
