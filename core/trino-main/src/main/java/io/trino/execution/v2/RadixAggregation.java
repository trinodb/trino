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
import com.google.errorprone.annotations.ThreadSafe;
import com.google.errorprone.annotations.concurrent.GuardedBy;
import io.trino.execution.v2.memory.MaintenanceHeadroom;
import io.trino.execution.v2.memory.SpillableOwner;
import io.trino.execution.v2.spill.SpillRunHandle;
import io.trino.execution.v2.spill.SpillRunMetrics;
import io.trino.execution.v2.spill.SpillRunReader;
import io.trino.execution.v2.spill.SpillRunWriter;
import io.trino.execution.v2.spill.SpillStorage;
import io.trino.memory.context.LocalMemoryContext;
import io.trino.operator.ReferenceCount;
import io.trino.plugin.base.util.UncheckedCloser;
import io.trino.spi.Page;
import io.trino.spi.block.Block;
import io.trino.spi.type.Type;
import io.trino.sql.planner.plan.PlanNodeId;
import jakarta.annotation.Nullable;

import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Deque;
import java.util.List;
import java.util.OptionalInt;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Consumer;
import java.util.stream.IntStream;

import static com.google.common.collect.ImmutableList.toImmutableList;
import static com.google.common.util.concurrent.MoreExecutors.directExecutor;
import static io.trino.execution.SplitRunner.BlockedReason.OPERATOR;
import static io.trino.execution.v2.HashJoin.SPILL_BUFFER_BYTES;
import static io.trino.execution.v2.HashJoin.spillReaderBytes;
import static io.trino.execution.v2.RadixPartitionGrouper.bufferBytes;
import static io.trino.execution.v2.RadixPartitionGrouper.maxPartitionGroups;
import static io.trino.execution.v2.RadixStatePageBuilder.maxPageBytes;
import static java.lang.Math.max;
import static java.lang.Math.min;
import static java.util.Objects.requireNonNull;

/// A final hash aggregation that stays in the CPU caches, in place of a local hash exchange and the
/// ordinary final aggregation.
///
/// Each producer driver first groups its rows in a small table that stays in the L2 cache. While
/// that table takes in clearly more rows than it has groups, it is all there is to do, and its
/// groups leave as one row each when it is full. Otherwise the driver scatters the rows
/// themselves. Either way a row goes to one of thousands of partitions by its hash. When all
/// producers are done, the consumer drivers group one partition at a time, in a table that again
/// fits in the L2 cache unless there are hundreds of millions of groups.
///
/// When the query comes under memory pressure, this gives up buffering for good. The
/// producers write all rows they hold to files, as the states they came from, and pass their further
/// input on through the local exchange as it is. At its end, each producer also sends the rows of its
/// files. The consumers run the ordinary final aggregation. So no row stays in memory while its driver
/// waits for the exchange, whose consumers may themselves wait for that memory.
///
/// Rows cannot spill once all producers are done, so the last one reserves the memory that the
/// consumers need to group them, or gives up buffering.
@ThreadSafe
final class RadixAggregation
{
    // Finely enough that a partition fits in the L2 cache when there are tens of millions of groups in all, and
    // coarsely enough that the open lines of all partitions in [RadixRows] fit there too
    static final int PARTITION_BITS = 12;
    private static final int PARTITIONS = 1 << PARTITION_BITS;
    private static final int MAX_LOCAL_TABLE_WORDS = 1 << 17;
    private static final int MAX_LOCAL_CAPACITY = 1 << 15;
    // The local table costs less for a row than the partitions, so it pays off once it halves the rows
    private static final int MIN_LOCAL_ROWS_PER_GROUP = 2;
    // Rows a driver scatters before it tries the local table again
    private static final long SCATTERED_ROWS = 1 << 20;
    // One driver merges the local tables when they have no more groups than this in all. The operators
    // above run on the same driver, so more groups go to all drivers.
    private static final int MAX_SINGLE_DRIVER_GROUPS = 1 << 12;
    // Partitions with fewer rows are grouped together, but enough of them remain to share among the drivers
    private static final int MIN_PARTITION_ROWS = 1 << 12;
    private static final int MIN_FINISH_BITS = 7;
    // About as many bytes of rows as a driver buffers. More fit too.
    private static final long EXPECTED_DRIVER_ROW_BYTES = 1 << 26;
    // The headroom for the buffers that write a file, next to those for its pages
    private static final long MIN_SPILL_WRITER_BYTES = 64 * 1024;
    private static final long MAX_SPILL_WRITER_BYTES = 1024 * 1024;

    private final RadixAggregationLayout layout;
    private final int[] stateChannels;
    private final List<Type> stateTypes;
    private final SpillStorage spillStorage;
    // The memory to read a file, with one page. Each scatterer reserves this too, so a driver that spills the rows has it.
    private final long readerBytes;
    private final int consumers;
    private final LocalMemoryContext memory;

    // Written while holding the lock of this
    private volatile boolean fallback;

    @GuardedBy("this")
    private final List<Scatterer> scatterers = new ArrayList<>();
    // Those without a driver
    @GuardedBy("this")
    private final Deque<Scatterer> idle = new ArrayDeque<>();
    @GuardedBy("this")
    @Nullable
    private Finish finish;
    // Factories and endpoints that can still use this
    private final ReferenceCount references = new ReferenceCount(1);

    // Drivers that can still add rows
    private final AtomicInteger producers = new AtomicInteger();
    // What a spill can free of the rows without a driver. Written while holding the lock of this.
    private volatile long unownedBytes;
    private final ReclaimGroup reclaimers = new ReclaimGroup();
    @GuardedBy("this")
    @Nullable
    private FinishPlan finishPlan;
    // The memory reserved for the finish
    @GuardedBy("this")
    private long finishBytes;

    /// @param stateChannels for each channel of the local exchange, the index of a key, or the number of keys plus the index of an aggregation
    /// @param spillStorage where this and the final aggregation can spill
    /// @param consumers the number of consumer drivers, which is task_concurrency. There can be many more
    ///         producer drivers at a time, so memory cannot depend on their number.
    /// @param memory the memory that the drivers share
    RadixAggregation(
            RadixAggregationLayout layout,
            List<Integer> stateChannels,
            SpillStorage spillStorage,
            int consumers,
            LocalMemoryContext memory)
    {
        this.layout = requireNonNull(layout, "layout is null");
        this.stateChannels = stateChannels.stream().mapToInt(Integer::intValue).toArray();
        int keys = layout.keys().size();
        stateTypes = stateChannels.stream()
                .map(column -> column < keys ? layout.keys().get(column).type() : layout.aggregates().get(column - keys).intermediateType())
                .collect(toImmutableList());
        this.spillStorage = requireNonNull(spillStorage, "spillStorage is null");
        long pageBytes = maxPageBytes(layout);
        readerBytes = spillReaderBytes(spillStorage, pageBytes) + pageBytes;
        this.consumers = consumers;
        this.memory = requireNonNull(memory, "memory is null");
        references.getFreeFuture().addListener(this::free, directExecutor());
    }

    /// The least headroom that funds a spill write
    static long minSpillWriteBytes(SpillStorage storage, RadixAggregationLayout layout)
    {
        return MIN_SPILL_WRITER_BYTES + spillPageBytes(storage, layout);
    }

    // What a spill write takes besides the buffers of the writer: one page while it fills and one while it is
    // written, and a batch of the rows that go there
    private static long spillPageBytes(SpillStorage storage, RadixAggregationLayout layout)
    {
        long pageBytes = maxPageBytes(layout);
        return 2 * pageBytes + storage.writerSerdeBufferBytes(pageBytes) + bufferBytes(layout);
    }

    /// The sink of a producer pipeline
    ///
    /// @param channels the input channels of the keys and then the states of the aggregations
    EndpointFactory<Sink> sinkFactory(int operatorId, PlanNodeId id, int[] channels, EndpointFactory<Sink> exchange)
    {
        references.retain();
        return new EndpointFactory<>(
                operatorId,
                id,
                RadixAggregationSink.class.getSimpleName(),
                context -> new RadixAggregationSink(context, channels, exchange.create(context)),
                () -> {
                    exchange.close();
                    references.release();
                });
    }

    /// The operator directly above the source of the local exchange. It gives the results of the final aggregation.
    OperatorFactory operatorFactory(int operatorId, PlanNodeId id, OperatorFactory finalAggregation)
    {
        return new OperatorFactory(operatorId, id, RadixAggregationOperator.class.getSimpleName(), context -> new RadixAggregationOperator(context, finalAggregation));
    }

    /// Called once no more operators can be created
    void noMoreOperators()
    {
        references.release();
    }

    // Called once nothing can use this any more
    private void free()
    {
        synchronized (this) {
            scatterers.clear();
            idle.clear();
            finish = null;
        }
        memory.close();
    }

    private boolean tryReserve(long bytes)
    {
        synchronized (memory) {
            return memory.trySetBytes(memory.getBytes() + bytes);
        }
    }

    // Takes the memory even if there is too little, and does not wait for it
    private void reserve(long bytes)
    {
        synchronized (memory) {
            memory.setBytes(memory.getBytes() + bytes);
        }
    }

    private synchronized void addScatterer(Scatterer scatterer)
    {
        scatterers.add(scatterer);
    }

    @Nullable
    private synchronized Scatterer pollIdleScatterer()
    {
        Scatterer scatterer = idle.poll();
        updateUnowned();
        return scatterer;
    }

    // In a fallback, the caller has to spill the rows without a driver next
    private synchronized void releaseScatterer(Scatterer scatterer)
    {
        idle.push(scatterer);
        updateUnowned();
    }

    private synchronized void startFallback()
    {
        fallback = true;
    }

    @GuardedBy("this")
    private void updateUnowned()
    {
        unownedBytes = idle.stream().mapToLong(Scatterer::sizeInBytes).sum();
    }

    /// Rows that one driver spills
    ///
    /// @param bytes all the memory they take
    private record SpilledRows(List<Scatterer> scatterers, long bytes) {}

    // Takes the rows without a driver for the caller to spill, with its own
    private synchronized SpilledRows takeRows(@Nullable Scatterer own)
    {
        List<Scatterer> taken = new ArrayList<>(idle);
        idle.clear();
        if (own != null) {
            taken.add(own);
        }
        scatterers.removeAll(taken);
        updateUnowned();
        long bytes = finishBytes + taken.stream().mapToLong(scatterer -> scatterer.sizeInBytes() + readerBytes).sum();
        finishBytes = 0;
        return new SpilledRows(taken, bytes);
    }

    /// How the consumers group the rows
    ///
    /// @param rows all rows, where a group of a local table is one row
    /// @param single whether one driver merges the local tables, since no driver scattered any rows
    /// @param partitionBits the bits that the rows of a partition share, which is one or more adjacent partitions of the buffered rows
    /// @param tableBytes the memory reserved for each driver to group rows
    /// @param resultBytes the memory reserved for the results of each driver
    private record FinishPlan(long rows, boolean single, int partitionBits, long tableBytes, long resultBytes) {}

    // Plans the finish and reserves what it needs, since the rows cannot spill from then on. Returns false if there is no memory.
    private synchronized boolean reserveFinish()
    {
        long localGroups = idle.stream().mapToLong(scatterer -> scatterer.table.groups()).sum();
        long bufferedRows = idle.stream().mapToLong(scatterer -> scatterer.rows.rowCount()).sum();
        long rows = bufferedRows + localGroups;
        if (rows == 0) {
            return true;
        }
        boolean single = bufferedRows == 0 && localGroups <= MAX_SINGLE_DRIVER_GROUPS;
        int partitionBits = finishPartitionBits(rows);
        long tableGroups = single ? rows : maxPartitionGroups(rows, partitionBits);
        long tableBytes = bufferBytes(layout) + new RadixGroupTable(layout, true).sizeInBytes(RadixGroupTable.capacityFor(tableGroups));
        long resultBytes = RadixResults.maxBufferBytes() + maxPageBytes(layout);
        long bytes = (tableBytes + resultBytes) * (single ? 1 : consumers);
        if (!single) {
            for (Scatterer scatterer : idle) {
                int groups = scatterer.table.groups();
                scatterer.sealBytes = groups == 0 ? 0 : scatterer.rows.maxAppendBytes(groups);
                bytes += scatterer.sealBytes;
            }
        }
        bytes = max(finishBytes, bytes);
        if (!tryReserve(bytes - finishBytes)) {
            return false;
        }
        finishBytes = bytes;
        finishPlan = new FinishPlan(rows, single, partitionBits, tableBytes, resultBytes);
        return true;
    }

    private static int finishPartitionBits(long rows)
    {
        int bits = PARTITION_BITS;
        while (bits > MIN_FINISH_BITS && rows >> bits < MIN_PARTITION_ROWS) {
            bits--;
        }
        return bits;
    }

    // Called once all producers are done. Returns null if there are no rows or other drivers have grouped them. Rows
    // without a plan are those of a producer that closed early, and then this task does not need the groups.
    @Nullable
    private synchronized Finish finish()
    {
        if (finish == null && finishPlan != null) {
            finish = new Finish(
                    finishPlan,
                    scatterers.stream().filter(scatterer -> !scatterer.isEmpty()).collect(toImmutableList()));
        }
        return finish;
    }

    // Called once no driver needs the rows of any scatterer
    private void finished()
    {
        synchronized (this) {
            for (Scatterer scatterer : scatterers) {
                scatterer.table = null;
                scatterer.rows = null;
            }
            scatterers.clear();
            idle.clear();
            // A consumer that comes late finds nothing to do, and the rows are garbage while the task goes on
            finishPlan = null;
            finish = null;
        }
        synchronized (memory) {
            memory.setBytes(0);
        }
    }

    /// The rows and groups of a producer driver, and then of the drivers that take it over
    private final class Scatterer
    {
        private final RadixBatchLoader loader = new RadixBatchLoader(layout);
        private final RadixBatch input = new RadixBatch(layout);
        private final RadixBatch groups = new RadixBatch(layout);
        private final int localCapacity;
        private RadixGroupTable table;
        private RadixRows rows = new RadixRows(layout, PARTITION_BITS, EXPECTED_DRIVER_ROW_BYTES);
        // The memory of all but the rows
        private final long fixedBytes;
        private long rowsBytes;

        // Rows since the local table was last empty
        private long localRows;
        // Rows to scatter before the next try of the local table
        private long scatterRows;
        // Reserved by the last producer to move the local table to the rows
        private long sealBytes;

        private Scatterer()
        {
            int words = layout.tableLayout(true).words();
            localCapacity = min(MAX_LOCAL_CAPACITY, max(4 * RadixBatch.CAPACITY, Integer.highestOneBit(MAX_LOCAL_TABLE_WORDS / words)));
            table = new RadixGroupTable(layout, false);
            table.reset(localCapacity, 0);
            // The table grows by a word for each group when it gets nulls
            fixedBytes = 2 * RadixBatch.sizeInBytes(layout) + table.sizeInBytes() + (long) localCapacity * Long.BYTES;
        }

        // What a spill frees, which leaves out the memory to read the rows back
        private long sizeInBytes()
        {
            return fixedBytes + rowsBytes;
        }

        private boolean isEmpty()
        {
            return table.groups() == 0 && rows.isEmpty();
        }

        private void makeNullable()
        {
            table = new RadixGroupTable(layout, true);
            table.reset(localCapacity, 0);
        }

        private void clearTable()
        {
            table.reset(localCapacity, 0);
            localRows = 0;
        }
    }

    private final class RadixAggregationSink
            implements Sink
    {
        private final ExecutionContext context;
        private final int[] channels;
        // For each channel of the exchange, the input channel
        private final int[] exchangeChannels;
        private final Sink exchange;
        private final OperatorMemory operatorMemory;
        private final ReclaimGroup.Member reclaimer;
        private final SpillRunMetrics spillMetrics = new SpillRunMetrics();
        private final List<SpillRunHandle> runs = new ArrayList<>();
        // What stays reserved to read spilled rows back
        private long reservedReaderBytes;
        @Nullable
        private Scatterer scatterer;
        // What a spill can free of the rows of this driver. The query budget reads this on any thread.
        private volatile long ownedBytes;
        private boolean producing = true;

        private RadixAggregationSink(ExecutionContext context, int[] channels, Sink exchange)
        {
            this.context = requireNonNull(context, "context is null");
            this.channels = channels;
            exchangeChannels = Arrays.stream(stateChannels).map(column -> channels[column]).toArray();
            this.exchange = requireNonNull(exchange, "exchange is null");
            operatorMemory = OperatorMemory.create(context);
            reclaimer = operatorMemory.joinReclaimers(reclaimers);
            registerOwner();
            references.retain();
            producers.incrementAndGet();
        }

        // The driver can wait for its input or for memory while it has rows. Nothing waits
        // while it adds rows to the table or the partitions, or reads them from there.
        private void registerOwner()
        {
            operatorMemory.registerOwner(new SpillableOwner()
            {
                @Override
                public long reclaimableBytes()
                {
                    return ownedBytes + reclaimer.share(unownedBytes);
                }

                @Override
                public long reclaim(long targetBytes)
                {
                    if (reclaimableBytes() == 0) {
                        return 0;
                    }
                    startFallback();
                    return spillRows(true);
                }
            });
        }

        private void noMoreRows()
        {
            if (producing) {
                producing = false;
                producers.decrementAndGet();
            }
        }

        @Override
        public void start(OptionalInt localPartition)
        {
            exchange.start(localPartition);
        }

        @Override
        public boolean emit(Batch batch)
        {
            int positions = batch.positionCount();
            if (positions == 0) {
                return true;
            }
            Batch exchangeInput = batch.project(exchangeChannels);
            // These can wait, and then a reclaim can take the scatterer
            Block[] blocks = batch.blocks(channels);
            Scatterer scatterer = acquireScatterer();
            boolean more = true;
            if (scatterer == null) {
                spillRows(false);
                more = exchange.emit(exchangeInput);
            }
            else {
                buffer(scatterer, blocks, positions);
                ownedBytes = scatterer.sizeInBytes();
                if (fallback) {
                    spillRows(false);
                }
            }
            context.recordOutput(exchangeInput.loadedBytes(), positions);
            return more;
        }

        // A fallback can start at any time here, and then the rest of the batch is buffered too, and spills right after
        private void buffer(Scatterer scatterer, Block[] blocks, int positions)
        {
            int position = 0;
            while (position < positions) {
                int count = min(RadixBatch.CAPACITY, positions - position);
                scatterer.loader.load(blocks, position, count, scatterer.input);
                position += count;
                if (!addToTable(scatterer, scatterer.input)) {
                    write(scatterer, scatterer.input);
                }
            }
        }

        // Returns null in a fallback
        @Nullable
        private Scatterer acquireScatterer()
        {
            if (fallback) {
                return null;
            }
            if (scatterer == null) {
                scatterer = pollIdleScatterer();
            }
            if (scatterer == null) {
                Scatterer added = new Scatterer();
                if (!tryBuffer(added.fixedBytes + readerBytes)) {
                    startFallback();
                    return null;
                }
                addScatterer(added);
                scatterer = added;
            }
            ownedBytes = scatterer.sizeInBytes();
            return scatterer;
        }

        // Returns false if the rows do better without the local table
        private boolean addToTable(Scatterer scatterer, RadixBatch batch)
        {
            if (scatterer.scatterRows > 0) {
                scatterer.scatterRows -= batch.count;
                return false;
            }
            if (batch.hasNulls && !scatterer.table.isNullable()) {
                flushTable(scatterer);
                scatterer.makeNullable();
            }
            if (scatterer.table.needsGrowth(batch.count)) {
                boolean reduces = scatterer.localRows >= (long) scatterer.table.groups() * MIN_LOCAL_ROWS_PER_GROUP;
                flushTable(scatterer);
                if (!reduces) {
                    scatterer.scatterRows = SCATTERED_ROWS;
                    return false;
                }
            }
            scatterer.table.merge(batch);
            scatterer.localRows += batch.count;
            return true;
        }

        private void flushTable(Scatterer scatterer)
        {
            while (scatterer.table.nextGroups(scatterer.groups)) {
                write(scatterer, scatterer.groups);
            }
            scatterer.clearTable();
        }

        private void write(Scatterer scatterer, RadixBatch batch)
        {
            RadixRows rows = scatterer.rows;
            long bytes = rows.prepareAppend(batch);
            if (bytes > 0) {
                if (!tryBuffer(bytes)) {
                    startFallback();
                    rows.useSmallSlabs();
                    bytes = rows.prepareAppend(batch);
                    reserve(bytes);
                }
                scatterer.rowsBytes += bytes;
            }
            rows.append(batch);
        }

        // Reserves memory, or returns false if the query should spill instead
        private boolean tryBuffer(long bytes)
        {
            return context.spillRuntime().hasSpareMemory() && tryReserve(bytes);
        }

        // In a fallback, moves the rows of this driver and those without a driver to a file, which
        // takes no memory of the query. Returns the memory this frees.
        private long spillRows(boolean reclaim)
        {
            if (scatterer == null && unownedBytes == 0) {
                return 0;
            }
            return operatorMemory.spill(() -> {
                SpilledRows rows = takeRows(scatterer);
                scatterer = null;
                ownedBytes = 0;
                if (!rows.scatterers().stream().allMatch(Scatterer::isEmpty)) {
                    long startNanos = System.nanoTime();
                    SpillRunHandle run = writeRun(rows);
                    runs.add(run);
                    spillMetrics.recordSpillSince(startNanos, run);
                    if (reclaim) {
                        spillMetrics.recordReclaim(context.control().reclaimPriority());
                    }
                    context.setLatestMetrics(spillMetrics.getMetrics());
                }
                long kept = runs.isEmpty() ? 0 : readerBytes - reservedReaderBytes;
                reservedReaderBytes += kept;
                reserve(kept - rows.bytes());
                return max(0, rows.bytes() - kept);
            });
        }

        private SpillRunHandle writeRun(SpilledRows spilled)
        {
            // The planner has checked that the headroom can fund the least
            long pageBytes = spillPageBytes(spillStorage, layout);
            try (MaintenanceHeadroom.Ticket ticket = operatorMemory.acquireHeadroom(minSpillWriteBytes(spillStorage, layout), MAX_SPILL_WRITER_BYTES + pageBytes);
                    SpillRunWriter writer = spillStorage.createRun(stateTypes, ticket.bytes() - pageBytes, context)) {
                RadixStatePageBuilder states = new RadixStatePageBuilder(layout, stateChannels);
                Consumer<Page> append = page -> {
                    writer.append(page);
                    context.checkpoint();
                };
                RadixBatch batch = new RadixBatch(layout);
                for (Scatterer spilledScatterer : spilled.scatterers()) {
                    while (spilledScatterer.table.nextGroups(batch)) {
                        states.add(batch, append);
                    }
                    // Rows that were never used have no memory reserved, which a seal would take
                    if (!spilledScatterer.rows.isEmpty()) {
                        spilledScatterer.rows.seal();
                    }
                }
                RadixRows.Reader reader = new RadixRows.Reader(spilled.scatterers().stream().map(taken -> taken.rows).filter(rows -> !rows.isEmpty()).collect(toImmutableList()));
                for (int partition = 0; partition < PARTITIONS; partition++) {
                    reader.open(partition);
                    while (reader.next(batch)) {
                        states.add(batch, append);
                    }
                }
                Page last = states.finish();
                if (last != null) {
                    writer.append(last);
                }
                return writer.seal();
            }
        }

        // Sends the rows of the files of this driver through the exchange
        private void sendSpilledRows()
        {
            boolean more = true;
            // A reclaim can add a file while this waits
            while (more && !runs.isEmpty()) {
                SpillRunHandle run = runs.getFirst();
                long startNanos = System.nanoTime();
                try (SpillRunReader reader = spillStorage.openRun(run, stateTypes, SPILL_BUFFER_BYTES, context)) {
                    for (Page page = reader.nextPage(); page != null && more; page = reader.nextPage()) {
                        more = exchange.emit(Batch.stable(page));
                    }
                }
                spillMetrics.recordRunRead(run);
                spillMetrics.recordUnspillSince(startNanos, run.uncompressedBytes());
                context.setLatestMetrics(spillMetrics.getMetrics());
                deleteRun(run);
            }
            releaseReader();
        }

        private void deleteRun(SpillRunHandle run)
        {
            runs.remove(run);
            spillStorage.deleteRun(run);
        }

        private void releaseReader()
        {
            reserve(-reservedReaderBytes);
            reservedReaderBytes = 0;
        }

        @Override
        public void awaitCapacity(Runnable beforeWait)
        {
            if (fallback && scatterer == null) {
                exchange.awaitCapacity(beforeWait);
            }
        }

        @Override
        public void flush()
        {
            if (fallback) {
                // The next input may take a while
                spillRows(false);
            }
            exchange.flush();
        }

        @Override
        public void finish()
        {
            noMoreRows();
            if (scatterer != null) {
                releaseScatterer(scatterer);
                scatterer = null;
                ownedBytes = 0;
            }
            // Of the last drivers, the one that gets here last sees the rows of all
            if (!fallback && producers.get() == 0 && !reserveFinish()) {
                startFallback();
            }
            if (fallback) {
                spillRows(false);
                sendSpilledRows();
            }
            // From here on, this could not send the rows of a reclaim any more
            reclaimer.close();
            exchange.finish();
        }

        @Override
        public void close()
        {
            // Without a finish, the consumers need no more rows or the task ends
            noMoreRows();
            scatterer = null;
            try (var closer = UncheckedCloser.create()) {
                closer.register(references::release);
                closer.register(exchange);
                closer.register(operatorMemory);
                closer.register(this::releaseReader);
                for (SpillRunHandle run : ImmutableList.copyOf(runs)) {
                    closer.register(() -> deleteRun(run));
                }
            }
        }
    }

    /// The work the consumers share once all rows are in
    private final class Finish
    {
        private final FinishPlan plan;
        private final List<Scatterer> scatterers;

        private final AtomicInteger nextScatterer = new AtomicInteger();
        private final AtomicInteger unsealed;
        private final SettableFuture<Void> sealed = SettableFuture.create();
        // The rest is set before sealed completes
        private List<RadixRows> sources;
        // The partitions with rows, most rows first
        private int[] partitions;
        private long[] partitionRows;
        private final AtomicInteger nextPartition = new AtomicInteger();
        private final AtomicInteger finishedPartitions = new AtomicInteger();

        private Finish(FinishPlan plan, List<Scatterer> scatterers)
        {
            this.plan = plan;
            this.scatterers = scatterers;
            unsealed = new AtomicInteger(scatterers.size());
        }

        private void sealScatterers()
        {
            while (true) {
                int index = nextScatterer.getAndIncrement();
                if (index >= scatterers.size()) {
                    return;
                }
                // Other drivers wait for this, so it waits for nothing
                Scatterer scatterer = scatterers.get(index);
                RadixRows rows = scatterer.rows;
                rows.useSmallSlabs();
                long reservedBytes = scatterer.sealBytes;
                while (scatterer.table.nextGroups(scatterer.groups)) {
                    rows.expect(scatterer.groups);
                }
                while (scatterer.table.nextGroups(scatterer.groups)) {
                    long bytes = rows.prepareAppend(scatterer.groups);
                    reserve(max(0, bytes - reservedBytes));
                    reservedBytes = max(0, reservedBytes - bytes);
                    rows.append(scatterer.groups);
                }
                long unusedBytes = reservedBytes + scatterer.table.sizeInBytes();
                scatterer.table = null;
                reserve(-unusedBytes);
                rows.seal();
                if (unsealed.decrementAndGet() == 0) {
                    orderPartitions();
                    sealed.set(null);
                }
            }
        }

        // A partition with a large share of the rows takes one driver a while, so it goes first
        private void orderPartitions()
        {
            sources = scatterers.stream().map(scatterer -> scatterer.rows).collect(toImmutableList());
            long[] rows = new long[PARTITIONS];
            for (RadixRows source : sources) {
                for (int partition = 0; partition < rows.length; partition++) {
                    rows[partition] += source.rows(partition);
                }
            }
            partitionRows = new long[1 << plan.partitionBits()];
            for (int partition = 0; partition < rows.length; partition++) {
                partitionRows[partition >> (PARTITION_BITS - plan.partitionBits())] += rows[partition];
            }
            partitions = IntStream.range(0, partitionRows.length)
                    .filter(partition -> partitionRows[partition] > 0)
                    .mapToLong(partition -> (-partitionRows[partition] << RadixRows.MAX_PARTITION_BITS) | partition)
                    .sorted()
                    .mapToInt(ordered -> (int) (ordered & (partitionRows.length - 1)))
                    .toArray();
        }

        private void partitionFinished()
        {
            if (finishedPartitions.incrementAndGet() == partitions.length) {
                finished();
            }
        }
    }

    private final class RadixAggregationOperator
            implements Operator
    {
        private final ExecutionContext context;
        private final OperatorFactory finalAggregationFactory;
        private final OperatorMemory operatorMemory;
        private final OperatorMemory.Allocation tableMemory;
        private final OperatorMemory.Allocation resultMemory;
        // Runs only in a fallback
        @Nullable
        private Operator finalAggregation;

        private RadixAggregationOperator(ExecutionContext context, OperatorFactory finalAggregationFactory)
        {
            this.context = requireNonNull(context, "context is null");
            this.finalAggregationFactory = requireNonNull(finalAggregationFactory, "finalAggregationFactory is null");
            operatorMemory = OperatorMemory.create(context);
            tableMemory = operatorMemory.allocateCoarse(RadixGroupTable.class.getSimpleName(), 1 << 20);
            resultMemory = operatorMemory.allocateCoarse(RadixResults.class.getSimpleName(), 1 << 20);
            references.retain();
        }

        @Override
        public long inputDemand(long downstream)
        {
            return Long.MAX_VALUE;
        }

        @Override
        public boolean process(Batch input, OperatorOutput output)
        {
            if (finalAggregation == null) {
                finalAggregation = finalAggregationFactory.createOperator(context);
            }
            return finalAggregation.process(input, output);
        }

        @Override
        public void finish(OperatorOutput output)
        {
            if (fallback) {
                if (finalAggregation != null) {
                    finalAggregation.finish(output);
                }
                return;
            }
            Finish finish = RadixAggregation.this.finish();
            if (finish == null) {
                return;
            }
            if (finish.plan.single()) {
                if (finish.nextScatterer.getAndIncrement() == 0) {
                    recordInput(finish.plan.rows());
                    RadixResults results = new RadixResults(layout, resultMemory, finish.plan.resultBytes());
                    results.emit(mergeTables(finish), output);
                    finished();
                }
            }
            else {
                finish.sealScatterers();
                context.await(finish.sealed, OPERATOR);
                finishPartitions(finish, output);
            }
            tableMemory.release();
            resultMemory.release();
        }

        // The rows do not pass the source of the local exchange, which would record them. So EXPLAIN ANALYZE shows
        // no output for the exchange.
        private void recordInput(long rows)
        {
            context.recordProcessedInput(rows * (layout.keyWords() + layout.stateColumns()) * Long.BYTES, rows);
        }

        private void reserveTable(Finish finish, long bytes)
        {
            tableMemory.reserve(max(0, bytes - finish.plan.tableBytes()));
        }

        private RadixGroupTable mergeTables(Finish finish)
        {
            if (finish.scatterers.size() == 1) {
                return finish.scatterers.getFirst().table;
            }
            RadixGroupTable merged = new RadixGroupTable(layout, finish.scatterers.stream().anyMatch(scatterer -> scatterer.table.isNullable()));
            int capacity = RadixGroupTable.capacityFor(finish.plan.rows());
            reserveTable(finish, bufferBytes(layout) + merged.sizeInBytes(capacity));
            merged.reset(capacity, 0);
            RadixBatch batch = new RadixBatch(layout);
            for (Scatterer scatterer : finish.scatterers) {
                while (scatterer.table.nextGroups(batch)) {
                    merged.merge(batch);
                }
            }
            return merged;
        }

        private void finishPartitions(Finish finish, OperatorOutput output)
        {
            RadixResults results = new RadixResults(layout, resultMemory, finish.plan.resultBytes());
            // The driver that finishes the last partition frees the rows, so only a driver with a partition to do can open them
            RadixPartitionGrouper grouper = null;
            while (true) {
                int index = finish.nextPartition.getAndIncrement();
                if (index >= finish.partitions.length) {
                    return;
                }
                if (grouper == null) {
                    grouper = new RadixPartitionGrouper(layout, finish.sources, PARTITION_BITS, finish.plan.partitionBits(), bytes -> reserveTable(finish, bytes));
                }
                int partition = finish.partitions[index];
                long rows = finish.partitionRows[partition];
                recordInput(rows);
                if (!results.emit(grouper.group(partition, rows), output)) {
                    return;
                }
                finish.partitionFinished();
                context.checkpoint();
            }
        }

        @Override
        public void close()
        {
            try (operatorMemory) {
                if (finalAggregation != null) {
                    finalAggregation.close();
                }
            }
            finally {
                references.release();
            }
        }
    }
}
