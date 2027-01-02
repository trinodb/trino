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
import io.trino.execution.JoinKeySalting.ExtractedKey;
import io.trino.execution.v2.HashJoinSalting.ExtractionRequest;
import io.trino.execution.v2.HashJoinTables.SortedSearch;
import io.trino.execution.v2.HashJoinTables.UnmatchedScan;
import io.trino.execution.v2.SaltedKeyOverlay.MatchScratch;
import io.trino.execution.v2.join.UnchainedJoinTable;
import io.trino.execution.v2.memory.MaintenanceHeadroom;
import io.trino.execution.v2.memory.SpillableOwner;
import io.trino.execution.v2.spill.SpillRunHandle;
import io.trino.execution.v2.spill.SpillRunMetrics;
import io.trino.execution.v2.spill.SpillRunReader;
import io.trino.execution.v2.spill.SpillRunWriter;
import io.trino.operator.join.InternalJoinFilterFunction;
import io.trino.operator.join.JoinStatisticsCounter;
import io.trino.operator.join.JoinType;
import io.trino.plugin.base.util.UncheckedCloser;
import io.trino.spi.Page;
import io.trino.spi.PageBuilder;
import io.trino.spi.block.Block;
import io.trino.spi.block.BlockBuilder;
import io.trino.spi.block.DictionaryBlock;
import io.trino.spi.block.RunLengthEncodedBlock;
import io.trino.spi.block.ValueBlock;
import io.trino.spi.connector.ConnectorSession;
import io.trino.spi.type.Type;
import jakarta.annotation.Nullable;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Objects;
import java.util.function.BooleanSupplier;
import java.util.function.Consumer;
import java.util.function.Predicate;
import java.util.function.Supplier;
import java.util.stream.IntStream;

import static com.google.common.base.Preconditions.checkState;
import static com.google.common.base.Verify.verify;
import static com.google.common.collect.ImmutableList.toImmutableList;
import static io.airlift.slice.SizeOf.sizeOfIntArray;
import static io.airlift.slice.SizeOf.sizeOfLongArray;
import static io.airlift.units.DataSize.Unit.KILOBYTE;
import static io.trino.SystemSessionProperties.isJoinShortCircuitEnabled;
import static io.trino.execution.JoinKeySalting.ExtractionStatus.UNAVAILABLE;
import static io.trino.execution.SplitRunner.BlockedReason.MEMORY;
import static io.trino.execution.SplitRunner.BlockedReason.OPERATOR;
import static io.trino.execution.v2.HashJoin.SPILL_BUFFER_BYTES;
import static io.trino.execution.v2.join.UnchainedJoinTable.NO_ROW;
import static io.trino.operator.join.JoinType.FULL_OUTER;
import static io.trino.operator.join.JoinType.INNER;
import static io.trino.operator.join.JoinType.LOOKUP_OUTER;
import static io.trino.operator.join.JoinType.PROBE_OUTER;
import static io.trino.operator.project.PageProcessor.MAX_BATCH_SIZE;
import static io.trino.operator.project.SelectedPositions.positionsList;
import static io.trino.operator.project.SelectedPositions.positionsRange;
import static java.lang.Math.addExact;
import static java.util.Objects.requireNonNull;

final class HashJoinOperator
        implements Operator
{
    private static final Batch.Column[] EMPTY_COLUMNS = new Batch.Column[0];
    // Upper bound on buffered probe rows, per driver or per shared pool, before flushing one range-indexed run.
    static final long MAX_PROBE_BUFFER_BYTES = DataSize.of(512, KILOBYTE).toBytes();
    // Zero-width rows, of a join that reads no probe column, never fill the buffer by bytes, so
    // rows are capped too, at as many as the narrowest column (a value and a null byte) allows
    static final long MAX_PROBE_BUFFER_POSITIONS = MAX_PROBE_BUFFER_BYTES / 2;

    private final ExecutionContext context;
    private final OperatorMemory memory;
    private final Prober prober;
    private final HashJoin join;
    // A RIGHT or FULL join emits the build rows no probe matched
    private final boolean outerBuild;
    private final int[] probeLoadChannels;
    private final int[] probeOutputChannels;
    private final boolean shortCircuit;
    @Nullable
    private final Spill spill;
    // Present when other tasks can take this join's probe rows
    @Nullable
    private final Salting salting;
    private HashJoinTables lookup;
    private boolean finished;
    private boolean closed;

    /// With a pool, a spilling probe diverts its rows to the join's shared pool and leaves at
    /// the end of its input, and the join's branch replay joins them once every probe has left.
    HashJoinOperator(
            ExecutionContext context,
            HashJoin join,
            JoinType joinType,
            int[] loadedKeyChannels,
            int[] probeJoinChannels,
            int[] probeLoadChannels,
            int[] probeOutputChannels,
            List<Type> probeTypes,
            List<Type> buildOutputTypes,
            @Nullable ProbeSpillPool pool)
    {
        this.context = context;
        memory = OperatorMemory.create(context);
        this.join = join;
        outerBuild = joinType == FULL_OUTER || joinType == LOOKUP_OUTER;
        this.probeLoadChannels = requireNonNull(probeLoadChannels, "probeLoadChannels is null");
        this.probeOutputChannels = probeOutputChannels;
        prober = new Prober(context, memory, join, joinType, loadedKeyChannels, probeLoadChannels, probeOutputChannels, probeTypes, buildOutputTypes);
        shortCircuit = joinType == INNER && isJoinShortCircuitEnabled(context.session());
        if (join.isSpillable()) {
            spill = new Spill(probeJoinChannels, pool);
        }
        else {
            checkState(pool == null, "A probe spill pool requires a spilling join");
            spill = null;
        }
        if (join.salting() == null) {
            salting = null;
        }
        else {
            salting = new Salting(join.salting(), probeJoinChannels);
        }
        if (shortCircuit) {
            join.pruneInputWhenEmpty(context);
        }
    }

    @Override
    public boolean isPassThrough()
    {
        return spill == null || (!join.hasSpilledOrEvicted() && !spill.isSpilling());
    }

    @Override
    public boolean process(Batch input, OperatorOutput output)
    {
        int count = input.positionCount();
        if (count == 0) {
            return true;
        }
        // An empty lookup can stop the scan without reading even a key.
        if (!prepareProbe()) {
            return false;
        }
        if (salting != null) {
            return salting.process(input, output);
        }
        return processUnsalted(input, output);
    }

    private boolean processUnsalted(Batch input, OperatorOutput output)
    {
        if (spill != null && (join.canEvictMidProbe() || spill.isSpilling())) {
            return spill.process(input, output);
        }
        return prober.probe(input, output, lookup, probeLoadChannels, probeOutputChannels, null);
    }

    private boolean prepareProbe()
    {
        if (lookup == null) {
            lookup = join.lookup(context);
            prober.statistics.updateLookupSourcePositions(lookup.rowCount());
            if (spill != null) {
                spill.start(join.spilledPartitions());
            }
            // A spilled or evicted partition lends an empty lookup or drops its table, but still has rows
            if (shortCircuit && lookup.isEmpty() && (spill == null || !join.hasSpilledOrEvicted()) && join.tryPruneInput()) {
                return false;
            }
        }
        return true;
    }

    @Override
    public void finish(OperatorOutput output)
    {
        if (spill != null && !spill.replay(output)) {
            return;
        }
        finished = true;
        if (salting != null) {
            salting.release();
        }
        prober.release();
        memory.verifyReleased();
    }

    @Override
    public void close()
    {
        if (closed) {
            return;
        }
        closed = true;
        prober.reset();
        try {
            try {
                if (lookup != null) {
                    // An outer build probe marked the build rows it matched as it matched them. The
                    // outer source reads them once probeClosed releases the last probe operator.
                    lookup = null;
                }
                else if (shortCircuit && join.isLookupEmpty()) {
                    // Input pruning can skip the first probe and its lookup view.
                    prober.statistics.updateLookupSourcePositions(0);
                }
            }
            finally {
                if (spill != null) {
                    spill.close();
                }
            }
        }
        finally {
            memory.close();
            join.probeClosed(finished);
        }
    }

    // The probe channels a spill run holds: the output channels, then the other load channels
    private static int[] runChannels(int[] outputChannels, int[] loadChannels)
    {
        return IntStream.concat(Arrays.stream(outputChannels), Arrays.stream(loadChannels)).distinct().toArray();
    }

    static List<Type> runTypes(int[] outputChannels, int[] loadChannels, List<Type> probeTypes)
    {
        return Arrays.stream(runChannels(outputChannels, loadChannels)).mapToObj(probeTypes::get).collect(toImmutableList());
    }

    static Batch.Column[] nullColumns(List<Type> types)
    {
        return types.stream().map(Batch.Column::nullRun).toArray(Batch.Column[]::new);
    }

    // Puts null probe columns, appended to a batch of unmatched build rows, before the build columns
    static int[] outerLayout(int probeColumns, int buildColumns)
    {
        return IntStream.concat(IntStream.range(buildColumns, buildColumns + probeColumns), IntStream.range(0, buildColumns)).toArray();
    }

    // Where a run holds each of the channels
    private static int[] runPositions(int[] runChannels, int[] channels)
    {
        List<Integer> run = Arrays.stream(runChannels).boxed().toList();
        return Arrays.stream(channels).map(run::indexOf).toArray();
    }

    static long logicalBytes(Block[] blocks)
    {
        long bytes = 0;
        for (Block block : blocks) {
            bytes = addExact(bytes, block.getSizeInBytes());
        }
        return bytes;
    }

    // Rows per buffered chunk, so that no chunk adds more than the buffer cap
    static int maxChunkRows(long batchLogicalBytes, int count)
    {
        return batchLogicalBytes > MAX_PROBE_BUFFER_BYTES
                ? Math.max(1, (int) Math.min(count, (long) (((double) MAX_PROBE_BUFFER_BYTES * count) / batchLogicalBytes)))
                : count;
    }

    static long estimatedChunkBytes(long batchLogicalBytes, int length, int count)
    {
        return Math.max(1L, (long) Math.min(Long.MAX_VALUE, ((double) batchLogicalBytes * length) / count));
    }

    // Appends rows to a partition's builder and returns the bytes the builder grew by
    static long appendToPartition(PageBuilder[] builders, int partition, List<Type> types, Block[] sourceBlocks, int[] positions, int offset, int length)
    {
        PageBuilder builder = builders[partition];
        long before = builder == null ? 0 : builder.getRetainedSizeInBytes();
        if (builder == null) {
            builder = new PageBuilder(types);
            builders[partition] = builder;
        }
        for (int channel = 0; channel < sourceBlocks.length; channel++) {
            appendBlockPositions(builder.getBlockBuilder(channel), sourceBlocks[channel], positions, offset, length);
        }
        builder.declarePositions(length);
        return builder.getRetainedSizeInBytes() - before;
    }

    private static void appendBlockPositions(BlockBuilder target, Block source, int[] positions, int offset, int length)
    {
        switch (source) {
            case RunLengthEncodedBlock rle -> target.appendRepeated(rle.getValue(), 0, length);
            case DictionaryBlock dictionary -> {
                ValueBlock values = dictionary.getDictionary();
                for (int i = offset; i < offset + length; i++) {
                    target.append(values, dictionary.getId(positions[i]));
                }
            }
            case ValueBlock valueBlock -> target.appendPositions(valueBlock, positions, offset, length);
        }
    }

    // Writes each partition's buffered rows to the run in partition order and records where
    // each starts. Returns the number of partitions with rows.
    static int appendBuffered(SpillRunWriter writer, PageBuilder[] builders, long[] offsets, ExecutionContext context)
    {
        int presentPartitions = 0;
        for (int partition = 0; partition < builders.length; partition++) {
            offsets[partition] = writer.writtenDiskBytes();
            PageBuilder builder = builders[partition];
            if (builder != null && !builder.isEmpty()) {
                writer.append(builder.build());
                builders[partition] = null;
                checkState(writer.writtenDiskBytes() > offsets[partition], "Expected positive serialized bytes for partition %s", partition);
                presentPartitions++;
                context.checkpoint();
            }
        }
        offsets[builders.length] = writer.writtenDiskBytes();
        checkState(presentPartitions > 0, "Expected buffered probe rows");
        return presentPartitions;
    }

    // Streams the diverted rows of the partitions from startPartition on directly from the
    // borrowed input to the run. Returns the number of partitions with rows.
    static int appendDiverted(
            SpillRunWriter writer,
            long[] runOffsets,
            Batch input,
            int[] runChannels,
            int[] grouped,
            int[] offsets,
            int[] groupSizes,
            int startPartition,
            int startOffset,
            int startRemaining,
            int maxChunkRows,
            ExecutionContext context)
    {
        int partitionCount = groupSizes.length;
        int presentPartitions = 0;
        for (int partition = 0; partition < partitionCount; partition++) {
            runOffsets[partition] = writer.writtenDiskBytes();
            if (partition < startPartition) {
                continue;
            }
            int remaining = partition == startPartition ? startRemaining : groupSizes[partition];
            if (remaining == 0) {
                continue;
            }
            int offset = partition == startPartition ? startOffset : offsets[partition];
            while (remaining > 0) {
                int length = Math.min(remaining, maxChunkRows);
                Batch slice = input.select(positionsList(grouped, offset, length));
                writer.append(new Page(length, slice.blocks(runChannels)));
                offset += length;
                remaining -= length;
                context.checkpoint();
            }
            checkState(writer.writtenDiskBytes() > runOffsets[partition], "Expected positive serialized bytes for partition %s", partition);
            presentPartitions++;
        }
        runOffsets[partitionCount] = writer.writtenDiskBytes();
        checkState(presentPartitions > 0, "Expected diverted probe rows");
        return presentPartitions;
    }

    /// The cursor, emit and replay steps a probe and its join's branch replay share: joining
    /// batches against tables, and emitting the joined, padded and unmatched build rows
    static final class Prober
    {
        private final ExecutionContext context;
        private final HashJoin join;
        private final JoinType joinType;
        // Where the load channels hold the probe keys
        private final int[] loadedKeyChannels;
        private final List<Type> buildOutputTypes;
        private final Batch.Column[] nullBuildColumns;
        final JoinStatisticsCounter statistics;
        private final boolean probeOnOuterSide;
        @Nullable
        final SortedSearch sortedSearch;
        final OperatorMemory.Allocation cursorMemory;
        private final OperatorMemory.Allocation outputMemory;
        // A spilling join's runs hold these probe channels. A replay finds the load and output channels there.
        final int[] runChannels;
        final List<Type> runTypes;
        final int[] replayLoadChannels;
        final int[] replayOutputChannels;
        // Unmatched build rows of a FULL join carry null probe columns before the build columns
        private final Batch.Column[] nullProbeColumns;
        private final int[] outerLayout;
        @Nullable
        final OperatorMemory.Allocation scratch;
        @Nullable
        final OperatorMemory.Allocation readBuffer;
        @Nullable
        HashJoinCursor cursor;
        // Other rows of the input are read after this probe, so no emit may end the borrow of the
        // input or narrow its reader
        private boolean inputStillNeeded;

        Prober(ExecutionContext context,
                OperatorMemory memory,
                HashJoin join,
                JoinType joinType,
                int[] loadedKeyChannels,
                int[] probeLoadChannels,
                int[] probeOutputChannels,
                List<Type> probeTypes,
                List<Type> buildOutputTypes)
        {
            this.context = requireNonNull(context, "context is null");
            this.join = requireNonNull(join, "join is null");
            this.joinType = requireNonNull(joinType, "joinType is null");
            this.loadedKeyChannels = requireNonNull(loadedKeyChannels, "loadedKeyChannels is null");
            this.buildOutputTypes = ImmutableList.copyOf(buildOutputTypes);
            cursorMemory = memory.allocate("cursor");
            outputMemory = memory.allocate("output");
            nullBuildColumns = nullColumns(buildOutputTypes);
            statistics = new JoinStatisticsCounter(joinType);
            context.setInfoSupplier(statistics);
            probeOnOuterSide = joinType == PROBE_OUTER || joinType == FULL_OUTER;
            ConnectorSession connectorSession = context.session().toConnectorSession();
            sortedSearch = join.sortedSearch(connectorSession);
            if (!join.isSpillable()) {
                runChannels = new int[0];
                runTypes = ImmutableList.of();
                replayLoadChannels = new int[0];
                replayOutputChannels = new int[0];
                nullProbeColumns = EMPTY_COLUMNS;
                outerLayout = new int[0];
                scratch = null;
                readBuffer = null;
                return;
            }
            runChannels = HashJoinOperator.runChannels(probeOutputChannels, probeLoadChannels);
            runTypes = Arrays.stream(runChannels).mapToObj(probeTypes::get).collect(toImmutableList());
            replayLoadChannels = runPositions(runChannels, probeLoadChannels);
            replayOutputChannels = runPositions(runChannels, probeOutputChannels);
            nullProbeColumns = nullColumns(Arrays.stream(probeOutputChannels).mapToObj(probeTypes::get).collect(toImmutableList()));
            outerLayout = outerLayout(nullProbeColumns.length, buildOutputTypes.size());
            scratch = memory.allocate("spill scratch");
            readBuffer = memory.allocate("spill reader");
        }

        boolean probeEmpty(Batch input, OperatorOutput output, int[] outputChannels)
        {
            checkState(!inputStillNeeded, "Probe rows without a build are the last read of their input");
            int count = input.positionCount();
            statistics.recordCreateProbe();
            for (int i = 0; i < count; i++) {
                statistics.recordProbe(0);
            }
            if (!probeOnOuterSide) {
                return true;
            }
            Batch projected = input.project(outputChannels);
            if (count <= MAX_BATCH_SIZE) {
                return output.emitFinal(appendBuild(projected, nullBuildColumns));
            }
            for (int offset = 0; offset < count; offset += MAX_BATCH_SIZE) {
                context.checkpoint();
                int length = Math.min(MAX_BATCH_SIZE, count - offset);
                boolean last = offset + length == count;
                Batch slice = appendBuild(projected.select(positionsRange(offset, length)), nullBuildColumns);
                if (!(last ? output.emitFinal(slice) : output.emit(slice))) {
                    return false;
                }
            }
            return true;
        }

        void ensureCursorReady()
        {
            if (cursor == null) {
                InternalJoinFilterFunction filter = join.createDriverFilter(context.session().toConnectorSession());
                cursorMemory.reserve(HashJoinCursor.initialBytes(join.partitionCount()));
                cursor = new HashJoinCursor(
                        context.yieldSignal(),
                        buildOutputTypes,
                        joinType,
                        join.outputSingleMatch,
                        loadedKeyChannels,
                        join.partitionCount(),
                        filter,
                        sortedSearch,
                        statistics);
            }
            cursor.ensureBuilderReady();
        }

        Page probeInputPage(Batch input, int[] loadChannels)
        {
            return probeInputPage(input.positionCount(), input.blocks(loadChannels));
        }

        Page probeInputPage(int count, Block[] loadBlocks)
        {
            if (!join.isZeroKey()) {
                return new Page(count, loadBlocks);
            }
            Block[] blocks = Arrays.copyOf(loadBlocks, loadBlocks.length + 1);
            blocks[loadBlocks.length] = HashJoin.zeroKeyBlock(count);
            return new Page(count, blocks);
        }

        boolean probe(
                Batch input,
                OperatorOutput output,
                HashJoinTables tables,
                int[] loadChannels,
                int[] outputChannels,
                @Nullable long[] precomputedHashes)
        {
            return probe(input, output, tables, loadChannels, outputChannels, precomputedHashes, null, null);
        }

        boolean probe(
                Batch input,
                OperatorOutput output,
                HashJoinTables tables,
                int[] loadChannels,
                int[] outputChannels,
                @Nullable long[] precomputedHashes,
                @Nullable Predicate<BooleanSupplier> guard,
                @Nullable Runnable afterStartProbe)
        {
            int count = input.positionCount();
            if (tables.isEmpty()) {
                if (afterStartProbe != null) {
                    afterStartProbe.run();
                }
                return guard != null
                        ? guard.test(() -> probeEmpty(input, output, outputChannels))
                        : probeEmpty(input, output, outputChannels);
            }

            output.awaitCapacity(() -> {});
            ensureCursorReady();

            Page probeInputPage = probeInputPage(input, loadChannels);
            long estimatedProbeRowSize = input.loadedRowSize(outputChannels);
            // Cover the lookup of every probe row before allocating
            cursorMemory.reserve(cursor.retainedBytes() + cursor.probeBytes(count, tables, probeInputPage.getSizeInBytes()));
            cursor.startProbe(probeInputPage, tables, estimatedProbeRowSize, precomputedHashes, null);
            cursorMemory.set(cursor.retainedBytes());
            if (afterStartProbe != null) {
                afterStartProbe.run();
            }
            return drainUnpinnedCursor(input, output, outputChannels, guard);
        }

        private boolean drainUnpinnedCursor(
                Batch input,
                OperatorOutput output,
                int[] outputChannels,
                @Nullable Predicate<BooleanSupplier> guard)
        {
            try {
                do {
                    context.checkpoint();
                    cursor.ensureBuilderReady();
                    output.awaitCapacity(() -> {});
                    if (!handleCursorStep(cursor.advance(), input, output, outputChannels, guard)) {
                        return false;
                    }
                }
                while (!cursor.needsInput());
                return true;
            }
            finally {
                cleanupCursor();
            }
        }

        // A guard wraps each emit of joined rows
        boolean handleCursorStep(
                HashJoinCursor.Step step,
                Batch input,
                OperatorOutput output,
                int[] outputChannels,
                @Nullable Predicate<BooleanSupplier> guard)
        {
            switch (step) {
                case DONE_EMPTY -> cursorMemory.set(cursor.retainedBytes());
                case YIELDED -> cursorMemory.setAndWait(cursor.retainedBytes());
                case OUTPUT_READY -> {
                    return guard != null
                            ? guard.test(() -> emitCurrent(input, output, outputChannels))
                            : emitCurrent(input, output, outputChannels);
                }
            }
            return true;
        }

        void cleanupCursor()
        {
            outputMemory.set(0);
            if (!cursor.needsInput()) {
                // A stop, checkpoint or exception interrupted this batch while the cursor
                // still held borrowed key/filter blocks. Drop them before input unwinds.
                cursor.reset();
                cursorMemory.set(cursor.retainedBytes());
            }
        }

        private boolean emitCurrent(Batch input, OperatorOutput output, int[] outputChannels)
        {
            boolean last = cursor.isFinished();
            boolean lastRead = last && !inputStillNeeded;
            boolean repeatBuild = cursor.isRepeatBuildRow();
            int outputCount = cursor.outputPositionCount();
            boolean sequential = cursor.isSequentialProbeIndices();
            int firstPosition = cursor.firstPosition();
            int distinctCount = cursor.distinctProbePositions();
            boolean narrowRepeated = lastRead && !repeatBuild && distinctCount < outputCount;

            long probeArrayBytes;
            if (repeatBuild || sequential) {
                probeArrayBytes = 0;
            }
            else if (narrowRepeated) {
                probeArrayBytes = sizeOfIntArray(distinctCount) + sizeOfIntArray(outputCount);
            }
            else {
                probeArrayBytes = sizeOfIntArray(outputCount);
            }

            if (probeArrayBytes > 0) {
                outputMemory.setAndWait(probeArrayBytes);
            }
            try {
                int[] positions = null;
                int[] distinct = null;
                int[] remapped = null;
                if (!repeatBuild && !sequential) {
                    if (narrowRepeated) {
                        distinct = new int[distinctCount];
                        remapped = new int[outputCount];
                        cursor.copyDistinctAndRemapped(distinct, remapped);
                    }
                    else {
                        positions = new int[outputCount];
                        cursor.copyPositions(positions);
                    }
                }

                Batch.Column[] buildColumns = buildOutputTypes.isEmpty() ? EMPTY_COLUMNS : new Batch.Column[buildOutputTypes.size()];
                long buildBytes = cursor.extractBuildColumns(nullBuildColumns, buildColumns);
                // Clear probe and borrowed key/filter references on last before any narrow,
                // and defer PageBuilder.reset() until the next write so builder arrays do not
                // overlap live output blocks.
                cursor.markOutputExtracted(last);

                // The built blocks are charged only as output, while they are emitted
                outputMemory.set(probeArrayBytes + buildBytes);
                cursorMemory.set(cursor.retainedBytes());
                context.waitForMemory();

                Batch projected = input.project(outputChannels);
                if (repeatBuild) {
                    Batch joined = appendBuild(projected, buildColumns);
                    return lastRead ? output.emitFinal(joined) : output.emit(joined);
                }
                if (sequential) {
                    Batch selected = projected.select(positionsRange(firstPosition, outputCount));
                    Batch joined = appendBuild(selected, buildColumns);
                    return lastRead ? output.emitFinal(joined) : output.emit(joined);
                }
                if (narrowRepeated) {
                    // Reader selections must be strictly increasing, so narrow once per matched
                    // probe row before expanding duplicates.
                    Batch selected = projected.select(positionsList(distinct, 0, distinctCount)).acquire(true);
                    try {
                        Batch expanded = selected.select(positionsList(remapped, 0, outputCount));
                        return output.emitFinal(appendBuild(expanded, buildColumns));
                    }
                    finally {
                        selected.release();
                    }
                }
                Batch joined = appendBuild(projected.select(positionsList(positions, 0, outputCount)), buildColumns);
                return lastRead ? output.emitFinal(joined) : output.emit(joined);
            }
            finally {
                outputMemory.set(0);
            }
        }

        private static Batch appendBuild(Batch input, Batch.Column[] buildColumns)
        {
            if (buildColumns.length == 0) {
                return input;
            }
            return input.project(input.channelCount(), null, buildColumns);
        }

        // Resumes a probe row that was mid-chain when its partition left memory
        boolean replaySavedRow(SavedRow saved, HashJoinTables view, OperatorOutput output)
        {
            ensureCursorReady();
            Batch batch = Batch.stable(saved.probePage());
            try {
                Page probeInputPage = probeInputPage(batch, replayLoadChannels);
                long estimatedProbeRowSize = batch.loadedRowSize(replayOutputChannels);
                cursorMemory.reserve(cursor.retainedBytes() + cursor.savedRowBytes(probeInputPage.getSizeInBytes()));
                cursor.startSavedRow(probeInputPage, view, saved.nextBuildRow(), saved.produced(), saved.joinSourcePositions(), estimatedProbeRowSize);
                cursorMemory.set(cursor.retainedBytes());
                return drainUnpinnedCursor(batch, output, replayOutputChannels, null);
            }
            finally {
                batch.release();
            }
        }

        // Joins every run's rows of the partition, and deletes each run once its last partition is joined
        boolean replayRuns(List<ProbeRun> runs, int partition, HashJoinTables view, OperatorOutput output, SpillRunMetrics metrics)
        {
            try {
                for (ProbeRun run : runs) {
                    long length = run.length(partition);
                    if (length == 0) {
                        continue;
                    }
                    if (!replayRunRange(run.handle(), run.offset(partition), length, view, output, metrics)) {
                        return false;
                    }
                    if (run.partitionReplayed()) {
                        join.deleteRun(run.handle());
                    }
                }
                return true;
            }
            finally {
                runs.removeIf(ProbeRun::isReplayed);
            }
        }

        private boolean replayRunRange(SpillRunHandle run, long offset, long length, HashJoinTables view, OperatorOutput output, SpillRunMetrics metrics)
        {
            long startNanos = System.nanoTime();
            long uncompressedBytes = 0;
            readBuffer.reserve(join.spillReaderBytes());
            SpillRunReader reader;
            try {
                reader = join.spillStorage().openRunRange(run, runTypes, offset, length, SPILL_BUFFER_BYTES, context);
            }
            catch (Throwable failure) {
                readBuffer.release();
                throw failure;
            }
            try {
                for (Page page = reader.nextPage(); page != null; page = reader.nextPage()) {
                    uncompressedBytes += page.getSizeInBytes();
                    // The page stays charged while its rows are joined
                    readBuffer.setAndWait(addExact(join.spillReaderBytes(), page.getRetainedSizeInBytes()));
                    Batch batch = Batch.stable(page);
                    try {
                        if (!probe(batch, output, view, replayLoadChannels, replayOutputChannels, null)) {
                            return false;
                        }
                    }
                    finally {
                        batch.release();
                    }
                }
            }
            finally {
                try {
                    reader.close();
                }
                finally {
                    metrics.recordDiskBytesRead(reader.readDiskBytes());
                    if (uncompressedBytes > 0) {
                        metrics.recordUnspillSince(startNanos, uncompressedBytes);
                    }
                    readBuffer.release();
                }
            }
            return true;
        }

        // Emits the build rows of the tables no probe matched, with null probe columns
        boolean emitUnmatched(HashJoinTables tables, OperatorOutput output)
        {
            // The batch of unmatched build rows the scan gathers at a time
            scratch.reserve(UnmatchedScan.retainedBytes());
            try {
                UnmatchedScan scan = tables.unmatchedScan();
                PageBuilder pageBuilder = new PageBuilder(buildOutputTypes);
                boolean exhausted = false;
                while (!exhausted) {
                    context.checkpoint();
                    output.awaitCapacity(() -> {});
                    exhausted = !scan.appendTo(pageBuilder);
                    if (pageBuilder.isEmpty()) {
                        return true;
                    }
                    Page buildPage = pageBuilder.build();
                    pageBuilder.reset();
                    outputMemory.setAndWait(buildPage.getRetainedSizeInBytes());
                    Batch batch = Batch.stable(buildPage);
                    if (nullProbeColumns.length > 0) {
                        batch = batch.project(buildOutputTypes.size(), outerLayout, nullProbeColumns);
                    }
                    try {
                        if (!output.emitFinal(batch)) {
                            return false;
                        }
                    }
                    finally {
                        batch.release();
                        outputMemory.set(0);
                    }
                }
                return true;
            }
            finally {
                scratch.release();
            }
        }

        void release()
        {
            cursor = null;
            cursorMemory.release();
            outputMemory.release();
        }

        void reset()
        {
            cursor = null;
        }
    }

    /// Joins the probe rows of the keys other tasks gave to this one, and gives keys to other tasks
    private final class Salting
    {
        private final HashJoinSalting shared;
        private final int[] keyChannels;
        private final OperatorMemory.Allocation splitMemory;
        @Nullable
        private MatchScratch matchScratch;

        private Salting(HashJoinSalting shared, int[] keyChannels)
        {
            this.shared = requireNonNull(shared, "shared is null");
            this.keyChannels = requireNonNull(keyChannels, "keyChannels is null");
            splitMemory = memory.allocate("salted keys");
        }

        public boolean process(Batch input, OperatorOutput output)
        {
            ExtractionRequest request = shared.pollExtraction();
            if (request != null) {
                extract(request);
            }
            SaltedKeyOverlay overlay = shared.overlay();
            if (overlay == null) {
                return processUnsalted(input, output);
            }
            return process(overlay, input, output);
        }

        private void extract(ExtractionRequest request)
        {
            ExtractedKey result = ExtractedKey.withoutRows(UNAVAILABLE);
            try {
                result = shared.extract(request, this::runPinned, context::checkpoint);
            }
            finally {
                request.result().set(result);
            }
        }

        private boolean runPinned(int partition, Consumer<UnchainedJoinTable> step)
        {
            if (spill != null) {
                return spill.runPinned(partition, step);
            }
            // Without spill, a partition stays in memory while a probe is open
            UnchainedJoinTable table = join.tryPinPartition(partition);
            checkState(table != null, "Partition %s is not in memory", partition);
            try {
                step.accept(table);
            }
            finally {
                join.unpinPartition(partition);
            }
            return true;
        }

        // Every row joins either the overlay or the join's own build, never both. The overlay goes
        // first, while the input is only lent, and each part is joined to its end before the next.
        private boolean process(SaltedKeyOverlay overlay, Batch input, OperatorOutput output)
        {
            int count = input.positionCount();
            Block[] keys = input.blocks(keyChannels);
            // A run of one key keeps its encoding, which joins faster than single rows
            boolean singleKey = isRunLengthEncoded(keys);
            int matchCount = count;
            if (singleKey) {
                keys = Arrays.stream(keys).map(key -> ((RunLengthEncodedBlock) key).getValue()).toArray(Block[]::new);
                matchCount = 1;
            }
            long scratchBytes = MatchScratch.retainedSizeInBytes();
            if (matchScratch == null) {
                splitMemory.reserve(scratchBytes);
                matchScratch = new MatchScratch();
            }
            splitMemory.reserve(addExact(scratchBytes, sizeOfLongArray(matchCount) + sizeOfIntArray(overlay.keyCount()) + sizeOfIntArray(matchCount)));
            try {
                long[] matches = new long[matchCount];
                overlay.match(keys, matchCount, matches, matchScratch);
                if (singleKey) {
                    if (matches[0] == NO_ROW) {
                        return processUnsalted(input, output);
                    }
                    return probe(input, output, overlay, SaltedKeyOverlay.key(matches[0]), false);
                }

                int[] keyRows = new int[overlay.keyCount()];
                int unsalted = count;
                for (long match : matches) {
                    if (match != NO_ROW) {
                        keyRows[SaltedKeyOverlay.key(match)]++;
                        unsalted--;
                    }
                }
                if (unsalted == count) {
                    return processUnsalted(input, output);
                }
                int unread = count;
                for (int key = 0; key < keyRows.length; key++) {
                    if (keyRows[key] == 0) {
                        continue;
                    }
                    Batch salted = keyRows[key] == count ? input : input.select(positionsList(saltedPositions(matches, key, keyRows[key]), 0, keyRows[key]));
                    unread -= keyRows[key];
                    if (!probe(salted, output, overlay, key, unread > 0)) {
                        return false;
                    }
                }
                if (unsalted == 0) {
                    return true;
                }
                return processUnsalted(input.select(positionsList(unsaltedPositions(matches, unsalted), 0, unsalted)), output);
            }
            finally {
                splitMemory.set(scratchBytes);
            }
        }

        private static int[] unsaltedPositions(long[] matches, int count)
        {
            int[] positions = new int[count];
            int index = 0;
            for (int position = 0; position < matches.length; position++) {
                if (matches[position] == NO_ROW) {
                    positions[index] = position;
                    index++;
                }
            }
            return positions;
        }

        private static int[] saltedPositions(long[] matches, int key, int count)
        {
            int[] positions = new int[count];
            int index = 0;
            for (int position = 0; position < matches.length; position++) {
                if (matches[position] != NO_ROW && SaltedKeyOverlay.key(matches[position]) == key) {
                    positions[index] = position;
                    index++;
                }
            }
            return positions;
        }

        // With inputStillNeeded, the caller reads other rows of the input afterward
        private boolean probe(Batch rows, OperatorOutput output, SaltedKeyOverlay overlay, int key, boolean inputStillNeeded)
        {
            HashJoinTables tables = join.tables(new UnchainedJoinTable[] {overlay.table(key)}, false, 0);
            Predicate<BooleanSupplier> guard = spill == null ? null : spill.guardedEmit;
            prober.inputStillNeeded = inputStillNeeded;
            try {
                return prober.probe(rows, output, tables, probeLoadChannels, probeOutputChannels, null, guard, null);
            }
            finally {
                prober.inputStillNeeded = false;
            }
        }

        public void release()
        {
            matchScratch = null;
            splitMemory.release();
        }
    }

    private static boolean isRunLengthEncoded(Block[] blocks)
    {
        for (Block block : blocks) {
            if (!(block instanceof RunLengthEncodedBlock)) {
                return false;
            }
        }
        return true;
    }

    // The probe rows of spilled build partitions, written to this probe's runs and joined
    // against each partition at the end of input. With a pool, the rows go to the join's
    // shared pool instead, and the join's branch replay joins them.
    private final class Spill
    {
        private static final int NULL_KEY_GROUP = -1;
        private static final int DIVERTED_GROUP = -2;

        private final int[] keyChannels;
        @Nullable
        private final ProbeSpillPool pool;
        private final OperatorMemory.Allocation spillBuffer;
        private final OperatorMemory.Allocation savedRowsMemory;
        // Per-partition detached probe rows buffered until flushed into one range-indexed run
        private final PageBuilder[] partitionBuilders;
        private final boolean[] hasRows;
        // At most one mid-chain saved row per partition (a partition leaves RESIDENT at most once)
        private final SavedRow[] savedRows;
        private final UnchainedJoinTable[] stepTables;
        @Nullable
        private HashJoinTables stepView;
        private final List<ProbeRun> probeRuns = new ArrayList<>();
        private final SpillRunMetrics metrics = new SpillRunMetrics();
        private final Predicate<BooleanSupplier> guardedEmit = this::emitWhileGuarded;
        private List<SpilledPartition> partitions = ImmutableList.of();
        private boolean[] spilled;
        // Sizes the buffer. Zero-width rows take no bytes, so only the positions say whether it holds rows.
        private long bufferedBytes;
        private long bufferedPositions;
        private long savedBytes;
        private volatile long reclaimable;
        private boolean bufferBusy;
        private volatile boolean emitting;
        private int activePinCount;
        private volatile boolean finishing;
        @Nullable
        private final ReclaimGroup.Member poolReclaimer;
        @Nullable
        private ReclaimGroup.Member evictionReclaimer;
        private boolean published;
        private boolean participant;
        private boolean leftPool;
        @Nullable
        private ListenableFuture<Void> pendingSaveGrant;
        // Partitions this probe has released
        private int replayed;

        private Spill(int[] keyChannels, @Nullable ProbeSpillPool pool)
        {
            this.keyChannels = requireNonNull(keyChannels, "keyChannels is null");
            this.pool = pool;
            spillBuffer = memory.allocate("spill buffer");
            savedRowsMemory = memory.allocate("saved rows");
            int partitionCount = join.partitionCount();
            partitionBuilders = new PageBuilder[partitionCount];
            hasRows = new boolean[partitionCount];
            savedRows = new SavedRow[partitionCount];
            stepTables = new UnchainedJoinTable[partitionCount];
            // Register mid-probe eviction before lookup() triggers lendWhenAsked(), so lent
            // partitions are immediately evictable once the build handoff closes.
            registerEvictionOwner();
            poolReclaimer = pool == null ? null : memory.joinReclaimers(pool.reclaimers());
            if (pool != null) {
                // The pool holds rows of every probe, so the query budget can flush it through any
                // probe, even one that still waits for the lookup
                memory.registerOwner(new SpillableOwner()
                {
                    @Override
                    public long reclaimableBytes()
                    {
                        return emitting || finishing ? 0 : poolReclaimer.share(pool.reclaimableBytes());
                    }

                    @Override
                    public long reclaim(long targetBytes)
                    {
                        return emitting || finishing ? 0 : pool.flush(context, memory, metrics, true);
                    }
                });
                pool.enterProbe();
            }
        }

        public void start(List<SpilledPartition> partitions)
        {
            this.partitions = partitions;
            stepView = join.pinnedView(stepTables);
            spilled = new boolean[partitionBuilders.length];
            for (SpilledPartition partition : partitions) {
                spilled[partition.partition()] = true;
            }
            if (pool != null) {
                return;
            }
            if (join.canEvictMidProbe() || !partitions.isEmpty()) {
                // Let the query budget flush buffered diverted rows between batches
                memory.registerOwner(new SpillableOwner()
                {
                    @Override
                    public long reclaimableBytes()
                    {
                        return reclaimable;
                    }

                    @Override
                    public long reclaim(long targetBytes)
                    {
                        if (bufferBusy || emitting || finishing || bufferedPositions == 0) {
                            return 0;
                        }
                        return flushBuffer(true);
                    }
                });
            }
        }

        // Join-level reclaim for lent INNER/LEFT build partitions
        private void registerEvictionOwner()
        {
            if (!join.canEvictMidProbe()) {
                return;
            }
            ReclaimGroup.Member reclaimer = memory.joinReclaimers(join.evictionReclaimers);
            evictionReclaimer = reclaimer;
            memory.registerOwner(new SpillableOwner()
            {
                @Override
                public long reclaimableBytes()
                {
                    return finishing ? 0 : reclaimer.share(join.reclaimableResidentBytes());
                }

                @Override
                public long reclaim(long targetBytes)
                {
                    if (finishing) {
                        return 0;
                    }
                    verify(activePinCount == 0, "Reclaim cannot run while probe holds compute-step pins");
                    return join.reclaimPartitions(targetBytes, context, memory, metrics);
                }
            });
        }

        // From here on, this probe's peers report the memory they share
        private void stopReclaiming()
        {
            finishing = true;
            if (evictionReclaimer != null) {
                evictionReclaimer.close();
            }
            if (poolReclaimer != null) {
                poolReclaimer.close();
            }
        }

        public boolean isSpilling()
        {
            return !partitions.isEmpty();
        }

        public boolean process(Batch input, OperatorOutput output)
        {
            if (join.canEvictMidProbe()) {
                return processEvictable(input, output);
            }
            int count = input.positionCount();
            // Partition ids, rows grouped by partition, and the hashes behind the ids
            long hashBytes = join.isHashRouted() ? sizeOfLongArray(count) : 0;
            prober.scratch.reserve(2L * sizeOfIntArray(count) + hashBytes);
            try {
                long[] hashes = join.isHashRouted() ? new long[count] : null;
                Batch resident = setAside(input, hashes);
                if (resident == null) {
                    return true;
                }
                // Routing groups and scatter scratch are dead once setAside returns; only
                // hashes (until startProbe consumes them) and selected positions stay live.
                long selectedBytes = resident == input ? 0 : sizeOfIntArray(resident.positionCount());
                prober.scratch.set(addExact(selectedBytes, hashBytes));
                long[] probeHashes = hashes;
                hashes = null;
                return prober.probe(
                        resident,
                        output,
                        lookup,
                        probeLoadChannels,
                        probeOutputChannels,
                        probeHashes,
                        guardedEmit,
                        () -> prober.scratch.set(selectedBytes));
            }
            finally {
                prober.scratch.release();
            }
        }

        private boolean emitWhileGuarded(BooleanSupplier emit)
        {
            emitting = true;
            reclaimable = 0;
            try {
                return emit.getAsBoolean();
            }
            finally {
                emitting = false;
                reclaimable = !finishing ? spillBuffer.bytes() : 0;
            }
        }

        // Compute-step pinning for INNER/LEFT joins: pins cover only startProbe/advance (pure CPU)
        // and never span any wait (checkpoint, memory reserve, output emit, or spill buffer flush).
        private boolean processEvictable(Batch input, OperatorOutput output)
        {
            if (lookup.isEmpty() && !join.hasSpilledOrEvicted()) {
                return emitWhileGuarded(() -> prober.probeEmpty(input, output, probeOutputChannels));
            }

            if (!join.hasSpilledOrEvicted()) {
                output.awaitCapacity(() -> {});
            }
            int count = input.positionCount();
            int partitionCount = partitionBuilders.length;
            // Load key and probe blocks before pinning so any lazy load waits unpinned
            Block[] keys = input.blocks(keyChannels);
            Block[] loadBlocks = input.blocks(probeLoadChannels);
            long estimatedProbeRowSize = input.loadedRowSize(probeOutputChannels);

            long hashBytes = join.isHashRouted() ? sizeOfLongArray(count) : 0;
            prober.scratch.reserve(2L * sizeOfIntArray(count) + hashBytes);
            try {
                long[] hashes = join.isHashRouted() ? new long[count] : null;
                int[] groups = partitionGroups(keys, count, hashes);

                boolean[] touched = new boolean[partitionCount];
                boolean[] nonResident = new boolean[partitionCount];
                int[] pinnedPartitions = new int[partitionCount];
                Batch residentInput;
                int[] selectedPositions;
                int residentCount;
                HashJoinCursor.Step step;

                while (true) {
                    // Snapshot residency once per attempt so count and scatter see the same partitions
                    for (int partition = 0; partition < partitionCount; partition++) {
                        nonResident[partition] = !join.isPartitionResident(partition);
                    }
                    divertByPartition(input, null, groups, count, partitionCount, nonResident);

                    Arrays.fill(touched, false);
                    residentCount = 0;
                    int nonNullResidentCount = 0;
                    for (int position = 0; position < count; position++) {
                        int group = groups[position];
                        if (group == DIVERTED_GROUP) {
                            continue;
                        }
                        residentCount++;
                        if (group >= 0) {
                            touched[group] = true;
                            nonNullResidentCount++;
                        }
                    }
                    if (residentCount == 0) {
                        return true;
                    }
                    if (residentCount == count) {
                        selectedPositions = null;
                        residentInput = input;
                    }
                    else {
                        selectedPositions = undivertedPositions(groups, count, residentCount);
                        residentInput = input.select(positionsList(selectedPositions, 0, residentCount));
                    }
                    if (nonNullResidentCount == 0) {
                        // Only NULL-key rows remain; no build table needed
                        hashes = null;
                        groups = null;
                        prober.scratch.set(selectedPositions == null ? 0 : sizeOfIntArray(residentCount));
                        Batch nullOnly = residentInput;
                        return emitWhileGuarded(() -> prober.probeEmpty(nullOnly, output, probeOutputChannels));
                    }

                    if (join.hasSpilledOrEvicted()) {
                        output.awaitCapacity(() -> {});
                    }
                    prober.ensureCursorReady();
                    HashJoinCursor cursor = prober.cursor;
                    Page residentProbePage = residentCount == count
                            ? prober.probeInputPage(count, loadBlocks)
                            : prober.probeInputPage(residentInput, probeLoadChannels);
                    // Reserve lookup before pinning
                    prober.cursorMemory.reserve(
                            cursor.retainedBytes()
                                    + cursor.probeBytes(residentCount, stepView, residentProbePage.getSizeInBytes()));

                    long[] stepHashes = hashes;
                    int[] probePositions = selectedPositions;
                    step = runPinnedStep(touched, pinnedPartitions, () -> {
                        cursor.startProbe(residentProbePage, stepView, estimatedProbeRowSize, stepHashes, probePositions);
                        return cursor.advance();
                    });
                    if (step != null) {
                        break;
                    }
                }

                // Routing groups and precomputed hashes are dead once startProbe has run;
                // only selectedPositions (if residentInput sliced input) stays live until return.
                hashes = null;
                groups = null;
                prober.scratch.set(selectedPositions == null ? 0 : sizeOfIntArray(residentCount));

                return continueEvictableBatch(residentInput, output, step, touched, nonResident, pinnedPartitions);
            }
            finally {
                prober.scratch.release();
            }
        }

        private boolean continueEvictableBatch(
                Batch residentInput,
                OperatorOutput output,
                HashJoinCursor.Step step,
                boolean[] touched,
                boolean[] evicted,
                int[] pinnedPartitions)
        {
            int partitionCount = partitionBuilders.length;
            HashJoinCursor cursor = prober.cursor;
            int[] divertPositions = null;
            int[] divertPartitions = null;
            try {
                while (true) {
                    if (!prober.handleCursorStep(step, residentInput, output, probeOutputChannels, guardedEmit)) {
                        return false;
                    }
                    if (cursor.needsInput()) {
                        return true;
                    }

                    context.checkpoint();
                    cursor.ensureBuilderReady();
                    output.awaitCapacity(() -> {});

                    while (true) {
                        // TODO: Skip this scan while no partition has been evicted since the last one, which a high
                        // fan-out batch repeats for every output page. The previous touched set stays a superset.
                        boolean hasRemaining = cursor.collectRemainingPartitions(touched);
                        boolean anyEvicted = false;
                        if (hasRemaining) {
                            Arrays.fill(evicted, false);
                            for (int p = 0; p < partitionCount; p++) {
                                if (touched[p] && !join.isPartitionResident(p)) {
                                    evicted[p] = true;
                                    anyEvicted = true;
                                }
                            }
                        }
                        if (anyEvicted) {
                            if (divertPositions == null) {
                                int maxRows = residentInput.positionCount();
                                prober.scratch.reserve(addExact(prober.scratch.bytes(), 2L * sizeOfIntArray(maxRows)));
                                divertPositions = new int[maxRows];
                                divertPartitions = new int[maxRows];
                            }
                            long savedBefore = savedBytes;
                            pendingSaveGrant = null;
                            int divertCount = cursor.evictPartitions(
                                    evicted,
                                    (part, pos, nextRow, produced, matches) -> saveMidChainRow(part, residentInput, pos, nextRow, produced, matches),
                                    divertPositions,
                                    divertPartitions);
                            if (pendingSaveGrant != null) {
                                ListenableFuture<Void> grant = pendingSaveGrant;
                                pendingSaveGrant = null;
                                if (!grant.isDone()) {
                                    context.await(grant, MEMORY);
                                }
                            }
                            else if (savedBytes > savedBefore) {
                                context.waitForMemory();
                            }
                            if (divertCount > 0) {
                                long retainedScratch = prober.scratch.bytes();
                                prober.scratch.reserve(addExact(retainedScratch, sizeOfIntArray(divertCount)));
                                try {
                                    divertByPartition(residentInput, divertPositions, divertPartitions, divertCount, partitionCount, null);
                                }
                                finally {
                                    prober.scratch.set(retainedScratch);
                                }
                            }
                            HashJoinCursor.Step done = cursor.finishIfDoneAfterEviction();
                            if (done != null) {
                                step = done;
                                break;
                            }
                            continue;
                        }
                        if (!hasRemaining) {
                            // Only NO_ROW / closing entries remain; no build table needed
                            step = cursor.advance();
                            prober.cursorMemory.set(cursor.retainedBytes());
                            break;
                        }
                        step = runPinnedStep(touched, pinnedPartitions, cursor::advance);
                        if (step != null) {
                            break;
                        }
                    }
                }
            }
            finally {
                prober.cleanupCursor();
            }
        }

        @Nullable
        private HashJoinCursor.Step runPinnedStep(boolean[] touched, int[] pinnedPartitions, Supplier<HashJoinCursor.Step> action)
        {
            int pinnedCount = tryPinTouched(touched, pinnedPartitions);
            if (pinnedCount < 0) {
                return null;
            }
            boolean unwinding = true;
            HashJoinCursor.Step step;
            try {
                step = action.get();
                unwinding = false;
            }
            finally {
                unpinStep(pinnedPartitions, pinnedCount, unwinding);
            }
            prober.cursorMemory.set(prober.cursor.retainedBytes());
            return step;
        }

        // Runs a step on one partition's table. False if the partition is not in memory.
        boolean runPinned(int partition, Consumer<UnchainedJoinTable> step)
        {
            boolean[] touched = new boolean[stepTables.length];
            touched[partition] = true;
            int[] pinnedPartitions = new int[1];
            int pinnedCount = tryPinTouched(touched, pinnedPartitions);
            if (pinnedCount < 0) {
                return false;
            }
            boolean unwinding = true;
            try {
                step.accept(stepTables[partition]);
                unwinding = false;
            }
            finally {
                unpinStep(pinnedPartitions, pinnedCount, unwinding);
            }
            return true;
        }

        private int tryPinTouched(boolean[] touched, int[] pinnedPartitions)
        {
            int pinnedCount = 0;
            for (int partition = 0; partition < touched.length; partition++) {
                if (!touched[partition]) {
                    continue;
                }
                UnchainedJoinTable table = join.tryPinPartition(partition);
                if (table == null) {
                    unpinStep(pinnedPartitions, pinnedCount, false);
                    return -1;
                }
                stepTables[partition] = table;
                pinnedPartitions[pinnedCount++] = partition;
                activePinCount++;
            }
            return pinnedCount;
        }

        private void unpinStep(int[] pinnedPartitions, int pinnedCount, boolean unwinding)
        {
            // Release every pin first so Phase 2 (headroom/IO) never waits with another partition pinned
            int evictCount = 0;
            for (int i = 0; i < pinnedCount; i++) {
                int partition = pinnedPartitions[i];
                stepTables[partition] = null;
                activePinCount--;
                if (join.unpinPartition(partition)) {
                    pinnedPartitions[evictCount++] = partition;
                }
            }
            if (evictCount == 0) {
                return;
            }
            if (unwinding) {
                for (int i = 0; i < evictCount; i++) {
                    join.closeEvictionMark(pinnedPartitions[i]);
                }
                return;
            }
            int completed = 0;
            try {
                while (completed < evictCount) {
                    join.finishEviction(pinnedPartitions[completed], context, memory, metrics);
                    completed++;
                }
            }
            finally {
                for (int i = completed; i < evictCount; i++) {
                    join.closeEvictionMark(pinnedPartitions[i]);
                }
            }
        }

        // Groups positions into partition order via prefix sums and buffers them into the probe spill
        // buffer. When positions is null, indices [0, count) are scanned; when partitionMask is
        // non-null, only masked partitions are diverted and their entries in groups are marked DIVERTED_GROUP.
        private int divertByPartition(
                Batch input,
                @Nullable int[] positions,
                int[] groups,
                int count,
                int partitionCount,
                @Nullable boolean[] partitionMask)
        {
            int[] groupSizes = new int[partitionCount];
            int total = 0;
            for (int i = 0; i < count; i++) {
                int group = groups[i];
                if (group >= 0 && (partitionMask == null || partitionMask[group])) {
                    groupSizes[group]++;
                    total++;
                }
            }
            if (total == 0) {
                return 0;
            }
            int[] offsets = new int[partitionCount];
            for (int partition = 1; partition < partitionCount; partition++) {
                offsets[partition] = offsets[partition - 1] + groupSizes[partition - 1];
            }
            // Positions stay increasing within each partition
            int[] grouped = new int[total];
            int[] next = offsets.clone();
            for (int i = 0; i < count; i++) {
                int group = groups[i];
                if (group >= 0 && (partitionMask == null || partitionMask[group])) {
                    grouped[next[group]++] = positions == null ? i : positions[i];
                    if (partitionMask != null) {
                        groups[i] = DIVERTED_GROUP;
                    }
                }
            }
            if (pool != null) {
                pool.divert(context, memory, metrics, input, prober.runChannels, grouped, offsets, groupSizes);
            }
            else {
                bufferDiverted(input, grouped, offsets, groupSizes, partitionCount);
            }
            return total;
        }

        private static int[] undivertedPositions(int[] groups, int count, int remainingCount)
        {
            int[] remaining = new int[remainingCount];
            int index = 0;
            for (int position = 0; position < count; position++) {
                if (groups[position] != DIVERTED_GROUP) {
                    remaining[index++] = position;
                }
            }
            return remaining;
        }

        private void saveMidChainRow(int partition, Batch input, int probePosition, long nextBuildRow, boolean produced, int joinSourcePositions)
        {
            checkState(pool != null || savedRows[partition] == null, "Partition %s already has a saved mid-chain row", partition);
            Block[] sourceBlocks = input.blocks(prober.runChannels);
            PageBuilder builder = new PageBuilder(1, prober.runTypes);
            int[] single = {probePosition};
            for (int channel = 0; channel < sourceBlocks.length; channel++) {
                appendBlockPositions(builder.getBlockBuilder(channel), sourceBlocks[channel], single, 0, 1);
            }
            builder.declarePosition();
            Page rowPage = builder.build();
            SavedRow row = new SavedRow(rowPage, nextBuildRow, produced, joinSourcePositions);
            if (pool != null) {
                // Rows of other probes may be mid-chain on the same partition
                pendingSaveGrant = pool.save(partition, row);
                return;
            }
            savedBytes = addExact(savedBytes, row.bytes());
            savedRowsMemory.set(savedBytes);
            savedRows[partition] = row;
        }

        private int[] partitionGroups(Block[] keys, int count, @Nullable long[] hashes)
        {
            int[] groups = new int[count];
            join.routeKeys(keys, count, hashes, groups, NULL_KEY_GROUP);
            return groups;
        }

        // Buffer the rows of spilled partitions for range-indexed flush, and return
        // the others, or null if none remain. A row with a null key never matches, so it
        // stays, and an outer join pads it now. When hashes is non-null, compacts the
        // surviving rows' hashes in place so probe() does not hash again.
        @Nullable
        private Batch setAside(Batch input, @Nullable long[] hashes)
        {
            int count = input.positionCount();
            int[] groups = partitionGroups(input.blocks(keyChannels), count, hashes);
            int diverted = divertByPartition(input, null, groups, count, spilled.length, spilled);
            int remainingCount = count - diverted;
            if (remainingCount == 0) {
                return null;
            }
            if (remainingCount == count) {
                return input;
            }
            int[] remaining = undivertedPositions(groups, count, remainingCount);
            if (hashes != null) {
                for (int i = 0; i < remainingCount; i++) {
                    hashes[i] = hashes[remaining[i]];
                }
            }
            return input.select(positionsList(remaining, 0, remainingCount));
        }

        private void bufferDiverted(Batch input, int[] grouped, int[] offsets, int[] groupSizes, int partitionCount)
        {
            int count = input.positionCount();
            Block[] sourceBlocks = input.blocks(prober.runChannels);
            long batchLogicalBytes = logicalBytes(sourceBlocks);
            int maxChunkRows = maxChunkRows(batchLogicalBytes, count);

            bufferBusy = true;
            reclaimable = 0;
            try {
                for (int partition = 0; partition < partitionCount; partition++) {
                    int remaining = groupSizes[partition];
                    if (remaining == 0) {
                        continue;
                    }
                    int offset = offsets[partition];
                    while (remaining > 0) {
                        int length = Math.min(remaining, maxChunkRows);
                        long estimatedAdded = estimatedChunkBytes(batchLogicalBytes, length, count);
                        if (estimatedAdded > MAX_PROBE_BUFFER_BYTES) {
                            flushBuffer(false);
                            flushRemainingDirectly(input, grouped, offsets, groupSizes, partition, offset, remaining, partitionCount, maxChunkRows);
                            return;
                        }
                        if (bufferedPositions > 0 && estimatedAdded > MAX_PROBE_BUFFER_BYTES - bufferedBytes) {
                            flushBuffer(false);
                        }
                        long projected = addExact(bufferedBytes, estimatedAdded);
                        if (!spillBuffer.tryReserve(projected)) {
                            if (bufferedPositions == 0) {
                                flushRemainingDirectly(input, grouped, offsets, groupSizes, partition, offset, remaining, partitionCount, maxChunkRows);
                                return;
                            }
                            flushBuffer(false);
                            if (!spillBuffer.tryReserve(estimatedAdded)) {
                                flushRemainingDirectly(input, grouped, offsets, groupSizes, partition, offset, remaining, partitionCount, maxChunkRows);
                                return;
                            }
                        }
                        bufferedBytes = addExact(bufferedBytes, appendToPartition(partitionBuilders, partition, prober.runTypes, sourceBlocks, grouped, offset, length));
                        bufferedPositions += length;
                        if (bufferedBytes >= MAX_PROBE_BUFFER_BYTES || bufferedPositions >= MAX_PROBE_BUFFER_POSITIONS || (bufferedBytes > spillBuffer.bytes() && !spillBuffer.tryReserve(bufferedBytes))) {
                            flushBuffer(false);
                        }
                        else if (bufferedBytes < spillBuffer.bytes()) {
                            spillBuffer.set(bufferedBytes);
                        }
                        offset += length;
                        remaining -= length;
                    }
                }
            }
            finally {
                bufferBusy = false;
                reclaimable = !finishing ? spillBuffer.bytes() : 0;
            }
        }

        // Write every buffered partition into one range-indexed run under one
        // maintenance headroom ticket, never while output is pending.
        private long flushBuffer(boolean reclaim)
        {
            if (bufferedPositions == 0) {
                return 0;
            }
            checkState(!emitting, "Cannot flush probe spill buffer while output is pending");
            boolean wasBusy = bufferBusy;
            bufferBusy = true;
            reclaimable = 0;
            try {
                return memory.spill(() -> {
                    long startNanos = System.nanoTime();
                    long chargedBefore = spillBuffer.bytes();
                    long[] offsets = new long[partitionBuilders.length + 1];
                    int presentPartitions;
                    SpillRunHandle run;
                    try (MaintenanceHeadroom.Ticket ticket = join.acquireSpillWriteHeadroom(memory);
                            SpillRunWriter writer = join.spillStorage().createRun(prober.runTypes, join.spillWriterBufferBytes(ticket), context)) {
                        presentPartitions = appendBuffered(writer, partitionBuilders, offsets, context);
                        run = writer.seal();
                        join.registerRun(run);
                        // Drop buffered pages before releasing the ticket that funded writing them
                        clearBuffer();
                        spillBuffer.release();
                    }
                    recordProbeRun(run, offsets, presentPartitions, startNanos, reclaim);
                    return chargedBefore;
                });
            }
            finally {
                bufferBusy = wasBusy;
                reclaimable = (!bufferBusy && !emitting && !finishing) ? spillBuffer.bytes() : 0;
            }
        }

        // When even an empty buffer cannot reserve memory (or a single chunk exceeds the cap),
        // stream the remaining diverted partitions directly from the borrowed input into one
        // range-indexed run under one headroom ticket without growing query memory.
        private void flushRemainingDirectly(
                Batch input,
                int[] grouped,
                int[] offsets,
                int[] groupSizes,
                int startPartition,
                int startOffset,
                int startRemaining,
                int partitionCount,
                int maxChunkRows)
        {
            checkState(!emitting, "Cannot flush probe spill buffer while output is pending");
            checkState(bufferedPositions == 0, "Buffered probe rows must be flushed before direct write");
            memory.spill(() -> {
                long startNanos = System.nanoTime();
                long[] runOffsets = new long[partitionCount + 1];
                int presentPartitions;
                SpillRunHandle run;
                try (MaintenanceHeadroom.Ticket ticket = join.acquireSpillWriteHeadroom(memory);
                        SpillRunWriter writer = join.spillStorage().createRun(prober.runTypes, join.spillWriterBufferBytes(ticket), context)) {
                    presentPartitions = appendDiverted(writer, runOffsets, input, prober.runChannels, grouped, offsets, groupSizes, startPartition, startOffset, startRemaining, maxChunkRows, context);
                    run = writer.seal();
                    join.registerRun(run);
                }
                recordProbeRun(run, runOffsets, presentPartitions, startNanos, false);
            });
        }

        private void recordProbeRun(SpillRunHandle run, long[] offsets, int presentPartitions, long startNanos, boolean reclaim)
        {
            ProbeRun probeRun = new ProbeRun(run, offsets, presentPartitions);
            probeRuns.add(probeRun);
            probeRun.markPartitions(hasRows);
            metrics.recordSpillSince(startNanos, run);
            if (reclaim) {
                metrics.recordReclaim(context.control().reclaimPriority());
            }
            context.setLatestMetrics(metrics.getMetrics());
        }

        private void clearBuffer()
        {
            Arrays.fill(partitionBuilders, null);
            bufferedBytes = 0;
            bufferedPositions = 0;
        }

        /// Publish this probe's runs, wait for every probe to publish, then join
        /// the rows set aside for each spilled or evicted partition. False if output stopped.
        /// With a pool, leave at once: the join's branch replay joins the pool's rows.
        public boolean replay(OperatorOutput output)
        {
            if (pool != null) {
                lookup = null;
                stopReclaiming();
                leftPool = true;
                // The last probe to leave flushes rows no live driver could otherwise flush
                pool.leaveProbe(context, memory, metrics);
                context.setLatestMetrics(metrics.getMetrics());
                published = true;
                join.probePublished(false, true);
                return true;
            }
            if (lookup == null && outerBuild) {
                // Without input, an outer build probe still emits the unmatched build rows of the partitions it completes
                prepareProbe();
            }
            // Nothing reads the resident partitions after live input, so the join frees them before replay
            lookup = null;
            boolean hasDiverted = bufferedPositions > 0 || !probeRuns.isEmpty() || Arrays.stream(savedRows).anyMatch(Objects::nonNull);
            stopReclaiming();
            reclaimable = 0;
            if (!(outerBuild ? isSpilling() : hasDiverted)) {
                spillBuffer.release();
                savedRowsMemory.release();
                context.setLatestMetrics(metrics.getMetrics());
                join.probePublished(false, true);
                published = true;
                return true;
            }
            flushBuffer(false);
            spillBuffer.release();
            context.setLatestMetrics(metrics.getMetrics());
            join.probePublished(true, true);
            published = true;
            participant = true;
            context.await(join.replayReady(), OPERATOR);
            partitions = join.spilledPartitions();
            while (replayed < partitions.size()) {
                boolean stopped = !replay(partitions.get(replayed), output);
                context.setLatestMetrics(metrics.getMetrics());
                if (stopped) {
                    return false;
                }
            }
            savedRowsMemory.release();
            return true;
        }

        private boolean replay(SpilledPartition partition, OperatorOutput output)
        {
            int partitionId = partition.partition();
            SavedRow saved = savedRows[partitionId];
            if (!hasRows[partitionId] && saved == null && !outerBuild) {
                // No row of this probe needs the partition, and only a RIGHT or FULL join emits its build rows
                replayed++;
                if (join.releaseReplay(partition)) {
                    partition.complete();
                }
                return true;
            }
            // Only the probe that loads the partition counts reading its build runs
            HashJoinTables view = partition.acquire(context, prober.readBuffer, metrics);
            if (saved != null) {
                savedRows[partitionId] = null;
                boolean ok;
                try {
                    ok = prober.replaySavedRow(saved, view, output);
                }
                finally {
                    savedBytes -= saved.bytes();
                    savedRowsMemory.set(savedBytes);
                }
                if (!ok) {
                    return false;
                }
            }
            if (hasRows[partitionId] && !prober.replayRuns(probeRuns, partitionId, view, output, metrics)) {
                return false;
            }
            replayed++;
            if (join.releaseReplay(partition)) {
                try {
                    // Unknown once a probe left without joining its rows, and nothing reads them then
                    if (outerBuild && partition.allJoined()) {
                        return prober.emitUnmatched(partition.unmatchedBuildRows(), output);
                    }
                }
                finally {
                    partition.complete();
                }
            }
            return true;
        }

        // Drop buffered rows, saved rows, delete remaining probe runs, then leave the replay.
        public void close()
        {
            stopReclaiming();
            clearBuffer();
            Arrays.fill(savedRows, null);
            savedBytes = 0;
            savedRowsMemory.release();
            reclaimable = 0;
            try (UncheckedCloser closer = UncheckedCloser.create()) {
                for (ProbeRun run : probeRuns) {
                    closer.register(() -> join.deleteRun(run.handle()));
                }
                probeRuns.clear();
            }
            finally {
                if (pool != null && !leftPool) {
                    leftPool = true;
                    pool.leaveProbeOnClose();
                }
                if (!published) {
                    published = true;
                    join.probePublished(false, false);
                }
                else if (participant) {
                    join.leaveReplay(replayed);
                }
            }
        }
    }

    // A probe row whose partition left memory while the row was mid-chain, and where its chain resumes
    record SavedRow(Page probePage, long nextBuildRow, boolean produced, int joinSourcePositions)
    {
        long bytes()
        {
            return probePage.getRetainedSizeInBytes();
        }
    }

    // A sealed run of diverted probe rows, partition after partition, and where each partition starts
    static final class ProbeRun
    {
        private final SpillRunHandle handle;
        private final long[] offsets;
        private int remainingPartitions;

        ProbeRun(SpillRunHandle handle, long[] offsets, int remainingPartitions)
        {
            this.handle = requireNonNull(handle, "handle is null");
            this.offsets = requireNonNull(offsets, "offsets is null");
            this.remainingPartitions = remainingPartitions;
        }

        SpillRunHandle handle()
        {
            return handle;
        }

        private long offset(int partition)
        {
            return offsets[partition];
        }

        private long length(int partition)
        {
            return offsets[partition + 1] - offsets[partition];
        }

        // Marks the partitions this run holds rows of
        void markPartitions(boolean[] hasRows)
        {
            for (int partition = 0; partition < offsets.length - 1; partition++) {
                if (length(partition) > 0) {
                    hasRows[partition] = true;
                }
            }
        }

        private boolean partitionReplayed()
        {
            checkState(remainingPartitions > 0, "No remaining partitions in probe run");
            remainingPartitions--;
            return isReplayed();
        }

        private boolean isReplayed()
        {
            return remainingPartitions == 0;
        }
    }
}
