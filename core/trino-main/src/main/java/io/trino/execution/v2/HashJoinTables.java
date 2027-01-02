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

import com.google.common.annotations.VisibleForTesting;
import io.trino.execution.v2.HashJoin.ProbeBound;
import io.trino.execution.v2.HashJoin.SortedSearchSpec;
import io.trino.execution.v2.join.ColumnarGather;
import io.trino.execution.v2.join.JoinKeyHasher;
import io.trino.execution.v2.join.JoinRowFormat;
import io.trino.execution.v2.join.JoinRowFormat.GatherScratch;
import io.trino.execution.v2.join.ProbeScratch;
import io.trino.execution.v2.join.UnchainedJoinTable;
import io.trino.operator.exchange.LocalPartitionGenerator;
import io.trino.operator.project.PageProjection;
import io.trino.spi.Page;
import io.trino.spi.PageBuilder;
import io.trino.spi.block.Block;
import io.trino.spi.block.BlockBuilder;
import io.trino.spi.block.RunLengthEncodedBlock;
import io.trino.spi.connector.ConnectorSession;
import io.trino.spi.connector.SourcePage;
import io.trino.spi.type.FixedWidthType;
import io.trino.spi.type.Type;
import jakarta.annotation.Nullable;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.function.Supplier;

import static com.google.common.base.Preconditions.checkArgument;
import static io.airlift.slice.SizeOf.instanceSize;
import static io.airlift.slice.SizeOf.sizeOfByteArray;
import static io.airlift.slice.SizeOf.sizeOfIntArray;
import static io.airlift.slice.SizeOf.sizeOfLongArray;
import static io.trino.execution.v2.HashJoin.ROW_BITS;
import static io.trino.execution.v2.HashJoin.blockBuilders;
import static io.trino.execution.v2.join.UnchainedJoinTable.NO_POINTER;
import static io.trino.execution.v2.join.UnchainedJoinTable.NO_ROW;
import static io.trino.operator.project.PageProcessor.MAX_BATCH_SIZE;
import static io.trino.operator.project.SelectedPositions.positionsList;
import static io.trino.operator.project.SelectedPositions.positionsRange;
import static io.trino.spi.block.PageBuilderStatus.DEFAULT_MAX_PAGE_SIZE_IN_BYTES;
import static java.lang.Math.addExact;
import static java.lang.Math.max;
import static java.lang.Math.min;
import static java.util.Objects.requireNonNull;

/// The probe side's view of the lent partition tables. A probe row reads only the
/// table of the partition its keys route to, and each match is a build row id tagged
/// with that partition, so a cursor walks and gathers it without routing it again. A view holds
/// nothing of its own: the join releases the tables once every probe is done.
final class HashJoinTables
{
    // By partition, null where this view has no table
    private final UnchainedJoinTable[] tables;
    @Nullable
    private final PartitionRouter router;
    private final boolean partitioned;
    private final int onlyPartition;
    private final long rowCount;
    @Nullable
    private final JoinRowFormat sharedPackedFormat;

    HashJoinTables(UnchainedJoinTable[] tables, @Nullable PartitionRouter router, boolean partitioned, int onlyPartition)
    {
        this(tables, router, partitioned, onlyPartition, sumRowCount(tables), sharedPackedFormat(tables));
    }

    HashJoinTables(
            UnchainedJoinTable[] tables,
            @Nullable PartitionRouter router,
            boolean partitioned,
            int onlyPartition,
            long rowCount,
            @Nullable JoinRowFormat sharedPackedFormat)
    {
        this.tables = tables;
        this.router = router;
        this.partitioned = partitioned;
        this.onlyPartition = onlyPartition;
        this.rowCount = rowCount;
        this.sharedPackedFormat = sharedPackedFormat;
    }

    boolean isPartitioned()
    {
        return partitioned;
    }

    boolean usesStockRouter()
    {
        return partitioned && router != null && router.usesStockRouter();
    }

    boolean usesSharedGather()
    {
        return sharedPackedFormat != null;
    }

    boolean capturesPackedPointers()
    {
        return sharedPackedFormat != null && sharedPackedFormat.canGatherFromCapturedPointer();
    }

    @Nullable
    static JoinRowFormat sharedPackedFormat(UnchainedJoinTable[] tables)
    {
        JoinRowFormat shared = null;
        for (UnchainedJoinTable table : tables) {
            if (table == null || table.rowCount() == 0) {
                continue;
            }
            JoinRowFormat format = table.format();
            if (!format.packed() || (shared != null && !shared.sameRecordLayout(format))) {
                return null;
            }
            shared = format;
        }
        return shared;
    }

    private static long sumRowCount(UnchainedJoinTable[] tables)
    {
        long rowCount = 0;
        for (UnchainedJoinTable table : tables) {
            if (table != null) {
                rowCount += table.rowCount();
            }
        }
        return rowCount;
    }

    /// Build rows, NULL-key rows included, as the stock lookup counts its positions
    long rowCount()
    {
        return rowCount;
    }

    boolean isEmpty()
    {
        return rowCount == 0;
    }

    void lookup(Block[] keyBlocks, int positionCount, long[] result, LookupScratch scratch)
    {
        lookup(keyBlocks, positionCount, null, null, result, null, scratch);
    }

    void lookup(Block[] keyBlocks, int positionCount, long[] result, @Nullable int[] packedPointers, LookupScratch scratch)
    {
        lookup(keyBlocks, positionCount, null, null, result, packedPointers, scratch);
    }

    /// Writes into {@code result[position]} the tagged first build row whose key equals the
    /// key of each of the first {@code positionCount} positions, or {@link UnchainedJoinTable#NO_ROW}
    /// for a NULL key or no match. When {@code precomputedHashes} is non-null, reuses those hashes
    /// (indexed through {@code selectedPositions} when non-null) without hashing again. When
    /// {@code packedPointers} is non-null, captures each matched row's 4-byte packed variable-width
    /// pointer into {@code packedPointers[position]} while the build record cache line is hot.
    void lookup(
            Block[] keyBlocks,
            int positionCount,
            @Nullable long[] precomputedHashes,
            @Nullable int[] selectedPositions,
            long[] result,
            @Nullable int[] packedPointers,
            LookupScratch scratch)
    {
        Arrays.fill(result, 0, positionCount, NO_ROW);
        if (packedPointers != null) {
            Arrays.fill(packedPointers, 0, positionCount, NO_POINTER);
        }
        boolean anyNonNull = false;
        for (UnchainedJoinTable table : tables) {
            if (table != null && table.nonNullRowCount() > 0) {
                anyNonNull = true;
                break;
            }
        }
        if (!anyNonNull || positionCount == 0) {
            return;
        }
        int tileLimit = min(positionCount, LookupScratch.TILE_SIZE);
        scratch.ensureCapacity(tileLimit, partitioned);
        long[] positionHashes = scratch.positionHashes;
        int[] grouped = scratch.grouped;
        long[] hashes = scratch.hashes;
        boolean mayHaveNull = !partitioned && JoinRowFormat.mayHaveNull(keyBlocks);
        for (int base = 0; base < positionCount; base += LookupScratch.TILE_SIZE) {
            int tileCount = min(LookupScratch.TILE_SIZE, positionCount - base);
            if (precomputedHashes != null) {
                if (selectedPositions == null) {
                    System.arraycopy(precomputedHashes, base, positionHashes, 0, tileCount);
                }
                else {
                    for (int i = 0; i < tileCount; i++) {
                        positionHashes[i] = precomputedHashes[selectedPositions[base + i]];
                    }
                }
            }
            else {
                router.hashKeys(keyBlocks, base, tileCount, positionHashes);
            }
            if (!partitioned) {
                if (!mayHaveNull) {
                    for (int i = 0; i < tileCount; i++) {
                        grouped[i] = base + i;
                    }
                    probe(onlyPartition, keyBlocks, grouped, positionHashes, 0, tileCount, result, packedPointers, scratch.probe);
                }
                else {
                    int live = 0;
                    for (int i = 0; i < tileCount; i++) {
                        int position = base + i;
                        if (!JoinRowFormat.anyNull(keyBlocks, position)) {
                            grouped[live] = position;
                            hashes[live] = positionHashes[i];
                            live++;
                        }
                    }
                    probe(onlyPartition, keyBlocks, grouped, hashes, 0, live, result, packedPointers, scratch.probe);
                }
                continue;
            }
            int[] partitions = scratch.partitions;
            if (router.isHashRouted()) {
                router.routeFromHashes(keyBlocks, base, tileCount, positionHashes, partitions, -1);
            }
            else {
                router.route(keyBlocks, base, tileCount, null, partitions, -1);
            }
            int[] starts = scratch.starts;
            Arrays.fill(starts, 0);
            for (int i = 0; i < tileCount; i++) {
                int partition = partitions[i];
                if (partition >= 0) {
                    starts[partition + 1]++;
                }
            }
            for (int partition = 0; partition < tables.length; partition++) {
                starts[partition + 1] += starts[partition];
            }
            int[] next = scratch.next;
            System.arraycopy(starts, 0, next, 0, tables.length);
            for (int i = 0; i < tileCount; i++) {
                int partition = partitions[i];
                if (partition >= 0) {
                    int index = next[partition]++;
                    grouped[index] = base + i;
                    hashes[index] = positionHashes[i];
                }
            }
            for (int partition = 0; partition < tables.length; partition++) {
                probe(partition, keyBlocks, grouped, hashes, starts[partition], starts[partition + 1] - starts[partition], result, packedPointers, scratch.probe);
            }
        }
    }

    private void probe(
            int partition,
            Block[] keyBlocks,
            int[] positions,
            long[] hashes,
            int start,
            int count,
            long[] result,
            @Nullable int[] packedPointers,
            ProbeScratch scratch)
    {
        UnchainedJoinTable table = tables[partition];
        if (count == 0 || table == null) {
            return;
        }
        // A BIGINT key is read from its block
        table.probeBatch(keyBlocks, positions, hashes, null, start, count, (long) partition << ROW_BITS, result, packedPointers, scratch);
    }

    /// The next build row with the same key as {@code row}, or {@link UnchainedJoinTable#NO_ROW}
    long next(long row)
    {
        return table(row).next(row);
    }

    int sortedGroupEnd(long row)
    {
        return table(row).sortedGroupEnd((int) row);
    }

    int lowerBound(long row, int fromRow, int endRow, Block probeBlock, int probePosition, boolean inclusive)
    {
        return table(row).lowerBound(fromRow, endRow, probeBlock, probePosition, inclusive);
    }

    boolean matchesLowerBound(long row, Block probeBlock, int probePosition, boolean inclusive)
    {
        return table(row).matchesLowerBound((int) row, probeBlock, probePosition, inclusive);
    }

    boolean matchesUpperBound(long row, Block probeBlock, int probePosition, boolean inclusive)
    {
        return table(row).matchesUpperBound((int) row, probeBlock, probePosition, inclusive);
    }

    /// Appends the output channels of {@code rows[offset..offset + count)}, using one tiled
    /// pass across partitions when every table shares a packed record layout, or falling back
    /// to per-partition runs otherwise. A {@link UnchainedJoinTable#NO_ROW} entry appends nulls.
    void appendOutput(long[] rows, int offset, int count, BlockBuilder[] builders, GatherScratch scratch)
    {
        appendOutput(rows, null, offset, count, builders, scratch);
    }

    /// Like {@link #appendOutput(long[], int, int, BlockBuilder[], GatherScratch)}, consuming
    /// optional captured 4-byte packed pointers for overflow-only output.
    void appendOutput(long[] rows, @Nullable int[] pointers, int offset, int count, BlockBuilder[] builders, GatherScratch scratch)
    {
        if (sharedPackedFormat != null) {
            sharedPackedFormat.appendOutput(tables, ROW_BITS, rows, pointers, offset, count, builders, scratch);
            return;
        }
        int end = offset + count;
        for (int start = offset; start < end; ) {
            int runEnd = partitionRunEnd(rows, start, end);
            if (rows[start] == NO_ROW) {
                for (int row = start; row < runEnd; row++) {
                    for (BlockBuilder builder : builders) {
                        builder.appendNull();
                    }
                }
            }
            else {
                table(rows[start]).appendOutput(rows, start, runEnd - start, builders, scratch);
            }
            start = runEnd;
        }
    }

    void markMatched(long row)
    {
        table(row).markMatched(row);
    }

    /// Whether {@link ColumnarGather} can copy the output columns of these tables
    private boolean gathersByColumn()
    {
        return sharedPackedFormat != null && ColumnarGather.supports(sharedPackedFormat);
    }

    /// The caller reserves {@link #unmatchedScanBytes()} first
    UnmatchedScan unmatchedScan(List<Type> outputTypes)
    {
        return new UnmatchedScan(this, outputTypes);
    }

    /// The row ids and gather buffers an {@link #unmatchedScan} holds
    long unmatchedScanBytes()
    {
        long gatherBytes = gathersByColumn()
                ? ColumnarGather.retainedBytes(tables) + ColumnarGather.Scratch.retainedBytes(MAX_BATCH_SIZE)
                : GatherScratch.retainedSizeInBytes();
        return sizeOfLongArray(MAX_BATCH_SIZE) + gatherBytes;
    }

    UnchainedJoinTable table(long row)
    {
        return tables[(int) (row >>> ROW_BITS)];
    }

    // NO_ROW entries form runs of their own
    private static int partitionRunEnd(long[] rows, int start, int end)
    {
        long partition = rows[start] >>> ROW_BITS;
        int runEnd = start + 1;
        while (runEnd < end && rows[runEnd] >>> ROW_BITS == partition) {
            runEnd++;
        }
        return runEnd;
    }

    /// Routes join keys to one of {@code partitionCount} partitions, either by the top
    /// {@code routeBits} bits of the table's key hash (staged joins) or by the stock
    /// {@link LocalPartitionGenerator} (aligned builds behind a stock exchange).
    static final class PartitionRouter
    {
        private final JoinKeyHasher keyHasher;
        @Nullable
        private final Supplier<LocalPartitionGenerator> stockRouterFactory;
        @Nullable
        private volatile LocalPartitionGenerator stockRouter;
        private final int routeBits;
        private final int partitionShift;

        private PartitionRouter(
                JoinKeyHasher keyHasher,
                @Nullable Supplier<LocalPartitionGenerator> stockRouterFactory,
                @Nullable LocalPartitionGenerator stockRouter,
                int routeBits)
        {
            this.keyHasher = requireNonNull(keyHasher, "keyHasher is null");
            this.stockRouterFactory = stockRouterFactory;
            this.stockRouter = stockRouter;
            this.routeBits = routeBits;
            this.partitionShift = routeBits == 0 ? 0 : 64 - routeBits;
        }

        static PartitionRouter stock(JoinKeyHasher keyHasher, int partitionCount, @Nullable Supplier<LocalPartitionGenerator> stockRouterFactory)
        {
            return new PartitionRouter(keyHasher, partitionCount > 1 ? stockRouterFactory : null, null, 0);
        }

        static PartitionRouter hashRouted(JoinKeyHasher keyHasher, int partitionCount)
        {
            checkArgument(partitionCount > 1 && Integer.bitCount(partitionCount) == 1, "Invalid hash-routed partition count: %s", partitionCount);
            return new PartitionRouter(keyHasher, null, null, Integer.numberOfTrailingZeros(partitionCount));
        }

        @VisibleForTesting
        static PartitionRouter forTest(JoinKeyHasher keyHasher, @Nullable LocalPartitionGenerator stockRouter)
        {
            return new PartitionRouter(keyHasher, null, stockRouter, 0);
        }

        boolean isHashRouted()
        {
            return routeBits > 0;
        }

        boolean usesStockRouter()
        {
            return stockRouterFactory != null || stockRouter != null;
        }

        int routeBits()
        {
            return routeBits;
        }

        void hashKeys(Block[] keyBlocks, int offset, int count, long[] hashes)
        {
            keyHasher.hashKeys(keyBlocks, offset, count, hashes);
        }

        @Nullable
        private LocalPartitionGenerator stockRouter()
        {
            LocalPartitionGenerator generator = stockRouter;
            if (generator == null && stockRouterFactory != null) {
                synchronized (this) {
                    generator = stockRouter;
                    if (generator == null) {
                        generator = stockRouterFactory.get();
                        stockRouter = generator;
                    }
                }
            }
            return generator;
        }

        void route(Block[] keyBlocks, int count, @Nullable long[] hashes, int[] partitions, int nullPartition)
        {
            route(keyBlocks, 0, count, hashes, partitions, nullPartition);
        }

        void route(Block[] keyBlocks, int offset, int count, @Nullable long[] hashes, int[] partitions, int nullPartition)
        {
            if (routeBits > 0) {
                requireNonNull(hashes, "hashes is null");
                keyHasher.hashKeys(keyBlocks, offset, count, hashes);
                routeFromHashes(keyBlocks, offset, count, hashes, partitions, nullPartition);
                return;
            }
            LocalPartitionGenerator generator = stockRouter();
            if (generator != null) {
                int pagePositions = keyBlocks.length == 0 ? offset + count : keyBlocks[0].getPositionCount();
                generator.getPartitions(new Page(pagePositions, keyBlocks), offset, count, partitions);
            }
            else {
                Arrays.fill(partitions, 0, count, 0);
            }
            if ((nullPartition < 0 || keyBlocks.length == 1) && JoinRowFormat.mayHaveNull(keyBlocks)) {
                for (int i = 0; i < count; i++) {
                    if (JoinRowFormat.anyNull(keyBlocks, offset + i)) {
                        partitions[i] = nullPartition;
                    }
                }
            }
        }

        void routeFromHashes(Block[] keyBlocks, int offset, int count, long[] hashes, int[] partitions, int nullPartition)
        {
            int shift = partitionShift;
            // Probe/diversion (nullPartition < 0) always isolates any NULL key; build placement
            // (nullPartition >= 0) sends single-column NULLs to nullPartition (avoiding raw
            // LongArrayBlock garbage) while composite keys with a partial NULL spread by their
            // non-null columns' hash bits.
            if ((nullPartition < 0 || keyBlocks.length == 1) && JoinRowFormat.mayHaveNull(keyBlocks)) {
                for (int i = 0; i < count; i++) {
                    partitions[i] = JoinRowFormat.anyNull(keyBlocks, offset + i)
                            ? nullPartition
                            : (int) (hashes[i] >>> shift);
                }
            }
            else {
                for (int i = 0; i < count; i++) {
                    partitions[i] = (int) (hashes[i] >>> shift);
                }
            }
        }
    }

    /// Per-driver reusable lookup arrays and {@link ProbeScratch}, grown lazily up to
    /// {@link #TILE_SIZE} rows (matching {@link ProbeScratch#BATCH_SIZE}) and accounted in
    /// the cursor's operator memory.
    static final class LookupScratch
    {
        static final int TILE_SIZE = ProbeScratch.BATCH_SIZE;
        private static final int INSTANCE_SIZE = instanceSize(LookupScratch.class);
        private static final int[] EMPTY_INT_ARRAY = new int[0];
        private static final long[] EMPTY_LONG_ARRAY = new long[0];

        final ProbeScratch probe;
        final int[] starts;
        final int[] next;
        long[] positionHashes = EMPTY_LONG_ARRAY;
        int[] grouped = EMPTY_INT_ARRAY;
        long[] hashes = EMPTY_LONG_ARRAY;
        int[] partitions = EMPTY_INT_ARRAY;

        LookupScratch(int partitionCount)
        {
            this.probe = new ProbeScratch();
            if (partitionCount > 1) {
                this.starts = new int[partitionCount + 1];
                this.next = new int[partitionCount];
            }
            else {
                this.starts = EMPTY_INT_ARRAY;
                this.next = EMPTY_INT_ARRAY;
            }
        }

        static long initialBytes(int partitionCount)
        {
            long bytes = INSTANCE_SIZE + ProbeScratch.retainedSizeInBytes();
            if (partitionCount > 1) {
                bytes += sizeOfIntArray(partitionCount + 1) + sizeOfIntArray(partitionCount);
            }
            return bytes;
        }

        long retainedBytes()
        {
            long bytes = INSTANCE_SIZE + ProbeScratch.retainedSizeInBytes();
            if (starts.length > 0) {
                bytes += sizeOfIntArray(starts.length) + sizeOfIntArray(next.length);
            }
            if (positionHashes.length > 0) {
                bytes += 2L * sizeOfLongArray(positionHashes.length) + sizeOfIntArray(grouped.length);
            }
            if (partitions.length > 0) {
                bytes += sizeOfIntArray(partitions.length);
            }
            return bytes;
        }

        long bytesToLookup(int positionCount, boolean partitioned, boolean usesStockRouter)
        {
            if (positionCount == 0) {
                return 0;
            }
            int tileCount = min(positionCount, TILE_SIZE);
            long bytes = 0;
            if (tileCount > positionHashes.length) {
                int capacity = nextCapacity(positionHashes.length, tileCount);
                bytes += 2L * sizeOfLongArray(capacity) + sizeOfIntArray(capacity);
            }
            if (partitioned) {
                if (tileCount > partitions.length) {
                    bytes += sizeOfIntArray(nextCapacity(partitions.length, tileCount));
                }
                if (usesStockRouter) {
                    // LocalPartitionGenerator.getPartitions allocates one long[] of raw hashes per tile
                    bytes += sizeOfLongArray(tileCount);
                }
            }
            return bytes;
        }

        void ensureCapacity(int tileCount, boolean partitioned)
        {
            if (tileCount > positionHashes.length) {
                int capacity = nextCapacity(positionHashes.length, tileCount);
                positionHashes = new long[capacity];
                grouped = new int[capacity];
                hashes = new long[capacity];
            }
            if (partitioned && tileCount > partitions.length) {
                partitions = new int[nextCapacity(partitions.length, tileCount)];
            }
        }

        private static int nextCapacity(int current, int required)
        {
            if (current == 0) {
                return required;
            }
            return min(TILE_SIZE, (int) max(required, min((long) current * 2, Integer.MAX_VALUE)));
        }
    }

    /// The build rows no probe matched, NULL-key rows included, a page at a time, from one partition
    /// after another. Runs after every probe has finished.
    static final class UnmatchedScan
    {
        // A scan that copies through block builders appends at most this many rows at a time
        private static final int UNMATCHED_BATCH_ROWS = 128;

        private final HashJoinTables tables;
        private final List<Type> outputTypes;
        private final long[] rows = new long[MAX_BATCH_SIZE];
        // Rows at the front of the array that did not fit in the last page
        private int pendingRows;
        private int partition;
        private long nextRow;
        // Copies the output columns without block builders, when the tables share a packed format
        @Nullable
        private final ColumnarGather gather;
        @Nullable
        private final ColumnarGather.Scratch columnarScratch;
        // Builds the pages through block builders otherwise
        @Nullable
        private final PageBuilder pageBuilder;
        @Nullable
        private final GatherScratch gatherScratch;
        @Nullable
        private final GatherTiles tiles;

        private UnmatchedScan(HashJoinTables tables, List<Type> outputTypes)
        {
            this.tables = tables;
            this.outputTypes = requireNonNull(outputTypes, "outputTypes is null");
            if (tables.gathersByColumn()) {
                gather = ColumnarGather.create(tables.sharedPackedFormat, tables.tables);
                columnarScratch = new ColumnarGather.Scratch(MAX_BATCH_SIZE);
                pageBuilder = null;
                gatherScratch = null;
                tiles = null;
            }
            else {
                gather = null;
                columnarScratch = null;
                pageBuilder = new PageBuilder(outputTypes);
                gatherScratch = new GatherScratch();
                tiles = new GatherTiles(UNMATCHED_BATCH_ROWS);
            }
        }

        /// The next unmatched rows, or null once none remains
        @Nullable
        Page nextPage()
        {
            int count = pendingRows;
            while (count < MAX_BATCH_SIZE) {
                int found = next(count, MAX_BATCH_SIZE - count);
                if (found == 0) {
                    break;
                }
                count += found;
            }
            if (count == 0) {
                return null;
            }
            Page page = gather == null ? buildPage(count) : gatherPage(count);
            pendingRows = count - page.getPositionCount();
            System.arraycopy(rows, page.getPositionCount(), rows, 0, pendingRows);
            return page;
        }

        /// Whether no row remains after the last page, so that the caller need not wait for output to learn it.
        /// A last page that took a full batch of rows can leave this false.
        boolean finished()
        {
            return pendingRows == 0 && partition == tables.tables.length;
        }

        private Page gatherPage(int count)
        {
            Block[] blocks = new Block[outputTypes.size()];
            int gathered = gather.gather(rows, count, DEFAULT_MAX_PAGE_SIZE_IN_BYTES, columnarScratch, blocks);
            for (int i = 0; i < blocks.length; i++) {
                if (blocks[i] == null) {
                    blocks[i] = RunLengthEncodedBlock.create(outputTypes.get(i).createNullBlock(), gathered);
                }
            }
            return new Page(gathered, blocks);
        }

        private Page buildPage(int count)
        {
            BlockBuilder[] builders = blockBuilders(pageBuilder, outputTypes.size());
            int built = 0;
            while (built < count && !pageBuilder.isFull()) {
                long bytes = pageBuilder.getSizeInBytes();
                int tile = min(count - built, tiles.rows(DEFAULT_MAX_PAGE_SIZE_IN_BYTES - bytes));
                tables.appendOutput(rows, built, tile, builders, gatherScratch);
                pageBuilder.declarePositions(tile);
                tiles.gathered(pageBuilder.getSizeInBytes() - bytes, tile);
                built += tile;
            }
            Page page = pageBuilder.build();
            pageBuilder.reset();
            return page;
        }

        // Adds rows of one partition from `offset` on, and returns how many
        private int next(int offset, int max)
        {
            while (partition < tables.tables.length) {
                UnchainedJoinTable table = tables.tables[partition];
                if (table != null) {
                    int count = table.unmatched(nextRow, rows, offset, max);
                    if (count > 0) {
                        nextRow = rows[offset + count - 1] + 1;
                        return count;
                    }
                }
                partition++;
                nextRow = (long) partition << ROW_BITS;
            }
            return 0;
        }
    }

    /// Per-driver sorted-link bound evaluator for a probe batch. Evaluates probe-side bound
    /// expressions per probe page over surviving key-matched probe rows in extracted conjunct
    /// order (reading bare probe references directly without projection), binary-searches sorted
    /// equal-key chains for lower bounds, and stops chain walks at the first failed upper bound.
    static final class SortedSearch
    {
        private static final int[] EMPTY_INT_ARRAY = new int[0];

        private final ConnectorSession session;
        private final Type sortType;
        private final List<ProbeBound> bounds;
        private final PageProjection[] boundProjections;
        private final int[] upperIndex;
        private final ProbeBound[] upperBounds;
        private final PageProjection[] upperProjections;
        private final int computedLowerCount;
        private final int computedUpperCount;
        // Reusable scratch grown lazily to the largest probe batch seen
        private int[] activePositions = EMPTY_INT_ARRAY;
        private int[] activeEnds = EMPTY_INT_ARRAY;
        // Per computed upper bound: maps probePosition -> position in upperBoundBlocks[u]
        private final int[][] upperBoundRowMaps;
        private final Block[] upperBoundBlocks;
        private long upperBoundBlocksRetainedBytes;

        SortedSearch(SortedSearchSpec spec, Type sortType, ConnectorSession session)
        {
            this.session = requireNonNull(session, "session is null");
            this.sortType = requireNonNull(sortType, "sortType is null");
            this.bounds = spec.bounds();
            this.boundProjections = new PageProjection[bounds.size()];
            this.upperIndex = new int[bounds.size()];
            List<ProbeBound> uppers = new ArrayList<>();
            int computedLower = 0;
            int computedUpper = 0;
            for (int i = 0; i < bounds.size(); i++) {
                ProbeBound bound = bounds.get(i);
                Supplier<PageProjection> supplier = bound.projection();
                PageProjection projection = supplier != null ? supplier.get() : null;
                boundProjections[i] = projection;
                if (bound.upper()) {
                    upperIndex[i] = uppers.size();
                    uppers.add(bound);
                    if (projection != null) {
                        computedUpper++;
                    }
                }
                else {
                    upperIndex[i] = -1;
                    if (projection != null) {
                        computedLower++;
                    }
                }
            }
            this.computedLowerCount = computedLower;
            this.computedUpperCount = computedUpper;
            this.upperBounds = uppers.toArray(ProbeBound[]::new);
            this.upperProjections = new PageProjection[upperBounds.length];
            this.upperBoundRowMaps = new int[upperBounds.length][];
            this.upperBoundBlocks = new Block[upperBounds.length];
            for (int i = 0; i < bounds.size(); i++) {
                int u = upperIndex[i];
                if (u >= 0 && boundProjections[i] != null) {
                    upperProjections[u] = boundProjections[i];
                    upperBoundRowMaps[u] = EMPTY_INT_ARRAY;
                }
            }
        }

        long retainedBytes()
        {
            long scratchBytes = activePositions.length == 0
                    ? 0
                    : (2L + computedUpperCount) * sizeOfIntArray(activePositions.length);
            return addExact(scratchBytes, upperBoundBlocksRetainedBytes);
        }

        /// Peak additional bytes {@link #startBatch} can allocate beyond {@link #retainedBytes()}.
        long probeBytes(int positionCount, long probePageBytes)
        {
            long scratchDelta = positionCount > activePositions.length
                    ? (2L + computedUpperCount) * (sizeOfIntArray(positionCount) - (activePositions.length == 0 ? 0 : sizeOfIntArray(activePositions.length)))
                    : 0;
            int peakBlocks = computedUpperCount + (computedLowerCount > 0 ? 1 : 0);
            if (peakBlocks == 0 || positionCount == 0) {
                return scratchDelta;
            }
            // Variable-width expressions can produce outputs wider than the probe page; this
            // estimate bounds reservation up front and cursorMemory.set(retainedBytes()) corrects
            // it immediately after projection returns.
            long perBlockBytes = sortType instanceof FixedWidthType fixed
                    ? sizeOfByteArray(positionCount) + (long) fixed.getFixedSize() * positionCount + 256L
                    : max(64L * positionCount + 256L, probePageBytes);
            return addExact(scratchDelta, peakBlocks * perBlockBytes);
        }

        /// Peak additional bytes {@link #startSavedRow} can allocate beyond {@link #retainedBytes()}.
        long savedRowBytes(long probePageBytes)
        {
            long scratchDelta = activePositions.length < 1
                    ? (2L + computedUpperCount) * sizeOfIntArray(1)
                    : 0;
            if (computedUpperCount == 0) {
                return scratchDelta;
            }
            // Variable-width expressions are corrected by cursorMemory.set(retainedBytes()) right after projection.
            long perBlockBytes = sortType instanceof FixedWidthType fixed
                    ? fixed.getFixedSize() + 256L
                    : max(256L, probePageBytes);
            return addExact(scratchDelta, computedUpperCount * perBlockBytes);
        }

        void reset()
        {
            clearUpperBlocks();
        }

        private void clearUpperBlocks()
        {
            if (upperBoundBlocksRetainedBytes > 0) {
                Arrays.fill(upperBoundBlocks, null);
                upperBoundBlocksRetainedBytes = 0;
            }
        }

        private void ensureCapacity(int positionCount)
        {
            if (positionCount <= activePositions.length) {
                return;
            }
            activePositions = new int[positionCount];
            activeEnds = new int[positionCount];
            for (int u = 0; u < upperProjections.length; u++) {
                if (upperProjections[u] != null) {
                    upperBoundRowMaps[u] = new int[positionCount];
                }
            }
        }

        /// Refines {@code joinPositions[0..positionCount)} in place from key-group leaders to the
        /// first non-null sorted build row satisfying every bound in extracted conjunct order, or
        /// {@link UnchainedJoinTable#NO_ROW}.
        void startBatch(HashJoinTables tables, Page probePage, int positionCount, long[] joinPositions)
        {
            clearUpperBlocks();
            if (positionCount == 0) {
                return;
            }
            ensureCapacity(positionCount);
            int activeCount = 0;
            for (int p = 0; p < positionCount; p++) {
                long row = joinPositions[p];
                if (row == NO_ROW) {
                    continue;
                }
                int localRow = (int) row;
                int end = tables.sortedGroupEnd(row);
                if (end == localRow) {
                    // All rows in this equal-key group have NULL or NaN sort values
                    joinPositions[p] = NO_ROW;
                    continue;
                }
                activePositions[activeCount] = p;
                activeEnds[activeCount] = end;
                activeCount++;
            }
            if (activeCount == 0) {
                return;
            }

            SourcePage sourcePage = null;
            boolean sawUpper = false;
            boolean lowerAfterUpper = false;
            for (int b = 0; b < bounds.size(); b++) {
                ProbeBound bound = bounds.get(b);
                boolean inclusive = bound.inclusive();
                PageProjection projection = boundProjections[b];
                boolean computed = projection != null;
                Block boundBlock;
                if (computed) {
                    if (sourcePage == null) {
                        sourcePage = SourcePage.create(probePage);
                    }
                    SourcePage inputPage = projection.getInputChannels().getInputChannels(sourcePage);
                    boundBlock = projection.project(session, inputPage, positionsList(activePositions, 0, activeCount));
                }
                else {
                    boundBlock = probePage.getBlock(bound.probeChannel());
                }
                if (!bound.upper()) {
                    if (sawUpper) {
                        lowerAfterUpper = true;
                    }
                    int nextActive = 0;
                    for (int k = 0; k < activeCount; k++) {
                        int probePos = activePositions[k];
                        int boundPos = computed ? k : probePos;
                        if (boundBlock.isNull(boundPos)) {
                            joinPositions[probePos] = NO_ROW;
                            continue;
                        }
                        long row = joinPositions[probePos];
                        int end = activeEnds[k];
                        if (!tables.matchesLowerBound(row, boundBlock, boundPos, inclusive)) {
                            int found = tables.lowerBound(row, (int) row + 1, end, boundBlock, boundPos, inclusive);
                            if (found == end) {
                                joinPositions[probePos] = NO_ROW;
                                continue;
                            }
                            joinPositions[probePos] = (row & ~0xFFFF_FFFFL) | found;
                        }
                        activePositions[nextActive] = probePos;
                        activeEnds[nextActive] = end;
                        nextActive++;
                    }
                    activeCount = nextActive;
                }
                else {
                    sawUpper = true;
                    int u = upperIndex[b];
                    if (computed) {
                        upperBoundBlocks[u] = boundBlock;
                        upperBoundBlocksRetainedBytes = addExact(upperBoundBlocksRetainedBytes, boundBlock.getRetainedSizeInBytes());
                    }
                    int[] rowMap = upperBoundRowMaps[u];
                    int nextActive = 0;
                    for (int k = 0; k < activeCount; k++) {
                        int probePos = activePositions[k];
                        int boundPos = computed ? k : probePos;
                        if (boundBlock.isNull(boundPos) || !tables.matchesUpperBound(joinPositions[probePos], boundBlock, boundPos, inclusive)) {
                            joinPositions[probePos] = NO_ROW;
                            continue;
                        }
                        if (computed) {
                            rowMap[probePos] = k;
                        }
                        activePositions[nextActive] = probePos;
                        activeEnds[nextActive] = activeEnds[k];
                        nextActive++;
                    }
                    activeCount = nextActive;
                }
                if (activeCount == 0) {
                    clearUpperBlocks();
                    return;
                }
            }

            // Re-check earlier upper bounds at each surviving row's final start position using
            // the already-computed bound blocks, without evaluating any bound a second time.
            if (lowerAfterUpper) {
                int surviving = 0;
                for (int k = 0; k < activeCount; k++) {
                    int probePos = activePositions[k];
                    long row = joinPositions[probePos];
                    boolean matched = true;
                    for (int u = 0; u < upperBounds.length; u++) {
                        ProbeBound bound = upperBounds[u];
                        Block boundBlock;
                        int boundPos;
                        if (upperProjections[u] != null) {
                            boundBlock = upperBoundBlocks[u];
                            boundPos = upperBoundRowMaps[u][probePos];
                        }
                        else {
                            boundBlock = probePage.getBlock(bound.probeChannel());
                            boundPos = probePos;
                        }
                        if (!tables.matchesUpperBound(row, boundBlock, boundPos, bound.inclusive())) {
                            joinPositions[probePos] = NO_ROW;
                            matched = false;
                            break;
                        }
                    }
                    if (matched) {
                        surviving++;
                    }
                }
                if (surviving == 0) {
                    clearUpperBlocks();
                }
            }
        }

        /// Re-evaluates computed upper bounds for one resumed mid-chain saved probe row.
        void startSavedRow(Page probePage)
        {
            clearUpperBlocks();
            if (computedUpperCount == 0) {
                return;
            }
            ensureCapacity(1);
            SourcePage sourcePage = SourcePage.create(probePage);
            for (int u = 0; u < upperProjections.length; u++) {
                PageProjection projection = upperProjections[u];
                if (projection != null) {
                    SourcePage inputPage = projection.getInputChannels().getInputChannels(sourcePage);
                    Block block = projection.project(session, inputPage, positionsRange(0, 1));
                    upperBoundBlocks[u] = block;
                    upperBoundBlocksRetainedBytes = addExact(upperBoundBlocksRetainedBytes, block.getRetainedSizeInBytes());
                    upperBoundRowMaps[u][0] = 0;
                }
            }
        }

        /// Advances along a sorted non-null chain, stopping as soon as any upper bound fails.
        long next(HashJoinTables tables, long row, int probePosition, Page probePage)
        {
            long next = tables.next(row);
            if (next == NO_ROW) {
                return NO_ROW;
            }
            for (int u = 0; u < upperBounds.length; u++) {
                ProbeBound bound = upperBounds[u];
                Block boundBlock;
                int boundPos;
                if (upperProjections[u] != null) {
                    boundBlock = upperBoundBlocks[u];
                    boundPos = upperBoundRowMaps[u][probePosition];
                }
                else {
                    boundBlock = probePage.getBlock(bound.probeChannel());
                    boundPos = probePosition;
                }
                if (boundBlock.isNull(boundPos) || !tables.matchesUpperBound(next, boundBlock, boundPos, bound.inclusive())) {
                    return NO_ROW;
                }
            }
            return next;
        }
    }

    /// Sizes the tiles in which build rows are gathered into a page with a byte limit. A tile
    /// takes the rows the page has room for at the average width of the rows gathered so far,
    /// at least one and at most a full tile, so a page passes its limit by at most one tile of
    /// rows as wide as those before. Until a width is known, a tile takes one row.
    static final class GatherTiles
    {
        private final int maxRows;
        private long bytes;
        private long rows;

        GatherTiles(int maxRows)
        {
            checkArgument(maxRows > 0, "maxRows must be positive");
            this.maxRows = maxRows;
        }

        /// Rows the next tile takes, with {@code remainingBytes} left before the page's limit
        int rows(long remainingBytes)
        {
            if (rows == 0) {
                return 1;
            }
            long rowBytes = max(1, bytes / rows);
            return (int) max(1, min(maxRows, remainingBytes / rowBytes));
        }

        void gathered(long bytes, int rows)
        {
            this.bytes += bytes;
            this.rows += rows;
        }
    }
}
