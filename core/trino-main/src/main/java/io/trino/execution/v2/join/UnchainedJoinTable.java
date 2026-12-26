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
package io.trino.execution.v2.join;

import com.google.common.annotations.VisibleForTesting;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableSet;
import io.trino.execution.v2.join.JoinRowFormat.GatherScratch;
import io.trino.execution.v2.join.JoinRowFormat.SortColumn;
import io.trino.operator.FixedSizeRecords;
import io.trino.operator.FlatHashStrategyCompiler;
import io.trino.spi.Page;
import io.trino.spi.block.Block;
import io.trino.spi.block.BlockBuilder;
import io.trino.spi.block.DictionaryBlock;
import io.trino.spi.block.IntArrayBlock;
import io.trino.spi.block.LongArrayBlock;
import io.trino.spi.type.Type;
import io.trino.spi.type.TypeOperators;
import it.unimi.dsi.fastutil.Swapper;
import it.unimi.dsi.fastutil.ints.IntComparator;
import jakarta.annotation.Nullable;

import java.util.Arrays;
import java.util.List;
import java.util.OptionalInt;
import java.util.SplittableRandom;
import java.util.stream.IntStream;

import static com.google.common.base.Preconditions.checkArgument;
import static com.google.common.base.Preconditions.checkState;
import static com.google.common.collect.ImmutableList.toImmutableList;
import static io.airlift.slice.SizeOf.instanceSize;
import static io.airlift.slice.SizeOf.sizeOfByteArray;
import static io.airlift.slice.SizeOf.sizeOfIntArray;
import static io.airlift.slice.SizeOf.sizeOfLongArray;
import static io.airlift.slice.SizeOf.sizeOfObjectArray;
import static io.trino.execution.v2.join.JoinRowFormat.INT_HANDLE;
import static io.trino.execution.v2.join.JoinRowFormat.LONG_HANDLE;
import static io.trino.execution.v2.join.JoinRowFormat.anyNull;
import static io.trino.execution.v2.join.JoinVariableWidthData.MAX_PACKED_CHUNKS;
import static io.trino.execution.v2.join.ProbeScratch.BATCH_SIZE;
import static io.trino.operator.FixedSizeRecords.MAX_SLAB_BYTES;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.IntegerType.INTEGER;
import static it.unimi.dsi.fastutil.HashCommon.murmurHash3;
import static java.lang.Math.addExact;
import static java.lang.Math.max;
import static java.lang.Math.min;
import static java.lang.Math.multiplyExact;
import static java.util.Objects.checkFromIndexSize;
import static java.util.Objects.requireNonNull;

/**
 * Two-pass unchained hash join table.
 * <p>
 * Based on the Umbra/CedarDB unchained hash table (Birler et al., "Simple, Efficient, and Robust
 * Hash Tables for Join Processing", DaMoN 2024), with partitioned raw-slab spilling inspired by
 * DuckDB (Kuiper et al., "Saving Private Hash Join", VLDB 2025) and flat row encoding built on
 * Trino's {@link io.trino.operator.FlatHash}.
 * <p>
 * Pass 1 stages build rows in arrival order inside fixed-record slabs and variable-width chunks
 * strictly under G1's 512 KiB humongous threshold. If the first page's stored row width exceeds
 * {@link #WIDE_VAR_THRESHOLD} (64 B) and the format has output-only columns, output-only columns
 * overflow into a single contiguous variable-width entry per row while keys and residual filter
 * columns remain inline. If variable-width chunks exceed {@link JoinVariableWidthData#maxPackedChunks()},
 * subsequent Pass 1 rows switch seamlessly to an 8-byte pointer staging record store without rewriting
 * earlier slabs, and Pass 2 unifies all records into one uniform-width table.
 * <p>
 * Pass 2 counts rows per directory slot, scatters fixed records into slot-ordered slabs (directly
 * for cache-sized partitions or via a partitioned cache-friendly scatter for larger builds), groups
 * equal keys under SQL {@code =} while preserving build arrival order within a single build driver
 * (order across multiple build drivers is unspecified, as with stock's {@code LookupSource}),
 * records duplicate continuations in a chunked bitset (absent when all keys are unique), and places
 * top-level NULL-key rows in a trailing region outside every slot. For RIGHT and FULL joins,
 * {@link MatchedRows} is preallocated whole at finalize.
 * <p>
 * Callers own memory accounting: pure sizing queries such as {@link Builder#bytesToAdd} and
 * {@link Builder#finalizePeakBytes} tell them what to reserve before the table grows. A finalized
 * table is immutable under concurrent probes (each probe thread owns a {@link ProbeScratch}); {@link #markMatched} is thread-safe, and {@link #unmatched} /
 * {@link #anyUnmatched} run after all probers finish.
 */
public final class UnchainedJoinTable
{
    public static final long NO_ROW = -1L;
    public static final int NO_SORT_CHANNEL = -1;
    // Sentinel for an uncaptured packed pointer; valid packed pointers may be negative (chunk >= 4,096),
    // but -1 (0xFFFFFFFF) can never occur because normal offsets are < MAX_CHUNK_SIZE < 2^19 - 1 and jumbo chunks start at 0.
    public static final int NO_POINTER = -1;

    // A build overflows output-only columns into variable-width storage when the first page's
    // stored row width exceeds this threshold; 0 always overflows, NEVER_OVERFLOW never does.
    public static final int WIDE_VAR_THRESHOLD = 64;
    public static final int NEVER_OVERFLOW = Integer.MAX_VALUE;

    // Variable-width chunks stay below G1's humongous threshold, and every offset in one fits a packed pointer
    public static final int MAX_CHUNK_SIZE = MAX_SLAB_BYTES;
    private static final long RECORDS_INSTANCE_SIZE = instanceSize(FixedSizeRecords.class);
    private static final long VARIABLE_DATA_INSTANCE_SIZE = instanceSize(JoinVariableWidthData.class);
    // The empty chunk array a variable-width store starts with. The store's append plan counts it as already held, but
    // the join's measure leaves it out of an empty store, so that measure grows by it on the store's first chunk.
    static final long EMPTY_CHUNK_ARRAY_BYTES = sizeOfObjectArray(0);

    // 32,768 slots per directory chunk keep each chunk at 256 KiB + 8 B (strictly < 512 KiB G1 limit);
    // entry 0 of each chunk repeats the previous chunk's last entry.
    public static final int DIRECTORY_CHUNK_SHIFT = 15;
    private static final int DIRECTORY_CHUNK_SLOTS = 1 << DIRECTORY_CHUNK_SHIFT;
    private static final int DIRECTORY_CHUNK_MASK = DIRECTORY_CHUNK_SLOTS - 1;
    private static final int MAX_DIRECTORY_BITS = 30;

    // 2^21 rows = 32,768 longs (256 KiB) per continuation bitset chunk (non-humongous).
    private static final int CONTINUATION_CHUNK_SHIFT = 21;
    private static final int CONTINUATION_CHUNK_MASK = (1 << CONTINUATION_CHUNK_SHIFT) - 1;
    private static final int CONTINUATION_WORDS_PER_CHUNK = 1 << (CONTINUATION_CHUNK_SHIFT - 6);

    // 2^16 rows = 65,536 ints (256 KiB) per sorted group-end chunk (non-humongous).
    private static final int GROUP_END_CHUNK_SHIFT = 16;
    private static final int GROUP_END_CHUNK_SIZE = 1 << GROUP_END_CHUNK_SHIFT;
    private static final int GROUP_END_CHUNK_MASK = GROUP_END_CHUNK_SIZE - 1;

    // 2^14 = 16,384 rows per pre-materialized filter page (128 KiB per 8-byte column, non-humongous).
    public static final int FILTER_PAGE_SHIFT = 14;
    private static final int FILTER_PAGE_SIZE = 1 << FILTER_PAGE_SHIFT;
    public static final int FILTER_PAGE_MASK = FILTER_PAGE_SIZE - 1;
    // Empty 1-row page passed to probe-only filters (leftBlocksSize == 0) so no build column is dereferenced.
    public static final Page EMPTY_FILTER_PAGE = new Page(1);

    // Slot size above which groupRange compacts a sampled majority key in one linear pass
    private static final int MAJORITY_GROUP_SLOT_THRESHOLD = 16;
    private static final int FREQUENT_KEY_SAMPLES = 7;
    private static final int FREQUENT_KEY_MIN_MATCHES = 3;
    // Bounded scratch for colliding records during majority-key linear compaction (non-humongous)
    private static final int MAX_GROUP_SCRATCH_BYTES = 16 * 1024;

    private static final int BLOOM_TAG_MASK = 2047;
    private static final int[] BLOOM_TAGS = bloomTags();

    // Each record starts with a header in front of its pointer and values. For a single BIGINT key it is one flag
    // byte. For other keys it is a little-endian int holding the low 31 bits of the key's hash, with the flag in its
    // high bit. Either way the flag is the high bit of the header's last byte, set when the next record has the same key.
    private static final int HASH31_MASK = 0x7FFF_FFFF;
    private static final byte CONTINUATION_FLAG = (byte) 0x80;
    private static final long ROW_TAG_MASK = ~0xFFFF_FFFFL;

    private final JoinRowFormat format;
    private final FixedSizeRecords records;
    private final JoinVariableWidthData variableData;
    private long[][] directory;
    private long directoryRetainedSizeInBytes;
    private final int directoryShift;
    private final int hashFieldOffset;
    @Nullable
    private long[][] continuations;
    private long continuationsRetainedSizeInBytes;
    private final int sortChannel;
    @Nullable
    private final SortColumn sortColumn;
    @Nullable
    private int[][] groupEnds;
    private long groupEndsRetainedSizeInBytes;
    @Nullable
    private Page[] filterPages;
    private long filterPagesRetainedSizeInBytes;
    private final int routeBits;
    private final int rowCount;
    private final int nonNullRowCount;
    @Nullable
    private final MatchedRows matchedRows;
    private final long buildPeakBytes;
    private boolean released;

    private UnchainedJoinTable(
            JoinRowFormat format,
            FixedSizeRecords records,
            JoinVariableWidthData variableData,
            long[][] directory,
            long directoryRetainedSizeInBytes,
            int directoryShift,
            int flagOffset,
            @Nullable long[][] continuations,
            long continuationsRetainedSizeInBytes,
            int sortChannel,
            @Nullable SortColumn sortColumn,
            @Nullable int[][] groupEnds,
            long groupEndsRetainedSizeInBytes,
            @Nullable Page[] filterPages,
            long filterPagesRetainedSizeInBytes,
            int routeBits,
            int nonNullRowCount,
            @Nullable MatchedRows matchedRows,
            long buildPeakBytes)
    {
        this.format = format;
        this.records = records;
        this.variableData = variableData;
        this.directory = directory;
        this.directoryRetainedSizeInBytes = directoryRetainedSizeInBytes;
        this.directoryShift = directoryShift;
        this.hashFieldOffset = flagOffset + 1 - Integer.BYTES;
        this.continuations = continuations;
        this.continuationsRetainedSizeInBytes = continuationsRetainedSizeInBytes;
        this.sortChannel = sortChannel;
        this.sortColumn = sortColumn;
        this.groupEnds = groupEnds;
        this.groupEndsRetainedSizeInBytes = groupEndsRetainedSizeInBytes;
        this.filterPages = filterPages;
        this.filterPagesRetainedSizeInBytes = filterPagesRetainedSizeInBytes;
        this.routeBits = routeBits;
        this.rowCount = records.rowCount();
        this.nonNullRowCount = nonNullRowCount;
        this.matchedRows = matchedRows;
        this.buildPeakBytes = buildPeakBytes;
    }

    private static int[] bloomTags()
    {
        SplittableRandom random = new SplittableRandom(0x5EED_B100_F11EL);
        int[] tags = new int[BLOOM_TAG_MASK + 1];
        for (int i = 0; i < tags.length; i++) {
            int tag = 0;
            while (Integer.bitCount(tag) < 4) {
                tag |= 1 << random.nextInt(32);
            }
            tags[i] = tag;
        }
        return tags;
    }

    // Everything but the filter pages: the rebuilt directory, continuation bitset, optional sorted group-end index, and
    // (when trackMatches is true) MatchedRows
    @VisibleForTesting
    static long fromRecordsAdditionalBytes(int rowCount, int indexCapacity, boolean trackMatches, boolean sorted)
    {
        checkArgument(rowCount >= 0, "rowCount is negative");
        validateIndexCapacity(indexCapacity);
        long bytes = directoryRequiredBytes(indexCapacity);
        bytes = addExact(bytes, continuationsRequiredBytes(rowCount));
        if (sorted) {
            bytes = addExact(bytes, groupEndsRequiredBytes(rowCount));
        }
        if (trackMatches) {
            bytes = addExact(bytes, MatchedRows.requiredBytes(rowCount));
        }
        return bytes;
    }

    /**
     * Exact upper bound on additional bytes {@link #fromRecords} will allocate when reloading a
     * finalized segment described by {@code header}, including exact pre-materialized filter pages
     * and the scratch that fills them.
     */
    public static long fromRecordsAdditionalBytes(JoinSlabRunCodec.Header header, boolean trackMatches, boolean sorted)
    {
        requireNonNull(header, "header is null");
        checkArgument(header.kind() == JoinSlabRunCodec.Kind.FINALIZED, "not a finalized segment: %s", header.kind());
        long bytes = fromRecordsAdditionalBytes(header.rowCount(), header.indexCapacity(), trackMatches, sorted);
        return addExact(bytes, addExact(header.filterBytes(), filterScratchBytes(header.filterBytes())));
    }

    /**
     * Rebuilds the directory and continuation bitset over slot-ordered records reloaded from spill.
     * Rejects mismatched formats (record size or packed pointer chunk overflow) rather than
     * misreading records. The table takes ownership of both stores and releases them with itself; if
     * this throws, they stay the caller's to release.
     */
    public static UnchainedJoinTable fromRecords(
            JoinRowFormat format,
            FixedSizeRecords records,
            JoinVariableWidthData variableData,
            int indexCapacity,
            int routeBits,
            boolean trackMatches)
    {
        return fromRecords(format, records, variableData, indexCapacity, routeBits, trackMatches, NO_SORT_CHANNEL, null);
    }

    public static UnchainedJoinTable fromRecords(
            JoinRowFormat format,
            FixedSizeRecords records,
            JoinVariableWidthData variableData,
            int indexCapacity,
            int routeBits,
            boolean trackMatches,
            int sortChannel,
            @Nullable TypeOperators typeOperators)
    {
        requireNonNull(format, "format is null");
        requireNonNull(records, "records is null");
        requireNonNull(variableData, "variableData is null");
        validateIndexCapacity(indexCapacity);
        checkArgument(routeBits >= 0 && routeBits <= 32, "routeBits (%s) out of range [0, 32]", routeBits);
        checkArgument(sortChannel == NO_SORT_CHANNEL || (sortChannel >= 0 && typeOperators != null), "sortChannel %s requires typeOperators", sortChannel);
        SortColumn sortColumn = sortChannel >= 0 ? format.sortColumn(sortChannel, typeOperators) : null;
        checkArgument(
                records.recordSize() == format.recordSize(),
                "records recordSize %s does not match format recordSize %s",
                records.recordSize(),
                format.recordSize());
        checkArgument(
                !format.variableWidth() || format.widePointer() || variableData.fitsPackedPointer(),
                "compact pointer format cannot address %s variable-width chunks (max %s)",
                variableData.chunkCount(),
                variableData.maxPackedChunks());

        boolean bigintKey = format.bigintKey();
        int rowCount = records.rowCount();
        int nonNullRowCount = rowCount;
        while (nonNullRowCount > 0 && format.isNullKeyRecord(records.slab(nonNullRowCount - 1), records.offset(nonNullRowCount - 1))) {
            nonNullRowCount--;
        }

        int directoryBits = Integer.numberOfTrailingZeros(indexCapacity);
        int directoryShift = 64 - directoryBits;
        long[][] directory = allocateDirectory(indexCapacity);

        byte[][] slabs = records.slabs();
        int shift = records.shift();
        int mask = records.mask();
        int recordSize = records.recordSize();
        int keyOffset = format.bigintKeyOffset();
        int flagOffset = format.headerSize() - 1;
        boolean hasDuplicates = false;
        int previousSlot = 0;
        for (int row = 0; row < nonNullRowCount; row++) {
            byte[] slab = slabs[row >>> shift];
            int recordOffset = (row & mask) * recordSize;
            checkArgument(!format.isNullKeyRecord(slab, recordOffset), "NULL-key record at row %s before trailing region %s", row, nonNullRowCount);
            hasDuplicates |= slab[recordOffset + flagOffset] < 0;
            long hash = bigintKey
                    ? murmurHash3((long) LONG_HANDLE.get(slab, recordOffset + keyOffset))
                    : format.hashRecord(slab, recordOffset, variableData);
            int slot = (int) ((hash << routeBits) >>> directoryShift);
            checkState(slot >= previousSlot, "records are not in slot order");
            previousSlot = slot;
            long[] chunk = directory[slot >>> DIRECTORY_CHUNK_SHIFT];
            int index = (slot & DIRECTORY_CHUNK_MASK) + 1;
            chunk[index] = (chunk[index] + (1L << 32)) | (BLOOM_TAGS[(int) hash & BLOOM_TAG_MASK] & 0xFFFF_FFFFL);
        }

        long runningEnd = 0;
        for (int slot = 0; slot < indexCapacity; slot++) {
            long[] chunk = directory[slot >>> DIRECTORY_CHUNK_SHIFT];
            int index = (slot & DIRECTORY_CHUNK_MASK) + 1;
            long entry = chunk[index];
            runningEnd += entry >>> 32;
            chunk[index] = (runningEnd << 32) | (entry & 0xFFFF_FFFFL);
        }
        for (int chunk = 1; chunk < directory.length; chunk++) {
            directory[chunk][0] = directory[chunk - 1][DIRECTORY_CHUNK_SLOTS];
        }

        long[][] continuations = null;
        int[][] groupEnds = null;
        if (hasDuplicates) {
            continuations = buildContinuations(records, nonNullRowCount, flagOffset);
            if (sortColumn != null) {
                groupEnds = buildGroupEnds(continuations, nonNullRowCount);
            }
        }

        MatchedRows matchedRows = trackMatches ? MatchedRows.preallocate(rowCount) : null;

        FilterPages builtFilterPages = buildFilterPages(format, records, variableData, nonNullRowCount);
        Page[] filterPages = builtFilterPages != null ? builtFilterPages.pages() : null;
        long filterPagesBytes = builtFilterPages != null ? builtFilterPages.retainedSizeInBytes() : 0;

        return new UnchainedJoinTable(
                format,
                records,
                variableData,
                directory,
                directoryRequiredBytes(indexCapacity),
                directoryShift,
                flagOffset,
                continuations,
                continuations == null ? 0 : continuationsRequiredBytes(nonNullRowCount),
                sortChannel,
                sortColumn,
                groupEnds,
                groupEnds == null ? 0 : groupEndsRequiredBytes(nonNullRowCount),
                filterPages,
                filterPagesBytes,
                routeBits,
                nonNullRowCount,
                matchedRows,
                0);
    }

    public JoinRowFormat format()
    {
        return format;
    }

    public FixedSizeRecords records()
    {
        return records;
    }

    public JoinVariableWidthData variableData()
    {
        return variableData;
    }

    public int indexCapacity()
    {
        return 1 << (64 - directoryShift);
    }

    public int routeBits()
    {
        return routeBits;
    }

    /**
     * Total build rows in this table, including trailing NULL-key rows.
     */
    public int rowCount()
    {
        return rowCount;
    }

    /**
     * Indexed build rows excluding trailing NULL-key rows.
     */
    public int nonNullRowCount()
    {
        return nonNullRowCount;
    }

    public boolean hasDuplicates()
    {
        return continuations != null;
    }

    public boolean isSorted()
    {
        return sortColumn != null;
    }

    int sortChannel()
    {
        return sortChannel;
    }

    /**
     * Exclusive end of the sorted non-null, non-NaN run starting at equal-key group leader {@code leader}.
     * Returns {@code leader} (an empty range) when every row in the group has a NULL or NaN sort value.
     */
    public int sortedGroupEnd(int leader)
    {
        checkNotReleased();
        checkState(sortColumn != null, "table is not sorted");
        if (groupEnds != null) {
            int end = groupEnds[leader >>> GROUP_END_CHUNK_SHIFT][leader & GROUP_END_CHUNK_MASK];
            if (end != 0) {
                return end;
            }
        }
        return sortColumn.isNullOrNaN(records.slab(leader), records.offset(leader), variableData) ? leader : leader + 1;
    }

    public int lowerBound(int fromRow, int endRow, Block probeBlock, int probePosition, boolean inclusive)
    {
        checkNotReleased();
        checkState(sortColumn != null, "table is not sorted");
        return sortColumn.lowerBound(records, variableData, fromRow, endRow, probeBlock, probePosition, inclusive);
    }

    public boolean matchesLowerBound(int localRow, Block probeBlock, int probePosition, boolean inclusive)
    {
        checkNotReleased();
        checkState(sortColumn != null, "table is not sorted");
        return sortColumn.matchesLowerBound(records.slab(localRow), records.offset(localRow), variableData, probeBlock, probePosition, inclusive);
    }

    public boolean matchesUpperBound(int localRow, Block probeBlock, int probePosition, boolean inclusive)
    {
        checkNotReleased();
        checkState(sortColumn != null, "table is not sorted");
        return sortColumn.matchesUpperBound(records.slab(localRow), records.offset(localRow), variableData, probeBlock, probePosition, inclusive);
    }

    /**
     * Pre-materialized chunked build filter pages in final row order for {@code [0, nonNullRowCount)},
     * indexed by {@code localRow >>> FILTER_PAGE_SHIFT} and {@code localRow & FILTER_PAGE_MASK}, or
     * {@code null} when the format has no filter channels or no non-null build rows.
     */
    @Nullable
    public Page[] filterPages()
    {
        return filterPages;
    }

    public long filterPagesRetainedSizeInBytes()
    {
        return released ? 0 : filterPagesRetainedSizeInBytes;
    }

    public long retainedSizeInBytes()
    {
        if (released) {
            return 0;
        }
        return recordsBytes(records) +
                variableDataBytes(variableData) +
                directoryRetainedSizeInBytes +
                continuationsRetainedSizeInBytes +
                groupEndsRetainedSizeInBytes +
                filterPagesRetainedSizeInBytes +
                (matchedRows == null ? 0 : matchedRows.retainedSizeInBytes());
    }

    /**
     * The most bytes the Pass 2 build that made this table held at once, sampled after each of its allocations, so a
     * test can check it against {@link Builder#finalizePeakBytes}. A table from {@link #fromRecords} frees nothing
     * but the scratch for its filter pages, so it reports 0.
     */
    @VisibleForTesting
    long buildPeakBytes()
    {
        return buildPeakBytes;
    }

    /**
     * Computes hashes for {@code keyBlocks[offset .. offset + count)} into {@code hashes[0 .. count)}.
     */
    public void hashKeys(Block[] keyBlocks, int offset, int count, long[] hashes)
    {
        format.hashKeys(keyBlocks, offset, count, hashes);
    }

    /**
     * Probes {@code count} non-null probe positions starting at {@code start} in {@code positions},
     * {@code hashes}, and optional {@code bigintKeys}. For each hit, writes {@code rowTag | buildRow}
     * for the first matching build row into {@code result[positions[i]]}; callers must pre-fill
     * {@code result} with {@link #NO_ROW}.
     * <p>
     * Per build driver, rows with equal keys come out in arrival order when unsorted, or in
     * ascending sort-column order when a sort channel is configured (with NULL and NaN sort
     * values omitted from continuation chains). Order across multiple build drivers is
     * unspecified, as with stock's {@code LookupSource}.
     */
    public void probeBatch(
            Block[] keyBlocks,
            int[] positions,
            long[] hashes,
            @Nullable long[] bigintKeys,
            int start,
            int count,
            long rowTag,
            long[] result,
            ProbeScratch scratch)
    {
        probeBatch(keyBlocks, positions, hashes, bigintKeys, start, count, rowTag, result, null, scratch);
    }

    /**
     * Like {@link #probeBatch(Block[], int[], long[], long[], int, int, long, long[], ProbeScratch)},
     * optionally capturing each matched row's 4-byte packed variable-width pointer into
     * {@code packedPointers[positions[i]]} while the build record cache line is hot.
     */
    public void probeBatch(
            Block[] keyBlocks,
            int[] positions,
            long[] hashes,
            @Nullable long[] bigintKeys,
            int start,
            int count,
            long rowTag,
            long[] result,
            @Nullable int[] packedPointers,
            ProbeScratch scratch)
    {
        checkNotReleased();
        if (nonNullRowCount == 0 || count == 0) {
            return;
        }
        int end = start + count;
        boolean bigintKey = format.bigintKey();
        boolean intKey = format.intKey();
        int[] captured = packedPointers != null && format.variableWidth() && !format.widePointer() ? packedPointers : null;
        for (int batchStart = start; batchStart < end; batchStart += BATCH_SIZE) {
            int batchCount = min(BATCH_SIZE, end - batchStart);
            if (bigintKey) {
                probeBigint(keyBlocks, bigintKeys, positions, hashes, batchStart, batchCount, rowTag, result, captured, scratch);
            }
            else if (intKey) {
                probeInt(keyBlocks[0], positions, hashes, batchStart, batchCount, rowTag, result, captured, scratch);
            }
            else {
                probeGeneric(keyBlocks, positions, hashes, batchStart, batchCount, rowTag, result, captured, scratch);
            }
        }
    }

    private void probeBigint(
            Block[] keyBlocks,
            @Nullable long[] keys,
            int[] positions,
            long[] hashes,
            int base,
            int live,
            long rowTag,
            long[] result,
            @Nullable int[] packedPointers,
            ProbeScratch scratch)
    {
        int candidateCount = probeDirectory(hashes, base, live, scratch);
        if (candidateCount == 0) {
            return;
        }

        byte[][] slabs = records.slabs();
        int shift = records.shift();
        int mask = records.mask();
        int recordSize = records.recordSize();
        int keyOffset = format.bigintKeyOffset();
        long[][] continuations = this.continuations;
        int pointerOffset = format.variableWidthPointerOffset();
        long[] entries = scratch.directoryEntries;
        int[] candidates = scratch.candidates;
        int[] starts = scratch.slotStarts;
        long[] firstKeys = scratch.firstKeys;
        int[] firstPointers = scratch.firstPointers;
        if (packedPointers != null) {
            for (int k = 0; k < candidateCount; k++) {
                int row = starts[k];
                byte[] slab = slabs[row >>> shift];
                int offset = (row & mask) * recordSize;
                firstKeys[k] = (long) LONG_HANDLE.get(slab, offset + keyOffset);
                firstPointers[k] = (int) INT_HANDLE.get(slab, offset + pointerOffset);
            }
        }
        else {
            for (int k = 0; k < candidateCount; k++) {
                int row = starts[k];
                firstKeys[k] = (long) LONG_HANDLE.get(slabs[row >>> shift], (row & mask) * recordSize + keyOffset);
            }
        }
        if (keys == null && keyBlocks[0] instanceof LongArrayBlock longBlock) {
            long[] rawValues = longBlock.getRawValues();
            int rawOffset = longBlock.getRawValuesOffset();
            if (packedPointers != null) {
                for (int k = 0; k < candidateCount; k++) {
                    int i = candidates[k];
                    int position = positions[base + i];
                    long key = rawValues[rawOffset + position];
                    int start = starts[k];
                    if (firstKeys[k] == key) {
                        result[position] = rowTag | start;
                        packedPointers[position] = firstPointers[k];
                        continue;
                    }
                    matchBigintCollision(continuations, slabs, shift, mask, recordSize, keyOffset, pointerOffset, start, (int) (entries[i] >>> 32), key, rowTag, position, result, packedPointers);
                }
                return;
            }
            for (int k = 0; k < candidateCount; k++) {
                int i = candidates[k];
                int position = positions[base + i];
                long key = rawValues[rawOffset + position];
                int start = starts[k];
                if (firstKeys[k] == key) {
                    result[position] = rowTag | start;
                    continue;
                }
                matchBigintCollision(continuations, slabs, shift, mask, recordSize, keyOffset, pointerOffset, start, (int) (entries[i] >>> 32), key, rowTag, position, result, null);
            }
            return;
        }
        long[] candidateKeys = scratch.keys;
        if (keys != null) {
            for (int k = 0; k < candidateCount; k++) {
                candidateKeys[k] = keys[base + candidates[k]];
            }
        }
        else if (keyBlocks[0] instanceof DictionaryBlock dictionaryBlock && dictionaryBlock.getDictionary() instanceof LongArrayBlock longDictionary) {
            long[] rawValues = longDictionary.getRawValues();
            int rawOffset = longDictionary.getRawValuesOffset();
            int[] rawIds = dictionaryBlock.getRawIds();
            int idsOffset = dictionaryBlock.getRawIdsOffset();
            for (int k = 0; k < candidateCount; k++) {
                candidateKeys[k] = rawValues[rawOffset + rawIds[idsOffset + positions[base + candidates[k]]]];
            }
        }
        else {
            Block keyBlock = keyBlocks[0];
            for (int k = 0; k < candidateCount; k++) {
                candidateKeys[k] = BIGINT.getLong(keyBlock, positions[base + candidates[k]]);
            }
        }
        for (int k = 0; k < candidateCount; k++) {
            int i = candidates[k];
            int position = positions[base + i];
            long key = candidateKeys[k];
            int start = starts[k];
            if (firstKeys[k] == key) {
                result[position] = rowTag | start;
                if (packedPointers != null) {
                    packedPointers[position] = firstPointers[k];
                }
                continue;
            }
            matchBigintCollision(continuations, slabs, shift, mask, recordSize, keyOffset, pointerOffset, start, (int) (entries[i] >>> 32), key, rowTag, position, result, packedPointers);
        }
    }

    private static void matchBigintCollision(
            @Nullable long[][] continuations,
            byte[][] slabs,
            int shift,
            int mask,
            int recordSize,
            int keyOffset,
            int pointerOffset,
            int mismatchedRow,
            int endRow,
            long key,
            long rowTag,
            int position,
            long[] result,
            @Nullable int[] packedPointers)
    {
        // rows with the mismatched row's key cannot match either
        int row = nextGroupStart(continuations, mismatchedRow);
        while (row < endRow) {
            byte[] slab = slabs[row >>> shift];
            int offset = (row & mask) * recordSize;
            if ((long) LONG_HANDLE.get(slab, offset + keyOffset) == key) {
                result[position] = rowTag | row;
                if (packedPointers != null) {
                    packedPointers[position] = (int) INT_HANDLE.get(slab, offset + pointerOffset);
                }
                return;
            }
            row = nextGroupStart(continuations, row);
        }
    }

    private void probeInt(
            Block keyBlock,
            int[] positions,
            long[] hashes,
            int base,
            int live,
            long rowTag,
            long[] result,
            @Nullable int[] packedPointers,
            ProbeScratch scratch)
    {
        int candidateCount = probeDirectory(hashes, base, live, scratch);
        if (candidateCount == 0) {
            return;
        }

        byte[][] slabs = records.slabs();
        int shift = records.shift();
        int mask = records.mask();
        int recordSize = records.recordSize();
        int keyOffset = format.intKeyOffset();
        int pointerOffset = format.variableWidthPointerOffset();
        long[] entries = scratch.directoryEntries;
        int[] candidates = scratch.candidates;
        int[] starts = scratch.slotStarts;
        long[] firstKeys = scratch.firstKeys;
        int[] firstPointers = scratch.firstPointers;
        if (packedPointers != null) {
            for (int k = 0; k < candidateCount; k++) {
                int row = starts[k];
                byte[] slab = slabs[row >>> shift];
                int offset = (row & mask) * recordSize;
                firstKeys[k] = (int) INT_HANDLE.get(slab, offset + keyOffset);
                firstPointers[k] = (int) INT_HANDLE.get(slab, offset + pointerOffset);
            }
        }
        else {
            for (int k = 0; k < candidateCount; k++) {
                int row = starts[k];
                firstKeys[k] = (int) INT_HANDLE.get(slabs[row >>> shift], (row & mask) * recordSize + keyOffset);
            }
        }
        long[] candidateKeys = scratch.keys;
        if (keyBlock instanceof IntArrayBlock intBlock) {
            int[] rawValues = intBlock.getRawValues();
            int rawOffset = intBlock.getRawValuesOffset();
            for (int k = 0; k < candidateCount; k++) {
                candidateKeys[k] = rawValues[rawOffset + positions[base + candidates[k]]];
            }
        }
        else if (keyBlock instanceof DictionaryBlock dictionaryBlock && dictionaryBlock.getDictionary() instanceof IntArrayBlock intDictionary) {
            int[] rawValues = intDictionary.getRawValues();
            int rawOffset = intDictionary.getRawValuesOffset();
            int[] rawIds = dictionaryBlock.getRawIds();
            int idsOffset = dictionaryBlock.getRawIdsOffset();
            for (int k = 0; k < candidateCount; k++) {
                candidateKeys[k] = rawValues[rawOffset + rawIds[idsOffset + positions[base + candidates[k]]]];
            }
        }
        else {
            for (int k = 0; k < candidateCount; k++) {
                candidateKeys[k] = INTEGER.getInt(keyBlock, positions[base + candidates[k]]);
            }
        }
        for (int k = 0; k < candidateCount; k++) {
            int i = candidates[k];
            int position = positions[base + i];
            long key = candidateKeys[k];
            int start = starts[k];
            if (firstKeys[k] == key) {
                result[position] = rowTag | start;
                if (packedPointers != null) {
                    packedPointers[position] = firstPointers[k];
                }
                continue;
            }
            matchIntCollision(slabs, shift, mask, recordSize, keyOffset, pointerOffset, start + 1, (int) (entries[i] >>> 32), (int) key, rowTag, position, result, packedPointers);
        }
    }

    private static void matchIntCollision(
            byte[][] slabs,
            int shift,
            int mask,
            int recordSize,
            int keyOffset,
            int pointerOffset,
            int fromRow,
            int endRow,
            int key,
            long rowTag,
            int position,
            long[] result,
            @Nullable int[] packedPointers)
    {
        for (int row = fromRow; row < endRow; row++) {
            byte[] slab = slabs[row >>> shift];
            int offset = (row & mask) * recordSize;
            if ((int) INT_HANDLE.get(slab, offset + keyOffset) == key) {
                result[position] = rowTag | row;
                if (packedPointers != null) {
                    packedPointers[position] = (int) INT_HANDLE.get(slab, offset + pointerOffset);
                }
                return;
            }
        }
    }

    private void probeGeneric(
            Block[] blocks,
            int[] positions,
            long[] hashes,
            int base,
            int live,
            long rowTag,
            long[] result,
            @Nullable int[] packedPointers,
            ProbeScratch scratch)
    {
        int candidateCount = probeDirectory(hashes, base, live, scratch);
        if (candidateCount == 0) {
            return;
        }

        byte[][] slabs = records.slabs();
        int shift = records.shift();
        int mask = records.mask();
        int recordSize = records.recordSize();
        int hashFieldOffset = this.hashFieldOffset;
        long[][] continuations = this.continuations;
        int pointerOffset = format.variableWidthPointerOffset();
        long[] entries = scratch.directoryEntries;
        int[] candidates = scratch.candidates;
        int[] starts = scratch.slotStarts;
        for (int k = 0; k < candidateCount; k++) {
            int i = candidates[k];
            int position = positions[base + i];
            int hash31 = (int) hashes[base + i] & HASH31_MASK;
            int end = (int) (entries[i] >>> 32);
            int row = starts[k];
            while (row < end) {
                byte[] slab = slabs[row >>> shift];
                int recordOffset = (row & mask) * recordSize;
                if ((((int) INT_HANDLE.get(slab, recordOffset + hashFieldOffset)) & HASH31_MASK) == hash31 &&
                        format.keyEquals(slab, recordOffset, variableData, blocks, position)) {
                    result[position] = rowTag | row;
                    if (packedPointers != null) {
                        packedPointers[position] = (int) INT_HANDLE.get(slab, recordOffset + pointerOffset);
                    }
                    break;
                }
                row = nextGroupStart(continuations, row);
            }
        }
    }

    private int probeDirectory(long[] hashes, int base, int live, ProbeScratch scratch)
    {
        long[] entries = scratch.directoryEntries;
        long[][] directory = this.directory;
        int directoryShift = this.directoryShift;
        int routeBits = this.routeBits;
        int[] candidates = scratch.candidates;
        int[] starts = scratch.slotStarts;
        int candidateCount = 0;

        if (directory.length == 1) {
            long[] chunk = directory[0];
            for (int i = 0; i < live; i++) {
                int slot = (int) ((hashes[base + i] << routeBits) >>> directoryShift);
                entries[i] = chunk[slot + 1];
            }
            for (int i = 0; i < live; i++) {
                long hash = hashes[base + i];
                int tag = BLOOM_TAGS[(int) hash & BLOOM_TAG_MASK];
                if (((int) entries[i] & tag) == tag) {
                    int slot = (int) ((hash << routeBits) >>> directoryShift);
                    candidates[candidateCount] = i;
                    starts[candidateCount] = (int) (chunk[slot] >>> 32);
                    candidateCount++;
                }
            }
            return candidateCount;
        }

        for (int i = 0; i < live; i++) {
            int slot = (int) ((hashes[base + i] << routeBits) >>> directoryShift);
            entries[i] = directory[slot >>> DIRECTORY_CHUNK_SHIFT][(slot & DIRECTORY_CHUNK_MASK) + 1];
        }

        for (int i = 0; i < live; i++) {
            long hash = hashes[base + i];
            int tag = BLOOM_TAGS[(int) hash & BLOOM_TAG_MASK];
            if (((int) entries[i] & tag) == tag) {
                int slot = (int) ((hash << routeBits) >>> directoryShift);
                candidates[candidateCount] = i;
                starts[candidateCount] = (int) (directory[slot >>> DIRECTORY_CHUNK_SHIFT][slot & DIRECTORY_CHUNK_MASK] >>> 32);
                candidateCount++;
            }
        }
        return candidateCount;
    }

    /**
     * Next build row id with the same join key, or {@link #NO_ROW}. Preserves high-bit partition
     * tags from {@code row} and requires no per-cursor state.
     * <p>
     * Per build driver, rows with equal keys come out in arrival order when unsorted, or in
     * ascending sort-column order when sorted. Order across multiple build drivers is
     * unspecified, as with stock's {@code LookupSource}.
     */
    public long next(long row)
    {
        long[][] continuations = this.continuations;
        if (continuations == null) {
            checkNotReleased();
            return NO_ROW;
        }
        int localRow = (int) row;
        if (localRow >= nonNullRowCount) {
            return NO_ROW;
        }
        long word = continuations[localRow >>> CONTINUATION_CHUNK_SHIFT][(localRow & CONTINUATION_CHUNK_MASK) >>> 6];
        if ((word & (1L << localRow)) != 0) {
            return row + 1;
        }
        return NO_ROW;
    }

    /**
     * First row after the run of equal keys that {@code row} is in: the row after the next clear continuation bit,
     * found a word at a time, or the next row when no key has duplicates.
     */
    private static int nextGroupStart(@Nullable long[][] continuations, int row)
    {
        if (continuations == null) {
            return row + 1;
        }
        while (true) {
            // the shift takes the row's low 6 bits, so bit 0 is this row; the last row of a table has a clear bit
            long clear = ~continuations[row >>> CONTINUATION_CHUNK_SHIFT][(row & CONTINUATION_CHUNK_MASK) >>> 6] >>> row;
            if (clear != 0) {
                return row + Long.numberOfTrailingZeros(clear) + 1;
            }
            row = (row | 63) + 1;
        }
    }

    public void appendOutput(long[] rows, int offset, int count, BlockBuilder[] targets, GatherScratch scratch)
    {
        checkNotReleased();
        format.appendOutput(records, rows, offset, count, targets, variableData, scratch);
    }

    public void appendOutput(long row, BlockBuilder[] targets)
    {
        checkNotReleased();
        format.appendOutputRow(records, row, targets, variableData);
    }

    public void appendFilter(long[] rows, int offset, int count, BlockBuilder[] targets, GatherScratch scratch)
    {
        checkNotReleased();
        format.appendFilter(records, rows, offset, count, targets, variableData, scratch);
    }

    public void appendFilter(long row, BlockBuilder[] targets)
    {
        checkNotReleased();
        format.appendFilterRow(records, row, targets, variableData);
    }

    public void markMatched(long row)
    {
        checkNotReleased();
        checkState(matchedRows != null, "match tracking not enabled");
        matchedRows.mark((int) row);
    }

    public void markMatched(long[] rows, int offset, int count)
    {
        checkNotReleased();
        checkState(matchedRows != null, "match tracking not enabled");
        matchedRows.mark(rows, offset, count);
    }

    /**
     * Whether any build row (including trailing NULL-key rows) is unmatched. Caller must run after
     * all probe threads finish.
     */
    public boolean anyUnmatched()
    {
        checkNotReleased();
        checkState(matchedRows != null, "match tracking not enabled");
        return matchedRows.anyUnmarked();
    }

    /**
     * Writes up to {@code max} unmatched build row ids starting at {@code fromRow} (inclusive,
     * preserving its high-bit partition tag) into {@code out[0 .. written)} and returns the count
     * written. Covers trailing NULL-key rows. Caller must run after all probe threads finish.
     */
    public int unmatched(long fromRow, long[] out, int max)
    {
        checkNotReleased();
        checkState(matchedRows != null, "match tracking not enabled");
        long rowTag = fromRow & ROW_TAG_MASK;
        int start = (int) fromRow;
        checkArgument(start >= 0, "fromRow local index is negative: %s", start);
        return matchedRows.unmarked(start, rowTag, out, max);
    }

    @VisibleForTesting
    public int directoryRowCount(int fromSlot, int toSlot)
    {
        checkNotReleased();
        int capacity = indexCapacity();
        checkArgument(fromSlot >= 0 && fromSlot <= toSlot && toSlot <= capacity, "invalid slot range [%s, %s) for capacity %s", fromSlot, toSlot, capacity);
        if (fromSlot == toSlot) {
            return 0;
        }
        int start = fromSlot == 0 ? 0 : (int) (directory[(fromSlot - 1) >>> DIRECTORY_CHUNK_SHIFT][((fromSlot - 1) & DIRECTORY_CHUNK_MASK) + 1] >>> 32);
        int end = (int) (directory[(toSlot - 1) >>> DIRECTORY_CHUNK_SHIFT][((toSlot - 1) & DIRECTORY_CHUNK_MASK) + 1] >>> 32);
        return end - start;
    }

    /**
     * Drops all backing arrays; releasing again does nothing. The caller must wait until every thread that probes this
     * table, reads its rows or marks matches has finished, since none of them synchronizes with a release.
     */
    public void release()
    {
        if (released) {
            return;
        }
        released = true;
        records.release();
        variableData.release();
        if (matchedRows != null) {
            matchedRows.release();
        }
        directory = new long[0][];
        directoryRetainedSizeInBytes = 0;
        continuations = null;
        continuationsRetainedSizeInBytes = 0;
        groupEnds = null;
        groupEndsRetainedSizeInBytes = 0;
        filterPages = null;
        filterPagesRetainedSizeInBytes = 0;
    }

    void checkNotReleased()
    {
        checkState(!released, "table already released");
    }

    private record FilterPages(Page[] pages, long retainedSizeInBytes) {}

    @Nullable
    private static FilterPages buildFilterPages(
            JoinRowFormat format,
            FixedSizeRecords records,
            JoinVariableWidthData variableData,
            int nonNullRowCount)
    {
        int filterChannels = format.filterChannelCount();
        if (filterChannels == 0 || nonNullRowCount == 0) {
            return null;
        }
        int chunkCount = (int) ((nonNullRowCount + (long) FILTER_PAGE_MASK) >>> FILTER_PAGE_SHIFT);
        long retainedSizeInBytes = sizeOfObjectArray(chunkCount);
        Page[] pages = new Page[chunkCount];
        long[] tileRows = new long[min(FILTER_PAGE_SIZE, JoinRowFormat.TILE_ROWS)];
        GatherScratch scratch = new GatherScratch();
        for (int chunk = 0; chunk < chunkCount; chunk++) {
            int firstRow = chunk << FILTER_PAGE_SHIFT;
            int chunkRows = min(FILTER_PAGE_SIZE, nonNullRowCount - firstRow);
            BlockBuilder[] builders = format.createFilterBlockBuilders(records, firstRow, chunkRows);
            for (int offset = 0; offset < chunkRows; offset += tileRows.length) {
                int count = min(tileRows.length, chunkRows - offset);
                int base = firstRow + offset;
                for (int i = 0; i < count; i++) {
                    tileRows[i] = base + i;
                }
                format.appendFilter(records, tileRows, 0, count, builders, variableData, scratch);
            }
            Block[] blocks = new Block[filterChannels];
            for (int c = 0; c < filterChannels; c++) {
                Block block = builders[c].build();
                if (block.getRetainedSizeInBytes() > block.getSizeInBytes() + 256) {
                    block = block.copyRegion(0, chunkRows);
                }
                blocks[c] = block;
            }
            Page page = new Page(chunkRows, blocks);
            retainedSizeInBytes = addExact(retainedSizeInBytes, page.getRetainedSizeInBytes());
            pages[chunk] = page;
        }
        return new FilterPages(pages, retainedSizeInBytes);
    }

    private static void validateIndexCapacity(int indexCapacity)
    {
        checkArgument(
                indexCapacity >= 2 && Integer.bitCount(indexCapacity) == 1 && indexCapacity <= (1 << MAX_DIRECTORY_BITS),
                "invalid indexCapacity: %s",
                indexCapacity);
    }

    private static int directoryBits(long nonNullRowCount)
    {
        // Largest power of two slots with at least 0.75 rows per slot, keeping load in [0.75, 1.5).
        long slotTarget = max(2L, nonNullRowCount * 4L / 3);
        return min(MAX_DIRECTORY_BITS, 63 - Long.numberOfLeadingZeros(slotTarget));
    }

    /**
     * Bytes a record store holds for the join: its slab array and slabs, or none while it has no slabs. Like
     * {@link #variableDataBytes}, this leaves out the store object, so a builder that hands its rows on, and keeps an
     * empty store, holds nothing.
     */
    static long recordsBytes(FixedSizeRecords records)
    {
        return records.retainedSizeInBytes() - RECORDS_INSTANCE_SIZE;
    }

    /**
     * Bytes a variable-width store holds for the join: its chunk array and chunks, or none while it has no chunks. Like
     * {@link #recordsBytes}, this leaves out the store object, so a builder that hands its rows on, and keeps an empty
     * store, holds nothing.
     */
    static long variableDataBytes(JoinVariableWidthData variableData)
    {
        if (variableData.chunkCount() == 0) {
            return 0;
        }
        return variableData.getRetainedSizeBytes() - VARIABLE_DATA_INSTANCE_SIZE;
    }

    /**
     * Peak bytes {@code plan} adds to {@link #variableDataBytes} for {@code variableData}: the plan's peak, plus
     * {@link #EMPTY_CHUNK_ARRAY_BYTES} when the store is empty and the plan adds a chunk. That covers a first batch of
     * several chunks exactly, and overstates a first batch of one chunk by the empty array.
     */
    static long variableDataPeakBytes(JoinVariableWidthData variableData, JoinVariableWidthData.AppendPlan plan)
    {
        long peakBytes = plan.peakAdditionalBytes();
        if (variableData.chunkCount() == 0 && peakBytes > 0) {
            return addExact(peakBytes, EMPTY_CHUNK_ARRAY_BYTES);
        }
        return peakBytes;
    }

    @VisibleForTesting
    static long directoryRequiredBytes(int directorySize)
    {
        int chunkCount = max(1, directorySize >>> DIRECTORY_CHUNK_SHIFT);
        int chunkSlots = min(directorySize, DIRECTORY_CHUNK_SLOTS);
        long bytes = sizeOfObjectArray(chunkCount);
        long chunkBytes = sizeOfLongArray(chunkSlots + 1);
        return addExact(bytes, multiplyExact((long) chunkCount, chunkBytes));
    }

    @VisibleForTesting
    static long[][] allocateDirectory(int directorySize)
    {
        int chunkCount = max(1, directorySize >>> DIRECTORY_CHUNK_SHIFT);
        int chunkSlots = min(directorySize, DIRECTORY_CHUNK_SLOTS);
        long[][] directory = new long[chunkCount][];
        for (int chunk = 0; chunk < chunkCount; chunk++) {
            directory[chunk] = new long[chunkSlots + 1];
        }
        return directory;
    }

    @VisibleForTesting
    static long continuationsRequiredBytes(int nonNullRowCount)
    {
        if (nonNullRowCount == 0) {
            return 0;
        }
        int chunkCount = (int) ((nonNullRowCount + (long) CONTINUATION_CHUNK_MASK) >>> CONTINUATION_CHUNK_SHIFT);
        long bytes = sizeOfObjectArray(chunkCount);
        for (int chunkIndex = 0; chunkIndex < chunkCount; chunkIndex++) {
            int firstRow = chunkIndex << CONTINUATION_CHUNK_SHIFT;
            int words = (int) min(CONTINUATION_WORDS_PER_CHUNK, ((long) nonNullRowCount - firstRow + 63) >>> 6);
            bytes = addExact(bytes, sizeOfLongArray(words));
        }
        return bytes;
    }

    @VisibleForTesting
    static long[][] allocateContinuations(int nonNullRowCount)
    {
        int chunkCount = (int) ((nonNullRowCount + (long) CONTINUATION_CHUNK_MASK) >>> CONTINUATION_CHUNK_SHIFT);
        long[][] chunks = new long[chunkCount][];
        for (int chunkIndex = 0; chunkIndex < chunkCount; chunkIndex++) {
            int firstRow = chunkIndex << CONTINUATION_CHUNK_SHIFT;
            int words = (int) min(CONTINUATION_WORDS_PER_CHUNK, ((long) nonNullRowCount - firstRow + 63) >>> 6);
            chunks[chunkIndex] = new long[words];
        }
        return chunks;
    }

    private static long[][] buildContinuations(FixedSizeRecords records, int nonNullRowCount, int flagOffset)
    {
        long[][] chunks = allocateContinuations(nonNullRowCount);
        byte[][] slabs = records.slabs();
        int shift = records.shift();
        int mask = records.mask();
        int recordSize = records.recordSize();
        for (int row = 0; row < nonNullRowCount; row++) {
            if (slabs[row >>> shift][(row & mask) * recordSize + flagOffset] < 0) {
                chunks[row >>> CONTINUATION_CHUNK_SHIFT][(row & CONTINUATION_CHUNK_MASK) >>> 6] |= 1L << row;
            }
        }
        return chunks;
    }

    @VisibleForTesting
    static long groupEndsRequiredBytes(int nonNullRowCount)
    {
        if (nonNullRowCount == 0) {
            return 0;
        }
        int chunkCount = (int) ((nonNullRowCount + (long) GROUP_END_CHUNK_MASK) >>> GROUP_END_CHUNK_SHIFT);
        long bytes = sizeOfObjectArray(chunkCount);
        for (int chunkIndex = 0; chunkIndex < chunkCount; chunkIndex++) {
            int firstRow = chunkIndex << GROUP_END_CHUNK_SHIFT;
            int length = (int) min(GROUP_END_CHUNK_SIZE, (long) nonNullRowCount - firstRow);
            bytes = addExact(bytes, sizeOfIntArray(length));
        }
        return bytes;
    }

    @VisibleForTesting
    static int[][] allocateGroupEnds(int nonNullRowCount)
    {
        int chunkCount = (int) ((nonNullRowCount + (long) GROUP_END_CHUNK_MASK) >>> GROUP_END_CHUNK_SHIFT);
        int[][] chunks = new int[chunkCount][];
        for (int chunkIndex = 0; chunkIndex < chunkCount; chunkIndex++) {
            int firstRow = chunkIndex << GROUP_END_CHUNK_SHIFT;
            int length = (int) min(GROUP_END_CHUNK_SIZE, (long) nonNullRowCount - firstRow);
            chunks[chunkIndex] = new int[length];
        }
        return chunks;
    }

    private static int[][] buildGroupEnds(long[][] continuations, int nonNullRowCount)
    {
        int[][] groupEnds = allocateGroupEnds(nonNullRowCount);
        int row = 0;
        while (row < nonNullRowCount) {
            int start = row;
            while ((continuations[row >>> CONTINUATION_CHUNK_SHIFT][(row & CONTINUATION_CHUNK_MASK) >>> 6] & (1L << row)) != 0) {
                row++;
            }
            int end = row + 1;
            if (end - start > 1) {
                groupEnds[start >>> GROUP_END_CHUNK_SHIFT][start & GROUP_END_CHUNK_MASK] = end;
            }
            row = end;
        }
        return groupEnds;
    }

    private static long groupScratchBytes(int nonNullRowCount, int recordSize)
    {
        if (nonNullRowCount <= MAJORITY_GROUP_SLOT_THRESHOLD) {
            return 0;
        }
        int scratchRows = min(nonNullRowCount, max(1, MAX_GROUP_SCRATCH_BYTES / recordSize));
        return sizeOfByteArray(multiplyExact(scratchRows, recordSize));
    }

    // buildFilterPages holds a gather scratch until its last page is built; a table without filter pages takes none
    private static long filterScratchBytes(long filterPagesBytes)
    {
        if (filterPagesBytes == 0) {
            return 0;
        }
        return GatherScratch.retainedSizeInBytes();
    }

    private static long fixedRecordsBytesForRows(int recordSize, int expectedRows, int rowCount)
    {
        return new FixedSizeRecords(recordSize, expectedRows).bytesRequiredToAppend(rowCount);
    }

    public static final class Builder
    {
        // High 32 hash bits of each row, kept only for non-BIGINT keys, in 64 KiB chunks.
        private static final int HASH_CHUNK_SHIFT = 14;
        private static final int HASH_CHUNK_SIZE = 1 << HASH_CHUNK_SHIFT;
        private static final int HASH_CHUNK_MASK = HASH_CHUNK_SIZE - 1;
        private static final int[][] EMPTY_HASH_HIGHS = new int[0][];
        private static final long[] EMPTY_PAGE_HASHES = new long[0];

        // Rows are first split by the top hash bits, so each partition's directory and rows fit in cache.
        private static final int MAX_PARTITION_BITS = 8;
        // Builds whose fixed records fit in this many bytes skip the partition pass.
        static final long DEFAULT_DIRECT_SCATTER_BYTES = 8L * 1024 * 1024;

        private final int expectedRows;
        private final int routeBits;
        private final boolean bigintKey;
        private final int hashFieldOffset;
        private final int sortChannel;
        @Nullable
        private final TypeOperators typeOperators;
        private final long directScatterBytes;

        private JoinRowFormat format;
        @Nullable
        private JoinRowFormat compactFormat;
        private int overflowThreshold;
        private FixedSizeRecords records;
        @Nullable
        private FixedSizeRecords wideRecords;
        private int compactRowCount;
        private JoinVariableWidthData variableData;
        private int[][] hashHighs = EMPTY_HASH_HIGHS;
        private int hashHighsChunks;
        private long[] pageHashes = EMPTY_PAGE_HASHES;
        private int[] partitionCounts = new int[1 << MAX_PARTITION_BITS];
        private int nullKeyRowCount;
        private long filterVariableBytes;
        private boolean built;
        // Monotonic mutation counter invalidating cached StagingScratch plans across append, clear, and promotion
        private long stateEpoch;

        public Builder(
                FlatHashStrategyCompiler strategyCompiler,
                List<Type> buildTypes,
                List<Integer> keyChannels,
                int expectedRows,
                int routeBits)
        {
            this(strategyCompiler,
                    buildTypes,
                    keyChannels,
                    ImmutableList.of(),
                    IntStream.range(0, buildTypes.size()).boxed().toList(),
                    expectedRows,
                    routeBits,
                    WIDE_VAR_THRESHOLD,
                    MAX_PACKED_CHUNKS,
                    DEFAULT_DIRECT_SCATTER_BYTES);
        }

        public Builder(
                FlatHashStrategyCompiler strategyCompiler,
                List<Type> buildTypes,
                List<Integer> keyChannels,
                List<Integer> filterChannels,
                List<Integer> outputChannels,
                int expectedRows,
                int routeBits,
                int overflowThreshold)
        {
            this(strategyCompiler,
                    buildTypes,
                    keyChannels,
                    filterChannels,
                    outputChannels,
                    expectedRows,
                    routeBits,
                    overflowThreshold,
                    NO_SORT_CHANNEL,
                    null);
        }

        public Builder(
                FlatHashStrategyCompiler strategyCompiler,
                List<Type> buildTypes,
                List<Integer> keyChannels,
                List<Integer> filterChannels,
                List<Integer> outputChannels,
                int expectedRows,
                int routeBits,
                int overflowThreshold,
                int sortChannel,
                @Nullable TypeOperators typeOperators)
        {
            this(strategyCompiler,
                    buildTypes,
                    keyChannels,
                    filterChannels,
                    outputChannels,
                    expectedRows,
                    routeBits,
                    overflowThreshold,
                    sortChannel,
                    typeOperators,
                    MAX_PACKED_CHUNKS,
                    DEFAULT_DIRECT_SCATTER_BYTES);
        }

        @VisibleForTesting
        Builder(FlatHashStrategyCompiler strategyCompiler,
                List<Type> buildTypes,
                List<Integer> keyChannels,
                List<Integer> filterChannels,
                List<Integer> outputChannels,
                int expectedRows,
                int routeBits,
                int overflowThreshold,
                int maxPackedChunks,
                long directScatterBytes)
        {
            this(strategyCompiler,
                    buildTypes,
                    keyChannels,
                    filterChannels,
                    outputChannels,
                    expectedRows,
                    routeBits,
                    overflowThreshold,
                    NO_SORT_CHANNEL,
                    null,
                    maxPackedChunks,
                    directScatterBytes);
        }

        @VisibleForTesting
        Builder(FlatHashStrategyCompiler strategyCompiler,
                List<Type> buildTypes,
                List<Integer> keyChannels,
                List<Integer> filterChannels,
                List<Integer> outputChannels,
                int expectedRows,
                int routeBits,
                int overflowThreshold,
                int sortChannel,
                @Nullable TypeOperators typeOperators,
                int maxPackedChunks,
                long directScatterBytes)
        {
            requireNonNull(strategyCompiler, "strategyCompiler is null");
            requireNonNull(buildTypes, "buildTypes is null");
            requireNonNull(keyChannels, "keyChannels is null");
            requireNonNull(filterChannels, "filterChannels is null");
            requireNonNull(outputChannels, "outputChannels is null");
            checkArgument(expectedRows >= 0, "expectedRows is negative");
            checkArgument(routeBits >= 0 && routeBits <= 32, "routeBits (%s) out of range [0, 32]", routeBits);
            checkArgument(overflowThreshold >= 0, "overflowThreshold is negative");
            checkArgument(directScatterBytes >= 0, "directScatterBytes is negative");
            checkArgument(sortChannel == NO_SORT_CHANNEL || (sortChannel >= 0 && typeOperators != null), "sortChannel %s requires typeOperators", sortChannel);
            this.expectedRows = expectedRows;
            this.routeBits = routeBits;
            this.sortChannel = sortChannel;
            this.typeOperators = typeOperators;
            this.directScatterBytes = directScatterBytes;
            JoinRowFormat initialFormat = new JoinRowFormat(
                    strategyCompiler,
                    buildTypes,
                    keyChannels,
                    filterChannels,
                    outputChannels,
                    overflowThreshold == 0,
                    false);
            if (sortChannel >= 0) {
                // an output-only channel would move out of the record if a later page made the build overflow
                checkArgument(initialFormat.keyChannels().contains(sortChannel) || initialFormat.filterChannels().contains(sortChannel), "sortChannel %s is not a key or filter channel", sortChannel);
                checkArgument(JoinRowFormat.isScalarOrderable(buildTypes.get(sortChannel)), "sortChannel %s type is not scalar orderable", sortChannel);
            }
            this.bigintKey = initialFormat.bigintKey();
            this.hashFieldOffset = initialFormat.headerSize() - Integer.BYTES;
            this.format = initialFormat;
            this.overflowThreshold = initialFormat.hasOverflowableColumns() ? overflowThreshold : NEVER_OVERFLOW;
            this.records = new FixedSizeRecords(format.recordSize(), expectedRows);
            this.variableData = new JoinVariableWidthData(MAX_CHUNK_SIZE, maxPackedChunks);
        }

        public JoinRowFormat format()
        {
            return format;
        }

        public int rowCount()
        {
            return wideRecords == null ? records.rowCount() : compactRowCount + wideRecords.rowCount();
        }

        public int nonNullRowCount()
        {
            return rowCount() - nullKeyRowCount;
        }

        public long retainedSizeInBytes()
        {
            long pageHashBytes = pageHashes.length == 0 ? 0 : sizeOfLongArray(pageHashes.length);
            long wideBytes = wideRecords == null ? 0 : recordsBytes(wideRecords);
            return recordsBytes(records) + wideBytes + variableDataBytes(variableData) + hashHighsRetainedBytes() + pageHashBytes;
        }

        @VisibleForTesting
        long stateEpoch()
        {
            return stateEpoch;
        }

        @VisibleForTesting
        JoinVariableWidthData variableData()
        {
            return variableData;
        }

        /**
         * Sound upper bound on peak additional bytes {@link #addPage(Page)} will allocate, computed
         * without allocating any storage.
         */
        public long bytesToAdd(Page page)
        {
            return bytesToAdd(page, null, false);
        }

        /**
         * Like {@link #bytesToAdd(Page)}, caching the measured variable-width sizes and append plan
         * in {@code scratch} under this builder's current epoch for reuse by {@link #addPage(Page, StagingScratch)}.
         */
        public long bytesToAdd(Page page, @Nullable StagingScratch scratch)
        {
            return bytesToAdd(page, scratch, false);
        }

        /**
         * Like {@link #bytesToAdd(Page, StagingScratch)}; when {@code suppliedHashes} is true,
         * omits the builder's {@code pageHashes} scratch array because the caller passes
         * precomputed hashes to {@link #addPage(Page, long[], int, StagingScratch)}.
         */
        public long bytesToAdd(Page page, @Nullable StagingScratch scratch, boolean suppliedHashes)
        {
            checkState(!built, "already built");
            int positionCount = page.getPositionCount();
            if (positionCount == 0) {
                if (scratch != null) {
                    scratch.clearPage();
                }
                return 0;
            }
            JoinRowFormat effectiveFormat = format;
            boolean switchesOverflow = false;
            if (rowCount() == 0 && overflowThreshold > 0 && overflowThreshold < NEVER_OVERFLOW && format.hasOverflowableColumns()) {
                if (format.estimateRowWidth(page) > overflowThreshold) {
                    effectiveFormat = format.withOverflow();
                    switchesOverflow = true;
                }
            }
            boolean promotesWide = false;
            long varBytes = 0;
            boolean fitsPacked = true;
            int firstChunkSize = 0;
            boolean hasVariableSizes = false;
            if (effectiveFormat.variableWidth()) {
                int[] sizes;
                if (scratch != null && scratch.hasSizesFor(page, effectiveFormat)) {
                    sizes = scratch.entrySizes;
                }
                else {
                    if (scratch != null) {
                        scratch.clearPage();
                    }
                    Block[] columnBlocks = effectiveFormat.columnBlocks(page);
                    sizes = effectiveFormat.measureVariableSizes(columnBlocks, positionCount, scratch);
                }
                hasVariableSizes = true;
                JoinVariableWidthData.AppendPlan plan = variableData.planAppend(sizes, effectiveFormat.variableEntryBaseSize(), positionCount);
                varBytes = variableDataPeakBytes(variableData, plan);
                fitsPacked = plan.fitsPacked();
                firstChunkSize = plan.firstChunkSize();
                promotesWide = wideRecords == null && !effectiveFormat.widePointer() && !fitsPacked;
            }
            if (scratch != null) {
                scratch.prepare(page, effectiveFormat, this, stateEpoch, fitsPacked, firstChunkSize, hasVariableSizes);
            }
            JoinRowFormat writeFormat = promotesWide ? effectiveFormat.withWidePointer(true) : effectiveFormat;

            long fixedBytes;
            if (promotesWide) {
                int wideExpected = rowCount() == 0 ? expectedRows : max(positionCount, expectedRows - records.rowCount());
                fixedBytes = fixedRecordsBytesForRows(writeFormat.recordSize(), wideExpected, positionCount);
            }
            else if (switchesOverflow) {
                fixedBytes = fixedRecordsBytesForRows(writeFormat.recordSize(), expectedRows, positionCount);
            }
            else {
                fixedBytes = (wideRecords != null ? wideRecords : records).bytesRequiredToAppend(positionCount);
            }

            long hashBytes = bigintKey ? 0 : planHashHighs(rowCount() + positionCount).allocateBytes();
            long pageHashBytes = suppliedHashes || pageHashes.length >= positionCount ? 0 : sizeOfLongArray(positionCount);
            return addExact(addExact(fixedBytes, varBytes), addExact(hashBytes, pageHashBytes));
        }

        /**
         * Absolute peak bytes retained during {@link #build(boolean)}, including currently staged
         * records, Pass 2 temporaries, directory, continuation bitset, and (when {@code trackMatches}
         * is true) preallocated {@link MatchedRows}.
         */
        public long finalizePeakBytes(boolean trackMatches)
        {
            checkState(!built, "already built");
            int maxBucketRows = 0;
            for (int count : partitionCounts) {
                maxBucketRows = max(maxBucketRows, count);
            }
            long stagedFixedBytes = recordsBytes(records) + (wideRecords == null ? 0 : recordsBytes(wideRecords));
            return finalizePeakBytes(
                    format,
                    retainedSizeInBytes(),
                    stagedFixedBytes,
                    variableDataBytes(variableData),
                    filterVariableBytes,
                    hashHighsRetainedBytes(),
                    rowCount(),
                    nullKeyRowCount,
                    maxBucketRows,
                    trackMatches,
                    sortChannel >= 0,
                    directScatterBytes);
        }

        @VisibleForTesting
        long filterPagesUpperBoundBytes()
        {
            checkState(!built, "already built");
            return format.filterPagesUpperBoundBytes(rowCount() - nullKeyRowCount, filterVariableBytes, FILTER_PAGE_SHIFT);
        }

        /**
         * Absolute peak bytes retained while the staging segments {@code headers} describe are reloaded and finalized by
         * {@link #build(List, JoinRowFormat, int, int, boolean)}, from the headers alone, so a replayed
         * partition can reserve once before it reads any run.
         */
        public static long finalizePeakBytes(List<JoinSlabRunCodec.Header> headers, JoinRowFormat format, int maxPackedChunks, boolean trackMatches, boolean sorted)
        {
            return finalizePeakBytes(headers, format, maxPackedChunks, trackMatches, sorted, DEFAULT_DIRECT_SCATTER_BYTES);
        }

        @VisibleForTesting
        static long finalizePeakBytes(List<JoinSlabRunCodec.Header> headers, JoinRowFormat format, int maxPackedChunks, boolean trackMatches, long directScatterBytes)
        {
            return finalizePeakBytes(headers, format, maxPackedChunks, trackMatches, false, directScatterBytes);
        }

        @VisibleForTesting
        static long finalizePeakBytes(List<JoinSlabRunCodec.Header> headers, JoinRowFormat format, int maxPackedChunks, boolean trackMatches, boolean sorted, long directScatterBytes)
        {
            long allocatedBytes = 0;
            long recordBytes = 0;
            long chunkBytes = 0;
            long filterVariableBytes = 0;
            long hashBytes = 0;
            int rowCount = 0;
            int nullKeyRowCount = 0;
            long chunkCount = 0;
            boolean widePointer = false;
            for (JoinSlabRunCodec.Header header : headers) {
                checkArgument(header.kind() == JoinSlabRunCodec.Kind.STAGING, "not a staging segment: %s", header.kind());
                allocatedBytes = addExact(allocatedBytes, header.allocatedBytes());
                recordBytes = addExact(recordBytes, header.recordBytes());
                chunkBytes = addExact(chunkBytes, header.chunkBytes());
                filterVariableBytes = addExact(filterVariableBytes, header.filterBytes());
                if (!format.bigintKey()) {
                    // a reload derives the high hash bits again
                    hashBytes = addExact(hashBytes, hashHighsBytesForRows(header.rowCount()));
                }
                rowCount = addExact(rowCount, header.rowCount());
                nullKeyRowCount += header.nullKeyRowCount();
                chunkCount += header.chunkCount();
                widePointer |= header.widePointer();
            }
            JoinRowFormat finalFormat = format.withWidePointer(widePointer || chunkCount > maxPackedChunks);
            // the headers do not carry bucket sizes, so assume no single bucket bypasses buildPartitioned;
            // directPeak <= passAPeak always holds, so a skew bypass at runtime stays within this bound
            return finalizePeakBytes(finalFormat, allocatedBytes, recordBytes, chunkBytes, filterVariableBytes, hashBytes, rowCount, nullKeyRowCount, 0, trackMatches, sorted, directScatterBytes);
        }

        private static long finalizePeakBytes(
                JoinRowFormat format,
                long retainedBytes,
                long stagedFixedBytes,
                long chunkBytes,
                long filterVariableBytes,
                long hashBytes,
                int rowCount,
                int nullKeyRowCount,
                int maxBucketRows,
                boolean trackMatches,
                boolean sorted,
                long directScatterBytes)
        {
            int recordSize = format.recordSize();
            boolean bigintKey = format.bigintKey();
            int nonNullRows = rowCount - nullKeyRowCount;
            long stagedBytes = stagedFixedBytes + chunkBytes + hashBytes;
            long directoryBytes = directoryRequiredBytes(1 << directoryBits(nonNullRows));
            long targetBytes = fixedRecordsBytesForRows(recordSize, rowCount, rowCount);
            long continuationsBytes = continuationsRequiredBytes(nonNullRows);
            long groupEndsBytes = sorted ? groupEndsRequiredBytes(nonNullRows) : 0;
            long scratchBytes = groupScratchBytes(nonNullRows, recordSize);
            long matchedBytes = trackMatches ? MatchedRows.requiredBytes(rowCount) : 0;
            long filterPagesBytes = format.filterPagesUpperBoundBytes(nonNullRows, filterVariableBytes, FILTER_PAGE_SHIFT);

            long postScatterPeak = chunkBytes + directoryBytes + targetBytes + continuationsBytes + groupEndsBytes
                    + max(scratchBytes, addExact(matchedBytes, addExact(filterPagesBytes, filterScratchBytes(filterPagesBytes))));
            if ((long) nonNullRows * recordSize <= directScatterBytes
                    || (directScatterBytes > 0 && (long) (nonNullRows - maxBucketRows) * recordSize <= directScatterBytes)) {
                long directPeak = stagedBytes + directoryBytes + targetBytes;
                return max(max(retainedBytes, directPeak), postScatterPeak);
            }
            long intermediateHashBytes = bigintKey ? 0 : hashHighsBytesForRows(nonNullRows);
            long passAPeak = stagedBytes + directoryBytes + targetBytes + intermediateHashBytes;
            long passBPeak = chunkBytes + directoryBytes + targetBytes + intermediateHashBytes + targetBytes + continuationsBytes + groupEndsBytes + scratchBytes;
            return max(max(retainedBytes, max(passAPeak, passBPeak)), postScatterPeak);
        }

        /**
         * Stages a build page, computing key hashes into a reusable scratch array.
         * Callers budgeting with {@link #bytesToAdd(Page)} reserve ahead of this call.
         */
        public void addPage(Page page)
        {
            addPage(page, null);
        }

        /**
         * Like {@link #addPage(Page)}, reusing {@code scratch}'s tile buffers and (when this
         * builder's epoch still matches {@link #bytesToAdd(Page, StagingScratch)}) its measured
         * variable-width sizes and packed-pointer plan. Always clears transient page references
         * from {@code scratch} before returning.
         */
        public void addPage(Page page, @Nullable StagingScratch scratch)
        {
            try {
                checkState(!built, "already built");
                int positionCount = page.getPositionCount();
                if (positionCount == 0) {
                    return;
                }
                if (pageHashes.length < positionCount) {
                    pageHashes = new long[positionCount];
                }
                format.hashKeys(format.keyBlocks(page), 0, positionCount, pageHashes);
                addPage(page, pageHashes, 0, scratch);
            }
            finally {
                if (scratch != null) {
                    scratch.clearPage();
                }
            }
        }

        /**
         * Stages a build page using precomputed key hashes at {@code hashes[hashOffset ..)}, which must equal those of
         * {@link JoinKeyHasher#hashKeys} for every non-null key.
         */
        public void addPage(Page page, long[] hashes, int hashOffset)
        {
            addPage(page, hashes, hashOffset, null);
        }

        public void addPage(Page page, long[] hashes, int hashOffset, @Nullable StagingScratch scratch)
        {
            try {
                checkState(!built, "already built");
                int positionCount = page.getPositionCount();
                if (positionCount == 0) {
                    return;
                }
                // before anything changes, so a rejected page leaves the builder as it was
                checkFromIndexSize(hashOffset, positionCount, hashes.length);
                boolean planMatches = scratch != null && scratch.matchesBuilder(page, this, stateEpoch);
                decideOverflow(page);

                Block[] columnBlocks = format.columnBlocks(page);
                Block[] keyBlocks = format.keyBlocks(page);

                int[] precomputedSizes = null;
                int precomputedFirstChunkSize = -1;
                if (format.variableWidth()) {
                    if (planMatches && scratch.hasSizesFor(page, format)) {
                        precomputedSizes = scratch.entrySizes;
                        precomputedFirstChunkSize = scratch.preparedFirstChunkSize();
                        if (wideRecords == null && !format.widePointer() && !scratch.preparedFitsPacked()) {
                            promoteToWide(positionCount);
                        }
                    }
                    else {
                        if (scratch != null && scratch.hasSizesFor(page, format)) {
                            precomputedSizes = scratch.entrySizes;
                        }
                        else {
                            precomputedSizes = format.measureVariableSizes(columnBlocks, positionCount, scratch);
                        }
                        if (wideRecords == null && !format.widePointer()) {
                            JoinVariableWidthData.AppendPlan plan = variableData.planAppend(precomputedSizes, format.variableEntryBaseSize(), positionCount);
                            precomputedFirstChunkSize = plan.firstChunkSize();
                            if (!plan.fitsPacked()) {
                                promoteToWide(positionCount);
                            }
                        }
                    }
                }

                // Bump epoch before mutating the record stores so any concurrent/stale scratch plan is invalidated
                stateEpoch++;
                FixedSizeRecords activeRecords = wideRecords != null ? wideRecords : records;
                int globalFirstRow = rowCount();
                if (!bigintKey) {
                    ensureHashCapacity(globalFirstRow + positionCount);
                }
                int localFirstRow = activeRecords.appendRows(positionCount);

                // Count partitions before writing rows, so the hashes are read while still in cache from hashing
                boolean mayHaveNull = JoinRowFormat.mayHaveNull(keyBlocks);
                byte[][] slabs = activeRecords.slabs();
                int shift = activeRecords.shift();
                int mask = activeRecords.mask();
                int recordSize = activeRecords.recordSize();
                int[] partitionCounts = this.partitionCounts;
                if (!mayHaveNull && bigintKey) {
                    for (int position = 0; position < positionCount; position++) {
                        partitionCounts[(int) ((hashes[hashOffset + position] << routeBits) >>> (64 - MAX_PARTITION_BITS))]++;
                    }
                }
                else {
                    for (int position = 0; position < positionCount; position++) {
                        if (mayHaveNull && anyNull(keyBlocks, position)) {
                            nullKeyRowCount++;
                            continue;
                        }
                        long hash = hashes[hashOffset + position];
                        long slotHash = hash << routeBits;
                        if (!bigintKey) {
                            int localRow = localFirstRow + position;
                            int globalRow = globalFirstRow + position;
                            INT_HANDLE.set(slabs[localRow >>> shift], (localRow & mask) * recordSize + hashFieldOffset, (int) hash & HASH31_MASK);
                            hashHighs[globalRow >>> HASH_CHUNK_SHIFT][globalRow & HASH_CHUNK_MASK] = (int) (slotHash >>> 32);
                        }
                        partitionCounts[(int) (slotHash >>> (64 - MAX_PARTITION_BITS))]++;
                    }
                }

                format.writeRows(columnBlocks, positionCount, activeRecords, localFirstRow, variableData, precomputedSizes, precomputedFirstChunkSize, scratch);
                if (format.filterHasNonFixedWidth()) {
                    filterVariableBytes = addExact(filterVariableBytes, format.measureFilterLogicalBytes(columnBlocks, positionCount));
                }
            }
            finally {
                if (scratch != null) {
                    scratch.clearPage();
                }
            }
        }

        private void promoteToWide(int positionCount)
        {
            stateEpoch++;
            if (records.rowCount() == 0) {
                format = format.withWidePointer(true);
                records.release();
                records = new FixedSizeRecords(format.recordSize(), expectedRows);
            }
            else {
                compactFormat = format;
                compactRowCount = records.rowCount();
                format = format.withWidePointer(true);
                wideRecords = new FixedSizeRecords(format.recordSize(), max(positionCount, expectedRows - compactRowCount));
            }
        }

        /**
         * Drops all staged arrays and resets this builder to empty. The first page's
         * overflow decision stays, so rows staged after a spill share the layout of the spilled ones.
         */
        public void clear()
        {
            takeStagedRows().release();
            releasePageHashes();
            built = false;
        }

        /**
         * Takes the staged rows as a unit the caller owns, and leaves this builder empty as {@link #clear()} does, with
         * the same overflow decision, ready for more pages. Nothing is copied or released. The page hash scratch stays
         * with the builder.
         */
        public StagedRows detach()
        {
            checkState(!built, "already built");
            // the first page decides whether rows overflow, which fixes the layout every later unit must share
            checkState(rowCount() > 0, "cannot detach an empty builder");
            return takeStagedRows();
        }

        public UnchainedJoinTable build()
        {
            return build(false);
        }

        public UnchainedJoinTable build(boolean trackMatches)
        {
            checkState(!built, "already built");
            built = true;
            releasePageHashes();
            int maxPackedChunks = variableData.maxPackedChunks();
            StagedRows staged = takeStagedRows();
            try {
                return build(ImmutableList.of(staged), format, routeBits, maxPackedChunks, trackMatches, sortChannel, typeOperators, directScatterBytes);
            }
            catch (Throwable t) {
                staged.release();
                throw t;
            }
        }

        /**
         * Runs one Pass 2 over staged rows, in order, consuming them: rows a builder detached, or staging segments
         * reloaded by {@link JoinSlabRunCodec#readStaging}. Their chunks are concatenated and each segment's pointers
         * rebased; the table uses wide pointers when any segment does or the chunks together exceed
         * {@code maxPackedChunks}. Rows with equal keys keep the order of {@code staged}, then row order within each, so
         * rows spilled by one build driver keep its arrival order.
         * <p>
         * Once this returns, releasing the rows does nothing. If this throws, the caller releases each unit with
         * {@link StagedRows#release()}, which releases only what Pass 2 has not already consumed.
         */
        public static UnchainedJoinTable build(List<StagedRows> staged, JoinRowFormat format, int routeBits, int maxPackedChunks, boolean trackMatches)
        {
            return build(staged, format, routeBits, maxPackedChunks, trackMatches, NO_SORT_CHANNEL, null, DEFAULT_DIRECT_SCATTER_BYTES);
        }

        public static UnchainedJoinTable build(
                List<StagedRows> staged,
                JoinRowFormat format,
                int routeBits,
                int maxPackedChunks,
                boolean trackMatches,
                int sortChannel,
                @Nullable TypeOperators typeOperators)
        {
            return build(staged, format, routeBits, maxPackedChunks, trackMatches, sortChannel, typeOperators, DEFAULT_DIRECT_SCATTER_BYTES);
        }

        @VisibleForTesting
        static UnchainedJoinTable build(List<StagedRows> staged, JoinRowFormat format, int routeBits, int maxPackedChunks, boolean trackMatches, long directScatterBytes)
        {
            return build(staged, format, routeBits, maxPackedChunks, trackMatches, NO_SORT_CHANNEL, null, directScatterBytes);
        }

        @VisibleForTesting
        static UnchainedJoinTable build(
                List<StagedRows> staged,
                JoinRowFormat format,
                int routeBits,
                int maxPackedChunks,
                boolean trackMatches,
                int sortChannel,
                @Nullable TypeOperators typeOperators,
                long directScatterBytes)
        {
            return new Finalizer(staged, format, routeBits, maxPackedChunks, sortChannel, typeOperators, directScatterBytes).build(trackMatches);
        }

        /**
         * The staged record stores as Pass 2 segments sharing this builder's chunks and hash bits: one, or two after the switch
         * to wide pointers, the first carrying the counts of both.
         */
        private List<Segment> stagedSegments()
        {
            Segment first = new Segment(wideRecords == null ? format : compactFormat, records, variableData, nullKeyRowCount, filterVariableBytes, hashHighs, 0, partitionCounts);
            if (wideRecords == null) {
                return ImmutableList.of(first);
            }
            return ImmutableList.of(first, new Segment(format, wideRecords, variableData, 0, 0, hashHighs, compactRowCount, new int[partitionCounts.length]));
        }

        /**
         * Hands every staged array to a new unit and starts this builder over with empty ones, so no array is reachable
         * from both. The first page's overflow decision and the page hash scratch stay.
         */
        private StagedRows takeStagedRows()
        {
            stateEpoch++;
            StagedRows staged = new StagedRows(stagedSegments(), hashHighsRetainedBytes(), OptionalInt.of(routeBits));
            format = format.withWidePointer(false);
            compactFormat = null;
            records = new FixedSizeRecords(format.recordSize(), expectedRows);
            wideRecords = null;
            compactRowCount = 0;
            variableData = new JoinVariableWidthData(MAX_CHUNK_SIZE, variableData.maxPackedChunks());
            hashHighs = EMPTY_HASH_HIGHS;
            hashHighsChunks = 0;
            partitionCounts = new int[1 << MAX_PARTITION_BITS];
            nullKeyRowCount = 0;
            filterVariableBytes = 0;
            return staged;
        }

        private void decideOverflow(Page page)
        {
            if (overflowThreshold == 0 || overflowThreshold == NEVER_OVERFLOW) {
                return;
            }
            stateEpoch++;
            long rowWidth = format.estimateRowWidth(page);
            if (rowWidth > overflowThreshold && format.hasOverflowableColumns()) {
                format = format.withOverflow();
                records.release();
                records = new FixedSizeRecords(format.recordSize(), expectedRows);
                overflowThreshold = 0;
            }
            else {
                overflowThreshold = NEVER_OVERFLOW;
            }
        }

        private record HashHighsPlan(int neededChunks, int newLength, long allocateBytes) {}

        private HashHighsPlan planHashHighs(int targetRows)
        {
            int neededChunks = hashHighsChunksForRows(targetRows);
            if (neededChunks <= hashHighsChunks) {
                return new HashHighsPlan(neededChunks, hashHighs.length, 0);
            }
            boolean growArray = neededChunks > hashHighs.length;
            int newLength = growArray ? max(neededChunks, hashHighs.length * 2) : hashHighs.length;
            long allocateBytes = multiplyExact((long) (neededChunks - hashHighsChunks), sizeOfIntArray(HASH_CHUNK_SIZE));
            if (growArray) {
                allocateBytes = addExact(allocateBytes, sizeOfObjectArray(newLength));
            }
            return new HashHighsPlan(neededChunks, newLength, allocateBytes);
        }

        private long hashHighsRetainedBytes()
        {
            return hashHighsBytes(hashHighsChunks, hashHighs.length);
        }

        private static int hashHighsChunksForRows(int rows)
        {
            return (rows + HASH_CHUNK_MASK) >>> HASH_CHUNK_SHIFT;
        }

        /**
         * Bytes retained by {@code chunks} hash-bit chunks in a chunk array of {@code arrayLength}.
         */
        private static long hashHighsBytes(int chunks, int arrayLength)
        {
            if (arrayLength == 0) {
                return 0;
            }
            return addExact(multiplyExact((long) chunks, sizeOfIntArray(HASH_CHUNK_SIZE)), sizeOfObjectArray(arrayLength));
        }

        /**
         * Bytes retained by hash bits for {@code rows} rows in an exactly sized chunk array.
         */
        @VisibleForTesting
        static long hashHighsBytesForRows(int rows)
        {
            int chunks = hashHighsChunksForRows(rows);
            return hashHighsBytes(chunks, chunks);
        }

        /**
         * Hash bits for {@code rows} rows in an exactly sized chunk array, as {@link #hashHighsBytesForRows} counts them.
         */
        @VisibleForTesting
        static int[][] allocateHashHighs(int rows)
        {
            int[][] hashHighs = new int[hashHighsChunksForRows(rows)][];
            for (int chunk = 0; chunk < hashHighs.length; chunk++) {
                hashHighs[chunk] = new int[HASH_CHUNK_SIZE];
            }
            return hashHighs;
        }

        private void ensureHashCapacity(int rows)
        {
            HashHighsPlan plan = planHashHighs(rows);
            if (plan.allocateBytes() == 0) {
                return;
            }
            if (plan.newLength() > hashHighs.length) {
                hashHighs = Arrays.copyOf(hashHighs, plan.newLength());
            }
            for (int chunk = hashHighsChunks; chunk < plan.neededChunks(); chunk++) {
                hashHighs[chunk] = new int[HASH_CHUNK_SIZE];
            }
            hashHighsChunks = plan.neededChunks();
        }

        private void releasePageHashes()
        {
            pageHashes = EMPTY_PAGE_HASHES;
        }
    }

    /**
     * Staged rows a caller owns apart from any builder: the rows {@link Builder#detach()} took, or a staging segment
     * reloaded by {@link JoinSlabRunCodec#readStaging}. Detached rows are one segment, or two after a switch to wide
     * pointers, sharing one set of chunks and, for a non-BIGINT key, one set of high hash bits; reloaded rows are one
     * segment without hash bits. They retain their bytes until {@link #release()}, or until
     * {@link Builder#build(List, JoinRowFormat, int, int, boolean)} consumes them.
     */
    public static final class StagedRows
    {
        private List<Segment> segments;
        // retained by the shared hash bits
        private long hashHighsBytes;
        // the hash bits and bucket counts of detached rows leave out this many leading bits; reloaded rows have neither
        private final OptionalInt routeBits;

        private StagedRows(List<Segment> segments, long hashHighsBytes, OptionalInt routeBits)
        {
            this.segments = ImmutableList.copyOf(segments);
            checkArgument(this.segments.stream().allMatch(segment -> segment.variableData == this.segments.getFirst().variableData), "staged segments do not share their chunks");
            this.hashHighsBytes = hashHighsBytes;
            this.routeBits = requireNonNull(routeBits, "routeBits is null");
        }

        static StagedRows reloaded(JoinRowFormat format, FixedSizeRecords records, JoinVariableWidthData variableData, int nullKeyRowCount, long filterVariableBytes)
        {
            checkArgument(records.recordSize() == format.recordSize(), "records recordSize %s does not match format recordSize %s", records.recordSize(), format.recordSize());
            checkArgument(nullKeyRowCount >= 0 && nullKeyRowCount <= records.rowCount(), "invalid NULL-key row count %s for %s rows", nullKeyRowCount, records.rowCount());
            return new StagedRows(ImmutableList.of(new Segment(format, records, variableData, nullKeyRowCount, filterVariableBytes, null, 0, null)), 0, OptionalInt.empty());
        }

        /**
         * The segments in row order, empty once released or built.
         */
        List<Segment> segments()
        {
            return segments;
        }

        public int rowCount()
        {
            int rowCount = 0;
            for (Segment segment : segments) {
                rowCount = addExact(rowCount, segment.rowCount());
            }
            return rowCount;
        }

        /**
         * Bytes these rows retain, counting the shared chunks and hash bits once.
         */
        public long retainedSizeInBytes()
        {
            if (segments.isEmpty()) {
                return 0;
            }
            long bytes = addExact(variableDataBytes(segments.getFirst().variableData), hashHighsBytes);
            for (Segment segment : segments) {
                bytes = addExact(bytes, recordsBytes(segment.records));
            }
            return bytes;
        }

        /**
         * Drops rows that will not be built, releasing whatever Pass 2 has not consumed. Releasing again does nothing.
         */
        public void release()
        {
            for (Segment segment : segments) {
                segment.records.release();
                segment.variableData.release();
            }
            segments = ImmutableList.of();
            forgetHashHighsBytes();
        }

        private void forgetHashHighsBytes()
        {
            hashHighsBytes = 0;
        }
    }

    /**
     * Staged rows of one pointer width for Pass 2: a record store of a {@link Builder}, or a staging segment reloaded by
     * {@link JoinSlabRunCodec#readStaging}, whose high hash bits and bucket counts Pass 2 derives again from the keys
     * when needed (skipped for reloaded BIGINT builds on the plain-direct path).
     */
    static final class Segment
    {
        private final JoinRowFormat format;
        private final FixedSizeRecords records;
        private final JoinVariableWidthData variableData;
        private final int nullKeyRowCount;
        private final long filterVariableBytes;
        // high hash bits of a non-BIGINT key, indexed from hashRowBase; null until derived for a reloaded segment
        @Nullable
        private int[][] hashHighs;
        private final int hashRowBase;
        // non-null rows per top hash bucket; null until derived for a reloaded segment
        @Nullable
        private int[] partitionCounts;

        private Segment(
                JoinRowFormat format,
                FixedSizeRecords records,
                JoinVariableWidthData variableData,
                int nullKeyRowCount,
                long filterVariableBytes,
                @Nullable int[][] hashHighs,
                int hashRowBase,
                @Nullable int[] partitionCounts)
        {
            this.format = requireNonNull(format, "format is null");
            this.records = requireNonNull(records, "records is null");
            this.variableData = requireNonNull(variableData, "variableData is null");
            this.nullKeyRowCount = nullKeyRowCount;
            this.filterVariableBytes = filterVariableBytes;
            this.hashHighs = hashHighs;
            this.hashRowBase = hashRowBase;
            this.partitionCounts = partitionCounts;
        }

        JoinRowFormat format()
        {
            return format;
        }

        FixedSizeRecords records()
        {
            return records;
        }

        JoinVariableWidthData variableData()
        {
            return variableData;
        }

        int nullKeyRowCount()
        {
            return nullKeyRowCount;
        }

        long filterVariableBytes()
        {
            return filterVariableBytes;
        }

        int rowCount()
        {
            return records.rowCount();
        }
    }

    /**
     * Pass 2 over staged segments. It concatenates their chunks, counts rows per directory slot, scatters the records
     * into slot order (directly for cache-sized builds, else through a bucket-ordered intermediate) with each pointer
     * rebased by its segment's chunk base and widened as needed, groups equal keys under SQL {@code =}, and places
     * NULL-key rows after every slot. Staged records and hash bits are freed as they are consumed.
     */
    private static final class Finalizer
    {
        private final List<StagedRows> staged;
        private final List<Segment> segments;
        private final JoinRowFormat format;
        private final boolean bigintKey;
        private final int headerSize;
        private final int hashFieldOffset;
        private final int routeBits;
        private final int maxPackedChunks;
        private final long directScatterBytes;
        private final int rowCount;
        private final int nonNullRowCount;
        private final int[] chunkBases;
        private final int sortChannel;
        @Nullable
        private final SortColumn sortColumn;
        private JoinVariableWidthData variableData;
        @Nullable
        private JoinVariableWidthData combinedVariableData;
        @Nullable
        private long[][] continuations;
        private long continuationsBytes;
        @Nullable
        private int[][] groupEnds;
        private long groupEndsBytes;
        @Nullable
        private byte[] groupScratch;
        private int groupScratchCapacityRows;
        // Observation for tests, which nothing in production reads: notePeak() adds up what the build holds after each
        // allocation step, never per row, and the table reports the most as buildPeakBytes()
        private long derivedHashBytes;
        private long directoryBytes;
        @Nullable
        private FixedSizeRecords sampledIntermediate;
        private long intermediateHashBytes;
        @Nullable
        private FixedSizeRecords sampledTarget;
        private long peakBytes;

        private Finalizer(
                List<StagedRows> staged,
                JoinRowFormat format,
                int routeBits,
                int maxPackedChunks,
                int sortChannel,
                @Nullable TypeOperators typeOperators,
                long directScatterBytes)
        {
            checkArgument(routeBits >= 0 && routeBits <= 32, "routeBits (%s) out of range [0, 32]", routeBits);
            checkArgument(sortChannel == NO_SORT_CHANNEL || (sortChannel >= 0 && typeOperators != null), "sortChannel %s requires typeOperators", sortChannel);
            checkArgument(!staged.isEmpty(), "staged is empty");
            // released or built rows have no segments left, and building them would drop their rows silently
            checkArgument(staged.stream().noneMatch(rows -> rows.segments.isEmpty()), "staged rows were already released or built");
            checkArgument(ImmutableSet.copyOf(staged).size() == staged.size(), "the same staged rows are listed twice");
            checkArgument(staged.stream().allMatch(rows -> rows.routeBits.isEmpty() || rows.routeBits.orElseThrow() == routeBits), "staged rows were partitioned with other route bits than %s", routeBits);
            this.staged = ImmutableList.copyOf(staged);
            this.segments = this.staged.stream()
                    .flatMap(rows -> rows.segments.stream())
                    .collect(toImmutableList());
            this.routeBits = routeBits;
            this.maxPackedChunks = maxPackedChunks;
            this.directScatterBytes = directScatterBytes;

            int rowCount = 0;
            int nullKeyRowCount = 0;
            long chunkCount = 0;
            boolean widePointer = false;
            for (int i = 0; i < segments.size(); i++) {
                Segment segment = segments.get(i);
                rowCount = addExact(rowCount, segment.records.rowCount());
                nullKeyRowCount += segment.nullKeyRowCount;
                if (sourceIndex(i) == i) {
                    chunkCount += segment.variableData.chunkCount();
                }
                widePointer |= segment.format.widePointer();
            }
            this.format = format.withWidePointer(widePointer || chunkCount > maxPackedChunks);
            this.sortChannel = sortChannel;
            this.sortColumn = sortChannel >= 0 ? this.format.sortColumn(sortChannel, typeOperators) : null;
            this.bigintKey = this.format.bigintKey();
            this.headerSize = this.format.headerSize();
            this.hashFieldOffset = headerSize - Integer.BYTES;
            int fingerprint = JoinSlabRunCodec.fingerprint(this.format);
            for (Segment segment : segments) {
                checkArgument(JoinSlabRunCodec.fingerprint(segment.format.withWidePointer(this.format.widePointer())) == fingerprint, "segment has a different row format");
            }
            this.rowCount = rowCount;
            this.nonNullRowCount = rowCount - nullKeyRowCount;
            this.chunkBases = new int[segments.size()];
        }

        private UnchainedJoinTable build(boolean trackMatches)
        {
            int directoryBits = directoryBits(nonNullRowCount);
            int directorySize = 1 << directoryBits;

            FixedSizeRecords target = null;
            try {
                boolean plainDirect = (long) nonNullRowCount * format.recordSize() <= directScatterBytes;
                // Reloaded BIGINT builds on the plain-direct path never read partitionCounts or hashHighs
                int[] partitionCounts = bigintKey && plainDirect ? null : deriveHashes();
                variableData = combineVariableData();
                long[][] directory = allocateDirectory(directorySize);
                directoryBytes = directoryRequiredBytes(directorySize);
                notePeak(0);

                boolean direct = plainDirect;
                if (!direct && directScatterBytes > 0) {
                    int maxBucketRows = 0;
                    for (int count : partitionCounts) {
                        maxBucketRows = max(maxBucketRows, count);
                    }
                    direct = (long) (nonNullRowCount - maxBucketRows) * format.recordSize() <= directScatterBytes;
                }
                if (direct) {
                    target = buildDirect(directory, directoryBits);
                }
                else {
                    target = buildPartitioned(directory, directoryBits, partitionCounts);
                }
                for (int chunk = 1; chunk < directory.length; chunk++) {
                    directory[chunk][0] = directory[chunk - 1][DIRECTORY_CHUNK_SLOTS];
                }
                releaseStagedHashes();
                releaseGroupScratch();

                MatchedRows matchedRows = trackMatches ? MatchedRows.preallocate(rowCount) : null;
                long matchedBytes = matchedRows != null ? matchedRows.retainedSizeInBytes() : 0;
                notePeak(matchedBytes);
                // Build filter pages in final row order, after all grouping and per-group sorting
                FilterPages builtFilterPages = buildFilterPages(format, target, variableData, nonNullRowCount);
                Page[] filterPages = builtFilterPages != null ? builtFilterPages.pages() : null;
                long filterPagesBytes = builtFilterPages != null ? builtFilterPages.retainedSizeInBytes() : 0;
                notePeak(matchedBytes + filterPagesBytes + filterScratchBytes(filterPagesBytes));

                long[][] tableContinuations = continuations;
                long tableContinuationsBytes = continuationsBytes;
                continuations = null;
                continuationsBytes = 0;
                int[][] tableGroupEnds = groupEnds;
                long tableGroupEndsBytes = groupEndsBytes;
                groupEnds = null;
                groupEndsBytes = 0;
                UnchainedJoinTable table = new UnchainedJoinTable(
                        format,
                        target,
                        variableData,
                        directory,
                        directoryRequiredBytes(directorySize),
                        64 - directoryBits,
                        headerSize - 1,
                        tableContinuations,
                        tableContinuationsBytes,
                        sortChannel,
                        sortColumn,
                        tableGroupEnds,
                        tableGroupEndsBytes,
                        filterPages,
                        filterPagesBytes,
                        routeBits,
                        nonNullRowCount,
                        matchedRows,
                        peakBytes);
                // The table owns what is left of the staged rows, so releasing them does nothing
                for (StagedRows rows : staged) {
                    rows.segments = ImmutableList.of();
                }
                return table;
            }
            catch (Throwable t) {
                releaseGroupScratch();
                groupEnds = null;
                groupEndsBytes = 0;
                continuations = null;
                continuationsBytes = 0;
                if (target != null) {
                    target.release();
                }
                releaseStagedHashes();
                if (combinedVariableData != null) {
                    combinedVariableData.release();
                }
                throw t;
            }
        }

        /**
         * Derives the high hash bits and bucket counts of reloaded segments, which a spill does not keep, and returns the
         * bucket counts of every segment together.
         */
        private int[] deriveHashes()
        {
            int[] partitionCounts = new int[1 << Builder.MAX_PARTITION_BITS];
            for (Segment segment : segments) {
                if (segment.partitionCounts == null) {
                    deriveHashes(segment);
                }
                for (int bucket = 0; bucket < partitionCounts.length; bucket++) {
                    partitionCounts[bucket] += segment.partitionCounts[bucket];
                }
            }
            return partitionCounts;
        }

        private void deriveHashes(Segment segment)
        {
            FixedSizeRecords records = segment.records;
            int rows = records.rowCount();
            int[][] hashHighs = null;
            if (!bigintKey) {
                hashHighs = Builder.allocateHashHighs(rows);
                derivedHashBytes += Builder.hashHighsBytesForRows(rows);
                notePeak(0);
            }
            int[] partitionCounts = new int[1 << Builder.MAX_PARTITION_BITS];
            int keyOffset = segment.format.bigintKeyOffset();
            boolean hasNullKeys = nonNullRowCount < rowCount;
            for (int row = 0; row < rows; row++) {
                byte[] slab = records.slab(row);
                int recordOffset = records.offset(row);
                if (hasNullKeys && segment.format.isNullKeyRecord(slab, recordOffset)) {
                    continue;
                }
                long hash = bigintKey
                        ? murmurHash3((long) LONG_HANDLE.get(slab, recordOffset + keyOffset))
                        : segment.format.hashRecord(slab, recordOffset, segment.variableData);
                long slotHash = hash << routeBits;
                if (!bigintKey) {
                    hashHighs[row >>> Builder.HASH_CHUNK_SHIFT][row & Builder.HASH_CHUNK_MASK] = (int) (slotHash >>> 32);
                }
                partitionCounts[(int) (slotHash >>> (64 - Builder.MAX_PARTITION_BITS))]++;
            }
            segment.hashHighs = hashHighs;
            segment.partitionCounts = partitionCounts;
        }

        private void releaseStagedHashes()
        {
            for (Segment segment : segments) {
                segment.hashHighs = null;
            }
            for (StagedRows rows : staged) {
                rows.forgetHashHighsBytes();
            }
            derivedHashBytes = 0;
        }

        private void notePeak(long localBytes)
        {
            long bytes = localBytes + derivedHashBytes + directoryBytes + intermediateHashBytes + continuationsBytes + groupEndsBytes;
            for (StagedRows rows : staged) {
                bytes += rows.retainedSizeInBytes();
            }
            if (combinedVariableData != null) {
                bytes += variableDataBytes(combinedVariableData);
            }
            if (sampledIntermediate != null) {
                bytes += recordsBytes(sampledIntermediate);
            }
            if (sampledTarget != null) {
                bytes += recordsBytes(sampledTarget);
            }
            if (groupScratch != null) {
                bytes += sizeOfByteArray(groupScratch.length);
            }
            peakBytes = max(peakBytes, bytes);
        }

        /**
         * Index of the first segment sharing segment {@code index}'s chunks; a builder's two record stores share one.
         */
        private int sourceIndex(int index)
        {
            for (int i = 0; i < index; i++) {
                if (segments.get(i).variableData == segments.get(index).variableData) {
                    return i;
                }
            }
            return index;
        }

        /**
         * One variable-width store over every segment's chunks, in segment order; a segment's pointers are rebased by the chunks before
         * its own. A segment without chunks has only empty pointers and keeps base 0.
         */
        private JoinVariableWidthData combineVariableData()
        {
            int sourceCount = 0;
            int chunkCount = 0;
            int openChunkOffset = 0;
            JoinVariableWidthData last = null;
            for (int i = 0; i < segments.size(); i++) {
                int source = sourceIndex(i);
                if (source != i) {
                    chunkBases[i] = chunkBases[source];
                    continue;
                }
                sourceCount++;
                last = segments.get(i).variableData;
                if (last.chunkCount() > 0) {
                    chunkBases[i] = chunkCount;
                    chunkCount = addExact(chunkCount, last.chunkCount());
                    openChunkOffset = last.usedBytes(last.chunkCount() - 1);
                }
            }
            if (sourceCount == 1) {
                return last;
            }
            // The chunks move without a copy: each source hands its chunks to the combined store
            byte[][] chunks = new byte[chunkCount][];
            for (int i = 0; i < segments.size(); i++) {
                JoinVariableWidthData source = segments.get(i).variableData;
                if (sourceIndex(i) == i && source.chunkCount() > 0) {
                    System.arraycopy(source.chunks(), 0, chunks, chunkBases[i], source.chunkCount());
                }
            }
            JoinVariableWidthData combined = JoinVariableWidthData.fromChunks(chunks, openChunkOffset, MAX_CHUNK_SIZE, maxPackedChunks);
            // until the sources let go, the combined store adds only its chunk array
            notePeak(chunkCount == 0 ? 0 : sizeOfObjectArray(chunkCount));
            combinedVariableData = combined;
            for (int i = 0; i < segments.size(); i++) {
                if (sourceIndex(i) == i) {
                    segments.get(i).variableData.release();
                }
            }
            return combined;
        }

        private FixedSizeRecords buildDirect(long[][] directory, int directoryBits)
        {
            int targetRecordSize = format.recordSize();
            int directoryShift = 64 - directoryBits;
            FixedSizeRecords target = null;
            try {
                for (Segment segment : segments) {
                    countSegment(segment, directory, directoryBits, directoryShift);
                }

                toStartCursors(directory, 0, 1 << directoryBits, 0);

                target = new FixedSizeRecords(targetRecordSize, rowCount);
                target.appendRows(rowCount);
                sampledTarget = target;
                notePeak(0);

                int nullKeyRow = nonNullRowCount;
                for (int i = 0; i < segments.size(); i++) {
                    nullKeyRow = scatterSegmentDirect(segments.get(i), chunkBases[i], directory, directoryBits, directoryShift, target, nullKeyRow);
                }
                checkState(nullKeyRow == rowCount, "null key count mismatch");

                // Release staged hashes before groupSlots may allocate continuations or scratch
                releaseStagedHashes();
                groupSlots(target, directory, 0, 1 << directoryBits, 0);
                FixedSizeRecords result = target;
                target = null;
                return result;
            }
            catch (Throwable t) {
                if (target != null) {
                    target.release();
                }
                throw t;
            }
        }

        private void countSegment(Segment segment, long[][] directory, int directoryBits, int directoryShift)
        {
            FixedSizeRecords records = segment.records;
            JoinRowFormat rowFormat = segment.format;
            byte[][] slabs = records.slabs();
            int shift = records.shift();
            int rowsPerSlab = records.rowsPerSlab();
            int recordSize = records.recordSize();
            int sourceRowCount = records.rowCount();
            // Builder.stagedSegments puts the combined null count on the first segment after wide promotion
            boolean hasNullKeys = nonNullRowCount < rowCount;
            int keyOffset = rowFormat.bigintKeyOffset();
            int[][] rowHashHighs = segment.hashHighs;
            int hashRowBase = segment.hashRowBase;
            int hashHighShift = 32 - directoryBits;
            for (int slabIndex = 0; slabIndex < records.slabCount(); slabIndex++) {
                byte[] slab = slabs[slabIndex];
                int slabFirstRow = slabIndex << shift;
                int slabRows = min(rowsPerSlab, sourceRowCount - slabFirstRow);
                if (bigintKey && !hasNullKeys) {
                    for (int r = 0, recordOffset = 0; r < slabRows; r++, recordOffset += recordSize) {
                        long hash = murmurHash3((long) LONG_HANDLE.get(slab, recordOffset + keyOffset));
                        int slot = (int) ((hash << routeBits) >>> directoryShift);
                        recordDirectoryCount(directory, slot, (int) hash & BLOOM_TAG_MASK);
                    }
                }
                else {
                    int baseHashRow = hashRowBase + slabFirstRow;
                    for (int r = 0, recordOffset = 0; r < slabRows; r++, recordOffset += recordSize) {
                        if (hasNullKeys && rowFormat.isNullKeyRecord(slab, recordOffset)) {
                            continue;
                        }
                        if (bigintKey) {
                            long hash = murmurHash3((long) LONG_HANDLE.get(slab, recordOffset + keyOffset));
                            recordDirectoryCount(directory, (int) ((hash << routeBits) >>> directoryShift), (int) hash & BLOOM_TAG_MASK);
                        }
                        else {
                            int hashRow = baseHashRow + r;
                            int slot = rowHashHighs[hashRow >>> Builder.HASH_CHUNK_SHIFT][hashRow & Builder.HASH_CHUNK_MASK] >>> hashHighShift;
                            recordDirectoryCount(directory, slot, (int) INT_HANDLE.get(slab, recordOffset + hashFieldOffset) & BLOOM_TAG_MASK);
                        }
                    }
                }
            }
        }

        private int scatterSegmentDirect(
                Segment segment,
                int chunkBase,
                long[][] directory,
                int directoryBits,
                int directoryShift,
                FixedSizeRecords target,
                int nullKeyRow)
        {
            FixedSizeRecords source = segment.records;
            JoinRowFormat sourceFormat = segment.format;
            byte[][] slabs = source.slabs();
            int shift = source.shift();
            int rowsPerSlab = source.rowsPerSlab();
            int sourceRecordSize = source.recordSize();
            int sourceRowCount = source.rowCount();
            byte[][] targetSlabs = target.slabs();
            int targetShift = target.shift();
            int targetMask = target.mask();
            int targetRecordSize = target.recordSize();
            boolean hasNullKeys = nonNullRowCount < rowCount;
            boolean uniformCopy = chunkBase == 0 && sourceFormat.widePointer() == format.widePointer();
            int keyOffset = sourceFormat.bigintKeyOffset();
            int[][] hashHighs = segment.hashHighs;
            int hashRowBase = segment.hashRowBase;
            int hashHighShift = 32 - directoryBits;
            for (int slabIndex = 0; slabIndex < source.slabCount(); slabIndex++) {
                byte[] slab = slabs[slabIndex];
                int slabFirstRow = slabIndex << shift;
                int slabRows = min(rowsPerSlab, sourceRowCount - slabFirstRow);
                if (bigintKey && !hasNullKeys && uniformCopy) {
                    for (int r = 0, recordOffset = 0; r < slabRows; r++, recordOffset += sourceRecordSize) {
                        long hash = murmurHash3((long) LONG_HANDLE.get(slab, recordOffset + keyOffset));
                        int targetRow = claimRow(directory, (int) ((hash << routeBits) >>> directoryShift));
                        copyRecord(slab, recordOffset, targetSlabs[targetRow >>> targetShift], (targetRow & targetMask) * targetRecordSize, targetRecordSize);
                    }
                }
                else {
                    int baseHashRow = hashRowBase + slabFirstRow;
                    for (int r = 0, recordOffset = 0; r < slabRows; r++, recordOffset += sourceRecordSize) {
                        int targetRow;
                        if (hasNullKeys && sourceFormat.isNullKeyRecord(slab, recordOffset)) {
                            targetRow = nullKeyRow++;
                        }
                        else if (bigintKey) {
                            long hash = murmurHash3((long) LONG_HANDLE.get(slab, recordOffset + keyOffset));
                            targetRow = claimRow(directory, (int) ((hash << routeBits) >>> directoryShift));
                        }
                        else {
                            int hashRow = baseHashRow + r;
                            int slot = hashHighs[hashRow >>> Builder.HASH_CHUNK_SHIFT][hashRow & Builder.HASH_CHUNK_MASK] >>> hashHighShift;
                            targetRow = claimRow(directory, slot);
                        }
                        byte[] targetSlab = targetSlabs[targetRow >>> targetShift];
                        int targetOffset = (targetRow & targetMask) * targetRecordSize;
                        if (uniformCopy) {
                            copyRecord(slab, recordOffset, targetSlab, targetOffset, targetRecordSize);
                        }
                        else {
                            format.copyRecord(sourceFormat, slab, recordOffset, targetSlab, targetOffset, chunkBase);
                        }
                    }
                }
                source.releaseSlab(slabIndex);
            }
            source.release();
            return nullKeyRow;
        }

        private FixedSizeRecords buildPartitioned(long[][] directory, int directoryBits, int[] partitionCounts)
        {
            int targetRecordSize = format.recordSize();
            int directoryShift = 64 - directoryBits;
            int hashHighShift = 32 - directoryBits;
            int partitionBits = min(Builder.MAX_PARTITION_BITS, directoryBits);
            int partitionCount = 1 << partitionBits;
            int slotsPerPartition = (1 << directoryBits) >>> partitionBits;

            int[] partitionStarts = new int[partitionCount + 1];
            for (int bucket = 0; bucket < partitionCounts.length; bucket++) {
                partitionStarts[(bucket >>> (Builder.MAX_PARTITION_BITS - partitionBits)) + 1] += partitionCounts[bucket];
            }
            for (int partition = 0; partition < partitionCount; partition++) {
                partitionStarts[partition + 1] += partitionStarts[partition];
            }
            checkState(partitionStarts[partitionCount] == nonNullRowCount, "partition counts do not match non-null rows");

            FixedSizeRecords intermediate = new FixedSizeRecords(targetRecordSize, rowCount);
            int[][] intermediateHashHighs = null;
            FixedSizeRecords target = null;
            try {
                intermediate.appendRows(rowCount);
                sampledIntermediate = intermediate;
                notePeak(0);

                if (!bigintKey && nonNullRowCount > 0) {
                    intermediateHashHighs = Builder.allocateHashHighs(nonNullRowCount);
                    intermediateHashBytes = Builder.hashHighsBytesForRows(nonNullRowCount);
                    notePeak(0);
                }

                // Pass A: scatter staged records into cache-sized partitions in the final format
                int[] cursors = Arrays.copyOf(partitionStarts, partitionCount);
                int partitionShift = 64 - partitionBits;
                int nullKeyRow = nonNullRowCount;
                for (int i = 0; i < segments.size(); i++) {
                    nullKeyRow = scatterSegmentToIntermediate(
                            segments.get(i), chunkBases[i], intermediate, intermediateHashHighs, cursors, partitionBits, partitionShift, nullKeyRow);
                }
                checkState(nullKeyRow == rowCount, "null key count mismatch");
                releaseStagedHashes();

                // Pass B: finalize one partition at a time into the slot-ordered target records
                target = new FixedSizeRecords(targetRecordSize, rowCount);
                target.appendRows(rowCount);
                sampledTarget = target;
                notePeak(0);
                byte[][] intermediateSlabs = intermediate.slabs();
                int intShift = intermediate.shift();
                int intMask = intermediate.mask();
                byte[][] targetSlabs = target.slabs();
                int targetShift = target.shift();
                int targetMask = target.mask();
                int keyOffset = format.bigintKeyOffset();

                for (int partition = 0; partition < partitionCount; partition++) {
                    int partitionStart = partitionStarts[partition];
                    int partitionEnd = partitionStarts[partition + 1];
                    // [0, nonNullRowCount) contains only non-null keys
                    for (int row = partitionStart; row < partitionEnd; row++) {
                        byte[] slab = intermediateSlabs[row >>> intShift];
                        int recordOffset = (row & intMask) * targetRecordSize;
                        if (bigintKey) {
                            long hash = murmurHash3((long) LONG_HANDLE.get(slab, recordOffset + keyOffset));
                            recordDirectoryCount(directory, (int) ((hash << routeBits) >>> directoryShift), (int) hash & BLOOM_TAG_MASK);
                        }
                        else {
                            int slot = intermediateHashHighs[row >>> Builder.HASH_CHUNK_SHIFT][row & Builder.HASH_CHUNK_MASK] >>> hashHighShift;
                            recordDirectoryCount(directory, slot, (int) INT_HANDLE.get(slab, recordOffset + hashFieldOffset) & BLOOM_TAG_MASK);
                        }
                    }
                    int firstSlot = partition * slotsPerPartition;
                    toStartCursors(directory, firstSlot, firstSlot + slotsPerPartition, partitionStart);
                    for (int row = partitionStart; row < partitionEnd; row++) {
                        byte[] slab = intermediateSlabs[row >>> intShift];
                        int recordOffset = (row & intMask) * targetRecordSize;
                        int slot = bigintKey
                                ? (int) ((murmurHash3((long) LONG_HANDLE.get(slab, recordOffset + keyOffset)) << routeBits) >>> directoryShift)
                                : intermediateHashHighs[row >>> Builder.HASH_CHUNK_SHIFT][row & Builder.HASH_CHUNK_MASK] >>> hashHighShift;
                        int targetRow = claimRow(directory, slot);
                        copyRecord(slab, recordOffset, targetSlabs[targetRow >>> targetShift], (targetRow & targetMask) * targetRecordSize, targetRecordSize);
                    }
                    groupSlots(target, directory, firstSlot, firstSlot + slotsPerPartition, partitionStart);
                    for (int slabIndex = partitionStart >>> intShift; slabIndex < (partitionEnd >>> intShift) && partitionEnd < rowCount; slabIndex++) {
                        intermediate.releaseSlab(slabIndex);
                    }
                }
                for (int row = nonNullRowCount; row < rowCount; row++) {
                    copyRecord(
                            intermediateSlabs[row >>> intShift],
                            (row & intMask) * targetRecordSize,
                            targetSlabs[row >>> targetShift],
                            (row & targetMask) * targetRecordSize,
                            targetRecordSize);
                }
                intermediate.release();
                sampledIntermediate = null;
                intermediateHashBytes = 0;
                FixedSizeRecords result = target;
                target = null;
                return result;
            }
            catch (Throwable t) {
                if (target != null) {
                    target.release();
                }
                intermediate.release();
                throw t;
            }
        }

        private int scatterSegmentToIntermediate(
                Segment segment,
                int chunkBase,
                FixedSizeRecords intermediate,
                @Nullable int[][] intermediateHashHighs,
                int[] cursors,
                int partitionBits,
                int partitionShift,
                int nullKeyRow)
        {
            FixedSizeRecords source = segment.records;
            JoinRowFormat sourceFormat = segment.format;
            byte[][] slabs = source.slabs();
            int shift = source.shift();
            int rowsPerSlab = source.rowsPerSlab();
            int sourceRecordSize = source.recordSize();
            int sourceRowCount = source.rowCount();
            byte[][] intermediateSlabs = intermediate.slabs();
            int intShift = intermediate.shift();
            int intMask = intermediate.mask();
            int targetRecordSize = intermediate.recordSize();
            boolean hasNullKeys = nonNullRowCount < rowCount;
            boolean uniformCopy = chunkBase == 0 && sourceFormat.widePointer() == format.widePointer();
            int keyOffset = sourceFormat.bigintKeyOffset();
            int[][] hashHighs = segment.hashHighs;
            int hashRowBase = segment.hashRowBase;
            for (int slabIndex = 0; slabIndex < source.slabCount(); slabIndex++) {
                byte[] slab = slabs[slabIndex];
                int slabFirstRow = slabIndex << shift;
                int slabRows = min(rowsPerSlab, sourceRowCount - slabFirstRow);
                int baseHashRow = hashRowBase + slabFirstRow;
                for (int r = 0, recordOffset = 0; r < slabRows; r++, recordOffset += sourceRecordSize) {
                    int intermediateRow;
                    if (hasNullKeys && sourceFormat.isNullKeyRecord(slab, recordOffset)) {
                        intermediateRow = nullKeyRow++;
                    }
                    else if (bigintKey) {
                        long slotHash = murmurHash3((long) LONG_HANDLE.get(slab, recordOffset + keyOffset)) << routeBits;
                        intermediateRow = cursors[(int) (slotHash >>> partitionShift)]++;
                    }
                    else {
                        int hashRow = baseHashRow + r;
                        int hashHigh = hashHighs[hashRow >>> Builder.HASH_CHUNK_SHIFT][hashRow & Builder.HASH_CHUNK_MASK];
                        intermediateRow = cursors[hashHigh >>> (32 - partitionBits)]++;
                        intermediateHashHighs[intermediateRow >>> Builder.HASH_CHUNK_SHIFT][intermediateRow & Builder.HASH_CHUNK_MASK] = hashHigh;
                    }
                    byte[] targetSlab = intermediateSlabs[intermediateRow >>> intShift];
                    int targetOffset = (intermediateRow & intMask) * targetRecordSize;
                    if (uniformCopy) {
                        copyRecord(slab, recordOffset, targetSlab, targetOffset, targetRecordSize);
                    }
                    else {
                        format.copyRecord(sourceFormat, slab, recordOffset, targetSlab, targetOffset, chunkBase);
                    }
                }
                source.releaseSlab(slabIndex);
            }
            source.release();
            return nullKeyRow;
        }

        private static void recordDirectoryCount(long[][] directory, int slot, int tagIndex)
        {
            long[] chunk = directory[slot >>> DIRECTORY_CHUNK_SHIFT];
            int index = (slot & DIRECTORY_CHUNK_MASK) + 1;
            chunk[index] = (chunk[index] + (1L << 32)) | (BLOOM_TAGS[tagIndex] & 0xFFFF_FFFFL);
        }

        private static void toStartCursors(long[][] directory, int fromSlot, int toSlot, long firstRow)
        {
            long runningStart = firstRow;
            for (int slot = fromSlot; slot < toSlot; slot++) {
                long[] chunk = directory[slot >>> DIRECTORY_CHUNK_SHIFT];
                int index = (slot & DIRECTORY_CHUNK_MASK) + 1;
                long entry = chunk[index];
                chunk[index] = (runningStart << 32) | (entry & 0xFFFF_FFFFL);
                runningStart += entry >>> 32;
            }
        }

        private static int claimRow(long[][] directory, int slot)
        {
            long[] chunk = directory[slot >>> DIRECTORY_CHUNK_SHIFT];
            int index = (slot & DIRECTORY_CHUNK_MASK) + 1;
            long entry = chunk[index];
            chunk[index] = entry + (1L << 32);
            return (int) (entry >>> 32);
        }

        private void ensureContinuations()
        {
            if (continuations != null) {
                return;
            }
            continuationsBytes = continuationsRequiredBytes(nonNullRowCount);
            continuations = allocateContinuations(nonNullRowCount);
            notePeak(0);
        }

        private void recordGroupEnd(int leader, int nonNullEnd)
        {
            if (groupEnds == null) {
                groupEndsBytes = groupEndsRequiredBytes(nonNullRowCount);
                groupEnds = allocateGroupEnds(nonNullRowCount);
                notePeak(0);
            }
            groupEnds[leader >>> GROUP_END_CHUNK_SHIFT][leader & GROUP_END_CHUNK_MASK] = nonNullEnd;
        }

        // Partitions NULL/NaN sort values to [nonNullEnd, groupEnd), sorts [leader, nonNullEnd) ascending
        // with fastutil quickSort, and links continuations only across [leader, nonNullEnd - 1).
        // Trailing NULL/NaN rows stay in FixedSizeRecords so MatchedRows/UnmatchedScan emits them for RIGHT/FULL.
        private void finalizeKeyGroup(FixedSizeRecords target, int leader, int groupEnd, byte[] swap, int flagOffset)
        {
            if (sortColumn == null) {
                markContinuationRange(target, leader, groupEnd - 1, flagOffset);
                return;
            }
            byte[][] slabs = target.slabs();
            int shift = target.shift();
            int mask = target.mask();
            int recordSize = target.recordSize();
            int left = leader;
            int right = groupEnd;
            while (left < right) {
                if (sortColumn.isNullOrNaN(slabs[left >>> shift], (left & mask) * recordSize, variableData)) {
                    right--;
                    if (left < right) {
                        swapRecords(slabs, shift, mask, recordSize, left, right, swap);
                    }
                }
                else {
                    left++;
                }
            }
            int nonNullEnd = right;
            if (nonNullEnd - leader <= 1) {
                return;
            }
            IntComparator comparator = (a, b) -> sortColumn.compareNonNull(
                    slabs[a >>> shift],
                    (a & mask) * recordSize,
                    slabs[b >>> shift],
                    (b & mask) * recordSize,
                    variableData);
            Swapper swapper = (a, b) -> swapRecords(slabs, shift, mask, recordSize, a, b, swap);
            it.unimi.dsi.fastutil.Arrays.quickSort(leader, nonNullEnd, comparator, swapper);
            markContinuationRange(target, leader, nonNullEnd - 1, flagOffset);
            recordGroupEnd(leader, nonNullEnd);
        }

        private static void swapRecords(byte[][] slabs, int shift, int mask, int recordSize, int left, int right, byte[] swap)
        {
            byte[] leftSlab = slabs[left >>> shift];
            int leftOffset = (left & mask) * recordSize;
            byte[] rightSlab = slabs[right >>> shift];
            int rightOffset = (right & mask) * recordSize;
            copyRecord(leftSlab, leftOffset, swap, 0, recordSize);
            copyRecord(rightSlab, rightOffset, leftSlab, leftOffset, recordSize);
            copyRecord(swap, 0, rightSlab, rightOffset, recordSize);
        }

        private byte[] ensureGroupScratch()
        {
            if (groupScratch != null) {
                return groupScratch;
            }
            int recordSize = format.recordSize();
            int scratchRows = min(nonNullRowCount, max(1, MAX_GROUP_SCRATCH_BYTES / recordSize));
            int scratchLength = multiplyExact(scratchRows, recordSize);
            groupScratchCapacityRows = scratchRows;
            groupScratch = new byte[scratchLength];
            notePeak(0);
            return groupScratch;
        }

        private void releaseGroupScratch()
        {
            groupScratch = null;
            groupScratchCapacityRows = 0;
        }

        private void markContinuation(FixedSizeRecords target, int row, int flagOffset)
        {
            ensureContinuations();
            target.slab(row)[target.offset(row) + flagOffset] |= CONTINUATION_FLAG;
            continuations[row >>> CONTINUATION_CHUNK_SHIFT][(row & CONTINUATION_CHUNK_MASK) >>> 6] |= 1L << row;
        }

        private void markContinuationRange(FixedSizeRecords target, int from, int to, int flagOffset)
        {
            if (from >= to) {
                return;
            }
            if (to - from == 1) {
                markContinuation(target, from, flagOffset);
                return;
            }
            ensureContinuations();
            byte[][] slabs = target.slabs();
            int shift = target.shift();
            int mask = target.mask();
            int recordSize = target.recordSize();
            int row = from;
            while (row < to) {
                int slabIndex = row >>> shift;
                int slabEnd = min(to, (slabIndex + 1) << shift);
                byte[] slab = slabs[slabIndex];
                for (int offset = (row & mask) * recordSize + flagOffset, endOffset = offset + (slabEnd - row) * recordSize;
                        offset < endOffset;
                        offset += recordSize) {
                    slab[offset] |= CONTINUATION_FLAG;
                }
                row = slabEnd;
            }
            // Bulk-set bits [from, to) in continuations word-at-a-time
            row = from;
            while (row < to) {
                int chunkIndex = row >>> CONTINUATION_CHUNK_SHIFT;
                int chunkEnd = min(to, (chunkIndex + 1) << CONTINUATION_CHUNK_SHIFT);
                long[] words = continuations[chunkIndex];
                int bit = row & CONTINUATION_CHUNK_MASK;
                int endBit = ((chunkEnd - 1) & CONTINUATION_CHUNK_MASK) + 1;
                int word = bit >>> 6;
                int endWord = (endBit - 1) >>> 6;
                long firstMask = -1L << bit;
                long lastMask = -1L >>> -endBit;
                if (word == endWord) {
                    words[word] |= firstMask & lastMask;
                }
                else {
                    words[word] |= firstMask;
                    Arrays.fill(words, word + 1, endWord, -1L);
                    words[endWord] |= lastMask;
                }
                row = chunkEnd;
            }
        }

        private void groupSlots(FixedSizeRecords target, long[][] directory, int fromSlot, int toSlot, int firstRow)
        {
            int recordSize = target.recordSize();
            byte[] swap = new byte[recordSize];
            byte[] candidate = new byte[recordSize];
            byte[][] slabs = target.slabs();
            int shift = target.shift();
            int mask = target.mask();
            int keyOffset = format.bigintKeyOffset();
            int flagOffset = headerSize - 1;
            int start = firstRow;
            for (int slot = fromSlot; slot < toSlot; slot++) {
                int end = (int) (directory[slot >>> DIRECTORY_CHUNK_SHIFT][(slot & DIRECTORY_CHUNK_MASK) + 1] >>> 32);
                int size = end - start;
                if (size == 2) {
                    int second = start + 1;
                    boolean same = bigintKey
                            ? (long) LONG_HANDLE.get(slabs[start >>> shift], (start & mask) * recordSize + keyOffset)
                            == (long) LONG_HANDLE.get(slabs[second >>> shift], (second & mask) * recordSize + keyOffset)
                            : sameKey(slabs[start >>> shift], (start & mask) * recordSize, slabs[second >>> shift], (second & mask) * recordSize);
                    if (same) {
                        finalizeKeyGroup(target, start, end, swap, flagOffset);
                    }
                }
                else if (size > 2) {
                    groupRange(target, start, end, swap, candidate, flagOffset);
                }
                start = end;
            }
        }

        private static void copyRecord(byte[] source, int sourceOffset, byte[] target, int targetOffset, int recordSize)
        {
            if (recordSize > 64) {
                System.arraycopy(source, sourceOffset, target, targetOffset, recordSize);
                return;
            }
            int i = 0;
            for (; i + Long.BYTES <= recordSize; i += Long.BYTES) {
                LONG_HANDLE.set(target, targetOffset + i, (long) LONG_HANDLE.get(source, sourceOffset + i));
            }
            for (; i < recordSize; i++) {
                target[targetOffset + i] = source[sourceOffset + i];
            }
        }

        private void groupRange(FixedSizeRecords target, int start, int end, byte[] swap, byte[] candidate, int flagOffset)
        {
            int leader = start;
            boolean tryMajority = true;
            boolean mayHaveIndeterminateKeys = format.mayHaveIndeterminateKeys();
            while (leader < end - 1) {
                if (tryMajority && end - leader > MAJORITY_GROUP_SLOT_THRESHOLD) {
                    int candidateRow = sampleFrequentKeyRow(target, leader, end);
                    if (candidateRow >= 0) {
                        leader = compactMajorityKey(target, leader, end, candidateRow, swap, candidate, flagOffset);
                        continue;
                    }
                    tryMajority = false;
                }
                byte[] leaderSlab = target.slab(leader);
                int leaderOffset = target.offset(leader);
                if (mayHaveIndeterminateKeys && !sameKey(leaderSlab, leaderOffset, leaderSlab, leaderOffset)) {
                    // A key such as NaN, or a row holding a NULL, equals no key, so there is nothing to gather
                    leader++;
                    continue;
                }
                // Fast path: advance over contiguous matching prefix (zero copies when a slot has one key)
                int groupEnd = leader + 1;
                while (groupEnd < end && sameKey(leaderSlab, leaderOffset, target.slab(groupEnd), target.offset(groupEnd))) {
                    groupEnd++;
                }
                if (groupEnd < end - 1) {
                    // groupEnd is known not to match leader; stably partition [groupEnd + 1, end) in O(k log k)
                    // moves with O(log k) stack and zero extra heap, then rotate matches ahead of groupEnd.
                    int rightEnd = stablePartition(target, groupEnd + 1, end, leaderSlab, leaderOffset, swap);
                    if (rightEnd > groupEnd + 1) {
                        rotateRange(target, groupEnd, groupEnd + 1, rightEnd, swap);
                        groupEnd = rightEnd - 1;
                    }
                }
                if (groupEnd - leader > 1) {
                    finalizeKeyGroup(target, leader, groupEnd, swap, flagOffset);
                }
                leader = groupEnd;
            }
        }

        // A row whose key at least FREQUENT_KEY_MIN_MATCHES of FREQUENT_KEY_SAMPLES evenly spaced rows hold, or -1
        private int sampleFrequentKeyRow(FixedSizeRecords target, int start, int end)
        {
            int step = (end - start) / FREQUENT_KEY_SAMPLES;
            int candidateRow = start;
            byte[] candidateSlab = target.slab(candidateRow);
            int candidateOffset = target.offset(candidateRow);
            int votes = 1;
            for (int i = 1; i < FREQUENT_KEY_SAMPLES; i++) {
                int sampleRow = start + i * step;
                byte[] sampleSlab = target.slab(sampleRow);
                int sampleOffset = target.offset(sampleRow);
                if (sameKey(candidateSlab, candidateOffset, sampleSlab, sampleOffset)) {
                    votes++;
                }
                else if (--votes == 0) {
                    candidateRow = sampleRow;
                    candidateSlab = sampleSlab;
                    candidateOffset = sampleOffset;
                    votes = 1;
                }
            }
            int matches = 0;
            for (int i = 0; i < FREQUENT_KEY_SAMPLES; i++) {
                int sampleRow = start + i * step;
                if (sameKey(candidateSlab, candidateOffset, target.slab(sampleRow), target.offset(sampleRow))) {
                    matches++;
                }
            }
            return matches >= FREQUENT_KEY_MIN_MATCHES ? candidateRow : -1;
        }

        // Compacts every row matching candidateRow to the front of [start, end) in one linear pass,
        // stashing colliding rows in bounded scratch and preserving arrival order within every key.
        // If scratch overflows, flushes stashed rows back to [writePos, row) and finishes via
        // stablePartition + rotateRange using the dedicated candidate copy (distinct from swap).
        private int compactMajorityKey(
                FixedSizeRecords target,
                int start,
                int end,
                int candidateRow,
                byte[] swap,
                byte[] candidate,
                int flagOffset)
        {
            byte[][] slabs = target.slabs();
            int shift = target.shift();
            int mask = target.mask();
            int recordSize = target.recordSize();
            copyRecord(slabs[candidateRow >>> shift], (candidateRow & mask) * recordSize, candidate, 0, recordSize);

            int writePos = start;
            byte[] scratch = null;
            int scratchCount = 0;
            int row = start;
            boolean overflowed = false;
            for (; row < end; row++) {
                byte[] rowSlab = slabs[row >>> shift];
                int rowOffset = (row & mask) * recordSize;
                if (sameKey(candidate, 0, rowSlab, rowOffset)) {
                    if (writePos != row) {
                        copyRecord(rowSlab, rowOffset, slabs[writePos >>> shift], (writePos & mask) * recordSize, recordSize);
                    }
                    writePos++;
                }
                else {
                    if (scratch == null) {
                        scratch = ensureGroupScratch();
                    }
                    if (scratchCount == groupScratchCapacityRows) {
                        overflowed = true;
                        break;
                    }
                    copyRecord(rowSlab, rowOffset, scratch, scratchCount * recordSize, recordSize);
                    scratchCount++;
                }
            }
            if (scratchCount > 0) {
                for (int i = 0; i < scratchCount; i++) {
                    int dstRow = writePos + i;
                    copyRecord(scratch, i * recordSize, slabs[dstRow >>> shift], (dstRow & mask) * recordSize, recordSize);
                }
            }
            int groupEnd = writePos;
            if (overflowed) {
                // [start, writePos) = M1, [writePos, row) = U1, [row, end) = untouched;
                // candidate stays intact while swap is used by stablePartition and rotateRange.
                int rightEnd = stablePartition(target, row, end, candidate, 0, swap);
                int m2 = rightEnd - row;
                if (m2 > 0 && writePos < row) {
                    rotateRange(target, writePos, row, rightEnd, swap);
                }
                groupEnd = writePos + m2;
            }
            if (groupEnd - start > 1) {
                finalizeKeyGroup(target, start, groupEnd, swap, flagOffset);
            }
            return groupEnd;
        }

        private int stablePartition(
                FixedSizeRecords target,
                int from,
                int to,
                byte[] leaderSlab,
                int leaderOffset,
                byte[] swap)
        {
            int length = to - from;
            if (length <= 0) {
                return from;
            }
            if (length == 1) {
                return sameKey(leaderSlab, leaderOffset, target.slab(from), target.offset(from)) ? to : from;
            }
            int mid = from + (length >>> 1);
            int leftEnd = stablePartition(target, from, mid, leaderSlab, leaderOffset, swap);
            int rightEnd = stablePartition(target, mid, to, leaderSlab, leaderOffset, swap);
            if (leftEnd < mid && mid < rightEnd) {
                rotateRange(target, leftEnd, mid, rightEnd, swap);
            }
            return leftEnd + (rightEnd - mid);
        }

        private static void rotateRange(FixedSizeRecords target, int first, int middle, int last, byte[] swap)
        {
            reverseRange(target, first, middle, swap);
            reverseRange(target, middle, last, swap);
            reverseRange(target, first, last, swap);
        }

        private static void reverseRange(FixedSizeRecords target, int from, int to, byte[] swap)
        {
            int recordSize = target.recordSize();
            byte[][] slabs = target.slabs();
            int shift = target.shift();
            int mask = target.mask();
            int left = from;
            int right = to - 1;
            while (left < right) {
                swapRecords(slabs, shift, mask, recordSize, left, right, swap);
                left++;
                right--;
            }
        }

        private boolean sameKey(byte[] leftSlab, int leftOffset, byte[] rightSlab, int rightOffset)
        {
            if (bigintKey) {
                int keyOffset = format.bigintKeyOffset();
                return (long) LONG_HANDLE.get(leftSlab, leftOffset + keyOffset) == (long) LONG_HANDLE.get(rightSlab, rightOffset + keyOffset);
            }
            if ((((int) INT_HANDLE.get(leftSlab, leftOffset + hashFieldOffset)) & HASH31_MASK) != (((int) INT_HANDLE.get(rightSlab, rightOffset + hashFieldOffset)) & HASH31_MASK)) {
                return false;
            }
            return format.recordKeysEqual(leftSlab, leftOffset, rightSlab, rightOffset, variableData);
        }
    }
}
