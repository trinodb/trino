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

import io.trino.execution.v2.HashJoinTables.GatherTiles;
import io.trino.execution.v2.HashJoinTables.LookupScratch;
import io.trino.execution.v2.HashJoinTables.SortedSearch;
import io.trino.execution.v2.join.JoinRowFormat.GatherScratch;
import io.trino.execution.v2.join.UnchainedJoinTable;
import io.trino.operator.DriverYieldSignal;
import io.trino.operator.join.InternalJoinFilterFunction;
import io.trino.operator.join.JoinStatisticsCounter;
import io.trino.operator.join.JoinType;
import io.trino.spi.Page;
import io.trino.spi.PageBuilder;
import io.trino.spi.block.Block;
import io.trino.spi.block.BlockBuilder;
import io.trino.spi.block.RunLengthEncodedBlock;
import io.trino.spi.type.Type;
import it.unimi.dsi.fastutil.ints.IntArrayList;
import jakarta.annotation.Nullable;

import java.util.Arrays;
import java.util.List;

import static com.google.common.base.Verify.verify;
import static io.airlift.slice.SizeOf.sizeOf;
import static io.airlift.slice.SizeOf.sizeOfIntArray;
import static io.airlift.slice.SizeOf.sizeOfLongArray;
import static io.trino.execution.v2.HashJoin.ROW_BITS;
import static io.trino.execution.v2.HashJoin.blockBuilders;
import static io.trino.execution.v2.join.UnchainedJoinTable.EMPTY_FILTER_PAGE;
import static io.trino.execution.v2.join.UnchainedJoinTable.FILTER_PAGE_MASK;
import static io.trino.execution.v2.join.UnchainedJoinTable.FILTER_PAGE_SHIFT;
import static io.trino.execution.v2.join.UnchainedJoinTable.NO_POINTER;
import static io.trino.execution.v2.join.UnchainedJoinTable.NO_ROW;
import static io.trino.operator.join.JoinType.FULL_OUTER;
import static io.trino.operator.join.JoinType.LOOKUP_OUTER;
import static io.trino.operator.join.JoinType.PROBE_OUTER;
import static io.trino.operator.project.PageProcessor.MAX_BATCH_SIZE;
import static io.trino.spi.block.PageBuilderStatus.DEFAULT_MAX_PAGE_SIZE_IN_BYTES;
import static java.util.Objects.requireNonNull;

/// Synchronous probe state for one V2 hash join driver. Looks up the first matching
/// build row of every probe row at once, then walks each chain of matches, recording
/// matched probe row positions directly for Batch views. It can stop anywhere in a
/// chain and resume from the saved build row. The build columns of the matches are
/// gathered a tile of rows at a time, each tile sized to the bytes left in its page.
final class HashJoinCursor
{
    // Yield check cadence on rejected candidates in a long filtered chain (every 1,024 rejects)
    private static final int FILTER_YIELD_MASK = 1023;
    // The most build rows gathered at once
    private static final int GATHER_ROWS = 128;
    // Sentinel for a probe position diverted to spill mid-batch after its partition evicted
    private static final long DIVERTED_ROW = -2L;

    enum Step
    {
        OUTPUT_READY,
        YIELDED,
        DONE_EMPTY,
    }

    @FunctionalInterface
    interface SavedRowConsumer
    {
        void accept(int partition, int probePosition, long nextBuildRow, boolean produced, int joinSourcePositions);
    }

    private final DriverYieldSignal yieldSignal;
    private final int[] keyChannels;
    @Nullable
    private final InternalJoinFilterFunction filter;
    @Nullable
    private final SortedSearch sortedSearch;
    private final JoinStatisticsCounter statisticsCounter;
    private final PageBuilder buildPageBuilder;
    private BlockBuilder[] buildBuilders;
    private final int buildOutputChannelCount;
    private final boolean probeOnOuterSide;
    // A FULL join marks every build row it matches
    private final boolean markMatches;
    // Joins each probe row to its first match only, for a consumer that ignores duplicate rows
    private final boolean outputSingleMatch;
    private final IntArrayList probePositions = new IntArrayList();
    // The build row of each output row not yet gathered, or NO_ROW for a row without one. The
    // byte limits of an output page see a row once it is gathered.
    private final long[] gatherRows = new long[GATHER_ROWS];
    private final int[] gatherPointers = new int[GATHER_ROWS];
    private final GatherScratch gatherScratch = new GatherScratch();
    private final LookupScratch lookupScratch;
    private final GatherTiles outputTiles = new GatherTiles(GATHER_ROWS);
    private int gatherCount;
    private int gatherLimit;

    @Nullable
    private Page probePage;
    @Nullable
    private HashJoinTables tables;
    // The first matching build row of each probe row, or one for all when the keys are RLE
    private long[] joinPositions;
    // Optional captured 4-byte packed variable-width pointers for the first matching build rows
    @Nullable
    private int[] joinPointers;
    private boolean isRle;
    private int position = -1;
    private int probePositionCount;
    private long joinPosition = NO_ROW;
    private int joinPointer = NO_POINTER;
    private int joinSourcePositions;
    private boolean currentProbePositionProducedRow;
    private boolean needsBuilderReset;
    private boolean repeatBuildRow;
    private int firstPosition = -1;
    private int previousPosition = -1;
    private boolean isSequentialProbeIndices = true;
    private int distinctProbePositions;
    private long estimatedProbeRowSize;
    private long estimatedProbeBlockBytes;

    HashJoinCursor(
            DriverYieldSignal yieldSignal,
            List<Type> buildOutputTypes,
            JoinType joinType,
            boolean outputSingleMatch,
            int[] keyChannels,
            int partitionCount,
            @Nullable InternalJoinFilterFunction filter,
            @Nullable SortedSearch sortedSearch,
            JoinStatisticsCounter statisticsCounter)
    {
        this.yieldSignal = requireNonNull(yieldSignal, "yieldSignal is null");
        this.keyChannels = requireNonNull(keyChannels, "keyChannels is null");
        this.lookupScratch = new LookupScratch(partitionCount);
        this.filter = filter;
        this.sortedSearch = sortedSearch;
        this.statisticsCounter = requireNonNull(statisticsCounter, "statisticsCounter is null");
        this.buildPageBuilder = new PageBuilder(requireNonNull(buildOutputTypes, "buildOutputTypes is null"));
        this.buildOutputChannelCount = buildOutputTypes.size();
        this.buildBuilders = blockBuilders(buildPageBuilder, buildOutputChannelCount);
        this.probeOnOuterSide = joinType == PROBE_OUTER || joinType == FULL_OUTER;
        this.markMatches = joinType == FULL_OUTER || joinType == LOOKUP_OUTER;
        this.outputSingleMatch = outputSingleMatch;
    }

    /// Bytes a new cursor allocates
    static long initialBytes(int partitionCount)
    {
        return fixedCursorBytes() + LookupScratch.initialBytes(partitionCount);
    }

    private static long fixedCursorBytes()
    {
        return sizeOfLongArray(GATHER_ROWS) + sizeOfIntArray(GATHER_ROWS) + GatherScratch.retainedSizeInBytes();
    }

    /// Bytes {@link #startProbe} allocates beyond {@link #retainedBytes()}
    long probeBytes(int positionCount, HashJoinTables tables, long probePageBytes)
    {
        long pointerBytes = filter == null && tables.capturesPackedPointers() ? sizeOfIntArray(positionCount) : 0;
        long sortedBytes = sortedSearch == null ? 0 : sortedSearch.probeBytes(positionCount, probePageBytes);
        return sizeOfLongArray(positionCount) + pointerBytes + sortedBytes + lookupScratch.bytesToLookup(positionCount, tables.isPartitioned(), tables.usesStockRouter());
    }

    /// Bytes {@link #startSavedRow} allocates beyond {@link #retainedBytes()}
    long savedRowBytes(long probePageBytes)
    {
        long sortedBytes = sortedSearch == null ? 0 : sortedSearch.savedRowBytes(probePageBytes);
        return sizeOfLongArray(1) + sortedBytes;
    }

    boolean needsInput()
    {
        return probePage == null;
    }

    boolean isFinished()
    {
        return probePage == null || isProbeFinished();
    }

    boolean isRepeatBuildRow()
    {
        return repeatBuildRow;
    }

    int outputPositionCount()
    {
        return probePositions.size();
    }

    boolean isSequentialProbeIndices()
    {
        return isSequentialProbeIndices;
    }

    int firstPosition()
    {
        return firstPosition;
    }

    int distinctProbePositions()
    {
        return distinctProbePositions;
    }

    /// Excludes the output page builder, which stock's page joiner does not charge either
    long retainedBytes()
    {
        long probeBytes = 0;
        if (probePage != null) {
            int count = isRle ? 1 : probePositionCount;
            probeBytes = sizeOfLongArray(count) + (joinPointers == null ? 0 : sizeOfIntArray(count));
        }
        long sortedBytes = sortedSearch == null ? 0 : sortedSearch.retainedBytes();
        return probeBytes + sizeOf(probePositions.elements()) + fixedCursorBytes() + lookupScratch.retainedBytes() + sortedBytes;
    }

    void ensureBuilderReady()
    {
        if (needsBuilderReset) {
            buildPageBuilder.reset();
            buildBuilders = blockBuilders(buildPageBuilder, buildOutputChannelCount);
            needsBuilderReset = false;
        }
    }

    /// Looks up every probe row of the page, or only {@code selectedPositions}, reusing any
    /// {@code precomputedHashes} (indexed through {@code selectedPositions} when non-null)
    /// computed during spill routing. The caller reserves {@link #probeBytes} first.
    void startProbe(
            Page probeInputPage,
            HashJoinTables tables,
            long estimatedProbeRowSize,
            @Nullable long[] precomputedHashes,
            @Nullable int[] selectedPositions)
    {
        verify(probePage == null, "previous probe still active");
        probePage = requireNonNull(probeInputPage, "probeInputPage is null");
        this.tables = requireNonNull(tables, "tables is null");
        probePositionCount = probeInputPage.getPositionCount();
        this.estimatedProbeRowSize = estimatedProbeRowSize;
        Block[] keyBlocks = new Block[keyChannels.length];
        // Without a filter, RLE keys share one lookup across all probe rows
        isRle = filter == null && keyChannels.length > 0;
        for (int i = 0; i < keyChannels.length; i++) {
            keyBlocks[i] = probeInputPage.getBlock(keyChannels[i]);
            isRle &= keyBlocks[i] instanceof RunLengthEncodedBlock;
        }
        boolean capturePointers = filter == null && tables.capturesPackedPointers();
        if (isRle) {
            for (int i = 0; i < keyBlocks.length; i++) {
                keyBlocks[i] = ((RunLengthEncodedBlock) keyBlocks[i]).getValue();
            }
            joinPositions = new long[1];
            joinPointers = capturePointers ? new int[1] : null;
            tables.lookup(keyBlocks, 1, null, null, joinPositions, joinPointers, lookupScratch);
        }
        else {
            joinPositions = new long[probePositionCount];
            joinPointers = capturePointers ? new int[probePositionCount] : null;
            tables.lookup(keyBlocks, probePositionCount, precomputedHashes, selectedPositions, joinPositions, joinPointers, lookupScratch);
            if (sortedSearch != null) {
                sortedSearch.startBatch(tables, probeInputPage, probePositionCount, joinPositions);
            }
        }
        position = -1;
        joinPosition = NO_ROW;
        joinPointer = NO_POINTER;
        joinSourcePositions = 0;
        currentProbePositionProducedRow = false;
        statisticsCounter.recordCreateProbe();
    }

    /// Resumes one saved mid-chain probe row at {@code nextBuildRow} against its reloaded partition.
    void startSavedRow(
            Page probeInputPage,
            HashJoinTables tables,
            long nextBuildRow,
            boolean produced,
            int previousMatches,
            long estimatedProbeRowSize)
    {
        verify(probePage == null, "previous probe still active");
        verify(probeInputPage.getPositionCount() == 1, "saved row must have 1 position");
        probePage = requireNonNull(probeInputPage, "probeInputPage is null");
        this.tables = requireNonNull(tables, "tables is null");
        probePositionCount = 1;
        this.estimatedProbeRowSize = estimatedProbeRowSize;
        isRle = false;
        joinPositions = new long[] {nextBuildRow};
        joinPointers = null;
        position = 0;
        joinPosition = nextBuildRow;
        joinPointer = NO_POINTER;
        joinSourcePositions = previousMatches;
        currentProbePositionProducedRow = produced;
        if (sortedSearch != null) {
            sortedSearch.startSavedRow(probeInputPage);
        }
    }

    /// Marks every partition still referenced by un-emitted matches in this batch.
    boolean collectRemainingPartitions(boolean[] touched)
    {
        Arrays.fill(touched, false);
        if (probePage == null) {
            return false;
        }
        boolean any = false;
        if (isRle) {
            long first = joinPositions[0];
            if (first >= 0 && position < probePositionCount && (position < 0 || joinPosition >= 0 || position + 1 < probePositionCount)) {
                touched[(int) (first >>> ROW_BITS)] = true;
                any = true;
            }
            return any;
        }
        if (position >= 0 && position < probePositionCount && joinPosition >= 0) {
            touched[(int) (joinPosition >>> ROW_BITS)] = true;
            any = true;
        }
        int nextStart = position < 0 ? 0 : position + 1;
        for (int pos = nextStart; pos < probePositionCount; pos++) {
            if (joinPositions[pos] >= 0) {
                touched[(int) (joinPositions[pos] >>> ROW_BITS)] = true;
                any = true;
            }
        }
        return any;
    }

    /// Saves any mid-chain row belonging to an evicted partition and collects all unprocessed
    /// probe positions for evicted partitions to divert into the probe spill buffer.
    int evictPartitions(boolean[] evicted, SavedRowConsumer savedConsumer, int[] divertPositions, int[] divertPartitions)
    {
        if (probePage == null) {
            return 0;
        }
        if (isRle) {
            long first = joinPositions[0];
            int part = first < 0 ? -1 : (int) (first >>> ROW_BITS);
            if (part < 0 || !evicted[part]) {
                return 0;
            }
            int count = 0;
            int startDivert;
            if (position < 0) {
                startDivert = 0;
            }
            else if (joinPosition >= 0) {
                count = saveOrDivert(part, position, joinPosition, first, savedConsumer, divertPositions, divertPartitions, 0);
                startDivert = position + 1;
            }
            else {
                if (joinPosition == NO_ROW) {
                    statisticsCounter.recordProbe(joinSourcePositions);
                }
                startDivert = position + 1;
            }
            for (int pos = startDivert; pos < probePositionCount; pos++) {
                divertPositions[count] = pos;
                divertPartitions[count] = part;
                count++;
            }
            position = probePositionCount;
            joinPosition = NO_ROW;
            joinPointer = NO_POINTER;
            joinSourcePositions = 0;
            currentProbePositionProducedRow = false;
            return count;
        }
        int count = 0;
        if (position >= 0 && position < probePositionCount && joinPosition >= 0) {
            int part = (int) (joinPosition >>> ROW_BITS);
            if (evicted[part]) {
                count = saveOrDivert(part, position, joinPosition, joinPositions[position], savedConsumer, divertPositions, divertPartitions, 0);
                joinPosition = DIVERTED_ROW;
                joinPointer = NO_POINTER;
                joinSourcePositions = 0;
                currentProbePositionProducedRow = false;
            }
        }
        int startPos = position < 0 ? 0 : position + 1;
        for (int pos = startPos; pos < probePositionCount; pos++) {
            long row = joinPositions[pos];
            if (row >= 0 && evicted[(int) (row >>> ROW_BITS)]) {
                divertPositions[count] = pos;
                divertPartitions[count] = (int) (row >>> ROW_BITS);
                count++;
                joinPositions[pos] = DIVERTED_ROW;
            }
        }
        if (joinPosition == DIVERTED_ROW) {
            advanceProbePosition();
        }
        return count;
    }

    private int saveOrDivert(
            int part,
            int probePos,
            long nextRow,
            long firstRow,
            SavedRowConsumer savedConsumer,
            int[] divertPositions,
            int[] divertPartitions,
            int count)
    {
        if (nextRow != firstRow || currentProbePositionProducedRow || joinSourcePositions > 0) {
            savedConsumer.accept(part, probePos, nextRow, currentProbePositionProducedRow, joinSourcePositions);
            return count;
        }
        divertPositions[count] = probePos;
        divertPartitions[count] = part;
        return count + 1;
    }

    /// After an eviction split, resolves the batch if no remaining rows need probing.
    @Nullable
    Step finishIfDoneAfterEviction()
    {
        if (!isProbeFinished()) {
            return null;
        }
        if (!probePositions.isEmpty()) {
            return Step.OUTPUT_READY;
        }
        clearProbe();
        return Step.DONE_EMPTY;
    }

    Step advance()
    {
        do {
            if (position >= 0) {
                if (!(filter == null ? joinCurrentPosition() : joinCurrentPositionFiltered())) {
                    break;
                }
                if (probeOnOuterSide && !outerJoinCurrentPosition()) {
                    break;
                }
                statisticsCounter.recordProbe(joinSourcePositions);
            }

            if (handleRleProbe()) {
                break;
            }

            if (!advanceProbePosition()) {
                break;
            }
        }
        while (!yieldSignal.isSet());

        gatherBuildRows();
        if (!isProbeFinished()) {
            return isFull() ? Step.OUTPUT_READY : Step.YIELDED;
        }
        if (!probePositions.isEmpty()) {
            return Step.OUTPUT_READY;
        }
        clearProbe();
        return Step.DONE_EMPTY;
    }

    void copyPositions(int[] target)
    {
        System.arraycopy(probePositions.elements(), 0, target, 0, probePositions.size());
    }

    void copyDistinctAndRemapped(int[] distinct, int[] remapped)
    {
        int[] raw = probePositions.elements();
        int count = probePositions.size();
        int unique = 0;
        for (int i = 0; i < count; i++) {
            int position = raw[i];
            if (unique == 0 || distinct[unique - 1] != position) {
                distinct[unique++] = position;
            }
            remapped[i] = unique - 1;
        }
        verify(unique == distinct.length);
    }

    long extractBuildColumns(Batch.Column[] nullBuildColumns, Batch.Column[] outputColumns)
    {
        int outputCount = probePositions.size();
        long buildBlocksBytes = 0;
        if (repeatBuildRow) {
            verify(outputCount == 1);
            for (int i = 0; i < buildOutputChannelCount; i++) {
                Block single = buildPageBuilder.getBlockBuilder(i).build();
                if (single.isNull(0)) {
                    outputColumns[i] = nullBuildColumns[i];
                }
                else {
                    outputColumns[i] = Batch.Column.singleRow(single, 0);
                    buildBlocksBytes += single.getRetainedSizeInBytes();
                }
            }
            return buildBlocksBytes;
        }

        for (int i = 0; i < buildOutputChannelCount; i++) {
            Block block = buildPageBuilder.getBlockBuilder(i).build();
            if (block instanceof RunLengthEncodedBlock || (outputCount == 1 && block.isNull(0))) {
                outputColumns[i] = nullBuildColumns[i];
            }
            else {
                outputColumns[i] = Batch.Column.fixed(block);
                buildBlocksBytes += block.getRetainedSizeInBytes();
            }
        }
        return buildBlocksBytes;
    }

    void markOutputExtracted(boolean last)
    {
        probePositions.clear();
        needsBuilderReset = true;
        verify(gatherCount == 0, "build rows not gathered");
        repeatBuildRow = false;
        firstPosition = -1;
        previousPosition = -1;
        isSequentialProbeIndices = true;
        distinctProbePositions = 0;
        estimatedProbeBlockBytes = 0;
        if (last) {
            clearProbe();
        }
    }

    void reset()
    {
        clearProbe();
        probePositions.clear();
        gatherCount = 0;
        if (!needsBuilderReset && !buildPageBuilder.isEmpty()) {
            needsBuilderReset = true;
        }
        repeatBuildRow = false;
        firstPosition = -1;
        previousPosition = -1;
        isSequentialProbeIndices = true;
        distinctProbePositions = 0;
        estimatedProbeBlockBytes = 0;
    }

    private boolean isFull()
    {
        return estimatedProbeBlockBytes + buildPageBuilder.getSizeInBytes() >= DEFAULT_MAX_PAGE_SIZE_IN_BYTES ||
                probePositions.size() >= MAX_BATCH_SIZE ||
                buildPageBuilder.isFull();
    }

    private boolean isProbeFinished()
    {
        return position == probePositionCount;
    }

    private void finishProbe()
    {
        position = probePositionCount;
    }

    private void clearProbe()
    {
        probePage = null;
        tables = null;
        joinPositions = null;
        joinPointers = null;
        isRle = false;
        position = -1;
        probePositionCount = 0;
        joinPosition = NO_ROW;
        joinPointer = NO_POINTER;
        if (sortedSearch != null) {
            sortedSearch.reset();
        }
    }

    private boolean handleRleProbe()
    {
        if (!isRle || position != 0) {
            return false;
        }

        // The first row may already have filled one or more output pages.
        // An empty builder then means the matches were emitted, not absent.
        if (probePositions.isEmpty() && !currentProbePositionProducedRow) {
            finishProbe();
            statisticsCounter.recordRleProbe();
            return true;
        }

        if (probePositions.size() == 1 && joinSourcePositions <= 1) {
            repeatBuildRow = true;
            finishProbe();
            statisticsCounter.recordRleProbe();
            return true;
        }

        // Continue row by row for multiple matches or an already emitted row.
        return false;
    }

    private boolean joinCurrentPosition()
    {
        if (outputSingleMatch) {
            if (joinPosition == NO_ROW) {
                return true;
            }
            appendMatch(position, joinPosition, joinPointer);
            return finishSingleMatch();
        }
        while (joinPosition != NO_ROW) {
            appendMatch(position, joinPosition, joinPointer);
            joinPosition = tables.next(joinPosition);
            joinPointer = NO_POINTER;
            if (yieldSignal.isSet() || isFull()) {
                return false;
            }
        }
        return true;
    }

    // Drops the rest of the current probe row's chain, so a pause or an eviction finds nothing left to resume
    private boolean finishSingleMatch()
    {
        joinPosition = NO_ROW;
        joinPointer = NO_POINTER;
        return !yieldSignal.isSet() && !isFull();
    }

    // Single-pass in-place filter evaluation against the partition's pre-materialized filterPages.
    // Advances joinPosition before checking yield or fullness so resume or mid-probe eviction
    // never re-evaluates an already visited candidate pair.
    private boolean joinCurrentPositionFiltered()
    {
        if (joinPosition == NO_ROW) {
            return true;
        }
        UnchainedJoinTable table = tables.table(joinPosition);
        Page[] filterPages = table.filterPages();
        long rowTag = joinPosition & ~0xFFFF_FFFFL;
        int localRow = (int) joinPosition;
        int probePos = position;
        Page probe = probePage;
        InternalJoinFilterFunction filter = this.filter;
        int rejected = 0;
        if (sortedSearch == null) {
            if (filterPages == null) {
                while (true) {
                    long candidate = rowTag | localRow;
                    long next = table.next(candidate);
                    joinPosition = next;
                    if (filter.filter(0, EMPTY_FILTER_PAGE, probePos, probe)) {
                        appendMatch(probePos, candidate, NO_POINTER);
                        if (outputSingleMatch) {
                            return finishSingleMatch();
                        }
                        if (yieldSignal.isSet() || isFull()) {
                            return false;
                        }
                        rejected = 0;
                    }
                    else if ((++rejected & FILTER_YIELD_MASK) == 0 && yieldSignal.isSet()) {
                        return false;
                    }
                    if (next == NO_ROW) {
                        return true;
                    }
                    localRow = (int) next;
                }
            }
            while (true) {
                long candidate = rowTag | localRow;
                long next = table.next(candidate);
                joinPosition = next;
                if (filter.filter(localRow & FILTER_PAGE_MASK, filterPages[localRow >>> FILTER_PAGE_SHIFT], probePos, probe)) {
                    appendMatch(probePos, candidate, NO_POINTER);
                    if (outputSingleMatch) {
                        return finishSingleMatch();
                    }
                    if (yieldSignal.isSet() || isFull()) {
                        return false;
                    }
                    rejected = 0;
                }
                else if ((++rejected & FILTER_YIELD_MASK) == 0 && yieldSignal.isSet()) {
                    return false;
                }
                if (next == NO_ROW) {
                    return true;
                }
                localRow = (int) next;
            }
        }

        while (true) {
            long candidate = rowTag | localRow;
            long next = sortedSearch.next(tables, candidate, probePos, probe);
            joinPosition = next;
            Page buildPage = filterPages == null ? EMPTY_FILTER_PAGE : filterPages[localRow >>> FILTER_PAGE_SHIFT];
            int buildPos = filterPages == null ? 0 : (localRow & FILTER_PAGE_MASK);
            if (filter.filter(buildPos, buildPage, probePos, probe)) {
                appendMatch(probePos, candidate, NO_POINTER);
                if (outputSingleMatch) {
                    return finishSingleMatch();
                }
                if (yieldSignal.isSet() || isFull()) {
                    return false;
                }
                rejected = 0;
            }
            else if ((++rejected & FILTER_YIELD_MASK) == 0 && yieldSignal.isSet()) {
                return false;
            }
            if (next == NO_ROW) {
                return true;
            }
            localRow = (int) next;
        }
    }

    private void appendMatch(int probePosition, long row, int pointer)
    {
        currentProbePositionProducedRow = true;
        appendProbeIndex(probePosition);
        gather(row, pointer);
        if (markMatches) {
            tables.markMatched(row);
        }
        joinSourcePositions++;
    }

    private void gather(long row, int pointer)
    {
        if (gatherCount == 0) {
            gatherLimit = outputTiles.rows(DEFAULT_MAX_PAGE_SIZE_IN_BYTES - estimatedProbeBlockBytes - buildPageBuilder.getSizeInBytes());
        }
        gatherRows[gatherCount] = row;
        gatherPointers[gatherCount] = pointer;
        gatherCount++;
        if (gatherCount == gatherLimit) {
            gatherBuildRows();
        }
    }

    // Appends the build columns of the rows not yet gathered to the output
    private void gatherBuildRows()
    {
        if (gatherCount == 0) {
            return;
        }
        long bytes = buildPageBuilder.getSizeInBytes();
        tables.appendOutput(gatherRows, joinPointers != null ? gatherPointers : null, 0, gatherCount, buildBuilders, gatherScratch);
        buildPageBuilder.declarePositions(gatherCount);
        outputTiles.gathered(buildPageBuilder.getSizeInBytes() - bytes, gatherCount);
        gatherCount = 0;
    }

    private boolean outerJoinCurrentPosition()
    {
        if (!currentProbePositionProducedRow) {
            appendNullBuildRow(position);
            return !isFull();
        }
        return true;
    }

    private void appendNullBuildRow(int probePosition)
    {
        currentProbePositionProducedRow = true;
        appendProbeIndex(probePosition);
        gather(NO_ROW, NO_POINTER);
    }

    private boolean advanceProbePosition()
    {
        while (true) {
            verify(++position <= probePositionCount, "already finished");
            if (position == probePositionCount) {
                return false;
            }
            int lookupIndex = isRle ? 0 : position;
            long row = joinPositions[lookupIndex];
            if (row == DIVERTED_ROW) {
                continue;
            }
            joinPosition = row;
            joinPointer = joinPointers != null ? joinPointers[lookupIndex] : NO_POINTER;
            joinSourcePositions = 0;
            currentProbePositionProducedRow = false;
            return true;
        }
    }

    private void appendProbeIndex(int position)
    {
        verify(position >= 0 && previousPosition <= position);
        isSequentialProbeIndices &= previousPosition == -1 || position == previousPosition + 1;
        if (previousPosition == -1) {
            firstPosition = position;
        }
        probePositions.add(position);
        estimatedProbeBlockBytes += Integer.BYTES;
        if (previousPosition != position) {
            previousPosition = position;
            distinctProbePositions++;
            estimatedProbeBlockBytes += estimatedProbeRowSize;
        }
    }
}
