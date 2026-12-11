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
package io.trino.operator.join.nonspilling;

import io.trino.operator.join.LookupSource;
import io.trino.operator.join.LookupSource.BatchedOutput;
import io.trino.spi.Page;
import io.trino.spi.PageBuilder;
import io.trino.spi.block.Block;
import io.trino.spi.block.RunLengthEncodedBlock;
import io.trino.spi.type.FixedWidthType;
import io.trino.spi.type.Type;
import it.unimi.dsi.fastutil.ints.IntArrayList;
import it.unimi.dsi.fastutil.longs.LongArrayList;
import jakarta.annotation.Nullable;

import java.util.List;

import static com.google.common.base.MoreObjects.toStringHelper;
import static com.google.common.base.Verify.verify;
import static io.trino.operator.project.PageProcessor.MAX_BATCH_SIZE;
import static io.trino.spi.block.PageBuilderStatus.DEFAULT_MAX_PAGE_SIZE_IN_BYTES;
import static java.util.Objects.requireNonNull;

/**
 * This page builder creates pages with dictionary blocks:
 * normal dictionary blocks for the probe side and the original blocks for the build side.
 * <p>
 * TODO use dictionary blocks (probably extended kind) to avoid data copying for build side
 */
public class LookupJoinPageBuilder
{
    private static final int INITIAL_GATHER_CHUNK_SIZE = 64;
    private static final int MAX_GATHER_CHUNK_SIZE = 1024;

    private final IntArrayList probeIndexBuilder = new IntArrayList();
    private final LongArrayList pendingBuildPositions = new LongArrayList();
    private final PageBuilder buildPageBuilder;
    private final int buildOutputChannelCount;
    private final long fixedBuildRowBytes;
    @Nullable
    private BatchedOutput batchedOutput;
    private boolean tracksVisitedPositions;
    private boolean pendingBuildHasNulls;
    private int pendingFlushThreshold;
    private long measuredBuildRowBytes = -1;
    private int[] scratchProbePositions = new int[0];
    private long[] scratchJoinPositions = new long[0];
    private int[] scratchBlockIndices = new int[0];
    private int[] scratchBlockPositions = new int[0];
    private long estimatedProbeBlockBytes;
    private long estimatedProbeRowSize = -1;
    private int previousPosition = -1;
    private boolean isSequentialProbeIndices = true;
    private boolean repeatBuildRow;

    public LookupJoinPageBuilder(List<Type> buildTypes)
    {
        requireNonNull(buildTypes, "buildTypes is null");
        this.buildPageBuilder = new PageBuilder(buildTypes);
        this.buildOutputChannelCount = buildTypes.size();
        this.fixedBuildRowBytes = computeFixedBuildRowBytes(buildTypes);
    }

    private static long computeFixedBuildRowBytes(List<Type> buildTypes)
    {
        long fixedRowBytes = 0;
        for (Type type : buildTypes) {
            if (!(type instanceof FixedWidthType fixedWidthType)) {
                return -1;
            }
            fixedRowBytes += fixedWidthType.getFixedSize() + Byte.BYTES;
        }
        return fixedRowBytes;
    }

    void setLookupSource(LookupSource lookupSource)
    {
        this.batchedOutput = lookupSource.batchedOutput();
        this.tracksVisitedPositions = lookupSource.tracksVisitedPositions();
    }

    boolean isUsingBatchedBuild()
    {
        return batchedOutput != null;
    }

    int appendBatchedMatches(JoinProbe probe, long[] joinPositions, int startPosition, int endPosition)
    {
        boolean recordBuildPositions = buildOutputChannelCount > 0 || tracksVisitedPositions;
        int position = startPosition;
        long probeRowSize = -1;

        while (position < endPosition && !isFull()) {
            // Skip unmatched rows without caching probeRowSize when a probe page has no matches.
            while (position < endPosition && joinPositions[position] < 0) {
                position++;
            }
            if (position >= endPosition) {
                break;
            }
            if (probeRowSize < 0) {
                probeRowSize = getEstimatedProbeRowSize(probe);
            }

            int chunkLimit = computeNextChunkLimit(probeRowSize);
            if (chunkLimit <= 0) {
                break;
            }

            int maxPossible = Math.min(chunkLimit, endPosition - position);
            ensureBatchedScratchCapacity(maxPossible);

            int collected = 0;
            for (; position < endPosition; position++) {
                long joinPosition = joinPositions[position];
                if (joinPosition >= 0) {
                    scratchProbePositions[collected] = position;
                    scratchJoinPositions[collected] = joinPosition;
                    collected++;
                    if (collected == chunkLimit) {
                        position++;
                        break;
                    }
                }
            }

            if (collected == 0) {
                break;
            }

            int appended;
            if (recordBuildPositions) {
                long bytesBefore = buildPageBuilder.getSizeInBytes();
                long maxBytes = DEFAULT_MAX_PAGE_SIZE_IN_BYTES - estimatedProbeBlockBytes;
                appended = batchedOutput.appendTo(
                        scratchJoinPositions,
                        0,
                        collected,
                        false,
                        scratchBlockIndices,
                        scratchBlockPositions,
                        buildPageBuilder,
                        Integer.BYTES + probeRowSize,
                        maxBytes);
                long bytesAdded = buildPageBuilder.getSizeInBytes() - bytesBefore;
                measuredBuildRowBytes = bytesAdded / appended;
            }
            else {
                appended = collected;
            }

            probeIndexBuilder.ensureCapacity(probeIndexBuilder.size() + appended);
            int previous = previousPosition;
            boolean sequential = isSequentialProbeIndices;
            for (int index = 0; index < appended; index++) {
                int probePosition = scratchProbePositions[index];
                sequential &= (probePosition == previous + 1 || previous == -1);
                previous = probePosition;
                probeIndexBuilder.add(probePosition);
            }
            previousPosition = previous;
            isSequentialProbeIndices = sequential;
            estimatedProbeBlockBytes += (long) appended * (Integer.BYTES + probeRowSize);

            if (appended < collected) {
                position = scratchProbePositions[appended - 1] + 1;
                break;
            }
        }
        return position;
    }

    public boolean isFull()
    {
        return estimatedProbeBlockBytes + buildPageBuilder.getSizeInBytes() >= DEFAULT_MAX_PAGE_SIZE_IN_BYTES ||
                probeIndexBuilder.size() >= MAX_BATCH_SIZE ||
                buildPageBuilder.isFull();
    }

    public boolean isEmpty()
    {
        return probeIndexBuilder.isEmpty() && buildPageBuilder.isEmpty();
    }

    public int getPositionCount()
    {
        // when build rows are repeated then position count is equal to probe position count
        verify(!repeatBuildRow);
        return probeIndexBuilder.size();
    }

    public void reset()
    {
        // be aware that probeIndexBuilder will not clear its capacity
        probeIndexBuilder.clear();
        pendingBuildPositions.clear();
        buildPageBuilder.reset();
        pendingBuildHasNulls = false;
        pendingFlushThreshold = 0;
        estimatedProbeBlockBytes = 0;
        estimatedProbeRowSize = -1;
        previousPosition = -1;
        isSequentialProbeIndices = true;
        repeatBuildRow = false;
    }

    /**
     * Append the index for the probe and copy (or buffer in batched mode) the row for the build.
     */
    public void appendRow(JoinProbe probe, LookupSource lookupSource, long joinPosition)
    {
        // probe side
        appendProbeIndex(probe);

        // build side
        if (batchedOutput != null && fixedBuildRowBytes >= 0) {
            if (buildOutputChannelCount > 0 || tracksVisitedPositions) {
                pendingBuildPositions.add(joinPosition);
                maybeFlushPendingBuildPositions();
            }
            return;
        }
        buildPageBuilder.declarePosition();
        lookupSource.appendTo(joinPosition, buildPageBuilder, 0);
    }

    /**
     * Append the index for the probe and append (or buffer in batched mode) nulls for the build.
     */
    public void appendNullForBuild(JoinProbe probe)
    {
        // probe side
        appendProbeIndex(probe);

        // build side
        if (batchedOutput != null && fixedBuildRowBytes >= 0) {
            if (buildOutputChannelCount > 0 || tracksVisitedPositions) {
                pendingBuildPositions.add(-1L);
                pendingBuildHasNulls = true;
                maybeFlushPendingBuildPositions();
            }
            return;
        }
        buildPageBuilder.declarePosition();
        for (int i = 0; i < buildOutputChannelCount; i++) {
            buildPageBuilder.getBlockBuilder(i).appendNull();
        }
    }

    public void repeatBuildRow()
    {
        repeatBuildRow = true;
    }

    public Page build(JoinProbe probe)
    {
        if (repeatBuildRow) {
            return buildRepeatedPage(probe);
        }

        flushPendingBuildPositions();
        int outputPositions = probeIndexBuilder.size();
        verify((batchedOutput != null && buildOutputChannelCount == 0 && !tracksVisitedPositions) ||
                buildPageBuilder.getPositionCount() == outputPositions);

        int[] probeOutputChannels = probe.getOutputChannels();
        Block[] blocks = new Block[probeOutputChannels.length + buildOutputChannelCount];
        Page probePage = probe.getPage();
        if (!isSequentialProbeIndices || outputPositions == 0) {
            int[] probeIndices = probeIndexBuilder.toIntArray();
            for (int i = 0; i < probeOutputChannels.length; i++) {
                blocks[i] = probePage.getBlock(probeOutputChannels[i]).getPositions(probeIndices, 0, outputPositions);
            }
        }
        else {
            // probeIndices are sequential without holes
            int startRegion = probeIndexBuilder.getInt(0);
            verify(previousPosition - startRegion == outputPositions - 1);
            // probeIndices are a simple covering of the block, output the probe block directly
            boolean outputProbeBlocksDirectly = startRegion == 0 && outputPositions == probePage.getPositionCount();

            for (int i = 0; i < probeOutputChannels.length; i++) {
                Block block = probePage.getBlock(probeOutputChannels[i]);
                if (!outputProbeBlocksDirectly) {
                    // only a subregion of the block should be output
                    block = block.getRegion(startRegion, outputPositions);
                }
                blocks[i] = block;
            }
        }

        int offset = probeOutputChannels.length;
        for (int i = 0; i < buildOutputChannelCount; i++) {
            blocks[offset + i] = buildPageBuilder.getBlockBuilder(i).build();
            verify(blocks[offset + i].getPositionCount() == outputPositions);
        }
        return new Page(outputPositions, blocks);
    }

    private Page buildRepeatedPage(JoinProbe probe)
    {
        // Build match can be repeated only if there is a single build row match
        // and probe join channels are run length encoded.
        verify(probe.areProbeJoinChannelsRunLengthEncoded());
        flushPendingBuildPositions();
        verify((batchedOutput != null && buildOutputChannelCount == 0 && !tracksVisitedPositions) ||
                buildPageBuilder.getPositionCount() == 1);
        verify(probeIndexBuilder.size() == 1);
        verify(probeIndexBuilder.getInt(0) == 0);

        int positionCount = probe.getPage().getPositionCount();
        int[] probeOutputChannels = probe.getOutputChannels();
        Block[] blocks = new Block[probeOutputChannels.length + buildOutputChannelCount];

        for (int i = 0; i < probeOutputChannels.length; i++) {
            blocks[i] = probe.getPage().getBlock(probeOutputChannels[i]);
        }

        int offset = probeOutputChannels.length;
        for (int i = 0; i < buildOutputChannelCount; i++) {
            Block buildBlock = buildPageBuilder.getBlockBuilder(i).build();
            blocks[offset + i] = RunLengthEncodedBlock.create(buildBlock, positionCount);
        }

        return new Page(positionCount, blocks);
    }

    @Override
    public String toString()
    {
        return toStringHelper(this)
                .add("estimatedSize", estimatedProbeBlockBytes + buildPageBuilder.getSizeInBytes())
                .add("positionCount", probeIndexBuilder.size())
                .toString();
    }

    private int computeNextChunkLimit(long probeRowSize)
    {
        int remainingByCount = MAX_BATCH_SIZE - probeIndexBuilder.size();
        long remainingBytes = DEFAULT_MAX_PAGE_SIZE_IN_BYTES - (estimatedProbeBlockBytes + buildPageBuilder.getSizeInBytes());
        if (remainingByCount <= 0 || remainingBytes <= 0 || buildPageBuilder.isFull()) {
            return 0;
        }
        if (fixedBuildRowBytes >= 0) {
            long rowBytes = Integer.BYTES + probeRowSize + fixedBuildRowBytes;
            int maxByBytes = (int) Math.min(remainingByCount, Math.ceilDiv(remainingBytes, rowBytes));
            return Math.min(maxByBytes, MAX_GATHER_CHUNK_SIZE);
        }
        if (measuredBuildRowBytes < 0) {
            long rowBytes = Integer.BYTES + probeRowSize;
            int maxByBytes = (int) Math.min(remainingByCount, Math.ceilDiv(remainingBytes, rowBytes));
            return Math.min(maxByBytes, INITIAL_GATHER_CHUNK_SIZE);
        }
        long rowBytes = Integer.BYTES + probeRowSize + measuredBuildRowBytes;
        int maxByBytes = (int) Math.min(remainingByCount, Math.ceilDiv(remainingBytes, rowBytes));
        return Math.min(maxByBytes, MAX_GATHER_CHUNK_SIZE);
    }

    private void maybeFlushPendingBuildPositions()
    {
        if (pendingFlushThreshold == 0) {
            int remainingByCount = Math.max(1, MAX_BATCH_SIZE - probeIndexBuilder.size() + 1);
            long remainingBytes = DEFAULT_MAX_PAGE_SIZE_IN_BYTES - (estimatedProbeBlockBytes + buildPageBuilder.getSizeInBytes());
            if (remainingBytes <= 0 || buildPageBuilder.isFull()) {
                pendingFlushThreshold = 1;
            }
            else {
                // the probe index of the first pending row has been appended, so the probe row size is known
                long rowBytes = Integer.BYTES + estimatedProbeRowSize + fixedBuildRowBytes;
                int maxByBytes = (int) Math.min(remainingByCount, Math.ceilDiv(remainingBytes, rowBytes));
                pendingFlushThreshold = Math.max(1, Math.min(maxByBytes, MAX_GATHER_CHUNK_SIZE));
            }
        }
        if (pendingBuildPositions.size() >= pendingFlushThreshold) {
            flushPendingBuildPositions();
        }
    }

    private void ensureBatchedScratchCapacity(int requiredCapacity)
    {
        if (scratchProbePositions.length < requiredCapacity) {
            scratchProbePositions = new int[requiredCapacity];
            scratchJoinPositions = new long[requiredCapacity];
        }
        if (scratchBlockIndices.length < requiredCapacity) {
            scratchBlockIndices = new int[requiredCapacity];
            scratchBlockPositions = new int[requiredCapacity];
        }
    }

    private void flushPendingBuildPositions()
    {
        int pendingCount = pendingBuildPositions.size();
        if (pendingCount == 0) {
            return;
        }
        if (scratchBlockIndices.length < pendingCount) {
            scratchBlockIndices = new int[pendingCount];
            scratchBlockPositions = new int[pendingCount];
        }
        int appended = batchedOutput.appendTo(
                pendingBuildPositions.elements(),
                0,
                pendingCount,
                pendingBuildHasNulls,
                scratchBlockIndices,
                scratchBlockPositions,
                buildPageBuilder,
                0,
                Long.MAX_VALUE);
        verify(appended == pendingCount);
        pendingBuildPositions.clear();
        pendingBuildHasNulls = false;
        pendingFlushThreshold = 0;
    }

    private void appendProbeIndex(JoinProbe probe)
    {
        int position = probe.getPosition();
        // positions to be appended should be in ascending order
        verify(position >= 0 && previousPosition <= position);
        isSequentialProbeIndices &= position == previousPosition + 1 || previousPosition == -1;

        // Update probe indices and size
        probeIndexBuilder.add(position);
        estimatedProbeBlockBytes += Integer.BYTES;

        // Update memory usage for probe side.
        //
        // The size of the probe cannot be easily calculated given
        // (1) the structure of Block is recursive,
        // (2) an inner block can serve as multiple views (e.g., in a dictionary block).
        //     Without a dedup at the granularity of rows, we cannot tell if we are overcounting, and
        // (3) even we are able to dedup magically, calling getRegionSizeInBytes can be expensive.
        //     For example, consider a dictionary block inside an array block;
        //     calling getRegionSizeInBytes(p, 1) of the array block can lead to calling getRegionSizeInBytes with an arbitrary length for the dictionary block,
        //     which is very expensive.
        //
        // To workaround the memory accounting complexity yet having a relatively reasonable estimation, we use sizeInBytes / positionCount as the size for each row.
        // In non-batched mode (and after each gathered chunk in batched mode), buildPageBuilder.getSizeInBytes() tracks the actual build bytes written so far,
        // while the probe side is estimated up to probe.getPage().getSizeInBytes().
        //
        // This is under the assumption that the position of a probe is non-decreasing.
        // if position > previousPosition, we know it is a new row to append and we accumulate the estimated row size (sizeInBytes / positionCount);
        // otherwise we do not count because we know it is duplicated with the previous appended row.
        // So in the worst case, we can only accumulate up to the sizeInBytes of the probe page.
        //
        // On the other hand, we do not want to produce a page that is too small if the build size is too small (e.g., the build side is with all nulls).
        // That means we only appended a few small rows in the probe and reached the probe end.
        // But that is going to happen anyway because we have to flush the page whenever we reach the probe end.
        // So with or without precise memory accounting, the output page is small anyway.

        if (previousPosition != position) {
            previousPosition = position;
            estimatedProbeBlockBytes += getEstimatedProbeRowSize(probe);
        }
    }

    private long getEstimatedProbeRowSize(JoinProbe probe)
    {
        if (estimatedProbeRowSize != -1) {
            return estimatedProbeRowSize;
        }

        long estimatedProbeRowSize = 0;
        for (int index : probe.getOutputChannels()) {
            Block block = probe.getPage().getBlock(index);
            // Estimate the size of the probe row
            estimatedProbeRowSize += block.getSizeInBytes() / block.getPositionCount();
        }

        this.estimatedProbeRowSize = estimatedProbeRowSize;
        return estimatedProbeRowSize;
    }
}
