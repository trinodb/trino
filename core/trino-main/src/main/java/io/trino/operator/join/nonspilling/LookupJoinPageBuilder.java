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
import io.trino.spi.Page;
import io.trino.spi.PageBuilder;
import io.trino.spi.block.Block;
import io.trino.spi.block.RunLengthEncodedBlock;
import io.trino.spi.type.Type;
import it.unimi.dsi.fastutil.ints.IntArrayList;
import it.unimi.dsi.fastutil.longs.LongArrayList;
import jakarta.annotation.Nullable;

import java.util.List;

import static com.google.common.base.MoreObjects.toStringHelper;
import static com.google.common.base.Verify.verify;
import static io.trino.operator.project.PageProcessor.MAX_BATCH_SIZE;
import static io.trino.spi.block.PageBuilderStatus.DEFAULT_MAX_PAGE_SIZE_IN_BYTES;

public class LookupJoinPageBuilder
{
    private final IntArrayList probeIndexBuilder = new IntArrayList();
    private final LongArrayList buildPositionBuilder = new LongArrayList();
    private final PageBuilder buildPageBuilder;
    private final int buildOutputChannelCount;
    @Nullable
    private LookupSource batchedLookupSource;
    private boolean useBatchedBuild;
    private boolean tracksVisitedPositions;
    private boolean hasBuildNulls;
    private long estimatedBuildBytes;
    private long estimatedBuildRowSize = -1;
    private int[] scratchBlockIndices = new int[0];
    private int[] scratchBlockPositions = new int[0];
    private long estimatedProbeBlockBytes;
    private long estimatedProbeRowSize = -1;
    private int previousPosition = -1;
    private boolean isSequentialProbeIndices = true;
    private boolean repeatBuildRow;

    public LookupJoinPageBuilder(List<Type> buildTypes)
    {
        this.buildPageBuilder = new PageBuilder(buildTypes);
        this.buildOutputChannelCount = buildTypes.size();
    }

    void setLookupSource(LookupSource lookupSource)
    {
        if (lookupSource.supportsBatchedOutput()) {
            this.batchedLookupSource = lookupSource;
            this.useBatchedBuild = true;
            this.tracksVisitedPositions = lookupSource.tracksVisitedPositions();
            long positions = lookupSource.getJoinPositionCount();
            long avgBytes = positions > 0 ? lookupSource.getInMemorySizeInBytes() / positions : 0;
            this.estimatedBuildRowSize = buildOutputChannelCount == 0 ? 0 : Math.max(8L * buildOutputChannelCount, avgBytes);
        }
    }

    boolean isUsingBatchedBuild()
    {
        return useBatchedBuild;
    }

    int appendBatchedMatches(JoinProbe probe, long[] joinPositions, int startPos, int endPos, int[] matchCountOut)
    {
        long probeRowSize = getEstimatedProbeRowSize(probe);
        long rowBytes = Integer.BYTES + probeRowSize + estimatedBuildRowSize;
        int currentSize = probeIndexBuilder.size();
        int maxByCount = MAX_BATCH_SIZE - currentSize;
        long remainingBytes = DEFAULT_MAX_PAGE_SIZE_IN_BYTES - (estimatedProbeBlockBytes + estimatedBuildBytes);
        int maxNewRows;
        if (maxByCount <= 0 || remainingBytes <= 0) {
            maxNewRows = 0;
        }
        else if (rowBytes <= 0) {
            maxNewRows = maxByCount;
        }
        else {
            long maxByBytes = (remainingBytes + rowBytes - 1) / rowBytes;
            maxNewRows = (int) Math.min(maxByCount, maxByBytes);
        }

        if (maxNewRows <= 0) {
            matchCountOut[0] = 0;
            return startPos;
        }

        boolean recordBuildPositions = buildOutputChannelCount > 0 || tracksVisitedPositions;
        int maxPossible = Math.min(maxNewRows, endPos - startPos);
        probeIndexBuilder.ensureCapacity(currentSize + maxPossible);
        if (recordBuildPositions) {
            buildPositionBuilder.ensureCapacity(currentSize + maxPossible);
        }

        int prev = previousPosition;
        boolean sequential = isSequentialProbeIndices;
        int added = 0;
        int p = startPos;
        for (; p < endPos; p++) {
            long jp = joinPositions[p];
            if (jp >= 0) {
                sequential &= (p == prev + 1 || prev == -1);
                prev = p;
                probeIndexBuilder.add(p);
                if (recordBuildPositions) {
                    buildPositionBuilder.add(jp);
                }
                added++;
                if (added == maxNewRows) {
                    p++;
                    break;
                }
            }
        }

        if (added > 0) {
            previousPosition = prev;
            isSequentialProbeIndices = sequential;
            estimatedProbeBlockBytes += (long) added * (Integer.BYTES + probeRowSize);
            estimatedBuildBytes += (long) added * estimatedBuildRowSize;
        }
        matchCountOut[0] = added;
        return p;
    }

    public boolean isFull()
    {
        long buildBytes = useBatchedBuild ? estimatedBuildBytes : buildPageBuilder.getSizeInBytes();
        int positions = useBatchedBuild ? probeIndexBuilder.size() : buildPageBuilder.getPositionCount();
        return estimatedProbeBlockBytes + buildBytes >= DEFAULT_MAX_PAGE_SIZE_IN_BYTES ||
                positions >= MAX_BATCH_SIZE ||
                (!useBatchedBuild && buildPageBuilder.isFull());
    }

    public boolean isEmpty()
    {
        return probeIndexBuilder.isEmpty() && (useBatchedBuild || buildPageBuilder.isEmpty());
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
        buildPositionBuilder.clear();
        if (!useBatchedBuild || !buildPageBuilder.isEmpty()) {
            buildPageBuilder.reset();
        }
        hasBuildNulls = false;
        estimatedBuildBytes = 0;
        estimatedProbeBlockBytes = 0;
        estimatedProbeRowSize = -1;
        previousPosition = -1;
        isSequentialProbeIndices = true;
        repeatBuildRow = false;
    }

    /**
     * append the index for the probe and copy the row for the build
     */
    public void appendRow(JoinProbe probe, LookupSource lookupSource, long joinPosition)
    {
        // probe side
        appendProbeIndex(probe);

        // build side
        if (useBatchedBuild) {
            if (buildOutputChannelCount > 0 || tracksVisitedPositions) {
                buildPositionBuilder.add(joinPosition);
                estimatedBuildBytes += estimatedBuildRowSize;
            }
            return;
        }
        buildPageBuilder.declarePosition();
        lookupSource.appendTo(joinPosition, buildPageBuilder, 0);
    }

    /**
     * append the index for the probe and append nulls for the build
     */
    public void appendNullForBuild(JoinProbe probe)
    {
        // probe side
        appendProbeIndex(probe);

        // build side
        if (useBatchedBuild) {
            if (buildOutputChannelCount > 0 || tracksVisitedPositions) {
                buildPositionBuilder.add(-1L);
                hasBuildNulls = true;
                estimatedBuildBytes += estimatedBuildRowSize;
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

        int outputPositions = probeIndexBuilder.size();
        verify(useBatchedBuild || buildPageBuilder.getPositionCount() == outputPositions);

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
        if (buildOutputChannelCount > 0 || (useBatchedBuild && tracksVisitedPositions)) {
            if (useBatchedBuild && outputPositions > 0) {
                ensureScratchCapacity(outputPositions);
                batchedLookupSource.buildOutputBlocks(
                        buildPositionBuilder.elements(),
                        outputPositions,
                        hasBuildNulls,
                        scratchBlockIndices,
                        scratchBlockPositions,
                        buildPageBuilder,
                        blocks,
                        offset);
            }
            else if (buildOutputChannelCount > 0) {
                for (int i = 0; i < buildOutputChannelCount; i++) {
                    blocks[offset + i] = buildPageBuilder.getBlockBuilder(i).build();
                    verify(blocks[offset + i].getPositionCount() == outputPositions);
                }
            }
        }
        return new Page(outputPositions, blocks);
    }

    private void ensureScratchCapacity(int positionCount)
    {
        if (scratchBlockIndices.length < positionCount) {
            scratchBlockIndices = new int[positionCount];
            scratchBlockPositions = new int[positionCount];
        }
    }

    private Page buildRepeatedPage(JoinProbe probe)
    {
        // Build match can be repeated only if there is a single build row match
        // and probe join channels are run length encoded.
        verify(probe.areProbeJoinChannelsRunLengthEncoded());
        verify(useBatchedBuild ? probeIndexBuilder.size() == 1 : buildPageBuilder.getPositionCount() == 1);
        verify(probeIndexBuilder.size() == 1);
        verify(probeIndexBuilder.getInt(0) == 0);

        int positionCount = probe.getPage().getPositionCount();
        int[] probeOutputChannels = probe.getOutputChannels();
        Block[] blocks = new Block[probeOutputChannels.length + buildOutputChannelCount];

        for (int i = 0; i < probeOutputChannels.length; i++) {
            blocks[i] = probe.getPage().getBlock(probeOutputChannels[i]);
        }

        int offset = probeOutputChannels.length;
        if (buildOutputChannelCount > 0 || (useBatchedBuild && tracksVisitedPositions)) {
            if (useBatchedBuild) {
                ensureScratchCapacity(1);
                batchedLookupSource.buildOutputBlocks(
                        buildPositionBuilder.elements(),
                        1,
                        hasBuildNulls,
                        scratchBlockIndices,
                        scratchBlockPositions,
                        buildPageBuilder,
                        blocks,
                        offset);
                for (int i = 0; i < buildOutputChannelCount; i++) {
                    blocks[offset + i] = RunLengthEncodedBlock.create(blocks[offset + i], positionCount);
                }
            }
            else {
                for (int i = 0; i < buildOutputChannelCount; i++) {
                    Block buildBlock = buildPageBuilder.getBlockBuilder(i).build();
                    blocks[offset + i] = RunLengthEncodedBlock.create(buildBlock, positionCount);
                }
            }
        }

        return new Page(positionCount, blocks);
    }

    @Override
    public String toString()
    {
        long buildBytes = useBatchedBuild ? estimatedBuildBytes : buildPageBuilder.getSizeInBytes();
        int positions = useBatchedBuild ? probeIndexBuilder.size() : buildPageBuilder.getPositionCount();
        return toStringHelper(this)
                .add("estimatedSize", estimatedProbeBlockBytes + buildBytes)
                .add("positionCount", positions)
                .toString();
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
        // It can be shown that the output page is bounded within range [buildPageBuilder.getSizeInBytes(), buildPageBuilder.getSizeInBytes + probe.getPage().getSizeInBytes()].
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
