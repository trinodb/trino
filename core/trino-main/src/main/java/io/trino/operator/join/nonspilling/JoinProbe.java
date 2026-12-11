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

import com.google.common.primitives.Ints;
import io.trino.operator.InterpretedHashGenerator;
import io.trino.operator.join.LookupSource;
import io.trino.operator.join.NullablePositions;
import io.trino.spi.Page;
import io.trino.spi.block.Block;
import io.trino.spi.block.RunLengthEncodedBlock;

import java.util.Arrays;
import java.util.List;
import java.util.Optional;

import static com.google.common.base.Verify.verify;
import static java.util.Objects.requireNonNull;

/**
 * This class eagerly calculates all join positions and stores them in an array
 * PageJoiner is responsible for ensuring that only the first position is processed for RLE with no or single build row match
 */
public class JoinProbe
{
    public static class JoinProbeFactory
    {
        private final int[] probeOutputChannels;
        private final int[] probeJoinChannels;
        private final boolean hasFilter;
        private final InterpretedHashGenerator hashGenerator;

        public JoinProbeFactory(List<Integer> probeOutputChannels, List<Integer> probeJoinChannels, boolean hasFilter, InterpretedHashGenerator hashGenerator)
        {
            this.probeOutputChannels = Ints.toArray(requireNonNull(probeOutputChannels, "probeOutputChannels is null"));
            this.probeJoinChannels = Ints.toArray(requireNonNull(probeJoinChannels, "probeJoinChannels is null"));
            this.hasFilter = hasFilter;
            this.hashGenerator = requireNonNull(hashGenerator, "hashGenerator is null");
        }

        public JoinProbe createJoinProbe(Page page, LookupSource lookupSource)
        {
            Page probePage = page.getColumns(probeJoinChannels);
            return new JoinProbe(probeOutputChannels, page, probePage, lookupSource, hasFilter, hashGenerator);
        }
    }

    private final int[] probeOutputChannels;
    private final Page page;
    private final long[] joinPositionCache;
    private final boolean isRle;
    private int position = -1;

    private JoinProbe(int[] probeOutputChannels, Page page, Page probePage, LookupSource lookupSource, boolean hasFilter, InterpretedHashGenerator hashGenerator)
    {
        this.probeOutputChannels = requireNonNull(probeOutputChannels, "probeOutputChannels is null");
        this.page = requireNonNull(page, "page is null");

        // if filter channels are not RLE encoded, then every probe
        // row might be unique and must be matched independently
        this.isRle = !hasFilter && hasOnlyRleBlocks(probePage);
        joinPositionCache = fillCache(lookupSource, page, probePage, isRle, hashGenerator);
    }

    public int[] getOutputChannels()
    {
        return probeOutputChannels;
    }

    public boolean advanceNextPosition()
    {
        verify(++position <= page.getPositionCount(), "already finished");
        return !isFinished();
    }

    public void finish()
    {
        position = page.getPositionCount();
    }

    public boolean isFinished()
    {
        return position == page.getPositionCount();
    }

    public long getCurrentJoinPosition()
    {
        return joinPositionCache[position];
    }

    public int getPosition()
    {
        return position;
    }

    public boolean areProbeJoinChannelsRunLengthEncoded()
    {
        return isRle;
    }

    public Page getPage()
    {
        return page;
    }

    long[] getJoinPositionCache()
    {
        return joinPositionCache;
    }

    void advanceTo(int newPosition)
    {
        verify(newPosition >= position && newPosition <= page.getPositionCount(), "invalid position");
        position = newPosition;
    }

    private static long[] fillCache(
            LookupSource lookupSource,
            Page page,
            Page probePage,
            boolean isRle,
            InterpretedHashGenerator hashGenerator)
    {
        int positionCount = page.getPositionCount();

        Block[] nullableBlocks = new Block[probePage.getChannelCount()];
        int nullableBlocksCount = 0;
        for (int channel = 0; channel < probePage.getChannelCount(); channel++) {
            Block probeBlock = probePage.getBlock(channel);
            if (probeBlock.mayHaveNull()) {
                nullableBlocks[nullableBlocksCount++] = probeBlock;
            }
        }

        if (isRle) {
            long[] joinPositionCache;
            // Null values cannot be joined, so if any column contains null, there is no match
            boolean anyAllNullsBlock = false;
            for (int i = 0; i < nullableBlocksCount; i++) {
                Block nullableBlock = nullableBlocks[i];
                if (nullableBlock.isNull(0)) {
                    anyAllNullsBlock = true;
                    break;
                }
            }
            if (anyAllNullsBlock) {
                joinPositionCache = new long[1];
                joinPositionCache[0] = -1;
            }
            else {
                joinPositionCache = new long[positionCount];
                // We can fall back to processing all positions in case there are multiple build rows matched for the first probe position
                Arrays.fill(joinPositionCache, lookupSource.getJoinPosition(0, probePage, page));
            }

            return joinPositionCache;
        }

        long[] joinPositionCache = new long[positionCount];
        Optional<int[]> nonNullPositions = NullablePositions.getNonNullPositions(nullableBlocks, nullableBlocksCount, positionCount);
        boolean requiresHash = lookupSource.requiresExternalHash();
        if (nonNullPositions.isPresent()) {
            int[] positions = nonNullPositions.get();
            Arrays.fill(joinPositionCache, -1);
            long[] hashes = null;
            if (requiresHash) {
                hashes = new long[positionCount];
                hashGenerator.hashNonNulls(probePage, positions, hashes);
            }
            lookupSource.getJoinPosition(positions, probePage, page, hashes, joinPositionCache);
            return joinPositionCache;
        }

        long[] hashes = null;
        if (requiresHash) {
            hashes = new long[positionCount];
            hashGenerator.hash(probePage, 0, positionCount, hashes);
        }
        lookupSource.getJoinPositionRange(positionCount, probePage, page, hashes, joinPositionCache);

        return joinPositionCache;
    }

    private static boolean hasOnlyRleBlocks(Page probePage)
    {
        if (probePage.getChannelCount() == 0) {
            return false;
        }

        for (int i = 0; i < probePage.getChannelCount(); i++) {
            if (!(probePage.getBlock(i) instanceof RunLengthEncodedBlock)) {
                return false;
            }
        }
        return true;
    }
}
