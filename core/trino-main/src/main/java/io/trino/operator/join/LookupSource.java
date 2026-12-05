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
package io.trino.operator.join;

import io.trino.annotation.NotThreadSafe;
import io.trino.spi.Page;
import io.trino.spi.PageBuilder;
import io.trino.spi.block.Block;
import jakarta.annotation.Nullable;

import java.io.Closeable;
import java.util.List;

@NotThreadSafe
public interface LookupSource
        extends Closeable
{
    long getInMemorySizeInBytes();

    long getJoinPositionCount();

    long joinPositionWithinPartition(long joinPosition);

    default boolean requiresExternalHash()
    {
        return true;
    }

    /**
     * The `rawHashes` and `result` arrays are global to the entire processed page (thus, the same size),
     * while the `positions` array may hold any number of selected positions from this page
     */
    default void getJoinPosition(int[] positions, Page hashChannelsPage, Page allChannelsPage, long[] rawHashes, long[] result)
    {
        for (int i = 0; i < positions.length; i++) {
            result[positions[i]] = getJoinPosition(positions[i], hashChannelsPage, allChannelsPage, rawHashes[positions[i]]);
        }
    }

    default void getJoinPositionRange(int positionCount, Page hashChannelsPage, Page allChannelsPage, long[] rawHashes, long[] result)
    {
        int[] allPositions = new int[positionCount];
        for (int i = 0; i < positionCount; i++) {
            allPositions[i] = i;
        }
        getJoinPosition(allPositions, hashChannelsPage, allChannelsPage, rawHashes, result);
    }

    long getJoinPosition(int position, Page hashChannelsPage, Page allChannelsPage, long rawHash);

    long getJoinPosition(int position, Page hashChannelsPage, Page allChannelsPage);

    long getNextJoinPosition(long currentJoinPosition, int probePosition, Page allProbeChannelsPage);

    void appendTo(long position, PageBuilder pageBuilder, int outputChannelOffset);

    default boolean supportsBatchedOutput()
    {
        return false;
    }

    default boolean hasFilter()
    {
        return true;
    }

    default boolean hasPositionLinks()
    {
        return true;
    }

    default boolean tracksVisitedPositions()
    {
        return false;
    }

    @Nullable
    default List<Block>[] getOutputChannels()
    {
        return null;
    }

    @Nullable
    default long[] getBlockAddresses()
    {
        return null;
    }

    default long decodeBlockAddress(long joinPosition)
    {
        throw new UnsupportedOperationException();
    }

    default void buildOutputBlocks(
            long[] joinPositions,
            int positionCount,
            boolean hasNulls,
            int[] scratchBlockIndices,
            int[] scratchBlockPositions,
            PageBuilder pageBuilder,
            Block[] outputBlocks,
            int outputOffset)
    {
        throw new UnsupportedOperationException();
    }

    boolean isJoinPositionEligible(long currentJoinPosition, int probePosition, Page allProbeChannelsPage);

    boolean isEmpty();

    @Override
    void close();
}
