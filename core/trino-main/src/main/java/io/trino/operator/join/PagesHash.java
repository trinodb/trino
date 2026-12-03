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

import io.trino.spi.Page;
import io.trino.spi.PageBuilder;
import io.trino.spi.block.Block;
import jakarta.annotation.Nullable;

import java.util.List;

public interface PagesHash
{
    int getPositionCount();

    long getInMemorySizeInBytes();

    default boolean requiresExternalHash()
    {
        return true;
    }

    int getAddressIndex(int position, Page hashChannelsPage);

    int getAddressIndex(int rightPosition, Page hashChannelsPage, long rawHash);

    int[] getAddressIndex(int[] positions, Page hashChannelsPage, long[] rawHashes);

    default int[] getAddressIndexRange(int positionCount, Page hashChannelsPage, long[] rawHashes)
    {
        int[] allPositions = new int[positionCount];
        for (int i = 0; i < positionCount; i++) {
            allPositions[i] = i;
        }
        return getAddressIndex(allPositions, hashChannelsPage, rawHashes);
    }

    void appendTo(long position, PageBuilder pageBuilder, int outputChannelOffset);

    default boolean supportsBatchedOutput()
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

    static int getHashPosition(long rawHash, long mask)
    {
        // Avalanches the bits of a long integer by applying the finalisation step of MurmurHash3.
        //
        // This function implements the finalisation step of Austin Appleby's <a href="http://sites.google.com/site/murmurhash/">MurmurHash3</a>.
        // Its purpose is to avalanche the bits of the argument to within 0.25% bias. It is used, among other things, to scramble quickly (but deeply) the hash
        // values returned by {@link Object#hashCode()}.
        //

        rawHash ^= rawHash >>> 33;
        rawHash *= 0xFF51AFD7ED558CCDL;
        rawHash ^= rawHash >>> 33;
        rawHash *= 0xC4CEB9FE1A85EC53L;
        rawHash ^= rawHash >>> 33;

        return (int) (rawHash & mask);
    }
}
