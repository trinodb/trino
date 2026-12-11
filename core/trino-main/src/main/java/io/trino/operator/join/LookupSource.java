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
import io.trino.spi.UncheckedCloseable;
import io.trino.spi.block.Block;
import jakarta.annotation.Nullable;

import java.util.List;

@NotThreadSafe
public interface LookupSource
        extends UncheckedCloseable
{
    long getInMemorySizeInBytes();

    long getJoinPositionCount();

    long joinPositionWithinPartition(long joinPosition);

    /**
     * Returns whether callers must compute and pass {@code rawHashes} to
     * {@link #getJoinPosition(int[], Page, Page, long[], long[])} and
     * {@link #getJoinPositionRange(int, Page, Page, long[], long[])}.
     * When {@code false}, this lookup source computes hashes internally and {@code rawHashes} may be {@code null}.
     */
    default boolean requiresExternalHash()
    {
        return true;
    }

    /**
     * Looks up join positions for the selected {@code positions}.
     * {@code result} (and {@code rawHashes}, when non-null) are indexed by page position.
     * {@code rawHashes} may be {@code null} when {@link #requiresExternalHash()} returns {@code false}.
     */
    default void getJoinPosition(int[] positions, Page hashChannelsPage, Page allChannelsPage, @Nullable long[] rawHashes, long[] result)
    {
        if (rawHashes == null) {
            for (int i = 0; i < positions.length; i++) {
                result[positions[i]] = getJoinPosition(positions[i], hashChannelsPage, allChannelsPage);
            }
            return;
        }
        for (int i = 0; i < positions.length; i++) {
            result[positions[i]] = getJoinPosition(positions[i], hashChannelsPage, allChannelsPage, rawHashes[positions[i]]);
        }
    }

    /**
     * Looks up join positions for the contiguous range {@code [0, positionCount)}.
     * {@code rawHashes} may be {@code null} when {@link #requiresExternalHash()} returns {@code false}.
     */
    default void getJoinPositionRange(int positionCount, Page hashChannelsPage, Page allChannelsPage, @Nullable long[] rawHashes, long[] result)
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

    /**
     * Returns whether this lookup source has a non-equi join filter that must be checked per match.
     */
    default boolean hasFilter()
    {
        return true;
    }

    /**
     * Returns whether any build key has multiple rows linked via {@link #getNextJoinPosition}.
     */
    default boolean hasPositionLinks()
    {
        return true;
    }

    /**
     * Returns whether this lookup source records visited build positions (for right/full outer joins).
     */
    default boolean tracksVisitedPositions()
    {
        return false;
    }

    /**
     * Returns an optional capability for gathering build-side output rows in batches, or {@code null}
     * if this lookup source only supports row-by-row {@link #appendTo}.
     */
    @Nullable
    default BatchedOutput batchedOutput()
    {
        return null;
    }

    boolean isJoinPositionEligible(long currentJoinPosition, int probePosition, Page allProbeChannelsPage);

    boolean isEmpty();

    interface BatchedOutput
    {
        /**
         * Appends up to {@code positionCount} build-side rows specified by
         * {@code joinPositions[offset..offset + positionCount)} into {@code pageBuilder},
         * stopping once the size of {@code pageBuilder} plus {@code probeRowSizeInBytes} for every
         * appended row reaches {@code maxSizeInBytes}, or {@code pageBuilder.isFull()}
         * (always appending at least one row when {@code positionCount > 0}). Returns the number of rows appended.
         * <p>
         * When {@code hasNulls} is true, negative join positions append nulls on all build output
         * channels. Outer lookup sources record all non-negative appended join positions as visited
         * even when {@code pageBuilder} has zero build output channels.
         */
        int appendTo(
                long[] joinPositions,
                int offset,
                int positionCount,
                boolean hasNulls,
                int[] scratchBlockIndices,
                int[] scratchBlockPositions,
                PageBuilder pageBuilder,
                long probeRowSizeInBytes,
                long maxSizeInBytes);

        /**
         * Returns the build blocks for each output channel for multi-partition flattening, or {@code null}
         * if this source cannot be flattened across partitions.
         */
        @Nullable
        default List<Block>[] outputChannelBlocks()
        {
            return null;
        }

        /**
         * Returns a read-only backing array of packed {@link io.trino.operator.SyntheticAddress} values
         * valid for indices {@code [0, joinPositionCount)}, or {@code null} if addresses must be decoded
         * through {@link #decodeBlockAddress(long)}.
         */
        @Nullable
        default long[] blockAddresses()
        {
            return null;
        }

        /**
         * Returns the retained size in bytes of any internal structures owned by this capability.
         */
        default long getRetainedSizeInBytes()
        {
            return 0;
        }

        /**
         * Returns the packed {@link io.trino.operator.SyntheticAddress} for {@code joinPosition}.
         */
        default long decodeBlockAddress(long joinPosition)
        {
            throw new UnsupportedOperationException();
        }
    }
}
