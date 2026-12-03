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

import io.trino.operator.HashArraySizeSupplier;
import io.trino.operator.InterpretedHashGenerator;
import io.trino.operator.PagesHashStrategy;
import io.trino.spi.Page;
import io.trino.spi.PageBuilder;
import io.trino.spi.block.Block;
import it.unimi.dsi.fastutil.ints.IntArrayList;
import it.unimi.dsi.fastutil.longs.LongArrayList;
import it.unimi.dsi.fastutil.objects.ObjectArrayList;
import jakarta.annotation.Nullable;

import java.util.Arrays;
import java.util.List;
import java.util.Optional;

import static io.airlift.slice.SizeOf.instanceSize;
import static io.airlift.slice.SizeOf.sizeOf;
import static io.airlift.slice.SizeOf.sizeOfByteArray;
import static io.airlift.slice.SizeOf.sizeOfIntArray;
import static io.trino.operator.SyntheticAddress.encodeSyntheticAddress;
import static io.trino.operator.join.PagesHash.getHashPosition;
import static java.lang.Math.toIntExact;
import static java.util.Objects.requireNonNull;

/**
 * The PagesHash object that handles all cases - single/multi channel joins
 * with any types.
 * This implementation assumes arrays used in the hash are always a power of 2
 */
public final class DefaultPagesHash
        implements PagesHash
{
    private static final int INSTANCE_SIZE = instanceSize(DefaultPagesHash.class);
    private final int positionCount;
    private final PagesHashStrategy pagesHashStrategy;
    @Nullable
    private final JoinOutputGatherer outputGatherer;
    // Resolves a row number to its (block index, position) for output.
    private final BlockPositionIndex blockPositionIndex;

    private final int mask;
    private final int[] keys;
    private final long size;

    // Native array of hashes for faster collisions resolution compared
    // to accessing values in blocks. We use bytes to reduce memory foot print
    // and there is no performance gain from storing full hashes
    private final byte[] positionToHashes;

    public DefaultPagesHash(
            LongArrayList addresses,
            PagesHashStrategy pagesHashStrategy,
            List<ObjectArrayList<Block>> channels,
            IntArrayList positionCounts,
            List<Integer> joinChannels,
            InterpretedHashGenerator hashGenerator,
            PositionLinks.FactoryBuilder positionLinks,
            HashArraySizeSupplier hashArraySizeSupplier)
    {
        requireNonNull(addresses, "addresses is null");
        this.positionCount = addresses.size();
        this.pagesHashStrategy = requireNonNull(pagesHashStrategy, "pagesHashStrategy is null");
        this.outputGatherer = JoinOutputGatherer.create(pagesHashStrategy.getOutputChannels());
        requireNonNull(positionCounts, "positionCounts is null");
        blockPositionIndex = new BlockPositionIndex(positionCounts);

        // reserve memory for the arrays
        int hashSize = hashArraySizeSupplier.getHashArraySize(positionCount);

        mask = hashSize - 1;
        keys = new int[hashSize];
        Arrays.fill(keys, -1);

        positionToHashes = new byte[positionCount];

        int pageCount = positionCounts.size();
        int maxPagePositions = 0;
        for (int pageIndex = 0; pageIndex < pageCount; pageIndex++) {
            maxPagePositions = Math.max(maxPagePositions, positionCounts.getInt(pageIndex));
        }
        long[] pageHashes = new long[maxPagePositions];
        Block[] joinBlocks = new Block[joinChannels.size()];
        Block[] nullableBlocks = new Block[joinChannels.size()];

        int offset = 0;
        for (int pageIndex = 0; pageIndex < pageCount; pageIndex++) {
            int pagePositions = positionCounts.getInt(pageIndex);
            int nullableCount = 0;
            for (int channelIndex = 0; channelIndex < joinChannels.size(); channelIndex++) {
                Block block = channels.get(joinChannels.get(channelIndex)).get(pageIndex);
                joinBlocks[channelIndex] = block;
                if (block.mayHaveNull()) {
                    nullableBlocks[nullableCount++] = block;
                }
            }

            Optional<int[]> nonNullPositions = NullablePositions.getNonNullPositions(
                    nullableBlocks, nullableCount, pagePositions);

            if (nonNullPositions.isEmpty()) {
                hashGenerator.hashBlocksBatched(joinBlocks, pageHashes, 0, pagePositions);
                indexRange(positionLinks, offset, pagePositions, pageHashes);
            }
            else {
                int[] positions = nonNullPositions.get();
                hashGenerator.hashNonNulls(joinBlocks, positions, pageHashes);
                indexPositions(positionLinks, offset, positions, pageHashes);
            }
            offset += pagePositions;
        }

        size = sizeOf(addresses.elements()) + pagesHashStrategy.getSizeInBytes() +
                sizeOf(keys) + sizeOf(positionToHashes) + blockPositionIndex.getRetainedSizeInBytes();
    }

    private void indexRange(PositionLinks.FactoryBuilder positionLinks, int offset, int length, long[] pageHashes)
    {
        for (int index = 0; index < length; index++) {
            int position = offset + index;
            long hash = pageHashes[index];
            positionToHashes[position] = (byte) hash;
            int bucket = getHashPosition(hash, mask);
            insertValue(positionLinks, position, (byte) hash, bucket);
        }
    }

    private void indexPositions(PositionLinks.FactoryBuilder positionLinks, int offset, int[] positions, long[] pageHashes)
    {
        for (int index : positions) {
            int position = offset + index;
            long hash = pageHashes[index];
            positionToHashes[position] = (byte) hash;
            int bucket = getHashPosition(hash, mask);
            insertValue(positionLinks, position, (byte) hash, bucket);
        }
    }

    private void insertValue(PositionLinks.FactoryBuilder positionLinks, int realPosition, byte hash, int pos)
    {
        // look for an empty slot or a slot containing this key
        while (keys[pos] != -1) {
            int currentKey = keys[pos];
            if (hash == positionToHashes[currentKey] && positionEqualsPositionIgnoreNulls(currentKey, realPosition)) {
                // found a slot for this key
                // link the new key position to the current key position
                realPosition = positionLinks.link(realPosition, currentKey);

                // key[pos] updated outside of this loop
                break;
            }
            // increment position and mask to handler wrap around
            pos = (pos + 1) & mask;
        }

        keys[pos] = realPosition;
    }

    @Override
    public int getPositionCount()
    {
        return positionCount;
    }

    @Override
    public long getInMemorySizeInBytes()
    {
        return INSTANCE_SIZE + size;
    }

    @Override
    public int getAddressIndex(int position, Page hashChannelsPage)
    {
        return getAddressIndex(position, hashChannelsPage, pagesHashStrategy.hashRow(position, hashChannelsPage));
    }

    @Override
    public int getAddressIndex(int rightPosition, Page hashChannelsPage, long rawHash)
    {
        int pos = getHashPosition(rawHash, mask);

        while (keys[pos] != -1) {
            if (positionEqualsCurrentRowIgnoreNulls(keys[pos], (byte) rawHash, rightPosition, hashChannelsPage)) {
                return keys[pos];
            }
            // increment position and mask to handler wrap around
            pos = (pos + 1) & mask;
        }
        return -1;
    }

    @Override
    public int[] getAddressIndex(int[] positions, Page hashChannelsPage, long[] rawHashes)
    {
        int positionCount = positions.length;
        int[] hashPositions = calculateHashPositions(positions, rawHashes, positionCount);

        int[] found = new int[positionCount];
        int foundCount = 0;
        int[] result = new int[positionCount];
        Arrays.fill(result, -1);
        int[] foundKeys = new int[positionCount];

        // Search for positions in the hash array. This is the most CPU-consuming part as
        // it relies on random memory accesses
        findPositions(positionCount, hashPositions, foundKeys);
        // Found positions are put into `found` array
        for (int i = 0; i < positionCount; i++) {
            if (foundKeys[i] != -1) {
                found[foundCount++] = i;
            }
        }

        // At this step we determine if the found keys were indeed the proper ones or it is a hash collision.
        // The result array is updated for the found ones, while the collisions land into `remaining` array.
        int remainingCount = checkFoundPositions(positions, hashChannelsPage, rawHashes, found, foundCount, result, foundKeys);
        int[] remaining = found; // Rename for readability

        // At this point for any reasoable load factor of a hash array (< .75), there is no more than
        // 10 - 15% of positions left. We search for them in a sequential order and update the result array.
        findRemainingPositions(positions, hashChannelsPage, rawHashes, hashPositions, result, remainingCount, remaining);

        return result;
    }

    private void findRemainingPositions(int[] positions, Page hashChannelsPage, long[] rawHashes, int[] hashPositions, int[] result, int remainingCount, int[] remaining)
    {
        for (int i = 0; i < remainingCount; i++) {
            int index = remaining[i];
            int position = (hashPositions[index] + 1) & mask; // hashPositions[index] position has already been checked

            while (keys[position] != -1) {
                if (positionEqualsCurrentRowIgnoreNulls(keys[position], (byte) rawHashes[positions[index]], positions[index], hashChannelsPage)) {
                    result[index] = keys[position];
                    break;
                }
                // increment position and mask to handler wrap around
                position = (position + 1) & mask;
            }
        }
    }

    private int checkFoundPositions(
            int[] positions,
            Page hashChannelsPage,
            long[] rawHashes,
            int[] found,
            int foundCount,
            int[] result,
            int[] foundKeys)
    {
        int[] remaining = found; // Rename for readability
        int remainingCount = 0;
        for (int i = 0; i < foundCount; i++) {
            int index = found[i];
            if (positionEqualsCurrentRowIgnoreNulls(foundKeys[index], (byte) rawHashes[positions[index]], positions[index], hashChannelsPage)) {
                result[index] = foundKeys[index];
            }
            else {
                remaining[remainingCount++] = index;
            }
        }
        return remainingCount;
    }

    private void findPositions(int positionCount, int[] hashPositions, int[] foundKeys)
    {
        for (int i = 0; i < positionCount; i++) {
            foundKeys[i] = keys[hashPositions[i]];
        }
    }

    private int[] calculateHashPositions(int[] positions, long[] rawHashes, int positionCount)
    {
        int[] hashPositions = new int[positionCount];

        for (int i = 0; i < positionCount; i++) {
            hashPositions[i] = getHashPosition(rawHashes[positions[i]], mask);
        }
        return hashPositions;
    }

    @Override
    public void appendTo(long position, PageBuilder pageBuilder, int outputChannelOffset)
    {
        int rowNumber = toIntExact(position);
        int blockIndex = blockPositionIndex.decodeBlockIndex(rowNumber);
        pagesHashStrategy.appendTo(blockIndex, blockPositionIndex.decodePosition(rowNumber, blockIndex), pageBuilder, outputChannelOffset);
    }

    @Override
    public boolean supportsBatchedOutput()
    {
        return outputGatherer != null;
    }

    @Override
    public List<Block>[] getOutputChannels()
    {
        return pagesHashStrategy.getOutputChannels();
    }

    @Override
    public long decodeBlockAddress(long joinPosition)
    {
        int rowNumber = (int) joinPosition;
        int blockIndex = blockPositionIndex.decodeBlockIndex(rowNumber);
        return encodeSyntheticAddress(blockIndex, blockPositionIndex.decodePosition(rowNumber, blockIndex));
    }

    @Override
    public void buildOutputBlocks(
            long[] joinPositions,
            int positionCount,
            boolean hasNulls,
            int[] scratchBlockIndices,
            int[] scratchBlockPositions,
            PageBuilder pageBuilder,
            Block[] outputBlocks,
            int outputOffset)
    {
        if (outputGatherer.getChannelCount() == 0) {
            return;
        }
        if (!hasNulls) {
            for (int i = 0; i < positionCount; i++) {
                int rowNumber = (int) joinPositions[i];
                int blockIndex = blockPositionIndex.decodeBlockIndex(rowNumber);
                scratchBlockIndices[i] = blockIndex;
                scratchBlockPositions[i] = blockPositionIndex.decodePosition(rowNumber, blockIndex);
            }
        }
        else {
            for (int i = 0; i < positionCount; i++) {
                long jp = joinPositions[i];
                if (jp < 0) {
                    scratchBlockIndices[i] = -1;
                    scratchBlockPositions[i] = 0;
                }
                else {
                    int rowNumber = (int) jp;
                    int blockIndex = blockPositionIndex.decodeBlockIndex(rowNumber);
                    scratchBlockIndices[i] = blockIndex;
                    scratchBlockPositions[i] = blockPositionIndex.decodePosition(rowNumber, blockIndex);
                }
            }
        }
        outputGatherer.gather(scratchBlockIndices, scratchBlockPositions, positionCount, hasNulls, pageBuilder, outputBlocks, outputOffset);
    }

    private boolean positionEqualsCurrentRowIgnoreNulls(int leftPosition, byte rawHash, int rightPosition, Page rightPage)
    {
        if (positionToHashes[leftPosition] != rawHash) {
            return false;
        }

        int blockIndex = blockPositionIndex.decodeBlockIndex(leftPosition);
        int blockPosition = blockPositionIndex.decodePosition(leftPosition, blockIndex);

        return pagesHashStrategy.positionEqualsRowIgnoreNulls(blockIndex, blockPosition, rightPosition, rightPage);
    }

    private boolean positionEqualsPositionIgnoreNulls(int leftPosition, int rightPosition)
    {
        int leftBlockIndex = blockPositionIndex.decodeBlockIndex(leftPosition);
        int leftBlockPosition = blockPositionIndex.decodePosition(leftPosition, leftBlockIndex);

        int rightBlockIndex = blockPositionIndex.decodeBlockIndex(rightPosition);
        int rightBlockPosition = blockPositionIndex.decodePosition(rightPosition, rightBlockIndex);

        return pagesHashStrategy.positionEqualsPositionIgnoreNulls(leftBlockIndex, leftBlockPosition, rightBlockIndex, rightBlockPosition);
    }

    public static long getEstimatedRetainedSizeInBytes(
            int positionCount,
            HashArraySizeSupplier hashArraySizeSupplier,
            LongArrayList addresses,
            List<ObjectArrayList<Block>> channels,
            long blocksSizeInBytes)
    {
        int blockCount = 0;
        if (!channels.isEmpty()) {
            blockCount = channels.getFirst().size();
        }
        return sizeOf(addresses.elements()) +
                (channels.size() > 0 ? sizeOf(channels.get(0).elements()) * channels.size() : 0) +
                blocksSizeInBytes +
                sizeOfIntArray(hashArraySizeSupplier.getHashArraySize(positionCount)) +
                sizeOfByteArray(positionCount) +
                BlockPositionIndex.getEstimatedRetainedSizeInBytes(blockCount, positionCount);
    }
}
