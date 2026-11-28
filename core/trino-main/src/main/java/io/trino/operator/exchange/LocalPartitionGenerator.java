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
package io.trino.operator.exchange;

import io.airlift.slice.XxHash64;
import io.trino.operator.HashGenerator;
import io.trino.operator.PartitionFunction;
import io.trino.spi.Page;

import static com.google.common.base.Preconditions.checkArgument;

public class LocalPartitionGenerator
        implements PartitionFunction
{
    private final HashGenerator hashGenerator;
    private final int partitionCount;
    private final int hashMask;

    public LocalPartitionGenerator(HashGenerator hashGenerator, int partitionCount)
    {
        this.hashGenerator = hashGenerator;
        checkArgument(Integer.bitCount(partitionCount) == 1, "partitionCount must be a power of 2");
        this.partitionCount = partitionCount;
        hashMask = partitionCount - 1;
    }

    @Override
    public int partitionCount()
    {
        return partitionCount;
    }

    @Override
    public int getPartition(Page page, int position)
    {
        long rawHash = getRawHash(page, position);
        return processRawHash(rawHash) & hashMask;
    }

    @Override
    public void getPartitions(Page page, int positionOffset, int length, int[] partitions)
    {
        checkArgument(positionOffset >= 0, "Invalid positionOffset: %s", positionOffset);
        checkArgument(length >= 0, "Invalid length: %s", length);
        checkArgument(positionOffset + length <= page.getPositionCount(), "End position exceeds page position count: %s > %s", positionOffset + length, page.getPositionCount());
        checkArgument(length <= partitions.length, "Length exceeds partitions length: %s > %s", length, partitions.length);

        long[] rawHashes = new long[length];
        hashGenerator.hash(page, positionOffset, length, rawHashes);
        for (int i = 0; i < length; i++) {
            partitions[i] = processRawHash(rawHashes[i]) & hashMask;
        }
    }

    public long getRawHash(Page page, int position)
    {
        return hashGenerator.hashPosition(position, page);
    }

    /**
     * Computes the raw hashes of the first {@code length} positions of the page,
     * equal to {@link #getRawHash} of each position.
     */
    public void getRawHashes(Page page, int length, long[] rawHashes)
    {
        hashGenerator.hash(page, 0, length, rawHashes);
    }

    public int getPartition(long rawHash)
    {
        return processRawHash(rawHash) & hashMask;
    }

    private static int processRawHash(long rawHash)
    {
        // mix the bits so we don't use the same hash used to distribute between stages
        return (int) XxHash64.hash(Long.reverse(rawHash));
    }
}
