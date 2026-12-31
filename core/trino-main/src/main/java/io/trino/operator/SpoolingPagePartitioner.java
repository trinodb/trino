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
package io.trino.operator;

import com.google.common.collect.ImmutableList;
import io.trino.spi.Page;

import java.util.ArrayList;
import java.util.List;
import java.util.function.BiFunction;
import java.util.function.Function;

import static com.google.common.base.Preconditions.checkArgument;
import static java.lang.Math.clamp;
import static java.lang.Math.max;

public final class SpoolingPagePartitioner
{
    static final double LOWER_BOUND = 0.05; // 5% of the target size
    static final double UPPER_BOUND = 0.1; // 10% of the target size

    private SpoolingPagePartitioner() {}

    public static List<List<Page>> partition(List<Page> pages, long targetSize)
    {
        return partition(pages, targetSize, Function.identity(), (_, region) -> region);
    }

    static <T> List<List<T>> partition(List<T> entries, long targetSize, Function<T, Page> pageExtractor, BiFunction<T, Page, T> regionMapper)
    {
        checkArgument(targetSize > 0, "targetSize must be greater than zero: %s", targetSize);

        if (entries.isEmpty()) {
            return ImmutableList.of();
        }

        long totalSize = 0;
        for (T entry : entries) {
            totalSize += pageExtractor.apply(entry).getSizeInBytes();
            if (totalSize > targetSize) {
                break;
            }
        }
        if (totalSize <= targetSize) {
            return ImmutableList.of(ImmutableList.copyOf(entries));
        }

        double lowerThreshold = targetSize * (1 - LOWER_BOUND);
        double upperThreshold = targetSize * (1 + UPPER_BOUND);
        List<T> currentPartition = new ArrayList<>();
        long currentPartitionSize = 0;
        ImmutableList.Builder<List<T>> partitions = ImmutableList.builder();

        for (T entry : entries) {
            Page page = pageExtractor.apply(entry);
            int totalPositions = page.getPositionCount();
            int offset = 0;
            long remainingPageSize = page.getSizeInBytes();

            while (true) {
                long remainingSize = targetSize - currentPartitionSize;
                int remainingPositions = totalPositions - offset;
                int positions;
                if (remainingPageSize < remainingSize) {
                    positions = remainingPositions;
                }
                else {
                    positions = positionsWithBytes(remainingPositions, remainingPageSize, remainingSize);
                }

                Page slice = page.getRegion(offset, positions);
                long sliceSize = slice.getSizeInBytes();
                if (positions == remainingPositions) {
                    remainingPageSize = sliceSize;
                }

                // Average row size can underestimate skewed or dictionary-encoded slices; scale down to stay within UPPER_BOUND
                while (positions > 1 && currentPartitionSize + sliceSize > upperThreshold) {
                    positions = clamp((long) ((double) positions * remainingSize / sliceSize), 1, positions - 1);
                    slice = page.getRegion(offset, positions);
                    sliceSize = slice.getSizeInBytes();
                }

                if (!currentPartition.isEmpty() && currentPartitionSize + sliceSize > upperThreshold) {
                    partitions.add(ImmutableList.copyOf(currentPartition));
                    currentPartition.clear();
                    currentPartitionSize = 0;
                }

                currentPartition.add(slice == page ? entry : regionMapper.apply(entry, slice));
                currentPartitionSize += sliceSize;
                if (currentPartitionSize >= lowerThreshold) {
                    partitions.add(ImmutableList.copyOf(currentPartition));
                    currentPartition.clear();
                    currentPartitionSize = 0;
                }

                offset += positions;
                if (offset >= totalPositions) {
                    break;
                }
                remainingPageSize = max(remainingPageSize - sliceSize, 0);
            }
        }

        // If there are any remaining pages in the current partition, add them as a final partition
        if (!currentPartition.isEmpty()) {
            partitions.add(ImmutableList.copyOf(currentPartition));
        }

        return partitions.build();
    }

    private static int positionsWithBytes(int positionCount, long sizeInBytes, long targetBytes)
    {
        long averageSizePerPosition = clamp(sizeInBytes / (long) positionCount, 1, Integer.MAX_VALUE);
        long positions = targetBytes / averageSizePerPosition;
        return clamp(positions, 1, positionCount);
    }
}
