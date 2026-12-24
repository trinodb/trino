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
package io.trino.execution.v2.join;

import io.trino.spi.Page;
import io.trino.spi.block.Block;

import static com.google.common.base.Preconditions.checkArgument;
import static io.airlift.slice.SizeOf.instanceSize;
import static io.airlift.slice.SizeOf.sizeOfIntArray;
import static io.airlift.slice.SizeOf.sizeOfLongArray;
import static io.airlift.slice.SizeOf.sizeOfObjectArray;

/**
 * Per-prober scratch of an unchained join table probe: one mini-batch of {@value #BATCH_SIZE} rows
 * of hashes, positions and lookup stages, so probing allocates nothing and probers share nothing.
 * A partitioned prober passes one scratch to every partition it probes (~48 KiB).
 */
public final class ProbeScratch
{
    public static final int BATCH_SIZE = 1024;
    private static final int INSTANCE_SIZE = instanceSize(ProbeScratch.class);

    // a single table's prober hashes a mini-batch here: hashes of non-null positions, BIGINT keys, and positions
    final long[] hashes = new long[BATCH_SIZE];
    final long[] keys = new long[BATCH_SIZE];
    final int[] positions = new int[BATCH_SIZE];
    final Block[] keyBlocks;

    // stages of a hashed lookup: directory entries, first keys/pointers of surviving slots, surviving batch indexes, slot starts
    final long[] words = new long[BATCH_SIZE];
    final long[] firstKeys = new long[BATCH_SIZE];
    final int[] firstPointers = new int[BATCH_SIZE];
    final int[] candidates = new int[BATCH_SIZE];
    final int[] rows = new int[BATCH_SIZE];

    public ProbeScratch(int keyCount)
    {
        checkArgument(keyCount > 0, "keyCount must be positive");
        this.keyBlocks = new Block[keyCount];
    }

    public long retainedSizeInBytes()
    {
        return retainedSizeInBytes(keyBlocks.length);
    }

    public static long retainedSizeInBytes(int keyCount)
    {
        checkArgument(keyCount > 0, "keyCount must be positive");
        return INSTANCE_SIZE +
                4L * sizeOfLongArray(BATCH_SIZE) +
                4L * sizeOfIntArray(BATCH_SIZE) +
                sizeOfObjectArray(keyCount);
    }

    /**
     * Exact bytes required for probing a batch of up to {@code maxPositions} positions.
     * Probing processes input in fixed {@value #BATCH_SIZE}-row mini-batches, so the scratch never
     * grows beyond its initial size.
     */
    public static long requiredBytes(int keyCount, int maxPositions)
    {
        checkArgument(maxPositions >= 0, "maxPositions is negative");
        return retainedSizeInBytes(keyCount);
    }

    public Block[] keyBlocks(Page probeKeys)
    {
        for (int i = 0; i < keyBlocks.length; i++) {
            keyBlocks[i] = probeKeys.getBlock(i);
        }
        return keyBlocks;
    }

    public Block[] keyBlocks(Page probePage, int[] probeKeyChannels)
    {
        checkArgument(probeKeyChannels.length == keyBlocks.length, "expected %s probe key channels, got %s", keyBlocks.length, probeKeyChannels.length);
        for (int i = 0; i < keyBlocks.length; i++) {
            keyBlocks[i] = probePage.getBlock(probeKeyChannels[i]);
        }
        return keyBlocks;
    }
}
