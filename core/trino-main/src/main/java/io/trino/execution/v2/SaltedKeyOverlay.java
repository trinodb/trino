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
package io.trino.execution.v2;

import com.google.common.collect.ImmutableList;
import io.trino.execution.v2.join.JoinKeyHasher;
import io.trino.execution.v2.join.JoinRowFormat;
import io.trino.execution.v2.join.ProbeScratch;
import io.trino.execution.v2.join.UnchainedJoinTable;
import io.trino.spi.block.Block;

import java.util.Arrays;
import java.util.List;

import static io.airlift.slice.SizeOf.instanceSize;
import static io.airlift.slice.SizeOf.sizeOfIntArray;
import static io.airlift.slice.SizeOf.sizeOfLongArray;
import static io.trino.execution.v2.HashJoin.ROW_BITS;
import static io.trino.execution.v2.join.ProbeScratch.BATCH_SIZE;
import static io.trino.execution.v2.join.UnchainedJoinTable.NO_ROW;
import static java.lang.Math.min;
import static java.util.Objects.requireNonNull;

/// The build rows of the hot keys other tasks gave to this one, one table for each key. They stay
/// apart from the join's own build, because a probe row must meet either one or the other.
/// Adding a key makes a new overlay that shares the tables of the old one.
final class SaltedKeyOverlay
{
    private final JoinKeyHasher hasher;
    private final List<SaltedKey> keys;
    // One bit for each value of the low six bits of a key's hash
    private final long hashMask;

    private record SaltedKey(long hash, UnchainedJoinTable table) {}

    SaltedKeyOverlay(JoinKeyHasher hasher)
    {
        this(hasher, ImmutableList.of());
    }

    private SaltedKeyOverlay(JoinKeyHasher hasher, List<SaltedKey> keys)
    {
        this.hasher = requireNonNull(hasher, "hasher is null");
        this.keys = ImmutableList.copyOf(keys);
        long mask = 0;
        for (SaltedKey key : keys) {
            mask |= 1L << key.hash();
        }
        hashMask = mask;
    }

    SaltedKeyOverlay with(long hash, UnchainedJoinTable table)
    {
        return new SaltedKeyOverlay(hasher, ImmutableList.<SaltedKey>builder().addAll(keys).add(new SaltedKey(hash, table)).build());
    }

    int keyCount()
    {
        return keys.size();
    }

    UnchainedJoinTable table(int key)
    {
        return keys.get(key).table();
    }

    /// Whether a row of the overlay equals the non-null key as the join compares keys. This can
    /// be so for keys with different encodings, such as 0.0 and -0.0.
    boolean contains(Block[] keyBlocks, int position)
    {
        Block[] key = new Block[keyBlocks.length];
        for (int channel = 0; channel < key.length; channel++) {
            key[channel] = keyBlocks[channel].getSingleValueBlock(position);
        }
        long[] matches = new long[1];
        match(key, 1, matches, new MatchScratch());
        return matches[0] != NO_ROW;
    }

    static int key(long match)
    {
        return (int) (match >>> ROW_BITS);
    }

    /// Writes a match for each position whose key is in the overlay, and NO_ROW for the others.
    /// See {@link #key}.
    void match(Block[] keyBlocks, int positionCount, long[] matches, MatchScratch scratch)
    {
        Arrays.fill(matches, 0, positionCount, NO_ROW);
        boolean mayHaveNull = JoinRowFormat.mayHaveNull(keyBlocks);
        long[] hashes = scratch.hashes;
        int[] positions = scratch.positions;
        for (int base = 0; base < positionCount; base += BATCH_SIZE) {
            int tileCount = min(BATCH_SIZE, positionCount - base);
            hasher.hashKeys(keyBlocks, base, tileCount, hashes);
            int candidates = 0;
            for (int i = 0; i < tileCount; i++) {
                if (((hashMask >>> hashes[i]) & 1) != 0 && !(mayHaveNull && JoinRowFormat.anyNull(keyBlocks, base + i))) {
                    hashes[candidates] = hashes[i];
                    positions[candidates] = base + i;
                    candidates++;
                }
            }
            for (int key = 0; key < keys.size() && candidates > 0; key++) {
                SaltedKey salted = keys.get(key);
                int keyCandidates = 0;
                for (int i = 0; i < candidates; i++) {
                    if (hashes[i] == salted.hash()) {
                        scratch.keyHashes[keyCandidates] = hashes[i];
                        scratch.keyPositions[keyCandidates] = positions[i];
                        keyCandidates++;
                    }
                }
                salted.table().probeBatch(keyBlocks, scratch.keyPositions, scratch.keyHashes, null, 0, keyCandidates, (long) key << ROW_BITS, matches, scratch.probe);
            }
        }
    }

    static final class MatchScratch
    {
        private static final int INSTANCE_SIZE = instanceSize(MatchScratch.class);

        private final long[] hashes = new long[BATCH_SIZE];
        private final int[] positions = new int[BATCH_SIZE];
        private final long[] keyHashes = new long[BATCH_SIZE];
        private final int[] keyPositions = new int[BATCH_SIZE];
        private final ProbeScratch probe = new ProbeScratch();

        static long retainedSizeInBytes()
        {
            return INSTANCE_SIZE + 2 * sizeOfLongArray(BATCH_SIZE) + 2 * sizeOfIntArray(BATCH_SIZE) + ProbeScratch.retainedSizeInBytes();
        }
    }
}
