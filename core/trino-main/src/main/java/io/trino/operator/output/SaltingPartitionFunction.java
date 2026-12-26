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
package io.trino.operator.output;

import com.google.common.primitives.Ints;
import io.trino.annotation.NotThreadSafe;
import io.trino.execution.SaltedKeys;
import io.trino.execution.SaltedKeys.SaltedKey;
import io.trino.operator.PartitionFunction;
import io.trino.spi.Page;
import io.trino.spi.block.BlockEncodingSerde;
import io.trino.spi.type.Type;
import io.trino.type.BlockTypeOperators;
import jakarta.annotation.Nullable;

import java.util.List;
import java.util.concurrent.ThreadLocalRandom;

import static com.google.common.base.Preconditions.checkElementIndex;
import static java.util.Objects.requireNonNull;

/**
 * Samples the rows for hot keys, and spreads the rows of the salted keys over their target partitions. Every other row
 * goes where the wrapped function sends it, and so does any row that is not certain to have a salted key.
 */
@NotThreadSafe
public final class SaltingPartitionFunction
        implements PartitionFunction
{
    private static final int ROWS_PER_PUBLICATION = 8192;

    private final PartitionFunction partitionFunction;
    private final PartitioningKeyOperators operators;
    private final PartitioningKeySerde serde;
    private final HotKeyTracker tracker;
    private final HotKeySketch sketch;

    // The router for these keys, or null when no key is salted
    @Nullable
    private SaltedKeys routedKeys;
    @Nullable
    private SaltedKeyRouter router;

    private SaltingPartitionFunction(PartitionFunction partitionFunction, PartitioningKeyOperators operators, PartitioningKeySerde serde, HotKeyTracker tracker)
    {
        this.partitionFunction = requireNonNull(partitionFunction, "partitionFunction is null");
        this.operators = requireNonNull(operators, "operators is null");
        this.serde = requireNonNull(serde, "serde is null");
        this.tracker = requireNonNull(tracker, "tracker is null");
        this.sketch = new HotKeySketch(operators, serde);
    }

    @Override
    public int partitionCount()
    {
        return partitionFunction.partitionCount();
    }

    @Override
    public int getPartition(Page page, int position)
    {
        int partition = partitionFunction.getPartition(page, position);
        sketch.add(page, position, partition);
        publishIfDue();
        SaltedKeyRouter router = currentRouter();
        if (router != null && router.isHome(partition)) {
            return router.route(page, position, partition);
        }
        return partition;
    }

    @Override
    public void getPartitions(Page page, int positionOffset, int length, int[] partitions)
    {
        partitionFunction.getPartitions(page, positionOffset, length, partitions);
        sketch.addAll(page, positionOffset, length, partitions);
        publishIfDue();
        SaltedKeyRouter router = currentRouter();
        if (router == null) {
            return;
        }
        for (int i = 0; i < length; i++) {
            if (router.isHome(partitions[i])) {
                partitions[i] = router.route(page, positionOffset + i, partitions[i]);
            }
        }
    }

    @Override
    public int getRunPartition(Page page, int position, int length)
    {
        int partition = partitionFunction.getRunPartition(page, position, length);
        sketch.addRun(page, position, length, partition);
        publishIfDue();
        SaltedKeyRouter router = currentRouter();
        if (router != null && router.isHome(partition)) {
            return router.route(page, position, partition);
        }
        return partition;
    }

    /**
     * Publishes the remaining rows before the function is left unused.
     */
    void flush()
    {
        sketch.publish(tracker);
    }

    private void publishIfDue()
    {
        if (sketch.getUnpublishedRows() >= ROWS_PER_PUBLICATION) {
            sketch.publish(tracker);
        }
    }

    @Nullable
    private SaltedKeyRouter currentRouter()
    {
        SaltedKeys saltedKeys = tracker.getSaltedKeys();
        if (saltedKeys != routedKeys) {
            router = saltedKeys.keys().isEmpty() ? null : new SaltedKeyRouter(saltedKeys.keys());
            routedKeys = saltedKeys;
        }
        return router;
    }

    private final class SaltedKeyRouter
    {
        private final boolean[] homes = new boolean[partitionFunction.partitionCount()];
        // Has the bit of the low six bits of each key's hash
        private final long hashMask;
        private final long[] hashes;
        private final int[] homePartitions;
        private final Page[] keys;
        private final int[][] targets;
        private final int[] nextTargets;

        private SaltedKeyRouter(List<SaltedKey> saltedKeys)
        {
            int keyCount = saltedKeys.size();
            hashes = new long[keyCount];
            homePartitions = new int[keyCount];
            keys = new Page[keyCount];
            targets = new int[keyCount][];
            nextTargets = new int[keyCount];
            long hashMask = 0;
            for (int i = 0; i < keyCount; i++) {
                SaltedKey saltedKey = saltedKeys.get(i);
                keys[i] = serde.decode(saltedKey.key());
                hashes[i] = operators.hashCode(keys[i], 0);
                hashMask |= 1L << hashes[i];
                homePartitions[i] = saltedKey.homePartition();
                homes[homePartitions[i]] = true;
                targets[i] = Ints.toArray(saltedKey.targetPartitions());
                for (int target : targets[i]) {
                    checkElementIndex(target, homes.length, "target partition");
                }
                // A random start keeps the functions of all tasks from filling the same target first
                nextTargets[i] = ThreadLocalRandom.current().nextInt(targets[i].length);
            }
            this.hashMask = hashMask;
        }

        public boolean isHome(int partition)
        {
            return homes[partition];
        }

        public int route(Page page, int position, int partition)
        {
            long hash = operators.hashCode(page, position);
            if ((hashMask & (1L << hash)) == 0) {
                return partition;
            }
            for (int i = 0; i < hashes.length; i++) {
                if (hashes[i] == hash && homePartitions[i] == partition && operators.isIdentical(page, position, keys[i], 0)) {
                    int[] keyTargets = targets[i];
                    int next = nextTargets[i];
                    nextTargets[i] = next + 1 == keyTargets.length ? 0 : next + 1;
                    return keyTargets[next];
                }
            }
            return partition;
        }
    }

    /**
     * Creates the functions of one task output, which share what they find through the task's tracker.
     */
    public static final class Factory
    {
        private final PartitioningKeyOperators operators;
        private final PartitioningKeySerde serde;
        private final HotKeyTracker tracker;

        /**
         * @param types the types of the partitioning arguments
         */
        public Factory(List<Type> types, BlockTypeOperators blockTypeOperators, BlockEncodingSerde blockEncodingSerde, HotKeyTracker tracker)
        {
            this.operators = new PartitioningKeyOperators(types, blockTypeOperators);
            this.serde = new PartitioningKeySerde(types, blockEncodingSerde);
            this.tracker = requireNonNull(tracker, "tracker is null");
        }

        public SaltingPartitionFunction create(PartitionFunction partitionFunction)
        {
            tracker.setPartitionCount(partitionFunction.partitionCount());
            return new SaltingPartitionFunction(partitionFunction, operators, serde, tracker);
        }
    }
}
