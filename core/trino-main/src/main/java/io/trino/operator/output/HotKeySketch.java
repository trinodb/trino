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

import com.google.common.annotations.VisibleForTesting;
import com.google.common.collect.ImmutableList;
import io.airlift.slice.Slice;
import io.trino.annotation.NotThreadSafe;
import io.trino.execution.OutputSkewReport.HotKey;
import io.trino.spi.Page;
import jakarta.annotation.Nullable;

import java.util.SplittableRandom;
import java.util.concurrent.ThreadLocalRandom;

import static io.trino.operator.output.PartitioningKeySerde.MAX_KEY_SIZE_IN_BYTES;
import static java.util.Objects.requireNonNull;

/**
 * Finds the keys that hold many of the rows it is given, with the Space-Saving algorithm over a sample of the rows.
 * The error of a key's count is known, so the rows reported for a key are only those it certainly had in the sample.
 */
@NotThreadSafe
final class HotKeySketch
{
    // Mean distance between two sampled rows. The distances are random, since a fixed one would see
    // only a few of the keys of periodic data.
    static final int SAMPLING_INTERVAL = 64;
    private static final int CAPACITY = 32;
    // Keys below this count are known only by their hash, so data without hot keys copies almost no values
    private static final int MIN_COPIED_SAMPLES = 4;

    private final PartitioningKeyOperators operators;
    private final PartitioningKeySerde serde;
    private final SplittableRandom random;

    private final long[] hashes = new long[CAPACITY];
    private final int[] homePartitions = new int[CAPACITY];
    private final long[] counts = new long[CAPACITY];
    private final long[] errors = new long[CAPACITY];
    private final long[] published = new long[CAPACITY];
    // Null until the key is copied, as is its encoded form
    private final Page[] keys = new Page[CAPACITY];
    private final Slice[] encodedKeys = new Slice[CAPACITY];
    private int size;

    private int rowsBeforeNextSample;
    private long unpublishedRows;

    HotKeySketch(PartitioningKeyOperators operators, PartitioningKeySerde serde)
    {
        this(operators, serde, new SplittableRandom(ThreadLocalRandom.current().nextLong()));
    }

    // Lets tests fix the sample
    @VisibleForTesting
    HotKeySketch(PartitioningKeyOperators operators, PartitioningKeySerde serde, SplittableRandom random)
    {
        this.operators = requireNonNull(operators, "operators is null");
        this.serde = requireNonNull(serde, "serde is null");
        this.random = requireNonNull(random, "random is null");
        this.rowsBeforeNextSample = nextDistance() - 1;
    }

    void add(Page arguments, int position, int partition)
    {
        unpublishedRows++;
        if (rowsBeforeNextSample > 0) {
            rowsBeforeNextSample--;
            return;
        }
        addSamples(arguments, position, partition, 1);
        rowsBeforeNextSample = nextDistance() - 1;
    }

    /**
     * @param partitions the partition of each row, starting with the row at {@code positionOffset}
     */
    void addAll(Page arguments, int positionOffset, int length, int[] partitions)
    {
        unpublishedRows += length;
        int index = rowsBeforeNextSample;
        while (index < length) {
            addSamples(arguments, positionOffset + index, partitions[index], 1);
            index += nextDistance();
        }
        rowsBeforeNextSample = index - length;
    }

    /**
     * Adds {@code length} rows with the arguments at {@code position}.
     */
    void addRun(Page arguments, int position, int length, int partition)
    {
        unpublishedRows += length;
        int samples = 0;
        int index = rowsBeforeNextSample;
        while (index < length) {
            samples++;
            index += nextDistance();
        }
        rowsBeforeNextSample = index - length;
        if (samples > 0) {
            addSamples(arguments, position, partition, samples);
        }
    }

    long getUnpublishedRows()
    {
        return unpublishedRows;
    }

    /**
     * Adds the rows seen since the last call to the task's counts.
     */
    void publish(HotKeyTracker tracker)
    {
        if (unpublishedRows == 0) {
            return;
        }
        ImmutableList.Builder<HotKey> hotKeys = ImmutableList.builder();
        for (int slot = 0; slot < size; slot++) {
            long samples = counts[slot] - errors[slot] - published[slot];
            if (keys[slot] != null && samples > 0) {
                hotKeys.add(new HotKey(encodedKeys[slot], homePartitions[slot], samples * SAMPLING_INTERVAL));
                published[slot] += samples;
            }
        }
        tracker.addRows(unpublishedRows, hotKeys.build());
        unpublishedRows = 0;
    }

    private int nextDistance()
    {
        return random.nextInt(1, 2 * SAMPLING_INTERVAL);
    }

    private void addSamples(Page arguments, int position, int partition, int samples)
    {
        long hash = operators.hashCode(arguments, position);
        int slot = findSlot(hash, arguments, position);
        if (slot < 0) {
            slot = takeSlot(hash);
        }
        counts[slot] += samples;

        if (keys[slot] == null && counts[slot] - errors[slot] >= MIN_COPIED_SAMPLES) {
            Slice encodedKey = encodeKey(arguments, position);
            if (encodedKey == null) {
                // Never kept, and not tried again before as many new samples
                errors[slot] = counts[slot];
                return;
            }
            keys[slot] = serde.decode(encodedKey);
            encodedKeys[slot] = encodedKey;
            homePartitions[slot] = partition;
            // The earlier samples may be of other keys with the same hash
            errors[slot] = counts[slot] - samples;
        }
    }

    // Returns null for a key that is too large
    @Nullable
    private Slice encodeKey(Page arguments, int position)
    {
        // Do not copy the values of such a key
        long keyBytes = 0;
        for (int channel = 0; channel < arguments.getChannelCount(); channel++) {
            keyBytes += arguments.getBlock(channel).getEstimatedDataSizeForStats(position);
        }
        if (keyBytes > MAX_KEY_SIZE_IN_BYTES) {
            return null;
        }
        Slice encodedKey = serde.encode(arguments, position);
        return encodedKey.length() > MAX_KEY_SIZE_IN_BYTES ? null : encodedKey;
    }

    private int findSlot(long hash, Page arguments, int position)
    {
        int slotWithoutKey = -1;
        for (int slot = 0; slot < size; slot++) {
            if (hashes[slot] != hash) {
                continue;
            }
            if (keys[slot] == null) {
                slotWithoutKey = slot;
            }
            else if (operators.isIdentical(arguments, position, keys[slot], 0)) {
                return slot;
            }
        }
        return slotWithoutKey;
    }

    // A new key replaces the one with the lowest count, and may have had that many samples before
    private int takeSlot(long hash)
    {
        int slot = size;
        if (size < CAPACITY) {
            size++;
        }
        else {
            slot = 0;
            for (int i = 1; i < CAPACITY; i++) {
                if (counts[i] < counts[slot]) {
                    slot = i;
                }
            }
        }
        hashes[slot] = hash;
        errors[slot] = counts[slot];
        published[slot] = 0;
        keys[slot] = null;
        encodedKeys[slot] = null;
        return slot;
    }
}
