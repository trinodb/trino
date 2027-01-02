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

import com.google.errorprone.annotations.concurrent.GuardedBy;
import io.trino.operator.PageOrdering;
import io.trino.operator.project.SelectedPositions;
import io.trino.spi.Page;
import io.trino.spi.block.Block;

import java.util.Arrays;
import java.util.concurrent.atomic.AtomicLong;

import static com.google.common.base.Preconditions.checkArgument;
import static io.trino.operator.project.SelectedPositions.positionsList;
import static io.trino.operator.project.SelectedPositions.positionsRange;
import static java.lang.Long.compareUnsigned;
import static java.util.Objects.requireNonNull;

/**
 * The best bound on the first sort key that the drivers of one TopN have
 * found. Rows strictly after it cannot be in the result, so a driver can drop
 * them before they reach its heap.
 * <p>
 * A driver whose heap is full lowers the bound to the first key of its last
 * row. This is sound because that heap holds as many rows as the TopN returns,
 * all at or before the bound, and later replaces them only with better rows.
 * <p>
 * The drivers of a TopN with a small limit also share the first keys of rows
 * that enter their heaps. Once they have shared as many rows as the TopN
 * returns, the last of the best of these rows is a bound. Drivers that each
 * see few rows reach it before any one of them fills its heap. A heap gives up
 * a row only when it is full of rows that are not after it, so the heaps
 * always hold enough rows at or before the bound.
 * <p>
 * Keys are compared by their sort key prefixes. Prefixes that differ agree
 * with the comparator, including for nulls, NaN and descending order. A row
 * whose prefix equals that of the last row can still be in the result, since
 * the rest of the key or a later sort key can rank it ahead. When the ordering
 * has nothing else to compare, the two rows tie. A TopN can return any of the
 * rows that tie, so the bound then excludes that prefix too.
 */
final class SharedTopNThreshold
{
    // The initial bound, the largest unsigned prefix. No prefix is after it.
    private static final long UNBOUNDED = -1;

    // The shared keys are merged under the lock, and are not charged to any driver,
    // so a larger limit uses only the bounds of full heaps
    private static final int MAX_SHARED_KEYS = 1_000;

    private final PageOrdering ordering;
    private final int firstSortChannel;
    private final AtomicLong bound = new AtomicLong(UNBOUNDED);

    // The prefixes of the first keys of the best shared rows, in order, with the sign bit flipped
    @GuardedBy("this")
    private final long[] sharedKeys;
    @GuardedBy("this")
    private int sharedKeyCount;

    /**
     * @param count the number of rows the TopN returns
     */
    SharedTopNThreshold(PageOrdering ordering, int firstSortChannel, int count)
    {
        this.ordering = requireNonNull(ordering, "ordering is null");
        checkArgument(ordering.hasSortKeyPrefixes(), "ordering has no sort key prefixes");
        checkArgument(count > 0, "count must be positive");
        this.firstSortChannel = firstSortChannel;
        sharedKeys = new long[count <= MAX_SHARED_KEYS ? count : 0];
    }

    /**
     * Whether a bound is set. Once set, it stays set.
     */
    boolean isBounded()
    {
        return bound.get() != UNBOUNDED;
    }

    /**
     * Select the rows that are not strictly after the bound.
     */
    SelectedPositions select(Block firstKey)
    {
        // Another driver can lower the bound at any time, and both loops must use the same value
        long bound = this.bound.get();
        long[] prefixes = prefixes(firstKey);
        int positionCount = prefixes.length;
        int selectedCount = 0;
        for (int position = 0; position < positionCount; position++) {
            if (compareUnsigned(prefixes[position], bound) <= 0) {
                selectedCount++;
            }
        }
        if (selectedCount == 0 || selectedCount == positionCount) {
            return positionsRange(0, selectedCount);
        }

        int[] selected = new int[selectedCount];
        int index = 0;
        for (int position = 0; index < selectedCount; position++) {
            if (compareUnsigned(prefixes[position], bound) <= 0) {
                selected[index] = position;
                index++;
            }
        }
        return positionsList(selected, 0, selectedCount);
    }

    /**
     * Share the first keys of rows that entered the heap of a driver, each row at most once, and
     * lower the bound when the drivers have shared enough better rows.
     */
    void addKeys(Block firstKeys)
    {
        if (sharedKeys.length == 0) {
            return;
        }
        long[] keys = prefixes(firstKeys);
        // A key that does not lower the bound as the last row never will, since the bound only falls
        long bound = this.bound.get();
        int keyCount = 0;
        for (long prefix : keys) {
            if (compareUnsigned(boundAt(prefix), bound) < 0) {
                keys[keyCount] = prefix ^ Long.MIN_VALUE;
                keyCount++;
            }
        }
        if (keyCount == 0) {
            return;
        }
        Arrays.sort(keys, 0, keyCount);
        synchronized (this) {
            mergeKeys(keys, Math.min(keyCount, sharedKeys.length));
            if (sharedKeyCount == sharedKeys.length) {
                tighten(sharedKeys[sharedKeyCount - 1] ^ Long.MIN_VALUE);
            }
        }
    }

    /**
     * Merge sorted keys into the shared keys, and keep the first ones that fit. Merging from the
     * last key to the first moves each shared key at most once, straight to its final place.
     */
    @GuardedBy("this")
    private void mergeKeys(long[] keys, int keyCount)
    {
        int shared = sharedKeyCount;
        int remaining = keyCount;
        // Drop the last keys of both that do not fit
        while (shared + remaining > sharedKeys.length) {
            if (shared > 0 && sharedKeys[shared - 1] >= keys[remaining - 1]) {
                shared--;
            }
            else {
                remaining--;
            }
        }
        sharedKeyCount = shared + remaining;
        while (remaining > 0) {
            long key = keys[remaining - 1];
            int index = Arrays.binarySearch(sharedKeys, 0, shared, key);
            if (index < 0) {
                index = -index - 1;
            }
            System.arraycopy(sharedKeys, index, sharedKeys, index + remaining, shared - index);
            shared = index;
            remaining--;
            sharedKeys[shared + remaining] = key;
        }
    }

    /**
     * Lower the bound to the first key of the last row of a full heap, unless
     * the bound is already at or before it.
     */
    void tighten(Block lastRowFirstKey)
    {
        checkArgument(lastRowFirstKey.getPositionCount() == 1, "Expected one position");
        tighten(prefixes(lastRowFirstKey)[0]);
    }

    private void tighten(long lastRowPrefix)
    {
        long next = boundAt(lastRowPrefix);
        long current = bound.get();
        while (compareUnsigned(next, current) < 0 && !bound.compareAndSet(current, next)) {
            current = bound.get();
        }
    }

    private long boundAt(long lastRowPrefix)
    {
        return ordering.firstSortKeyPrefixDecidesTies(lastRowPrefix) ? lastRowPrefix - 1 : lastRowPrefix;
    }

    private long[] prefixes(Block firstKey)
    {
        // The prefixes of the first key read no other channel
        Block[] blocks = new Block[firstSortChannel + 1];
        blocks[firstSortChannel] = firstKey;
        long[] prefixes = new long[firstKey.getPositionCount()];
        ordering.fillFirstSortKeyPrefixes(new Page(prefixes.length, blocks), prefixes);
        return prefixes;
    }
}
