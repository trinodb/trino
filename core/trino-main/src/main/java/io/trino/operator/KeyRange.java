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

import io.trino.spi.block.Bitmap;
import io.trino.spi.block.Block;
import io.trino.spi.block.ValueBlock;

import static com.google.common.base.Preconditions.checkArgument;
import static com.google.common.base.Preconditions.checkState;
import static java.lang.Math.max;
import static java.lang.Math.min;

/**
 * The integers from {@code first} to {@code last}, both included, or none, for which there is only {@link #empty()}.
 */
record KeyRange(long first, long last)
{
    private static final KeyRange EMPTY = new KeyRange(Long.MAX_VALUE, Long.MIN_VALUE);

    KeyRange
    {
        checkArgument(first <= last || (first == Long.MAX_VALUE && last == Long.MIN_VALUE), "first is larger than last");
    }

    public static KeyRange empty()
    {
        return EMPTY;
    }

    /**
     * The smallest range with all keys at the positions from {@code offset} on.
     */
    public static KeyRange ofKeys(Block block, int offset)
    {
        ValueBlock values = block.getUnderlyingValueBlock();
        Bitmap validity = values.getValidityBitmap().orElse(null);
        long first = EMPTY.first;
        long last = EMPTY.last;
        for (int position = offset; position < block.getPositionCount(); position++) {
            int valuePosition = block.getUnderlyingValuePosition(position);
            if (validity == null || validity.isSet(valuePosition)) {
                long key = IntegerKeys.getKey(values, valuePosition);
                first = min(first, key);
                last = max(last, key);
            }
        }
        return new KeyRange(first, last);
    }

    public boolean isEmpty()
    {
        return first > last;
    }

    public boolean isLargerThan(int size)
    {
        checkArgument(size >= 0, "size is negative");
        // the distance is unsigned, because it can be more than the largest long
        return !isEmpty() && Long.compareUnsigned(last - first, size) >= 0;
    }

    public int size()
    {
        checkState(!isLargerThan(Integer.MAX_VALUE), "range has more keys than the largest int");
        return isEmpty() ? 0 : (int) (last - first + 1);
    }

    public boolean contains(KeyRange other)
    {
        return first <= other.first && other.last <= last;
    }

    public KeyRange union(KeyRange other)
    {
        return new KeyRange(min(first, other.first), max(last, other.last));
    }

    /**
     * Adds unused keys until the range has {@code newSize} keys, so that keys which move a little with every page do not outgrow
     * it each time. Each side gets half of them when the range has outgrown {@code previous} on both sides. Otherwise three
     * quarters go to the side on which it has, or if there is none, to the side on which {@code previous} has more keys to spare.
     * As no side is left without unused keys, keys that move in both directions use up a fixed share of them before they outgrow
     * the range again. A side that reaches the end of {@code possibleKeys} leaves the rest to the other one, and the range gets
     * fewer keys when both do.
     */
    public KeyRange expand(int newSize, KeyRange previous, KeyRange possibleKeys)
    {
        checkState(!isEmpty(), "range is empty");
        checkArgument(newSize >= size(), "newSize is smaller than the range");
        int unusedKeys = newSize - size();
        boolean isOutgrownBelow = first < previous.first;
        boolean isOutgrownAbove = last > previous.last;
        int unusedKeysAbove;
        if (isOutgrownBelow && isOutgrownAbove) {
            unusedKeysAbove = unusedKeys - unusedKeys / 2;
        }
        else if (isOutgrownBelow || (!isOutgrownAbove && hasMoreToSpareBelow(previous))) {
            unusedKeysAbove = unusedKeys / 4;
        }
        else {
            unusedKeysAbove = unusedKeys - unusedKeys / 4;
        }

        long possibleKeysBelow = first - possibleKeys.first;
        long possibleKeysAbove = possibleKeys.last - last;
        long keysBelow = minUnsigned(unusedKeys - minUnsigned(unusedKeysAbove, possibleKeysAbove), possibleKeysBelow);
        long keysAbove = minUnsigned(unusedKeys - keysBelow, possibleKeysAbove);
        return new KeyRange(first - keysBelow, last + keysAbove);
    }

    private boolean hasMoreToSpareBelow(KeyRange previous)
    {
        // the distances are unsigned, because they can be more than the largest long
        return Long.compareUnsigned(first - previous.first, previous.last - last) > 0;
    }

    private static long minUnsigned(long left, long right)
    {
        return Long.compareUnsigned(left, right) < 0 ? left : right;
    }
}
