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

import io.trino.spi.block.ByteArrayBlock;
import io.trino.spi.block.IntArrayBlock;
import io.trino.spi.block.LongArrayBlock;
import io.trino.spi.block.ShortArrayBlock;
import io.trino.spi.block.ValueBlock;

/**
 * Reads the integer keys of the types that {@link LongGroupByHash} supports.
 */
final class IntegerKeys
{
    private static final KeyRange LONGS = new KeyRange(Long.MIN_VALUE, Long.MAX_VALUE);
    private static final KeyRange INTS = new KeyRange(Integer.MIN_VALUE, Integer.MAX_VALUE);
    private static final KeyRange SHORTS = new KeyRange(Short.MIN_VALUE, Short.MAX_VALUE);
    private static final KeyRange BYTES = new KeyRange(Byte.MIN_VALUE, Byte.MAX_VALUE);

    private IntegerKeys() {}

    /**
     * Returns the key at a position that is not null.
     */
    public static long getKey(ValueBlock block, int position)
    {
        return switch (block) {
            case LongArrayBlock longs -> longs.getLong(position);
            case IntArrayBlock ints -> ints.getInt(position);
            case ShortArrayBlock shorts -> shorts.getShort(position);
            case ByteArrayBlock bytes -> bytes.getByte(position);
            default -> throw new IllegalArgumentException("Unexpected block: " + block.getClass().getName());
        };
    }

    /**
     * Returns the range of the keys that a block of this class can hold.
     */
    public static KeyRange possibleKeys(ValueBlock block)
    {
        return switch (block) {
            case LongArrayBlock _ -> LONGS;
            case IntArrayBlock _ -> INTS;
            case ShortArrayBlock _ -> SHORTS;
            case ByteArrayBlock _ -> BYTES;
            default -> throw new IllegalArgumentException("Unexpected block: " + block.getClass().getName());
        };
    }
}
