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
package io.trino.sql.gen.tile;

import io.trino.spi.block.BitArrayBlock;
import io.trino.spi.block.Block;
import io.trino.spi.block.Int128ArrayBlock;
import io.trino.spi.block.IntArrayBlock;
import io.trino.spi.block.LongArrayBlock;
import io.trino.spi.type.BigintType;
import io.trino.spi.type.BooleanType;
import io.trino.spi.type.DateType;
import io.trino.spi.type.DecimalType;
import io.trino.spi.type.Int128;
import io.trino.spi.type.IntegerType;
import io.trino.spi.type.RealType;
import io.trino.spi.type.TimeType;
import io.trino.spi.type.TimeWithTimeZoneType;
import io.trino.spi.type.TimestampType;
import io.trino.spi.type.TimestampWithTimeZoneType;
import io.trino.spi.type.Type;
import io.trino.type.IntervalDayTimeType;
import io.trino.type.IntervalYearMonthType;

import java.util.Arrays;
import java.util.Optional;

import static io.trino.spi.block.Bitmap.wordsForBits;
import static java.lang.Math.toIntExact;

/// The array layout of the values of a type in a tile, which is the layout of its value block for every type but boolean.
enum TileStorage
{
    INT,
    LONG,
    /// Two elements for each value, the high and low half in that order.
    INT128,
    /// An int for each value, which is -1 for true, and 0 for false and null, so a condition is a mask that needs no null check.
    /// These registers start at the first element. Blocks have a bit for each value, so booleans are converted when they are
    /// loaded, and when a program returns them.
    BOOLEAN;

    public static Optional<TileStorage> storageOf(Type type)
    {
        return switch (type) {
            case BooleanType _ -> Optional.of(BOOLEAN);
            case IntegerType _, RealType _, DateType _, IntervalYearMonthType _ -> Optional.of(INT);
            case BigintType _, TimeType _ -> Optional.of(LONG);
            case TimestampType timestampType when timestampType.isShort() -> Optional.of(LONG);
            case TimestampWithTimeZoneType timestampType when timestampType.isShort() -> Optional.of(LONG);
            case TimeWithTimeZoneType timeType when timeType.isShort() -> Optional.of(LONG);
            case IntervalDayTimeType intervalType when intervalType.isShort() -> Optional.of(LONG);
            case DecimalType decimalType -> Optional.of(decimalType.isShort() ? LONG : INT128);
            default -> Optional.empty();
        };
    }

    public int elementsPerValue()
    {
        return switch (this) {
            case INT, LONG, BOOLEAN -> 1;
            case INT128 -> 2;
        };
    }

    public Object allocate(int rows)
    {
        return switch (this) {
            case INT, BOOLEAN -> new int[rows];
            case LONG, INT128 -> new long[rows * elementsPerValue()];
        };
    }

    /// @param value an [Int128] for [#INT128], and a `Long` for the others
    public Object allocateFilled(int rows, Object value)
    {
        return switch (this) {
            case INT, BOOLEAN -> {
                int[] values = new int[rows];
                Arrays.fill(values, toIntExact((long) value));
                yield values;
            }
            case LONG -> {
                long[] values = new long[rows];
                Arrays.fill(values, (long) value);
                yield values;
            }
            case INT128 -> {
                Int128 int128 = (Int128) value;
                long[] values = new long[rows * elementsPerValue()];
                for (int row = 0; row < rows; row++) {
                    values[2 * row] = int128.getHigh();
                    values[2 * row + 1] = int128.getLow();
                }
                yield values;
            }
        };
    }

    /// Allocates the values of a result block.
    public Object allocateBlockValues(int positionCount)
    {
        return switch (this) {
            case INT, LONG, INT128 -> allocate(positionCount);
            case BOOLEAN -> new long[wordsForBits(positionCount)];
        };
    }

    public Block createBlock(int positionCount, Optional<long[]> validity, Object values)
    {
        return switch (this) {
            case INT -> new IntArrayBlock(positionCount, validity, (int[]) values);
            case LONG -> new LongArrayBlock(positionCount, validity, (long[]) values);
            case INT128 -> new Int128ArrayBlock(positionCount, validity, (long[]) values);
            case BOOLEAN -> new BitArrayBlock(positionCount, validity, (long[]) values);
        };
    }
}
