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

import io.trino.spi.block.Block;
import io.trino.spi.block.Int128ArrayBlock;
import io.trino.spi.block.IntArrayBlock;
import io.trino.spi.block.LongArrayBlock;
import io.trino.spi.type.BigintType;
import io.trino.spi.type.DateType;
import io.trino.spi.type.DecimalType;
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

import static java.lang.Math.toIntExact;

/// The array layout of the values of a type, which is the layout of its value block.
enum TileStorage
{
    INT,
    LONG,
    /// Two elements for each value. Only results can have this storage, because no kernel reads it.
    INT128;

    public static Optional<TileStorage> storageOf(Type type)
    {
        return switch (type) {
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
            case INT, LONG -> 1;
            case INT128 -> 2;
        };
    }

    public Object allocate(int rows)
    {
        return switch (this) {
            case INT -> new int[rows];
            case LONG, INT128 -> new long[rows * elementsPerValue()];
        };
    }

    public Object allocateFilled(int rows, long value)
    {
        return switch (this) {
            case INT -> {
                int[] values = new int[rows];
                Arrays.fill(values, toIntExact(value));
                yield values;
            }
            case LONG -> {
                long[] values = new long[rows];
                Arrays.fill(values, value);
                yield values;
            }
            case INT128 -> throw new UnsupportedOperationException();
        };
    }

    public Block createBlock(int positionCount, Optional<long[]> validity, Object values)
    {
        return switch (this) {
            case INT -> new IntArrayBlock(positionCount, validity, (int[]) values);
            case LONG -> new LongArrayBlock(positionCount, validity, (long[]) values);
            case INT128 -> new Int128ArrayBlock(positionCount, validity, (long[]) values);
        };
    }
}
