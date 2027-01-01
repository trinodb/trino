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
package io.trino.sql.planner.v2.analysis;

import io.trino.spi.type.ArrayType;
import io.trino.spi.type.BigintType;
import io.trino.spi.type.BooleanType;
import io.trino.spi.type.CharType;
import io.trino.spi.type.DateType;
import io.trino.spi.type.DecimalType;
import io.trino.spi.type.Int128;
import io.trino.spi.type.IntegerType;
import io.trino.spi.type.LongTimestamp;
import io.trino.spi.type.LongTimestampWithTimeZone;
import io.trino.spi.type.RowType;
import io.trino.spi.type.SmallintType;
import io.trino.spi.type.TimeType;
import io.trino.spi.type.TimeWithTimeZoneType;
import io.trino.spi.type.TimestampType;
import io.trino.spi.type.TimestampWithTimeZoneType;
import io.trino.spi.type.TinyintType;
import io.trino.spi.type.Type;
import io.trino.spi.type.UuidType;
import io.trino.spi.type.VarbinaryType;
import io.trino.spi.type.VarcharType;
import io.trino.sql.ir.Constant;
import io.trino.type.IntervalDayTimeType;
import io.trino.type.IntervalYearMonthType;

import java.util.Optional;

import static io.airlift.slice.Slices.EMPTY_SLICE;
import static io.airlift.slice.Slices.allocate;
import static io.trino.spi.type.DateTimeEncoding.packDateTimeWithZone;
import static io.trino.spi.type.TimeZoneKey.UTC_KEY;
import static io.trino.spi.type.UuidType.UUID;

/**
 * Knows which values a query can tell apart although they are equal, like {@code 0.0} and {@code -0.0}, or a point
 * in time in two time zones.
 */
public final class ValueIdentity
{
    private ValueIdentity() {}

    /**
     * Returns whether no expression can tell two equal values of a type apart.
     */
    public static boolean areEqualValuesIdentical(Type type)
    {
        return switch (type) {
            case BooleanType _, TinyintType _, SmallintType _, IntegerType _, BigintType _, DecimalType _,
                 CharType _, VarcharType _, VarbinaryType _, UuidType _, DateType _, TimeType _, TimestampType _,
                 IntervalDayTimeType _, IntervalYearMonthType _ -> true;
            case ArrayType array -> areEqualValuesIdentical(array.getElementType());
            case RowType row -> row.getFieldTypes().stream().allMatch(ValueIdentity::areEqualValuesIdentical);
            // This includes the types of plugins, which nothing is known about
            default -> false;
        };
    }

    /**
     * Returns whether every value of a type is equal to itself, unless it is null or contains a null. Not a number is
     * not. The answer is also no for a type that nothing is known about.
     */
    public static boolean areValuesEqualToThemselves(Type type)
    {
        return areEqualValuesIdentical(type) || type instanceof TimestampWithTimeZoneType || type instanceof TimeWithTimeZoneType;
    }

    /**
     * Returns some value of a type, or empty if none is known.
     */
    public static Optional<Constant> anyValue(Type type)
    {
        return Optional.ofNullable(switch (type) {
            case BooleanType _ -> false;
            case TinyintType _, SmallintType _, IntegerType _, BigintType _, DateType _, TimeType _, IntervalYearMonthType _ -> 0L;
            case DecimalType decimal -> decimal.isShort() ? (Object) 0L : Int128.ZERO;
            case IntervalDayTimeType interval -> interval.getJavaType() == long.class ? 0L : null;
            case TimestampType timestamp -> timestamp.isShort() ? (Object) 0L : new LongTimestamp(0, 0);
            case TimestampWithTimeZoneType timestamp -> timestamp.isShort() ? (Object) packDateTimeWithZone(0, UTC_KEY) : LongTimestampWithTimeZone.fromEpochMillisAndFraction(0, 0, UTC_KEY);
            case CharType _, VarcharType _, VarbinaryType _ -> EMPTY_SLICE;
            case UuidType _ -> allocate(UUID.getFixedSize());
            default -> null;
        }).map(value -> new Constant(type, value));
    }
}
