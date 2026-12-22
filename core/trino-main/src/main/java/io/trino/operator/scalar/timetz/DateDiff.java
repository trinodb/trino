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
package io.trino.operator.scalar.timetz;

import io.airlift.slice.Slice;
import io.trino.operator.scalar.TimeField;
import io.trino.spi.function.ConstantArgument;
import io.trino.spi.function.Description;
import io.trino.spi.function.LiteralParameters;
import io.trino.spi.function.PartialEvaluation;
import io.trino.spi.function.ScalarFunction;
import io.trino.spi.function.SqlType;
import io.trino.spi.type.LongTimeWithTimeZone;
import io.trino.spi.type.StandardTypes;

import static io.trino.operator.scalar.timetz.TimeWithTimeZoneOperators.normalize;
import static io.trino.spi.type.Timestamps.NANOSECONDS_PER_MILLISECOND;
import static io.trino.spi.type.Timestamps.NANOSECONDS_PER_MINUTE;
import static io.trino.spi.type.Timestamps.NANOSECONDS_PER_SECOND;
import static io.trino.spi.type.Timestamps.PICOSECONDS_PER_HOUR;
import static io.trino.spi.type.Timestamps.PICOSECONDS_PER_MILLISECOND;
import static io.trino.spi.type.Timestamps.PICOSECONDS_PER_MINUTE;
import static io.trino.spi.type.Timestamps.PICOSECONDS_PER_SECOND;
import static io.trino.type.DateTimes.NANOSECONDS_PER_HOUR;

@Description("Difference of the given times in the given unit")
@ScalarFunction("date_diff")
public final class DateDiff
{
    private DateDiff() {}

    @LiteralParameters("p")
    @SqlType(StandardTypes.BIGINT)
    public static long diff(
            @SqlType(StandardTypes.VARCHAR) Slice unit,
            @SqlType("time(p) with time zone") long left,
            @SqlType("time(p) with time zone") long right)
    {
        return diff(TimeField.match(unit), left, right);
    }

    @LiteralParameters("p")
    @SqlType(StandardTypes.BIGINT)
    public static long diff(
            @SqlType(StandardTypes.VARCHAR) Slice unit,
            @SqlType("time(p) with time zone") LongTimeWithTimeZone left,
            @SqlType("time(p) with time zone") LongTimeWithTimeZone right)
    {
        return diff(TimeField.match(unit), left, right);
    }

    private static long diff(TimeField field, long left, long right)
    {
        long nanos = normalize(right) - normalize(left);
        return switch (field) {
            case MILLISECOND -> nanos / NANOSECONDS_PER_MILLISECOND;
            case SECOND -> nanos / NANOSECONDS_PER_SECOND;
            case MINUTE -> nanos / NANOSECONDS_PER_MINUTE;
            case HOUR -> nanos / NANOSECONDS_PER_HOUR;
        };
    }

    private static long diff(TimeField field, LongTimeWithTimeZone left, LongTimeWithTimeZone right)
    {
        long picos = normalize(right) - normalize(left);
        return switch (field) {
            case MILLISECOND -> picos / PICOSECONDS_PER_MILLISECOND;
            case SECOND -> picos / PICOSECONDS_PER_SECOND;
            case MINUTE -> picos / PICOSECONDS_PER_MINUTE;
            case HOUR -> picos / PICOSECONDS_PER_HOUR;
        };
    }

    @PartialEvaluation(neverFails = true)
    public record ConstantUnit(TimeField field)
    {
        public ConstantUnit(@ConstantArgument(0) Slice unit)
        {
            this(TimeField.match(unit));
        }

        @LiteralParameters("p")
        @SqlType(StandardTypes.BIGINT)
        public long diff(
                @SqlType("time(p) with time zone") long left,
                @SqlType("time(p) with time zone") long right)
        {
            return DateDiff.diff(field, left, right);
        }

        @LiteralParameters("p")
        @SqlType(StandardTypes.BIGINT)
        public long diff(
                @SqlType("time(p) with time zone") LongTimeWithTimeZone left,
                @SqlType("time(p) with time zone") LongTimeWithTimeZone right)
        {
            return DateDiff.diff(field, left, right);
        }
    }
}
