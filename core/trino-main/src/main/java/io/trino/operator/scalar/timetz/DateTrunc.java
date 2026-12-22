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

import static io.trino.spi.type.DateTimeEncoding.packTimeWithTimeZone;
import static io.trino.spi.type.DateTimeEncoding.unpackOffsetMinutes;
import static io.trino.spi.type.DateTimeEncoding.unpackTimeNanos;
import static io.trino.spi.type.Timestamps.PICOSECONDS_PER_HOUR;
import static io.trino.spi.type.Timestamps.PICOSECONDS_PER_MILLISECOND;
import static io.trino.spi.type.Timestamps.PICOSECONDS_PER_MINUTE;
import static io.trino.spi.type.Timestamps.PICOSECONDS_PER_NANOSECOND;
import static io.trino.spi.type.Timestamps.PICOSECONDS_PER_SECOND;

@Description("Truncate to the specified precision")
@ScalarFunction("date_trunc")
public final class DateTrunc
{
    private DateTrunc() {}

    @LiteralParameters("p")
    @SqlType("time(p) with time zone")
    public static long truncate(
            @SqlType(StandardTypes.VARCHAR) Slice unit,
            @SqlType("time(p) with time zone") long packedTime)
    {
        return truncate(TimeField.match(unit), packedTime);
    }

    @LiteralParameters("p")
    @SqlType("time(p) with time zone")
    public static LongTimeWithTimeZone truncate(
            @SqlType(StandardTypes.VARCHAR) Slice unit,
            @SqlType("time(p) with time zone") LongTimeWithTimeZone time)
    {
        return truncate(TimeField.match(unit), time);
    }

    private static long truncate(TimeField field, long packedTime)
    {
        long picos = unpackTimeNanos(packedTime) * PICOSECONDS_PER_NANOSECOND;
        return packTimeWithTimeZone(truncatePicoseconds(picos, field) / PICOSECONDS_PER_NANOSECOND, unpackOffsetMinutes(packedTime));
    }

    private static LongTimeWithTimeZone truncate(TimeField field, LongTimeWithTimeZone time)
    {
        return new LongTimeWithTimeZone(truncatePicoseconds(time.getPicoseconds(), field), time.getOffsetMinutes());
    }

    private static long truncatePicoseconds(long picos, TimeField field)
    {
        return switch (field) {
            case MILLISECOND -> picos / PICOSECONDS_PER_MILLISECOND * PICOSECONDS_PER_MILLISECOND;
            case SECOND -> picos / PICOSECONDS_PER_SECOND * PICOSECONDS_PER_SECOND;
            case MINUTE -> picos / PICOSECONDS_PER_MINUTE * PICOSECONDS_PER_MINUTE;
            case HOUR -> picos / PICOSECONDS_PER_HOUR * PICOSECONDS_PER_HOUR;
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
        @SqlType("time(p) with time zone")
        public long truncate(@SqlType("time(p) with time zone") long packedTime)
        {
            return DateTrunc.truncate(field, packedTime);
        }

        @LiteralParameters("p")
        @SqlType("time(p) with time zone")
        public LongTimeWithTimeZone truncate(@SqlType("time(p) with time zone") LongTimeWithTimeZone time)
        {
            return DateTrunc.truncate(field, time);
        }
    }
}
