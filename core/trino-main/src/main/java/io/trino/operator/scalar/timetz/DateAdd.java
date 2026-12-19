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
import io.trino.operator.scalar.time.TimeOperators;
import io.trino.spi.function.ConstantArgument;
import io.trino.spi.function.Description;
import io.trino.spi.function.LiteralParameter;
import io.trino.spi.function.LiteralParameters;
import io.trino.spi.function.PartialEvaluation;
import io.trino.spi.function.PartialEvaluationResult;
import io.trino.spi.function.PartialEvaluator;
import io.trino.spi.function.ScalarFunction;
import io.trino.spi.function.SqlType;
import io.trino.spi.type.LongTimeWithTimeZone;
import io.trino.spi.type.StandardTypes;

import java.util.Optional;

import static io.trino.operator.scalar.DateTimeFunctions.partiallyEvaluateZeroDateAdd;
import static io.trino.spi.type.DateTimeEncoding.packTimeWithTimeZone;
import static io.trino.spi.type.DateTimeEncoding.unpackOffsetMinutes;
import static io.trino.spi.type.DateTimeEncoding.unpackTimeNanos;
import static io.trino.spi.type.TimeWithTimeZoneType.MAX_PRECISION;
import static io.trino.spi.type.Timestamps.MILLISECONDS_PER_DAY;
import static io.trino.spi.type.Timestamps.PICOSECONDS_PER_DAY;
import static io.trino.spi.type.Timestamps.PICOSECONDS_PER_HOUR;
import static io.trino.spi.type.Timestamps.PICOSECONDS_PER_MILLISECOND;
import static io.trino.spi.type.Timestamps.PICOSECONDS_PER_MINUTE;
import static io.trino.spi.type.Timestamps.PICOSECONDS_PER_NANOSECOND;
import static io.trino.spi.type.Timestamps.PICOSECONDS_PER_SECOND;
import static io.trino.spi.type.Timestamps.SECONDS_PER_DAY;
import static io.trino.spi.type.Timestamps.round;
import static io.trino.type.DateTimes.HOURS_PER_DAY;
import static org.joda.time.DateTimeConstants.MINUTES_PER_DAY;

@Description("Add the specified amount of time to the given time")
@ScalarFunction("date_add")
public final class DateAdd
{
    private DateAdd() {}

    @LiteralParameters("p")
    @SqlType("time(p) with time zone")
    public static long add(
            @LiteralParameter("p") long precision,
            @SqlType(StandardTypes.VARCHAR) Slice unit,
            @SqlType(StandardTypes.BIGINT) long value,
            @SqlType("time(p) with time zone") long packedTime)
    {
        return add(precision, TimeField.match(unit), value, packedTime);
    }

    private static long add(long precision, TimeField field, long value, long packedTime)
    {
        long picos = add(unpackTimeNanos(packedTime) * PICOSECONDS_PER_NANOSECOND, field, value);

        // smallest unit for "value" is millisecond, so we only need to round in the case below
        if (precision <= 3) {
            picos = round(picos, (int) (MAX_PRECISION - precision)) % PICOSECONDS_PER_DAY;
        }

        return packTimeWithTimeZone(picos / PICOSECONDS_PER_NANOSECOND, unpackOffsetMinutes(packedTime));
    }

    @LiteralParameters("p")
    @SqlType("time(p) with time zone")
    public static LongTimeWithTimeZone add(
            @SqlType(StandardTypes.VARCHAR) Slice unit,
            @SqlType(StandardTypes.BIGINT) long value,
            @SqlType("time(p) with time zone") LongTimeWithTimeZone time)
    {
        return add(TimeField.match(unit), value, time);
    }

    private static LongTimeWithTimeZone add(TimeField field, long value, LongTimeWithTimeZone time)
    {
        long picos = add(time.getPicoseconds(), field, value);

        return new LongTimeWithTimeZone(picos, time.getOffsetMinutes());
    }

    private static long add(long picos, TimeField field, long value)
    {
        long delta = switch (field) {
            case MILLISECOND -> (value % MILLISECONDS_PER_DAY) * PICOSECONDS_PER_MILLISECOND;
            case SECOND -> (value % SECONDS_PER_DAY) * PICOSECONDS_PER_SECOND;
            case MINUTE -> (value % MINUTES_PER_DAY) * PICOSECONDS_PER_MINUTE;
            case HOUR -> (value % HOURS_PER_DAY) * PICOSECONDS_PER_HOUR;
        };
        return TimeOperators.add(picos, delta);
    }

    @PartialEvaluation(neverFails = true)
    public record ConstantUnit(TimeField field)
    {
        public ConstantUnit(@ConstantArgument(0) Slice unit)
        {
            this(TimeField.match(unit));
        }

        @PartialEvaluator
        public static Optional<PartialEvaluationResult.Identity> partiallyEvaluate(
                @ConstantArgument(0) Slice unit,
                @ConstantArgument(1) long value)
        {
            return partiallyEvaluateZeroDateAdd(unit, value, TimeField::isValidUnit);
        }

        @LiteralParameters("p")
        @SqlType("time(p) with time zone")
        public long add(
                @LiteralParameter("p") long precision,
                @SqlType(StandardTypes.BIGINT) long value,
                @SqlType("time(p) with time zone") long packedTime)
        {
            return DateAdd.add(precision, field, value, packedTime);
        }

        @LiteralParameters("p")
        @SqlType("time(p) with time zone")
        public LongTimeWithTimeZone add(
                @SqlType(StandardTypes.BIGINT) long value,
                @SqlType("time(p) with time zone") LongTimeWithTimeZone time)
        {
            return DateAdd.add(field, value, time);
        }
    }
}
