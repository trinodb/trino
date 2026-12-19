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
package io.trino.operator.scalar.time;

import io.airlift.slice.Slice;
import io.trino.operator.scalar.TimeField;
import io.trino.spi.function.ConstantArgument;
import io.trino.spi.function.Description;
import io.trino.spi.function.LiteralParameter;
import io.trino.spi.function.LiteralParameters;
import io.trino.spi.function.PartialEvaluation;
import io.trino.spi.function.PartialEvaluationResult;
import io.trino.spi.function.PartialEvaluator;
import io.trino.spi.function.ScalarFunction;
import io.trino.spi.function.SqlType;
import io.trino.spi.type.StandardTypes;

import java.util.Optional;

import static io.trino.operator.scalar.DateTimeFunctions.partiallyEvaluateZeroDateAdd;
import static io.trino.spi.type.TimeType.MAX_PRECISION;
import static io.trino.spi.type.Timestamps.MILLISECONDS_PER_DAY;
import static io.trino.spi.type.Timestamps.MILLISECONDS_PER_SECOND;
import static io.trino.spi.type.Timestamps.MINUTES_PER_HOUR;
import static io.trino.spi.type.Timestamps.PICOSECONDS_PER_DAY;
import static io.trino.spi.type.Timestamps.PICOSECONDS_PER_HOUR;
import static io.trino.spi.type.Timestamps.PICOSECONDS_PER_MILLISECOND;
import static io.trino.spi.type.Timestamps.PICOSECONDS_PER_MINUTE;
import static io.trino.spi.type.Timestamps.PICOSECONDS_PER_SECOND;
import static io.trino.spi.type.Timestamps.SECONDS_PER_DAY;
import static io.trino.spi.type.Timestamps.SECONDS_PER_MINUTE;
import static io.trino.spi.type.Timestamps.round;
import static io.trino.type.DateTimes.HOURS_PER_DAY;
import static org.joda.time.DateTimeConstants.MINUTES_PER_DAY;

public final class TimeFunctions
{
    private TimeFunctions() {}

    @Description("Millisecond of the second of the given time")
    @ScalarFunction(value = "millisecond", neverFails = true)
    @LiteralParameters("p")
    @SqlType(StandardTypes.BIGINT)
    public static long millisecond(@SqlType("time(p)") long time)
    {
        return (time / PICOSECONDS_PER_MILLISECOND) % MILLISECONDS_PER_SECOND;
    }

    @Description("Second of the minute of the given time")
    @ScalarFunction(value = "second", neverFails = true)
    @LiteralParameters("p")
    @SqlType(StandardTypes.BIGINT)
    public static long second(@SqlType("time(p)") long time)
    {
        return (time / PICOSECONDS_PER_SECOND) % SECONDS_PER_MINUTE;
    }

    @Description("Minute of the hour of the given time")
    @ScalarFunction(value = "minute", neverFails = true)
    @LiteralParameters("p")
    @SqlType(StandardTypes.BIGINT)
    public static long minute(@SqlType("time(p)") long time)
    {
        return (time / PICOSECONDS_PER_MINUTE) % MINUTES_PER_HOUR;
    }

    @Description("Hour of the day of the given time")
    @ScalarFunction(value = "hour", neverFails = true)
    @LiteralParameters("p")
    @SqlType(StandardTypes.BIGINT)
    public static long hour(@SqlType("time(p)") long time)
    {
        return time / PICOSECONDS_PER_HOUR;
    }

    @Description("Truncate to the specified precision")
    @ScalarFunction("date_trunc")
    @LiteralParameters("p")
    @SqlType("time(p)")
    public static long truncate(@SqlType(StandardTypes.VARCHAR) Slice unit, @SqlType("time(p)") long time)
    {
        return truncate(TimeField.match(unit), time);
    }

    private static long truncate(TimeField field, long time)
    {
        return switch (field) {
            case MILLISECOND -> time / PICOSECONDS_PER_MILLISECOND * PICOSECONDS_PER_MILLISECOND;
            case SECOND -> time / PICOSECONDS_PER_SECOND * PICOSECONDS_PER_SECOND;
            case MINUTE -> time / PICOSECONDS_PER_MINUTE * PICOSECONDS_PER_MINUTE;
            case HOUR -> time / PICOSECONDS_PER_HOUR * PICOSECONDS_PER_HOUR;
        };
    }

    @ScalarFunction("date_trunc")
    @PartialEvaluation(neverFails = true)
    public record ConstantDateTrunc(TimeField field)
    {
        public ConstantDateTrunc(@ConstantArgument(0) Slice unit)
        {
            this(TimeField.match(unit));
        }

        @LiteralParameters("p")
        @SqlType("time(p)")
        public long truncate(@SqlType("time(p)") long time)
        {
            return TimeFunctions.truncate(field, time);
        }
    }

    @Description("Add the specified amount of time to the given time")
    @LiteralParameters("p")
    @ScalarFunction("date_add")
    @SqlType("time(p)")
    public static long dateAdd(
            @LiteralParameter("p") long precision,
            @SqlType(StandardTypes.VARCHAR) Slice unit,
            @SqlType(StandardTypes.BIGINT) long value,
            @SqlType("time(p)") long time)
    {
        return dateAdd(precision, TimeField.match(unit), value, time);
    }

    private static long dateAdd(long precision, TimeField field, long value, long time)
    {
        long delta = switch (field) {
            case MILLISECOND -> (value % MILLISECONDS_PER_DAY) * PICOSECONDS_PER_MILLISECOND;
            case SECOND -> (value % SECONDS_PER_DAY) * PICOSECONDS_PER_SECOND;
            case MINUTE -> (value % MINUTES_PER_DAY) * PICOSECONDS_PER_MINUTE;
            case HOUR -> (value % HOURS_PER_DAY) * PICOSECONDS_PER_HOUR;
        };

        long result = TimeOperators.add(time, delta);

        // smallest unit for "value" is millisecond, so we only need to round in the case below
        if (precision <= 3) {
            return round(result, (int) (MAX_PRECISION - precision)) % PICOSECONDS_PER_DAY;
        }

        return result;
    }

    @ScalarFunction("date_add")
    @PartialEvaluation(neverFails = true)
    public record ConstantDateAdd(TimeField field)
    {
        public ConstantDateAdd(@ConstantArgument(0) Slice unit)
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
        @SqlType("time(p)")
        public long dateAdd(
                @LiteralParameter("p") long precision,
                @SqlType(StandardTypes.BIGINT) long value,
                @SqlType("time(p)") long time)
        {
            return TimeFunctions.dateAdd(precision, field, value, time);
        }
    }

    @Description("Difference of the given times in the given unit")
    @ScalarFunction("date_diff")
    @LiteralParameters("p")
    @SqlType(StandardTypes.BIGINT)
    public static long dateDiff(@SqlType(StandardTypes.VARCHAR) Slice unit, @SqlType("time(p)") long time1, @SqlType("time(p)") long time2)
    {
        return dateDiff(TimeField.match(unit), time1, time2);
    }

    private static long dateDiff(TimeField field, long time1, long time2)
    {
        long delta = time2 - time1;
        return switch (field) {
            case MILLISECOND -> delta / PICOSECONDS_PER_MILLISECOND;
            case SECOND -> delta / PICOSECONDS_PER_SECOND;
            case MINUTE -> delta / PICOSECONDS_PER_MINUTE;
            case HOUR -> delta / PICOSECONDS_PER_HOUR;
        };
    }

    @ScalarFunction("date_diff")
    @PartialEvaluation(neverFails = true)
    public record ConstantDateDiff(TimeField field)
    {
        public ConstantDateDiff(@ConstantArgument(0) Slice unit)
        {
            this(TimeField.match(unit));
        }

        @LiteralParameters("p")
        @SqlType(StandardTypes.BIGINT)
        public long dateDiff(@SqlType("time(p)") long time1, @SqlType("time(p)") long time2)
        {
            return TimeFunctions.dateDiff(field, time1, time2);
        }
    }
}
