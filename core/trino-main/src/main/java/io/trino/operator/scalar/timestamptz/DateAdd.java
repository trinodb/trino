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
package io.trino.operator.scalar.timestamptz;

import io.airlift.slice.Slice;
import io.trino.operator.scalar.DateTimeFunctions;
import io.trino.spi.TrinoException;
import io.trino.spi.function.ConstantArgument;
import io.trino.spi.function.Description;
import io.trino.spi.function.LiteralParameter;
import io.trino.spi.function.LiteralParameters;
import io.trino.spi.function.PartialEvaluation;
import io.trino.spi.function.PartialEvaluationResult;
import io.trino.spi.function.PartialEvaluator;
import io.trino.spi.function.ScalarFunction;
import io.trino.spi.function.SqlType;
import io.trino.spi.type.LongTimestampWithTimeZone;
import io.trino.spi.type.StandardTypes;
import org.joda.time.DateTimeField;
import org.joda.time.chrono.ISOChronology;

import java.util.Optional;
import java.util.function.Function;

import static io.trino.operator.scalar.DateTimeFunctions.getTimestampFieldProvider;
import static io.trino.operator.scalar.DateTimeFunctions.partiallyEvaluateZeroDateAdd;
import static io.trino.spi.StandardErrorCode.INVALID_FUNCTION_ARGUMENT;
import static io.trino.spi.type.DateTimeEncoding.unpackMillisUtc;
import static io.trino.spi.type.DateTimeEncoding.updateMillisUtc;
import static io.trino.spi.type.TimeZoneKey.getTimeZoneKey;
import static io.trino.spi.type.Timestamps.round;
import static io.trino.util.DateTimeZoneIndex.getChronology;
import static io.trino.util.DateTimeZoneIndex.unpackChronology;

@Description("Add the specified amount of time to the given timestamp")
@ScalarFunction("date_add")
public final class DateAdd
{
    private DateAdd() {}

    @LiteralParameters("p")
    @SqlType("timestamp(p) with time zone")
    public static long add(
            @LiteralParameter("p") long precision,
            @SqlType(StandardTypes.VARCHAR) Slice unit,
            @SqlType(StandardTypes.BIGINT) long value,
            @SqlType("timestamp(p) with time zone") long packedEpochMillis)
    {
        return add(precision, getTimestampFieldProvider(unit), value, packedEpochMillis);
    }

    private static long add(long precision, Function<ISOChronology, DateTimeField> fieldProvider, long value, long packedEpochMillis)
    {
        try {
            long epochMillis = unpackMillisUtc(packedEpochMillis);

            epochMillis = fieldProvider.apply(unpackChronology(packedEpochMillis)).add(epochMillis, value);
            epochMillis = round(epochMillis, (int) (3 - precision));

            return updateMillisUtc(epochMillis, packedEpochMillis);
        }
        catch (IllegalArgumentException | ArithmeticException e) {
            throw new TrinoException(INVALID_FUNCTION_ARGUMENT, e.getMessage());
        }
    }

    @LiteralParameters("p")
    @SqlType("timestamp(p) with time zone")
    public static LongTimestampWithTimeZone add(
            @SqlType(StandardTypes.VARCHAR) Slice unit,
            @SqlType(StandardTypes.BIGINT) long value,
            @SqlType("timestamp(p) with time zone") LongTimestampWithTimeZone timestamp)
    {
        return add(getTimestampFieldProvider(unit), value, timestamp);
    }

    private static LongTimestampWithTimeZone add(Function<ISOChronology, DateTimeField> fieldProvider, long value, LongTimestampWithTimeZone timestamp)
    {
        try {
            long epochMillis = fieldProvider.apply(getChronology(getTimeZoneKey(timestamp.getTimeZoneKey()))).add(timestamp.getEpochMillis(), value);

            return LongTimestampWithTimeZone.fromEpochMillisAndFraction(epochMillis, timestamp.getPicosOfMilli(), timestamp.getTimeZoneKey());
        }
        catch (IllegalArgumentException | ArithmeticException e) {
            throw new TrinoException(INVALID_FUNCTION_ARGUMENT, e.getMessage());
        }
    }

    @PartialEvaluation
    public record ConstantUnit(Function<ISOChronology, DateTimeField> fieldProvider)
    {
        public ConstantUnit(@ConstantArgument(0) Slice unit)
        {
            this(getTimestampFieldProvider(unit));
        }

        @PartialEvaluator
        public static Optional<PartialEvaluationResult.Identity> partiallyEvaluate(
                @ConstantArgument(0) Slice unit,
                @ConstantArgument(1) long value)
        {
            return partiallyEvaluateZeroDateAdd(unit, value, DateTimeFunctions::isValidTimestampUnit);
        }

        @LiteralParameters("p")
        @SqlType("timestamp(p) with time zone")
        public long add(
                @LiteralParameter("p") long precision,
                @SqlType(StandardTypes.BIGINT) long value,
                @SqlType("timestamp(p) with time zone") long packedEpochMillis)
        {
            return DateAdd.add(precision, fieldProvider, value, packedEpochMillis);
        }

        @LiteralParameters("p")
        @SqlType("timestamp(p) with time zone")
        public LongTimestampWithTimeZone add(
                @SqlType(StandardTypes.BIGINT) long value,
                @SqlType("timestamp(p) with time zone") LongTimestampWithTimeZone timestamp)
        {
            return DateAdd.add(fieldProvider, value, timestamp);
        }
    }
}
