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
package io.trino.operator.scalar.timestamp;

import io.airlift.slice.Slice;
import io.trino.spi.TrinoException;
import io.trino.spi.function.ConstantArgument;
import io.trino.spi.function.LiteralParameter;
import io.trino.spi.function.LiteralParameters;
import io.trino.spi.function.PartialEvaluation;
import io.trino.spi.function.ScalarFunction;
import io.trino.spi.function.SqlType;
import io.trino.spi.type.LongTimestamp;
import io.trino.spi.type.LongTimestampWithTimeZone;
import io.trino.spi.type.StandardTypes;
import io.trino.spi.type.TimeZoneKey;
import io.trino.spi.type.TimeZoneNotSupportedException;
import org.joda.time.DateTimeZone;

import static com.google.common.base.Verify.verify;
import static io.trino.spi.StandardErrorCode.INVALID_FUNCTION_ARGUMENT;
import static io.trino.spi.StandardErrorCode.NUMERIC_VALUE_OUT_OF_RANGE;
import static io.trino.spi.type.DateTimeEncoding.packDateTimeWithZone;
import static io.trino.spi.type.TimeZoneKey.getTimeZoneKey;
import static io.trino.spi.type.Timestamps.PICOSECONDS_PER_MICROSECOND;
import static io.trino.type.DateTimes.getMicrosOfMilli;
import static io.trino.type.DateTimes.localMillisToUtc;
import static io.trino.type.DateTimes.scaleEpochMicrosToMillis;
import static io.trino.util.DateTimeZoneIndex.getDateTimeZone;
import static java.lang.String.format;

@ScalarFunction("with_timezone")
public final class WithTimeZone
{
    private WithTimeZone() {}

    @LiteralParameters("p")
    @SqlType("timestamp(p) with time zone")
    public static long shortPrecision(@LiteralParameter("p") long precision, @SqlType("timestamp(p)") long timestamp, @SqlType(StandardTypes.VARCHAR) Slice zoneId)
    {
        verify(precision <= 3, "Expected precision <= 3");

        TimeZoneKey toTimeZoneKey = parseTimeZoneKey(zoneId);
        return toShort(timestamp, toTimeZoneKey, getDateTimeZone(toTimeZoneKey));
    }

    @LiteralParameters("p")
    @SqlType("timestamp(p) with time zone")
    public static LongTimestampWithTimeZone mediumPrecision(@LiteralParameter("p") long precision, @SqlType("timestamp(p)") long timestamp, @SqlType(StandardTypes.VARCHAR) Slice zoneId)
    {
        verify(precision > 3 && precision <= 6, "Expected precision in [4, 6]");
        TimeZoneKey toTimeZoneKey = parseTimeZoneKey(zoneId);
        return toLong(timestamp, 0, toTimeZoneKey, getDateTimeZone(toTimeZoneKey));
    }

    @LiteralParameters("p")
    @SqlType("timestamp(p) with time zone")
    public static LongTimestampWithTimeZone largePrecision(@LiteralParameter("p") long precision, @SqlType("timestamp(p)") LongTimestamp timestamp, @SqlType(StandardTypes.VARCHAR) Slice zoneId)
    {
        verify(precision > 6, "Expected precision > 6");

        TimeZoneKey toTimeZoneKey = parseTimeZoneKey(zoneId);
        return toLong(timestamp.getEpochMicros(), timestamp.getPicosOfMicro(), toTimeZoneKey, getDateTimeZone(toTimeZoneKey));
    }

    @PartialEvaluation
    public static final class ConstantZone
    {
        private final TimeZoneKey timeZoneKey;
        private final DateTimeZone dateTimeZone;

        public ConstantZone(@ConstantArgument(1) Slice zoneId)
        {
            this.timeZoneKey = parseTimeZoneKey(zoneId);
            this.dateTimeZone = getDateTimeZone(timeZoneKey);
        }

        @LiteralParameters("p")
        @SqlType("timestamp(p) with time zone")
        public long shortPrecision(@LiteralParameter("p") long precision, @SqlType("timestamp(p)") long timestamp)
        {
            verify(precision <= 3, "Expected precision <= 3");
            return toShort(timestamp, timeZoneKey, dateTimeZone);
        }

        @LiteralParameters("p")
        @SqlType("timestamp(p) with time zone")
        public LongTimestampWithTimeZone mediumPrecision(@LiteralParameter("p") long precision, @SqlType("timestamp(p)") long timestamp)
        {
            verify(precision > 3 && precision <= 6, "Expected precision in [4, 6]");
            return toLong(timestamp, 0, timeZoneKey, dateTimeZone);
        }

        @LiteralParameters("p")
        @SqlType("timestamp(p) with time zone")
        public LongTimestampWithTimeZone largePrecision(@LiteralParameter("p") long precision, @SqlType("timestamp(p)") LongTimestamp timestamp)
        {
            verify(precision > 6, "Expected precision > 6");
            return toLong(timestamp.getEpochMicros(), timestamp.getPicosOfMicro(), timeZoneKey, dateTimeZone);
        }
    }

    private static TimeZoneKey parseTimeZoneKey(Slice zoneId)
    {
        try {
            return getTimeZoneKey(zoneId.toStringUtf8());
        }
        catch (TimeZoneNotSupportedException e) {
            throw new TrinoException(INVALID_FUNCTION_ARGUMENT, format("'%s' is not a valid time zone", zoneId.toStringUtf8()));
        }
    }

    private static long toShort(long timestamp, TimeZoneKey toTimeZoneKey, DateTimeZone toDateTimeZone)
    {
        try {
            return packDateTimeWithZone(localMillisToUtc(toDateTimeZone, scaleEpochMicrosToMillis(timestamp)), toTimeZoneKey);
        }
        catch (IllegalArgumentException e) {
            throw new TrinoException(NUMERIC_VALUE_OUT_OF_RANGE, "Timestamp out of range", e);
        }
    }

    private static LongTimestampWithTimeZone toLong(long epochMicros, int picosOfMicro, TimeZoneKey toTimeZoneKey, DateTimeZone toDateTimeZone)
    {
        long epochMillis = scaleEpochMicrosToMillis(epochMicros);
        epochMillis = localMillisToUtc(toDateTimeZone, epochMillis);

        int picosOfMilli = getMicrosOfMilli(epochMicros) * PICOSECONDS_PER_MICROSECOND + picosOfMicro;
        try {
            return LongTimestampWithTimeZone.fromEpochMillisAndFraction(epochMillis, picosOfMilli, toTimeZoneKey);
        }
        catch (IllegalArgumentException e) {
            throw new TrinoException(NUMERIC_VALUE_OUT_OF_RANGE, "Timestamp out of range", e);
        }
    }
}
