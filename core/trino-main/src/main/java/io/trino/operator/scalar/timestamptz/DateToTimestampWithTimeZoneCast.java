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

import io.trino.operator.scalar.preimage.TimestampWithTimeZoneCastPreimage;
import io.trino.spi.TrinoException;
import io.trino.spi.connector.ConnectorSession;
import io.trino.spi.function.FunctionPreimage;
import io.trino.spi.function.LiteralParameters;
import io.trino.spi.function.ScalarOperator;
import io.trino.spi.function.SqlType;
import io.trino.spi.type.LongTimestampWithTimeZone;
import io.trino.spi.type.StandardTypes;
import io.trino.spi.type.TimeZoneKey;
import org.joda.time.DateTimeZone;

import java.util.concurrent.TimeUnit;

import static io.trino.spi.StandardErrorCode.INVALID_CAST_ARGUMENT;
import static io.trino.spi.function.OperatorType.CAST;
import static io.trino.spi.type.DateTimeEncoding.packDateTimeWithZone;
import static io.trino.type.DateTimes.localMillisToUtc;
import static io.trino.util.DateTimeZoneIndex.getDateTimeZone;

@FunctionPreimage(TimestampWithTimeZoneCastPreimage.class)
@ScalarOperator(CAST)
public final class DateToTimestampWithTimeZoneCast
{
    private DateToTimestampWithTimeZoneCast() {}

    @LiteralParameters("p")
    @SqlType("timestamp(p) with time zone")
    public static long castToShort(ConnectorSession session, @SqlType(StandardTypes.DATE) long date)
    {
        return castToShort(session.getTimeZoneKey(), date);
    }

    public static long castToShort(TimeZoneKey timeZoneKey, long date)
    {
        try {
            return packDateTimeWithZone(toEpochMillis(timeZoneKey, date), timeZoneKey);
        }
        catch (IllegalArgumentException e) {
            throw new TrinoException(INVALID_CAST_ARGUMENT, "Date cannot be represented as timestamp with time zone: " + date, e);
        }
    }

    @LiteralParameters("p")
    @SqlType("timestamp(p) with time zone")
    public static LongTimestampWithTimeZone castToLong(ConnectorSession session, @SqlType(StandardTypes.DATE) long date)
    {
        return castToLong(session.getTimeZoneKey(), date);
    }

    public static LongTimestampWithTimeZone castToLong(TimeZoneKey timeZoneKey, long date)
    {
        try {
            return LongTimestampWithTimeZone.fromEpochMillisAndFraction(toEpochMillis(timeZoneKey, date), 0, timeZoneKey);
        }
        catch (IllegalArgumentException e) {
            throw new TrinoException(INVALID_CAST_ARGUMENT, "Date cannot be represented as timestamp with time zone: " + date, e);
        }
    }

    private static long toEpochMillis(TimeZoneKey timeZoneKey, long date)
    {
        long epochMillis = TimeUnit.DAYS.toMillis(date);

        // date is encoded as milliseconds at midnight in UTC
        // convert to midnight in the given timezone
        DateTimeZone zone = getDateTimeZone(timeZoneKey);
        return localMillisToUtc(zone, epochMillis);
    }
}
