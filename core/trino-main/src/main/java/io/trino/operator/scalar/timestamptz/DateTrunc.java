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
import io.trino.spi.TrinoException;
import io.trino.spi.function.Description;
import io.trino.spi.function.LiteralParameters;
import io.trino.spi.function.ScalarFunction;
import io.trino.spi.function.SqlType;
import io.trino.spi.type.LongTimestampWithTimeZone;
import org.joda.time.DateTimeField;
import org.joda.time.DateTimeZone;
import org.joda.time.chrono.ISOChronology;

import static io.trino.operator.scalar.DateTimeFunctions.getTimestampField;
import static io.trino.spi.StandardErrorCode.NUMERIC_VALUE_OUT_OF_RANGE;
import static io.trino.spi.type.DateTimeEncoding.unpackMillisUtc;
import static io.trino.spi.type.DateTimeEncoding.updateMillisUtc;
import static io.trino.spi.type.TimeZoneKey.getTimeZoneKey;
import static io.trino.spi.type.Timestamps.MILLISECONDS_PER_DAY;
import static io.trino.util.DateTimeZoneIndex.getDateTimeZone;
import static io.trino.util.DateTimeZoneIndex.unpackDateTimeZone;

@Description("Truncate to the specified precision")
@ScalarFunction("date_trunc")
public final class DateTrunc
{
    private DateTrunc() {}

    @LiteralParameters({"x", "p"})
    @SqlType("timestamp(p) with time zone")
    public static long truncate(
            @SqlType("varchar(x)") Slice unit,
            @SqlType("timestamp(p) with time zone") long packedEpochMillis)
    {
        long epochMillis = truncateEpochMillis(unpackDateTimeZone(packedEpochMillis), unit, unpackMillisUtc(packedEpochMillis));
        try {
            return updateMillisUtc(epochMillis, packedEpochMillis);
        }
        catch (IllegalArgumentException e) {
            throw new TrinoException(NUMERIC_VALUE_OUT_OF_RANGE, "Timestamp out of range", e);
        }
    }

    @LiteralParameters({"x", "p"})
    @SqlType("timestamp(p) with time zone")
    public static LongTimestampWithTimeZone truncate(
            @SqlType("varchar(x)") Slice unit,
            @SqlType("timestamp(p) with time zone") LongTimestampWithTimeZone timestamp)
    {
        long epochMillis = truncateEpochMillis(getDateTimeZone(getTimeZoneKey(timestamp.getTimeZoneKey())), unit, timestamp.getEpochMillis());
        try {
            // smallest unit of truncation is "millisecond", so the fraction is always 0
            return LongTimestampWithTimeZone.fromEpochMillisAndFraction(epochMillis, 0, timestamp.getTimeZoneKey());
        }
        catch (IllegalArgumentException e) {
            throw new TrinoException(NUMERIC_VALUE_OUT_OF_RANGE, "Timestamp out of range", e);
        }
    }

    private static long truncateEpochMillis(DateTimeZone zone, Slice unit, long epochMillis)
    {
        DateTimeField field = getTimestampField(ISOChronology.getInstanceUTC(), unit);
        long truncatedLocalMillis = field.roundFloor(zone.convertUTCToLocal(epochMillis));
        if (field.getDurationField().getUnitMillis() < MILLISECONDS_PER_DAY) {
            // A repeated wall-clock hour is two distinct hours, so prefer the instant with the input's offset
            return zone.convertLocalToUTC(truncatedLocalMillis, false, epochMillis);
        }
        // A day whose start was observed twice starts at the first occurrence
        return zone.convertLocalToUTC(truncatedLocalMillis, false);
    }
}
