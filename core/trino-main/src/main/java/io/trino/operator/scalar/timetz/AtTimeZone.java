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
import io.trino.spi.TrinoException;
import io.trino.spi.connector.ConnectorSession;
import io.trino.spi.function.ConstantArgument;
import io.trino.spi.function.LiteralParameters;
import io.trino.spi.function.PartialEvaluation;
import io.trino.spi.function.ScalarFunction;
import io.trino.spi.function.SqlType;
import io.trino.spi.type.LongTimeWithTimeZone;
import io.trino.spi.type.StandardTypes;
import io.trino.spi.type.TimeZoneKey;
import io.trino.spi.type.TimeZoneNotSupportedException;

import java.time.zone.ZoneRules;

import static io.trino.operator.scalar.timetz.AtTimeZone.AT_TIMEZONE_FUNCTION_NAME;
import static io.trino.spi.StandardErrorCode.INVALID_FUNCTION_ARGUMENT;
import static io.trino.spi.type.DateTimeEncoding.packTimeWithTimeZone;
import static io.trino.spi.type.DateTimeEncoding.unpackOffsetMinutes;
import static io.trino.spi.type.DateTimeEncoding.unpackTimeNanos;
import static io.trino.spi.type.TimeZoneKey.getTimeZoneKey;
import static io.trino.spi.type.Timestamps.NANOSECONDS_PER_DAY;
import static io.trino.spi.type.Timestamps.NANOSECONDS_PER_MINUTE;
import static io.trino.spi.type.Timestamps.PICOSECONDS_PER_DAY;
import static io.trino.spi.type.Timestamps.PICOSECONDS_PER_MINUTE;
import static io.trino.type.DateTimes.getOffsetMinutes;
import static java.lang.Math.floorMod;
import static java.lang.String.format;

@ScalarFunction(value = AT_TIMEZONE_FUNCTION_NAME, hidden = true)
public final class AtTimeZone
{
    public static final String AT_TIMEZONE_FUNCTION_NAME = "$at_timezone";

    private AtTimeZone() {}

    @LiteralParameters("p")
    @SqlType("time(p) with time zone")
    public static long atTimeZone(
            ConnectorSession session,
            @SqlType("time(p) with time zone") long packedTime,
            @SqlType(StandardTypes.VARCHAR) Slice zoneId)
    {
        TimeZoneKey zoneKey = parseTimeZoneKey(zoneId);
        return shiftShortTime(packedTime, getOffsetMinutes(session.getStart(), zoneKey));
    }

    @LiteralParameters("p")
    @SqlType("time(p) with time zone")
    public static LongTimeWithTimeZone atTimeZone(
            ConnectorSession session,
            @SqlType("time(p) with time zone") LongTimeWithTimeZone time,
            @SqlType(StandardTypes.VARCHAR) Slice zoneId)
    {
        TimeZoneKey zoneKey = parseTimeZoneKey(zoneId);
        return shiftLongTime(time, getOffsetMinutes(session.getStart(), zoneKey));
    }

    @PartialEvaluation(neverFails = true)
    public static final class ConstantZone
    {
        private final ZoneRules zoneRules;

        public ConstantZone(@ConstantArgument(1) Slice zoneId)
        {
            this.zoneRules = parseTimeZoneKey(zoneId).getZoneId().getRules();
        }

        @LiteralParameters("p")
        @SqlType("time(p) with time zone")
        public long atTimeZone(
                ConnectorSession session,
                @SqlType("time(p) with time zone") long packedTime)
        {
            int offsetMinutes = zoneRules.getOffset(session.getStart()).getTotalSeconds() / 60;
            return shiftShortTime(packedTime, offsetMinutes);
        }

        @LiteralParameters("p")
        @SqlType("time(p) with time zone")
        public LongTimeWithTimeZone atTimeZone(
                ConnectorSession session,
                @SqlType("time(p) with time zone") LongTimeWithTimeZone time)
        {
            int offsetMinutes = zoneRules.getOffset(session.getStart()).getTotalSeconds() / 60;
            return shiftLongTime(time, offsetMinutes);
        }
    }

    private static TimeZoneKey parseTimeZoneKey(Slice zoneId)
    {
        try {
            return getTimeZoneKey(zoneId.toStringUtf8());
        }
        catch (TimeZoneNotSupportedException e) {
            throw new TrinoException(INVALID_FUNCTION_ARGUMENT, format("'%s' is not a valid time zone", zoneId));
        }
    }

    private static long shiftShortTime(long packedTime, int offsetMinutes)
    {
        long nanos = unpackTimeNanos(packedTime) - (unpackOffsetMinutes(packedTime) - offsetMinutes) * NANOSECONDS_PER_MINUTE;
        return packTimeWithTimeZone(floorMod(nanos, NANOSECONDS_PER_DAY), offsetMinutes);
    }

    private static LongTimeWithTimeZone shiftLongTime(LongTimeWithTimeZone time, int offsetMinutes)
    {
        long picos = time.getPicoseconds() - (time.getOffsetMinutes() - offsetMinutes) * PICOSECONDS_PER_MINUTE;
        return new LongTimeWithTimeZone(floorMod(picos, PICOSECONDS_PER_DAY), offsetMinutes);
    }
}
