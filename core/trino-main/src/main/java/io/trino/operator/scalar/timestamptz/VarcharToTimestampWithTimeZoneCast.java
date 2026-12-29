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
import io.trino.spi.connector.ConnectorSession;
import io.trino.spi.function.LiteralParameter;
import io.trino.spi.function.LiteralParameters;
import io.trino.spi.function.ScalarOperator;
import io.trino.spi.function.SqlType;
import io.trino.spi.type.LongTimestampWithTimeZone;
import io.trino.type.DateTimes;
import io.trino.type.DateTimes.PlainDateTime;

import java.time.DateTimeException;
import java.time.ZoneId;
import java.time.ZonedDateTime;
import java.util.function.Function;
import java.util.regex.Matcher;

import static com.google.common.base.Preconditions.checkArgument;
import static io.trino.operator.scalar.StringFunctions.trim;
import static io.trino.spi.StandardErrorCode.INVALID_CAST_ARGUMENT;
import static io.trino.spi.function.OperatorType.CAST;
import static io.trino.spi.type.DateTimeEncoding.packDateTimeWithZone;
import static io.trino.spi.type.TimeZoneKey.getTimeZoneKey;
import static io.trino.spi.type.TimestampWithTimeZoneType.MAX_PRECISION;
import static io.trino.spi.type.TimestampWithTimeZoneType.MAX_SHORT_PRECISION;
import static io.trino.spi.type.Timestamps.MILLISECONDS_PER_SECOND;
import static io.trino.spi.type.Timestamps.round;
import static io.trino.type.DateTimes.longTimestampWithTimeZone;
import static io.trino.type.DateTimes.parsePlainDateTime;
import static io.trino.type.DateTimes.rescale;
import static java.lang.Math.multiplyExact;

// fallible
@ScalarOperator(CAST)
public final class VarcharToTimestampWithTimeZoneCast
{
    private VarcharToTimestampWithTimeZoneCast() {}

    @LiteralParameters({"x", "p"})
    @SqlType("timestamp(p) with time zone")
    public static long castToShort(@LiteralParameter("p") int precision, ConnectorSession session, @SqlType("varchar(x)") Slice value)
    {
        try {
            return toShort(precision, trim(value), timezone -> {
                if (timezone == null) {
                    return session.getTimeZoneKey().getZoneId();
                }
                return ZoneId.of(timezone);
            });
        }
        catch (IllegalArgumentException e) {
            throw new TrinoException(INVALID_CAST_ARGUMENT, "Value cannot be cast to timestamp: " + value.toStringUtf8(), e);
        }
    }

    @LiteralParameters({"x", "p"})
    @SqlType("timestamp(p) with time zone")
    public static LongTimestampWithTimeZone castToLong(@LiteralParameter("p") int precision, ConnectorSession session, @SqlType("varchar(x)") Slice value)
    {
        try {
            return toLong(precision, trim(value), timezone -> {
                if (timezone == null) {
                    return session.getTimeZoneKey().getZoneId();
                }
                return ZoneId.of(timezone);
            });
        }
        catch (IllegalArgumentException e) {
            throw new TrinoException(INVALID_CAST_ARGUMENT, "Value cannot be cast to timestamp: " + value.toStringUtf8(), e);
        }
    }

    public static long toShort(int precision, Slice value, Function<String, ZoneId> zoneId)
    {
        checkArgument(precision <= MAX_SHORT_PRECISION, "precision must be less than max short timestamp precision");

        PlainDateTime parsed = parsePlainDateTime(value);
        if (parsed == null) {
            return toShort(precision, value.toStringUtf8(), zoneId);
        }

        ZoneId zone;
        long epochMillis;
        try {
            // the value carries no time zone, which is what the pattern based path reports as null
            zone = zoneId.apply(null);
            long epochSecond = ZonedDateTime.of(parsed.year(), parsed.month(), parsed.day(), parsed.hour(), parsed.minute(), parsed.second(), 0, zone)
                    .toEpochSecond();
            epochMillis = multiplyExact(epochSecond, MILLISECONDS_PER_SECOND);
        }
        catch (DateTimeException | ArithmeticException e) {
            throw new TrinoException(INVALID_CAST_ARGUMENT, "Value cannot be cast to timestamp: " + value.toStringUtf8(), e);
        }

        long fractionValue = parsed.fractionValue();
        int actualPrecision = parsed.fractionPrecision();
        if (actualPrecision > precision) {
            fractionValue = round(fractionValue, actualPrecision - precision);
        }

        return packDateTimeWithZone(
                epochMillis + rescale(fractionValue, actualPrecision, MAX_SHORT_PRECISION),
                getTimeZoneKey(zone.getId()));
    }

    public static long toShort(int precision, String value, Function<String, ZoneId> zoneId)
    {
        checkArgument(precision <= MAX_SHORT_PRECISION, "precision must be less than max short timestamp precision");

        Matcher matcher = DateTimes.DATETIME_PATTERN.matcher(value);
        if (!matcher.matches()) {
            throw new TrinoException(INVALID_CAST_ARGUMENT, "Value cannot be cast to timestamp: " + value);
        }

        String year = matcher.group("year");
        String month = matcher.group("month");
        String day = matcher.group("day");
        String hour = matcher.group("hour");
        String minute = matcher.group("minute");
        String second = matcher.group("second");
        String fraction = matcher.group("fraction");
        String timezone = matcher.group("timezone");

        ZoneId zone;
        long epochMillis;

        try {
            zone = zoneId.apply(timezone);
            long epochSecond = ZonedDateTime.of(
                            Integer.parseInt(year),
                            Integer.parseInt(month),
                            Integer.parseInt(day),
                            hour == null ? 0 : Integer.parseInt(hour),
                            minute == null ? 0 : Integer.parseInt(minute),
                            second == null ? 0 : Integer.parseInt(second),
                            0,
                            zone)
                    .toEpochSecond();
            epochMillis = multiplyExact(epochSecond, MILLISECONDS_PER_SECOND);
        }
        catch (DateTimeException | ArithmeticException e) {
            throw new TrinoException(INVALID_CAST_ARGUMENT, "Value cannot be cast to timestamp: " + value, e);
        }

        int actualPrecision = 0;
        long fractionValue = 0;
        if (fraction != null) {
            actualPrecision = fraction.length();
            fractionValue = Long.parseLong(fraction);
        }

        if (actualPrecision > precision) {
            fractionValue = round(fractionValue, actualPrecision - precision);
        }

        long millisOfSecond = rescale(fractionValue, actualPrecision, MAX_SHORT_PRECISION);
        return packDateTimeWithZone(epochMillis + millisOfSecond, getTimeZoneKey(zone.getId()));
    }

    public static LongTimestampWithTimeZone toLong(int precision, Slice value, Function<String, ZoneId> zoneId)
    {
        checkArgument(precision > MAX_SHORT_PRECISION && precision <= MAX_PRECISION, "precision out of range");

        PlainDateTime parsed = parsePlainDateTime(value);
        if (parsed == null) {
            return toLong(precision, value.toStringUtf8(), zoneId);
        }

        ZoneId zone;
        long epochSecond;
        try {
            // the value carries no time zone, which is what the pattern based path reports as null
            zone = zoneId.apply(null);
            epochSecond = ZonedDateTime.of(parsed.year(), parsed.month(), parsed.day(), parsed.hour(), parsed.minute(), parsed.second(), 0, zone)
                    .toEpochSecond();
        }
        catch (DateTimeException e) {
            throw new TrinoException(INVALID_CAST_ARGUMENT, "Value cannot be cast to timestamp: " + value.toStringUtf8(), e);
        }

        long fractionValue = parsed.fractionValue();
        int actualPrecision = parsed.fractionPrecision();
        if (actualPrecision > precision) {
            fractionValue = round(fractionValue, actualPrecision - precision);
        }

        try {
            return longTimestampWithTimeZone(epochSecond, rescale(fractionValue, actualPrecision, MAX_PRECISION), zone);
        }
        catch (ArithmeticException e) {
            throw new TrinoException(INVALID_CAST_ARGUMENT, "Value cannot be cast to timestamp: " + value.toStringUtf8(), e);
        }
    }

    public static LongTimestampWithTimeZone toLong(int precision, String value, Function<String, ZoneId> zoneId)
    {
        checkArgument(precision > MAX_SHORT_PRECISION && precision <= MAX_PRECISION, "precision out of range");

        Matcher matcher = DateTimes.DATETIME_PATTERN.matcher(value);
        if (!matcher.matches()) {
            throw new TrinoException(INVALID_CAST_ARGUMENT, "Value cannot be cast to timestamp: " + value);
        }

        String year = matcher.group("year");
        String month = matcher.group("month");
        String day = matcher.group("day");
        String hour = matcher.group("hour");
        String minute = matcher.group("minute");
        String second = matcher.group("second");
        String fraction = matcher.group("fraction");
        String timezone = matcher.group("timezone");

        ZoneId zone;
        long epochSecond;

        try {
            zone = zoneId.apply(timezone);
            epochSecond = ZonedDateTime.of(
                            Integer.parseInt(year),
                            Integer.parseInt(month),
                            Integer.parseInt(day),
                            hour == null ? 0 : Integer.parseInt(hour),
                            minute == null ? 0 : Integer.parseInt(minute),
                            second == null ? 0 : Integer.parseInt(second),
                            0,
                            zone)
                    .toEpochSecond();
        }
        catch (DateTimeException e) {
            throw new TrinoException(INVALID_CAST_ARGUMENT, "Value cannot be cast to timestamp: " + value, e);
        }

        int actualPrecision = 0;
        long fractionValue = 0;
        if (fraction != null) {
            actualPrecision = fraction.length();
            fractionValue = Long.parseLong(fraction);
        }

        if (actualPrecision > precision) {
            fractionValue = round(fractionValue, actualPrecision - precision);
        }

        long fractionInPicos = rescale(fractionValue, actualPrecision, MAX_PRECISION);
        try {
            return longTimestampWithTimeZone(epochSecond, fractionInPicos, zone);
        }
        catch (ArithmeticException e) {
            throw new TrinoException(INVALID_CAST_ARGUMENT, "Value cannot be cast to timestamp: " + value, e);
        }
    }
}
