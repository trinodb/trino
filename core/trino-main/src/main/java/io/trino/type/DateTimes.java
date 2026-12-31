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
package io.trino.type;

import io.airlift.slice.Slice;
import io.trino.spi.TrinoException;
import io.trino.spi.block.Block;
import io.trino.spi.type.DateTimeEncoding;
import io.trino.spi.type.LongTimeWithTimeZone;
import io.trino.spi.type.LongTimestamp;
import io.trino.spi.type.LongTimestampWithTimeZone;
import io.trino.spi.type.TimeType;
import io.trino.spi.type.TimeWithTimeZoneType;
import io.trino.spi.type.TimeZoneKey;
import io.trino.spi.type.TimestampType;
import io.trino.spi.type.TimestampWithTimeZoneType;
import io.trino.spi.type.Timestamps;
import org.joda.time.DateTimeZone;

import java.time.Instant;
import java.time.LocalDateTime;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.time.ZonedDateTime;
import java.time.format.DateTimeFormatter;
import java.util.List;
import java.util.function.Consumer;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

import static com.google.common.base.Preconditions.checkArgument;
import static io.trino.spi.StandardErrorCode.NUMERIC_VALUE_OUT_OF_RANGE;
import static io.trino.spi.type.DateTimeEncoding.packTimeWithTimeZone;
import static io.trino.spi.type.DateTimeEncoding.unpackMillisUtc;
import static io.trino.spi.type.DateTimeEncoding.unpackZoneKey;
import static io.trino.spi.type.TimeZoneKey.getTimeZoneKey;
import static io.trino.spi.type.TimestampType.MAX_SHORT_PRECISION;
import static io.trino.spi.type.Timestamps.MICROSECONDS_PER_MILLISECOND;
import static io.trino.spi.type.Timestamps.MICROSECONDS_PER_SECOND;
import static io.trino.spi.type.Timestamps.MILLISECONDS_PER_DAY;
import static io.trino.spi.type.Timestamps.MILLISECONDS_PER_SECOND;
import static io.trino.spi.type.Timestamps.NANOSECONDS_PER_MICROSECOND;
import static io.trino.spi.type.Timestamps.NANOSECONDS_PER_MILLISECOND;
import static io.trino.spi.type.Timestamps.NANOSECONDS_PER_MINUTE;
import static io.trino.spi.type.Timestamps.NANOSECONDS_PER_SECOND;
import static io.trino.spi.type.Timestamps.PICOSECONDS_PER_MICROSECOND;
import static io.trino.spi.type.Timestamps.PICOSECONDS_PER_MILLISECOND;
import static io.trino.spi.type.Timestamps.PICOSECONDS_PER_NANOSECOND;
import static io.trino.spi.type.Timestamps.PICOSECONDS_PER_SECOND;
import static io.trino.spi.type.Timestamps.round;
import static io.trino.spi.type.Timestamps.roundDiv;
import static java.lang.Math.addExact;
import static java.lang.Math.floorMod;
import static java.lang.Math.min;
import static java.lang.Math.multiplyExact;
import static java.lang.String.format;
import static java.time.ZoneOffset.UTC;

public final class DateTimes
{
    public static final Pattern DATETIME_PATTERN = Pattern.compile(
            "(?<year>[-+]?\\d{4,})-(?<month>\\d{1,2})-(?<day>\\d{1,2})" +
                    "( (?:(?<hour>\\d{1,2}):(?<minute>\\d{1,2})(?::(?<second>\\d{1,2})(?:\\.(?<fraction>\\d+))?)?)?" +
                    "\\s*(?<timezone>.+)?)?");
    private static final String TIMESTAMP_FORMATTER_PATTERN = "uuuu-MM-dd HH:mm:ss";

    /**
     * The fields of a date and time with no time zone, read straight from the bytes.
     * <p>
     * The fields are not validated, exactly as {@link #DATETIME_PATTERN} does not validate the groups
     * it captures. The caller reports an invalid date the way it always has, when it builds the date
     * and time from them.
     */
    public record PlainDateTime(int year, int month, int day, int hour, int minute, int second, long fractionValue, int fractionPrecision) {}

    /**
     * Parses {@code yyyy-MM-dd[ HH:mm[:ss[.fraction]]]}, the shape a timestamp almost always has,
     * straight from the bytes.
     * <p>
     * Returns null for everything else, including a signed year, a time zone, and any spacing the
     * shape above does not cover, so that the caller falls back to {@link #DATETIME_PATTERN}, which
     * accepts all of it.
     */
    public static PlainDateTime parsePlainDateTime(Slice value)
    {
        int length = value.length();
        int index = 0;

        int yearEnd = digitsEnd(value, index, length);
        int yearDigits = yearEnd - index;
        // the pattern accepts any number of year digits, but more than nine cannot be a year
        if (yearDigits < 4 || yearDigits > 9) {
            return null;
        }
        int year = parseDigits(value, index, yearEnd);
        index = yearEnd;

        if (index == length || value.getByte(index) != '-') {
            return null;
        }
        index++;

        int monthEnd = digitsEnd(value, index, min(index + 2, length));
        if (monthEnd == index) {
            return null;
        }
        int month = parseDigits(value, index, monthEnd);
        index = monthEnd;

        if (index == length || value.getByte(index) != '-') {
            return null;
        }
        index++;

        int dayEnd = digitsEnd(value, index, min(index + 2, length));
        if (dayEnd == index) {
            return null;
        }
        int day = parseDigits(value, index, dayEnd);
        index = dayEnd;

        int hour = 0;
        int minute = 0;
        int second = 0;
        long fractionValue = 0;
        int fractionPrecision = 0;

        if (index != length) {
            if (value.getByte(index) != ' ') {
                return null;
            }
            index++;

            int hourEnd = digitsEnd(value, index, min(index + 2, length));
            if (hourEnd == index) {
                return null;
            }
            hour = parseDigits(value, index, hourEnd);
            index = hourEnd;

            if (index == length || value.getByte(index) != ':') {
                return null;
            }
            index++;

            int minuteEnd = digitsEnd(value, index, min(index + 2, length));
            if (minuteEnd == index) {
                return null;
            }
            minute = parseDigits(value, index, minuteEnd);
            index = minuteEnd;

            if (index != length) {
                if (value.getByte(index) != ':') {
                    return null;
                }
                index++;

                int secondEnd = digitsEnd(value, index, min(index + 2, length));
                if (secondEnd == index) {
                    return null;
                }
                second = parseDigits(value, index, secondEnd);
                index = secondEnd;

                if (index != length) {
                    if (value.getByte(index) != '.') {
                        return null;
                    }
                    index++;

                    int fractionEnd = digitsEnd(value, index, length);
                    // anything left over is a time zone, which the pattern handles
                    if (fractionEnd == index || fractionEnd != length) {
                        return null;
                    }
                    fractionPrecision = fractionEnd - index;
                    // the pattern based path cuts a longer fraction
                    if (fractionPrecision > MAX_FRACTION_DIGITS) {
                        return null;
                    }
                    fractionValue = parseLongDigits(value, index, fractionEnd);
                }
            }
        }

        return new PlainDateTime(year, month, day, hour, minute, second, fractionValue, fractionPrecision);
    }

    private static int digitsEnd(Slice value, int start, int end)
    {
        int index = start;
        while (index < end && isDigit(value.getByte(index))) {
            index++;
        }
        return index;
    }

    private static boolean isDigit(byte value)
    {
        return value >= '0' && value <= '9';
    }

    private static int parseDigits(Slice value, int start, int end)
    {
        int result = 0;
        for (int index = start; index < end; index++) {
            result = (result * 10) + (value.getByte(index) - '0');
        }
        return result;
    }

    private static long parseLongDigits(Slice value, int start, int end)
    {
        long result = 0;
        for (int index = start; index < end; index++) {
            result = (result * 10) + (value.getByte(index) - '0');
        }
        return result;
    }

    public static final Pattern TIME_PATTERN = Pattern.compile(
            "(?<hour>\\d{1,2}):(?<minute>\\d{1,2})(?::(?<second>\\d{1,2})(?:\\.(?<fraction>\\d+))?)?" +
                    "\\s*((?<sign>[+-])(?<offsetHour>\\d\\d):(?<offsetMinute>\\d\\d))?");

    // half up rounding to at most 12 digits depends only on the next digit, so digits past these cannot change a rounded fraction
    private static final int MAX_FRACTION_DIGITS = 18;

    private static final long[] POWERS_OF_TEN = {
            1L,
            10L,
            100L,
            1000L,
            10_000L,
            100_000L,
            1_000_000L,
            10_000_000L,
            100_000_000L,
            1_000_000_000L,
            10_000_000_000L,
            100_000_000_000L,
            1000_000_000_000L,
            10_000_000_000_000L,
            100_000_000_000_000L,
            1_000_000_000_000_000L,
            10_000_000_000_000_000L,
            100_000_000_000_000_000L,
            1_000_000_000_000_000_000L,
    };

    public static final long NANOSECONDS_PER_HOUR = NANOSECONDS_PER_MINUTE * 60;
    public static final long HOURS_PER_DAY = 24;

    private DateTimes() {}

    /// Returns `epochDay` unchanged, or fails if it is outside the range of the DATE type.
    public static long checkDateRange(long epochDay)
    {
        if (epochDay != (int) epochDay) {
            throw new TrinoException(NUMERIC_VALUE_OUT_OF_RANGE, "Date out of range");
        }
        return epochDay;
    }

    public static long scaleEpochMicrosToMillis(long value)
    {
        return Math.floorDiv(value, MICROSECONDS_PER_MILLISECOND);
    }

    public static long scaleEpochMillisToSeconds(long epochMillis)
    {
        return Math.floorDiv(epochMillis, MILLISECONDS_PER_SECOND);
    }

    public static long scaleEpochMicrosToSeconds(long epochMicros)
    {
        return Math.floorDiv(epochMicros, MICROSECONDS_PER_SECOND);
    }

    public static long scaleEpochMillisToMicros(long epochMillis)
    {
        return multiplyExact(epochMillis, MICROSECONDS_PER_MILLISECOND);
    }

    public static int getMicrosOfSecond(long epochMicros)
    {
        return floorMod(epochMicros, MICROSECONDS_PER_SECOND);
    }

    public static int getMillisOfSecond(long epochMillis)
    {
        return floorMod(epochMillis, MILLISECONDS_PER_SECOND);
    }

    public static int getMicrosOfMilli(long epochMicros)
    {
        return floorMod(epochMicros, MICROSECONDS_PER_MILLISECOND);
    }

    public static long toEpochMicros(long epochMillis, int picosOfMilli)
    {
        return scaleEpochMillisToMicros(epochMillis) + picosOfMilli / 1_000_000;
    }

    public static long roundToNearest(long value, long bound)
    {
        return roundDiv(value, bound) * bound;
    }

    /// Returns at most the first 18 digits of a fraction, which always fit in a `long`,
    /// and which give the same result as the whole fraction when it is rounded to a timestamp precision.
    public static String truncateFraction(String fraction)
    {
        if (fraction.length() <= MAX_FRACTION_DIGITS) {
            return fraction;
        }
        return fraction.substring(0, MAX_FRACTION_DIGITS);
    }

    public static long scaleFactor(int fromPrecision, int toPrecision)
    {
        if (fromPrecision > toPrecision) {
            throw new IllegalArgumentException("fromPrecision must be <= toPrecision");
        }

        return POWERS_OF_TEN[toPrecision - fromPrecision];
    }

    /**
     * Rescales a value of the given precision to another precision by adding 0s or truncating.
     */
    public static long rescale(long value, int fromPrecision, int toPrecision)
    {
        if (fromPrecision <= toPrecision) {
            value *= scaleFactor(fromPrecision, toPrecision);
        }
        else {
            value /= scaleFactor(toPrecision, fromPrecision);
        }

        return value;
    }

    public static long rescaleWithRounding(long value, int fromPrecision, int toPrecision)
    {
        value = round(value, fromPrecision - toPrecision);
        value = rescale(value, fromPrecision, toPrecision);
        return value;
    }

    public static boolean timestampHasTimeZone(String value)
    {
        Matcher matcher = DATETIME_PATTERN.matcher(value);
        if (!matcher.matches()) {
            throw new IllegalArgumentException(format("Invalid TIMESTAMP '%s'", value));
        }

        return matcher.group("timezone") != null;
    }

    public static int extractTimestampPrecision(String value)
    {
        Matcher matcher = DATETIME_PATTERN.matcher(value);
        if (!matcher.matches()) {
            throw new IllegalArgumentException(format("Invalid TIMESTAMP '%s'", value));
        }

        String fraction = matcher.group("fraction");
        if (fraction == null) {
            return 0;
        }

        return fraction.length();
    }

    public static LocalDateTime toLocalDateTime(TimestampType type, Block block, int position)
    {
        int precision = type.getPrecision();

        long epochMicros;
        int picosOfMicro = 0;
        if (precision <= MAX_SHORT_PRECISION) {
            epochMicros = type.getLong(block, position);
        }
        else {
            LongTimestamp timestamp = (LongTimestamp) type.getObject(block, position);
            epochMicros = timestamp.getEpochMicros();
            picosOfMicro = timestamp.getPicosOfMicro();
        }

        long epochSecond = scaleEpochMicrosToSeconds(epochMicros);
        int nanoFraction = getMicrosOfSecond(epochMicros) * NANOSECONDS_PER_MICROSECOND + (int) (roundToNearest(picosOfMicro, PICOSECONDS_PER_NANOSECOND) / PICOSECONDS_PER_NANOSECOND);

        Instant instant = Instant.ofEpochSecond(epochSecond, nanoFraction);
        return LocalDateTime.ofInstant(instant, UTC);
    }

    public static ZonedDateTime toZonedDateTime(TimestampWithTimeZoneType type, Block block, int position)
    {
        int precision = type.getPrecision();

        long epochMillis;
        int picosOfMilli = 0;
        ZoneId zoneId;
        if (precision <= TimestampWithTimeZoneType.MAX_SHORT_PRECISION) {
            long packedEpochMillis = type.getLong(block, position);
            epochMillis = unpackMillisUtc(packedEpochMillis);
            zoneId = unpackZoneKey(packedEpochMillis).getZoneId();
        }
        else {
            LongTimestampWithTimeZone timestamp = (LongTimestampWithTimeZone) type.getObject(block, position);
            epochMillis = timestamp.getEpochMillis();
            picosOfMilli = timestamp.getPicosOfMilli();
            zoneId = getTimeZoneKey(timestamp.getTimeZoneKey()).getZoneId();
        }

        long epochSecond = scaleEpochMillisToSeconds(epochMillis);
        int nanoFraction = getMillisOfSecond(epochMillis) * NANOSECONDS_PER_MILLISECOND + (int) (roundToNearest(picosOfMilli, PICOSECONDS_PER_NANOSECOND) / PICOSECONDS_PER_NANOSECOND);

        return Instant.ofEpochSecond(epochSecond, nanoFraction).atZone(zoneId);
    }

    /**
     * Formats a timestamp of the given precision. This method doesn't do any rounding, so it's expected that the
     * combination of [epochMicros, picosSecond] is already rounded to the provided precision if necessary
     */
    public static String formatTimestamp(int precision, long epochMicros, int picosOfMicro, ZoneId zoneId)
    {
        checkArgument(picosOfMicro >= 0 && picosOfMicro < PICOSECONDS_PER_MICROSECOND, "picosOfMicro is out of range [0, 1_000_000]");
        return Timestamps.formatTimestampInZone(precision, epochMicros, picosOfMicro, zoneId);
    }

    /**
     * Formats a timestamp of the given precision. This method doesn't do any rounding, so it's expected that the
     * combination of [epochMicros, picosSecond] is already rounded to the provided precision if necessary
     */
    public static String formatTimestamp(int precision, long epochMicros, int picosOfMicro, ZoneId zoneId, DateTimeFormatter yearToSecondFormatter)
    {
        checkArgument(picosOfMicro >= 0 && picosOfMicro < PICOSECONDS_PER_MICROSECOND, "picosOfMicro is out of range [0, 1_000_000]");

        Instant instant = Instant.ofEpochSecond(scaleEpochMicrosToSeconds(epochMicros));
        LocalDateTime dateTime = LocalDateTime.ofInstant(instant, zoneId);
        long picoFraction = ((long) getMicrosOfSecond(epochMicros)) * PICOSECONDS_PER_MICROSECOND + picosOfMicro;

        StringBuilder builder = new StringBuilder(estimateTimestampFormatLength(precision));
        formatTimestampIntoBuilder(builder, precision, dateTime, picoFraction, yearToSecondFormatter);
        return builder.toString();
    }

    public static String formatTimestampWithTimeZone(int precision, long epochMillis, int picosOfMilli, ZoneId zoneId)
    {
        return Timestamps.formatTimestampWithTimeZone(precision, epochMillis, picosOfMilli, zoneId);
    }

    private static int estimateTimestampFormatLength(int precision)
    {
        return TIMESTAMP_FORMATTER_PATTERN.length() + (precision == 0 ? 0 : precision + 1);
    }

    public static String formatTimestamp(int precision, LocalDateTime dateTime, long picoFraction, DateTimeFormatter yearToSecondFormatter, Consumer<StringBuilder> zoneIdFormatter)
    {
        StringBuilder builder = new StringBuilder();
        formatTimestampIntoBuilder(builder, precision, dateTime, picoFraction, yearToSecondFormatter);
        zoneIdFormatter.accept(builder);
        return builder.toString();
    }

    private static void formatTimestampIntoBuilder(StringBuilder builder, int precision, LocalDateTime dateTime, long picoFraction, DateTimeFormatter yearToSecondFormatter)
    {
        yearToSecondFormatter.formatTo(dateTime, builder);
        if (precision > 0) {
            long scalePrecision = rescale(picoFraction, 12, precision);
            builder.append('.');
            int decimalOffset = builder.length();
            builder.setLength(decimalOffset + precision);

            for (int index = builder.length() - 1; index >= decimalOffset; index--) {
                long temp = scalePrecision / 10;
                int digit = (int) (scalePrecision - (temp * 10));
                scalePrecision = temp;
                builder.setCharAt(index, (char) ('0' + digit));
            }
        }
    }

    public static Object parseTimestamp(int precision, String value)
    {
        if (precision <= MAX_SHORT_PRECISION) {
            return parseShortTimestamp(value);
        }

        return parseLongTimestamp(value);
    }

    public static Object parseTimestampWithTimeZone(int precision, String value)
    {
        if (precision <= TimestampWithTimeZoneType.MAX_SHORT_PRECISION) {
            return parseShortTimestampWithTimeZone(value);
        }

        return parseLongTimestampWithTimeZone(value);
    }

    private static long parseShortTimestamp(String value)
    {
        Matcher matcher = DATETIME_PATTERN.matcher(value);
        if (!matcher.matches() || matcher.group("timezone") != null) {
            throw new IllegalArgumentException("Invalid TIMESTAMP: " + value);
        }

        String year = matcher.group("year");
        String month = matcher.group("month");
        String day = matcher.group("day");
        String hour = matcher.group("hour");
        String minute = matcher.group("minute");
        String second = matcher.group("second");
        String fraction = matcher.group("fraction");

        long epochSecond = toEpochSecond(year, month, day, hour, minute, second, UTC);

        int precision = 0;
        long fractionValue = 0;
        if (fraction != null) {
            precision = fraction.length();
            fractionValue = Long.parseLong(fraction);
        }

        if (precision > MAX_SHORT_PRECISION) {
            throw new IllegalArgumentException(format("Cannot parse '%s' as short timestamp. Max allowed precision = %s", value, MAX_SHORT_PRECISION));
        }

        // scale to micros
        return toEpochMicros(epochSecond, rescale(fractionValue, precision, 6));
    }

    private static LongTimestamp parseLongTimestamp(String value)
    {
        Matcher matcher = DATETIME_PATTERN.matcher(value);
        if (!matcher.matches() || matcher.group("timezone") != null) {
            throw new IllegalArgumentException("Invalid TIMESTAMP: " + value);
        }

        String year = matcher.group("year");
        String month = matcher.group("month");
        String day = matcher.group("day");
        String hour = matcher.group("hour");
        String minute = matcher.group("minute");
        String second = matcher.group("second");
        String fraction = matcher.group("fraction");

        if (fraction == null || fraction.length() <= MAX_SHORT_PRECISION) {
            throw new IllegalArgumentException(format("Cannot parse '%s' as long timestamp. Precision must be in the range [%s, %s]", value, MAX_SHORT_PRECISION + 1, TimestampType.MAX_PRECISION));
        }

        int precision = fraction.length();
        long epochSecond = toEpochSecond(year, month, day, hour, minute, second, UTC);
        long picoFraction = rescale(Long.parseLong(fraction), precision, 12);

        return longTimestamp(epochSecond, picoFraction);
    }

    private static long parseShortTimestampWithTimeZone(String value)
    {
        Matcher matcher = DATETIME_PATTERN.matcher(value);
        if (!matcher.matches() || matcher.group("timezone") == null) {
            throw new IllegalArgumentException("Invalid TIMESTAMP WITH TIME ZONE: " + value);
        }

        String year = matcher.group("year");
        String month = matcher.group("month");
        String day = matcher.group("day");
        String hour = matcher.group("hour");
        String minute = matcher.group("minute");
        String second = matcher.group("second");
        String fraction = matcher.group("fraction");
        String timezone = matcher.group("timezone");

        ZoneId zoneId = ZoneId.of(timezone);
        long epochSecond = toEpochSecond(year, month, day, hour, minute, second, zoneId);

        int precision = 0;
        long fractionValue = 0;
        if (fraction != null) {
            precision = fraction.length();
            fractionValue = Long.parseLong(fraction);
        }

        if (precision > MAX_SHORT_PRECISION) {
            throw new IllegalArgumentException(format("Cannot parse '%s' as short timestamp. Max allowed precision = %s", value, MAX_SHORT_PRECISION));
        }

        long epochMillis = toEpochMillis(epochSecond, rescale(fractionValue, precision, 3));

        return DateTimeEncoding.packDateTimeWithZone(epochMillis, timezone);
    }

    private static LongTimestampWithTimeZone parseLongTimestampWithTimeZone(String value)
    {
        Matcher matcher = DATETIME_PATTERN.matcher(value);
        if (!matcher.matches() || matcher.group("timezone") == null) {
            throw new IllegalArgumentException("Invalid TIMESTAMP: " + value);
        }

        String year = matcher.group("year");
        String month = matcher.group("month");
        String day = matcher.group("day");
        String hour = matcher.group("hour");
        String minute = matcher.group("minute");
        String second = matcher.group("second");
        String fraction = matcher.group("fraction");
        String timezone = matcher.group("timezone");

        if (fraction == null || fraction.length() <= TimestampWithTimeZoneType.MAX_SHORT_PRECISION) {
            throw new IllegalArgumentException(format("Cannot parse '%s' as long timestamp. Precision must be in the range [%s, %s]", value, TimestampWithTimeZoneType.MAX_SHORT_PRECISION + 1, TimestampWithTimeZoneType.MAX_PRECISION));
        }

        ZoneId zoneId = ZoneId.of(timezone);
        long epochSecond = toEpochSecond(year, month, day, hour, minute, second, zoneId);

        return LongTimestampWithTimeZone.fromEpochSecondsAndFraction(epochSecond, rescale(Long.parseLong(fraction), fraction.length(), 12), getTimeZoneKey(timezone));
    }

    private static long toEpochSecond(String year, String month, String day, String hour, String minute, String second, ZoneId zoneId)
    {
        LocalDateTime timestamp = LocalDateTime.of(
                Integer.parseInt(year),
                Integer.parseInt(month),
                Integer.parseInt(day),
                hour == null ? 0 : Integer.parseInt(hour),
                minute == null ? 0 : Integer.parseInt(minute),
                second == null ? 0 : Integer.parseInt(second),
                0);

        List<ZoneOffset> offsets = zoneId.getRules().getValidOffsets(timestamp);
        if (offsets.isEmpty()) {
            throw new IllegalArgumentException("Invalid TIMESTAMP due to daylight savings transition");
        }

        return timestamp.toEpochSecond(offsets.getFirst());
    }

    public static boolean timeHasTimeZone(String value)
    {
        Matcher matcher = TIME_PATTERN.matcher(value);
        if (!matcher.matches()) {
            throw new IllegalArgumentException(format("Invalid TIME '%s'", value));
        }

        return matcher.group("offsetHour") != null && matcher.group("offsetMinute") != null;
    }

    public static int extractTimePrecision(String value)
    {
        Matcher matcher = TIME_PATTERN.matcher(value);
        if (!matcher.matches()) {
            throw new IllegalArgumentException(format("Invalid TIME '%s'", value));
        }

        String fraction = matcher.group("fraction");
        if (fraction == null) {
            return 0;
        }

        return fraction.length();
    }

    public static long parseTime(String value)
    {
        Matcher matcher = TIME_PATTERN.matcher(value);
        if (!matcher.matches() || matcher.group("offsetHour") != null || matcher.group("offsetMinute") != null) {
            throw new IllegalArgumentException("Invalid TIME: " + value);
        }

        int hour = Integer.parseInt(matcher.group("hour"));
        int minute = Integer.parseInt(matcher.group("minute"));
        int second = matcher.group("second") == null ? 0 : Integer.parseInt(matcher.group("second"));

        if (hour > 23 || minute > 59 || second > 59) {
            throw new IllegalArgumentException("Invalid TIME: " + value);
        }

        int precision = 0;
        String fraction = matcher.group("fraction");
        long fractionValue = 0;
        if (fraction != null) {
            precision = fraction.length();
            fractionValue = Long.parseLong(fraction);
        }

        if (precision > TimeType.MAX_PRECISION) {
            throw new IllegalArgumentException("Invalid TIME: " + value);
        }

        return (((hour * 60L) + minute) * 60 + second) * PICOSECONDS_PER_SECOND + rescale(fractionValue, precision, 12);
    }

    public static Object parseTimeWithTimeZone(int precision, String value)
    {
        if (precision <= TimeWithTimeZoneType.MAX_SHORT_PRECISION) {
            return parseShortTimeWithTimeZone(value);
        }

        return parseLongTimeWithTimeZone(value);
    }

    public static long parseShortTimeWithTimeZone(String value)
    {
        Matcher matcher = TIME_PATTERN.matcher(value);
        if (!matcher.matches() || matcher.group("offsetHour") == null || matcher.group("offsetMinute") == null) {
            throw new IllegalArgumentException("Invalid TIME WITH TIME ZONE: " + value);
        }

        int hour = Integer.parseInt(matcher.group("hour"));
        int minute = Integer.parseInt(matcher.group("minute"));
        int second = matcher.group("second") == null ? 0 : Integer.parseInt(matcher.group("second"));
        int offsetSign = matcher.group("sign").equals("+") ? 1 : -1;
        int offsetHour = Integer.parseInt(matcher.group("offsetHour"));
        int offsetMinute = Integer.parseInt(matcher.group("offsetMinute"));

        if (hour > 23 || minute > 59 || second > 59 || !isValidOffset(offsetHour, offsetMinute)) {
            throw new IllegalArgumentException("Invalid TIME WITH TIME ZONE: " + value);
        }

        int precision = 0;
        String fraction = matcher.group("fraction");
        long fractionValue = 0;
        if (fraction != null) {
            precision = fraction.length();
            fractionValue = Long.parseLong(fraction);
        }

        long nanos = (((hour * 60L) + minute) * 60 + second) * NANOSECONDS_PER_SECOND + rescale(fractionValue, precision, 9);
        return packTimeWithTimeZone(nanos, calculateOffsetMinutes(offsetSign, offsetHour, offsetMinute));
    }

    public static LongTimeWithTimeZone parseLongTimeWithTimeZone(String value)
    {
        Matcher matcher = TIME_PATTERN.matcher(value);
        if (!matcher.matches() || matcher.group("offsetHour") == null || matcher.group("offsetMinute") == null) {
            throw new IllegalArgumentException("Invalid TIME WITH TIME ZONE: " + value);
        }

        int hour = Integer.parseInt(matcher.group("hour"));
        int minute = Integer.parseInt(matcher.group("minute"));
        int second = matcher.group("second") == null ? 0 : Integer.parseInt(matcher.group("second"));
        int offsetSign = matcher.group("sign").equals("+") ? 1 : -1;
        int offsetHour = Integer.parseInt(matcher.group("offsetHour"));
        int offsetMinute = Integer.parseInt(matcher.group("offsetMinute"));

        if (hour > 23 || minute > 59 || second > 59 || !isValidOffset(offsetHour, offsetMinute)) {
            throw new IllegalArgumentException("Invalid TIME WITH TIME ZONE: " + value);
        }

        int precision = 0;
        String fraction = matcher.group("fraction");
        long fractionValue = 0;
        if (fraction != null) {
            precision = fraction.length();
            fractionValue = Long.parseLong(fraction);
        }

        long picos = (((hour * 60L) + minute) * 60 + second) * PICOSECONDS_PER_SECOND + rescale(fractionValue, precision, 12);
        return new LongTimeWithTimeZone(picos, calculateOffsetMinutes(offsetSign, offsetHour, offsetMinute));
    }

    public static LongTimestamp longTimestamp(LocalDateTime dateTime)
    {
        return longTimestamp(dateTime.toEpochSecond(ZoneOffset.UTC), dateTime.getNano() * (long) PICOSECONDS_PER_NANOSECOND);
    }

    /// @throws IllegalArgumentException when the result does not fit in a `long`, the same as
    ///         [DateTimeEncoding#packDateTimeWithZone] throws for a value outside of its narrower range
    public static long toEpochMillis(long epochSecond, long millisOfSecond)
    {
        try {
            return addExact(multiplyExact(epochSecond, MILLISECONDS_PER_SECOND), millisOfSecond);
        }
        catch (ArithmeticException e) {
            throw new IllegalArgumentException("Millis overflow: epochSecond=%s, millisOfSecond=%s".formatted(epochSecond, millisOfSecond), e);
        }
    }

    /// `epochSecond * MICROSECONDS_PER_SECOND + microsOfSecond`, failing only when the sum overflows.
    /// In the earliest representable second the product alone is below `Long.MIN_VALUE`.
    public static long toEpochMicros(long epochSecond, long microsOfSecond)
    {
        if (epochSecond < 0) {
            return addExact(multiplyExact(epochSecond + 1, MICROSECONDS_PER_SECOND), microsOfSecond - MICROSECONDS_PER_SECOND);
        }
        return addExact(multiplyExact(epochSecond, MICROSECONDS_PER_SECOND), microsOfSecond);
    }

    public static LongTimestamp longTimestamp(long epochSecond, long fractionInPicos)
    {
        return new LongTimestamp(
                toEpochMicros(epochSecond, fractionInPicos / PICOSECONDS_PER_MICROSECOND),
                (int) (fractionInPicos % PICOSECONDS_PER_MICROSECOND));
    }

    public static LongTimestampWithTimeZone longTimestampWithTimeZone(long precision, Instant start, TimeZoneKey timeZoneKey)
    {
        checkArgument(precision <= TimestampWithTimeZoneType.MAX_PRECISION, "Precision is out of range");

        long epochMilli = start.toEpochMilli();
        int picosOfMilli = (int) round((start.getNano() % NANOSECONDS_PER_MILLISECOND) * (long) PICOSECONDS_PER_NANOSECOND, (int) (TimestampWithTimeZoneType.MAX_PRECISION - precision));
        if (picosOfMilli == PICOSECONDS_PER_MILLISECOND) {
            epochMilli++;
            picosOfMilli = 0;
        }
        return LongTimestampWithTimeZone.fromEpochMillisAndFraction(epochMilli, picosOfMilli, timeZoneKey);
    }

    public static LongTimestampWithTimeZone longTimestampWithTimeZone(long epochSecond, long fractionInPicos, ZoneId zoneId)
    {
        return LongTimestampWithTimeZone.fromEpochMillisAndFraction(
                toEpochMillis(epochSecond, fractionInPicos / PICOSECONDS_PER_MILLISECOND),
                (int) (fractionInPicos % PICOSECONDS_PER_MILLISECOND),
                getTimeZoneKey(zoneId.getId()));
    }

    public static long roundToEpochMillis(LongTimestampWithTimeZone timestamp)
    {
        long epochMillis = timestamp.getEpochMillis();
        if (roundToNearest(timestamp.getPicosOfMilli(), PICOSECONDS_PER_MILLISECOND) == PICOSECONDS_PER_MILLISECOND) {
            epochMillis++;
        }
        return epochMillis;
    }

    public static int calculateOffsetMinutes(int sign, int offsetHour, int offsetMinute)
    {
        return sign * (offsetHour * 60 + offsetMinute);
    }

    public static int getOffsetMinutes(Instant instant, TimeZoneKey zoneKey)
    {
        return zoneKey
                .getZoneId()
                .getRules()
                .getOffset(instant)
                .getTotalSeconds() / 60;
    }

    /// Returns the instant at which the wall clock in `zone` shows `localMillis`.
    /// An ambiguous local time resolves to the earlier instant, like in a `TIMESTAMP WITH TIME ZONE` literal.
    /// A local time in a gap is shifted forward by the gap length.
    public static long localMillisToUtc(DateTimeZone zone, long localMillis)
    {
        // Similar to DateTimeZone#adjustOffset(instant, false), which detects only overlaps
        // within 3 hours of the instant. This checks for an offset drop over the past two days,
        // assuming no zone raises its offset within two days before a drop (see TestDateTimes).
        long instant = zone.convertLocalToUTC(localMillis, false);
        if (zone.getOffset(instant - 2 * MILLISECONDS_PER_DAY) <= zone.getOffset(instant)) {
            return instant;
        }
        // previousTransition returns the last millisecond before the transition
        long transition = zone.previousTransition(instant + 1) + 1;
        long earlierInstant = localMillis - zone.getOffset(transition - 1);
        if (earlierInstant < transition) {
            return earlierInstant;
        }
        return instant;
    }

    public static boolean isValidOffset(int hour, int minute)
    {
        return (hour == 14 && minute == 0) ||
                (hour >= 0 && hour < 14 && minute >= 0 && minute <= 59);
    }
}
