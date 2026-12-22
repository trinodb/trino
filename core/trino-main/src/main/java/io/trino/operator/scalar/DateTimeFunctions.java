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
package io.trino.operator.scalar;

import io.airlift.concurrent.ThreadLocalCache;
import io.airlift.slice.Slice;
import io.airlift.units.Duration;
import io.trino.operator.scalar.preimage.DateTruncPreimage;
import io.trino.operator.scalar.preimage.YearDatePreimage;
import io.trino.operator.scalar.timestamptz.CurrentTimestamp;
import io.trino.spi.TrinoException;
import io.trino.spi.connector.ConnectorSession;
import io.trino.spi.function.ConstantArgument;
import io.trino.spi.function.Description;
import io.trino.spi.function.FunctionPreimage;
import io.trino.spi.function.LiteralParameter;
import io.trino.spi.function.LiteralParameters;
import io.trino.spi.function.PartialEvaluation;
import io.trino.spi.function.PartialEvaluationResult;
import io.trino.spi.function.PartialEvaluator;
import io.trino.spi.function.ScalarFunction;
import io.trino.spi.function.SqlType;
import io.trino.spi.type.DateType;
import io.trino.spi.type.Int128;
import io.trino.spi.type.LongTimestampWithTimeZone;
import io.trino.spi.type.StandardTypes;
import io.trino.spi.type.TimeType;
import io.trino.spi.type.TimeWithTimeZoneType;
import io.trino.spi.type.TimeZoneKey;
import io.trino.spi.type.TimestampType;
import io.trino.spi.type.TimestampWithTimeZoneType;
import io.trino.spi.type.Type;
import io.trino.type.DateTimes;
import io.trino.type.LongInterval;
import io.trino.util.DateTimeUtils;
import io.trino.util.FastDate;
import org.joda.time.DateTime;
import org.joda.time.DateTimeField;
import org.joda.time.Days;
import org.joda.time.LocalDate;
import org.joda.time.chrono.ISOChronology;
import org.joda.time.format.DateTimeFormat;
import org.joda.time.format.DateTimeFormatter;
import org.joda.time.format.DateTimeFormatterBuilder;
import org.joda.time.format.ISODateTimeFormat;

import java.math.BigInteger;
import java.time.DateTimeException;
import java.time.LocalDateTime;
import java.time.ZonedDateTime;
import java.time.format.DateTimeParseException;
import java.time.temporal.TemporalAccessor;
import java.util.Locale;
import java.util.Optional;
import java.util.function.Function;
import java.util.function.Predicate;

import static io.airlift.slice.Slices.utf8Slice;
import static io.trino.operator.scalar.QuarterOfYearDateTimeField.QUARTER_OF_YEAR;
import static io.trino.spi.StandardErrorCode.INVALID_FUNCTION_ARGUMENT;
import static io.trino.spi.StandardErrorCode.NUMERIC_VALUE_OUT_OF_RANGE;
import static io.trino.spi.type.DateTimeEncoding.packDateTimeWithZone;
import static io.trino.spi.type.Int128Math.rescale;
import static io.trino.spi.type.TimeZoneKey.getTimeZoneKey;
import static io.trino.spi.type.TimeZoneKey.getTimeZoneKeyForOffset;
import static io.trino.spi.type.Timestamps.MILLISECONDS_PER_DAY;
import static io.trino.spi.type.Timestamps.MILLISECONDS_PER_SECOND;
import static io.trino.spi.type.Timestamps.NANOSECONDS_PER_SECOND;
import static io.trino.spi.type.Timestamps.PICOSECONDS_PER_NANOSECOND;
import static io.trino.spi.type.Timestamps.PICOSECONDS_PER_SECOND;
import static io.trino.type.DateTimes.scaleEpochMillisToMicros;
import static io.trino.util.DateTimeZoneIndex.getChronology;
import static io.trino.util.DateTimeZoneIndex.packDateTimeWithZone;
import static java.lang.Math.abs;
import static java.lang.Math.floorDiv;
import static java.lang.Math.floorMod;
import static java.lang.String.format;
import static java.nio.charset.StandardCharsets.US_ASCII;
import static java.util.concurrent.TimeUnit.DAYS;
import static java.util.concurrent.TimeUnit.MILLISECONDS;

public final class DateTimeFunctions
{
    private static final ThreadLocalCache<Slice, DateTimeFormatter> DATETIME_FORMATTER_CACHE =
            new ThreadLocalCache<>(100, DateTimeFunctions::createMySqlDateTimeFormatter);

    private static final ISOChronology UTC_CHRONOLOGY = ISOChronology.getInstanceUTC();
    private static final int PIVOT_YEAR = 2020; // yy = 70 will correspond to 1970 but 69 to 2069
    private static final Slice ISO_8601_DATE_FORMAT = utf8Slice("%Y-%m-%d");
    private static final DateTimeFieldProvider[] DATE_FIELDS = {
            new DateTimeFieldProvider("day", ISOChronology::dayOfMonth),
            new DateTimeFieldProvider("week", ISOChronology::weekOfWeekyear),
            new DateTimeFieldProvider("month", ISOChronology::monthOfYear),
            new DateTimeFieldProvider("quarter", QUARTER_OF_YEAR::getField),
            new DateTimeFieldProvider("year", ISOChronology::year),
    };
    private static final DateTimeFieldProvider[] TIMESTAMP_FIELDS = {
            new DateTimeFieldProvider("millisecond", ISOChronology::millisOfSecond),
            new DateTimeFieldProvider("second", ISOChronology::secondOfMinute),
            new DateTimeFieldProvider("minute", ISOChronology::minuteOfHour),
            new DateTimeFieldProvider("hour", ISOChronology::hourOfDay),
            new DateTimeFieldProvider("day", ISOChronology::dayOfMonth),
            new DateTimeFieldProvider("week", ISOChronology::weekOfWeekyear),
            new DateTimeFieldProvider("month", ISOChronology::monthOfYear),
            new DateTimeFieldProvider("quarter", QUARTER_OF_YEAR::getField),
            new DateTimeFieldProvider("year", ISOChronology::year),
    };

    private DateTimeFunctions() {}

    @ScalarFunction(neverFails = true)
    @Description("Current timestamp with time zone")
    @SqlType("timestamp(3) with time zone")
    public static long now(ConnectorSession session)
    {
        return CurrentTimestamp.shortTimestamp(3, session, null);
    }

    @Description("Current date")
    @ScalarFunction(neverFails = true)
    @SqlType(StandardTypes.DATE)
    public static long currentDate(ConnectorSession session)
    {
        ISOChronology chronology = getChronology(session.getTimeZoneKey());

        // It is ok for this method to use the Object interfaces because it is constant folded during
        // plan optimization
        LocalDate currentDate = new DateTime(session.getStart().toEpochMilli(), chronology).toLocalDate();
        return Days.daysBetween(new LocalDate(1970, 1, 1), currentDate).getDays();
    }

    @Description("Current time zone")
    @ScalarFunction(value = "current_timezone", neverFails = true)
    @SqlType(StandardTypes.VARCHAR)
    public static Slice currentTimeZone(ConnectorSession session)
    {
        return utf8Slice(session.getTimeZoneKey().getId());
    }

    @ScalarFunction("from_unixtime")
    @SqlType("timestamp(3) with time zone")
    public static long fromUnixTime(ConnectorSession session, @SqlType(StandardTypes.DOUBLE) double unixTime)
    {
        // TODO (https://github.com/trinodb/trino/issues/5781)
        try {
            return packDateTimeWithZone(unixTimeToEpochMillis(unixTime), session.getTimeZoneKey());
        }
        catch (IllegalArgumentException e) {
            throw new TrinoException(INVALID_FUNCTION_ARGUMENT, e);
        }
    }

    @ScalarFunction("from_unixtime")
    @SqlType("timestamp(3) with time zone")
    public static long fromUnixTime(@SqlType(StandardTypes.DOUBLE) double unixTime, @SqlType(StandardTypes.BIGINT) long hoursOffset, @SqlType(StandardTypes.BIGINT) long minutesOffset)
    {
        TimeZoneKey timeZoneKey;
        try {
            timeZoneKey = getTimeZoneKeyForOffset((hoursOffset * 60) + minutesOffset);
            return packDateTimeWithZone(unixTimeToEpochMillis(unixTime), timeZoneKey);
        }
        catch (IllegalArgumentException e) {
            throw new TrinoException(INVALID_FUNCTION_ARGUMENT, e);
        }
    }

    @ScalarFunction("from_unixtime")
    @PartialEvaluation
    public static final class ConstantFromUnixTimeOffset
    {
        private final TimeZoneKey timeZoneKey;

        public ConstantFromUnixTimeOffset(@ConstantArgument(1) long hoursOffset, @ConstantArgument(2) long minutesOffset)
        {
            this.timeZoneKey = getTimeZoneKeyForOffset((hoursOffset * 60) + minutesOffset);
        }

        @SqlType("timestamp(3) with time zone")
        public long fromUnixTime(@SqlType(StandardTypes.DOUBLE) double unixTime)
        {
            return packFromUnixTime(unixTime, timeZoneKey);
        }
    }

    @ScalarFunction("from_unixtime")
    @SqlType("timestamp(3) with time zone")
    public static long fromUnixTime(@SqlType(StandardTypes.DOUBLE) double unixTime, @SqlType(StandardTypes.VARCHAR) Slice zoneId)
    {
        try {
            return packDateTimeWithZone(unixTimeToEpochMillis(unixTime), getTimeZoneKey(zoneId.toStringUtf8()));
        }
        catch (IllegalArgumentException e) {
            throw new TrinoException(INVALID_FUNCTION_ARGUMENT, e);
        }
    }

    @ScalarFunction("from_unixtime")
    @PartialEvaluation
    public static final class ConstantFromUnixTimeZone
    {
        private final TimeZoneKey timeZoneKey;

        public ConstantFromUnixTimeZone(@ConstantArgument(1) Slice zoneId)
        {
            this.timeZoneKey = getTimeZoneKey(zoneId.toStringUtf8());
        }

        @SqlType("timestamp(3) with time zone")
        public long fromUnixTime(@SqlType(StandardTypes.DOUBLE) double unixTime)
        {
            return packFromUnixTime(unixTime, timeZoneKey);
        }
    }

    private static long packFromUnixTime(double unixTime, TimeZoneKey timeZoneKey)
    {
        try {
            return packDateTimeWithZone(unixTimeToEpochMillis(unixTime), timeZoneKey);
        }
        catch (IllegalArgumentException e) {
            throw new TrinoException(INVALID_FUNCTION_ARGUMENT, e);
        }
    }

    private static long unixTimeToEpochMillis(double unixTime)
    {
        double millis = unixTime * MILLISECONDS_PER_SECOND;
        if (abs(millis) >= 0x1p52) {
            // Integral and too large to pack; the saturating cast keeps it so
            return (long) millis;
        }
        // Round half away from zero, treating unixTime as a tie when it is the double nearest a half millisecond, as
        // CAST(unixTime AS decimal(p, 3)) does for all but far-future values. The exact product is within 0.5 ulp of millis
        // and a decimal that rounds to unixTime within 1.5 ulp, so away from a half millisecond, millis rounds the same.
        double floor = Math.floor(millis);
        double fraction = millis - floor;
        if (abs(fraction - 0.5) > 2 * Math.ulp(millis)) {
            return Math.round(millis);
        }
        long lowerMillis = (long) floor;
        double halfMillisecond = (2 * lowerMillis + 1) / (2.0 * MILLISECONDS_PER_SECOND);
        if (unixTime > halfMillisecond || (unixTime == halfMillisecond && unixTime > 0)) {
            return lowerMillis + 1;
        }
        return lowerMillis;
    }

    @ScalarFunction("from_unixtime_nanos")
    public static final class FromUnixtimeNanosDecimal
    {
        private FromUnixtimeNanosDecimal() {}

        @LiteralParameters({"p", "s"})
        @SqlType("timestamp(9) with time zone")
        public static LongTimestampWithTimeZone fromLong(@LiteralParameter("s") int scale, ConnectorSession session, @SqlType("decimal(p, s)") Int128 unixTimeNanos)
        {
            // TODO (https://github.com/trinodb/trino/issues/5781)
            Int128 decimal = rescale(unixTimeNanos, -scale);
            BigInteger unixTimeNanosInt = decimal.toBigInteger();
            long epochSeconds = unixTimeNanosInt.divide(BigInteger.valueOf(NANOSECONDS_PER_SECOND)).longValue();
            long nanosOfSecond = unixTimeNanosInt.remainder(BigInteger.valueOf(NANOSECONDS_PER_SECOND)).longValue();
            long picosOfSecond = nanosOfSecond * PICOSECONDS_PER_NANOSECOND;
            // simulate floorDiv and floorMod as BigInteger does not support those
            if (picosOfSecond < 0) {
                epochSeconds -= 1;
                picosOfSecond += PICOSECONDS_PER_SECOND;
            }
            try {
                return DateTimes.longTimestampWithTimeZone(epochSeconds, picosOfSecond, session.getTimeZoneKey().getZoneId());
            }
            catch (ArithmeticException e) {
                throw new TrinoException(INVALID_FUNCTION_ARGUMENT, e);
            }
        }

        @LiteralParameters({"p", "s"})
        @SqlType("timestamp(9) with time zone")
        public static LongTimestampWithTimeZone fromShort(@LiteralParameter("s") int scale, ConnectorSession session, @SqlType("decimal(p, s)") long unixTimeNanos)
        {
            // TODO (https://github.com/trinodb/trino/issues/5781)
            long roundedUnixTimeNanos = MathFunctions.Round.roundShort(scale, unixTimeNanos);
            return fromUnixtimeNanosLong(session, roundedUnixTimeNanos);
        }
    }

    @ScalarFunction("from_unixtime_nanos")
    @SqlType("timestamp(9) with time zone")
    public static LongTimestampWithTimeZone fromUnixtimeNanosLong(ConnectorSession session, @SqlType(StandardTypes.BIGINT) long unixTimeNanos)
    {
        long epochSeconds = floorDiv(unixTimeNanos, NANOSECONDS_PER_SECOND);
        long nanosOfSecond = floorMod(unixTimeNanos, NANOSECONDS_PER_SECOND);
        long picosOfSecond = nanosOfSecond * PICOSECONDS_PER_NANOSECOND;

        return DateTimes.longTimestampWithTimeZone(epochSeconds, picosOfSecond, session.getTimeZoneKey().getZoneId());
    }

    @ScalarFunction("to_iso8601")
    @SqlType("varchar(16)")
    // Standard format is YYYY-MM-DD, which gives up to 10 characters.
    // However extended notation with format ±(Y)+-MM-DD is also acceptable and as the maximum year
    // represented by 64bits timestamp is ~584944387 it may require up to 16 characters to represent a date.
    public static Slice toISO8601FromDate(@SqlType(StandardTypes.DATE) long date)
    {
        DateTimeFormatter formatter = ISODateTimeFormat.date()
                .withChronology(UTC_CHRONOLOGY);
        return utf8Slice(formatter.print(DAYS.toMillis(date)));
    }

    @ScalarFunction("from_iso8601_timestamp")
    @LiteralParameters("x")
    @SqlType("timestamp(3) with time zone")
    public static long fromISO8601Timestamp(ConnectorSession session, @SqlType("varchar(x)") Slice iso8601DateTime)
    {
        DateTimeFormatter formatter = ISODateTimeFormat.dateTimeParser()
                .withChronology(getChronology(session.getTimeZoneKey()))
                .withOffsetParsed();
        try {
            return packDateTimeWithZone(parseDateTimeHelper(formatter, iso8601DateTime.toStringUtf8()));
        }
        catch (IllegalArgumentException e) {
            throw new TrinoException(INVALID_FUNCTION_ARGUMENT, e);
        }
    }

    @ScalarFunction("from_iso8601_timestamp_nanos")
    @LiteralParameters("x")
    @SqlType("timestamp(9) with time zone")
    public static LongTimestampWithTimeZone fromIso8601TimestampNanos(ConnectorSession session, @SqlType("varchar(x)") Slice iso8601DateTime)
    {
        java.time.format.DateTimeFormatter formatter = java.time.format.DateTimeFormatter.ISO_DATE_TIME;
        String datetimeString = iso8601DateTime.toStringUtf8();

        TemporalAccessor parsedDatetime;
        try {
            parsedDatetime = formatter.parseBest(datetimeString, ZonedDateTime::from, LocalDateTime::from);
        }
        catch (DateTimeParseException e) {
            throw new TrinoException(INVALID_FUNCTION_ARGUMENT, e);
        }

        ZonedDateTime zonedDatetime = switch (parsedDatetime) {
            case ZonedDateTime value -> value;
            case LocalDateTime value -> value.atZone(session.getTimeZoneKey().getZoneId());
            default -> throw new IllegalStateException("Unexpected value: " + parsedDatetime);
        };

        long picosOfSecond = zonedDatetime.getNano() * ((long) PICOSECONDS_PER_NANOSECOND);
        TimeZoneKey zone = TimeZoneKey.getTimeZoneKey(zonedDatetime.getZone().getId());
        return LongTimestampWithTimeZone.fromEpochSecondsAndFraction(zonedDatetime.toEpochSecond(), picosOfSecond, zone);
    }

    @ScalarFunction("from_iso8601_date")
    @LiteralParameters("x")
    @SqlType(StandardTypes.DATE)
    public static long fromISO8601Date(@SqlType("varchar(x)") Slice iso8601DateTime)
    {
        DateTimeFormatter formatter = ISODateTimeFormat.dateElementParser()
                .withChronology(UTC_CHRONOLOGY);
        DateTime dateTime = parseDateTimeHelper(formatter, iso8601DateTime.toStringUtf8());
        return MILLISECONDS.toDays(dateTime.getMillis());
    }

    @Description("Truncate to the specified precision in the session timezone")
    @ScalarFunction("date_trunc")
    @SqlType(StandardTypes.DATE)
    @FunctionPreimage(DateTruncPreimage.class)
    public static long truncateDate(@SqlType(StandardTypes.VARCHAR) Slice unit, @SqlType(StandardTypes.DATE) long date)
    {
        return truncateDate(getDateField(UTC_CHRONOLOGY, unit), date);
    }

    private static long truncateDate(DateTimeField field, long date)
    {
        long millis = field.roundFloor(DAYS.toMillis(date));
        return MILLISECONDS.toDays(millis);
    }

    @ScalarFunction("date_trunc")
    @PartialEvaluation
    public record ConstantDateTrunc(DateTimeField field)
    {
        public ConstantDateTrunc(@ConstantArgument(0) Slice unit)
        {
            this(getDateField(UTC_CHRONOLOGY, unit));
        }

        @SqlType(StandardTypes.DATE)
        public long truncateDate(@SqlType(StandardTypes.DATE) long date)
        {
            return DateTimeFunctions.truncateDate(field, date);
        }
    }

    @Description("Add the specified amount of date to the given date")
    @ScalarFunction("date_add")
    @SqlType(StandardTypes.DATE)
    public static long addFieldValueDate(@SqlType(StandardTypes.VARCHAR) Slice unit, @SqlType(StandardTypes.BIGINT) long value, @SqlType(StandardTypes.DATE) long date)
    {
        return addFieldValueDate(getDateField(UTC_CHRONOLOGY, unit), value, date);
    }

    private static long addFieldValueDate(DateTimeField field, long value, long date)
    {
        try {
            long millis = field.add(DAYS.toMillis(date), value);
            return MILLISECONDS.toDays(millis);
        }
        catch (IllegalArgumentException | ArithmeticException e) {
            throw new TrinoException(INVALID_FUNCTION_ARGUMENT, e);
        }
    }

    @ScalarFunction("date_add")
    @PartialEvaluation
    public record ConstantDateAdd(DateTimeField field)
    {
        public ConstantDateAdd(@ConstantArgument(0) Slice unit)
        {
            this(getDateField(UTC_CHRONOLOGY, unit));
        }

        @PartialEvaluator
        public static Optional<PartialEvaluationResult.Identity> partiallyEvaluate(
                @ConstantArgument(0) Slice unit,
                @ConstantArgument(1) long value)
        {
            return partiallyEvaluateZeroDateAdd(unit, value, DateTimeFunctions::isValidDateUnit);
        }

        @SqlType(StandardTypes.DATE)
        public long addFieldValueDate(@SqlType(StandardTypes.BIGINT) long value, @SqlType(StandardTypes.DATE) long date)
        {
            return DateTimeFunctions.addFieldValueDate(field, value, date);
        }
    }

    @Description("Difference of the given dates in the given unit")
    @ScalarFunction("date_diff")
    @SqlType(StandardTypes.BIGINT)
    public static long diffDate(@SqlType(StandardTypes.VARCHAR) Slice unit, @SqlType(StandardTypes.DATE) long date1, @SqlType(StandardTypes.DATE) long date2)
    {
        return diffDate(getDateField(UTC_CHRONOLOGY, unit), date1, date2);
    }

    private static long diffDate(DateTimeField field, long date1, long date2)
    {
        return field.getDifferenceAsLong(DAYS.toMillis(date2), DAYS.toMillis(date1));
    }

    @ScalarFunction("date_diff")
    @PartialEvaluation(neverFails = true)
    public record ConstantDateDiff(DateTimeField field)
    {
        public ConstantDateDiff(@ConstantArgument(0) Slice unit)
        {
            this(getDateField(UTC_CHRONOLOGY, unit));
        }

        @SqlType(StandardTypes.BIGINT)
        public long diffDate(@SqlType(StandardTypes.DATE) long date1, @SqlType(StandardTypes.DATE) long date2)
        {
            return DateTimeFunctions.diffDate(field, date1, date2);
        }
    }

    public static Optional<PartialEvaluationResult.Identity> partiallyEvaluateZeroDateAdd(Slice unit, long value, Predicate<Slice> unitValidator)
    {
        if (value == 0 && unitValidator.test(unit)) {
            return Optional.of(new PartialEvaluationResult.Identity(2));
        }
        return Optional.empty();
    }

    public static boolean isKnownValidUnit(Type type, Slice unit)
    {
        return switch (type) {
            case DateType _ -> isValidDateUnit(unit);
            case TimeType _, TimeWithTimeZoneType _ -> TimeField.isValidUnit(unit);
            case TimestampType _, TimestampWithTimeZoneType _ -> isValidTimestampUnit(unit);
            default -> false;
        };
    }

    /**
     * Data tuple to store mapping between date time unit and date fraction extraction logic.
     * This record is intended to be used for a specific use case only, raw bytes are used for performance reasons.
     *
     * @param unitBytes date time unit represented as ASCII bytes
     * @param dateTimeFieldProvider callback to extract fraction of date
     */
    private record DateTimeFieldProvider(byte[] unitBytes, Function<ISOChronology, DateTimeField> dateTimeFieldProvider)
    {
        public DateTimeFieldProvider(String unit, Function<ISOChronology, DateTimeField> dateTimeFieldProvider)
        {
            this(unit.getBytes(US_ASCII), dateTimeFieldProvider);
        }

        public boolean match(Slice unit)
        {
            int length = unit.length();
            if (length != unitBytes.length) {
                return false;
            }
            for (int i = 0; i < length; i++) {
                // Each lowercase letter has an ASCII code 0x20 more than the corresponding uppercase letter
                if ((unit.getByteUnchecked(i) | 0x20) != unitBytes[i]) {
                    return false;
                }
            }
            return true;
        }

        public DateTimeField get(ISOChronology chronology)
        {
            return dateTimeFieldProvider.apply(chronology);
        }
    }

    public static boolean isValidDateUnit(Slice unit)
    {
        for (DateTimeFieldProvider dateField : DATE_FIELDS) {
            if (dateField.match(unit)) {
                return true;
            }
        }
        return false;
    }

    private static DateTimeField getDateField(ISOChronology chronology, Slice unit)
    {
        for (DateTimeFieldProvider dateField : DATE_FIELDS) {
            if (dateField.match(unit)) {
                return dateField.get(chronology);
            }
        }
        throw new TrinoException(INVALID_FUNCTION_ARGUMENT, "'" + unit.toStringUtf8() + "' is not a valid DATE field");
    }

    public static boolean isValidTimestampUnit(Slice unit)
    {
        for (DateTimeFieldProvider timestampField : TIMESTAMP_FIELDS) {
            if (timestampField.match(unit)) {
                return true;
            }
        }
        return false;
    }

    public static DateTimeField getTimestampField(ISOChronology chronology, Slice unit)
    {
        return getTimestampFieldProvider(unit).apply(chronology);
    }

    public static Function<ISOChronology, DateTimeField> getTimestampFieldProvider(Slice unit)
    {
        for (DateTimeFieldProvider timestampField : TIMESTAMP_FIELDS) {
            if (timestampField.match(unit)) {
                return timestampField.dateTimeFieldProvider();
            }
        }
        throw new TrinoException(INVALID_FUNCTION_ARGUMENT, "'" + unit.toStringUtf8() + "' is not a valid TIMESTAMP field");
    }

    public static DateTimeFormatter createJodaDateTimeFormatter(Slice formatString)
    {
        try {
            return DateTimeFormat.forPattern(formatString.toStringUtf8());
        }
        catch (IllegalArgumentException e) {
            throw new TrinoException(INVALID_FUNCTION_ARGUMENT, e);
        }
    }

    private static long parseDatetime(ConnectorSession session, Slice datetime, DateTimeFormatter formatter)
    {
        try {
            return packDateTimeWithZone(parseDateTimeHelper(
                    formatter.withChronology(getChronology(session.getTimeZoneKey()))
                            .withLocale(session.getLocale()),
                    datetime.toStringUtf8()));
        }
        catch (IllegalArgumentException e) {
            throw new TrinoException(INVALID_FUNCTION_ARGUMENT, e);
        }
    }

    @Description("Parses the specified date/time by the given format")
    @ScalarFunction
    @LiteralParameters("x")
    @SqlType("timestamp(3) with time zone")
    public static long parseDatetime(ConnectorSession session, @SqlType("varchar(x)") Slice datetime, @SqlType(StandardTypes.VARCHAR) Slice formatString)
    {
        return parseDatetime(session, datetime, createJodaDateTimeFormatter(formatString).withOffsetParsed());
    }

    @ScalarFunction("parse_datetime")
    @PartialEvaluation
    public record ConstantParseDatetime(DateTimeFormatter formatter)
    {
        public ConstantParseDatetime(@ConstantArgument(1) Slice formatString)
        {
            this(createJodaDateTimeFormatter(formatString).withOffsetParsed());
        }

        @LiteralParameters("x")
        @SqlType("timestamp(3) with time zone")
        public long parseDatetime(ConnectorSession session, @SqlType("varchar(x)") Slice datetime)
        {
            return DateTimeFunctions.parseDatetime(session, datetime, formatter);
        }
    }

    private static DateTime parseDateTimeHelper(DateTimeFormatter formatter, String datetimeString)
    {
        try {
            return formatter.parseDateTime(datetimeString);
        }
        catch (IllegalArgumentException e) {
            throw new TrinoException(INVALID_FUNCTION_ARGUMENT, e);
        }
    }

    public static DateTimeFormatter getMySqlDateTimeFormatter(Slice formatString)
    {
        return DATETIME_FORMATTER_CACHE.get(formatString);
    }

    public static Slice dateFormat(ISOChronology chronology, Locale locale, long timestamp, Slice formatString)
    {
        return dateFormat(chronology, locale, timestamp, DATETIME_FORMATTER_CACHE.get(formatString));
    }

    public static Slice dateFormat(ISOChronology chronology, Locale locale, long timestamp, DateTimeFormatter formatter)
    {
        return utf8Slice(formatter.withChronology(chronology).withLocale(locale).print(timestamp));
    }

    @ScalarFunction
    @LiteralParameters("x")
    @SqlType("timestamp(3)") // TODO: increase precision?
    public static long dateParse(ConnectorSession session, @SqlType("varchar(x)") Slice dateTime, @SqlType(StandardTypes.VARCHAR) Slice formatString)
    {
        if (ISO_8601_DATE_FORMAT.equals(formatString)) {
            return dateParseIso8601(dateTime);
        }

        return dateParse(session, dateTime, DATETIME_FORMATTER_CACHE.get(formatString).withZoneUTC());
    }

    private static long dateParseIso8601(Slice dateTime)
    {
        try {
            long days = DateTimeUtils.parseDate(dateTime);
            return scaleEpochMillisToMicros(days * MILLISECONDS_PER_DAY);
        }
        catch (IllegalArgumentException | ArithmeticException | DateTimeException e) {
            throw new TrinoException(INVALID_FUNCTION_ARGUMENT, e);
        }
    }

    private static long dateParse(ConnectorSession session, Slice dateTime, DateTimeFormatter formatter)
    {
        try {
            return scaleEpochMillisToMicros(formatter.withLocale(session.getLocale()).parseMillis(dateTime.toStringUtf8()));
        }
        catch (IllegalArgumentException e) {
            throw new TrinoException(INVALID_FUNCTION_ARGUMENT, e);
        }
    }

    @ScalarFunction("date_parse")
    @PartialEvaluation
    public record ConstantDateParse(Optional<DateTimeFormatter> formatter)
    {
        public ConstantDateParse(@ConstantArgument(1) Slice formatString)
        {
            this(parseDateFormat(formatString));
        }

        private static Optional<DateTimeFormatter> parseDateFormat(Slice formatString)
        {
            if (ISO_8601_DATE_FORMAT.equals(formatString)) {
                return Optional.empty();
            }
            return Optional.of(createMySqlDateTimeFormatter(formatString).withZoneUTC());
        }

        @LiteralParameters("x")
        @SqlType("timestamp(3)")
        public long dateParse(ConnectorSession session, @SqlType("varchar(x)") Slice dateTime)
        {
            if (formatter.isEmpty()) {
                return dateParseIso8601(dateTime);
            }
            return DateTimeFunctions.dateParse(session, dateTime, formatter.get());
        }
    }

    @Description("Day of the week of the given date")
    @ScalarFunction(value = "day_of_week", alias = "dow", neverFails = true)
    @SqlType(StandardTypes.BIGINT)
    public static long dayOfWeekFromDate(@SqlType(StandardTypes.DATE) long date)
    {
        return floorMod(date + 3, 7) + 1;
    }

    @Description("Day of the month of the given date")
    @ScalarFunction(value = "day", alias = "day_of_month", neverFails = true)
    @SqlType(StandardTypes.BIGINT)
    public static long dayFromDate(@SqlType(StandardTypes.DATE) long date)
    {
        return FastDate.dayOf((int) date);
    }

    @Description("Last day of the month of the given date")
    @ScalarFunction("last_day_of_month")
    @SqlType(StandardTypes.DATE)
    public static long lastDayOfMonthFromDate(@SqlType(StandardTypes.DATE) long date)
    {
        int days = (int) date;
        return (long) days - FastDate.dayOf(days) + FastDate.daysInMonthOf(days);
    }

    @Description("Day of the year of the given date")
    @ScalarFunction(value = "day_of_year", alias = "doy", neverFails = true)
    @SqlType(StandardTypes.BIGINT)
    public static long dayOfYearFromDate(@SqlType(StandardTypes.DATE) long date)
    {
        return FastDate.dayOfYearOf((int) date);
    }

    @Description("Week of the year of the given date")
    @ScalarFunction(value = "week", alias = "week_of_year", neverFails = true)
    @SqlType(StandardTypes.BIGINT)
    public static long weekFromDate(@SqlType(StandardTypes.DATE) long date)
    {
        int thursday = (int) (7 * floorDiv(date + 3, 7));
        return (FastDate.dayOfYearOf(thursday) + 6) / 7;
    }

    @Description("Year of the ISO week of the given date")
    @ScalarFunction(value = "year_of_week", alias = "yow")
    @SqlType(StandardTypes.BIGINT)
    public static long yearOfWeekFromDate(@SqlType(StandardTypes.DATE) long date)
    {
        int thursday = (int) (7 * floorDiv(date + 3, 7));
        return FastDate.yearOf(thursday);
    }

    @Description("Month of the year of the given date")
    @ScalarFunction(value = "month", neverFails = true)
    @SqlType(StandardTypes.BIGINT)
    public static long monthFromDate(@SqlType(StandardTypes.DATE) long date)
    {
        return FastDate.monthOf((int) date);
    }

    @Description("Quarter of the year of the given date")
    @ScalarFunction(value = "quarter", neverFails = true)
    @SqlType(StandardTypes.BIGINT)
    public static long quarterFromDate(@SqlType(StandardTypes.DATE) long date)
    {
        return FastDate.quarterOf((int) date);
    }

    @Description("Year of the given date")
    @ScalarFunction(value = "year", neverFails = true)
    @FunctionPreimage(YearDatePreimage.class)
    @SqlType(StandardTypes.BIGINT)
    public static long yearFromDate(@SqlType(StandardTypes.DATE) long date)
    {
        return FastDate.yearOf((int) date);
    }

    public static DateTimeFormatter createMySqlDateTimeFormatter(Slice format)
    {
        DateTimeFormatterBuilder builder = new DateTimeFormatterBuilder();

        String formatString = format.toStringUtf8();
        boolean escaped = false;
        for (int i = 0; i < formatString.length(); i++) {
            char character = formatString.charAt(i);

            if (escaped) {
                switch (character) {
                    case 'a' -> {
                        // %a Abbreviated weekday name (Sun..Sat)
                        builder.appendDayOfWeekShortText();
                    }
                    case 'b' -> {
                        // %b Abbreviated month name (Jan..Dec)
                        builder.appendMonthOfYearShortText();
                    }
                    case 'c' -> {
                        // %c Month, numeric (0..12)
                        builder.appendMonthOfYear(1);
                    }
                    case 'd' -> {
                        // %d Day of the month, numeric (00..31)
                        builder.appendDayOfMonth(2);
                    }
                    case 'e' -> {
                        // %e Day of the month, numeric (0..31)
                        builder.appendDayOfMonth(1);
                    }
                    case 'f' -> {
                        // %f Microseconds (000000..999999)
                        builder.appendFractionOfSecond(6, 9);
                    }
                    case 'H' -> {
                        // %H Hour (00..23)
                        builder.appendHourOfDay(2);
                    }
                    case 'h', 'I' -> {
                        // %h Hour (01..12)
                        // %I Hour (01..12)
                        builder.appendClockhourOfHalfday(2);
                    }
                    case 'i' -> {
                        // %i Minutes, numeric (00..59)
                        builder.appendMinuteOfHour(2);
                    }
                    case 'j' -> {
                        // %j Day of year (001..366)
                        builder.appendDayOfYear(3);
                    }
                    case 'k' -> {
                        // %k Hour (0..23)
                        builder.appendHourOfDay(1);
                    }
                    case 'l' -> {
                        // %l Hour (1..12)
                        builder.appendClockhourOfHalfday(1);
                    }
                    case 'M' -> {
                        // %M Month name (January..December)
                        builder.appendMonthOfYearText();
                    }
                    case 'm' -> {
                        // %m Month, numeric (00..12)
                        builder.appendMonthOfYear(2);
                    }
                    case 'p' -> {
                        // %p AM or PM
                        builder.appendHalfdayOfDayText();
                    }
                    case 'r' -> {
                        // %r Time, 12-hour (hh:mm:ss followed by AM or PM)
                        builder.appendClockhourOfHalfday(2)
                                .appendLiteral(':')
                                .appendMinuteOfHour(2)
                                .appendLiteral(':')
                                .appendSecondOfMinute(2)
                                .appendLiteral(' ')
                                .appendHalfdayOfDayText();
                    }
                    case 'S', 's' -> {
                        // %S Seconds (00..59)
                        // %s Seconds (00..59)
                        builder.appendSecondOfMinute(2);
                    }
                    case 'T' -> {
                        // %T Time, 24-hour (hh:mm:ss)
                        builder.appendHourOfDay(2)
                                .appendLiteral(':')
                                .appendMinuteOfHour(2)
                                .appendLiteral(':')
                                .appendSecondOfMinute(2);
                    }
                    case 'v' -> {
                        // %v Week (01..53), where Monday is the first day of the week; used with %x
                        builder.appendWeekOfWeekyear(2);
                    }
                    case 'x' -> {
                        // %x Year for the week, where Monday is the first day of the week, numeric, four digits; used with %v
                        builder.appendWeekyear(4, 4);
                    }
                    case 'W' -> {
                        // %W Weekday name (Sunday..Saturday)
                        builder.appendDayOfWeekText();
                    }
                    case 'Y' -> {
                        // %Y Year, numeric, four digits
                        builder.appendYear(4, 4);
                    }
                    case 'y' -> {
                        // %y Year, numeric (two digits)
                        builder.appendTwoDigitYear(PIVOT_YEAR);
                    }
                    case 'w', 'U', 'u', 'V', 'X', 'D' -> {
                        // %w Day of the week (0=Sunday..6=Saturday)
                        // %U Week (00..53), where Sunday is the first day of the week
                        // %u Week (00..53), where Monday is the first day of the week
                        // %V Week (01..53), where Sunday is the first day of the week; used with %X
                        // %X Year for the week where Sunday is the first day of the week, numeric, four digits; used with %V
                        // %D Day of the month with English suffix (0th, 1st, 2nd, 3rd, ...)
                        throw new TrinoException(INVALID_FUNCTION_ARGUMENT, format("%%%s not supported in date format string", character));
                    }
                    case '%' -> {
                        // %% A literal "%" character
                        builder.appendLiteral('%');
                    }
                    default -> {
                        // %<x> The literal character represented by <x>
                        builder.appendLiteral(character);
                    }
                }
                escaped = false;
            }
            else if (character == '%') {
                escaped = true;
            }
            else {
                builder.appendLiteral(character);
            }
        }

        try {
            return builder.toFormatter();
        }
        catch (UnsupportedOperationException e) {
            throw new TrinoException(INVALID_FUNCTION_ARGUMENT, e);
        }
    }

    @Description("Convert duration string to an interval")
    @ScalarFunction("parse_duration")
    @LiteralParameters("x")
    @SqlType("interval day(9) to second")
    public static long parseDuration(@SqlType("varchar(x)") Slice duration)
    {
        try {
            return Math.multiplyExact(Duration.valueOf(duration.toStringUtf8()).toMillis(), 1000);
        }
        catch (ArithmeticException e) {
            throw new TrinoException(NUMERIC_VALUE_OUT_OF_RANGE, "Duration exceeds interval range: " + duration.toStringUtf8(), e);
        }
        catch (IllegalArgumentException e) {
            throw new TrinoException(INVALID_FUNCTION_ARGUMENT, e);
        }
    }

    @ScalarFunction("to_milliseconds")
    public static final class ToMilliseconds
    {
        private ToMilliseconds() {}

        @LiteralParameters({"q", "r"})
        @SqlType(StandardTypes.BIGINT)
        public static long toMilliseconds(@SqlType("interval day(q) to second(r)") long value)
        {
            return value / 1000;
        }

        @LiteralParameters({"q", "r"})
        @SqlType(StandardTypes.BIGINT)
        public static long toMilliseconds(@SqlType("interval day(q) to second(r)") LongInterval value)
        {
            long micros = value.getMicros();
            if (micros < 0 && value.getPicosOfMicro() > 0) {
                micros++;
            }
            return micros / 1000;
        }
    }
}
