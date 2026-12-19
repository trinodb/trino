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

import io.airlift.slice.ByteSet;
import io.airlift.slice.Slice;
import io.trino.spi.TrinoException;
import io.trino.spi.connector.ConnectorSession;
import io.trino.spi.function.ConstantArgument;
import io.trino.spi.function.Description;
import io.trino.spi.function.LiteralParameter;
import io.trino.spi.function.LiteralParameters;
import io.trino.spi.function.PartialEvaluation;
import io.trino.spi.function.ScalarFunction;
import io.trino.spi.function.SqlType;
import io.trino.spi.type.LongTimestamp;
import io.trino.spi.type.StandardTypes;
import org.joda.time.chrono.ISOChronology;
import org.joda.time.format.DateTimeFormatter;

import static io.airlift.slice.Slices.utf8Slice;
import static io.trino.operator.scalar.DateTimeFunctions.createJodaDateTimeFormatter;
import static io.trino.spi.StandardErrorCode.INVALID_FUNCTION_ARGUMENT;
import static io.trino.spi.type.Timestamps.MICROSECONDS_PER_MILLISECOND;
import static io.trino.spi.type.Timestamps.roundDiv;

@Description("Formats the given time by the given format")
@ScalarFunction("format_datetime")
public final class FormatDateTime
{
    private static final ByteSet ZONE_OR_QUOTE = ByteSet.of((byte) 'z', (byte) 'Z', (byte) '\'');

    private FormatDateTime() {}

    @LiteralParameters("p")
    @SqlType(StandardTypes.VARCHAR)
    public static Slice format(ConnectorSession session, @SqlType("timestamp(p)") long timestamp, @SqlType(StandardTypes.VARCHAR) Slice formatString)
    {
        return format(session, timestamp, createFormatter(formatString));
    }

    private static DateTimeFormatter createFormatter(Slice formatString)
    {
        if (datetimeFormatSpecifiesZone(formatString)) {
            // Timezone is unknown for TIMESTAMP w/o TZ so it cannot be printed out.
            throw new TrinoException(INVALID_FUNCTION_ARGUMENT, "format_datetime for TIMESTAMP type, cannot use 'Z' nor 'z' in format, as this type does not contain TZ information");
        }
        return createJodaDateTimeFormatter(formatString)
                .withChronology(ISOChronology.getInstanceUTC());
    }

    private static Slice format(ConnectorSession session, long timestamp, DateTimeFormatter formatter)
    {
        // TODO: currently, date formatting only supports up to millis, so we round to that unit
        timestamp = roundDiv(timestamp, MICROSECONDS_PER_MILLISECOND);

        try {
            return utf8Slice(formatter
                    .withLocale(session.getLocale())
                    .print(timestamp));
        }
        catch (Exception e) {
            throw new TrinoException(INVALID_FUNCTION_ARGUMENT, e);
        }
    }

    @LiteralParameters("p")
    @SqlType(StandardTypes.VARCHAR)
    public static Slice formatDatetime(@LiteralParameter("p") long precision, ConnectorSession session, @SqlType("timestamp(p)") LongTimestamp timestamp, @SqlType(StandardTypes.VARCHAR) Slice formatString)
    {
        // Currently, date formatting only supports up to millis, so anything in the microsecond fraction is irrelevant
        return format(session, timestamp.getEpochMicros(), formatString);
    }

    @PartialEvaluation
    public record ConstantFormat(DateTimeFormatter formatter)
    {
        public ConstantFormat(@ConstantArgument(1) Slice formatString)
        {
            this(createFormatter(formatString));
        }

        @LiteralParameters("p")
        @SqlType(StandardTypes.VARCHAR)
        public Slice format(ConnectorSession session, @SqlType("timestamp(p)") long timestamp)
        {
            return FormatDateTime.format(session, timestamp, formatter);
        }

        @LiteralParameters("p")
        @SqlType(StandardTypes.VARCHAR)
        public Slice formatDatetime(ConnectorSession session, @SqlType("timestamp(p)") LongTimestamp timestamp)
        {
            // Currently, date formatting only supports up to millis, so anything in the microsecond fraction is irrelevant
            return FormatDateTime.format(session, timestamp.getEpochMicros(), formatter);
        }
    }

    /**
     * Checks whether {@link org.joda.time.format.DateTimeFormat} pattern contains time zone-related field.
     */
    private static boolean datetimeFormatSpecifiesZone(Slice formatString)
    {
        int index = 0;
        while (true) {
            index = formatString.indexOfAnyByte(ZONE_OR_QUOTE, index);
            if (index < 0) {
                return false;
            }
            if (formatString.getByte(index) != '\'') {
                return true;
            }
            // '' (two apostrophes) in a pattern denote single apostrophe and here we interpret this as "start quote" + "end quote".
            // This has no impact on method's result value.
            index = formatString.indexOfByte('\'', index + 1, formatString.length() - index - 1);
            if (index < 0) {
                return false;
            }
            index++;
        }
    }
}
