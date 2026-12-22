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
import io.trino.spi.connector.ConnectorSession;
import io.trino.spi.function.ConstantArgument;
import io.trino.spi.function.Description;
import io.trino.spi.function.LiteralParameters;
import io.trino.spi.function.PartialEvaluation;
import io.trino.spi.function.ScalarFunction;
import io.trino.spi.function.SqlType;
import io.trino.spi.type.LongTimestampWithTimeZone;
import io.trino.spi.type.StandardTypes;
import org.joda.time.format.DateTimeFormatter;

import static io.trino.operator.scalar.DateTimeFunctions.createMySqlDateTimeFormatter;
import static io.trino.operator.scalar.DateTimeFunctions.dateFormat;
import static io.trino.spi.type.DateTimeEncoding.unpackMillisUtc;
import static io.trino.spi.type.TimeZoneKey.getTimeZoneKey;
import static io.trino.type.DateTimes.roundToEpochMillis;
import static io.trino.util.DateTimeZoneIndex.getChronology;
import static io.trino.util.DateTimeZoneIndex.unpackChronology;

@ScalarFunction
@Description("Formats the given timestamp by the given format")
public final class DateFormat
{
    private DateFormat() {}

    @LiteralParameters("p")
    @SqlType(StandardTypes.VARCHAR)
    public static Slice format(ConnectorSession session, @SqlType("timestamp(p) with time zone") long packedEpochMillis, @SqlType(StandardTypes.VARCHAR) Slice formatString)
    {
        return dateFormat(unpackChronology(packedEpochMillis), session.getLocale(), unpackMillisUtc(packedEpochMillis), formatString);
    }

    @LiteralParameters("p")
    @SqlType(StandardTypes.VARCHAR)
    public static Slice format(ConnectorSession session, @SqlType("timestamp(p) with time zone") LongTimestampWithTimeZone timestamp, @SqlType(StandardTypes.VARCHAR) Slice formatString)
    {
        return dateFormat(getChronology(getTimeZoneKey(timestamp.getTimeZoneKey())), session.getLocale(), roundToEpochMillis(timestamp), formatString);
    }

    @PartialEvaluation
    public record ConstantFormat(DateTimeFormatter formatter)
    {
        public ConstantFormat(@ConstantArgument(1) Slice formatString)
        {
            this(createMySqlDateTimeFormatter(formatString));
        }

        @LiteralParameters("p")
        @SqlType(StandardTypes.VARCHAR)
        public Slice format(ConnectorSession session, @SqlType("timestamp(p) with time zone") long packedEpochMillis)
        {
            return dateFormat(unpackChronology(packedEpochMillis), session.getLocale(), unpackMillisUtc(packedEpochMillis), formatter);
        }

        @LiteralParameters("p")
        @SqlType(StandardTypes.VARCHAR)
        public Slice format(ConnectorSession session, @SqlType("timestamp(p) with time zone") LongTimestampWithTimeZone timestamp)
        {
            return dateFormat(getChronology(getTimeZoneKey(timestamp.getTimeZoneKey())), session.getLocale(), roundToEpochMillis(timestamp), formatter);
        }
    }
}
