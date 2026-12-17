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
import io.trino.operator.scalar.preimage.DateTruncPreimage;
import io.trino.spi.function.ConstantArgument;
import io.trino.spi.function.Description;
import io.trino.spi.function.FunctionPreimage;
import io.trino.spi.function.LiteralParameters;
import io.trino.spi.function.PartialEvaluation;
import io.trino.spi.function.ScalarFunction;
import io.trino.spi.function.SqlType;
import io.trino.spi.type.LongTimestamp;
import io.trino.spi.type.StandardTypes;
import org.joda.time.DateTimeField;
import org.joda.time.chrono.ISOChronology;

import static io.trino.operator.scalar.DateTimeFunctions.getTimestampField;
import static io.trino.type.DateTimes.scaleEpochMicrosToMillis;
import static io.trino.type.DateTimes.scaleEpochMillisToMicros;

@Description("Truncate to the specified precision in the session timezone")
@ScalarFunction("date_trunc")
@FunctionPreimage(DateTruncPreimage.class)
public final class DateTrunc
{
    private DateTrunc() {}

    @LiteralParameters("p")
    @SqlType("timestamp(p)")
    public static long truncate(
            @SqlType(StandardTypes.VARCHAR) Slice unit,
            @SqlType("timestamp(p)") long timestamp)
    {
        return truncate(getTimestampField(ISOChronology.getInstanceUTC(), unit), timestamp);
    }

    @LiteralParameters("p")
    @SqlType("timestamp(p)")
    public static LongTimestamp truncate(
            @SqlType(StandardTypes.VARCHAR) Slice unit,
            @SqlType("timestamp(p)") LongTimestamp timestamp)
    {
        return truncate(getTimestampField(ISOChronology.getInstanceUTC(), unit), timestamp);
    }

    private static long truncate(DateTimeField field, long timestamp)
    {
        timestamp = scaleEpochMicrosToMillis(timestamp);
        long result = field.roundFloor(timestamp);
        return scaleEpochMillisToMicros(result);
    }

    private static LongTimestamp truncate(DateTimeField field, LongTimestamp timestamp)
    {
        long epochMillis = scaleEpochMicrosToMillis(timestamp.getEpochMicros());
        long result = field.roundFloor(epochMillis);
        // smallest unit of truncation is "millisecond", so the fraction is always 0
        return new LongTimestamp(scaleEpochMillisToMicros(result), 0);
    }

    @PartialEvaluation
    public record ConstantUnit(DateTimeField field)
    {
        public ConstantUnit(@ConstantArgument(0) Slice unit)
        {
            this(getTimestampField(ISOChronology.getInstanceUTC(), unit));
        }

        @LiteralParameters("p")
        @SqlType("timestamp(p)")
        public long truncate(@SqlType("timestamp(p)") long timestamp)
        {
            return DateTrunc.truncate(field, timestamp);
        }

        @LiteralParameters("p")
        @SqlType("timestamp(p)")
        public LongTimestamp truncate(@SqlType("timestamp(p)") LongTimestamp timestamp)
        {
            return DateTrunc.truncate(field, timestamp);
        }
    }
}
