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
import io.trino.operator.scalar.preimage.AtTimeZonePreimage;
import io.trino.spi.TrinoException;
import io.trino.spi.function.ConstantArgument;
import io.trino.spi.function.FunctionPreimage;
import io.trino.spi.function.LiteralParameters;
import io.trino.spi.function.PartialEvaluation;
import io.trino.spi.function.ScalarFunction;
import io.trino.spi.function.SqlType;
import io.trino.spi.type.LongTimestampWithTimeZone;
import io.trino.spi.type.StandardTypes;
import io.trino.spi.type.TimeZoneKey;
import io.trino.spi.type.TimeZoneNotSupportedException;

import static io.trino.spi.StandardErrorCode.INVALID_FUNCTION_ARGUMENT;
import static io.trino.spi.type.DateTimeEncoding.packDateTimeWithZone;
import static io.trino.spi.type.DateTimeEncoding.unpackMillisUtc;
import static io.trino.spi.type.TimeZoneKey.getTimeZoneKey;
import static java.lang.String.format;

@ScalarFunction("at_timezone")
@FunctionPreimage(AtTimeZonePreimage.class)
public final class AtTimeZone
{
    private AtTimeZone() {}

    @LiteralParameters("p")
    @SqlType("timestamp(p) with time zone")
    public static long atTimeZone(@SqlType("timestamp(p) with time zone") long packedEpochMillis, @SqlType(StandardTypes.VARCHAR) Slice zoneId)
    {
        return packDateTimeWithZone(unpackMillisUtc(packedEpochMillis), parseTimeZoneKey(zoneId));
    }

    @LiteralParameters("p")
    @SqlType("timestamp(p) with time zone")
    public static LongTimestampWithTimeZone atTimeZone(@SqlType("timestamp(p) with time zone") LongTimestampWithTimeZone timestamp, @SqlType(StandardTypes.VARCHAR) Slice zoneId)
    {
        return LongTimestampWithTimeZone.fromEpochMillisAndFraction(timestamp.getEpochMillis(), timestamp.getPicosOfMilli(), parseTimeZoneKey(zoneId));
    }

    @PartialEvaluation(neverFails = true)
    public static final class ConstantZone
    {
        private final TimeZoneKey timeZoneKey;

        public ConstantZone(@ConstantArgument(1) Slice zoneId)
        {
            this.timeZoneKey = parseTimeZoneKey(zoneId);
        }

        @LiteralParameters("p")
        @SqlType("timestamp(p) with time zone")
        public long atTimeZone(@SqlType("timestamp(p) with time zone") long packedEpochMillis)
        {
            return packDateTimeWithZone(unpackMillisUtc(packedEpochMillis), timeZoneKey);
        }

        @LiteralParameters("p")
        @SqlType("timestamp(p) with time zone")
        public LongTimestampWithTimeZone atTimeZone(@SqlType("timestamp(p) with time zone") LongTimestampWithTimeZone timestamp)
        {
            return LongTimestampWithTimeZone.fromEpochMillisAndFraction(timestamp.getEpochMillis(), timestamp.getPicosOfMilli(), timeZoneKey);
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
}
