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
import io.trino.spi.function.Description;
import io.trino.spi.function.LiteralParameters;
import io.trino.spi.function.ScalarFunction;
import io.trino.spi.function.SqlType;
import io.trino.spi.type.LongTimestamp;
import io.trino.spi.type.StandardTypes;
import org.joda.time.chrono.ISOChronology;

import static io.trino.operator.scalar.DateTimeFunctions.getTimestampField;
import static io.trino.spi.type.Timestamps.MICROSECONDS_PER_MILLISECOND;
import static io.trino.spi.type.Timestamps.PICOSECONDS_PER_MICROSECOND;
import static io.trino.type.DateTimes.scaleEpochMicrosToMillis;
import static java.lang.Math.floorMod;

@Description("Difference of the given times in the given unit")
@ScalarFunction("date_diff")
public final class DateDiff
{
    private DateDiff() {}

    @LiteralParameters({"x", "p"})
    @SqlType(StandardTypes.BIGINT)
    public static long diff(
            @SqlType("varchar(x)") Slice unit,
            @SqlType("timestamp(p)") long timestamp1,
            @SqlType("timestamp(p)") long timestamp2)
    {
        return diff(
                unit,
                scaleEpochMicrosToMillis(timestamp1),
                floorMod(timestamp1, MICROSECONDS_PER_MILLISECOND),
                scaleEpochMicrosToMillis(timestamp2),
                floorMod(timestamp2, MICROSECONDS_PER_MILLISECOND));
    }

    @LiteralParameters({"x", "p"})
    @SqlType(StandardTypes.BIGINT)
    public static long diff(
            @SqlType("varchar(x)") Slice unit,
            @SqlType("timestamp(p)") LongTimestamp timestamp1,
            @SqlType("timestamp(p)") LongTimestamp timestamp2)
    {
        long epochMicros1 = timestamp1.getEpochMicros();
        long epochMicros2 = timestamp2.getEpochMicros();
        return diff(
                unit,
                scaleEpochMicrosToMillis(epochMicros1),
                floorMod(epochMicros1, MICROSECONDS_PER_MILLISECOND) * PICOSECONDS_PER_MICROSECOND + timestamp1.getPicosOfMicro(),
                scaleEpochMicrosToMillis(epochMicros2),
                floorMod(epochMicros2, MICROSECONDS_PER_MILLISECOND) * PICOSECONDS_PER_MICROSECOND + timestamp2.getPicosOfMicro());
    }

    private static long diff(Slice unit, long epochMillis1, long fraction1, long epochMillis2, long fraction2)
    {
        // when the later value has the smaller sub-millisecond fraction, its last millisecond has not fully elapsed
        if (epochMillis2 > epochMillis1 && fraction2 < fraction1) {
            epochMillis2--;
        }
        else if (epochMillis1 > epochMillis2 && fraction1 < fraction2) {
            epochMillis1--;
        }
        return getTimestampField(ISOChronology.getInstanceUTC(), unit).getDifferenceAsLong(epochMillis2, epochMillis1);
    }
}
