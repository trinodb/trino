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
package io.trino.plugin.mongodb;

import com.google.common.base.CharMatcher;
import io.airlift.slice.Slice;
import io.airlift.slice.Slices;
import io.trino.spi.TrinoException;
import io.trino.spi.function.Description;
import io.trino.spi.function.LiteralParameter;
import io.trino.spi.function.LiteralParameters;
import io.trino.spi.function.ScalarFunction;
import io.trino.spi.function.ScalarOperator;
import io.trino.spi.function.SqlType;
import io.trino.spi.type.SqlTimestampWithTimeZone;
import io.trino.spi.type.StandardTypes;
import org.bson.types.ObjectId;

import java.util.Date;

import static io.airlift.slice.Slices.utf8Slice;
import static io.trino.spi.StandardErrorCode.INVALID_FUNCTION_ARGUMENT;
import static io.trino.spi.StandardErrorCode.NUMERIC_VALUE_OUT_OF_RANGE;
import static io.trino.spi.function.OperatorType.CAST;
import static io.trino.spi.type.DateTimeEncoding.packDateTimeWithZone;
import static io.trino.spi.type.DateTimeEncoding.unpackMillisUtc;
import static io.trino.spi.type.DateTimeEncoding.unpackZoneKey;
import static io.trino.spi.type.TimeZoneKey.UTC_KEY;
import static io.trino.spi.type.Timestamps.MILLISECONDS_PER_SECOND;

public final class ObjectIdFunctions
{
    // ObjectId stores seconds since the epoch as an unsigned 32-bit integer
    private static final long MAX_EPOCH_SECONDS = 0xFFFF_FFFFL;

    private ObjectIdFunctions() {}

    @Description("Mongodb ObjectId")
    @ScalarFunction(deterministic = false)
    @SqlType("ObjectId")
    public static Slice objectid()
    {
        return Slices.wrappedBuffer(new ObjectId().toByteArray());
    }

    @Description("Mongodb ObjectId from the given string")
    @ScalarFunction
    @SqlType("ObjectId")
    public static Slice objectid(@SqlType(StandardTypes.VARCHAR) Slice value)
    {
        String hexString = CharMatcher.is(' ').removeFrom(value.toStringUtf8());
        try {
            return Slices.wrappedBuffer(new ObjectId(hexString).toByteArray());
        }
        catch (IllegalArgumentException e) {
            throw new TrinoException(INVALID_FUNCTION_ARGUMENT, "Invalid ObjectId: '%s'".formatted(value.toStringUtf8()), e);
        }
    }

    @Description("Timestamp from the given Mongodb ObjectId")
    @ScalarFunction
    @SqlType("timestamp(3) with time zone") // ObjectId's timestamp is a point in time
    public static long objectidTimestamp(@SqlType("ObjectId") Slice value)
    {
        long epochMillis = new ObjectId(value.getBytes()).getDate().getTime();
        return packDateTimeWithZone(epochMillis, UTC_KEY);
    }

    @Description("Mongodb ObjectId from the given timestamp")
    @ScalarFunction
    @SqlType("ObjectId")
    public static Slice timestampObjectid(@SqlType("timestamp(0) with time zone") long timestamp)
    {
        long epochMillis = unpackMillisUtc(timestamp);
        if (epochMillis < 0 || epochMillis / MILLISECONDS_PER_SECOND > MAX_EPOCH_SECONDS) {
            throw new TrinoException(
                    NUMERIC_VALUE_OUT_OF_RANGE,
                    "Timestamp cannot be represented as ObjectId: " + SqlTimestampWithTimeZone.newInstance(0, epochMillis, 0, unpackZoneKey(timestamp)));
        }
        ObjectId objectId = ObjectId.getSmallestWithDate(new Date(epochMillis));
        return Slices.wrappedBuffer(objectId.toByteArray());
    }

    @ScalarOperator(CAST)
    @LiteralParameters("x")
    @SqlType("varchar(x)")
    public static Slice castToVarchar(@LiteralParameter("x") int x, @SqlType("ObjectId") Slice value)
    {
        String hexString = new ObjectId(value.getBytes()).toString();
        if (hexString.length() > x) {
            hexString = hexString.substring(0, x);
        }
        return utf8Slice(hexString);
    }
}
