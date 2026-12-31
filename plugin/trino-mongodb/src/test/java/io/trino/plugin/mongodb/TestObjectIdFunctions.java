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

import io.trino.spi.type.SqlTimestampWithTimeZone;
import io.trino.spi.type.SqlVarbinary;
import io.trino.spi.type.TimeZoneKey;
import io.trino.sql.query.QueryAssertions;
import org.bson.types.ObjectId;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;
import org.junit.jupiter.api.parallel.Execution;

import java.time.ZonedDateTime;

import static io.trino.plugin.mongodb.ObjectIdType.OBJECT_ID;
import static io.trino.spi.StandardErrorCode.INVALID_FUNCTION_ARGUMENT;
import static io.trino.spi.StandardErrorCode.NUMERIC_VALUE_OUT_OF_RANGE;
import static io.trino.spi.type.TimestampWithTimeZoneType.TIMESTAMP_TZ_MILLIS;
import static io.trino.testing.assertions.TrinoExceptionAssert.assertTrinoExceptionThrownBy;
import static java.time.ZoneOffset.UTC;
import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.TestInstance.Lifecycle.PER_CLASS;
import static org.junit.jupiter.api.parallel.ExecutionMode.CONCURRENT;

@TestInstance(PER_CLASS)
@Execution(CONCURRENT)
public class TestObjectIdFunctions
{
    private QueryAssertions assertions;

    @BeforeAll
    public void init()
    {
        assertions = new QueryAssertions();
        assertions.addPlugin(new MongoPlugin());
    }

    @AfterAll
    public void teardown()
    {
        assertions.close();
        assertions = null;
    }

    @Test
    public void testObjectid()
    {
        assertThat(assertions.function("ObjectId", "'1234567890abcdef12345678'"))
                .hasType(OBJECT_ID)
                .isEqualTo(new SqlVarbinary(new ObjectId("1234567890abcdef12345678").toByteArray()));
    }

    @Test
    public void testObjectidIgnoresSpaces()
    {
        assertThat(assertions.function("ObjectId", "'12 34 56 78 90 ab cd ef   12 34 56 78'"))
                .hasType(OBJECT_ID)
                .isEqualTo(new SqlVarbinary(new ObjectId("1234567890abcdef12345678").toByteArray()));
    }

    @Test
    public void testObjectidInvalid()
    {
        assertInvalidObjectid("");
        assertInvalidObjectid("   ");
        assertInvalidObjectid("xyz");
        assertInvalidObjectid("1234567890abcdef1234567");
        assertInvalidObjectid("1234567890abcdef123456789");
        assertInvalidObjectid("12 34 56 78 90 ab cd ef 12 34 56 7");
        assertInvalidObjectid("1234567890abcdef1234567g");
        assertInvalidObjectid("1234567890abcdef1234567\t");
        assertInvalidObjectid("1234567890abcdef1234567\u0661");
        assertInvalidObjectid("1234567890abcdef1234567\uFF11");
        assertInvalidObjectid("1234567890abcdef123456\uD83D\uDE00");
    }

    private void assertInvalidObjectid(String value)
    {
        assertTrinoExceptionThrownBy(assertions.function("ObjectId", "'%s'".formatted(value))::evaluate)
                .hasErrorCode(INVALID_FUNCTION_ARGUMENT)
                .hasMessage("Invalid ObjectId: '%s'".formatted(value));

        assertThat(assertions.expression("TRY(ObjectId(a))")
                .binding("a", "'%s'".formatted(value)))
                .isNull(OBJECT_ID);
    }

    @Test
    public void testObjectidTimestamp()
    {
        assertThat(assertions.function("objectid_timestamp", "ObjectId('1234567890abcdef12345678')"))
                .hasType(TIMESTAMP_TZ_MILLIS)
                .isEqualTo(toTimestampWithTimeZone(ZonedDateTime.of(1979, 9, 5, 22, 51, 36, 0, UTC)));
    }

    @Test
    public void testObjectidTimestampAroundSignedIntegerLimit()
    {
        assertThat(assertions.function("objectid_timestamp", "ObjectId('7fffffffffffffffffffffff')"))
                .hasType(TIMESTAMP_TZ_MILLIS)
                .isEqualTo(toTimestampWithTimeZone(ZonedDateTime.of(2038, 1, 19, 3, 14, 7, 0, UTC)));

        assertThat(assertions.function("objectid_timestamp", "ObjectId('800000000000000000000000')"))
                .hasType(TIMESTAMP_TZ_MILLIS)
                .isEqualTo(toTimestampWithTimeZone(ZonedDateTime.of(2038, 1, 19, 3, 14, 8, 0, UTC)));
    }

    @Test
    public void testObjectidTimestampMaximum()
    {
        assertThat(assertions.function("objectid_timestamp", "ObjectId('ffffffffffffffffffffffff')"))
                .hasType(TIMESTAMP_TZ_MILLIS)
                .isEqualTo(toTimestampWithTimeZone(ZonedDateTime.of(2106, 2, 7, 6, 28, 15, 0, UTC)));
    }

    @Test
    public void testTimestampObjectid()
    {
        assertThat(assertions.function("timestamp_objectid", "TIMESTAMP '1979-09-05 22:51:36 +00:00'"))
                .hasType(OBJECT_ID)
                .isEqualTo(new SqlVarbinary(new ObjectId("123456780000000000000000").toByteArray()));
    }

    @Test
    public void testTimestampObjectidMinimum()
    {
        assertThat(assertions.function("timestamp_objectid", "TIMESTAMP '1970-01-01 00:00:00 UTC'"))
                .hasType(OBJECT_ID)
                .isEqualTo(new SqlVarbinary(new ObjectId("000000000000000000000000").toByteArray()));
    }

    @Test
    public void testTimestampObjectidAboveSignedIntegerLimit()
    {
        assertThat(assertions.function("timestamp_objectid", "TIMESTAMP '2070-01-01 00:00:00 UTC'"))
                .hasType(OBJECT_ID)
                .isEqualTo(new SqlVarbinary(new ObjectId("bc1913800000000000000000").toByteArray()));
    }

    @Test
    public void testTimestampObjectidMaximum()
    {
        assertThat(assertions.function("timestamp_objectid", "TIMESTAMP '2106-02-07 06:28:15 UTC'"))
                .hasType(OBJECT_ID)
                .isEqualTo(new SqlVarbinary(new ObjectId("ffffffff0000000000000000").toByteArray()));
    }

    @Test
    public void testTimestampObjectidOutOfRange()
    {
        assertTrinoExceptionThrownBy(assertions.function("timestamp_objectid", "TIMESTAMP '1969-12-31 23:59:59 UTC'")::evaluate)
                .hasErrorCode(NUMERIC_VALUE_OUT_OF_RANGE)
                .hasMessage("Timestamp cannot be represented as ObjectId: 1969-12-31 23:59:59 UTC");

        assertTrinoExceptionThrownBy(assertions.function("timestamp_objectid", "TIMESTAMP '1970-01-01 00:59:59 +01:00'")::evaluate)
                .hasErrorCode(NUMERIC_VALUE_OUT_OF_RANGE)
                .hasMessage("Timestamp cannot be represented as ObjectId: 1970-01-01 00:59:59 +01:00");

        assertTrinoExceptionThrownBy(assertions.function("timestamp_objectid", "TIMESTAMP '2106-02-07 06:28:16 UTC'")::evaluate)
                .hasErrorCode(NUMERIC_VALUE_OUT_OF_RANGE)
                .hasMessage("Timestamp cannot be represented as ObjectId: 2106-02-07 06:28:16 UTC");

        assertTrinoExceptionThrownBy(assertions.function("timestamp_objectid", "TIMESTAMP '2200-01-01 00:00:00 UTC'")::evaluate)
                .hasErrorCode(NUMERIC_VALUE_OUT_OF_RANGE)
                .hasMessage("Timestamp cannot be represented as ObjectId: 2200-01-01 00:00:00 UTC");
    }

    @Test
    public void testTimestampObjectidNull()
    {
        assertThat(assertions.function("timestamp_objectid", "null"))
                .isNull(OBJECT_ID);
    }

    private SqlTimestampWithTimeZone toTimestampWithTimeZone(ZonedDateTime zonedDateTime)
    {
        return SqlTimestampWithTimeZone.newInstance(3, zonedDateTime.toInstant().toEpochMilli(), 0, TimeZoneKey.getTimeZoneKey(zonedDateTime.getZone().getId()));
    }
}
