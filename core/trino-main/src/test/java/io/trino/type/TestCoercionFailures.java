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

import io.trino.spi.type.ArrayType;
import io.trino.spi.type.MapType;
import io.trino.spi.type.RowType;
import io.trino.spi.type.Type;
import io.trino.spi.type.TypeOperators;
import org.junit.jupiter.api.Test;

import java.util.List;

import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.CharType.createCharType;
import static io.trino.spi.type.DateType.DATE;
import static io.trino.spi.type.DecimalType.createDecimalType;
import static io.trino.spi.type.DoubleType.DOUBLE;
import static io.trino.spi.type.IntegerType.INTEGER;
import static io.trino.spi.type.RealType.REAL;
import static io.trino.spi.type.SmallintType.SMALLINT;
import static io.trino.spi.type.TimeType.createTimeType;
import static io.trino.spi.type.TimeWithTimeZoneType.createTimeWithTimeZoneType;
import static io.trino.spi.type.TimestampType.createTimestampType;
import static io.trino.spi.type.TimestampWithTimeZoneType.createTimestampWithTimeZoneType;
import static io.trino.spi.type.TinyintType.TINYINT;
import static io.trino.spi.type.VarcharType.VARCHAR;
import static io.trino.spi.type.VarcharType.createVarcharType;
import static io.trino.type.CoercionFailures.mayFail;
import static io.trino.type.JoniRegexpType.JONI_REGEXP;
import static io.trino.type.LikePatternType.LIKE_PATTERN;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class TestCoercionFailures
{
    @Test
    void testWideningIsInfallible()
    {
        assertNeverFails(TINYINT, BIGINT);
        assertNeverFails(INTEGER, DOUBLE);
        assertNeverFails(BIGINT, REAL);
        assertNeverFails(REAL, DOUBLE);
        assertNeverFails(INTEGER, createDecimalType(10, 0));
        assertNeverFails(createDecimalType(5, 0), createDecimalType(7, 2));
        assertNeverFails(createDecimalType(38, 10), DOUBLE);
        assertNeverFails(createVarcharType(5), VARCHAR);
        assertNeverFails(createCharType(5), VARCHAR);
        assertNeverFails(createTimeType(3), createTimeType(9));
        assertNeverFails(createTimeType(3), createTimeWithTimeZoneType(3));
        assertNeverFails(createTimeWithTimeZoneType(3), createTimeWithTimeZoneType(9));
        assertNeverFails(createTimestampType(0), createTimestampType(12));
        assertNeverFails(createTimestampWithTimeZoneType(0), createTimestampWithTimeZoneType(12));
    }

    @Test
    void testDecimalCappedAtMaximumPrecision()
    {
        // The common type of a wide decimal and a scaled one keeps the scale and loses integer digits
        assertMayFail(createDecimalType(38, 0), createDecimalType(38, 20));
        assertMayFail(createDecimalType(19, 0), createDecimalType(38, 20));
        assertMayFail(BIGINT, createDecimalType(38, 20));
        assertMayFail(INTEGER, createDecimalType(9, 0));
    }

    @Test
    void testDateAndTimestampToTimestampWithTimeZone()
    {
        // Every precision of a timestamp with time zone holds the instant in milliseconds
        for (int precision : new int[] {0, 3, 6, 9, 12}) {
            assertMayFail(DATE, createTimestampWithTimeZoneType(precision));
            assertMayFail(createTimestampType(precision), createTimestampWithTimeZoneType(precision));
            assertMayFail(DATE, createTimestampType(precision));
        }
    }

    @Test
    void testStringToPattern()
    {
        assertMayFail(VARCHAR, JONI_REGEXP);
        assertMayFail(createCharType(5), JONI_REGEXP);
        assertMayFail(VARCHAR, LIKE_PATTERN);
    }

    @Test
    void testUnlistedCoercionMayFail()
    {
        assertMayFail(SMALLINT, TINYINT);
        assertMayFail(DOUBLE, REAL);
        assertMayFail(createDecimalType(10, 2), INTEGER);
    }

    @Test
    void testStructuralTypes()
    {
        assertNeverFails(new ArrayType(INTEGER), new ArrayType(BIGINT));
        assertMayFail(new ArrayType(DATE), new ArrayType(createTimestampType(3)));
        assertMayFail(new ArrayType(createDecimalType(38, 0)), new ArrayType(createDecimalType(38, 20)));

        assertNeverFails(RowType.anonymous(List.of(INTEGER, VARCHAR)), RowType.anonymous(List.of(BIGINT, VARCHAR)));
        assertMayFail(RowType.anonymous(List.of(INTEGER, DATE)), RowType.anonymous(List.of(BIGINT, createTimestampType(3))));
        assertThatThrownBy(() -> mayFail(RowType.anonymous(List.of(INTEGER)), RowType.anonymous(List.of(BIGINT, BIGINT))))
                .isInstanceOf(IllegalArgumentException.class);

        // A map coercion may produce duplicate keys
        TypeOperators typeOperators = new TypeOperators();
        assertMayFail(new MapType(INTEGER, INTEGER, typeOperators), new MapType(BIGINT, BIGINT, typeOperators));
    }

    private static void assertNeverFails(Type source, Type target)
    {
        assertThat(mayFail(source, target)).as("%s -> %s", source, target).isFalse();
    }

    private static void assertMayFail(Type source, Type target)
    {
        assertThat(mayFail(source, target)).as("%s -> %s", source, target).isTrue();
    }
}
