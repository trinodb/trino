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

import com.google.common.collect.ImmutableSet;
import io.trino.FeaturesConfig;
import io.trino.metadata.TestingFunctionResolution;
import io.trino.metadata.TypeRegistry;
import io.trino.spi.type.ArrayType;
import io.trino.spi.type.MapType;
import io.trino.spi.type.Type;
import io.trino.spi.type.TypeManager;
import io.trino.spi.type.TypeOperators;
import org.assertj.core.api.Assertions;
import org.junit.jupiter.api.Test;

import java.util.Collection;
import java.util.Optional;
import java.util.Set;

import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.CharType.createCharType;
import static io.trino.spi.type.DateType.DATE;
import static io.trino.spi.type.DecimalType.createDecimalType;
import static io.trino.spi.type.DoubleType.DOUBLE;
import static io.trino.spi.type.IntegerType.INTEGER;
import static io.trino.spi.type.IntervalField.DAY;
import static io.trino.spi.type.IntervalField.HOUR;
import static io.trino.spi.type.IntervalField.MINUTE;
import static io.trino.spi.type.IntervalField.MONTH;
import static io.trino.spi.type.IntervalField.SECOND;
import static io.trino.spi.type.IntervalField.YEAR;
import static io.trino.spi.type.RealType.REAL;
import static io.trino.spi.type.RowType.anonymousRow;
import static io.trino.spi.type.RowType.field;
import static io.trino.spi.type.RowType.rowType;
import static io.trino.spi.type.SmallintType.SMALLINT;
import static io.trino.spi.type.TimeType.TIME_MILLIS;
import static io.trino.spi.type.TimeType.createTimeType;
import static io.trino.spi.type.TimeWithTimeZoneType.TIME_TZ_MILLIS;
import static io.trino.spi.type.TimeWithTimeZoneType.createTimeWithTimeZoneType;
import static io.trino.spi.type.TimestampType.TIMESTAMP_MILLIS;
import static io.trino.spi.type.TimestampType.createTimestampType;
import static io.trino.spi.type.TimestampWithTimeZoneType.TIMESTAMP_TZ_MILLIS;
import static io.trino.spi.type.TimestampWithTimeZoneType.createTimestampWithTimeZoneType;
import static io.trino.spi.type.TinyintType.TINYINT;
import static io.trino.spi.type.VarbinaryType.VARBINARY;
import static io.trino.spi.type.VarcharType.VARCHAR;
import static io.trino.spi.type.VarcharType.createUnboundedVarcharType;
import static io.trino.spi.type.VarcharType.createVarcharType;
import static io.trino.type.CharVarcharCoercion.LEGACY;
import static io.trino.type.CharVarcharCoercion.SQL_STANDARD;
import static io.trino.type.IntervalDayTimeType.createIntervalDayTimeType;
import static io.trino.type.IntervalYearMonthType.createIntervalYearMonthType;
import static io.trino.type.JoniRegexpType.JONI_REGEXP;
import static io.trino.type.JsonPathType.JSON_PATH;
import static io.trino.type.Re2JRegexpType.RE2J_REGEXP_SIGNATURE;
import static io.trino.type.RegulatorRegexpType.REGULATOR_REGEXP;
import static io.trino.type.UnknownType.UNKNOWN;
import static java.lang.String.format;
import static java.util.Objects.requireNonNull;
import static org.assertj.core.api.Fail.fail;

public class TestTypeCoercion
{
    private final TestingFunctionResolution functionResolution = new TestingFunctionResolution();
    private final TypeManager typeManager = functionResolution.getPlannerContext().getTypeManager();
    private final Collection<Type> standardTypes = new TypeRegistry(new TypeOperators(), new FeaturesConfig()).getTypes();
    private final Type re2jType = typeManager.getType(RE2J_REGEXP_SIGNATURE);
    private final TypeCoercion typeCoercion = new TypeCoercion(typeManager::getType, SQL_STANDARD);

    private Type mapType(Type keyType, Type valueType)
    {
        return new MapType(keyType, valueType, typeManager.getTypeOperators());
    }

    @Test
    public void testIntervalCompatibility()
    {
        // a narrower leading precision coerces to a wider one, like decimal(1) to decimal(2)
        assertThat(createIntervalDayTimeType(DAY, DAY, 1, 0), createIntervalDayTimeType(DAY, DAY, 2, 0))
                .hasCommonSuperType(createIntervalDayTimeType(DAY, DAY, 2, 0)).canCoerceFirstToSecondOnly();
        assertThat(createIntervalYearMonthType(YEAR, YEAR, 1), createIntervalYearMonthType(YEAR, YEAR, 2))
                .hasCommonSuperType(createIntervalYearMonthType(YEAR, YEAR, 2)).canCoerceFirstToSecondOnly();

        // a finer leading field widens only as far as its range fits in the coarser field: a full
        // interval hour(10) spans the whole day field (day(9)), while a short interval hour(2) needs only
        // day(1) — not the day field maximum
        assertThat(createIntervalDayTimeType(HOUR, HOUR, 10, 0), createIntervalDayTimeType(DAY, DAY, 5, 0))
                .hasCommonSuperType(createIntervalDayTimeType(DAY, HOUR, 9, 0));
        assertThat(createIntervalDayTimeType(HOUR, HOUR, 2, 0), createIntervalDayTimeType(DAY, DAY, 1, 0))
                .hasCommonSuperType(createIntervalDayTimeType(DAY, HOUR, 1, 0));

        // a leading precision beyond the field maximum saturates at that maximum, like decimal capping
        // at 38: an out-of-range day(10) coerces to day(9) rather than overflowing
        assertThat(createIntervalDayTimeType(DAY, DAY, 10, 0), createIntervalDayTimeType(DAY, DAY, 2, 0))
                .hasCommonSuperType(createIntervalDayTimeType(DAY, DAY, 9, 0));

        // widening to a coarser qualifier in the same class
        assertThat(createIntervalDayTimeType(SECOND, SECOND), createIntervalDayTimeType(DAY, SECOND))
                .hasCommonSuperType(createIntervalDayTimeType(DAY, SECOND)).canCoerceFirstToSecondOnly();
        assertThat(createIntervalDayTimeType(MINUTE, MINUTE), createIntervalDayTimeType(HOUR, MINUTE))
                .hasCommonSuperType(createIntervalDayTimeType(HOUR, MINUTE)).canCoerceFirstToSecondOnly();
        assertThat(createIntervalYearMonthType(MONTH, MONTH), createIntervalYearMonthType(YEAR, MONTH))
                .hasCommonSuperType(createIntervalYearMonthType(YEAR, MONTH)).canCoerceFirstToSecondOnly();

        // the common super qualifier may be a third type that neither operand can reach by widening alone
        assertThat(createIntervalDayTimeType(HOUR, MINUTE), createIntervalDayTimeType(MINUTE, SECOND))
                .hasCommonSuperType(createIntervalDayTimeType(HOUR, SECOND)).cannotCoerceToEachOther();

        // year-month and day-time intervals are never compatible
        assertThat(createIntervalYearMonthType(YEAR, MONTH), createIntervalDayTimeType(DAY, SECOND)).isIncompatible();
        assertThat(createIntervalYearMonthType(MONTH, MONTH), createIntervalDayTimeType(SECOND, SECOND)).isIncompatible();
    }

    @Test
    public void testIntervalCommonTypeDecimalBoundaries()
    {
        for (int precision = 1; precision <= 12; precision++) {
            assertThat(createIntervalDayTimeType(MINUTE, MINUTE, precision, 0), createIntervalDayTimeType(HOUR, HOUR, 1, 0))
                    .hasCommonSuperType(createIntervalDayTimeType(HOUR, MINUTE, Math.min(10, Math.max(1, precision - 1)), 0));
        }
        for (int precision = 1; precision <= 10; precision++) {
            assertThat(createIntervalYearMonthType(MONTH, MONTH, precision), createIntervalYearMonthType(YEAR, YEAR, 1))
                    .hasCommonSuperType(createIntervalYearMonthType(YEAR, MONTH, Math.max(1, precision - 1)));
        }
        assertThat(createIntervalDayTimeType(HOUR, SECOND, 3, 12), createIntervalDayTimeType(DAY, DAY, 1, 0))
                .hasCommonSuperType(createIntervalDayTimeType(DAY, SECOND, 2, 12));
        assertThat(createIntervalDayTimeType(SECOND, SECOND, 6, 12), createIntervalDayTimeType(DAY, DAY, 1, 0))
                .hasCommonSuperType(createIntervalDayTimeType(DAY, SECOND, 2, 12));
        assertThat(createIntervalDayTimeType(SECOND, SECOND, 4, 6), createIntervalDayTimeType(MINUTE, MINUTE, 1, 0))
                .hasCommonSuperType(createIntervalDayTimeType(MINUTE, SECOND, 3, 6));
    }

    @Test
    public void testTypeCompatibility()
    {
        assertThat(UNKNOWN, UNKNOWN).hasCommonSuperType(UNKNOWN).canCoerceToEachOther();
        assertThat(BIGINT, BIGINT).hasCommonSuperType(BIGINT).canCoerceToEachOther();
        assertThat(UNKNOWN, BIGINT).hasCommonSuperType(BIGINT).canCoerceFirstToSecondOnly();

        assertThat(BIGINT, DOUBLE).hasCommonSuperType(DOUBLE).canCoerceFirstToSecondOnly();

        // date / timestamp
        assertThat(DATE, createTimestampType(0)).hasCommonSuperType(createTimestampType(0));
        assertThat(DATE, createTimestampType(2)).hasCommonSuperType(createTimestampType(2));
        assertThat(DATE, TIMESTAMP_MILLIS).hasCommonSuperType(TIMESTAMP_MILLIS).canCoerceFirstToSecondOnly();
        assertThat(DATE, createTimestampType(7)).hasCommonSuperType(createTimestampType(7));

        // date / timestamp with time zone
        assertThat(DATE, createTimestampWithTimeZoneType(0)).hasCommonSuperType(createTimestampWithTimeZoneType(0));
        assertThat(DATE, createTimestampWithTimeZoneType(2)).hasCommonSuperType(createTimestampWithTimeZoneType(2));
        assertThat(DATE, TIMESTAMP_TZ_MILLIS).hasCommonSuperType(TIMESTAMP_TZ_MILLIS).canCoerceFirstToSecondOnly();
        assertThat(DATE, createTimestampWithTimeZoneType(7)).hasCommonSuperType(createTimestampWithTimeZoneType(7));

        assertThat(TIME_MILLIS, TIME_TZ_MILLIS).hasCommonSuperType(TIME_TZ_MILLIS).canCoerceFirstToSecondOnly();
        assertThat(TIMESTAMP_MILLIS, TIMESTAMP_TZ_MILLIS).hasCommonSuperType(TIMESTAMP_TZ_MILLIS).canCoerceFirstToSecondOnly();
        assertThat(VARCHAR, JONI_REGEXP).hasCommonSuperType(JONI_REGEXP).canCoerceFirstToSecondOnly();
        assertThat(VARCHAR, REGULATOR_REGEXP).hasCommonSuperType(REGULATOR_REGEXP).canCoerceFirstToSecondOnly();
        assertThat(VARCHAR, re2jType).hasCommonSuperType(re2jType).canCoerceFirstToSecondOnly();
        assertThat(VARCHAR, JSON_PATH).hasCommonSuperType(JSON_PATH).canCoerceFirstToSecondOnly();

        assertThat(REAL, DOUBLE).hasCommonSuperType(DOUBLE).canCoerceFirstToSecondOnly();
        assertThat(REAL, TINYINT).hasCommonSuperType(REAL).canCoerceSecondToFirstOnly();
        assertThat(REAL, SMALLINT).hasCommonSuperType(REAL).canCoerceSecondToFirstOnly();
        assertThat(REAL, INTEGER).hasCommonSuperType(REAL).canCoerceSecondToFirstOnly();
        assertThat(REAL, BIGINT).hasCommonSuperType(REAL).canCoerceSecondToFirstOnly();

        assertThat(TIMESTAMP_MILLIS, TIME_TZ_MILLIS).isIncompatible();
        assertThat(VARBINARY, VARCHAR).isIncompatible();

        assertThat(UNKNOWN, new ArrayType(BIGINT)).hasCommonSuperType(new ArrayType(BIGINT)).canCoerceFirstToSecondOnly();
        assertThat(new ArrayType(BIGINT), new ArrayType(DOUBLE)).hasCommonSuperType(new ArrayType(DOUBLE)).canCoerceFirstToSecondOnly();
        assertThat(new ArrayType(BIGINT), new ArrayType(UNKNOWN)).hasCommonSuperType(new ArrayType(BIGINT)).canCoerceSecondToFirstOnly();
        assertThat(mapType(BIGINT, DOUBLE), mapType(BIGINT, DOUBLE)).hasCommonSuperType(mapType(BIGINT, DOUBLE)).canCoerceToEachOther();
        assertThat(mapType(BIGINT, DOUBLE), mapType(DOUBLE, DOUBLE)).hasCommonSuperType(mapType(DOUBLE, DOUBLE)).canCoerceFirstToSecondOnly();

        // time / time
        assertThat(createTimeType(5), createTimeType(9)).hasCommonSuperType(createTimeType(9));
        assertThat(createTimeType(9), createTimeType(5)).hasCommonSuperType(createTimeType(9));

        // time / time with time zone
        assertThat(createTimeType(5), createTimeWithTimeZoneType(9)).hasCommonSuperType(createTimeWithTimeZoneType(9));
        assertThat(createTimeType(9), createTimeWithTimeZoneType(5)).hasCommonSuperType(createTimeWithTimeZoneType(9));
        assertThat(createTimeWithTimeZoneType(5), createTimeType(9)).hasCommonSuperType(createTimeWithTimeZoneType(9));
        assertThat(createTimeWithTimeZoneType(9), createTimeType(5)).hasCommonSuperType(createTimeWithTimeZoneType(9));

        // time with time zone / time with time zone
        assertThat(createTimeWithTimeZoneType(5), createTimeWithTimeZoneType(9)).hasCommonSuperType(createTimeWithTimeZoneType(9));
        assertThat(createTimeWithTimeZoneType(9), createTimeWithTimeZoneType(5)).hasCommonSuperType(createTimeWithTimeZoneType(9));

        assertThat(
                rowType(field("a", BIGINT), field("b", DOUBLE), field("c", VARCHAR)),
                rowType(field("a", BIGINT), field("b", DOUBLE), field("c", VARCHAR)))
                .hasCommonSuperType(rowType(field("a", BIGINT), field("b", DOUBLE), field("c", VARCHAR)))
                .canCoerceToEachOther();

        assertThat(createDecimalType(22, 1), createDecimalType(23, 1)).hasCommonSuperType(createDecimalType(23, 1)).canCoerceFirstToSecondOnly();
        assertThat(BIGINT, createDecimalType(23, 1)).hasCommonSuperType(createDecimalType(23, 1)).canCoerceFirstToSecondOnly();
        assertThat(BIGINT, createDecimalType(18, 0)).hasCommonSuperType(createDecimalType(19, 0)).cannotCoerceToEachOther();
        assertThat(BIGINT, createDecimalType(19, 0)).hasCommonSuperType(createDecimalType(19, 0)).canCoerceFirstToSecondOnly();
        assertThat(BIGINT, createDecimalType(37, 1)).hasCommonSuperType(createDecimalType(37, 1)).canCoerceFirstToSecondOnly();
        assertThat(REAL, createDecimalType(37, 1)).hasCommonSuperType(REAL).canCoerceSecondToFirstOnly();
        assertThat(new ArrayType(createDecimalType(23, 1)), new ArrayType(createDecimalType(22, 1))).hasCommonSuperType(new ArrayType(createDecimalType(23, 1))).canCoerceSecondToFirstOnly();
        assertThat(new ArrayType(BIGINT), new ArrayType(createDecimalType(2, 1))).hasCommonSuperType(new ArrayType(createDecimalType(20, 1))).cannotCoerceToEachOther();
        assertThat(new ArrayType(BIGINT), new ArrayType(createDecimalType(20, 1))).hasCommonSuperType(new ArrayType(createDecimalType(20, 1))).canCoerceFirstToSecondOnly();

        assertThat(createDecimalType(3, 2), DOUBLE).hasCommonSuperType(DOUBLE).canCoerceFirstToSecondOnly();
        assertThat(createDecimalType(22, 1), DOUBLE).hasCommonSuperType(DOUBLE).canCoerceFirstToSecondOnly();
        assertThat(createDecimalType(37, 1), DOUBLE).hasCommonSuperType(DOUBLE).canCoerceFirstToSecondOnly();
        assertThat(createDecimalType(37, 37), DOUBLE).hasCommonSuperType(DOUBLE).canCoerceFirstToSecondOnly();

        assertThat(createDecimalType(22, 1), REAL).hasCommonSuperType(REAL).canCoerceFirstToSecondOnly();
        assertThat(createDecimalType(3, 2), REAL).hasCommonSuperType(REAL).canCoerceFirstToSecondOnly();
        assertThat(createDecimalType(37, 37), REAL).hasCommonSuperType(REAL).canCoerceFirstToSecondOnly();

        assertThat(INTEGER, createDecimalType(23, 1)).hasCommonSuperType(createDecimalType(23, 1)).canCoerceFirstToSecondOnly();
        assertThat(INTEGER, createDecimalType(9, 0)).hasCommonSuperType(createDecimalType(10, 0)).cannotCoerceToEachOther();
        assertThat(INTEGER, createDecimalType(10, 0)).hasCommonSuperType(createDecimalType(10, 0)).canCoerceFirstToSecondOnly();
        assertThat(INTEGER, createDecimalType(37, 1)).hasCommonSuperType(createDecimalType(37, 1)).canCoerceFirstToSecondOnly();

        assertThat(TINYINT, createDecimalType(2, 0)).hasCommonSuperType(createDecimalType(3, 0)).cannotCoerceToEachOther();
        assertThat(TINYINT, createDecimalType(9, 0)).hasCommonSuperType(createDecimalType(9, 0)).canCoerceFirstToSecondOnly();
        assertThat(TINYINT, createDecimalType(2, 1)).hasCommonSuperType(createDecimalType(4, 1)).cannotCoerceToEachOther();
        assertThat(TINYINT, createDecimalType(3, 0)).hasCommonSuperType(createDecimalType(3, 0)).canCoerceFirstToSecondOnly();
        assertThat(TINYINT, createDecimalType(37, 1)).hasCommonSuperType(createDecimalType(37, 1)).canCoerceFirstToSecondOnly();

        assertThat(SMALLINT, createDecimalType(37, 1)).hasCommonSuperType(createDecimalType(37, 1)).canCoerceFirstToSecondOnly();
        assertThat(SMALLINT, createDecimalType(4, 0)).hasCommonSuperType(createDecimalType(5, 0)).cannotCoerceToEachOther();
        assertThat(SMALLINT, createDecimalType(5, 0)).hasCommonSuperType(createDecimalType(5, 0)).canCoerceFirstToSecondOnly();
        assertThat(SMALLINT, createDecimalType(2, 0)).hasCommonSuperType(createDecimalType(5, 0)).cannotCoerceToEachOther();
        assertThat(SMALLINT, createDecimalType(9, 0)).hasCommonSuperType(createDecimalType(9, 0)).canCoerceFirstToSecondOnly();
        assertThat(SMALLINT, createDecimalType(2, 1)).hasCommonSuperType(createDecimalType(6, 1)).cannotCoerceToEachOther();

        assertThat(createCharType(42), createCharType(40)).hasCommonSuperType(createCharType(42)).canCoerceSecondToFirstOnly();
        assertThat(createCharType(42), createCharType(44)).hasCommonSuperType(createCharType(44)).canCoerceFirstToSecondOnly();
        assertThat(createVarcharType(42), createVarcharType(42)).hasCommonSuperType(createVarcharType(42)).canCoerceToEachOther();
        assertThat(createVarcharType(42), createVarcharType(44)).hasCommonSuperType(createVarcharType(44)).canCoerceFirstToSecondOnly();
        assertThat(createCharType(40), createVarcharType(42)).hasCommonSuperType(createVarcharType(42)).canCoerceFirstToSecondOnly();
        assertThat(createCharType(42), createVarcharType(42)).hasCommonSuperType(createVarcharType(42)).canCoerceFirstToSecondOnly();
        assertThat(createCharType(44), createVarcharType(42)).hasCommonSuperType(createVarcharType(44)).cannotCoerceToEachOther();

        assertThat(createCharType(42), JONI_REGEXP).hasCommonSuperType(JONI_REGEXP).canCoerceFirstToSecondOnly();
        assertThat(createCharType(42), REGULATOR_REGEXP).hasCommonSuperType(REGULATOR_REGEXP).canCoerceFirstToSecondOnly();
        assertThat(createCharType(42), JSON_PATH).hasCommonSuperType(JSON_PATH).canCoerceFirstToSecondOnly();
        assertThat(createCharType(42), re2jType).hasCommonSuperType(re2jType).canCoerceFirstToSecondOnly();

        assertThat(anonymousRow(createVarcharType(2)), anonymousRow(createVarcharType(5)))
                .hasCommonSuperType(anonymousRow(createVarcharType(5)))
                .canCoerceFirstToSecondOnly();

        assertThat(rowType(field("a", INTEGER)), rowType(field("a", BIGINT)))
                .hasCommonSuperType(rowType(field("a", BIGINT)))
                .canCoerceFirstToSecondOnly();

        assertThat(rowType(field("a", INTEGER)), rowType(field("b", BIGINT)))
                .hasCommonSuperType(anonymousRow(BIGINT))
                .canCoerceFirstToSecondOnly();

        assertThat(anonymousRow(INTEGER), rowType(field("b", BIGINT)))
                .hasCommonSuperType(anonymousRow(BIGINT))
                .canCoerceFirstToSecondOnly();

        assertThat(
                rowType(field("a", INTEGER)),
                rowType(field("a", createVarcharType(2))))
                .isIncompatible();

        assertThat(
                rowType(field("a", INTEGER)),
                rowType(field("a", INTEGER), field("b", createVarcharType(2))))
                .isIncompatible();

        assertThat(
                rowType(field("a", INTEGER), field("b", createVarcharType(2))),
                rowType(field("a", BIGINT), field("b", createVarcharType(5))))
                .hasCommonSuperType(rowType(field("a", BIGINT), field("b", createVarcharType(5))))
                .canCoerceFirstToSecondOnly();

        assertThat(
                rowType(field("a", INTEGER), field("b", createVarcharType(2))),
                rowType(field(BIGINT), field("b", createVarcharType(5))))
                .hasCommonSuperType(rowType(field(BIGINT), field("b", createVarcharType(5))))
                .canCoerceFirstToSecondOnly();

        assertThat(
                rowType(field("a", INTEGER), field("b", createVarcharType(5))),
                rowType(field("c", BIGINT), field("d", createVarcharType(2))))
                .hasCommonSuperType(anonymousRow(BIGINT, createVarcharType(5)))
                .cannotCoerceToEachOther();

        assertThat(
                rowType(field("a", rowType(field("c", INTEGER), field("b", createVarcharType(2))))),
                rowType(field(rowType(field("c", INTEGER), field(createVarcharType(5))))))
                .hasCommonSuperType(rowType(field(rowType(field("c", INTEGER), field(createVarcharType(5))))))
                .canCoerceFirstToSecondOnly();

        assertThat(
                rowType(field("a", rowType(field("c", INTEGER), field("b", createVarcharType(2))))),
                rowType(field("a", rowType(field("c", INTEGER), field("b", createVarcharType(5))))))
                .hasCommonSuperType(rowType(field("a", rowType(field("c", INTEGER), field("b", createVarcharType(5))))))
                .canCoerceFirstToSecondOnly();

        assertThat(
                rowType(field("a", rowType(field("c", INTEGER), field("b", createVarcharType(5))))),
                rowType(field("d", rowType(field("e", INTEGER), field("b", createVarcharType(5))))))
                .hasCommonSuperType(rowType(field(rowType(field(INTEGER), field("b", createVarcharType(5))))))
                .canCoerceToEachOther();
    }

    @Test
    public void testCoerceTypeBase()
    {
        Assertions.assertThat(typeCoercion.coerceTypeBase(createDecimalType(21, 1), "decimal")).isEqualTo(Optional.of(createDecimalType(21, 1)));
        Assertions.assertThat(typeCoercion.coerceTypeBase(BIGINT, "decimal")).isEqualTo(Optional.of(createDecimalType(19, 0)));
        Assertions.assertThat(typeCoercion.coerceTypeBase(INTEGER, "decimal")).isEqualTo(Optional.of(createDecimalType(10, 0)));
        Assertions.assertThat(typeCoercion.coerceTypeBase(TINYINT, "decimal")).isEqualTo(Optional.of(createDecimalType(3, 0)));
        Assertions.assertThat(typeCoercion.coerceTypeBase(SMALLINT, "decimal")).isEqualTo(Optional.of(createDecimalType(5, 0)));
    }

    @Test
    public void testInjectiveCoercion()
    {
        Assertions.assertThat(typeCoercion.isInjectiveCoercion(INTEGER, BIGINT)).isTrue();
        Assertions.assertThat(typeCoercion.isInjectiveCoercion(BIGINT, DOUBLE)).isFalse();
        Assertions.assertThat(typeCoercion.isInjectiveCoercion(TIMESTAMP_TZ_MILLIS, createTimestampWithTimeZoneType(6))).isTrue();
        Assertions.assertThat(typeCoercion.isInjectiveCoercion(TIME_TZ_MILLIS, createTimeWithTimeZoneType(6))).isTrue();
        Assertions.assertThat(typeCoercion.isInjectiveCoercion(TIMESTAMP_MILLIS, TIMESTAMP_TZ_MILLIS)).isFalse();
        Assertions.assertThat(typeCoercion.isInjectiveCoercion(TIME_MILLIS, TIME_TZ_MILLIS)).isFalse();

        Assertions.assertThat(typeCoercion.isInjectiveCoercion(anonymousRow(INTEGER, BIGINT), anonymousRow(BIGINT, BIGINT))).isTrue();
        Assertions.assertThat(typeCoercion.isInjectiveCoercion(anonymousRow(INTEGER, TIMESTAMP_TZ_MILLIS), anonymousRow(BIGINT, TIMESTAMP_TZ_MILLIS))).isTrue();
        Assertions.assertThat(typeCoercion.isInjectiveCoercion(anonymousRow(INTEGER, BIGINT), anonymousRow(BIGINT, DOUBLE))).isFalse();
        Assertions.assertThat(typeCoercion.isInjectiveCoercion(new ArrayType(BIGINT), new ArrayType(DOUBLE))).isFalse();
        Assertions.assertThat(typeCoercion.isInjectiveCoercion(mapType(BIGINT, INTEGER), mapType(DOUBLE, INTEGER))).isFalse();
        Assertions.assertThat(typeCoercion.isInjectiveCoercion(mapType(INTEGER, BIGINT), mapType(INTEGER, DOUBLE))).isFalse();

        TypeCoercion legacyTypeCoercion = new TypeCoercion(typeManager::getType, LEGACY);
        Assertions.assertThat(legacyTypeCoercion.isInjectiveCoercion(createVarcharType(5), createCharType(5))).isFalse();
    }

    @Test
    public void testCanCoerceIsTransitive()
    {
        Set<Type> types = getStandardPrimitiveTypes();
        for (Type transitiveType : types) {
            for (Type resultType : types) {
                if (typeCoercion.canCoerce(transitiveType, resultType)) {
                    for (Type sourceType : types) {
                        if (typeCoercion.canCoerce(sourceType, transitiveType)) {
                            if (!typeCoercion.canCoerce(sourceType, resultType)) {
                                fail(format(
                                        "'%s' -> '%s' coercion is missing when transitive coercion is possible: '%s' -> '%s' -> '%s'",
                                        sourceType,
                                        resultType,
                                        sourceType,
                                        transitiveType,
                                        resultType));
                            }
                        }
                    }
                }
            }
        }
    }

    @Test
    public void testCastOperatorsExistForCoercions()
    {
        Set<Type> types = getStandardPrimitiveTypes();
        for (Type sourceType : types) {
            for (Type resultType : types) {
                if (typeCoercion.canCoerce(sourceType, resultType) && sourceType != UNKNOWN && resultType != UNKNOWN) {
                    try {
                        functionResolution.getCoercion(sourceType, resultType);
                    }
                    catch (Exception e) {
                        fail(format("'%s' -> '%s' coercion exists but there is no cast operator", sourceType, resultType), e);
                    }
                }
            }
        }
    }

    private Set<Type> getStandardPrimitiveTypes()
    {
        ImmutableSet.Builder<Type> builder = ImmutableSet.builder();
        // add unparametrized types
        builder.addAll(standardTypes);
        // add corner cases for parametrized types
        builder.add(createDecimalType(1, 0));
        builder.add(createDecimalType(17, 0));
        builder.add(createDecimalType(38, 0));
        builder.add(createDecimalType(17, 17));
        builder.add(createDecimalType(38, 38));
        builder.add(createVarcharType(0));
        builder.add(createUnboundedVarcharType());
        builder.add(createCharType(0));
        builder.add(createCharType(42));
        return builder.build();
    }

    private CompatibilityAssertion assertThat(Type firstType, Type secondType)
    {
        Optional<Type> commonSuperType1 = typeCoercion.getCommonSuperType(firstType, secondType);
        Optional<Type> commonSuperType2 = typeCoercion.getCommonSuperType(secondType, firstType);
        Assertions.assertThat(commonSuperType1)
                .describedAs("Expected getCommonSuperType to return the same result when invoked in either order")
                .isEqualTo(commonSuperType2);
        boolean canCoerceFirstToSecond = typeCoercion.canCoerce(firstType, secondType);
        boolean canCoerceSecondToFirst = typeCoercion.canCoerce(secondType, firstType);
        return new CompatibilityAssertion(commonSuperType1, canCoerceFirstToSecond, canCoerceSecondToFirst);
    }

    private static class CompatibilityAssertion
    {
        private final Optional<Type> commonSuperType;
        private final boolean canCoerceFirstToSecond;
        private final boolean canCoerceSecondToFirst;

        public CompatibilityAssertion(Optional<Type> commonSuperType, boolean canCoerceFirstToSecond, boolean canCoerceSecondToFirst)
        {
            this.commonSuperType = requireNonNull(commonSuperType, "commonSuperType is null");

            // Assert that: (canFirstCoerceToSecond || canSecondCoerceToFirst) => commonSuperType.isPresent
            Assertions.assertThat(!(canCoerceFirstToSecond || canCoerceSecondToFirst) || commonSuperType.isPresent())
                    .describedAs("Expected canCoercion to be false when there is no commonSuperType")
                    .isTrue();
            this.canCoerceFirstToSecond = canCoerceFirstToSecond;
            this.canCoerceSecondToFirst = canCoerceSecondToFirst;
        }

        public void isIncompatible()
        {
            Assertions.assertThat(commonSuperType.isEmpty())
                    .describedAs("Expected to be incompatible")
                    .isTrue();
        }

        public CompatibilityAssertion hasCommonSuperType(Type expected)
        {
            Assertions.assertThat(commonSuperType.isPresent())
                    .describedAs("Expected commonSuperType to be present")
                    .isTrue();
            Assertions.assertThat(commonSuperType.get())
                    .describedAs("commonSuperType")
                    .isEqualTo(expected);
            return this;
        }

        public CompatibilityAssertion canCoerceToEachOther()
        {
            Assertions.assertThat(canCoerceFirstToSecond)
                    .describedAs("Expected first be coercible to second")
                    .isTrue();
            Assertions.assertThat(canCoerceSecondToFirst)
                    .describedAs("Expected second be coercible to first")
                    .isTrue();
            return this;
        }

        public CompatibilityAssertion canCoerceFirstToSecondOnly()
        {
            Assertions.assertThat(canCoerceFirstToSecond)
                    .describedAs("Expected first be coercible to second")
                    .isTrue();
            Assertions.assertThat(canCoerceSecondToFirst)
                    .describedAs("Expected second NOT be coercible to first")
                    .isFalse();
            return this;
        }

        public CompatibilityAssertion canCoerceSecondToFirstOnly()
        {
            Assertions.assertThat(canCoerceFirstToSecond)
                    .describedAs("Expected first NOT be coercible to second")
                    .isFalse();
            Assertions.assertThat(canCoerceSecondToFirst)
                    .describedAs("Expected second be coercible to first")
                    .isTrue();
            return this;
        }

        public CompatibilityAssertion cannotCoerceToEachOther()
        {
            Assertions.assertThat(canCoerceFirstToSecond)
                    .describedAs("Expected first NOT be coercible to second")
                    .isFalse();
            Assertions.assertThat(canCoerceSecondToFirst)
                    .describedAs("Expected second NOT be coercible to first")
                    .isFalse();
            return this;
        }
    }
}
