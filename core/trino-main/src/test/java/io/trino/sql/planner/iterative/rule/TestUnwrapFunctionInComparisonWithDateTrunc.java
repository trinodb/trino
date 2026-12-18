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
package io.trino.sql.planner.iterative.rule;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import io.trino.metadata.ResolvedFunction;
import io.trino.metadata.TestingFunctionResolution;
import io.trino.spi.type.Type;
import io.trino.sql.ir.Call;
import io.trino.sql.ir.ComparisonOperator;
import io.trino.sql.ir.Constant;
import io.trino.sql.ir.Expression;
import io.trino.sql.ir.Reference;
import io.trino.sql.planner.assertions.BasePlanTest;
import io.trino.type.DateTimes;
import io.trino.util.DateTimeUtils;
import org.junit.jupiter.api.Test;

import java.util.List;

import static io.airlift.slice.Slices.utf8Slice;
import static io.trino.SessionTestUtils.TEST_SESSION;
import static io.trino.SystemSessionProperties.FUNCTION_PREIMAGES_ENABLED;
import static io.trino.spi.type.DateType.DATE;
import static io.trino.spi.type.TimestampType.createTimestampType;
import static io.trino.spi.type.VarcharType.createVarcharType;
import static io.trino.sql.analyzer.TypeDescriptorProvider.fromTypes;
import static io.trino.sql.ir.ComparisonOperator.EQUAL;
import static io.trino.sql.ir.ComparisonOperator.GREATER_THAN_OR_EQUAL;
import static io.trino.sql.ir.ComparisonOperator.IDENTICAL;
import static io.trino.sql.ir.ComparisonOperator.LESS_THAN;
import static io.trino.sql.ir.ComparisonOperator.NOT_EQUAL;
import static io.trino.sql.ir.TestingIr.comparison;
import static io.trino.sql.planner.TestingSymbolAllocator.emptySymbolAllocator;
import static org.assertj.core.api.Assertions.assertThat;

/// `date_trunc` fails when the start of the unit falls below the minimum of its type, so a
/// comparison over it keeps the function unless the unit cannot fail. Domain extraction still
/// prunes through the function; see `TestComparisonPreimages`.
public class TestUnwrapFunctionInComparisonWithDateTrunc
        extends BasePlanTest
{
    private static final TestingFunctionResolution FUNCTIONS = new TestingFunctionResolution();

    public TestUnwrapFunctionInComparisonWithDateTrunc()
    {
        super(ImmutableMap.of(FUNCTION_PREIMAGES_ENABLED, "true"));
    }

    @Test
    public void testDateDayIsRemoved()
    {
        // Truncating a date to its day returns the date, so it cannot fail
        Expression truncated = dateTrunc("day", new Reference(DATE, "a"));
        assertThat(unwrap(comparison(EQUAL, truncated, dateConstant("2024-01-01"))))
                .isEqualTo(comparison(EQUAL, new Reference(DATE, "a"), dateConstant("2024-01-01")));
    }

    @Test
    public void testTruncationThatMayFailIsKept()
    {
        for (String unit : List.of("week", "month", "quarter", "year")) {
            Expression truncated = dateTrunc(unit, new Reference(DATE, "a"));
            for (ComparisonOperator operator : List.of(EQUAL, NOT_EQUAL, LESS_THAN, GREATER_THAN_OR_EQUAL, IDENTICAL)) {
                Expression predicate = comparison(operator, truncated, dateConstant("2024-01-01"));
                assertThat(unwrap(predicate)).as("%s", predicate).isEqualTo(predicate);
            }
        }
        for (int precision : List.of(0, 3, 6, 9, 12)) {
            for (String unit : List.of("hour", "day", "week", "month", "quarter", "year")) {
                Expression truncated = dateTrunc(unit, new Reference(createTimestampType(precision), "a"));
                for (ComparisonOperator operator : List.of(EQUAL, NOT_EQUAL, LESS_THAN, GREATER_THAN_OR_EQUAL, IDENTICAL)) {
                    Expression predicate = comparison(operator, truncated, timestampConstant(precision, "2024-01-01 00:00:00"));
                    assertThat(unwrap(predicate)).as("%s", predicate).isEqualTo(predicate);
                }
            }
        }
    }

    private static Expression dateTrunc(String unit, Expression operand)
    {
        Type unitType = createVarcharType(unit.length());
        ResolvedFunction function = FUNCTIONS.resolveFunction("date_trunc", fromTypes(unitType, operand.type()));
        return new Call(function, ImmutableList.of(new Constant(unitType, utf8Slice(unit)), operand));
    }

    private static Constant dateConstant(String date)
    {
        return new Constant(DATE, (long) DateTimeUtils.parseDate(utf8Slice(date)));
    }

    private static Constant timestampConstant(int precision, String timestamp)
    {
        String value = precision == 0 ? timestamp : timestamp + "." + "0".repeat(precision);
        return new Constant(createTimestampType(precision), DateTimes.parseTimestamp(precision, value));
    }

    private static Expression unwrap(Expression expression)
    {
        return UnwrapFunctionInComparison.unwrap(FUNCTIONS.getPlannerContext(), TEST_SESSION, emptySymbolAllocator(), expression);
    }
}
