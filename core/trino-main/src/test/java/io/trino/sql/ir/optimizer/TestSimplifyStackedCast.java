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
package io.trino.sql.ir.optimizer;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import io.trino.spi.type.ArrayType;
import io.trino.spi.type.IntervalField;
import io.trino.spi.type.RowType;
import io.trino.sql.ir.Cast;
import io.trino.sql.ir.Expression;
import io.trino.sql.ir.Reference;
import io.trino.sql.ir.optimizer.rule.SimplifyStackedCast;
import org.junit.jupiter.api.Test;

import java.util.Optional;

import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.DecimalType.createDecimalType;
import static io.trino.spi.type.DoubleType.DOUBLE;
import static io.trino.spi.type.VarcharType.VARCHAR;
import static io.trino.spi.type.VarcharType.createVarcharType;
import static io.trino.sql.ir.Cast.Kind.CONVERT;
import static io.trino.sql.ir.Cast.Kind.REINTERPRET;
import static io.trino.sql.ir.optimizer.IrExpressionOptimizer.newOptimizer;
import static io.trino.sql.planner.TestingPlannerContext.PLANNER_CONTEXT;
import static io.trino.sql.planner.TestingSymbolAllocator.emptySymbolAllocator;
import static io.trino.testing.TestingSession.testSession;
import static io.trino.type.IntervalDayTimeType.createIntervalDayTimeType;
import static io.trino.type.IntervalYearMonthType.createIntervalYearMonthType;
import static io.trino.type.JsonType.JSON;
import static org.assertj.core.api.Assertions.assertThat;

public class TestSimplifyStackedCast
{
    @Test
    void testCollapse()
    {
        assertThat(optimize(
                new Cast(new Cast(new Reference(createVarcharType(5), "x"), createVarcharType(20), REINTERPRET), createVarcharType(10))))
                .describedAs("recomputes REINTERPRET kind when direct cast is widening")
                .isEqualTo(Optional.of(new Cast(new Reference(createVarcharType(5), "x"), createVarcharType(10), REINTERPRET)));

        assertThat(optimize(
                new Cast(new Cast(new Reference(createVarcharType(5), "x"), createVarcharType(20), REINTERPRET), createVarcharType(3))))
                .describedAs("keeps CONVERT kind when direct cast is narrowing")
                .isEqualTo(Optional.of(new Cast(new Reference(createVarcharType(5), "x"), createVarcharType(3), CONVERT)));

        assertThat(optimize(
                new Cast(new Cast(new Reference(createVarcharType(5), "x"), createVarcharType(20), REINTERPRET), createVarcharType(5))))
                .describedAs("round-trip cast collapses directly to inner expression")
                .isEqualTo(Optional.of(new Reference(createVarcharType(5), "x")));

        assertThat(optimize(
                new Cast(new Cast(new Reference(createVarcharType(5), "x"), createVarcharType(20), REINTERPRET), BIGINT)))
                .describedAs("cast to a different type family")
                .isEqualTo(Optional.of(new Cast(new Reference(createVarcharType(5), "x"), BIGINT, CONVERT)));

        assertThat(optimize(
                new Cast(new Cast(new Reference(createDecimalType(10, 2), "x"), createDecimalType(12, 2), REINTERPRET), createDecimalType(14, 2), REINTERPRET)))
                .describedAs("widening decimal chain")
                .isEqualTo(Optional.of(new Cast(new Reference(createDecimalType(10, 2), "x"), createDecimalType(14, 2), REINTERPRET)));

        assertThat(optimize(
                new Cast(
                        new Cast(
                                new Reference(createIntervalYearMonthType(IntervalField.YEAR, IntervalField.MONTH, 2), "x"),
                                createIntervalYearMonthType(IntervalField.YEAR, IntervalField.MONTH, 4),
                                REINTERPRET),
                        VARCHAR)))
                .describedAs("interval widening only leading precision preserves VARCHAR formatting")
                .isEqualTo(Optional.of(new Cast(
                        new Reference(createIntervalYearMonthType(IntervalField.YEAR, IntervalField.MONTH, 2), "x"),
                        VARCHAR,
                        CONVERT)));

        RowType rowVarchar5 = RowType.from(ImmutableList.of(RowType.field("a", createVarcharType(5))));
        RowType rowVarchar20 = RowType.from(ImmutableList.of(RowType.field("a", createVarcharType(20))));
        assertThat(optimize(new Cast(new Cast(new Reference(rowVarchar5, "x"), rowVarchar20, REINTERPRET), JSON)))
                .describedAs("ROW with identical field names preserves JSON serialization")
                .isEqualTo(Optional.of(new Cast(new Reference(rowVarchar5, "x"), JSON, CONVERT)));
    }

    @Test
    void testDoesNotFire()
    {
        assertThat(optimize(
                new Cast(new Cast(new Reference(createVarcharType(20), "x"), createVarcharType(5)), createVarcharType(10))))
                .describedAs("narrowing inner cast may truncate or fail")
                .isEqualTo(Optional.empty());

        assertThat(optimize(
                new Cast(new Cast(new Reference(BIGINT, "x"), DOUBLE), createVarcharType(20))))
                .describedAs("inner cast changes the value representation")
                .isEqualTo(Optional.empty());

        assertThat(optimize(
                new Cast(new Cast(new Reference(createVarcharType(5), "x"), createVarcharType(20), CONVERT), createVarcharType(10))))
                .describedAs("type-only-shaped inner cast tagged CONVERT is not a reinterpretation")
                .isEqualTo(Optional.empty());

        assertThat(optimize(new Cast(new Reference(createVarcharType(5), "x"), createVarcharType(10))))
                .describedAs("single cast")
                .isEqualTo(Optional.empty());

        RowType unnamedRow = RowType.anonymous(ImmutableList.of(BIGINT, BIGINT));
        RowType namedRow = RowType.from(ImmutableList.of(RowType.field("a", BIGINT), RowType.field("b", BIGINT)));
        assertThat(optimize(new Cast(new Cast(new Reference(unnamedRow, "x"), namedRow, REINTERPRET), JSON)))
                .describedAs("ROW field rename changes JSON object keys")
                .isEqualTo(Optional.empty());

        assertThat(optimize(new Cast(new Cast(new Reference(new ArrayType(unnamedRow), "x"), new ArrayType(namedRow), REINTERPRET), JSON)))
                .describedAs("nested ROW field rename inside ARRAY changes JSON object keys")
                .isEqualTo(Optional.empty());

        assertThat(optimize(
                new Cast(
                        new Cast(
                                new Reference(createIntervalYearMonthType(IntervalField.MONTH, IntervalField.MONTH, 2), "x"),
                                createIntervalYearMonthType(IntervalField.YEAR, IntervalField.MONTH, 2),
                                REINTERPRET),
                        VARCHAR)))
                .describedAs("changing year-month interval qualifier alters VARCHAR formatting")
                .isEqualTo(Optional.empty());

        assertThat(optimize(
                new Cast(
                        new Cast(
                                new Reference(createIntervalDayTimeType(IntervalField.SECOND, IntervalField.SECOND, 2, 0), "x"),
                                createIntervalDayTimeType(IntervalField.MINUTE, IntervalField.SECOND, 2, 3),
                                REINTERPRET),
                        VARCHAR)))
                .describedAs("changing day-time interval qualifier or fractional precision alters VARCHAR formatting")
                .isEqualTo(Optional.empty());
    }

    @Test
    void testCollapsesFullyWithOptimizer()
    {
        assertThat(newOptimizer(PLANNER_CONTEXT).process(
                new Cast(new Cast(new Reference(createVarcharType(5), "x"), createVarcharType(20), REINTERPRET), createVarcharType(5)),
                testSession(),
                emptySymbolAllocator(),
                ImmutableMap.of()))
                .isEqualTo(Optional.of(new Reference(createVarcharType(5), "x")));
    }

    private Optional<Expression> optimize(Expression expression)
    {
        return new SimplifyStackedCast(PLANNER_CONTEXT).apply(expression, testSession(), emptySymbolAllocator(), ImmutableMap.of());
    }
}
