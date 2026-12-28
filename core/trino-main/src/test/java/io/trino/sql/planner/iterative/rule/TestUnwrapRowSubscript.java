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
import io.trino.spi.type.Type;
import io.trino.sql.ir.Call;
import io.trino.sql.ir.Cast;
import io.trino.sql.ir.Constant;
import io.trino.sql.ir.Expression;
import io.trino.sql.ir.FieldReference;
import io.trino.sql.ir.Row;
import io.trino.sql.planner.assertions.PlanMatchPattern;
import io.trino.sql.planner.iterative.rule.test.BaseRuleTest;
import io.trino.sql.planner.plan.Assignments;
import org.junit.jupiter.api.Test;

import java.util.Map;

import static io.airlift.slice.Slices.utf8Slice;
import static io.trino.metadata.GlobalFunctionCatalog.builtinFunctionName;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.IntegerType.INTEGER;
import static io.trino.spi.type.RowType.anonymousRow;
import static io.trino.spi.type.RowType.field;
import static io.trino.spi.type.RowType.rowType;
import static io.trino.spi.type.SmallintType.SMALLINT;
import static io.trino.spi.type.VarcharType.VARCHAR;
import static io.trino.sql.planner.TestingPlannerContext.PLANNER_CONTEXT;
import static io.trino.sql.planner.assertions.PlanMatchPattern.project;
import static io.trino.sql.planner.assertions.PlanMatchPattern.values;
import static io.trino.type.CharVarcharCoercion.SQL_STANDARD;

public class TestUnwrapRowSubscript
        extends BaseRuleTest
{
    @Test
    public void testSimpleSubscript()
    {
        test(new FieldReference(new Row(ImmutableList.of(new Constant(INTEGER, 1L))), 0), new Constant(INTEGER, 1L));
        test(new FieldReference(new Row(ImmutableList.of(new Constant(INTEGER, 1L), new Constant(INTEGER, 2L))), 0), new Constant(INTEGER, 1L));
        test(new FieldReference(new FieldReference(new Row(ImmutableList.of(new Row(ImmutableList.of(new Constant(INTEGER, 1L), new Constant(INTEGER, 2L))), new Constant(INTEGER, 3L))), 0), 1), new Constant(INTEGER, 2L));
    }

    @Test
    public void testWithCast()
    {
        test(new FieldReference(new Cast(new Row(ImmutableList.of(new Constant(INTEGER, 1L), new Constant(INTEGER, 2L))), rowType(field("a", BIGINT), field("b", BIGINT))), 0),
                new Cast(new Constant(INTEGER, 1L), BIGINT));

        test(new FieldReference(new Cast(new Row(ImmutableList.of(new Constant(INTEGER, 1L), new Constant(INTEGER, 2L))), anonymousRow(BIGINT, BIGINT)), 0),
                new Cast(new Constant(INTEGER, 1L), BIGINT));

        test(
                new FieldReference(
                        new Cast(new FieldReference(
                                new Cast(
                                        new Row(ImmutableList.of(new Row(ImmutableList.of(new Constant(INTEGER, 1L), new Constant(INTEGER, 2L))), new Constant(INTEGER, 3L))),
                                        anonymousRow(anonymousRow(SMALLINT, SMALLINT), BIGINT)),
                                0),
                                rowType(field("x", BIGINT), field("y", BIGINT))),
                        1),
                new Cast(new Cast(new Constant(INTEGER, 2L), SMALLINT), BIGINT));
    }

    @Test
    public void testWithTryCast()
    {
        test(new FieldReference(tryCast(new Row(ImmutableList.of(new Constant(INTEGER, 1L), new Constant(INTEGER, 2L))), rowType(field("a", BIGINT), field("b", BIGINT))), 0),
                tryCast(new Constant(INTEGER, 1L), BIGINT));

        test(new FieldReference(tryCast(new Row(ImmutableList.of(new Constant(INTEGER, 1L), new Constant(INTEGER, 2L))), anonymousRow(BIGINT, BIGINT)), 0),
                tryCast(new Constant(INTEGER, 1L), BIGINT));

        test(new FieldReference(tryCast(new FieldReference(new Cast(new Row(ImmutableList.of(new Row(ImmutableList.of(new Constant(INTEGER, 1L), new Constant(INTEGER, 2L))), new Constant(INTEGER, 3L))), anonymousRow(anonymousRow(SMALLINT, SMALLINT), BIGINT)), 0), rowType(field("x", BIGINT), field("y", BIGINT))), 1),
                tryCast(new Cast(new Constant(INTEGER, 2L), SMALLINT), BIGINT));
    }

    @Test
    public void testTryCastWithFallibleOtherField()
    {
        // a field that can fail to cast before the one being read
        testDoesNotFire(new FieldReference(tryCast(new Row(ImmutableList.of(new Constant(VARCHAR, utf8Slice("bad")), new Constant(INTEGER, 1L))), rowType(field("a", INTEGER), field("b", BIGINT))), 1));

        // an outer cast that cannot fail over an inner one that can
        testDoesNotFire(new FieldReference(tryCast(tryCast(new Row(ImmutableList.of(new Constant(VARCHAR, utf8Slice("bad")), new Constant(INTEGER, 1L))), anonymousRow(INTEGER, INTEGER)), anonymousRow(BIGINT, BIGINT)), 1));
    }

    private Call tryCast(Expression expression, Type type)
    {
        return new Call(
                PLANNER_CONTEXT.getMetadata().getCoercion(
                        SQL_STANDARD,
                        builtinFunctionName("$try_cast"),
                        expression.type(),
                        type),
                ImmutableList.of(expression));
    }

    private void test(Expression original, Expression unwrapped)
    {
        tester().assertThat(new UnwrapRowSubscript(PLANNER_CONTEXT).projectExpressionRewrite())
                .on(p -> p.project(
                        Assignments.builder()
                                .put(p.symbol("output", original.type()), original)
                                .build(),
                        p.values()))
                .matches(
                        project(Map.of("output", PlanMatchPattern.expression(unwrapped)),
                                values()));
    }

    private void testDoesNotFire(Expression original)
    {
        tester().assertThat(new UnwrapRowSubscript(PLANNER_CONTEXT).projectExpressionRewrite())
                .on(p -> p.project(
                        Assignments.builder()
                                .put(p.symbol("output", original.type()), original)
                                .build(),
                        p.values()))
                .doesNotFire();
    }
}
