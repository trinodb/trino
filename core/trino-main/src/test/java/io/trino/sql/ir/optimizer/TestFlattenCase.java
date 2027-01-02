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
import io.trino.metadata.ResolvedFunction;
import io.trino.metadata.TestingFunctionResolution;
import io.trino.sql.ir.Call;
import io.trino.sql.ir.Case;
import io.trino.sql.ir.Constant;
import io.trino.sql.ir.Expression;
import io.trino.sql.ir.Reference;
import io.trino.sql.ir.WhenClause;
import io.trino.sql.ir.optimizer.rule.FlattenCase;
import org.junit.jupiter.api.Test;

import java.util.Optional;

import static io.trino.spi.function.OperatorType.DIVIDE;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.BooleanType.BOOLEAN;
import static io.trino.spi.type.VarcharType.VARCHAR;
import static io.trino.sql.ir.ComparisonOperator.EQUAL;
import static io.trino.sql.ir.IrExpressions.ifExpression;
import static io.trino.sql.ir.IrUtils.and;
import static io.trino.sql.ir.TestingIr.comparison;
import static io.trino.sql.ir.optimizer.IrExpressionOptimizer.newOptimizer;
import static io.trino.sql.planner.TestingPlannerContext.PLANNER_CONTEXT;
import static io.trino.sql.planner.TestingSymbolAllocator.emptySymbolAllocator;
import static io.trino.testing.TestingSession.testSession;
import static org.assertj.core.api.Assertions.assertThat;

public class TestFlattenCase
{
    private static final TestingFunctionResolution FUNCTIONS = new TestingFunctionResolution();
    private static final ResolvedFunction DIVIDE_BIGINT = FUNCTIONS.resolveOperator(DIVIDE, ImmutableList.of(BIGINT, BIGINT));

    private static final Expression A = new Reference(BOOLEAN, "a");
    private static final Expression B = new Reference(BOOLEAN, "b");
    private static final Expression C = new Reference(BOOLEAN, "c");
    private static final Expression R1 = new Reference(VARCHAR, "r1");
    private static final Expression R2 = new Reference(VARCHAR, "r2");
    private static final Expression DEFAULT = new Reference(VARCHAR, "d");

    @Test
    void testCaseInDefault()
    {
        assertThat(optimize(
                new Case(
                        ImmutableList.of(
                                new WhenClause(A, R1),
                                new WhenClause(B, R2)),
                        new Case(
                                ImmutableList.of(
                                        new WhenClause(C, new Reference(VARCHAR, "r3")),
                                        new WhenClause(A, new Reference(VARCHAR, "r4"))),
                                DEFAULT))))
                .isEqualTo(Optional.of(new Case(
                        ImmutableList.of(
                                new WhenClause(A, R1),
                                new WhenClause(B, R2),
                                new WhenClause(C, new Reference(VARCHAR, "r3")),
                                new WhenClause(A, new Reference(VARCHAR, "r4"))),
                        DEFAULT)));
    }

    @Test
    void testCaseChainInDefault()
    {
        assertThat(optimize(
                new Case(
                        ImmutableList.of(new WhenClause(A, R1)),
                        new Case(
                                ImmutableList.of(new WhenClause(B, R2)),
                                new Case(
                                        ImmutableList.of(new WhenClause(C, new Reference(VARCHAR, "r3"))),
                                        DEFAULT)))))
                .isEqualTo(Optional.of(new Case(
                        ImmutableList.of(
                                new WhenClause(A, R1),
                                new WhenClause(B, R2),
                                new WhenClause(C, new Reference(VARCHAR, "r3"))),
                        DEFAULT)));
    }

    @Test
    void testCaseInLastClause()
    {
        assertThat(optimize(
                new Case(
                        ImmutableList.of(new WhenClause(A, new Case(ImmutableList.of(new WhenClause(B, R1)), DEFAULT))),
                        DEFAULT)))
                .describedAs("nested IF with shared default")
                .isEqualTo(Optional.of(new Case(
                        ImmutableList.of(new WhenClause(and(A, B), R1)),
                        DEFAULT)));

        assertThat(optimize(
                new Case(
                        ImmutableList.of(
                                new WhenClause(A, R1),
                                new WhenClause(B, new Case(ImmutableList.of(new WhenClause(C, R2)), DEFAULT))),
                        DEFAULT)))
                .describedAs("nested case in last clause of multi-clause case")
                .isEqualTo(Optional.of(new Case(
                        ImmutableList.of(
                                new WhenClause(A, R1),
                                new WhenClause(and(B, C), R2)),
                        DEFAULT)));

        assertThat(optimize(ifExpression(A, ifExpression(B, ifExpression(C, R1, DEFAULT), DEFAULT), DEFAULT)))
                .describedAs("deeply chained IF with shared default")
                .isEqualTo(Optional.of(new Case(
                        ImmutableList.of(new WhenClause(and(A, B, C), R1)),
                        DEFAULT)));
    }

    @Test
    void testBothPatterns()
    {
        Expression sharedDefault = new Case(ImmutableList.of(new WhenClause(C, R2)), DEFAULT);

        assertThat(optimize(
                new Case(
                        ImmutableList.of(new WhenClause(A, new Case(ImmutableList.of(new WhenClause(B, R1)), sharedDefault))),
                        sharedDefault)))
                .isEqualTo(Optional.of(new Case(
                        ImmutableList.of(
                                new WhenClause(and(A, B), R1),
                                new WhenClause(C, R2)),
                        DEFAULT)));
    }

    @Test
    void testDoesNotFireForInvalidLastClause()
    {
        assertThat(optimize(
                new Case(
                        ImmutableList.of(
                                new WhenClause(A, new Case(ImmutableList.of(new WhenClause(B, R1)), DEFAULT)),
                                new WhenClause(C, R2)),
                        DEFAULT)))
                .describedAs("nested case in non-last clause")
                .isEqualTo(Optional.empty());

        assertThat(optimize(
                new Case(
                        ImmutableList.of(new WhenClause(A, new Case(ImmutableList.of(new WhenClause(B, R1)), R2))),
                        DEFAULT)))
                .describedAs("nested case with different default")
                .isEqualTo(Optional.empty());

        assertThat(optimize(
                new Case(
                        ImmutableList.of(new WhenClause(A, new Case(
                                ImmutableList.of(
                                        new WhenClause(B, R1),
                                        new WhenClause(C, R2)),
                                DEFAULT))),
                        DEFAULT)))
                .describedAs("nested case with multiple clauses")
                .isEqualTo(Optional.empty());

        Expression failing = comparison(
                EQUAL,
                new Call(DIVIDE_BIGINT, ImmutableList.of(new Reference(BIGINT, "x"), new Constant(BIGINT, 0L))),
                new Constant(BIGINT, 1L));
        assertThat(optimize(
                new Case(
                        ImmutableList.of(new WhenClause(A, new Case(ImmutableList.of(new WhenClause(failing, R1)), DEFAULT))),
                        DEFAULT)))
                .describedAs("nested case whose inner condition may fail")
                .isEqualTo(Optional.empty());

        // Chained IF stops flattening at a failing inner condition
        Expression innerFailingCase = new Case(ImmutableList.of(new WhenClause(failing, R1)), DEFAULT);
        assertThat(optimize(
                new Case(
                        ImmutableList.of(new WhenClause(A, new Case(ImmutableList.of(new WhenClause(B, innerFailingCase)), DEFAULT))),
                        DEFAULT)))
                .isEqualTo(Optional.of(new Case(
                        ImmutableList.of(new WhenClause(and(A, B), innerFailingCase)),
                        DEFAULT)));
    }

    @Test
    void testCaseInOperand()
    {
        assertThat(optimize(
                new Case(
                        ImmutableList.of(new WhenClause(
                                new Case(
                                        ImmutableList.of(new WhenClause(A, B)),
                                        C),
                                R1)),
                        DEFAULT)))
                .isEqualTo(Optional.empty());
    }

    @Test
    void testFlatCase()
    {
        assertThat(optimize(
                new Case(
                        ImmutableList.of(
                                new WhenClause(A, R1),
                                new WhenClause(B, R2)),
                        DEFAULT)))
                .isEqualTo(Optional.empty());
    }

    @Test
    void testChainedIfFlattensFully()
    {
        assertThat(newOptimizer(PLANNER_CONTEXT).process(
                ifExpression(A, ifExpression(B, ifExpression(C, R1, DEFAULT), DEFAULT), DEFAULT),
                testSession(),
                emptySymbolAllocator(),
                ImmutableMap.of()))
                .isEqualTo(Optional.of(new Case(
                        ImmutableList.of(new WhenClause(and(A, B, C), R1)),
                        DEFAULT)));
    }

    private Optional<Expression> optimize(Expression expression)
    {
        return new FlattenCase(PLANNER_CONTEXT).apply(expression, testSession(), emptySymbolAllocator(), ImmutableMap.of());
    }
}
