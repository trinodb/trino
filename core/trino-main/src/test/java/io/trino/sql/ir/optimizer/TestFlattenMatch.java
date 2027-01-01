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
import io.trino.sql.ir.Expression;
import io.trino.sql.ir.IrExpressions;
import io.trino.sql.ir.Match;
import io.trino.sql.ir.MatchClause;
import io.trino.sql.ir.Reference;
import io.trino.sql.ir.optimizer.rule.FlattenMatch;
import io.trino.sql.planner.Symbol;
import org.junit.jupiter.api.Test;

import java.util.Optional;

import static io.trino.SessionTestUtils.TEST_SESSION;
import static io.trino.SystemSessionProperties.getCharVarcharCoercion;
import static io.trino.spi.function.OperatorType.DIVIDE;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.DoubleType.DOUBLE;
import static io.trino.spi.type.VarcharType.VARCHAR;
import static io.trino.sql.planner.TestingPlannerContext.PLANNER_CONTEXT;
import static io.trino.sql.planner.TestingSymbolAllocator.emptySymbolAllocator;
import static io.trino.testing.TestingSession.testSession;
import static org.assertj.core.api.Assertions.assertThat;

public class TestFlattenMatch
{
    private static final TestingFunctionResolution FUNCTIONS = new TestingFunctionResolution();
    private static final ResolvedFunction RANDOM = FUNCTIONS.resolveFunction("random", ImmutableList.of());
    private static final ResolvedFunction DIVIDE_BIGINT = FUNCTIONS.resolveOperator(DIVIDE, ImmutableList.of(BIGINT, BIGINT));
    private static final RewriteVerifier VERIFIER = new RewriteVerifier(FUNCTIONS.getPlannerContext());

    @Test
    void testMatchInDefault()
    {
        assertThat(optimize(
                new Match(
                        new Reference(BIGINT, "x"),
                        ImmutableList.of(
                                equalityClause(new Reference(BIGINT, "a"), new Reference(VARCHAR, "r1")),
                                equalityClause(new Reference(BIGINT, "b"), new Reference(VARCHAR, "r2"))),
                        new Match(
                                new Reference(BIGINT, "x"),
                                ImmutableList.of(
                                        equalityClause(new Reference(BIGINT, "c"), new Reference(VARCHAR, "r3")),
                                        equalityClause(new Reference(BIGINT, "a"), new Reference(VARCHAR, "r4"))),
                                new Reference(VARCHAR, "d")))))
                .isEqualTo(Optional.of(new Match(
                        new Reference(BIGINT, "x"),
                        ImmutableList.of(
                                equalityClause(new Reference(BIGINT, "a"), new Reference(VARCHAR, "r1")),
                                equalityClause(new Reference(BIGINT, "b"), new Reference(VARCHAR, "r2")),
                                equalityClause(new Reference(BIGINT, "c"), new Reference(VARCHAR, "r3")),
                                equalityClause(new Reference(BIGINT, "a"), new Reference(VARCHAR, "r4"))),
                        new Reference(VARCHAR, "d"))));
    }

    @Test
    void testMatchChainInDefault()
    {
        assertThat(optimize(
                new Match(
                        new Reference(BIGINT, "x"),
                        ImmutableList.of(equalityClause(new Reference(BIGINT, "a"), new Reference(VARCHAR, "r1"))),
                        new Match(
                                new Reference(BIGINT, "x"),
                                ImmutableList.of(equalityClause(new Reference(BIGINT, "b"), new Reference(VARCHAR, "r2"))),
                                new Match(
                                        new Reference(BIGINT, "x"),
                                        ImmutableList.of(equalityClause(new Reference(BIGINT, "c"), new Reference(VARCHAR, "r3"))),
                                        new Reference(VARCHAR, "d"))))))
                .isEqualTo(Optional.of(new Match(
                        new Reference(BIGINT, "x"),
                        ImmutableList.of(
                                equalityClause(new Reference(BIGINT, "a"), new Reference(VARCHAR, "r1")),
                                equalityClause(new Reference(BIGINT, "b"), new Reference(VARCHAR, "r2")),
                                equalityClause(new Reference(BIGINT, "c"), new Reference(VARCHAR, "r3"))),
                        new Reference(VARCHAR, "d"))));
    }

    @Test
    void testMatchChainEndsAtDifferentOperand()
    {
        Match differentOperand = new Match(
                new Reference(BIGINT, "y"),
                ImmutableList.of(equalityClause(new Reference(BIGINT, "c"), new Reference(VARCHAR, "r3"))),
                new Reference(VARCHAR, "d"));

        assertThat(optimize(
                new Match(
                        new Reference(BIGINT, "x"),
                        ImmutableList.of(equalityClause(new Reference(BIGINT, "a"), new Reference(VARCHAR, "r1"))),
                        new Match(
                                new Reference(BIGINT, "x"),
                                ImmutableList.of(equalityClause(new Reference(BIGINT, "b"), new Reference(VARCHAR, "r2"))),
                                differentOperand))))
                .isEqualTo(Optional.of(new Match(
                        new Reference(BIGINT, "x"),
                        ImmutableList.of(
                                equalityClause(new Reference(BIGINT, "a"), new Reference(VARCHAR, "r1")),
                                equalityClause(new Reference(BIGINT, "b"), new Reference(VARCHAR, "r2"))),
                        differentOperand)));
    }

    @Test
    void testMatchOnDifferentOperandInDefault()
    {
        assertThat(optimize(
                new Match(
                        new Reference(BIGINT, "x"),
                        ImmutableList.of(equalityClause(new Reference(BIGINT, "a"), new Reference(VARCHAR, "r1"))),
                        new Match(
                                new Reference(BIGINT, "y"),
                                ImmutableList.of(equalityClause(new Reference(BIGINT, "b"), new Reference(VARCHAR, "r2"))),
                                new Reference(VARCHAR, "d")))))
                .isEqualTo(Optional.empty());
    }

    @Test
    void testNonDeterministicOperand()
    {
        assertThat(optimize(
                new Match(
                        new Call(RANDOM, ImmutableList.of()),
                        ImmutableList.of(equalityClause(new Reference(DOUBLE, "a"), new Reference(VARCHAR, "r1"))),
                        new Match(
                                new Call(RANDOM, ImmutableList.of()),
                                ImmutableList.of(equalityClause(new Reference(DOUBLE, "b"), new Reference(VARCHAR, "r2"))),
                                new Reference(VARCHAR, "d")))))
                .isEqualTo(Optional.empty());
    }

    @Test
    void testFailingDeterministicOperand()
    {
        Expression operand = new Call(DIVIDE_BIGINT, ImmutableList.of(new Reference(BIGINT, "x"), new Reference(BIGINT, "y")));
        assertThat(optimize(
                new Match(
                        operand,
                        ImmutableList.of(equalityClause(new Reference(BIGINT, "a"), new Reference(VARCHAR, "r1"))),
                        new Match(
                                operand,
                                ImmutableList.of(equalityClause(new Reference(BIGINT, "b"), new Reference(VARCHAR, "r2"))),
                                new Reference(VARCHAR, "d")))))
                .isEqualTo(Optional.of(new Match(
                        operand,
                        ImmutableList.of(
                                equalityClause(new Reference(BIGINT, "a"), new Reference(VARCHAR, "r1")),
                                equalityClause(new Reference(BIGINT, "b"), new Reference(VARCHAR, "r2"))),
                        new Reference(VARCHAR, "d"))));
    }

    @Test
    void testMatchInResult()
    {
        assertThat(optimize(
                new Match(
                        new Reference(BIGINT, "x"),
                        ImmutableList.of(equalityClause(
                                new Reference(BIGINT, "a"),
                                new Match(
                                        new Reference(BIGINT, "x"),
                                        ImmutableList.of(equalityClause(new Reference(BIGINT, "b"), new Reference(VARCHAR, "r1"))),
                                        new Reference(VARCHAR, "d")))),
                        new Reference(VARCHAR, "d"))))
                .isEqualTo(Optional.empty());
    }

    @Test
    void testFlatMatch()
    {
        assertThat(optimize(
                new Match(
                        new Reference(BIGINT, "x"),
                        ImmutableList.of(
                                equalityClause(new Reference(BIGINT, "a"), new Reference(VARCHAR, "r1")),
                                equalityClause(new Reference(BIGINT, "b"), new Reference(VARCHAR, "r2"))),
                        new Reference(VARCHAR, "d"))))
                .isEqualTo(Optional.empty());
    }

    private Optional<Expression> optimize(Expression expression)
    {
        return VERIFIER.verify(expression, new FlattenMatch().apply(expression, testSession(), emptySymbolAllocator(), ImmutableMap.of()));
    }

    private static MatchClause equalityClause(Expression value, Expression result)
    {
        return IrExpressions.equalityClause(PLANNER_CONTEXT.getMetadata(), getCharVarcharCoercion(TEST_SESSION), new Symbol(value.type(), "operand"), value, result);
    }
}
