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
import io.trino.sql.ir.Bind;
import io.trino.sql.ir.Call;
import io.trino.sql.ir.Case;
import io.trino.sql.ir.Constant;
import io.trino.sql.ir.Expression;
import io.trino.sql.ir.Lambda;
import io.trino.sql.ir.Let;
import io.trino.sql.ir.Logical;
import io.trino.sql.ir.Match;
import io.trino.sql.ir.MatchClause;
import io.trino.sql.ir.Reference;
import io.trino.sql.ir.WhenClause;
import io.trino.sql.ir.optimizer.rule.InlineSingleUseLet;
import io.trino.sql.planner.Symbol;
import org.junit.jupiter.api.Test;

import java.util.Optional;

import static io.trino.SystemSessionProperties.getCharVarcharCoercion;
import static io.trino.spi.function.OperatorType.ADD;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.sql.ir.Booleans.TRUE;
import static io.trino.sql.ir.ComparisonOperator.EQUAL;
import static io.trino.sql.ir.ComparisonOperator.GREATER_THAN;
import static io.trino.sql.ir.ComparisonOperator.IDENTICAL;
import static io.trino.sql.ir.ComparisonOperator.LESS_THAN;
import static io.trino.sql.ir.Logical.Operator.AND;
import static io.trino.sql.ir.TestingIr.comparison;
import static io.trino.sql.ir.optimizer.IrExpressionOptimizer.newOptimizer;
import static io.trino.sql.planner.TestingPlannerContext.PLANNER_CONTEXT;
import static io.trino.sql.planner.TestingSymbolAllocator.emptySymbolAllocator;
import static io.trino.testing.TestingSession.testSession;
import static org.assertj.core.api.Assertions.assertThat;

public class TestInlineSingleUseLet
{
    private static final ResolvedFunction ADD_BIGINT = PLANNER_CONTEXT.getMetadata()
            .resolveOperator(getCharVarcharCoercion(testSession()), ADD, ImmutableList.of(BIGINT, BIGINT));
    private static final Expression ADD_A_ONE = new Call(ADD_BIGINT, ImmutableList.of(new Reference(BIGINT, "a"), new Constant(BIGINT, 1L)));

    @Test
    void testSingleUseBindingIsInlined()
    {
        assertThat(optimize(
                new Let(new Symbol(BIGINT, "x"),
                        ADD_A_ONE,
                        comparison(IDENTICAL, new Reference(BIGINT, "x"), new Constant(BIGINT, 5L)))))
                .isEqualTo(Optional.of(comparison(IDENTICAL, ADD_A_ONE, new Constant(BIGINT, 5L))));
    }

    @Test
    void testMultiUseBindingIsNotInlined()
    {
        assertThat(optimize(
                new Let(new Symbol(BIGINT, "x"),
                        ADD_A_ONE,
                        new Logical(AND, ImmutableList.of(
                                comparison(GREATER_THAN, new Reference(BIGINT, "x"), new Constant(BIGINT, 1L)),
                                comparison(LESS_THAN, new Reference(BIGINT, "x"), new Constant(BIGINT, 5L)))))))
                .isEmpty();
    }

    @Test
    void testUnusedBindingIsNotInlined()
    {
        assertThat(optimize(
                new Let(new Symbol(BIGINT, "x"),
                        ADD_A_ONE,
                        comparison(EQUAL, new Reference(BIGINT, "b"), new Constant(BIGINT, 5L)))))
                .isEmpty();
    }

    @Test
    void testReferenceInsideLambdaIsNotInlined()
    {
        // Do not inline into a Lambda body where the expression could execute multiple times
        assertThat(optimize(
                new Let(new Symbol(BIGINT, "x"),
                        ADD_A_ONE,
                        new Lambda(
                                ImmutableList.of(new Symbol(BIGINT, "e")),
                                new Call(ADD_BIGINT, ImmutableList.of(new Reference(BIGINT, "e"), new Reference(BIGINT, "x")))))))
                .isEmpty();

        // MatchCodeGenerator substitutes Bind captures at every use in a MatchClause body,
        // so do not inline into a MatchClause Bind either
        Lambda matchLambda = new Lambda(
                ImmutableList.of(new Symbol(BIGINT, "captured"), new Symbol(BIGINT, "operand")),
                comparison(
                        EQUAL,
                        new Reference(BIGINT, "operand"),
                        new Call(ADD_BIGINT, ImmutableList.of(new Reference(BIGINT, "captured"), new Reference(BIGINT, "captured")))));
        Match match = new Match(
                new Reference(BIGINT, "b"),
                ImmutableList.of(new MatchClause(new Bind(ImmutableList.of(new Reference(BIGINT, "x")), matchLambda), new Constant(BIGINT, 1L))),
                new Constant(BIGINT, 2L));
        assertThat(optimize(new Let(new Symbol(BIGINT, "x"), ADD_A_ONE, match)))
                .isEmpty();
    }

    @Test
    void testBindValueIsInlined()
    {
        // A desugared capture in an ordinary Bind.values() is evaluated once outside the Lambda and can be inlined
        Lambda boundLambda = new Lambda(
                ImmutableList.of(new Symbol(BIGINT, "captured"), new Symbol(BIGINT, "e")),
                new Call(ADD_BIGINT, ImmutableList.of(new Reference(BIGINT, "e"), new Reference(BIGINT, "captured"))));
        assertThat(optimize(
                new Let(new Symbol(BIGINT, "x"),
                        ADD_A_ONE,
                        new Bind(ImmutableList.of(new Reference(BIGINT, "x")), boundLambda))))
                .isEqualTo(Optional.of(new Bind(ImmutableList.of(ADD_A_ONE), boundLambda)));
    }

    @Test
    void testShadowedBindingIsNotCountedOrSubstituted()
    {
        // Inner Let shadows x, so outer x has zero free references
        assertThat(optimize(
                new Let(new Symbol(BIGINT, "x"),
                        ADD_A_ONE,
                        new Let(new Symbol(BIGINT, "x"),
                                new Reference(BIGINT, "y"),
                                new Reference(BIGINT, "x")))))
                .isEmpty();

        // Outer x appears once in inner Let's value and is shadowed in inner Let's body
        assertThat(optimize(
                new Let(new Symbol(BIGINT, "x"),
                        ADD_A_ONE,
                        new Let(new Symbol(BIGINT, "x"),
                                new Call(ADD_BIGINT, ImmutableList.of(new Reference(BIGINT, "x"), new Constant(BIGINT, 2L))),
                                new Reference(BIGINT, "x")))))
                .isEqualTo(Optional.of(new Let(
                        new Symbol(BIGINT, "x"),
                        new Call(ADD_BIGINT, ImmutableList.of(ADD_A_ONE, new Constant(BIGINT, 2L))),
                        new Reference(BIGINT, "x"))));
    }

    @Test
    void testComposesWithBranchSimplification()
    {
        Expression expression = new Let(
                new Symbol(BIGINT, "x"),
                ADD_A_ONE,
                new Case(
                        ImmutableList.of(new WhenClause(TRUE, comparison(EQUAL, new Reference(BIGINT, "x"), new Constant(BIGINT, 5L)))),
                        comparison(GREATER_THAN, new Reference(BIGINT, "x"), new Constant(BIGINT, 10L))));

        assertThat(newOptimizer(PLANNER_CONTEXT).process(expression, testSession(), emptySymbolAllocator(), ImmutableMap.of()))
                .isEqualTo(Optional.of(comparison(EQUAL, ADD_A_ONE, new Constant(BIGINT, 5L))));
    }

    private Optional<Expression> optimize(Expression expression)
    {
        return new InlineSingleUseLet().apply(expression, testSession(), emptySymbolAllocator(), ImmutableMap.of());
    }
}
