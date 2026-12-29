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
package io.trino.sql.gen;

import com.google.common.collect.ImmutableList;
import io.trino.metadata.TestingFunctionResolution;
import io.trino.sql.ir.Bind;
import io.trino.sql.ir.Call;
import io.trino.sql.ir.Case;
import io.trino.sql.ir.Coalesce;
import io.trino.sql.ir.Constant;
import io.trino.sql.ir.Expression;
import io.trino.sql.ir.In;
import io.trino.sql.ir.IrVisitor;
import io.trino.sql.ir.Lambda;
import io.trino.sql.ir.Let;
import io.trino.sql.ir.Match;
import io.trino.sql.ir.MatchClause;
import io.trino.sql.ir.Reference;
import io.trino.sql.ir.WhenClause;
import io.trino.sql.planner.Symbol;
import org.junit.jupiter.api.Test;

import java.util.Set;

import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.testing.InterfaceTestUtils.assertAllMethodsOverridden;
import static org.assertj.core.api.Assertions.assertThat;

class TestExpressionBytecodeCompiler
{
    private static final TestingFunctionResolution FUNCTION_RESOLUTION = new TestingFunctionResolution();

    @Test
    void testEveryExpressionConsidered()
            throws Exception
    {
        assertAllMethodsOverridden(IrVisitor.class, ExpressionBytecodeCompiler.Visitor.class, Set.of(
                // process(expression, context) has a good default
                IrVisitor.class.getMethod("process", Expression.class, Object.class /*context*/)));
    }

    @Test
    void testMatchRewriteBindsRepeatedNonDeterministicCaptures()
    {
        // A captured value is substituted directly unless it is non-deterministic and the predicate
        // uses it more than once, so the common simple CASE rewrites to a plain CASE over the operand
        // and keeps the fragment's short-circuit. Only a value that would otherwise be drawn more than
        // once is bound, inside its own clause's condition, so it is evaluated only when that clause is reached.
        Symbol capture = new Symbol(BIGINT, "capture");
        Symbol value = new Symbol(BIGINT, "value");
        Lambda predicate = new Lambda(
                ImmutableList.of(capture, value),
                new In(value.toSymbolReference(), ImmutableList.of(capture.toSymbolReference(), capture.toSymbolReference())));
        Lambda singleUsePredicate = new Lambda(
                ImmutableList.of(capture, value),
                new In(value.toSymbolReference(), ImmutableList.of(capture.toSymbolReference())));
        Symbol otherCapture = new Symbol(BIGINT, "other_capture");
        Lambda twoCapturePredicate = new Lambda(
                ImmutableList.of(capture, otherCapture, value),
                new In(value.toSymbolReference(), ImmutableList.of(
                        capture.toSymbolReference(),
                        otherCapture.toSymbolReference(),
                        capture.toSymbolReference(),
                        otherCapture.toSymbolReference())));
        Reference column = new Reference(BIGINT, "column");
        Expression computed = new Coalesce(column, new Constant(BIGINT, 7L));
        Expression random = random(10);
        Expression otherRandom = random(20);
        Match match = new Match(
                new Reference(BIGINT, "x"),
                ImmutableList.of(
                        new MatchClause(new Bind(ImmutableList.of(column), predicate), new Constant(BIGINT, 1L)),
                        new MatchClause(new Bind(ImmutableList.of(new Constant(BIGINT, 5L)), predicate), new Constant(BIGINT, 2L)),
                        new MatchClause(new Bind(ImmutableList.of(computed), predicate), new Constant(BIGINT, 3L)),
                        new MatchClause(new Bind(ImmutableList.of(random), singleUsePredicate), new Constant(BIGINT, 4L)),
                        new MatchClause(new Bind(ImmutableList.of(random), predicate), new Constant(BIGINT, 5L)),
                        new MatchClause(new Bind(ImmutableList.of(random, otherRandom), twoCapturePredicate), new Constant(BIGINT, 6L))),
                new Constant(BIGINT, 0L));

        Reference operand = new Reference(BIGINT, "$$MATCH_OPERAND$$4");
        Reference bound = new Reference(BIGINT, "$$MATCH_BIND$$4_4_0");
        Reference firstBound = new Reference(BIGINT, "$$MATCH_BIND$$4_5_0");
        Reference secondBound = new Reference(BIGINT, "$$MATCH_BIND$$4_5_1");
        assertThat(ExpressionBytecodeCompiler.Visitor.rewriteMatch(match, 4)).isEqualTo(new Let(
                new Symbol(BIGINT, operand.name()),
                new Reference(BIGINT, "x"),
                new Case(
                        ImmutableList.of(
                                new WhenClause(new In(operand, ImmutableList.of(column, column)), new Constant(BIGINT, 1L)),
                                new WhenClause(new In(operand, ImmutableList.of(new Constant(BIGINT, 5L), new Constant(BIGINT, 5L))), new Constant(BIGINT, 2L)),
                                new WhenClause(new In(operand, ImmutableList.of(computed, computed)), new Constant(BIGINT, 3L)),
                                new WhenClause(new In(operand, ImmutableList.of(random)), new Constant(BIGINT, 4L)),
                                new WhenClause(
                                        new Let(new Symbol(BIGINT, bound.name()), random, new In(operand, ImmutableList.of(bound, bound))),
                                        new Constant(BIGINT, 5L)),
                                // the first bound value is the outermost Let
                                new WhenClause(
                                        new Let(new Symbol(BIGINT, firstBound.name()),
                                                random,
                                                new Let(new Symbol(BIGINT, secondBound.name()),
                                                        otherRandom,
                                                        new In(operand, ImmutableList.of(firstBound, secondBound, firstBound, secondBound)))),
                                        new Constant(BIGINT, 6L))),
                        new Constant(BIGINT, 0L))));
    }

    private static Call random(long bound)
    {
        return FUNCTION_RESOLUTION.functionCallBuilder("random")
                .setArguments(ImmutableList.of(BIGINT), ImmutableList.of(new Constant(BIGINT, bound)))
                .build();
    }
}
