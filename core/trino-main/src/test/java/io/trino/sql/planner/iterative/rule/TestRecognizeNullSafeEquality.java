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
import io.trino.metadata.ResolvedFunction;
import io.trino.metadata.TestingFunctionResolution;
import io.trino.spi.function.OperatorType;
import io.trino.spi.type.ArrayType;
import io.trino.spi.type.MapType;
import io.trino.spi.type.RowType;
import io.trino.spi.type.Type;
import io.trino.spi.type.TypeOperators;
import io.trino.sql.ir.Call;
import io.trino.sql.ir.Constant;
import io.trino.sql.ir.Expression;
import io.trino.sql.ir.IsNull;
import io.trino.sql.ir.Reference;
import io.trino.sql.planner.Symbol;
import io.trino.sql.planner.iterative.rule.test.BaseRuleTest;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.util.stream.IntStream;

import static com.google.common.collect.ImmutableList.toImmutableList;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.BooleanType.BOOLEAN;
import static io.trino.spi.type.DoubleType.DOUBLE;
import static io.trino.spi.type.IntegerType.INTEGER;
import static io.trino.spi.type.NumberType.NUMBER;
import static io.trino.spi.type.RealType.REAL;
import static io.trino.spi.type.UuidType.UUID;
import static io.trino.sql.ir.ComparisonOperator.EQUAL;
import static io.trino.sql.ir.ComparisonOperator.GREATER_THAN;
import static io.trino.sql.ir.ComparisonOperator.IDENTICAL;
import static io.trino.sql.ir.IrUtils.and;
import static io.trino.sql.ir.IrUtils.or;
import static io.trino.sql.ir.TestingIr.comparison;
import static io.trino.sql.planner.TestingPlannerContext.PLANNER_CONTEXT;
import static io.trino.sql.planner.assertions.PlanMatchPattern.filter;
import static io.trino.sql.planner.assertions.PlanMatchPattern.join;
import static io.trino.sql.planner.assertions.PlanMatchPattern.values;
import static io.trino.sql.planner.plan.JoinType.INNER;
import static io.trino.sql.planner.plan.JoinType.LEFT;

class TestRecognizeNullSafeEquality
        extends BaseRuleTest
{
    private static final TestingFunctionResolution FUNCTIONS = new TestingFunctionResolution();
    private static final ResolvedFunction DIVIDE_INTEGER = FUNCTIONS.resolveOperator(OperatorType.DIVIDE, ImmutableList.of(INTEGER, INTEGER));
    private static final ResolvedFunction RANDOM = FUNCTIONS.resolveFunction("random", ImmutableList.of());
    private static final ResolvedFunction UUID_FUNCTION = FUNCTIONS.resolveFunction("uuid", ImmutableList.of());

    @Test
    void testDisjunctivePatternInFilter()
    {
        Reference a = new Reference(BIGINT, "a");
        Reference b = new Reference(BIGINT, "b");
        Reference c = new Reference(BOOLEAN, "c");

        // basic pattern
        tester().assertThat(new RecognizeNullSafeEquality(PLANNER_CONTEXT).filterExpressionRewrite())
                .on(p -> p.filter(
                        or(comparison(EQUAL, a, b), and(new IsNull(a), new IsNull(b))),
                        p.values(p.symbol("a", BIGINT), p.symbol("b", BIGINT))))
                .matches(filter(
                        comparison(IDENTICAL, a, b),
                        values("a", "b")));

        // reversed operand order in null pair
        tester().assertThat(new RecognizeNullSafeEquality(PLANNER_CONTEXT).filterExpressionRewrite())
                .on(p -> p.filter(
                        or(and(new IsNull(b), new IsNull(a)), comparison(EQUAL, a, b)),
                        p.values(p.symbol("a", BIGINT), p.symbol("b", BIGINT))))
                .matches(filter(
                        comparison(IDENTICAL, a, b),
                        values("a", "b")));

        // nested disjunction before flattening
        tester().assertThat(new RecognizeNullSafeEquality(PLANNER_CONTEXT).filterExpressionRewrite())
                .on(p -> p.filter(
                        or(or(and(new IsNull(a), new IsNull(b)), c), comparison(EQUAL, a, b)),
                        p.values(p.symbol("a", BIGINT), p.symbol("b", BIGINT), p.symbol("c", BOOLEAN))))
                .matches(filter(
                        or(comparison(IDENTICAL, a, b), c),
                        values("a", "b", "c")));

        // extra disjunction term after matched equality
        tester().assertThat(new RecognizeNullSafeEquality(PLANNER_CONTEXT).filterExpressionRewrite())
                .on(p -> p.filter(
                        or(comparison(EQUAL, a, b), c, and(new IsNull(a), new IsNull(b))),
                        p.values(p.symbol("a", BIGINT), p.symbol("b", BIGINT), p.symbol("c", BOOLEAN))))
                .matches(filter(
                        or(comparison(IDENTICAL, a, b), c),
                        values("a", "b", "c")));

        // null pair before an intervening term
        tester().assertThat(new RecognizeNullSafeEquality(PLANNER_CONTEXT).filterExpressionRewrite())
                .on(p -> p.filter(
                        or(and(new IsNull(a), new IsNull(b)), c, comparison(EQUAL, a, b)),
                        p.values(p.symbol("a", BIGINT), p.symbol("b", BIGINT), p.symbol("c", BOOLEAN))))
                .matches(filter(
                        or(comparison(IDENTICAL, a, b), c),
                        values("a", "b", "c")));
    }

    @Test
    void testTwoPatternsInOneDisjunction()
    {
        Reference a = new Reference(BIGINT, "a");
        Reference b = new Reference(BIGINT, "b");
        Reference c = new Reference(BIGINT, "c");
        Reference d = new Reference(BIGINT, "d");

        tester().assertThat(new RecognizeNullSafeEquality(PLANNER_CONTEXT).filterExpressionRewrite())
                .on(p -> p.filter(
                        or(and(new IsNull(a), new IsNull(b)), comparison(EQUAL, a, b), comparison(EQUAL, c, d), and(new IsNull(c), new IsNull(d))),
                        p.values(p.symbol("a", BIGINT), p.symbol("b", BIGINT), p.symbol("c", BIGINT), p.symbol("d", BIGINT))))
                .matches(filter(
                        or(comparison(IDENTICAL, a, b), comparison(IDENTICAL, c, d)),
                        values("a", "b", "c", "d")));
    }

    @Test
    void testDistributedConjunctivePatternInFilter()
    {
        Reference a = new Reference(BIGINT, "a");
        Reference b = new Reference(BIGINT, "b");
        Reference x = new Reference(INTEGER, "x");
        Expression failing = comparison(EQUAL, new Call(DIVIDE_INTEGER, ImmutableList.of(new Constant(INTEGER, 1L), x)), new Constant(INTEGER, 1L));

        // basic distributed CNF form
        tester().assertThat(new RecognizeNullSafeEquality(PLANNER_CONTEXT).filterExpressionRewrite())
                .on(p -> p.filter(
                        and(
                                or(comparison(EQUAL, a, b), new IsNull(a)),
                                or(comparison(EQUAL, a, b), new IsNull(b))),
                        p.values(p.symbol("a", BIGINT), p.symbol("b", BIGINT))))
                .matches(filter(
                        comparison(IDENTICAL, a, b),
                        values("a", "b")));

        // flipped equality in second conjunct
        tester().assertThat(new RecognizeNullSafeEquality(PLANNER_CONTEXT).filterExpressionRewrite())
                .on(p -> p.filter(
                        and(
                                or(comparison(EQUAL, a, b), new IsNull(a)),
                                or(comparison(EQUAL, b, a), new IsNull(b))),
                        p.values(p.symbol("a", BIGINT), p.symbol("b", BIGINT))))
                .matches(filter(
                        comparison(IDENTICAL, a, b),
                        values("a", "b")));

        // shared extra term in distributed CNF form
        tester().assertThat(new RecognizeNullSafeEquality(PLANNER_CONTEXT).filterExpressionRewrite())
                .on(p -> p.filter(
                        and(
                                or(new IsNull(a), failing, comparison(EQUAL, a, b)),
                                or(new IsNull(b), failing, comparison(EQUAL, a, b))),
                        p.values(p.symbol("a", BIGINT), p.symbol("b", BIGINT), p.symbol("x", INTEGER))))
                .matches(filter(
                        or(comparison(IDENTICAL, a, b), failing),
                        values("a", "b", "x")));

        // intervening conjunct between distributed CNF pair
        tester().assertThat(new RecognizeNullSafeEquality(PLANNER_CONTEXT).filterExpressionRewrite())
                .on(p -> p.filter(
                        and(
                                or(comparison(EQUAL, a, b), new IsNull(a)),
                                failing,
                                or(comparison(EQUAL, a, b), new IsNull(b))),
                        p.values(p.symbol("a", BIGINT), p.symbol("b", BIGINT), p.symbol("x", INTEGER))))
                .matches(filter(
                        and(comparison(IDENTICAL, a, b), failing),
                        values("a", "b", "x")));
    }

    @Test
    void testJoinFilter()
    {
        Reference a = new Reference(BIGINT, "a");
        Reference b = new Reference(BIGINT, "b");

        // disjunctive pattern in INNER join filter
        tester().assertThat(new RecognizeNullSafeEquality(PLANNER_CONTEXT).joinExpressionRewrite())
                .on(p -> p.join(
                        INNER,
                        p.values(p.symbol("a", BIGINT)),
                        p.values(p.symbol("b", BIGINT)),
                        or(comparison(EQUAL, a, b), and(new IsNull(a), new IsNull(b)))))
                .matches(join(
                        INNER,
                        builder -> builder
                                .filter(comparison(IDENTICAL, a, b))
                                .left(values("a"))
                                .right(values("b"))));

        // distributed CNF pattern in LEFT join filter
        tester().assertThat(new RecognizeNullSafeEquality(PLANNER_CONTEXT).joinExpressionRewrite())
                .on(p -> p.join(
                        LEFT,
                        p.values(p.symbol("a", BIGINT)),
                        p.values(p.symbol("b", BIGINT)),
                        and(
                                or(comparison(EQUAL, a, b), new IsNull(a)),
                                or(comparison(EQUAL, a, b), new IsNull(b)))))
                .matches(join(
                        LEFT,
                        builder -> builder
                                .filter(comparison(IDENTICAL, a, b))
                                .left(values("a"))
                                .right(values("b"))));
    }

    @Test
    void testDoesNotFire()
    {
        Reference a = new Reference(BIGINT, "a");
        Reference b = new Reference(BIGINT, "b");
        Reference c = new Reference(BIGINT, "c");
        Reference flag = new Reference(BOOLEAN, "flag");

        // mismatched operands in null pair
        tester().assertThat(new RecognizeNullSafeEquality(PLANNER_CONTEXT).filterExpressionRewrite())
                .on(p -> p.filter(
                        or(comparison(EQUAL, a, b), and(new IsNull(a), new IsNull(c))),
                        p.values(p.symbol("a", BIGINT), p.symbol("b", BIGINT), p.symbol("c", BIGINT))))
                .doesNotFire();

        // types declaring a custom IDENTICAL operator
        for (Type type : ImmutableList.of(
                DOUBLE,
                REAL,
                NUMBER,
                RowType.anonymous(ImmutableList.of(BIGINT)),
                new ArrayType(BIGINT),
                new MapType(BIGINT, BIGINT, new TypeOperators()))) {
            Reference x = new Reference(type, "x");
            Reference y = new Reference(type, "y");
            tester().assertThat(new RecognizeNullSafeEquality(PLANNER_CONTEXT).filterExpressionRewrite())
                    .on(p -> p.filter(
                            or(comparison(EQUAL, x, y), and(new IsNull(x), new IsNull(y))),
                            p.values(p.symbol("x", type), p.symbol("y", type))))
                    .doesNotFire();
            tester().assertThat(new RecognizeNullSafeEquality(PLANNER_CONTEXT).filterExpressionRewrite())
                    .on(p -> p.filter(
                            and(
                                    or(comparison(EQUAL, x, y), new IsNull(x)),
                                    or(comparison(EQUAL, x, y), new IsNull(y))),
                            p.values(p.symbol("x", type), p.symbol("y", type))))
                    .doesNotFire();
        }

        // fallible operand
        Expression division = new Call(DIVIDE_INTEGER, ImmutableList.of(new Constant(INTEGER, 1L), new Reference(INTEGER, "x")));
        Reference y = new Reference(INTEGER, "y");
        tester().assertThat(new RecognizeNullSafeEquality(PLANNER_CONTEXT).filterExpressionRewrite())
                .on(p -> p.filter(
                        or(comparison(EQUAL, y, division), and(new IsNull(y), new IsNull(division))),
                        p.values(p.symbol("x", INTEGER), p.symbol("y", INTEGER))))
                .doesNotFire();

        // constant operand
        Constant five = new Constant(BIGINT, 5L);
        tester().assertThat(new RecognizeNullSafeEquality(PLANNER_CONTEXT).filterExpressionRewrite())
                .on(p -> p.filter(
                        or(comparison(EQUAL, a, five), and(new IsNull(a), new IsNull(five))),
                        p.values(p.symbol("a", BIGINT))))
                .doesNotFire();
        tester().assertThat(new RecognizeNullSafeEquality(PLANNER_CONTEXT).filterExpressionRewrite())
                .on(p -> p.filter(
                        and(
                                or(comparison(EQUAL, a, five), new IsNull(a)),
                                or(comparison(EQUAL, a, five), new IsNull(five))),
                        p.values(p.symbol("a", BIGINT))))
                .doesNotFire();

        // non-deterministic operand
        Reference id = new Reference(UUID, "id");
        Expression uuid = new Call(UUID_FUNCTION, ImmutableList.of());
        tester().assertThat(new RecognizeNullSafeEquality(PLANNER_CONTEXT).filterExpressionRewrite())
                .on(p -> p.filter(
                        or(comparison(EQUAL, uuid, id), and(new IsNull(uuid), new IsNull(id))),
                        p.values(p.symbol("id", UUID))))
                .doesNotFire();

        // distributed CNF with mismatched remaining terms
        tester().assertThat(new RecognizeNullSafeEquality(PLANNER_CONTEXT).filterExpressionRewrite())
                .on(p -> p.filter(
                        and(
                                or(comparison(EQUAL, a, b), new IsNull(a), flag),
                                or(comparison(EQUAL, a, b), new IsNull(b))),
                        p.values(p.symbol("a", BIGINT), p.symbol("b", BIGINT), p.symbol("flag", BOOLEAN))))
                .doesNotFire();

        // distributed CNF with non-deterministic remaining term
        Expression randomCondition = comparison(GREATER_THAN, new Call(RANDOM, ImmutableList.of()), new Constant(DOUBLE, 0.5));
        tester().assertThat(new RecognizeNullSafeEquality(PLANNER_CONTEXT).filterExpressionRewrite())
                .on(p -> p.filter(
                        and(
                                or(comparison(EQUAL, a, b), new IsNull(a), randomCondition),
                                or(comparison(EQUAL, a, b), new IsNull(b), randomCondition)),
                        p.values(p.symbol("a", BIGINT), p.symbol("b", BIGINT))))
                .doesNotFire();

        // both IS NULL terms in the same disjunct
        tester().assertThat(new RecognizeNullSafeEquality(PLANNER_CONTEXT).filterExpressionRewrite())
                .on(p -> p.filter(
                        and(
                                or(comparison(EQUAL, a, b), new IsNull(a), new IsNull(b)),
                                or(comparison(EQUAL, a, b), new IsNull(b))),
                        p.values(p.symbol("a", BIGINT), p.symbol("b", BIGINT))))
                .doesNotFire();

        // repeated IS NULL terms in one conjunct
        tester().assertThat(new RecognizeNullSafeEquality(PLANNER_CONTEXT).filterExpressionRewrite())
                .on(p -> p.filter(
                        and(
                                or(comparison(EQUAL, a, b), new IsNull(a), new IsNull(a), new IsNull(b), new IsNull(b)),
                                flag),
                        p.values(p.symbol("a", BIGINT), p.symbol("b", BIGINT), p.symbol("flag", BOOLEAN))))
                .doesNotFire();
        tester().assertThat(new RecognizeNullSafeEquality(PLANNER_CONTEXT).filterExpressionRewrite())
                .on(p -> p.filter(
                        and(
                                or(
                                        comparison(EQUAL, a, b),
                                        comparison(EQUAL, a, b),
                                        comparison(EQUAL, b, a),
                                        comparison(EQUAL, b, a),
                                        new IsNull(a),
                                        new IsNull(a),
                                        new IsNull(b),
                                        new IsNull(b)),
                                or(flag, comparison(EQUAL, c, new Constant(BIGINT, 1L)))),
                        p.values(p.symbol("a", BIGINT), p.symbol("b", BIGINT), p.symbol("c", BIGINT), p.symbol("flag", BOOLEAN))))
                .doesNotFire();
    }

    @Test
    @Timeout(10)
    void testLargeDisjunctionWithIsNullStaysLinear()
    {
        Reference a = new Reference(BIGINT, "a");
        Reference flag = new Reference(BOOLEAN, "flag");
        ImmutableList.Builder<Expression> disjuncts = ImmutableList.builder();
        for (int i = 0; i < 10_000; i++) {
            disjuncts.add(comparison(EQUAL, a, new Reference(BIGINT, "b" + i)));
        }
        disjuncts.add(new IsNull(a));

        tester().assertThat(new RecognizeNullSafeEquality(PLANNER_CONTEXT).filterExpressionRewrite())
                .on(p -> {
                    ImmutableList<Symbol> symbols = ImmutableList.<Symbol>builder()
                            .add(p.symbol("a", BIGINT))
                            .add(p.symbol("flag", BOOLEAN))
                            .addAll(IntStream.range(0, 10_000)
                                    .mapToObj(i -> p.symbol("b" + i, BIGINT))
                                    .collect(toImmutableList()))
                            .build();
                    return p.filter(
                            and(
                                    or(disjuncts.build()),
                                    or(flag, comparison(EQUAL, a, new Reference(BIGINT, "b0")))),
                            p.values(symbols.toArray(Symbol[]::new)));
                })
                .doesNotFire();
    }
}
