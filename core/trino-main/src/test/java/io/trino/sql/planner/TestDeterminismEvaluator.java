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
package io.trino.sql.planner;

import com.google.common.collect.ImmutableList;
import io.trino.metadata.TestingFunctionResolution;
import io.trino.spi.type.ArrayType;
import io.trino.spi.type.FunctionType;
import io.trino.spi.type.RowType;
import io.trino.spi.type.Type;
import io.trino.sql.ir.Array;
import io.trino.sql.ir.Bind;
import io.trino.sql.ir.Call;
import io.trino.sql.ir.Case;
import io.trino.sql.ir.Cast;
import io.trino.sql.ir.Coalesce;
import io.trino.sql.ir.Constant;
import io.trino.sql.ir.Expression;
import io.trino.sql.ir.FieldReference;
import io.trino.sql.ir.In;
import io.trino.sql.ir.IsNull;
import io.trino.sql.ir.Lambda;
import io.trino.sql.ir.Let;
import io.trino.sql.ir.Logical;
import io.trino.sql.ir.Match;
import io.trino.sql.ir.MatchClause;
import io.trino.sql.ir.Reference;
import io.trino.sql.ir.Row;
import io.trino.sql.ir.WhenClause;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

import java.util.List;
import java.util.stream.Stream;

import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.BooleanType.BOOLEAN;
import static io.trino.spi.type.DoubleType.DOUBLE;
import static io.trino.spi.type.IntegerType.INTEGER;
import static io.trino.spi.type.VarcharType.VARCHAR;
import static io.trino.sql.ir.Booleans.TRUE;
import static io.trino.sql.ir.ComparisonOperator.GREATER_THAN;
import static io.trino.sql.ir.Logical.Operator.AND;
import static io.trino.sql.ir.TestingIr.comparison;
import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.params.provider.Arguments.arguments;

public class TestDeterminismEvaluator
{
    private static final TestingFunctionResolution FUNCTIONS = new TestingFunctionResolution();

    @Test
    public void testSanity()
    {
        assertThat(DeterminismEvaluator.isDeterministic(function("rand"))).isFalse();
        assertThat(DeterminismEvaluator.isDeterministic(function("random"))).isFalse();
        assertThat(DeterminismEvaluator.isDeterministic(function("shuffle", ImmutableList.of(new ArrayType(VARCHAR)), ImmutableList.of(new Constant(new ArrayType(VARCHAR), null))))).isFalse();
        assertThat(DeterminismEvaluator.isDeterministic(function("uuid"))).isFalse();
        assertThat(DeterminismEvaluator.isDeterministic(function("abs", ImmutableList.of(DOUBLE), ImmutableList.of(new Reference(DOUBLE, "symbol"))))).isTrue();
        assertThat(DeterminismEvaluator.isDeterministic(function("abs", ImmutableList.of(DOUBLE), ImmutableList.of(function("rand"))))).isFalse();
        assertThat(DeterminismEvaluator.isDeterministic(
                function(
                        "abs",
                        ImmutableList.of(DOUBLE),
                        ImmutableList.of(function("abs", ImmutableList.of(DOUBLE), ImmutableList.of(new Reference(DOUBLE, "symbol"))))))).isTrue();
        assertThat(DeterminismEvaluator.isDeterministic(
                function(
                        "filter",
                        ImmutableList.of(new ArrayType(INTEGER), new FunctionType(ImmutableList.of(INTEGER), BOOLEAN)),
                        ImmutableList.of(new Constant(new ArrayType(INTEGER), null), lambda(new Symbol(INTEGER, "a"), comparison(GREATER_THAN, new Reference(INTEGER, "a"), new Constant(INTEGER, 0L))))))).isTrue();
        assertThat(DeterminismEvaluator.isDeterministic(
                function(
                        "filter",
                        ImmutableList.of(new ArrayType(INTEGER), new FunctionType(ImmutableList.of(INTEGER), BOOLEAN)),
                        ImmutableList.of(new Constant(new ArrayType(INTEGER), null), lambda(new Symbol(INTEGER, "a"), comparison(GREATER_THAN, function("rand", ImmutableList.of(INTEGER), ImmutableList.of(new Reference(INTEGER, "a"))), new Constant(INTEGER, 0L))))))).isFalse();
    }

    @Test
    public void testCachingEvaluator()
    {
        DeterminismEvaluator evaluator = DeterminismEvaluator.caching();
        Expression leaf = new Reference(DOUBLE, "symbol");
        Expression deterministic = function("abs", ImmutableList.of(DOUBLE), ImmutableList.of(leaf));
        Expression nonDeterministic = function("rand");
        Expression sharedDeterministic = new Logical(AND, ImmutableList.of(
                comparison(GREATER_THAN, deterministic, new Constant(DOUBLE, 0.0)),
                comparison(GREATER_THAN, deterministic, new Constant(DOUBLE, 1.0))));
        Expression caseWithNonDeterministicDefault = new Case(
                ImmutableList.of(new WhenClause(new Reference(BOOLEAN, "c"), deterministic)),
                nonDeterministic);

        assertThat(evaluator.evaluate(leaf)).isTrue();
        assertThat(evaluator.evaluate(deterministic)).isTrue();
        assertThat(evaluator.evaluate(sharedDeterministic)).isTrue();
        assertThat(evaluator.evaluate(sharedDeterministic)).isTrue();
        assertThat(evaluator.evaluate(nonDeterministic)).isFalse();
        assertThat(evaluator.evaluate(caseWithNonDeterministicDefault)).isFalse();
        assertThat(evaluator.evaluate(caseWithNonDeterministicDefault)).isFalse();
    }

    @ParameterizedTest(name = "{0}")
    @MethodSource("nonDeterministicChildSlots")
    public void testNonDeterministicInEveryChildSlot(String slot, Expression expression)
    {
        assertThat(DeterminismEvaluator.isDeterministic(expression)).isFalse();

        DeterminismEvaluator caching = DeterminismEvaluator.caching();
        assertThat(caching.evaluate(expression)).isFalse();
        assertThat(caching.evaluate(expression)).isFalse();
    }

    private static Stream<Arguments> nonDeterministicChildSlots()
    {
        Expression rand = function("rand");
        Expression randPredicate = comparison(GREATER_THAN, rand, new Constant(DOUBLE, 0.5));
        Expression detDouble = new Reference(DOUBLE, "x");
        Expression detBool = new Reference(BOOLEAN, "b");
        Symbol param = new Symbol(DOUBLE, "p");
        Symbol captured = new Symbol(DOUBLE, "captured");
        RowType doubleRow = RowType.anonymous(ImmutableList.of(DOUBLE));
        Lambda detMatchPredicate = lambda(param, comparison(GREATER_THAN, param.toSymbolReference(), new Constant(DOUBLE, 0.0)));
        Lambda randMatchPredicate = lambda(param, comparison(GREATER_THAN, param.toSymbolReference(), rand));

        return Stream.of(
                arguments("Call argument", function("abs", ImmutableList.of(DOUBLE), ImmutableList.of(rand))),
                arguments("Logical term", new Logical(AND, ImmutableList.of(detBool, randPredicate))),
                arguments("Cast expression", new Cast(rand, BIGINT)),
                arguments("IsNull value", new IsNull(rand)),
                arguments("FieldReference base", new FieldReference(new Row(ImmutableList.of(rand), doubleRow), 0)),
                arguments("Coalesce operand", new Coalesce(detDouble, rand)),
                arguments("Array element", new Array(DOUBLE, ImmutableList.of(detDouble, rand))),
                arguments("Row item", new Row(ImmutableList.of(detDouble, rand), RowType.anonymous(ImmutableList.of(DOUBLE, DOUBLE)))),
                arguments("Lambda body", lambda(param, rand)),
                arguments("In value", new In(rand, ImmutableList.of(detDouble))),
                arguments("In valueList", new In(detDouble, ImmutableList.of(detDouble, rand))),
                arguments("Bind value", new Bind(ImmutableList.of(rand), new Lambda(ImmutableList.of(captured, param), captured.toSymbolReference()))),
                arguments("Bind lambda body", new Bind(ImmutableList.of(detDouble), new Lambda(ImmutableList.of(captured, param), rand))),
                arguments("Let value", new Let(param, rand, param.toSymbolReference())),
                arguments("Let body", new Let(param, detDouble, rand)),
                arguments("Case operand", new Case(ImmutableList.of(new WhenClause(randPredicate, detDouble)), detDouble)),
                arguments("Case result", new Case(ImmutableList.of(new WhenClause(detBool, rand)), detDouble)),
                arguments("Case default", new Case(ImmutableList.of(new WhenClause(detBool, detDouble)), rand)),
                arguments("Match operand", new Match(rand, ImmutableList.of(new MatchClause(detMatchPredicate, detDouble)), detDouble)),
                arguments("Match predicate", new Match(detDouble, ImmutableList.of(new MatchClause(randMatchPredicate, detDouble)), detDouble)),
                arguments("Match result", new Match(detDouble, ImmutableList.of(new MatchClause(detMatchPredicate, rand)), detDouble)),
                arguments("Match default", new Match(detDouble, ImmutableList.of(new MatchClause(detMatchPredicate, detDouble)), rand)));
    }

    @ParameterizedTest(name = "{0}")
    @MethodSource("deterministicExpressionTypes")
    public void testDeterministicForEveryExpressionType(String kind, Expression expression)
    {
        assertThat(DeterminismEvaluator.isDeterministic(expression)).isTrue();

        DeterminismEvaluator caching = DeterminismEvaluator.caching();
        assertThat(caching.evaluate(expression)).isTrue();
        assertThat(caching.evaluate(expression)).isTrue();
    }

    private static Stream<Arguments> deterministicExpressionTypes()
    {
        Expression detDouble = new Reference(DOUBLE, "x");
        Expression detBool = new Reference(BOOLEAN, "b");
        Symbol param = new Symbol(DOUBLE, "p");
        Symbol captured = new Symbol(DOUBLE, "captured");
        RowType doubleRow = RowType.anonymous(ImmutableList.of(DOUBLE));
        Lambda detMatchPredicate = lambda(param, comparison(GREATER_THAN, param.toSymbolReference(), new Constant(DOUBLE, 0.0)));

        return Stream.of(
                arguments("Constant", TRUE),
                arguments("Reference", detDouble),
                arguments("Call", function("abs", ImmutableList.of(DOUBLE), ImmutableList.of(detDouble))),
                arguments("Logical", new Logical(AND, ImmutableList.of(detBool, TRUE))),
                arguments("Cast", new Cast(detDouble, BIGINT)),
                arguments("IsNull", new IsNull(detDouble)),
                arguments("FieldReference", new FieldReference(new Row(ImmutableList.of(detDouble), doubleRow), 0)),
                arguments("Coalesce", new Coalesce(detDouble, new Constant(DOUBLE, 1.0))),
                arguments("Array", new Array(DOUBLE, ImmutableList.of(detDouble))),
                arguments("Row", new Row(ImmutableList.of(detDouble), doubleRow)),
                arguments("Lambda", lambda(param, param.toSymbolReference())),
                arguments("In", new In(detDouble, ImmutableList.of(new Constant(DOUBLE, 1.0)))),
                arguments("Bind", new Bind(ImmutableList.of(detDouble), new Lambda(ImmutableList.of(captured, param), captured.toSymbolReference()))),
                arguments("Let", new Let(param, detDouble, param.toSymbolReference())),
                arguments("Case", new Case(ImmutableList.of(new WhenClause(detBool, detDouble)), detDouble)),
                arguments("Match", new Match(detDouble, ImmutableList.of(new MatchClause(detMatchPredicate, detDouble)), detDouble)));
    }

    private static Call function(String name)
    {
        return function(name, ImmutableList.of(), ImmutableList.of());
    }

    private static Call function(String name, List<Type> types, List<Expression> arguments)
    {
        return FUNCTIONS
                .functionCallBuilder(name)
                .setArguments(types, arguments)
                .build();
    }

    private static Lambda lambda(Symbol symbol, Expression body)
    {
        return new Lambda(ImmutableList.of(symbol), body);
    }
}
