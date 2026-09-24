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

import com.google.common.base.Predicate;
import com.google.common.base.Predicates;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableSet;
import com.google.common.collect.Iterables;
import io.trino.metadata.ResolvedFunction;
import io.trino.metadata.TestingFunctionResolution;
import io.trino.spi.function.OperatorType;
import io.trino.spi.type.FunctionType;
import io.trino.sql.ir.Call;
import io.trino.sql.ir.Case;
import io.trino.sql.ir.Cast;
import io.trino.sql.ir.Coalesce;
import io.trino.sql.ir.Constant;
import io.trino.sql.ir.Expression;
import io.trino.sql.ir.In;
import io.trino.sql.ir.IrExpressions;
import io.trino.sql.ir.IsNull;
import io.trino.sql.ir.Lambda;
import io.trino.sql.ir.Match;
import io.trino.sql.ir.MatchClause;
import io.trino.sql.ir.Reference;
import io.trino.sql.ir.WhenClause;
import io.trino.sql.planner.plan.DynamicFilterId;
import io.trino.type.CharVarcharCoercion;
import io.trino.type.UnknownType;
import org.junit.jupiter.api.Test;

import java.util.Arrays;
import java.util.Collection;
import java.util.HashSet;
import java.util.List;
import java.util.Set;

import static com.google.common.base.Preconditions.checkArgument;
import static com.google.common.base.Predicates.not;
import static com.google.common.collect.ImmutableSet.toImmutableSet;
import static io.airlift.slice.Slices.utf8Slice;
import static io.trino.SessionTestUtils.TEST_SESSION;
import static io.trino.SystemSessionProperties.getCharVarcharCoercion;
import static io.trino.operator.scalar.TryFunction.TRY_FUNCTION_NAME;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.DateTimeEncoding.packDateTimeWithZone;
import static io.trino.spi.type.DoubleType.DOUBLE;
import static io.trino.spi.type.IntegerType.INTEGER;
import static io.trino.spi.type.TimeZoneKey.UTC_KEY;
import static io.trino.spi.type.TimestampWithTimeZoneType.TIMESTAMP_TZ_MILLIS;
import static io.trino.spi.type.VarcharType.VARCHAR;
import static io.trino.sql.DynamicFilters.createDynamicFilterExpression;
import static io.trino.sql.analyzer.TypeDescriptorProvider.fromTypes;
import static io.trino.sql.ir.ComparisonOperator.EQUAL;
import static io.trino.sql.ir.ComparisonOperator.GREATER_THAN;
import static io.trino.sql.ir.ComparisonOperator.IDENTICAL;
import static io.trino.sql.ir.IrExpressions.matchComparison;
import static io.trino.sql.ir.IrUtils.and;
import static io.trino.sql.ir.TestingIr.comparison;
import static io.trino.sql.ir.TestingIr.nullIf;
import static io.trino.sql.planner.TestingPlannerContext.PLANNER_CONTEXT;
import static io.trino.sql.planner.TestingSymbolAllocator.emptySymbolAllocator;
import static org.assertj.core.api.Assertions.assertThat;

public class TestEqualityInference
{
    private static final CharVarcharCoercion CHAR_VARCHAR_COERCION = getCharVarcharCoercion(TEST_SESSION);
    private static final TestingFunctionResolution FUNCTIONS = new TestingFunctionResolution();
    private static final ResolvedFunction ADD_BIGINT = FUNCTIONS.resolveOperator(OperatorType.ADD, ImmutableList.of(BIGINT, BIGINT));
    private static final ResolvedFunction MULTIPLY_BIGINT = FUNCTIONS.resolveOperator(OperatorType.MULTIPLY, ImmutableList.of(BIGINT, BIGINT));
    private static final ResolvedFunction AT_TIMEZONE = FUNCTIONS.resolveFunction("at_timezone", fromTypes(TIMESTAMP_TZ_MILLIS, VARCHAR));
    private static final ResolvedFunction TO_UNIXTIME = FUNCTIONS.resolveFunction("to_unixtime", fromTypes(TIMESTAMP_TZ_MILLIS));
    private static final ResolvedFunction DIVIDE_DOUBLE = FUNCTIONS.resolveOperator(OperatorType.DIVIDE, ImmutableList.of(DOUBLE, DOUBLE));

    private final TestingFunctionResolution functionResolution = new TestingFunctionResolution();

    @Test
    public void testDoesNotInferRedundantStraddlingPredicates()
    {
        EqualityInference inference = new EqualityInference(
                PLANNER_CONTEXT,
                CHAR_VARCHAR_COERCION,
                equals("a1", "b1"),
                equals(add(new Reference(BIGINT, "a1"), new Constant(BIGINT, 1L)), new Constant(BIGINT, 0L)),
                equals(new Reference(BIGINT, "a2"), add(new Reference(BIGINT, "a1"), new Constant(BIGINT, 2L))),
                equals(new Reference(BIGINT, "a1"), add("a3", "b3")),
                equals(new Reference(BIGINT, "b2"), add("a4", "b4")));
        EqualityInference.EqualityPartition partition = inference.generateEqualitiesPartitionedBy(symbols("a1", "a2", "a3", "a4"));
        assertThat(partition.scopeEqualities()).containsExactly(
                equals(new Constant(BIGINT, 0L), add(new Reference(BIGINT, "a1"), new Constant(BIGINT, 1L))),
                equals(new Reference(BIGINT, "a2"), add(new Reference(BIGINT, "a1"), new Constant(BIGINT, 2L))));
        assertThat(partition.scopeComplementEqualities()).containsExactly(
                equals(new Constant(BIGINT, 0L), add(new Reference(BIGINT, "b1"), new Constant(BIGINT, 1L))));
        // there shouldn't be equality a2 = b1 + 1 as it can be derived from a2 = a1 + 1, a1 = b1
        assertThat(partition.scopeStraddlingEqualities()).containsExactly(
                equals("a1", "b1"),
                equals(new Reference(BIGINT, "a1"), add("a3", "b3")),
                equals(new Reference(BIGINT, "b2"), add("a4", "b4")));
        assertThat(inference.generateScopeEqualities(symbols("a1", "a2", "a3", "a4"))).containsExactlyElementsOf(partition.scopeEqualities());
        assertThat(inference.generateScopeEqualities(symbols("b1", "b2", "b3", "b4"))).containsExactlyElementsOf(partition.scopeComplementEqualities());
    }

    @Test
    public void testTransitivity()
    {
        EqualityInference inference = new EqualityInference(
                PLANNER_CONTEXT,
                CHAR_VARCHAR_COERCION,
                equals("a1", "b1"),
                equals("b1", "c1"),
                equals("d1", "c1"),
                equals("a2", "b2"),
                equals("b2", "a2"),
                equals("b2", "c2"),
                equals("d2", "b2"),
                equals("c2", "d2"));

        assertThat(inference.rewrite(someExpression("a1", "a2"), symbols("d1", "d2"))).isEqualTo(someExpression("d1", "d2"));

        assertThat(inference.rewrite(someExpression("a1", "c1"), symbols("b1"))).isEqualTo(someExpression("b1", "b1"));

        assertThat(inference.rewrite(someExpression("a1", "a2"), symbols("b1", "d2", "c3"))).isEqualTo(someExpression("b1", "d2"));

        // Both starting expressions should canonicalize to the same expression
        assertThat(inference.getScopedCanonical(new Reference(BIGINT, "a2"), matchesSymbols("c2", "d2"))).isEqualTo(inference.getScopedCanonical(new Reference(BIGINT, "b2"), matchesSymbols("c2", "d2")));
        Expression canonical = inference.getScopedCanonical(new Reference(BIGINT, "a2"), matchesSymbols("c2", "d2"));

        // Given multiple translatable candidates, should choose the canonical
        assertThat(inference.rewrite(someExpression("a2", "b2"), symbols("c2", "d2"))).isEqualTo(someExpression(canonical, canonical));
    }

    @Test
    public void testTriviallyRewritable()
    {
        Expression expression = new EqualityInference(PLANNER_CONTEXT, CHAR_VARCHAR_COERCION)
                .rewrite(someExpression("a1", "a2"), symbols("a1", "a2"));

        assertThat(expression).isEqualTo(someExpression("a1", "a2"));
    }

    @Test
    public void testUnrewritable()
    {
        EqualityInference inference = new EqualityInference(
                PLANNER_CONTEXT,
                CHAR_VARCHAR_COERCION,
                equals("a1", "b1"),
                equals("a2", "b2"));

        assertThat(inference.rewrite(someExpression("a1", "a2"), symbols("b1", "c1"))).isNull();
        assertThat(inference.rewrite(someExpression("c1", "c2"), symbols("a1", "a2"))).isNull();
    }

    @Test
    public void testSubstitutionOfDistinguishableEqualValues()
    {
        // 0.0 = -0.0, but 1 / 0.0 <> 1 / -0.0
        Reference a = new Reference(DOUBLE, "a");
        Reference b = new Reference(DOUBLE, "b");
        EqualityInference inference = new EqualityInference(PLANNER_CONTEXT, CHAR_VARCHAR_COERCION, equals(a, b));
        Set<Symbol> scope = ImmutableSet.of(new Symbol(DOUBLE, "b"));

        assertThat(inference.rewrite(comparison(GREATER_THAN, a, new Constant(DOUBLE, 0.0)), scope))
                .isEqualTo(comparison(GREATER_THAN, b, new Constant(DOUBLE, 0.0)));
        assertThat(inference.rewrite(new In(a, ImmutableList.of(new Constant(DOUBLE, 1.0), new Constant(DOUBLE, 2.0))), scope))
                .isEqualTo(new In(b, ImmutableList.of(new Constant(DOUBLE, 1.0), new Constant(DOUBLE, 2.0))));
        assertThat(inference.rewrite(new IsNull(a), scope)).isEqualTo(new IsNull(b));
        assertThat(inference.rewrite(dynamicFilter(a), scope)).isEqualTo(dynamicFilter(b));
        // a coalesce returns one of its operands
        assertThat(inference.rewrite(comparison(GREATER_THAN, new Coalesce(a, new Constant(DOUBLE, 1.0)), new Constant(DOUBLE, 0.0)), scope))
                .isEqualTo(comparison(GREATER_THAN, new Coalesce(b, new Constant(DOUBLE, 1.0)), new Constant(DOUBLE, 0.0)));
        assertThat(inference.rewrite(a, scope)).isNull();
        Expression reciprocal = new Call(DIVIDE_DOUBLE, ImmutableList.of(new Constant(DOUBLE, 1.0), a));
        assertThat(inference.rewrite(comparison(GREATER_THAN, reciprocal, new Constant(DOUBLE, 0.0)), scope))
                .isNull();

        // c = 1 / a is kept, but must not lead to c = 1 / b
        Reference c = new Reference(DOUBLE, "c");
        EqualityInference derived = new EqualityInference(PLANNER_CONTEXT, CHAR_VARCHAR_COERCION, equals(a, b), equals(c, reciprocal));
        assertThat(derived.getEqualitySets())
                .noneMatch(set -> set.contains(new Call(DIVIDE_DOUBLE, ImmutableList.of(new Constant(DOUBLE, 1.0), b))));
        assertThat(derived.generateEqualitiesPartitionedBy(ImmutableSet.of(new Symbol(DOUBLE, "a"), new Symbol(DOUBLE, "c"))).scopeEqualities())
                .containsAnyOf(equals(c, reciprocal), equals(reciprocal, c));

        // at_timezone and to_unixtime depend only on the instant of a timestamp with time zone
        Reference s = new Reference(TIMESTAMP_TZ_MILLIS, "s");
        Reference t = new Reference(TIMESTAMP_TZ_MILLIS, "t");
        EqualityInference instants = new EqualityInference(PLANNER_CONTEXT, CHAR_VARCHAR_COERCION, equals(s, t));
        assertThat(instants.rewrite(comparison(GREATER_THAN, new Call(TO_UNIXTIME, ImmutableList.of(s)), new Constant(DOUBLE, 0.0)), ImmutableSet.of(new Symbol(TIMESTAMP_TZ_MILLIS, "t"))))
                .isEqualTo(comparison(GREATER_THAN, new Call(TO_UNIXTIME, ImmutableList.of(t)), new Constant(DOUBLE, 0.0)));
        Constant utc = new Constant(VARCHAR, utf8Slice("UTC"));
        Constant epoch = new Constant(TIMESTAMP_TZ_MILLIS, packDateTimeWithZone(0, UTC_KEY));
        assertThat(instants.rewrite(comparison(GREATER_THAN, new Call(AT_TIMEZONE, ImmutableList.of(s, utc)), epoch), ImmutableSet.of(new Symbol(TIMESTAMP_TZ_MILLIS, "t"))))
                .isEqualTo(comparison(GREATER_THAN, new Call(AT_TIMEZONE, ImmutableList.of(t, utc)), epoch));
    }

    @Test
    public void testParseEqualityExpression()
    {
        EqualityInference inference = new EqualityInference(
                PLANNER_CONTEXT,
                CHAR_VARCHAR_COERCION,
                equals("a1", "b1"),
                equals("a1", "c1"),
                equals("c1", "a1"));

        Expression expression = inference.rewrite(someExpression("a1", "b1"), symbols("c1"));
        assertThat(expression).isEqualTo(someExpression("c1", "c1"));
    }

    @Test
    public void testExtractInferrableEqualities()
    {
        EqualityInference inference = new EqualityInference(
                PLANNER_CONTEXT,
                CHAR_VARCHAR_COERCION,
                and(equals("a1", "b1"), equals("b1", "c1"), someExpression("c1", "d1")));

        // Able to rewrite to c1 due to equalities
        assertThat(new Reference(BIGINT, "c1")).isEqualTo(inference.rewrite(new Reference(BIGINT, "a1"), symbols("c1")));

        // But not be able to rewrite to d1 which is not connected via equality
        assertThat(inference.rewrite(new Reference(BIGINT, "a1"), symbols("d1"))).isNull();
    }

    @Test
    public void testEqualityPartitionGeneration()
    {
        EqualityInference inference = new EqualityInference(
                PLANNER_CONTEXT,
                CHAR_VARCHAR_COERCION,
                equals(new Reference(BIGINT, "a1"), new Reference(BIGINT, "b1")),
                equals(add("a1", "a1"), multiply(new Reference(BIGINT, "a1"), new Constant(BIGINT, 2L))),
                equals(new Reference(BIGINT, "b1"), new Reference(BIGINT, "c1")),
                equals(add("a1", "a1"), new Reference(BIGINT, "c1")),
                equals(add("a1", "b1"), new Reference(BIGINT, "c1")));

        EqualityInference.EqualityPartition emptyScopePartition = inference.generateEqualitiesPartitionedBy(ImmutableSet.of());
        // Cannot generate any scope equalities with no matching symbols
        assertThat(emptyScopePartition.scopeEqualities()).isEmpty();
        // All equalities should be represented in the inverse scope
        assertThat(emptyScopePartition.scopeComplementEqualities()).isNotEmpty();
        // There should be no equalities straddling the scope
        assertThat(emptyScopePartition.scopeStraddlingEqualities()).isEmpty();

        EqualityInference.EqualityPartition equalityPartition = inference.generateEqualitiesPartitionedBy(symbols("c1"));

        // There should be equalities in the scope, that only use c1 and are all inferrable equalities
        assertThat(equalityPartition.scopeEqualities()).isNotEmpty();
        assertThat(Iterables.all(equalityPartition.scopeEqualities(), matchesSymbolScope(matchesSymbols("c1")))).isTrue();
        assertThat(Iterables.all(equalityPartition.scopeEqualities(), expression -> EqualityInference.isInferenceCandidate(PLANNER_CONTEXT, CHAR_VARCHAR_COERCION, expression))).isTrue();

        // There should be equalities in the inverse scope, that never use c1 and are all inferrable equalities
        assertThat(equalityPartition.scopeComplementEqualities()).isNotEmpty();
        assertThat(Iterables.all(equalityPartition.scopeComplementEqualities(), matchesSymbolScope(not(matchesSymbols("c1"))))).isTrue();
        assertThat(Iterables.all(equalityPartition.scopeComplementEqualities(), expression -> EqualityInference.isInferenceCandidate(PLANNER_CONTEXT, CHAR_VARCHAR_COERCION, expression))).isTrue();

        // There should be equalities in the straddling scope, that should use both c1 and not c1 symbols
        assertThat(equalityPartition.scopeStraddlingEqualities()).isNotEmpty();
        assertThat(Iterables.any(equalityPartition.scopeStraddlingEqualities(), matchesStraddlingScope(matchesSymbols("c1")))).isTrue();
        assertThat(Iterables.all(equalityPartition.scopeStraddlingEqualities(), expression -> EqualityInference.isInferenceCandidate(PLANNER_CONTEXT, CHAR_VARCHAR_COERCION, expression))).isTrue();

        // There should be a "full cover" of all of the equalities used
        // THUS, we should be able to plug the generated equalities back in and get an equivalent set of equalities back the next time around
        EqualityInference newInference = new EqualityInference(
                PLANNER_CONTEXT,
                CHAR_VARCHAR_COERCION,
                ImmutableList.<Expression>builder()
                        .addAll(equalityPartition.scopeEqualities())
                        .addAll(equalityPartition.scopeComplementEqualities())
                        .addAll(equalityPartition.scopeStraddlingEqualities())
                        .build());

        EqualityInference.EqualityPartition newEqualityPartition = newInference.generateEqualitiesPartitionedBy(symbols("c1"));

        assertThat(setCopy(equalityPartition.scopeEqualities())).isEqualTo(setCopy(newEqualityPartition.scopeEqualities()));
        assertThat(setCopy(equalityPartition.scopeComplementEqualities())).isEqualTo(setCopy(newEqualityPartition.scopeComplementEqualities()));
        assertThat(setCopy(equalityPartition.scopeStraddlingEqualities())).isEqualTo(setCopy(newEqualityPartition.scopeStraddlingEqualities()));
    }

    @Test
    public void testMultipleEqualitySetsPredicateGeneration()
    {
        EqualityInference inference = new EqualityInference(
                PLANNER_CONTEXT,
                CHAR_VARCHAR_COERCION,
                equals("a1", "b1"),
                equals("b1", "c1"),
                equals("c1", "d1"),
                equals("a2", "b2"),
                equals("b2", "c2"),
                equals("c2", "d2"));

        // Generating equalities for disjoint groups
        EqualityInference.EqualityPartition equalityPartition = inference.generateEqualitiesPartitionedBy(symbols("a1", "a2", "b1", "b2"));

        // There should be equalities in the scope, that only use a* and b* symbols and are all inferrable equalities
        assertThat(equalityPartition.scopeEqualities()).isNotEmpty();
        assertThat(Iterables.all(equalityPartition.scopeEqualities(), matchesSymbolScope(symbolBeginsWith("a", "b")))).isTrue();
        assertThat(Iterables.all(equalityPartition.scopeEqualities(), expression -> EqualityInference.isInferenceCandidate(PLANNER_CONTEXT, CHAR_VARCHAR_COERCION, expression))).isTrue();

        // There should be equalities in the inverse scope, that never use a* and b* symbols and are all inferrable equalities
        assertThat(equalityPartition.scopeComplementEqualities()).isNotEmpty();
        assertThat(Iterables.all(equalityPartition.scopeComplementEqualities(), matchesSymbolScope(not(symbolBeginsWith("a", "b"))))).isTrue();
        assertThat(Iterables.all(equalityPartition.scopeComplementEqualities(), expression -> EqualityInference.isInferenceCandidate(PLANNER_CONTEXT, CHAR_VARCHAR_COERCION, expression))).isTrue();

        // There should be equalities in the straddling scope, that should use both c1 and not c1 symbols
        assertThat(equalityPartition.scopeStraddlingEqualities()).isNotEmpty();
        assertThat(Iterables.any(equalityPartition.scopeStraddlingEqualities(), matchesStraddlingScope(symbolBeginsWith("a", "b")))).isTrue();
        assertThat(Iterables.all(equalityPartition.scopeStraddlingEqualities(), expression -> EqualityInference.isInferenceCandidate(PLANNER_CONTEXT, CHAR_VARCHAR_COERCION, expression))).isTrue();

        // Again, there should be a "full cover" of all of the equalities used
        // THUS, we should be able to plug the generated equalities back in and get an equivalent set of equalities back the next time around
        EqualityInference newInference = new EqualityInference(
                PLANNER_CONTEXT,
                CHAR_VARCHAR_COERCION,
                ImmutableList.<Expression>builder()
                        .addAll(equalityPartition.scopeEqualities())
                        .addAll(equalityPartition.scopeComplementEqualities())
                        .addAll(equalityPartition.scopeStraddlingEqualities())
                        .build());

        EqualityInference.EqualityPartition newEqualityPartition = newInference.generateEqualitiesPartitionedBy(symbols("a1", "a2", "b1", "b2"));

        assertThat(setCopy(equalityPartition.scopeEqualities())).isEqualTo(setCopy(newEqualityPartition.scopeEqualities()));
        assertThat(setCopy(equalityPartition.scopeComplementEqualities())).isEqualTo(setCopy(newEqualityPartition.scopeComplementEqualities()));
        assertThat(setCopy(equalityPartition.scopeStraddlingEqualities())).isEqualTo(setCopy(newEqualityPartition.scopeStraddlingEqualities()));
    }

    @Test
    public void testSubExpressionRewrites()
    {
        EqualityInference inference = new EqualityInference(
                PLANNER_CONTEXT,
                CHAR_VARCHAR_COERCION,
                equals(new Reference(BIGINT, "a1"), add("b", "c")), // a1 = b + c
                equals(new Reference(BIGINT, "a2"), multiply(new Reference(BIGINT, "b"), add("b", "c"))), // a2 = b * (b + c)
                equals(new Reference(BIGINT, "a3"), multiply(new Reference(BIGINT, "a1"), add("b", "c")))); // a3 = a1 * (b + c)

        // Expression (b + c) should get entirely rewritten as a1
        assertThat(inference.rewrite(add("b", "c"), symbols("a1", "a2"))).isEqualTo(new Reference(BIGINT, "a1"));

        // Only the sub-expression (b + c) should get rewritten in terms of a*
        assertThat(inference.rewrite(multiply(new Reference(BIGINT, "ax"), add("b", "c")), symbols("ax", "a1", "a2", "a3"))).isEqualTo(multiply(new Reference(BIGINT, "ax"), new Reference(BIGINT, "a1")));

        // To be compliant, could rewrite either the whole expression, or just the sub-expression. Rewriting larger expressions are preferred
        assertThat(inference.rewrite(multiply(new Reference(BIGINT, "a1"), add("b", "c")), symbols("a1", "a2", "a3"))).isEqualTo(new Reference(BIGINT, "a3"));
    }

    @Test
    public void testConstantEqualities()
    {
        EqualityInference inference = new EqualityInference(
                PLANNER_CONTEXT,
                CHAR_VARCHAR_COERCION,
                equals("a1", "b1"),
                equals("b1", "c1"),
                equals(new Reference(BIGINT, "c1"), new Constant(BIGINT, 1L)));

        // Should always prefer a constant if available (constant is part of all scopes)
        assertThat(inference.rewrite(new Reference(BIGINT, "a1"), symbols("a1", "b1"))).isEqualTo(new Constant(BIGINT, 1L));

        // All scope equalities should utilize the constant if possible
        EqualityInference.EqualityPartition equalityPartition = inference.generateEqualitiesPartitionedBy(symbols("a1", "b1"));
        assertThat(equalitiesAsSets(equalityPartition.scopeEqualities())).isEqualTo(set(set(new Reference(BIGINT, "a1"), new Constant(BIGINT, 1L)), set(new Reference(BIGINT, "b1"), new Constant(BIGINT, 1L))));
        assertThat(equalitiesAsSets(equalityPartition.scopeComplementEqualities())).isEqualTo(set(set(new Reference(BIGINT, "c1"), new Constant(BIGINT, 1L))));

        // There should be no scope straddling equalities as the full set of equalities should be already represented by the scope and inverse scope
        assertThat(equalityPartition.scopeStraddlingEqualities()).isEmpty();
    }

    @Test
    public void testFactsSubstituteWithoutStatingEquality()
    {
        // x IS NOT DISTINCT FROM b + c states the value of x, but x = b + c is null where b + c is
        Expression fact = identical(new Reference(BIGINT, "x"), add("b", "c"));
        EqualityInference inference = EqualityInference.withFacts(PLANNER_CONTEXT, CHAR_VARCHAR_COERCION, ImmutableList.of(), ImmutableList.of(fact));

        assertThat(inference.rewrite(add("b", "c"), symbols("x"))).isEqualTo(new Reference(BIGINT, "x"));
        assertThat(inference.rewrite(comparison(GREATER_THAN, add("b", "c"), new Constant(BIGINT, 5L)), symbols("x")))
                .isEqualTo(comparison(GREATER_THAN, new Reference(BIGINT, "x"), new Constant(BIGINT, 5L)));
        assertThat(inference.generateScopeEqualities(symbols("x", "b", "c"))).isEmpty();
        EqualityInference.EqualityPartition partition = inference.generateEqualitiesPartitionedBy(symbols("x"));
        assertThat(partition.scopeEqualities()).isEmpty();
        assertThat(partition.scopeComplementEqualities()).isEmpty();
        assertThat(partition.scopeStraddlingEqualities()).isEmpty();

        // An equality the facts do not state is generated with =
        EqualityInference withPredicate = EqualityInference.withFacts(PLANNER_CONTEXT, CHAR_VARCHAR_COERCION, ImmutableList.of(equals(new Reference(BIGINT, "x"), new Reference(BIGINT, "y"))), ImmutableList.of(fact));
        assertThat(withPredicate.generateScopeEqualities(symbols("y", "b", "c"))).containsExactly(equals(new Reference(BIGINT, "y"), add("b", "c")));
    }

    @Test
    public void testFactsOnlyLinkPredicatesGivenAsFacts()
    {
        // A predicate given to the inference is a condition, never a substitution
        EqualityInference inference = EqualityInference.withFacts(PLANNER_CONTEXT, CHAR_VARCHAR_COERCION, ImmutableList.of(identical(new Reference(BIGINT, "x"), add("b", "c"))), ImmutableList.of());
        assertThat(inference.rewrite(add("b", "c"), symbols("x"))).isNull();
    }

    @Test
    public void testOfFactsGeneratesSubstitutions()
    {
        EqualityInference inference = EqualityInference.ofFacts(
                PLANNER_CONTEXT,
                CHAR_VARCHAR_COERCION,
                and(identical(new Reference(BIGINT, "x"), add("b", "c")), identical(new Reference(BIGINT, "y"), add("b", "c"))));

        assertThat(inference.generateScopeEqualities(symbols("x", "y"))).containsExactly(identical(new Reference(BIGINT, "x"), new Reference(BIGINT, "y")));
    }

    @Test
    public void testEqualityGeneration()
    {
        EqualityInference inference = new EqualityInference(
                PLANNER_CONTEXT,
                CHAR_VARCHAR_COERCION,
                equals(new Reference(BIGINT, "a1"), add("b", "c")), // a1 = b + c
                equals(new Reference(BIGINT, "e1"), add("b", "d")), // e1 = b + d
                equals("c", "d"));

        Expression scopedCanonical = inference.getScopedCanonical(new Reference(BIGINT, "e1"), symbolBeginsWith("a"));
        assertThat(scopedCanonical).isEqualTo(new Reference(BIGINT, "a1"));
    }

    @Test
    public void testScopedCanonicalTieBreaking()
    {
        // Symbol-free expressions beat references and compound expressions; smaller tree size and
        // lexicographical order break ties among symbol-free expressions.
        EqualityInference symbolFreeInference = new EqualityInference(
                PLANNER_CONTEXT,
                CHAR_VARCHAR_COERCION,
                equals(new Reference(BIGINT, "a"), add(new Constant(BIGINT, 1L), new Constant(BIGINT, 0L))),
                equals(new Reference(BIGINT, "a"), new Constant(BIGINT, 2L)),
                equals(new Reference(BIGINT, "a"), new Constant(BIGINT, 1L)),
                equals("a", "b"),
                equals(new Reference(BIGINT, "a"), add("c", "d")));

        assertThat(symbolFreeInference.getScopedCanonical(new Reference(BIGINT, "a"), matchesSymbols("b"))).isEqualTo(new Constant(BIGINT, 1L));
        // Reference lookup requires at least one Reference in scope even when a constant exists
        assertThat(symbolFreeInference.getScopedCanonical(new Reference(BIGINT, "a"), matchesSymbols("c", "d"))).isNull();
        // Non-reference lookup returns the symbol-free canonical even when no Reference is in scope
        assertThat(symbolFreeInference.getScopedCanonical(add("c", "d"), matchesSymbols("c", "d"))).isEqualTo(new Constant(BIGINT, 1L));

        // Non-constant symbol-free compound expression still beats in-scope Reference
        Expression zeroSymbolCall = add(new Constant(BIGINT, 1L), new Constant(BIGINT, 2L));
        EqualityInference compoundConstantInference = new EqualityInference(
                PLANNER_CONTEXT,
                CHAR_VARCHAR_COERCION,
                equals(new Reference(BIGINT, "a"), zeroSymbolCall),
                equals("a", "b"),
                equals(new Reference(BIGINT, "a"), add("c", "d")));

        assertThat(compoundConstantInference.getScopedCanonical(new Reference(BIGINT, "a"), matchesSymbols("b"))).isEqualTo(zeroSymbolCall);
        assertThat(compoundConstantInference.getScopedCanonical(new Reference(BIGINT, "a"), matchesSymbols("c", "d"))).isNull();
        assertThat(compoundConstantInference.getScopedCanonical(add("c", "d"), matchesSymbols("c", "d"))).isEqualTo(zeroSymbolCall);

        // Without symbol-free members: alphabetical Reference beats compound expressions;
        // without any in-scope Reference, compound members rank by symbol count, tree size, then toString()
        Expression oneSymbolSmall = add(new Reference(BIGINT, "x"), new Constant(BIGINT, 1L));
        Expression oneSymbolSmallTie = add(new Reference(BIGINT, "x"), new Constant(BIGINT, 2L));
        Expression oneSymbolLarger = add(oneSymbolSmall, new Constant(BIGINT, 0L));
        EqualityInference compoundInference = new EqualityInference(
                PLANNER_CONTEXT,
                CHAR_VARCHAR_COERCION,
                equals("z", "b"),
                equals(new Reference(BIGINT, "z"), add("x", "y")),
                equals(new Reference(BIGINT, "z"), oneSymbolLarger),
                equals(new Reference(BIGINT, "z"), oneSymbolSmallTie),
                equals(new Reference(BIGINT, "z"), oneSymbolSmall));

        assertThat(compoundInference.getScopedCanonical(add("x", "y"), matchesSymbols("z", "b", "x", "y"))).isEqualTo(new Reference(BIGINT, "b"));
        assertThat(compoundInference.getScopedCanonical(new Reference(BIGINT, "z"), matchesSymbols("x", "y"))).isNull();
        assertThat(compoundInference.getScopedCanonical(add("x", "y"), matchesSymbols("x", "y"))).isEqualTo(oneSymbolSmall);

        // Fewer symbols beats smaller tree size
        EqualityInference symbolCountInference = new EqualityInference(
                PLANNER_CONTEXT,
                CHAR_VARCHAR_COERCION,
                equals(new Reference(BIGINT, "z"), add("x", "y")),
                equals(new Reference(BIGINT, "z"), oneSymbolLarger));

        assertThat(symbolCountInference.getScopedCanonical(add("x", "y"), matchesSymbols("x", "y"))).isEqualTo(oneSymbolLarger);
    }

    @Test
    public void testCachedScopedCanonicalSeparatesReferenceAndNonReference()
    {
        // Both lookups share an ImmutableSet scope cache entry for the same EqualityClass,
        // but Reference lookup must return null while non-Reference lookup resolves the scoped member.
        Set<Symbol> scope = symbols("x", "y");

        // Case 1: no symbol-free canonical; query Reference first, then non-Reference
        EqualityInference compoundInference = new EqualityInference(
                PLANNER_CONTEXT,
                CHAR_VARCHAR_COERCION,
                equals(new Reference(BIGINT, "p"), add("x", "y")),
                equals(new Reference(BIGINT, "p"), add(new Reference(BIGINT, "x"), new Constant(BIGINT, 1L))));

        assertThat(compoundInference.rewrite(new Reference(BIGINT, "p"), scope)).isNull();
        assertThat(compoundInference.rewrite(add("x", "y"), scope)).isEqualTo(add(new Reference(BIGINT, "x"), new Constant(BIGINT, 1L)));

        // Case 2: symbol-free canonical; query non-Reference first, then Reference
        EqualityInference constantInference = new EqualityInference(
                PLANNER_CONTEXT,
                CHAR_VARCHAR_COERCION,
                equals(new Reference(BIGINT, "p"), new Constant(BIGINT, 1L)),
                equals(new Reference(BIGINT, "p"), add("x", "y")));

        assertThat(constantInference.rewrite(add("x", "y"), scope)).isEqualTo(new Constant(BIGINT, 1L));
        assertThat(constantInference.rewrite(new Reference(BIGINT, "p"), scope)).isNull();

        // Case 3: successful Reference lookup followed by non-Reference lookup on the same cached scope
        Set<Symbol> scopeWithReference = symbols("p");
        assertThat(constantInference.rewrite(new Reference(BIGINT, "p"), scopeWithReference)).isEqualTo(new Constant(BIGINT, 1L));
        assertThat(constantInference.rewrite(add("x", "y"), scopeWithReference)).isEqualTo(new Constant(BIGINT, 1L));
        assertThat(compoundInference.rewrite(new Reference(BIGINT, "p"), scopeWithReference)).isEqualTo(new Reference(BIGINT, "p"));
        assertThat(compoundInference.rewrite(add("x", "y"), scopeWithReference)).isEqualTo(new Reference(BIGINT, "p"));
    }

    @Test
    public void testMutableScopeSetIsNotStaleCached()
    {
        EqualityInference inference = new EqualityInference(
                PLANNER_CONTEXT,
                CHAR_VARCHAR_COERCION,
                equals("a", "b"),
                equals("b", "c"),
                equals("c", "d"));

        Set<Symbol> mutableScope = new HashSet<>();
        mutableScope.add(new Symbol(BIGINT, "c"));

        assertThat(inference.rewrite(new Reference(BIGINT, "a"), mutableScope)).isEqualTo(new Reference(BIGINT, "c"));
        assertThat(inference.generateScopeEqualities(mutableScope)).isEmpty();

        // Adding a lexicographically smaller symbol in place must invalidate any prior result
        mutableScope.add(new Symbol(BIGINT, "b"));
        assertThat(inference.rewrite(new Reference(BIGINT, "a"), mutableScope)).isEqualTo(new Reference(BIGINT, "b"));
        assertThat(inference.generateScopeEqualities(mutableScope)).containsExactly(equals("b", "c"));

        // Removing a symbol in place must not reuse a stale canonical
        mutableScope.remove(new Symbol(BIGINT, "b"));
        assertThat(inference.rewrite(new Reference(BIGINT, "a"), mutableScope)).isEqualTo(new Reference(BIGINT, "c"));
        assertThat(inference.generateScopeEqualities(mutableScope)).isEmpty();

        // Compound member ensures generateScopeEqualities performs scoped canonical lookups
        EqualityInference compoundInference = new EqualityInference(
                PLANNER_CONTEXT,
                CHAR_VARCHAR_COERCION,
                equals("p", "q"),
                equals(new Reference(BIGINT, "t"), add(new Reference(BIGINT, "p"), new Constant(BIGINT, 1L))));

        Set<Symbol> compoundScope = new HashSet<>();
        compoundScope.add(new Symbol(BIGINT, "q"));
        compoundScope.add(new Symbol(BIGINT, "t"));
        assertThat(compoundInference.generateScopeEqualities(compoundScope)).containsExactly(equals(new Reference(BIGINT, "t"), add(new Reference(BIGINT, "q"), new Constant(BIGINT, 1L))));

        compoundScope.remove(new Symbol(BIGINT, "q"));
        compoundScope.add(new Symbol(BIGINT, "p"));
        assertThat(compoundInference.generateScopeEqualities(compoundScope)).containsExactly(equals(new Reference(BIGINT, "t"), add(new Reference(BIGINT, "p"), new Constant(BIGINT, 1L))));
    }

    @Test
    public void testGenerateScopeEqualitiesMatchesPartitionedScopeEqualities()
    {
        // Two equality classes that are 3 substitutions apart stay separate after single-step
        // derivation, yet both rewrite into the same scoped equality; generateScopeEqualities must
        // deduplicate identically to generateEqualitiesPartitionedBy().scopeEqualities().
        Expression left1 = add(add("b1", "c1"), new Reference(BIGINT, "d1"));
        Expression right1 = multiply(multiply(new Reference(BIGINT, "b1"), new Reference(BIGINT, "c1")), new Reference(BIGINT, "d1"));
        Expression left2 = add(add("b2", "c2"), new Reference(BIGINT, "d2"));
        Expression right2 = multiply(multiply(new Reference(BIGINT, "b2"), new Reference(BIGINT, "c2")), new Reference(BIGINT, "d2"));

        EqualityInference inference = new EqualityInference(
                PLANNER_CONTEXT,
                CHAR_VARCHAR_COERCION,
                equals("b1", "b2"),
                equals("c1", "c2"),
                equals("d1", "d2"),
                equals(left1, right1),
                equals(left2, right2));

        Set<Symbol> scope = symbols("b2", "c2", "d2");
        List<Expression> scopeEqualities = inference.generateScopeEqualities(scope);
        assertThat(scopeEqualities).containsExactly(equals(left2, right2));
        assertThat(scopeEqualities).containsExactlyElementsOf(inference.generateEqualitiesPartitionedBy(scope).scopeEqualities());
    }

    @Test
    public void testExpressionsThatMayReturnNullOnNonNullInput()
    {
        List<Expression> candidates = ImmutableList.of(
                new Cast(new Reference(BIGINT, "b"), BIGINT),
                functionResolution
                        .functionCallBuilder(TRY_FUNCTION_NAME)
                        .addArgument(new FunctionType(ImmutableList.of(), BIGINT), new Lambda(ImmutableList.of(), new Reference(BIGINT, "b")))
                        .build(),
                nullIf(emptySymbolAllocator(), new Reference(BIGINT, "b"), new Constant(BIGINT, 1L)),
                new In(new Reference(BIGINT, "b"), ImmutableList.of(new Constant(BIGINT, null))),
                new Case(ImmutableList.of(new WhenClause(IrExpressions.not(functionResolution.getMetadata(), CHAR_VARCHAR_COERCION, new IsNull(new Reference(BIGINT, "b"))), new Constant(UnknownType.UNKNOWN, null))), new Constant(UnknownType.UNKNOWN, null)),
                new Match(new Reference(INTEGER, "b"), ImmutableList.of(equalityClause(number(1), new Constant(INTEGER, null))), new Constant(INTEGER, null)));

        for (Expression candidate : candidates) {
            EqualityInference inference = new EqualityInference(
                    PLANNER_CONTEXT,
                    CHAR_VARCHAR_COERCION,
                    equals(new Reference(BIGINT, "b"), new Reference(BIGINT, "x")),
                    equals(new Reference(candidate.type(), "a"), candidate));

            List<Expression> equalities = inference.generateEqualitiesPartitionedBy(symbols("b")).scopeStraddlingEqualities();
            assertThat(equalities).hasSize(1);
            assertThat(equalities.get(0).equals(equals(new Reference(BIGINT, "x"), new Reference(BIGINT, "b"))) || equalities.get(0).equals(equals(new Reference(BIGINT, "b"), new Reference(BIGINT, "x")))).isTrue();
        }
    }

    private static Predicate<Expression> matchesSymbolScope(Predicate<Symbol> symbolScope)
    {
        return expression -> Iterables.all(SymbolsExtractor.extractUnique(expression), symbolScope);
    }

    private static Predicate<Expression> matchesStraddlingScope(Predicate<Symbol> symbolScope)
    {
        return expression -> {
            Set<Symbol> symbols = SymbolsExtractor.extractUnique(expression);
            return Iterables.any(symbols, symbolScope) && Iterables.any(symbols, not(symbolScope));
        };
    }

    private static Expression dynamicFilter(Expression input)
    {
        return createDynamicFilterExpression(PLANNER_CONTEXT.getMetadata(), CHAR_VARCHAR_COERCION, new DynamicFilterId("df"), DOUBLE, input);
    }

    private static Expression someExpression(String symbol1, String symbol2)
    {
        return someExpression(new Reference(BIGINT, symbol1), new Reference(BIGINT, symbol2));
    }

    private static Expression someExpression(Expression expression1, Expression expression2)
    {
        return comparison(GREATER_THAN, expression1, expression2);
    }

    private static Expression add(String symbol1, String symbol2)
    {
        return add(new Reference(BIGINT, symbol1), new Reference(BIGINT, symbol2));
    }

    private static Expression add(Expression expression1, Expression expression2)
    {
        return new Call(ADD_BIGINT, ImmutableList.of(expression1, expression2));
    }

    private static Expression multiply(Expression expression1, Expression expression2)
    {
        return new Call(MULTIPLY_BIGINT, ImmutableList.of(expression1, expression2));
    }

    private static Expression equals(String symbol1, String symbol2)
    {
        return equals(new Reference(BIGINT, symbol1), new Reference(BIGINT, symbol2));
    }

    private static Expression equals(Expression expression1, Expression expression2)
    {
        return comparison(EQUAL, expression1, expression2);
    }

    private static Expression identical(Expression expression1, Expression expression2)
    {
        return comparison(IDENTICAL, expression1, expression2);
    }

    private static Constant number(long number)
    {
        if (number >= Integer.MIN_VALUE && number < Integer.MAX_VALUE) {
            return new Constant(INTEGER, number);
        }

        return new Constant(BIGINT, number);
    }

    private static Set<Symbol> symbols(String... symbols)
    {
        return Arrays.stream(symbols)
                .map(name -> new Symbol(BIGINT, name))
                .collect(toImmutableSet());
    }

    private static Predicate<Symbol> matchesSymbols(String... symbols)
    {
        return matchesSymbols(Arrays.asList(symbols));
    }

    private static Predicate<Symbol> matchesSymbols(Collection<String> symbols)
    {
        Set<Symbol> symbolSet = symbols.stream()
                .map(name -> new Symbol(BIGINT, name))
                .collect(toImmutableSet());

        return Predicates.in(symbolSet);
    }

    private static Predicate<Symbol> symbolBeginsWith(String... prefixes)
    {
        return symbolBeginsWith(Arrays.asList(prefixes));
    }

    private static Predicate<Symbol> symbolBeginsWith(Iterable<String> prefixes)
    {
        return symbol -> {
            for (String prefix : prefixes) {
                if (symbol.name().startsWith(prefix)) {
                    return true;
                }
            }
            return false;
        };
    }

    private static Set<Set<Expression>> equalitiesAsSets(Iterable<Expression> expressions)
    {
        ImmutableSet.Builder<Set<Expression>> builder = ImmutableSet.builder();
        for (Expression expression : expressions) {
            builder.add(equalityAsSet(expression));
        }
        return builder.build();
    }

    private static Set<Expression> equalityAsSet(Expression expression)
    {
        IrExpressions.Comparison comparison = matchComparison(expression);
        checkArgument(comparison != null, "Expected a comparison: %s", expression);
        checkArgument(comparison.operator() == EQUAL);
        return ImmutableSet.of(comparison.left(), comparison.right());
    }

    @SafeVarargs
    private static <E> Set<E> set(E... elements)
    {
        return ImmutableSet.copyOf(elements);
    }

    private static <E> Set<E> setCopy(Iterable<E> elements)
    {
        return ImmutableSet.copyOf(elements);
    }

    private static MatchClause equalityClause(Expression value, Expression result)
    {
        return IrExpressions.equalityClause(PLANNER_CONTEXT.getMetadata(), CHAR_VARCHAR_COERCION, new Symbol(value.type(), "operand"), value, result);
    }
}
