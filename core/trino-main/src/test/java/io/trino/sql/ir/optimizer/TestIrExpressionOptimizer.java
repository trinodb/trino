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
import io.trino.spi.function.OperatorType;
import io.trino.sql.PlannerContext;
import io.trino.sql.ir.Call;
import io.trino.sql.ir.Case;
import io.trino.sql.ir.Coalesce;
import io.trino.sql.ir.Constant;
import io.trino.sql.ir.Expression;
import io.trino.sql.ir.In;
import io.trino.sql.ir.IrExpressions;
import io.trino.sql.ir.IsNull;
import io.trino.sql.ir.Lambda;
import io.trino.sql.ir.Logical;
import io.trino.sql.ir.Match;
import io.trino.sql.ir.MatchClause;
import io.trino.sql.ir.Reference;
import io.trino.sql.ir.WhenClause;
import io.trino.sql.ir.optimizer.rule.FlattenConcat;
import io.trino.sql.planner.Symbol;
import io.trino.type.CharVarcharCoercion;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Map;
import java.util.Optional;

import static io.airlift.slice.Slices.utf8Slice;
import static io.trino.SessionTestUtils.TEST_SESSION;
import static io.trino.SystemSessionProperties.getCharVarcharCoercion;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.BooleanType.BOOLEAN;
import static io.trino.spi.type.DoubleType.DOUBLE;
import static io.trino.spi.type.VarcharType.VARCHAR;
import static io.trino.sql.analyzer.TypeDescriptorProvider.fromTypes;
import static io.trino.sql.ir.Booleans.FALSE;
import static io.trino.sql.ir.Booleans.NULL_BOOLEAN;
import static io.trino.sql.ir.Booleans.TRUE;
import static io.trino.sql.ir.ComparisonOperator.EQUAL;
import static io.trino.sql.ir.ComparisonOperator.IDENTICAL;
import static io.trino.sql.ir.IrExpressions.ifExpression;
import static io.trino.sql.ir.IrExpressions.not;
import static io.trino.sql.ir.Logical.Operator.AND;
import static io.trino.sql.ir.Logical.Operator.OR;
import static io.trino.sql.ir.TestingIr.comparison;
import static io.trino.sql.planner.TestingSymbolAllocator.emptySymbolAllocator;
import static io.trino.testing.TestingSession.testSession;
import static org.assertj.core.api.Assertions.assertThat;

final class TestIrExpressionOptimizer
{
    private static final TestingFunctionResolution FUNCTIONS = new TestingFunctionResolution();
    private static final PlannerContext PLANNER_CONTEXT = FUNCTIONS.getPlannerContext();
    private static final CharVarcharCoercion CHAR_VARCHAR_COERCION = getCharVarcharCoercion(TEST_SESSION);
    private static final ResolvedFunction ADD_BIGINT = FUNCTIONS.resolveOperator(OperatorType.ADD, ImmutableList.of(BIGINT, BIGINT));
    private static final ResolvedFunction RANDOM = FUNCTIONS.resolveFunction("random", ImmutableList.of());
    private static final IrExpressionOptimizer OPTIMIZER = IrExpressionOptimizer.newOptimizer(PLANNER_CONTEXT);
    private static final IrExpressionOptimizer PARTIAL_EVALUATOR = IrExpressionOptimizer.newPartialEvaluator(PLANNER_CONTEXT);

    @Test
    void testNestedNormalForms()
    {
        Reference conditionA = new Reference(BOOLEAN, "a");
        Reference conditionB = new Reference(BOOLEAN, "b");
        Reference resultX = new Reference(BOOLEAN, "x");

        // Top-down CASE flattening merges nested default CASE before inner SimplifyRedundantCase runs
        Expression nestedCaseWithRedundantDefault = new Case(
                ImmutableList.of(new WhenClause(conditionA, resultX)),
                new Case(ImmutableList.of(new WhenClause(conditionB, FALSE)), FALSE));
        Expression flattenedCase = new Case(
                ImmutableList.of(
                        new WhenClause(conditionA, resultX),
                        new WhenClause(conditionB, FALSE)),
                FALSE);
        assertThat(optimize(nestedCaseWithRedundantDefault)).isEqualTo(Optional.of(flattenedCase));
        assertThat(optimize(flattenedCase)).isEqualTo(Optional.empty());

        // Top-down CASE flattening lets SimplifyRedundantCase fold nested IF(..., TRUE, IF(..., TRUE, FALSE))
        Expression nestedIf = ifExpression(conditionA, TRUE, ifExpression(conditionB, TRUE, FALSE));
        Expression simplifiedNestedIf = new Logical(OR, ImmutableList.of(
                comparison(IDENTICAL, conditionA, TRUE),
                comparison(IDENTICAL, conditionB, TRUE)));
        assertThat(optimize(nestedIf)).isEqualTo(Optional.of(simplifiedNestedIf));
        assertThat(optimize(simplifiedNestedIf)).isEqualTo(Optional.empty());

        // Rules apply to the outer conjunction before it is flattened, so SimplifyComplementaryLogicalTerms sees the complementary pair
        Expression innerAnd = new Logical(AND, ImmutableList.of(conditionA, conditionB));
        Expression negatedInnerAnd = not(PLANNER_CONTEXT.getMetadata(), CHAR_VARCHAR_COERCION, innerAnd);
        Expression nestedComplementaryAnd = new Logical(AND, ImmutableList.of(innerAnd, negatedInnerAnd));
        Expression flattenedComplementaryAnd = new Logical(AND, ImmutableList.of(conditionA, conditionB, new IsNull(innerAnd)));
        assertThat(optimize(nestedComplementaryAnd)).isEqualTo(Optional.of(flattenedComplementaryAnd));
        assertThat(optimize(flattenedComplementaryAnd)).isEqualTo(Optional.empty());

        // Top-down Match flattening merges a nested Match on a constant operand before inner EvaluateMatch runs
        Constant constantOperand = new Constant(BIGINT, 1L);
        Reference valueA = new Reference(BIGINT, "a");
        Symbol parameter = new Symbol(BIGINT, "operand");
        MatchClause equalityWithFreeRef = equalityClause(valueA, new Constant(BIGINT, 10L));
        MatchClause inNullClause = new MatchClause(
                new Lambda(ImmutableList.of(parameter), new In(parameter.toSymbolReference(), ImmutableList.of(new Constant(BIGINT, null)))),
                new Constant(BIGINT, 20L));
        MatchClause evaluatedNullClause = new MatchClause(
                new Lambda(ImmutableList.of(parameter), NULL_BOOLEAN),
                new Constant(BIGINT, 20L));
        Expression nestedMatch = new Match(
                constantOperand,
                ImmutableList.of(equalityWithFreeRef),
                new Match(constantOperand, ImmutableList.of(inNullClause), new Constant(BIGINT, 30L)));
        Expression flattenedMatch = new Match(
                constantOperand,
                ImmutableList.of(equalityWithFreeRef, evaluatedNullClause),
                new Constant(BIGINT, 30L));
        assertThat(optimize(nestedMatch)).isEqualTo(Optional.of(flattenedMatch));
        assertThat(optimize(flattenedMatch)).isEqualTo(Optional.empty());
    }

    @Test
    void testLeftDeepAnd()
    {
        Expression nonDeterministic = comparison(EQUAL, new Call(RANDOM, ImmutableList.of()), new Constant(DOUBLE, 0.5));
        Expression current = comparison(EQUAL, new Constant(BIGINT, 1L), new Constant(BIGINT, 1L));
        ImmutableList.Builder<Expression> expectedTerms = ImmutableList.builder();
        for (int i = 0; i < 4; i++) {
            Reference reference = new Reference(BOOLEAN, "c" + i);
            current = new Logical(AND, ImmutableList.of(current, reference));
            expectedTerms.add(reference);
        }
        // Duplicate deterministic term is removed; repeated non-deterministic terms are preserved
        current = new Logical(AND, ImmutableList.of(current, new Reference(BOOLEAN, "c0")));
        current = new Logical(AND, ImmutableList.of(current, nonDeterministic));
        current = new Logical(AND, ImmutableList.of(current, nonDeterministic));
        expectedTerms.add(nonDeterministic);
        expectedTerms.add(nonDeterministic);

        Expression expected = new Logical(AND, expectedTerms.build());
        assertThat(optimize(current)).isEqualTo(Optional.of(expected));
        assertThat(optimize(expected)).isEqualTo(Optional.empty());
    }

    @Test
    void testNestedCoalesce()
    {
        Expression nonDeterministic = new Case(
                ImmutableList.of(new WhenClause(
                        comparison(EQUAL, new Call(RANDOM, ImmutableList.of()), new Constant(DOUBLE, 0.5)),
                        new Constant(DOUBLE, 1.0))),
                new Constant(DOUBLE, null));
        Expression current = new Constant(DOUBLE, null);
        ImmutableList.Builder<Expression> expectedOperands = ImmutableList.builder();
        for (int i = 0; i < 4; i++) {
            Reference reference = new Reference(DOUBLE, "c" + i);
            current = new Coalesce(current, reference);
            expectedOperands.add(reference);
        }
        current = new Coalesce(current, new Reference(DOUBLE, "c0"));
        current = new Coalesce(current, nonDeterministic);
        current = new Coalesce(current, nonDeterministic);
        expectedOperands.add(nonDeterministic);
        expectedOperands.add(nonDeterministic);

        Expression expected = new Coalesce(expectedOperands.build());
        assertThat(optimize(current)).isEqualTo(Optional.of(expected));
        assertThat(optimize(expected)).isEqualTo(Optional.empty());
    }

    @Test
    void testNestedCase()
    {
        int count = 4;
        Expression current = new Constant(BIGINT, -1L);
        ImmutableList.Builder<WhenClause> expectedClauses = ImmutableList.builderWithExpectedSize(count);
        for (int i = count - 1; i >= 0; i--) {
            WhenClause clause = new WhenClause(new Reference(BOOLEAN, "c" + i), new Constant(BIGINT, (i + 1) * 10L));
            current = new Case(ImmutableList.of(clause), current);
        }
        for (int i = 0; i < count; i++) {
            expectedClauses.add(new WhenClause(new Reference(BOOLEAN, "c" + i), new Constant(BIGINT, (i + 1) * 10L)));
        }

        Expression expected = new Case(expectedClauses.build(), new Constant(BIGINT, -1L));
        assertThat(optimize(current)).isEqualTo(Optional.of(expected));
        assertThat(optimize(expected)).isEqualTo(Optional.empty());
        assertThat(partialEvaluate(current)).isEqualTo(Optional.empty());
    }

    @Test
    void testNestedMatch()
    {
        int count = 4;
        Reference operand = new Reference(BIGINT, "x");
        Expression current = new Constant(BIGINT, -1L);
        ImmutableList.Builder<MatchClause> expectedClauses = ImmutableList.builderWithExpectedSize(count);
        for (int i = count - 1; i >= 0; i--) {
            MatchClause clause = equalityClause(new Constant(BIGINT, (long) i), new Constant(BIGINT, (i + 1) * 10L));
            current = new Match(operand, ImmutableList.of(clause), current);
        }
        for (int i = 0; i < count; i++) {
            expectedClauses.add(equalityClause(new Constant(BIGINT, (long) i), new Constant(BIGINT, (i + 1) * 10L)));
        }

        Expression expected = new Match(operand, expectedClauses.build(), new Constant(BIGINT, -1L));
        assertThat(optimize(current)).isEqualTo(Optional.of(expected));
        assertThat(optimize(expected)).isEqualTo(Optional.empty());
        assertThat(partialEvaluate(current)).isEqualTo(Optional.empty());

        // Non-deterministic Match operand must not be flattened
        Expression random = new Call(RANDOM, ImmutableList.of());
        Expression nonDeterministicMatch = new Match(
                random,
                ImmutableList.of(equalityClause(new Constant(DOUBLE, 1.0), new Constant(BIGINT, 10L))),
                new Match(
                        random,
                        ImmutableList.of(equalityClause(new Constant(DOUBLE, 2.0), new Constant(BIGINT, 20L))),
                        new Constant(BIGINT, 0L)));
        assertThat(optimize(nonDeterministicMatch)).isEqualTo(Optional.empty());
    }

    @Test
    void testPartialEvaluatorFoldsConstantsWithoutFlattening()
    {
        Reference symbolX = new Reference(BIGINT, "x");
        Reference symbolY = new Reference(BIGINT, "y");
        Expression foldedAdd = new Call(ADD_BIGINT, ImmutableList.of(new Constant(BIGINT, 1L), new Constant(BIGINT, 2L)));
        Expression nested = new Coalesce(
                new Coalesce(symbolX, foldedAdd),
                symbolY);

        assertThat(partialEvaluate(nested))
                .isEqualTo(Optional.of(new Coalesce(
                        new Coalesce(symbolX, new Constant(BIGINT, 3L)),
                        symbolY)));

        Map<Symbol, Expression> bindings = ImmutableMap.of(new Symbol(BIGINT, "x"), new Constant(BIGINT, 4L));
        Expression boundAddition = new Call(ADD_BIGINT, ImmutableList.of(symbolX, new Constant(BIGINT, 5L)));
        assertThat(PARTIAL_EVALUATOR.process(boundAddition, testSession(), emptySymbolAllocator(), bindings))
                .isEqualTo(Optional.of(new Constant(BIGINT, 9L)));
    }

    @Test
    void testNestedAdditionWithLeafFold()
    {
        Expression input = new Call(ADD_BIGINT, ImmutableList.of(new Constant(BIGINT, 1L), new Constant(BIGINT, 1L)));
        Expression expected = new Constant(BIGINT, 2L);
        for (int i = 0; i < 4; i++) {
            Reference reference = new Reference(BIGINT, "c" + i);
            input = new Call(ADD_BIGINT, ImmutableList.of(input, reference));
            expected = new Call(ADD_BIGINT, ImmutableList.of(expected, reference));
        }

        assertThat(optimize(input)).isEqualTo(Optional.of(expected));
        assertThat(optimize(expected)).isEqualTo(Optional.empty());
    }

    @Test
    void testRedundantCaseAndAlternatingLogical()
    {
        Reference condition0 = new Reference(BOOLEAN, "c0");
        Reference condition1 = new Reference(BOOLEAN, "c1");
        Reference condition2 = new Reference(BOOLEAN, "c2");
        Case redundantCase = new Case(
                ImmutableList.of(
                        new WhenClause(condition0, TRUE),
                        new WhenClause(condition1, FALSE),
                        new WhenClause(condition2, TRUE)),
                FALSE);

        Expression expected = new Logical(OR, ImmutableList.of(
                comparison(IDENTICAL, condition0, TRUE),
                new Logical(AND, ImmutableList.of(
                        not(PLANNER_CONTEXT.getMetadata(), CHAR_VARCHAR_COERCION, comparison(IDENTICAL, condition1, TRUE)),
                        comparison(IDENTICAL, condition2, TRUE)))));
        assertThat(optimize(redundantCase)).isEqualTo(Optional.of(expected));
        assertThat(optimize(expected)).isEqualTo(Optional.empty());
    }

    @Test
    void testFlattenConcatPreservesChunkBoundaries()
    {
        // The outermost call is flattened first, so it takes as many trailing arguments as the limit allows
        int leafCount = FlattenConcat.MAX_ARGUMENTS + 5;
        int innerCount = leafCount - (FlattenConcat.MAX_ARGUMENTS - 1);
        Expression input = new Reference(VARCHAR, "c0");
        ImmutableList.Builder<Expression> firstChunk = ImmutableList.builder();
        firstChunk.add(input);
        ImmutableList.Builder<Expression> outerArguments = ImmutableList.builder();
        for (int i = 1; i < leafCount; i++) {
            Reference reference = new Reference(VARCHAR, "c" + i);
            input = concat(input, reference);
            if (i < innerCount) {
                firstChunk.add(reference);
            }
            else {
                outerArguments.add(reference);
            }
        }

        Expression expected = concat(ImmutableList.<Expression>builder()
                .add(concat(firstChunk.build()))
                .addAll(outerArguments.build())
                .build());
        assertThat(optimize(input)).isEqualTo(Optional.of(expected));
        assertThat(optimize(expected)).isEqualTo(Optional.empty());
        assertThat(partialEvaluate(input)).isEqualTo(Optional.empty());
    }

    @Test
    void testSharedSubexpressionDag()
    {
        // Shared foldable expression instance must fold in every occurrence
        Expression foldable = new Call(ADD_BIGINT, ImmutableList.of(new Constant(BIGINT, 1L), new Constant(BIGINT, 2L)));
        Expression expression = new Logical(AND, ImmutableList.of(
                comparison(EQUAL, new Reference(BIGINT, "a"), foldable),
                comparison(EQUAL, new Reference(BIGINT, "b"), foldable)));

        Expression expected = new Logical(AND, ImmutableList.of(
                comparison(EQUAL, new Reference(BIGINT, "a"), new Constant(BIGINT, 3L)),
                comparison(EQUAL, new Reference(BIGINT, "b"), new Constant(BIGINT, 3L))));
        assertThat(optimize(expression)).isEqualTo(Optional.of(expected));

        // Shared non-foldable node with a non-leaf child hits the identity set on the second occurrence
        Expression sharedNonLeaf = new Logical(OR, ImmutableList.of(
                comparison(EQUAL, new Reference(VARCHAR, "s"), new Constant(VARCHAR, utf8Slice("x"))),
                new Reference(BOOLEAN, "flag")));
        Expression duplicate = new Logical(AND, ImmutableList.of(sharedNonLeaf, sharedNonLeaf));
        assertThat(optimize(duplicate)).isEqualTo(Optional.of(sharedNonLeaf));
    }

    private static Optional<Expression> optimize(Expression expression)
    {
        return OPTIMIZER.process(expression, testSession(), emptySymbolAllocator(), ImmutableMap.of());
    }

    private static Optional<Expression> partialEvaluate(Expression expression)
    {
        return PARTIAL_EVALUATOR.process(expression, testSession(), emptySymbolAllocator(), ImmutableMap.of());
    }

    private static Call concat(Expression... arguments)
    {
        return concat(ImmutableList.copyOf(arguments));
    }

    private static Call concat(List<Expression> arguments)
    {
        return new Call(FUNCTIONS.resolveFunction("concat", fromTypes(arguments.stream().map(Expression::type).toList())), arguments);
    }

    private static MatchClause equalityClause(Expression value, Expression result)
    {
        return IrExpressions.equalityClause(PLANNER_CONTEXT.getMetadata(), CHAR_VARCHAR_COERCION, new Symbol(value.type(), "operand"), value, result);
    }
}
