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
package io.trino.sql.planner.optimizations;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ImmutableSet;
import io.trino.Session;
import io.trino.metadata.Metadata;
import io.trino.spi.type.ArrayType;
import io.trino.spi.type.BigintType;
import io.trino.spi.type.RowType;
import io.trino.spi.type.Type;
import io.trino.sql.ir.Call;
import io.trino.sql.ir.Case;
import io.trino.sql.ir.ComparisonOperator;
import io.trino.sql.ir.Constant;
import io.trino.sql.ir.Expression;
import io.trino.sql.ir.IrUtils;
import io.trino.sql.ir.IsNull;
import io.trino.sql.ir.Match;
import io.trino.sql.ir.WhenClause;
import io.trino.sql.planner.PlanNodeIdAllocator;
import io.trino.sql.planner.Symbol;
import io.trino.sql.planner.SymbolAllocator;
import io.trino.sql.planner.plan.AggregationNode.Aggregation;
import io.trino.sql.planner.plan.ApplyNode;
import io.trino.sql.planner.plan.Assignments;
import io.trino.sql.planner.plan.CorrelatedJoinNode;
import io.trino.sql.planner.plan.JoinType;
import io.trino.sql.planner.plan.PlanNode;
import io.trino.sql.planner.plan.ProjectNode;
import io.trino.sql.planner.plan.SimplePlanRewriter;

import java.util.EnumSet;
import java.util.List;
import java.util.Optional;
import java.util.function.Function;

import static com.google.common.base.Preconditions.checkState;
import static com.google.common.collect.Iterables.getOnlyElement;
import static io.trino.SystemSessionProperties.getCharVarcharCoercion;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.BooleanType.BOOLEAN;
import static io.trino.spi.type.TypeUtils.typeHasNaN;
import static io.trino.sql.ir.Booleans.FALSE;
import static io.trino.sql.ir.Booleans.TRUE;
import static io.trino.sql.ir.ComparisonOperator.EQUAL;
import static io.trino.sql.ir.ComparisonOperator.GREATER_THAN;
import static io.trino.sql.ir.ComparisonOperator.GREATER_THAN_OR_EQUAL;
import static io.trino.sql.ir.ComparisonOperator.LESS_THAN;
import static io.trino.sql.ir.ComparisonOperator.LESS_THAN_OR_EQUAL;
import static io.trino.sql.ir.ComparisonOperator.NOT_EQUAL;
import static io.trino.sql.ir.IrExpressions.comparison;
import static io.trino.sql.ir.IrExpressions.equalityClause;
import static io.trino.sql.ir.IrExpressions.not;
import static io.trino.sql.ir.IrUtils.combineConjuncts;
import static io.trino.sql.ir.IrUtils.or;
import static io.trino.sql.planner.plan.AggregationNode.globalAggregation;
import static io.trino.sql.planner.plan.AggregationNode.singleAggregation;
import static io.trino.sql.planner.plan.ApplyNode.Quantifier.ALL;
import static io.trino.sql.planner.plan.SimplePlanRewriter.rewriteWith;
import static java.util.Objects.requireNonNull;

public class TransformQuantifiedComparisonApplyToCorrelatedJoin
        implements PlanOptimizer
{
    private final Metadata metadata;

    public TransformQuantifiedComparisonApplyToCorrelatedJoin(Metadata metadata)
    {
        this.metadata = requireNonNull(metadata, "metadata is null");
    }

    @Override
    public PlanNode optimize(PlanNode plan, Context context)
    {
        return rewriteWith(new Rewriter(context.idAllocator(), context.symbolAllocator(), metadata, context.session()), plan, null);
    }

    private static class Rewriter
            extends SimplePlanRewriter<PlanNode>
    {
        private final PlanNodeIdAllocator idAllocator;
        private final SymbolAllocator symbolAllocator;
        private final Metadata metadata;
        private final Session session;

        public Rewriter(PlanNodeIdAllocator idAllocator, SymbolAllocator symbolAllocator, Metadata metadata, Session session)
        {
            this.idAllocator = requireNonNull(idAllocator, "idAllocator is null");
            this.symbolAllocator = requireNonNull(symbolAllocator, "symbolAllocator is null");
            this.metadata = requireNonNull(metadata, "metadata is null");
            this.session = requireNonNull(session, "session is null");
        }

        @Override
        public PlanNode visitApply(ApplyNode node, RewriteContext<PlanNode> context)
        {
            if (node.getSubqueryAssignments().size() != 1) {
                return context.defaultRewrite(node);
            }

            ApplyNode.SetExpression expression = getOnlyElement(node.getSubqueryAssignments().values());
            if (expression instanceof ApplyNode.QuantifiedComparison comparison) {
                if (isComparisonWithBoundsExact(comparison.reference().type())) {
                    return rewriteQuantifiedApplyNode(node, comparison, context);
                }
                return rewriteUsingCounts(node, comparison, context);
            }

            return context.defaultRewrite(node);
        }

        private static boolean isComparisonWithBoundsExact(Type type)
        {
            // Comparing with min and max is exact if every element compares definitely with them. A ROW or ARRAY
            // containing a null can compare as unknown with them while comparing false with another element.
            return type.isOrderable() && !(type instanceof RowType) && !(type instanceof ArrayType);
        }

        private PlanNode rewriteUsingCounts(ApplyNode node, ApplyNode.QuantifiedComparison quantifiedComparison, RewriteContext<PlanNode> context)
        {
            PlanNode subqueryPlan = context.rewrite(node.getSubquery());

            // ALL is decided by an element comparing false, ANY by an element comparing true
            Expression elementComparison = comparison(
                    metadata,
                    getCharVarcharCoercion(session),
                    mapOperator(quantifiedComparison),
                    quantifiedComparison.value().toSymbolReference(),
                    quantifiedComparison.reference().toSymbolReference());
            Expression decidingComparison;
            Constant decidedResult;
            Constant undecidedResult;
            if (quantifiedComparison.quantifier() == ALL) {
                decidingComparison = not(metadata, getCharVarcharCoercion(session), elementComparison);
                decidedResult = FALSE;
                undecidedResult = TRUE;
            }
            else {
                decidingComparison = elementComparison;
                decidedResult = TRUE;
                undecidedResult = FALSE;
            }

            Symbol deciding = symbolAllocator.newSymbol("deciding", BOOLEAN);
            Symbol unknown = symbolAllocator.newSymbol("unknown", BOOLEAN);
            PlanNode elementComparisons = new ProjectNode(
                    idAllocator.getNextId(),
                    subqueryPlan,
                    Assignments.builder()
                            .put(deciding, decidingComparison)
                            .put(unknown, new IsNull(elementComparison))
                            .build());

            Symbol decidingCount = symbolAllocator.newSymbol("deciding_count", BIGINT);
            Symbol unknownCount = symbolAllocator.newSymbol("unknown_count", BIGINT);
            PlanNode counts = singleAggregation(
                    idAllocator.getNextId(),
                    elementComparisons,
                    ImmutableMap.of(
                            decidingCount, countWithMask(deciding),
                            unknownCount, countWithMask(unknown)),
                    globalAggregation());

            // The compared value is used by the subquery
            List<Symbol> correlation = ImmutableSet.<Symbol>builder()
                    .addAll(node.getCorrelation())
                    .add(quantifiedComparison.value())
                    .build()
                    .asList();
            PlanNode join = new CorrelatedJoinNode(
                    node.getId(),
                    context.rewrite(node.getInput()),
                    counts,
                    correlation,
                    JoinType.INNER,
                    TRUE,
                    node.getOriginSubquery());

            Expression result = new Case(
                    ImmutableList.of(
                            new WhenClause(isPositive(decidingCount), decidedResult),
                            new WhenClause(isPositive(unknownCount), new Constant(BOOLEAN, null))),
                    undecidedResult);

            return projectExpressions(join, Assignments.of(getOnlyElement(node.getSubqueryAssignments().keySet()), result));
        }

        private PlanNode rewriteQuantifiedApplyNode(ApplyNode node, ApplyNode.QuantifiedComparison quantifiedComparison, RewriteContext<PlanNode> context)
        {
            PlanNode subqueryPlan = context.rewrite(node.getSubquery());

            Symbol outputColumn = getOnlyElement(subqueryPlan.getOutputSymbols());
            Type outputColumnType = outputColumn.type();
            checkState(outputColumnType.isOrderable(), "Subquery result type must be orderable");

            Symbol minValue = symbolAllocator.newSymbol("min", outputColumnType);
            Symbol maxValue = symbolAllocator.newSymbol("max", outputColumnType);
            Symbol countAllValue = symbolAllocator.newSymbol("count_all", BigintType.BIGINT);
            Symbol countNonNullValue = symbolAllocator.newSymbol("count_non_null", BigintType.BIGINT);

            List<Expression> outputColumnReferences = ImmutableList.of(outputColumn.toSymbolReference());

            ImmutableMap.Builder<Symbol, Aggregation> aggregations = ImmutableMap.builder();
            Optional<Symbol> countNanValue = Optional.empty();
            if (typeHasNaN(outputColumnType) && quantifiedComparison.quantifier() == ALL) {
                // NaN compares false with every value, but min and max skip it unless all elements are NaN
                Symbol isNan = symbolAllocator.newSymbol("is_nan", BOOLEAN);
                subqueryPlan = new ProjectNode(
                        idAllocator.getNextId(),
                        subqueryPlan,
                        Assignments.builder()
                                .putIdentity(outputColumn)
                                .put(isNan, new Call(
                                        metadata.resolveBuiltinFunction(getCharVarcharCoercion(session), "is_nan", ImmutableList.of(outputColumnType)),
                                        outputColumnReferences))
                                .build());
                countNanValue = Optional.of(symbolAllocator.newSymbol("count_nan", BIGINT));
                aggregations.put(countNanValue.get(), countWithMask(isNan));
            }

            aggregations
                    .put(minValue, new Aggregation(
                            metadata.resolveBuiltinFunction(getCharVarcharCoercion(session), "min", ImmutableList.of(outputColumnType)),
                            outputColumnReferences,
                            false,
                            Optional.empty(),
                            Optional.empty(),
                            Optional.empty()))
                    .put(maxValue, new Aggregation(
                            metadata.resolveBuiltinFunction(getCharVarcharCoercion(session), "max", ImmutableList.of(outputColumnType)),
                            outputColumnReferences,
                            false,
                            Optional.empty(),
                            Optional.empty(),
                            Optional.empty()))
                    .put(countAllValue, new Aggregation(
                            metadata.resolveBuiltinFunction(getCharVarcharCoercion(session), "count", ImmutableList.of()),
                            ImmutableList.of(),
                            false,
                            Optional.empty(),
                            Optional.empty(),
                            Optional.empty()))
                    .put(countNonNullValue, new Aggregation(
                            metadata.resolveBuiltinFunction(getCharVarcharCoercion(session), "count", ImmutableList.of(outputColumnType)),
                            outputColumnReferences,
                            false,
                            Optional.empty(),
                            Optional.empty(),
                            Optional.empty()));

            subqueryPlan = singleAggregation(
                    idAllocator.getNextId(),
                    subqueryPlan,
                    aggregations.buildOrThrow(),
                    globalAggregation());

            PlanNode join = new CorrelatedJoinNode(
                    node.getId(),
                    context.rewrite(node.getInput()),
                    subqueryPlan,
                    node.getCorrelation(),
                    JoinType.INNER,
                    TRUE,
                    node.getOriginSubquery());

            Expression valueComparedToSubquery = rewriteUsingBounds(quantifiedComparison, minValue, maxValue, countAllValue, countNonNullValue, countNanValue);

            Symbol quantifiedComparisonSymbol = getOnlyElement(node.getSubqueryAssignments().keySet());

            return projectExpressions(join, Assignments.of(quantifiedComparisonSymbol, valueComparedToSubquery));
        }

        public Expression rewriteUsingBounds(ApplyNode.QuantifiedComparison quantifiedComparison, Symbol minValue, Symbol maxValue, Symbol countAllValue, Symbol countNonNullValue, Optional<Symbol> countNanValue)
        {
            Constant emptySetResult;
            Function<List<Expression>, Expression> quantifier;
            if (quantifiedComparison.quantifier() == ALL) {
                emptySetResult = TRUE;
                quantifier = IrUtils::combineConjuncts;
            }
            else {
                emptySetResult = FALSE;
                quantifier = IrUtils::combineDisjuncts;
            }
            Expression comparisonWithExtremeValue = getBoundComparisons(quantifiedComparison, minValue, maxValue);
            if (countNanValue.isPresent()) {
                // For a non-null value, ALL is false if any element is NaN
                comparisonWithExtremeValue = combineConjuncts(
                        comparisonWithExtremeValue,
                        or(
                                not(metadata, getCharVarcharCoercion(session), isPositive(countNanValue.get())),
                                new IsNull(quantifiedComparison.value().toSymbolReference())));
            }

            Symbol matchOperand = symbolAllocator.newSymbol("match_operand", BIGINT);
            return new Match(
                    countAllValue.toSymbolReference(),
                    ImmutableList.of(equalityClause(
                            metadata,
                            getCharVarcharCoercion(session),
                            matchOperand,
                            new Constant(BIGINT, 0L),
                            emptySetResult)),
                    quantifier.apply(ImmutableList.of(
                            comparisonWithExtremeValue,
                            new Case(
                                    ImmutableList.of(
                                            new WhenClause(
                                                    comparison(metadata, getCharVarcharCoercion(session), NOT_EQUAL, countAllValue.toSymbolReference(), countNonNullValue.toSymbolReference()),
                                                    new Constant(BOOLEAN, null))),
                                    emptySetResult))));
        }

        private Expression getBoundComparisons(ApplyNode.QuantifiedComparison quantifiedComparison, Symbol minValue, Symbol maxValue)
        {
            if (mapOperator(quantifiedComparison) == EQUAL && quantifiedComparison.quantifier() == ALL) {
                // A = ALL B <=> min B = max B && A = min B
                // A null A is unknown against every element, so it must not reach the min B = max B check, which could
                // make the result false. The empty set is handled before this comparison is used.
                return new Case(
                        ImmutableList.of(new WhenClause(new IsNull(quantifiedComparison.value().toSymbolReference()), new Constant(BOOLEAN, null))),
                        combineConjuncts(
                                comparison(metadata, getCharVarcharCoercion(session), EQUAL, minValue.toSymbolReference(), maxValue.toSymbolReference()),
                                comparison(metadata, getCharVarcharCoercion(session), EQUAL, quantifiedComparison.value().toSymbolReference(), maxValue.toSymbolReference())));
            }

            if (EnumSet.of(LESS_THAN, LESS_THAN_OR_EQUAL, GREATER_THAN, GREATER_THAN_OR_EQUAL).contains(mapOperator(quantifiedComparison))) {
                // A < ALL B <=> A < min B
                // A > ALL B <=> A > max B
                // A < ANY B <=> A < max B
                // A > ANY B <=> A > min B
                Symbol boundValue = shouldCompareValueWithLowerBound(quantifiedComparison) ? minValue : maxValue;
                return comparison(metadata, getCharVarcharCoercion(session), mapOperator(quantifiedComparison), quantifiedComparison.value().toSymbolReference(), boundValue.toSymbolReference());
            }
            throw new IllegalArgumentException("Unsupported quantified comparison: " + quantifiedComparison);
        }

        private static ComparisonOperator mapOperator(ApplyNode.QuantifiedComparison quantifiedComparison)
        {
            return switch (quantifiedComparison.operator()) {
                case EQUAL -> EQUAL;
                case NOT_EQUAL -> NOT_EQUAL;
                case LESS_THAN -> LESS_THAN;
                case LESS_THAN_OR_EQUAL -> LESS_THAN_OR_EQUAL;
                case GREATER_THAN -> GREATER_THAN;
                case GREATER_THAN_OR_EQUAL -> GREATER_THAN_OR_EQUAL;
            };
        }

        private static boolean shouldCompareValueWithLowerBound(ApplyNode.QuantifiedComparison quantifiedComparison)
        {
            return switch (quantifiedComparison.quantifier()) {
                case ALL -> switch (mapOperator(quantifiedComparison)) {
                    case LESS_THAN, LESS_THAN_OR_EQUAL -> true;
                    case GREATER_THAN, GREATER_THAN_OR_EQUAL -> false;
                    default -> throw new IllegalArgumentException("Unexpected value: " + mapOperator(quantifiedComparison));
                };
                case ANY, SOME -> switch (mapOperator(quantifiedComparison)) {
                    case LESS_THAN, LESS_THAN_OR_EQUAL -> false;
                    case GREATER_THAN, GREATER_THAN_OR_EQUAL -> true;
                    default -> throw new IllegalArgumentException("Unexpected value: " + mapOperator(quantifiedComparison));
                };
            };
        }

        private ProjectNode projectExpressions(PlanNode input, Assignments subqueryAssignments)
        {
            Assignments assignments = Assignments.builder()
                    .putIdentities(input.getOutputSymbols())
                    .putAll(subqueryAssignments)
                    .build();
            return new ProjectNode(
                    idAllocator.getNextId(),
                    input,
                    assignments);
        }

        private Aggregation countWithMask(Symbol mask)
        {
            return new Aggregation(
                    metadata.resolveBuiltinFunction(getCharVarcharCoercion(session), "count", ImmutableList.of()),
                    ImmutableList.of(),
                    false,
                    Optional.empty(),
                    Optional.empty(),
                    Optional.of(mask));
        }

        private Expression isPositive(Symbol count)
        {
            return comparison(metadata, getCharVarcharCoercion(session), GREATER_THAN, count.toSymbolReference(), new Constant(BIGINT, 0L));
        }
    }
}
