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
package io.trino.sql.planner.v2.analysis;

import com.google.common.collect.ImmutableSet;
import io.trino.sql.ir.Expression;
import io.trino.sql.ir.IrExpressions.Comparison;
import io.trino.sql.ir.IsNull;
import io.trino.sql.ir.Reference;
import io.trino.sql.planner.Symbol;
import io.trino.sql.planner.SymbolsExtractor;
import io.trino.sql.planner.plan.AggregationNode;
import io.trino.sql.planner.plan.ApplyNode;
import io.trino.sql.planner.plan.AssignUniqueId;
import io.trino.sql.planner.plan.CorrelatedJoinNode;
import io.trino.sql.planner.plan.DataOrganizationSpecification;
import io.trino.sql.planner.plan.DistinctLimitNode;
import io.trino.sql.planner.plan.EnforceSingleRowNode;
import io.trino.sql.planner.plan.FilterNode;
import io.trino.sql.planner.plan.GroupIdNode;
import io.trino.sql.planner.plan.JoinNode;
import io.trino.sql.planner.plan.LimitNode;
import io.trino.sql.planner.plan.MarkDistinctNode;
import io.trino.sql.planner.plan.OffsetNode;
import io.trino.sql.planner.plan.PatternRecognitionNode;
import io.trino.sql.planner.plan.PlanNode;
import io.trino.sql.planner.plan.ProjectNode;
import io.trino.sql.planner.plan.RowNumberNode;
import io.trino.sql.planner.plan.SampleNode;
import io.trino.sql.planner.plan.SemiJoinNode;
import io.trino.sql.planner.plan.SetOperationNode;
import io.trino.sql.planner.plan.SortNode;
import io.trino.sql.planner.plan.TableFunctionNode;
import io.trino.sql.planner.plan.TableFunctionNode.PassThroughSpecification;
import io.trino.sql.planner.plan.TableFunctionProcessorNode;
import io.trino.sql.planner.plan.TableScanNode;
import io.trino.sql.planner.plan.TopNNode;
import io.trino.sql.planner.plan.TopNRankingNode;
import io.trino.sql.planner.plan.UnnestNode;
import io.trino.sql.planner.plan.ValuesNode;
import io.trino.sql.planner.plan.WindowNode;

import java.util.Collection;
import java.util.Set;
import java.util.stream.Stream;

import static com.google.common.collect.ImmutableSet.toImmutableSet;
import static com.google.common.collect.Sets.intersection;
import static io.trino.sql.ir.IrExpressions.matchComparison;

/**
 * Finds the columns of the outer query that a subquery reads. The correlation of an {@link ApplyNode} or a
 * {@link CorrelatedJoinNode} is no substitute, because it can contain columns that the subquery does not read, and
 * lacks those of the queries further out.
 */
public final class Correlations
{
    private Correlations() {}

    /**
     * Returns the columns that any node of the plan reads, of those given.
     */
    public static Set<Symbol> findCorrelation(PlanNode plan, Collection<Symbol> columns)
    {
        Set<Symbol> read = readSymbols(plan);
        return columns.stream()
                .filter(read::contains)
                .collect(toImmutableSet());
    }

    /**
     * Returns the columns that the node reads itself, of those given.
     */
    public static Set<Symbol> findCorrelationAtRoot(PlanNode node, Set<Symbol> columns)
    {
        ImmutableSet.Builder<Symbol> symbols = ImmutableSet.builder();
        addReadSymbols(node, symbols);
        return ImmutableSet.copyOf(intersection(symbols.build(), columns));
    }

    public static boolean isCorrelatedAtRoot(PlanNode node, Set<Symbol> columns)
    {
        return !findCorrelationAtRoot(node, columns).isEmpty();
    }

    public static boolean isCorrelated(Expression expression, Set<Symbol> columns)
    {
        return SymbolsExtractor.extractAll(expression).stream().anyMatch(columns::contains);
    }

    /**
     * Returns whether a plan only compares a column with other values or null, so that it cannot tell equal values of it apart.
     */
    public static boolean isOnlyCompared(PlanNode plan, Symbol column)
    {
        boolean onlyCompared = switch (plan) {
            case FilterNode filter -> isOnlyCompared(filter.getPredicate(), column);
            case ProjectNode project -> project.getAssignments().expressions().stream().allMatch(expression -> isOnlyCompared(expression, column));
            default -> !isCorrelatedAtRoot(plan, ImmutableSet.of(column));
        };
        return onlyCompared && plan.getSources().stream().allMatch(source -> isOnlyCompared(source, column));
    }

    private static boolean isOnlyCompared(Expression expression, Symbol column)
    {
        Reference reference = column.toSymbolReference();
        if (expression.equals(new IsNull(reference))) {
            return true;
        }
        Comparison comparison = matchComparison(expression);
        if (comparison != null) {
            return Stream.of(comparison.left(), comparison.right())
                    .allMatch(operand -> operand.equals(reference) || isOnlyCompared(operand, column));
        }
        return !expression.equals(reference) && expression.children().stream().allMatch(child -> isOnlyCompared(child, column));
    }

    private static Set<Symbol> readSymbols(PlanNode plan)
    {
        ImmutableSet.Builder<Symbol> symbols = ImmutableSet.builder();
        addAllReadSymbols(plan, symbols);
        return symbols.build();
    }

    private static void addAllReadSymbols(PlanNode plan, ImmutableSet.Builder<Symbol> symbols)
    {
        addReadSymbols(plan, symbols);
        plan.getSources().forEach(source -> addAllReadSymbols(source, symbols));
    }

    /**
     * Adds the columns that a node reads. The source of a node does not have to return those of the outer query, not
     * even if they are used in an ordering, because rules remove projections that only pass them on.
     */
    private static void addReadSymbols(PlanNode node, ImmutableSet.Builder<Symbol> symbols)
    {
        symbols.addAll(SymbolsExtractor.extractUniqueNonRecursive(node));
        switch (node) {
            case AggregationNode aggregation -> {
                symbols.addAll(aggregation.getGroupingKeys());
                aggregation.getAggregations().values().forEach(function -> symbols.addAll(SymbolsExtractor.extractAll(function)));
            }
            case WindowNode window -> {
                addReadSymbols(window.getSpecification(), symbols);
                window.getWindowFunctions().values().forEach(function -> symbols.addAll(SymbolsExtractor.extractAll(function)));
            }
            case UnnestNode unnest -> {
                symbols.addAll(unnest.getReplicateSymbols());
                unnest.getMappings().forEach(mapping -> symbols.add(mapping.getInput()));
            }
            case GroupIdNode groupId -> {
                symbols.addAll(groupId.getGroupingColumns().values());
                symbols.addAll(groupId.getAggregationArguments());
            }
            case SetOperationNode setOperation -> symbols.addAll(setOperation.getSymbolMapping().values());
            case PatternRecognitionNode patternRecognition -> {
                addReadSymbols(patternRecognition.getSpecification(), symbols);
                patternRecognition.getCommonBaseFrame().flatMap(WindowNode.Frame::getEndValue).ifPresent(symbols::add);
                patternRecognition.getWindowFunctions().values().forEach(function -> symbols.addAll(SymbolsExtractor.extractAll(function)));
                patternRecognition.getMeasures().values().forEach(measure -> symbols.addAll(measure.getExpressionAndValuePointers().getInputSymbols()));
                patternRecognition.getVariableDefinitions().values().forEach(definition -> symbols.addAll(definition.getInputSymbols()));
            }
            case TableFunctionNode function -> function.getTableArgumentProperties().forEach(argument -> {
                addReadSymbols(argument.passThroughSpecification(), symbols);
                symbols.addAll(argument.requiredColumns());
                argument.specification().ifPresent(specification -> addReadSymbols(specification, symbols));
            });
            case TableFunctionProcessorNode function -> {
                function.getPassThroughSpecifications().forEach(specification -> addReadSymbols(specification, symbols));
                function.getRequiredSymbols().forEach(symbols::addAll);
                function.getSpecification().ifPresent(specification -> addReadSymbols(specification, symbols));
            }
            case ApplyNode apply -> apply.getSubqueryAssignments().values().forEach(expression -> symbols.addAll(expression.inputs()));
            case CorrelatedJoinNode join -> symbols.addAll(SymbolsExtractor.extractAll(join.getFilter()));
            case LimitNode limit -> limit.getTiesResolvingScheme().ifPresent(ordering -> symbols.addAll(ordering.orderBy()));
            case TopNNode topN -> symbols.addAll(topN.getOrderingScheme().orderBy());
            case SortNode sort -> symbols.addAll(sort.getOrderingScheme().orderBy());
            case TopNRankingNode ranking -> addReadSymbols(ranking.getSpecification(), symbols);
            case RowNumberNode rowNumber -> symbols.addAll(rowNumber.getPartitionBy());
            case MarkDistinctNode markDistinct -> symbols.addAll(markDistinct.getDistinctSymbols());
            case DistinctLimitNode limit -> symbols.addAll(limit.getDistinctSymbols());
            case JoinNode join -> join.getCriteria().forEach(clause -> {
                symbols.add(clause.getLeft());
                symbols.add(clause.getRight());
            });
            case SemiJoinNode join -> {
                symbols.add(join.getSourceJoinSymbol());
                symbols.add(join.getFilteringSourceJoinSymbol());
            }
            // The expressions of these are all that they read
            case FilterNode _, ProjectNode _, ValuesNode _ -> {}
            // These read nothing, and return the columns of their sources
            case AssignUniqueId _, EnforceSingleRowNode _, OffsetNode _, SampleNode _, TableScanNode _ -> {}
            // A correlation that is missed here would give wrong results
            default -> throw new IllegalArgumentException("Unexpected node in a subquery: " + node.getClass().getSimpleName());
        }
    }

    private static void addReadSymbols(DataOrganizationSpecification specification, ImmutableSet.Builder<Symbol> symbols)
    {
        symbols.addAll(specification.partitionBy());
        specification.orderingScheme().ifPresent(ordering -> symbols.addAll(ordering.orderBy()));
    }

    private static void addReadSymbols(PassThroughSpecification specification, ImmutableSet.Builder<Symbol> symbols)
    {
        specification.columns().forEach(column -> symbols.add(column.symbol()));
    }
}
