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
package io.trino.sql.planner.v2.normalization;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import io.trino.sql.ir.Expression;
import io.trino.sql.ir.Reference;
import io.trino.sql.ir.Row;
import io.trino.sql.planner.Symbol;
import io.trino.sql.planner.SymbolsExtractor;
import io.trino.sql.planner.plan.AggregationNode;
import io.trino.sql.planner.plan.AggregationNode.Aggregation;
import io.trino.sql.planner.plan.Assignments;
import io.trino.sql.planner.plan.FilterNode;
import io.trino.sql.planner.plan.JoinNode;
import io.trino.sql.planner.plan.PatternRecognitionNode;
import io.trino.sql.planner.plan.PatternRecognitionNode.Measure;
import io.trino.sql.planner.plan.PlanNode;
import io.trino.sql.planner.plan.ProjectNode;
import io.trino.sql.planner.plan.ValuesNode;
import io.trino.sql.planner.rowpattern.AggregationValuePointer;
import io.trino.sql.planner.rowpattern.ExpressionAndValuePointers;
import io.trino.sql.planner.rowpattern.IrPatternAlternationOptimizer;
import io.trino.sql.planner.rowpattern.IrRowPatternFlattener;
import io.trino.sql.planner.rowpattern.ir.IrLabel;
import io.trino.sql.planner.rowpattern.ir.IrRowPattern;

import java.util.List;
import java.util.Map.Entry;
import java.util.Optional;
import java.util.Set;

import static com.google.common.collect.ImmutableList.toImmutableList;
import static io.trino.sql.ir.Booleans.TRUE;

/**
 * Simplifies the expressions of a plan node.
 */
final class NodeExpressions
{
    private NodeExpressions() {}

    /**
     * Returns the same node if its expressions are already simple.
     */
    static PlanNode simplify(PlanNode node, ExpressionPipeline expressions)
    {
        return switch (node) {
            case ProjectNode project -> simplify(project, expressions);
            case FilterNode filter -> {
                Expression predicate = expressions.simplifyPredicate(filter.getPredicate());
                yield predicate == filter.getPredicate() ? filter : new FilterNode(filter.getId(), filter.getSource(), predicate);
            }
            case JoinNode join -> simplify(join, expressions);
            case ValuesNode values -> simplify(values, expressions);
            case AggregationNode aggregation -> desugarLambdas(aggregation, expressions);
            case PatternRecognitionNode patternRecognition -> simplify(patternRecognition, expressions);
            default -> node;
        };
    }

    private static PlanNode simplify(ProjectNode project, ExpressionPipeline expressions)
    {
        boolean changed = false;
        Assignments.Builder assignments = Assignments.builder();
        for (Entry<Symbol, Expression> assignment : project.getAssignments().entrySet()) {
            Expression simplified = expressions.simplify(assignment.getValue());
            changed |= simplified != assignment.getValue();
            assignments.put(assignment.getKey(), simplified);
        }
        return changed ? new ProjectNode(project.getId(), project.getSource(), assignments.build()) : project;
    }

    private static PlanNode simplify(JoinNode join, ExpressionPipeline expressions)
    {
        if (join.getFilter().isEmpty()) {
            return join;
        }
        Expression filter = join.getFilter().get();
        Expression simplified = expressions.simplifyPredicate(filter);
        if (simplified == filter && !simplified.equals(TRUE)) {
            return join;
        }
        return new JoinNode(
                join.getId(),
                join.getType(),
                join.getLeft(),
                join.getRight(),
                join.getCriteria(),
                join.getLeftOutputSymbols(),
                join.getRightOutputSymbols(),
                join.isMaySkipOutputDuplicates(),
                Optional.of(simplified).filter(expression -> !expression.equals(TRUE)),
                join.getDistributionType(),
                join.isSpillable(),
                join.getDynamicFilters(),
                join.getReorderJoinStatsAndCost());
    }

    private static PlanNode simplify(ValuesNode values, ExpressionPipeline expressions)
    {
        if (values.getRows().isEmpty()) {
            return values;
        }
        boolean changed = false;
        ImmutableList.Builder<Expression> rows = ImmutableList.builder();
        for (Expression original : values.getRows().get()) {
            Expression simplified = original;
            if (original instanceof Row row) {
                // preserve the structure of row
                List<Expression> items = row.items().stream()
                        .map(expressions::simplify)
                        .collect(toImmutableList());
                if (!sameObjects(items, row.items())) {
                    simplified = new Row(items, row.type());
                }
            }
            else {
                simplified = expressions.simplify(original);
            }
            changed |= simplified != original;
            rows.add(simplified);
        }
        return changed ? new ValuesNode(values.getId(), values.getOutputSymbols(), rows.build()) : values;
    }

    // The arguments of an aggregation are symbols or lambda expressions
    private static PlanNode desugarLambdas(AggregationNode node, ExpressionPipeline expressions)
    {
        boolean changed = false;
        ImmutableMap.Builder<Symbol, Aggregation> aggregations = ImmutableMap.builder();
        for (Entry<Symbol, Aggregation> entry : node.getAggregations().entrySet()) {
            Aggregation aggregation = entry.getValue();
            if (!aggregation.getArguments().stream().allMatch(Reference.class::isInstance)) {
                List<Expression> arguments = aggregation.getArguments().stream()
                        .map(expressions::desugarLambdas)
                        .collect(toImmutableList());
                if (!arguments.equals(aggregation.getArguments())) {
                    changed = true;
                    aggregation = new Aggregation(
                            aggregation.getResolvedFunction(),
                            arguments,
                            aggregation.isDistinct(),
                            aggregation.getFilter(),
                            aggregation.getOrderingScheme(),
                            aggregation.getMask());
                }
            }
            aggregations.put(entry.getKey(), aggregation);
        }
        if (!changed) {
            return node;
        }
        return AggregationNode.builderFrom(node)
                .setAggregations(aggregations.buildOrThrow())
                .build();
    }

    private static PlanNode simplify(PatternRecognitionNode node, ExpressionPipeline expressions)
    {
        boolean changed = false;

        ImmutableMap.Builder<Symbol, Measure> measures = ImmutableMap.builder();
        for (Entry<Symbol, Measure> entry : node.getMeasures().entrySet()) {
            ExpressionAndValuePointers pointers = entry.getValue().getExpressionAndValuePointers();
            ExpressionAndValuePointers newPointers = simplify(pointers, expressions);
            changed |= newPointers != pointers;
            measures.put(entry.getKey(), newPointers == pointers ? entry.getValue() : new Measure(newPointers, entry.getValue().getType()));
        }

        ImmutableMap.Builder<IrLabel, ExpressionAndValuePointers> definitions = ImmutableMap.builder();
        for (Entry<IrLabel, ExpressionAndValuePointers> entry : node.getVariableDefinitions().entrySet()) {
            ExpressionAndValuePointers newPointers = simplify(entry.getValue(), expressions);
            changed |= newPointers != entry.getValue();
            definitions.put(entry.getKey(), newPointers);
        }

        IrRowPattern pattern = IrPatternAlternationOptimizer.optimize(IrRowPatternFlattener.optimize(node.getPattern()));
        changed |= !pattern.equals(node.getPattern());

        if (!changed) {
            return node;
        }
        return new PatternRecognitionNode(
                node.getId(),
                node.getSource(),
                node.getSpecification(),
                node.getPrePartitionedInputs(),
                node.getPreSortedOrderPrefix(),
                node.getWindowFunctions(),
                measures.buildOrThrow(),
                node.getCommonBaseFrame(),
                node.getRowsPerMatch(),
                node.getSkipToLabels(),
                node.getSkipToPosition(),
                node.isInitial(),
                pattern,
                definitions.buildOrThrow());
    }

    private static ExpressionAndValuePointers simplify(ExpressionAndValuePointers pointers, ExpressionPipeline expressions)
    {
        Expression expression = expressions.simplify(pointers.getExpression());
        boolean changed = expression != pointers.getExpression();

        Set<Symbol> usedSymbols = SymbolsExtractor.extractUnique(expression);
        ImmutableList.Builder<ExpressionAndValuePointers.Assignment> assignments = ImmutableList.builder();
        for (ExpressionAndValuePointers.Assignment assignment : pointers.getAssignments()) {
            if (!usedSymbols.contains(assignment.symbol())) {
                continue;
            }
            if (assignment.valuePointer() instanceof AggregationValuePointer pointer) {
                List<Expression> arguments = pointer.getArguments().stream()
                        .map(expressions::simplify)
                        .collect(toImmutableList());
                if (!sameObjects(arguments, pointer.getArguments())) {
                    changed = true;
                    assignment = new ExpressionAndValuePointers.Assignment(assignment.symbol(), new AggregationValuePointer(
                            pointer.getFunction(),
                            pointer.getSetDescriptor(),
                            arguments,
                            pointer.getClassifierSymbol(),
                            pointer.getMatchNumberSymbol()));
                }
            }
            assignments.add(assignment);
        }
        return changed ? new ExpressionAndValuePointers(expression, assignments.build()) : pointers;
    }

    private static boolean sameObjects(List<Expression> left, List<Expression> right)
    {
        for (int i = 0; i < left.size(); i++) {
            if (left.get(i) != right.get(i)) {
                return false;
            }
        }
        return true;
    }
}
