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
package io.trino.sql.planner.rewrite;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ImmutableSet;
import com.google.common.collect.Streams;
import io.trino.sql.ir.Expression;
import io.trino.sql.ir.Reference;
import io.trino.sql.planner.PlanNodeIdAllocator;
import io.trino.sql.planner.Symbol;
import io.trino.sql.planner.SymbolAllocator;
import io.trino.sql.planner.SymbolsExtractor;
import io.trino.sql.planner.plan.Assignments;
import io.trino.sql.planner.plan.PatternRecognitionNode;
import io.trino.sql.planner.plan.PatternRecognitionNode.Measure;
import io.trino.sql.planner.plan.PlanNode;
import io.trino.sql.planner.plan.ProjectNode;
import io.trino.sql.planner.plan.WindowNode;
import io.trino.sql.planner.rowpattern.AggregationValuePointer;
import io.trino.sql.planner.rowpattern.ClassifierValuePointer;
import io.trino.sql.planner.rowpattern.ExpressionAndValuePointers;
import io.trino.sql.planner.rowpattern.MatchNumberValuePointer;
import io.trino.sql.planner.rowpattern.ScalarValuePointer;
import io.trino.sql.planner.rowpattern.ValuePointer;
import io.trino.sql.planner.rowpattern.ir.IrLabel;

import java.util.Collection;
import java.util.Map;
import java.util.Map.Entry;
import java.util.Optional;
import java.util.Set;
import java.util.function.UnaryOperator;

import static com.google.common.collect.ImmutableMap.toImmutableMap;
import static com.google.common.collect.ImmutableSet.toImmutableSet;
import static io.trino.sql.planner.rewrite.PlanNodeRewrites.restrictOutputs;

public final class PatternRecognitionRewrites
{
    private PatternRecognitionRewrites() {}

    /**
     * Aggregate functions in pattern recognition context have special semantics.
     * It is allowed to use `CLASSIFIER()` and `MATCH_NUMBER()` functions
     * in aggregations arguments. Those calls are evaluated at runtime,
     * as they depend on the pattern matching state.
     * <p>
     * As a consequence, some aggregation arguments cannot be pre-projected
     * and replaced with single symbols. These are the "runtime-evaluated arguments".
     * <p>
     * This identifies and pre-projects all arguments which are not runtime-evaluated.
     * <p>
     * Example:
     * `array_agg(CLASSIFIER(A))` -> the argument `CLASSIFIER(A)` cannot be pre-projected
     * `avg(A.price + A.tax)` -> we can pre-project the expression `price + tax`, and
     * replace the argument with a single symbol. The label 'A', which prefixes column
     * references, has been already extracted from the expression in the LogicalIndexExtractor.
     */
    public static Optional<PlanNode> projectArguments(PatternRecognitionNode node, SymbolAllocator symbolAllocator, PlanNodeIdAllocator idAllocator)
    {
        Assignments.Builder assignmentsBuilder = Assignments.builder();
        Map<IrLabel, ExpressionAndValuePointers> variableDefinitions = rewriteVariableDefinitions(node.getVariableDefinitions(), assignmentsBuilder, symbolAllocator);
        Map<Symbol, Measure> measures = rewriteMeasureDefinitions(node.getMeasures(), assignmentsBuilder, symbolAllocator);
        if (assignmentsBuilder.build().isEmpty()) {
            return Optional.empty();
        }

        PlanNode rewritten = new PatternRecognitionNode(
                node.getId(),
                new ProjectNode(
                        idAllocator.getNextId(),
                        node.getSource(),
                        assignmentsBuilder
                                .putIdentities(node.getSource().getOutputSymbols())
                                .build()),
                node.getSpecification(),
                node.getPrePartitionedInputs(),
                node.getPreSortedOrderPrefix(),
                node.getWindowFunctions(),
                measures,
                node.getCommonBaseFrame(),
                node.getRowsPerMatch(),
                node.getSkipToLabels(),
                node.getSkipToPosition(),
                node.isInitial(),
                node.getPattern(),
                variableDefinitions);
        return Optional.of(restrictOutputs(idAllocator, rewritten, ImmutableSet.copyOf(node.getOutputSymbols())).orElse(rewritten));
    }

    private static Map<IrLabel, ExpressionAndValuePointers> rewriteVariableDefinitions(Map<IrLabel, ExpressionAndValuePointers> variableDefinitions, Assignments.Builder assignments, SymbolAllocator symbolAllocator)
    {
        return variableDefinitions.entrySet().stream()
                .collect(toImmutableMap(Map.Entry::getKey, entry -> rewrite(entry.getValue(), assignments, symbolAllocator)));
    }

    private static Map<Symbol, Measure> rewriteMeasureDefinitions(Map<Symbol, Measure> measureDefinitions, Assignments.Builder assignments, SymbolAllocator symbolAllocator)
    {
        return measureDefinitions.entrySet().stream()
                .collect(toImmutableMap(Map.Entry::getKey, entry -> new Measure(rewrite(entry.getValue().getExpressionAndValuePointers(), assignments, symbolAllocator), entry.getValue().getType())));
    }

    private static ExpressionAndValuePointers rewrite(ExpressionAndValuePointers expression, Assignments.Builder assignments, SymbolAllocator symbolAllocator)
    {
        ImmutableList.Builder<ExpressionAndValuePointers.Assignment> rewrittenAssignments = ImmutableList.builder();
        for (ExpressionAndValuePointers.Assignment assignment : expression.getAssignments()) {
            ValuePointer valuePointer = assignment.valuePointer();

            rewrittenAssignments.add(new ExpressionAndValuePointers.Assignment(
                    assignment.symbol(),
                    switch (valuePointer) {
                        case ClassifierValuePointer pointer -> pointer;
                        case MatchNumberValuePointer pointer -> pointer;
                        case ScalarValuePointer pointer -> pointer;
                        case AggregationValuePointer pointer -> {
                            Set<Symbol> runtimeEvaluatedSymbols = ImmutableSet.of(pointer.getClassifierSymbol(), pointer.getMatchNumberSymbol()).stream()
                                    .filter(Optional::isPresent)
                                    .map(Optional::get)
                                    .collect(toImmutableSet());

                            ImmutableList.Builder<Expression> rewrittenArguments = ImmutableList.builder();
                            for (int i = 0; i < pointer.getArguments().size(); i++) {
                                Expression argument = pointer.getArguments().get(i);
                                if (argument instanceof Reference || SymbolsExtractor.extractUnique(argument).stream()
                                        .anyMatch(runtimeEvaluatedSymbols::contains)) {
                                    rewrittenArguments.add(argument);
                                }
                                else {
                                    Symbol symbol = symbolAllocator.newSymbol(argument);
                                    assignments.put(symbol, argument);
                                    rewrittenArguments.add(symbol.toSymbolReference());
                                }
                            }

                            yield new AggregationValuePointer(
                                    pointer.getFunction(),
                                    pointer.getSetDescriptor(),
                                    rewrittenArguments.build(),
                                    pointer.getClassifierSymbol(),
                                    pointer.getMatchNumberSymbol());
                        }
                    }));
        }

        return new ExpressionAndValuePointers(expression.getExpression(), rewrittenAssignments.build());
    }

    /**
     * Computes the measures and window functions of two adjacent pattern recognitions together, when they look for the same matches.
     */
    public static Optional<PlanNode> mergeAdjacent(PatternRecognitionNode node, UnaryOperator<PlanNode> resolver, PlanNodeIdAllocator idAllocator)
    {
        PlanNode source = resolver.apply(node.getSource());
        if (source instanceof PatternRecognitionNode child) {
            if (!patternRecognitionSpecificationsMatch(node, child) || dependsOnSourceCreatedOutputs(node, child)) {
                return Optional.empty();
            }
            PlanNode merged = merge(node, child);
            return Optional.of(restrictOutputs(idAllocator, merged, ImmutableSet.copyOf(node.getOutputSymbols())).orElse(merged));
        }
        if (source instanceof ProjectNode project && resolver.apply(project.getSource()) instanceof PatternRecognitionNode child) {
            return mergeOverProject(node, project, child, idAllocator);
        }
        return Optional.empty();
    }

    private static Optional<PlanNode> mergeOverProject(PatternRecognitionNode node, ProjectNode project, PatternRecognitionNode child, PlanNodeIdAllocator idAllocator)
    {
        if (!patternRecognitionSpecificationsMatch(node, child)) {
            return Optional.empty();
        }

        if (dependsOnSourceCreatedOutputs(node, project, child)) {
            return Optional.empty();
        }

        PatternRecognitionNode merged = merge(node, child);

        Assignments prerequisites = extractPrerequisites(node, project);

        PlanNode result;

        if (prerequisites.isEmpty()) {
            // put projection on top of merged node
            result = new ProjectNode(
                    idAllocator.getNextId(),
                    merged,
                    Assignments.builder()
                            .putIdentities(merged.getOutputSymbols())
                            .putAll(project.getAssignments())
                            .build());
        }
        else {
            // put prerequisite assignments in the source of merged node,
            // and the remaining assignments on top of merged node
            Assignments remainingAssignments = project.getAssignments()
                    .filter(symbol -> !prerequisites.outputs().contains(symbol));

            merged = (PatternRecognitionNode) merged.replaceChildren(ImmutableList.of(new ProjectNode(
                    idAllocator.getNextId(),
                    merged.getSource(),
                    Assignments.builder()
                            .putIdentities(merged.getSource().getOutputSymbols())
                            .putAll(prerequisites)
                            .build())));

            result = new ProjectNode(
                    idAllocator.getNextId(),
                    merged,
                    Assignments.builder()
                            .putIdentities(merged.getOutputSymbols())
                            .putAll(remainingAssignments)
                            .build());
        }

        return Optional.of(restrictOutputs(idAllocator, result, ImmutableSet.copyOf(node.getOutputSymbols())).orElse(result));
    }

    private static boolean patternRecognitionSpecificationsMatch(PatternRecognitionNode parent, PatternRecognitionNode child)
    {
        return parent.getSpecification().equals(child.getSpecification()) &&
                parent.getCommonBaseFrame().equals(child.getCommonBaseFrame()) &&
                parent.getRowsPerMatch() == child.getRowsPerMatch() &&
                parent.getSkipToLabels().equals(child.getSkipToLabels()) &&
                parent.getSkipToPosition() == child.getSkipToPosition() &&
                parent.isInitial() == child.isInitial() &&
                parent.getPattern().equals(child.getPattern()) &&
                equivalent(parent.getVariableDefinitions(), child.getVariableDefinitions());
    }

    private static PatternRecognitionNode merge(PatternRecognitionNode parent, PatternRecognitionNode child)
    {
        ImmutableMap.Builder<Symbol, WindowNode.Function> windowFunctions = ImmutableMap.<Symbol, WindowNode.Function>builder()
                .putAll(parent.getWindowFunctions())
                .putAll(child.getWindowFunctions());

        ImmutableMap.Builder<Symbol, Measure> measures = ImmutableMap.<Symbol, Measure>builder()
                .putAll(parent.getMeasures())
                .putAll(child.getMeasures());

        return new PatternRecognitionNode(
                parent.getId(),
                child.getSource(),
                parent.getSpecification(),
                parent.getPrePartitionedInputs(),
                parent.getPreSortedOrderPrefix(),
                windowFunctions.buildOrThrow(),
                measures.buildOrThrow(),
                parent.getCommonBaseFrame(),
                parent.getRowsPerMatch(),
                parent.getSkipToLabels(),
                parent.getSkipToPosition(),
                parent.isInitial(),
                parent.getPattern(),
                parent.getVariableDefinitions());
    }

    private static boolean equivalent(Map<IrLabel, ExpressionAndValuePointers> parentVariableDefinitions, Map<IrLabel, ExpressionAndValuePointers> childVariableDefinitions)
    {
        if (!parentVariableDefinitions.keySet().equals(childVariableDefinitions.keySet())) {
            return false;
        }

        for (Entry<IrLabel, ExpressionAndValuePointers> parentDefinition : parentVariableDefinitions.entrySet()) {
            IrLabel label = parentDefinition.getKey();
            ExpressionAndValuePointers parentExpression = parentDefinition.getValue();
            ExpressionAndValuePointers childExpression = childVariableDefinitions.get(label);
            if (!parentExpression.equals(childExpression)) {
                return false;
            }
        }

        return true;
    }

    /**
     * Check if parent node uses output symbols created by the child node (that is, the output symbols
     * of child node's window functions and measures). Only searches for dependencies in the window
     * functions and measures of the parent node. Other properties of the parent node, such as
     * specification and frame, are supposed to be identical to corresponding properties of the child node,
     * as checked in the `patternRecognitionSpecificationsMatch` call. As such, they cannot use symbols
     * created by the child.
     */
    private static boolean dependsOnSourceCreatedOutputs(PatternRecognitionNode parent, PatternRecognitionNode child)
    {
        Set<Symbol> sourceCreatedOutputs = child.getCreatedSymbols();

        return Streams.concat(
                        parent.getWindowFunctions().values().stream()
                                .map(SymbolsExtractor::extractAll)
                                .flatMap(Collection::stream),
                        parent.getMeasures().values().stream()
                                .map(Measure::getExpressionAndValuePointers)
                                .map(ExpressionAndValuePointers::getInputSymbols)
                                .flatMap(Collection::stream))
                .anyMatch(sourceCreatedOutputs::contains);
    }

    /**
     * Check if parent node uses output symbols created by the child node (that is, the output symbols
     * of child node's window functions and measures), with an intervening projection between the parent
     * and child nodes. Only searches for dependencies in the window functions and measures of the parent
     * node. Other properties of the parent node, such as specification and frame, are supposed to be
     * identical to corresponding properties of the child node, as checked in the
     * `patternRecognitionSpecificationsMatch` call. As such, they cannot use symbols created by the child.
     */
    private static boolean dependsOnSourceCreatedOutputs(PatternRecognitionNode parent, ProjectNode project, PatternRecognitionNode child)
    {
        Set<Symbol> sourceCreatedOutputs = child.getCreatedSymbols();
        Assignments assignments = project.getAssignments();

        ImmutableSet.Builder<Symbol> parentInputs = ImmutableSet.builder();
        parent.getWindowFunctions().values().stream()
                .map(SymbolsExtractor::extractAll)
                .forEach(parentInputs::addAll);
        parent.getMeasures().values().stream()
                .map(Measure::getExpressionAndValuePointers)
                .map(ExpressionAndValuePointers::getInputSymbols)
                .forEach(parentInputs::addAll);

        return parentInputs.build().stream()
                .map(assignments::get)
                .map(SymbolsExtractor::extractAll)
                .flatMap(Collection::stream)
                .anyMatch(sourceCreatedOutputs::contains);
    }

    /**
     * Extract project assignments producing symbols used by the PatternRecognitionNode's
     * window functions and measures. Exclude identity assignments.
     */
    private static Assignments extractPrerequisites(PatternRecognitionNode node, ProjectNode project)
    {
        Assignments assignments = project.getAssignments();

        ImmutableSet.Builder<Symbol> inputsBuilder = ImmutableSet.builder();
        node.getWindowFunctions().values().stream()
                .map(SymbolsExtractor::extractAll)
                .forEach(inputsBuilder::addAll);
        node.getMeasures().values().stream()
                .map(Measure::getExpressionAndValuePointers)
                .map(ExpressionAndValuePointers::getInputSymbols)
                .forEach(inputsBuilder::addAll);
        Set<Symbol> inputs = inputsBuilder.build();

        return assignments
                .filter(symbol -> !assignments.isIdentity(symbol))
                .filter(inputs::contains);
    }
}
