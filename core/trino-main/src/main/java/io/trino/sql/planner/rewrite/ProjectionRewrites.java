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
import com.google.common.collect.ImmutableListMultimap;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.Sets;
import io.trino.spi.block.SqlRow;
import io.trino.spi.type.RowType;
import io.trino.sql.ir.Constant;
import io.trino.sql.ir.Expression;
import io.trino.sql.ir.FieldReference;
import io.trino.sql.ir.Reference;
import io.trino.sql.ir.Row;
import io.trino.sql.planner.PlanNodeIdAllocator;
import io.trino.sql.planner.Symbol;
import io.trino.sql.planner.SymbolAllocator;
import io.trino.sql.planner.SymbolsExtractor;
import io.trino.sql.planner.plan.Assignments;
import io.trino.sql.planner.plan.PlanNode;
import io.trino.sql.planner.plan.ProjectNode;
import io.trino.sql.planner.plan.UnionNode;
import io.trino.sql.planner.plan.ValuesNode;

import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Map.Entry;
import java.util.Optional;
import java.util.Set;
import java.util.function.Function;
import java.util.stream.Collectors;

import static com.google.common.collect.ImmutableList.toImmutableList;
import static com.google.common.collect.ImmutableSet.toImmutableSet;
import static io.trino.sql.planner.DeterminismEvaluator.isDeterministic;
import static io.trino.sql.planner.ExpressionNodeInliner.replaceExpression;
import static io.trino.sql.planner.ExpressionSymbolInliner.inlineSymbols;
import static io.trino.sql.planner.rewrite.PlanNodeRewrites.fieldConstants;
import static java.util.Collections.nCopies;
import static java.util.stream.Collectors.toSet;

/**
 * Merges projections with each other and with the values below them, and moves them below unions.
 */
public final class ProjectionRewrites
{
    private ProjectionRewrites() {}

    /**
     * Inlines expressions from a child project node into a parent project node
     * as long as they are simple constants, or they are referenced only once (to
     * avoid introducing duplicate computation) and the references don't appear
     * within a TRY block (to avoid changing semantics).
     */
    public static Optional<ProjectNode> inlineProjections(ProjectNode parent, ProjectNode child)
    {
        // squash identity projections
        if (parent.isIdentity() && child.isIdentity()) {
            return Optional.of((ProjectNode) parent.replaceChildren(ImmutableList.of(child.getSource())));
        }

        Set<Symbol> targets = extractInliningTargets(parent, child);
        if (targets.isEmpty()) {
            return Optional.empty();
        }

        // inline the expressions
        Assignments assignments = child.getAssignments().filter(targets::contains);
        Assignments.Builder parentAssignments = Assignments.builder();
        for (Entry<Symbol, Expression> assignment : parent.getAssignments().entrySet()) {
            parentAssignments.put(assignment.getKey(), inlineReferences(assignment.getValue(), assignments));
        }

        // Synthesize identity assignments for the inputs of expressions that were inlined
        // to place in the child projection.
        Set<Symbol> inputs = child.getAssignments()
                .entrySet().stream()
                .filter(entry -> targets.contains(entry.getKey()))
                .map(Entry::getValue)
                .flatMap(entry -> SymbolsExtractor.extractAll(entry).stream())
                .collect(toSet());

        Assignments.Builder newChildAssignmentsBuilder = Assignments.builder();
        for (Entry<Symbol, Expression> assignment : child.getAssignments().entrySet()) {
            if (!targets.contains(assignment.getKey())) {
                newChildAssignmentsBuilder.put(assignment);
                // If this is not an identity assignment, remove the symbol from inputs, as we don't want to reset the expression
                if (!isSymbolReference(assignment.getKey(), assignment.getValue())) {
                    inputs.remove(assignment.getKey());
                }
            }
        }
        for (Symbol input : inputs) {
            newChildAssignmentsBuilder.putIdentity(input);
        }

        Assignments newChildAssignments = newChildAssignmentsBuilder.build();
        PlanNode newChild;
        if (newChildAssignments.isIdentity()) {
            newChild = child.getSource();
        }
        else {
            newChild = new ProjectNode(
                    child.getId(),
                    child.getSource(),
                    newChildAssignments);
        }

        return Optional.of(
                new ProjectNode(
                        parent.getId(),
                        newChild,
                        parentAssignments.build()));
    }

    private static Expression inlineReferences(Expression expression, Assignments assignments)
    {
        Function<Symbol, Expression> mapping = symbol -> {
            Expression result = assignments.get(symbol);
            if (result != null) {
                return result;
            }

            return symbol.toSymbolReference();
        };

        return inlineSymbols(mapping, expression);
    }

    private static Set<Symbol> extractInliningTargets(ProjectNode parent, ProjectNode child)
    {
        // candidates for inlining are
        //   1. references to simple constants or symbol references
        //   2. references to complex expressions that
        //      a. are not inputs to try() expressions
        //      b. appear only once across all expressions
        //      c. are not identity projections
        // which come from the child, as opposed to an enclosing scope.

        Set<Symbol> childOutputSet = child.getAssignments().outputs();

        Map<Symbol, Long> dependencies = parent.getAssignments()
                .expressions().stream()
                .flatMap(expression -> SymbolsExtractor.extractAll(expression).stream())
                .filter(childOutputSet::contains)
                .collect(Collectors.groupingBy(Function.identity(), Collectors.counting()));

        // find references to simple constants or symbol references
        Set<Symbol> basicReferences = dependencies.keySet().stream()
                .filter(input -> child.getAssignments().get(input) instanceof Constant || child.getAssignments().get(input) instanceof Reference)
                .filter(input -> !child.getAssignments().isIdentity(input)) // skip identities, inlining them changes nothing and could be repeated forever
                .collect(toSet());

        Set<Symbol> singletons = dependencies.entrySet().stream()
                .filter(entry -> entry.getValue() == 1) // reference appears just once across all expressions in parent project node
                .filter(entry -> !child.getAssignments().isIdentity(entry.getKey())) // skip identities, inlining them changes nothing and could be repeated forever
                .filter(entry -> {
                    // skip dereferences, otherwise, inlining can cause conflicts with dereference pushdown
                    Expression assignment = child.getAssignments().get(entry.getKey());

                    if (assignment instanceof FieldReference fieldReference) {
                        return !(fieldReference.base().type() instanceof RowType);
                    }

                    return true;
                })
                .map(Entry::getKey)
                .collect(toSet());

        return Sets.union(singletons, basicReferences);
    }

    private static boolean isSymbolReference(Symbol symbol, Expression expression)
    {
        return expression instanceof Reference reference && reference.name().equals(symbol.name());
    }

    /**
     * Transforms:
     * <pre>{@code
     * - Project
     *      a <- a
     *      d <- b
     *      e <- f(b)
     *      f <- 1
     *      - Values(a, b, c)
     *          expr_a_1, expr_b_1, expr_c_1
     *          expr_a_2, expr_b_2, expr_c_2
     * }</pre>
     * into:
     * <pre>{@code
     * - Values (a, d, e, f)
     *      expr_a_1, expr_b_1, f(expr_b_1), 1
     *      expr_a_2, expr_b_2, f(expr_b_2), 1
     * }</pre>
     * Note: this does not apply if ValuesNode contains a non-deterministic
     * expression and it is referenced more than once in ProjectNode's assignments.
     * This is to prevent incorrect results in the following case:
     * <pre>{@code
     * - project
     *      row <- ROW(rand, rand)
     *      - Values(rand)
     *          rand()
     * }</pre>
     * The expected result of the projection is a row with both fields equal.
     * However, if the non-deterministic expression {@code rand()} was inlined, we would
     * get two independent random values.
     *
     * @param valuesNode the source of the projection
     */
    public static Optional<PlanNode> mergeWithValues(ProjectNode node, ValuesNode valuesNode)
    {
        if (!isSupportedValues(valuesNode)) {
            return Optional.empty();
        }

        // handle projection which prunes all symbols
        if (node.getOutputSymbols().isEmpty()) {
            return Optional.of(new ValuesNode(valuesNode.getId(), valuesNode.getRowCount()));
        }

        // fix iteration order over ProjectNode's assignments
        List<Entry<Symbol, Expression>> assignments = ImmutableList.copyOf(node.getAssignments().entrySet());
        List<Symbol> outputs = assignments.stream()
                .map(Entry::getKey)
                .collect(toImmutableList());
        List<Expression> expressions = assignments.stream()
                .map(Entry::getValue)
                .collect(toImmutableList());

        // handle values with no output symbols
        if (valuesNode.getOutputSymbols().isEmpty()) {
            return Optional.of(new ValuesNode(
                    valuesNode.getId(),
                    outputs,
                    nCopies(valuesNode.getRowCount(), new Row(ImmutableList.copyOf(expressions)))));
        }

        // do not proceed if ValuesNode contains a non-deterministic expression and it is referenced more than once by the projection
        Set<Symbol> nonDeterministicValuesOutputs = new HashSet<>();
        for (Expression rowExpression : valuesNode.getRows().get()) {
            if (!(rowExpression instanceof Constant)) {
                Row row = (Row) rowExpression;
                for (int i = 0; i < valuesNode.getOutputSymbols().size(); i++) {
                    if (!isDeterministic(row.items().get(i))) {
                        nonDeterministicValuesOutputs.add(valuesNode.getOutputSymbols().get(i));
                    }
                }
            }
        }
        Set<Symbol> multipleReferencedSymbols = expressions.stream()
                .flatMap(expression -> SymbolsExtractor.extractAll(expression).stream())
                .collect(Collectors.groupingBy(Function.identity(), Collectors.counting()))
                .entrySet().stream()
                .filter(entry -> entry.getValue() > 1)
                .map(Entry::getKey)
                .collect(toImmutableSet());
        if (!Sets.intersection(nonDeterministicValuesOutputs, multipleReferencedSymbols).isEmpty()) {
            return Optional.empty();
        }

        // inline values expressions into projection's assignments
        ImmutableList.Builder<Expression> projectedRows = ImmutableList.builder();
        for (Expression rowExpression : valuesNode.getRows().get()) {
            Map<Reference, Expression> mapping = switch (rowExpression) {
                case Row row -> buildMappings(valuesNode.getOutputSymbols(), row);
                case Constant constant -> buildMappings(valuesNode.getOutputSymbols(), constant);
                default -> throw new IllegalStateException("Unexpected expression type in ValuesNode: " + rowExpression.getClass().getName());
            };

            Row projectedRow = new Row(expressions.stream()
                    .map(expression -> replaceExpression(expression, mapping))
                    .collect(toImmutableList()));
            projectedRows.add(projectedRow);
        }
        return Optional.of(new ValuesNode(valuesNode.getId(), outputs, projectedRows.build()));
    }

    public static boolean isSupportedValues(ValuesNode valuesNode)
    {
        return valuesNode.getRows().isEmpty() ||
                valuesNode.getRows().get().stream().allMatch(row -> row instanceof Row || row instanceof Constant);
    }

    private static Map<Reference, Expression> buildMappings(List<Symbol> symbols, Row row)
    {
        ImmutableMap.Builder<Reference, Expression> mappingBuilder = ImmutableMap.builder();
        for (int i = 0; i < row.items().size(); i++) {
            mappingBuilder.put(symbols.get(i).toSymbolReference(), row.items().get(i));
        }
        return mappingBuilder.buildOrThrow();
    }

    private static Map<Reference, Expression> buildMappings(List<Symbol> symbols, Constant row)
    {
        List<Constant> fields = fieldConstants((RowType) row.type(), (SqlRow) row.value());
        ImmutableMap.Builder<Reference, Expression> mappingBuilder = ImmutableMap.builder();
        for (int field = 0; field < fields.size(); field++) {
            mappingBuilder.put(symbols.get(field).toSymbolReference(), fields.get(field));
        }
        return mappingBuilder.buildOrThrow();
    }

    /**
     * Computes a projection below the union that it reads, separately for every source of the union.
     *
     * @param source the source of the projection
     * @param allowOuterColumns whether the projection can use columns that the union does not return. The projection of
     *         a correlated subquery can also use columns of the outer query. If this is false, such a projection fails.
     */
    public static Optional<PlanNode> pushThroughUnion(ProjectNode parent, UnionNode source, boolean allowOuterColumns, SymbolAllocator symbolAllocator, PlanNodeIdAllocator idAllocator)
    {
        if (!nonTrivialProjection(parent)) {
            return Optional.empty();
        }

        // OutputLayout of the resultant Union, will be same as the layout of the Project
        List<Symbol> outputLayout = parent.getOutputSymbols();

        // Mapping from the output symbol to ordered list of symbols from each of the sources
        ImmutableListMultimap.Builder<Symbol, Symbol> mappings = ImmutableListMultimap.builder();

        // sources for the resultant UnionNode
        ImmutableList.Builder<PlanNode> outputSources = ImmutableList.builder();

        for (int i = 0; i < source.getSources().size(); i++) {
            Map<Symbol, Reference> outputToInput = source.sourceSymbolMap(i);   // Map: output of union -> input of this source to the union
            Assignments.Builder assignments = Assignments.builder(); // assignments for the new ProjectNode

            // mapping from current ProjectNode to new ProjectNode, used to identify the output layout
            Map<Symbol, Symbol> projectSymbolMapping = new HashMap<>();

            // Translate the assignments in the ProjectNode using symbols of the source of the UnionNode
            for (Entry<Symbol, Expression> entry : parent.getAssignments().entrySet()) {
                Expression translatedExpression;
                if (allowOuterColumns) {
                    translatedExpression = inlineSymbols(symbol -> outputToInput.getOrDefault(symbol, symbol.toSymbolReference()), entry.getValue());
                }
                else {
                    translatedExpression = inlineSymbols(outputToInput, entry.getValue());
                }
                Symbol input = symbolAllocator.newSymbol(translatedExpression);
                assignments.put(input, translatedExpression);
                projectSymbolMapping.put(entry.getKey(), input);
            }
            outputSources.add(new ProjectNode(idAllocator.getNextId(), source.getSources().get(i), assignments.build()));
            outputLayout.forEach(symbol -> mappings.put(symbol, projectSymbolMapping.get(symbol)));
        }

        return Optional.of(new UnionNode(parent.getId(), outputSources.build(), mappings.build(), ImmutableList.copyOf(mappings.build().keySet())));
    }

    public static boolean nonTrivialProjection(ProjectNode project)
    {
        return !project.getAssignments()
                .expressions().stream()
                .allMatch(Reference.class::isInstance);
    }
}
