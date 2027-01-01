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

import com.google.common.collect.ImmutableSet;
import com.google.common.collect.Maps;
import io.trino.sql.planner.NodeAndMappings;
import io.trino.sql.planner.PlanNodeIdAllocator;
import io.trino.sql.planner.Symbol;
import io.trino.sql.planner.plan.AggregationNode;
import io.trino.sql.planner.plan.Assignments;
import io.trino.sql.planner.plan.FilterNode;
import io.trino.sql.planner.plan.GroupIdNode;
import io.trino.sql.planner.plan.JoinNode;
import io.trino.sql.planner.plan.LimitNode;
import io.trino.sql.planner.plan.MergeProcessorNode;
import io.trino.sql.planner.plan.OutputNode;
import io.trino.sql.planner.plan.PlanNode;
import io.trino.sql.planner.plan.ProjectNode;
import io.trino.sql.planner.plan.SortNode;
import io.trino.sql.planner.plan.TableScanNode;
import io.trino.sql.planner.plan.TopNNode;
import io.trino.sql.planner.plan.UnionNode;

import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.function.BiFunction;
import java.util.stream.IntStream;

import static com.google.common.collect.ImmutableList.toImmutableList;
import static com.google.common.collect.ImmutableMap.toImmutableMap;
import static com.google.common.collect.ImmutableSet.toImmutableSet;
import static io.trino.sql.planner.optimizations.SymbolMapper.symbolMapper;
import static io.trino.sql.planner.plan.ChildReplacer.replaceChildren;

/**
 * Gives every symbol a single definition in the plan.
 * <p>
 * Two nodes can define the same symbol when one of them replaces the values that the other computes, like a node that sets
 * the columns outside of the current grouping set to null, or the projection of a delete that replaces columns of the table
 * with null. The optimizer remembers what it knows about the values of a symbol, which is only true for the node that
 * defines it.
 */
public final class SymbolDefinitions
{
    private SymbolDefinitions() {}

    /**
     * @param renameSymbols gives new names to all symbols of a plan, and returns the new names of the given outputs
     */
    public static PlanNode defineOnce(PlanNode plan, PlanNodeIdAllocator idAllocator, BiFunction<PlanNode, List<Symbol>, NodeAndMappings> renameSymbols)
    {
        return areDefinedOnce(plan) ? plan : separateInputs(plan, idAllocator, renameSymbols);
    }

    public static boolean areDefinedOnce(PlanNode plan)
    {
        return findRedefinition(plan, new HashMap<>()).isEmpty();
    }

    /**
     * @throws IllegalStateException if two nodes define the same symbol
     */
    public static void checkDefinedOnce(PlanNode plan)
    {
        findRedefinition(plan, new HashMap<>()).ifPresent(redefinition -> {
            throw new IllegalStateException("Symbol '%s' is defined twice, by %s and by %s".formatted(
                    redefinition.symbol().name(),
                    redefinition.first().getClass().getSimpleName(),
                    redefinition.second().getClass().getSimpleName()));
        });
    }

    /**
     * Returns a symbol that a node defines and that was defined before
     *
     * @param definitions the symbols that were defined before with the node that defines them, gets the ones of this node and the nodes below it
     */
    private static Optional<Redefinition> findRedefinition(PlanNode node, Map<Symbol, PlanNode> definitions)
    {
        Set<Symbol> definedSymbols = definedSymbols(node);
        for (Symbol symbol : definedSymbols) {
            PlanNode other = definitions.putIfAbsent(symbol, node);
            if (other != null) {
                return Optional.of(new Redefinition(symbol, other, node));
            }
        }
        // The optimizer does not expect what it knows about the inputs of these nodes to be true for their output,
        // so they may reuse the symbols of an input. The nodes above them may not.
        boolean mayReuseInputSymbols = node instanceof UnionNode || node instanceof MergeProcessorNode;
        if (mayReuseInputSymbols) {
            definedSymbols.forEach(definitions::remove);
        }
        for (PlanNode source : node.getSources()) {
            Optional<Redefinition> redefinition = findRedefinition(source, definitions);
            if (redefinition.isPresent()) {
                return redefinition;
            }
        }
        if (mayReuseInputSymbols) {
            definedSymbols.forEach(symbol -> definitions.put(symbol, node));
        }
        return Optional.empty();
    }

    /**
     * Returns the symbols whose values are computed by a node. Each output of a node must be defined by the node itself or
     * by a node below it, or a node above it could reuse the symbol for other values.
     */
    private static Set<Symbol> definedSymbols(PlanNode node)
    {
        return switch (node) {
            case ProjectNode project -> project.getAssignments().entrySet().stream()
                    .filter(assignment -> !assignment.getValue().equals(assignment.getKey().toSymbolReference()))
                    .map(Map.Entry::getKey)
                    .collect(toImmutableSet());
            case GroupIdNode groupId -> {
                Set<Symbol> commonColumns = groupId.getCommonGroupingColumns();
                ImmutableSet.Builder<Symbol> symbols = ImmutableSet.builder();
                groupId.getGroupingColumns().forEach((output, input) -> {
                    if (!commonColumns.contains(output) || !output.equals(input)) {
                        symbols.add(output);
                    }
                });
                yield symbols.add(groupId.getGroupIdSymbol()).build();
            }
            // These only pass on symbols of their inputs
            case FilterNode _, JoinNode _, LimitNode _, SortNode _, TopNNode _, OutputNode _ -> ImmutableSet.of();
            case AggregationNode aggregation -> aggregation.getAggregations().keySet();
            case TableScanNode scan -> ImmutableSet.copyOf(scan.getOutputSymbols());
            // The others do not change the values of the symbols that they pass on
            default -> {
                Set<Symbol> inputs = new HashSet<>();
                node.getSources().forEach(source -> inputs.addAll(source.getOutputSymbols()));
                yield node.getOutputSymbols().stream()
                        .filter(symbol -> !inputs.contains(symbol))
                        .collect(toImmutableSet());
            }
        };
    }

    private static PlanNode separateInputs(PlanNode node, PlanNodeIdAllocator idAllocator, BiFunction<PlanNode, List<Symbol>, NodeAndMappings> renameSymbols)
    {
        PlanNode result = switch (node) {
            case ProjectNode project when redefinesSymbols(project) -> renameInput(project, renameSymbols);
            case GroupIdNode groupId when redefinesSymbols(groupId) -> renameInput(groupId, idAllocator, renameSymbols);
            default -> node;
        };
        return replaceChildren(result, result.getSources().stream()
                .map(source -> separateInputs(source, idAllocator, renameSymbols))
                .collect(toImmutableList()));
    }

    /**
     * Returns whether a node defines a symbol that is also defined below it.
     */
    public static boolean redefinesSymbols(PlanNode node)
    {
        Set<Symbol> symbols = definedSymbols(node);
        return node.getSources().stream().anyMatch(source -> definesAny(source, symbols));
    }

    private static boolean definesAny(PlanNode node, Set<Symbol> symbols)
    {
        return definedSymbols(node).stream().anyMatch(symbols::contains) ||
                node.getSources().stream().anyMatch(source -> definesAny(source, symbols));
    }

    private static ProjectNode renameInput(ProjectNode node, BiFunction<PlanNode, List<Symbol>, NodeAndMappings> renameSymbols)
    {
        RenamedInput input = renameSymbols(node.getSource(), renameSymbols);
        return new ProjectNode(node.getId(), input.node(), node.getAssignments().rewrite(symbolMapper(input.newSymbols())::map));
    }

    private static GroupIdNode renameInput(GroupIdNode node, PlanNodeIdAllocator idAllocator, BiFunction<PlanNode, List<Symbol>, NodeAndMappings> renameSymbols)
    {
        RenamedInput input = renameSymbols(node.getSource(), renameSymbols);
        // The aggregation arguments are the only symbols that a group id node outputs under the name they have in the input
        Assignments.Builder assignments = Assignments.builder();
        node.getGroupingColumns().values().stream()
                .map(input.newSymbols()::get)
                .forEach(assignments::putIdentity);
        node.getAggregationArguments().forEach(argument -> assignments.put(argument, input.newSymbols().get(argument).toSymbolReference()));
        return new GroupIdNode(
                node.getId(),
                new ProjectNode(idAllocator.getNextId(), input.node(), assignments.build()),
                node.getGroupingSets(),
                Maps.transformValues(node.getGroupingColumns(), input.newSymbols()::get),
                node.getAggregationArguments(),
                node.getGroupIdSymbol());
    }

    private static RenamedInput renameSymbols(PlanNode node, BiFunction<PlanNode, List<Symbol>, NodeAndMappings> renameSymbols)
    {
        List<Symbol> symbols = node.getOutputSymbols();
        NodeAndMappings renamed = renameSymbols.apply(node, symbols);
        return new RenamedInput(renamed.getNode(), IntStream.range(0, symbols.size()).boxed()
                .collect(toImmutableMap(symbols::get, renamed.getFields()::get)));
    }

    private record Redefinition(Symbol symbol, PlanNode first, PlanNode second) {}

    private record RenamedInput(PlanNode node, Map<Symbol, Symbol> newSymbols) {}
}
