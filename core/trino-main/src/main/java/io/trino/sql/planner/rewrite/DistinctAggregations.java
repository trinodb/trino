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
import com.google.common.collect.ImmutableSet;
import com.google.common.collect.Iterables;
import io.trino.Session;
import io.trino.metadata.Metadata;
import io.trino.metadata.ResolvedFunction;
import io.trino.sql.ir.Constant;
import io.trino.sql.ir.Expression;
import io.trino.sql.planner.NodeAndMappings;
import io.trino.sql.planner.PlanNodeIdAllocator;
import io.trino.sql.planner.Symbol;
import io.trino.sql.planner.SymbolAllocator;
import io.trino.sql.planner.plan.AggregationNode;
import io.trino.sql.planner.plan.AggregationNode.Aggregation;
import io.trino.sql.planner.plan.Assignments;
import io.trino.sql.planner.plan.MarkDistinctNode;
import io.trino.sql.planner.plan.PlanNode;
import io.trino.sql.planner.plan.ProjectNode;
import io.trino.sql.planner.plan.UnionNode;

import java.util.Comparator;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Map.Entry;
import java.util.Optional;
import java.util.Set;
import java.util.function.BiFunction;

import static com.google.common.collect.ImmutableList.toImmutableList;
import static io.trino.SystemSessionProperties.getCharVarcharCoercion;
import static io.trino.spi.type.BooleanType.BOOLEAN;
import static java.util.stream.Collectors.toSet;

public final class DistinctAggregations
{
    private DistinctAggregations() {}

    public static boolean canUseMarkDistinct(AggregationNode aggregationNode)
    {
        return hasNoDistinctWithFilterOrMask(aggregationNode) &&
                (MixedDistinctAggregations.hasMultipleDistincts(aggregationNode) || MixedDistinctAggregations.hasMixedDistinctAndNonDistincts(aggregationNode));
    }

    private static boolean hasNoDistinctWithFilterOrMask(AggregationNode aggregationNode)
    {
        return aggregationNode.getAggregations()
                .values().stream()
                .noneMatch(aggregation -> aggregation.isDistinct() && (aggregation.getFilter().isPresent() || aggregation.getMask().isPresent()));
    }

    /**
     * Implements distinct aggregations with different inputs by transforming plans of the following shape:
     * <pre>
     * - Aggregation
     *        GROUP BY (k)
     *        F1(DISTINCT a0, a1, ...)
     *        F2(DISTINCT b0, b1, ...)
     *        F3(c0, c1, ...)
     *     - X
     * </pre>
     * into
     * <pre>
     * - Aggregation
     *        GROUP BY (k)
     *        F1(a0, a1, ...) mask ($0)
     *        F2(b0, b1, ...) mask ($1)
     *        F3(c0, c1, ...)
     *     - MarkDistinct (k, a0, a1, ...) -> $0
     *          - MarkDistinct (k, b0, b1, ...) -> $1
     *              - X
     * </pre>
     */
    public static Optional<PlanNode> markDistinct(AggregationNode parent, SymbolAllocator symbolAllocator, PlanNodeIdAllocator idAllocator)
    {
        // the distinct marker for the given set of input columns
        Map<Set<Symbol>, Symbol> markers = new HashMap<>();

        Map<Symbol, Aggregation> newAggregations = new HashMap<>();
        PlanNode subPlan = parent.getSource();

        for (Entry<Symbol, Aggregation> entry : parent.getAggregations().entrySet()) {
            Aggregation aggregation = entry.getValue();

            if (aggregation.isDistinct() && aggregation.getFilter().isEmpty() && aggregation.getMask().isEmpty()) {
                Set<Symbol> inputs = aggregation.getArguments().stream()
                        .map(Symbol::from)
                        .collect(toSet());

                Symbol marker = markers.get(inputs);
                if (marker == null) {
                    marker = symbolAllocator.newSymbol(Iterables.getLast(inputs).name() + "_distinct", BOOLEAN);
                    markers.put(inputs, marker);

                    ImmutableSet.Builder<Symbol> distinctSymbols = ImmutableSet.<Symbol>builder()
                            .addAll(parent.getGroupingKeys())
                            .addAll(inputs);
                    parent.getGroupIdSymbol().ifPresent(distinctSymbols::add);

                    subPlan = new MarkDistinctNode(
                            idAllocator.getNextId(),
                            subPlan,
                            marker,
                            ImmutableList.copyOf(distinctSymbols.build()));
                }

                // remove the distinct flag and set the distinct marker
                newAggregations.put(entry.getKey(),
                        new Aggregation(
                                aggregation.getResolvedFunction(),
                                aggregation.getArguments(),
                                false,
                                aggregation.getFilter(),
                                aggregation.getOrderingScheme(),
                                Optional.of(marker)));
            }
            else {
                newAggregations.put(entry.getKey(), aggregation);
            }
        }

        return Optional.of(
                AggregationNode.builderFrom(parent)
                        .setSource(subPlan)
                        .setAggregations(newAggregations)
                        .setPreGroupedSymbols(ImmutableList.of())
                        .build());
    }

    // The source must also be supported, see DistinctStrategyChooser
    public static boolean isAggregationCandidateForSplittingToSubqueries(AggregationNode aggregationNode)
    {
        // TODO: we could support non-distinct aggregations if a single distinct aggregation could be combined with them
        return aggregationNode.getAggregations().values().stream().allMatch(Aggregation::isDistinct) &&
                MixedDistinctAggregations.hasMultipleDistincts(aggregationNode) &&
                // if we have more than one grouping set, we can have duplicated grouping sets and handling this is complex
                aggregationNode.getGroupingSetCount() == 1;
    }

    /**
     * Transforms plans of the following shape:
     * <pre>
     * - Aggregation
     *        GROUP BY (k)
     *        F1(DISTINCT a0, a1, ...)
     *        F2(DISTINCT b0, b1, ...)
     *        F3(DISTINCT c0, c1, ...)
     *     - X
     * </pre>
     * into
     * <pre>
     * - Aggregation
     *        GROUP BY (k)
     *        any_value(f1), any_value(f2), any_value(f3)
     *     - Union
     *         - Project (k, f1, f2, NULL AS f3)
     *           - Aggregation
     *               GROUP BY (k)
     *               f1 := F1(DISTINCT a0, a1, ...)
     *               f2 := F2(DISTINCT b0, b1, ...)
     *             - X
     *         - Project (k, NULL AS f1, NULL AS f2, f3)
     *           - Aggregation
     *               GROUP BY (k)
     *               f3 := F3(DISTINCT c0, c1, ...)
     *             - X
     * </pre>
     * <p>
     * This improves plan parallelism and allows every distinct aggregation to become an aggregation over the distinct rows.
     * The cost is we calculate X and GROUP BY (k) multiple times, so this is only beneficial if the calculations are cheap compared to
     * other distinct aggregation strategies.
     *
     * @param copyPlan copies a plan with new plan node ids and new symbols. The mappings are the new symbols of the given symbols.
     */
    public static Optional<PlanNode> splitToSubqueries(
            AggregationNode aggregationNode,
            Metadata metadata,
            Session session,
            SymbolAllocator symbolAllocator,
            PlanNodeIdAllocator idAllocator,
            BiFunction<PlanNode, List<Symbol>, NodeAndMappings> copyPlan)
    {
        // group aggregations by arguments
        Map<Set<Expression>, Map<Symbol, Aggregation>> aggregationsByArguments = new LinkedHashMap<>(aggregationNode.getAggregations().size());
        // sort the aggregation by output symbol to have consistent union layout
        List<Entry<Symbol, Aggregation>> sortedAggregations = aggregationNode.getAggregations().entrySet()
                .stream()
                .sorted(Comparator.comparing(entry -> entry.getKey().name()))
                .collect(toImmutableList());
        for (Entry<Symbol, Aggregation> entry : sortedAggregations) {
            aggregationsByArguments.compute(ImmutableSet.copyOf(entry.getValue().getArguments()), (_, current) -> {
                if (current == null) {
                    current = new LinkedHashMap<>();
                }
                current.put(entry.getKey(), entry.getValue());
                return current;
            });
        }

        List<Symbol> groupingKeys = aggregationNode.getGroupingKeys();
        List<Symbol> aggregationOutputs = aggregationsByArguments.values().stream()
                .flatMap(aggregations -> aggregations.keySet().stream())
                .collect(toImmutableList());
        List<Symbol> unionAggregationOutputs = aggregationOutputs.stream()
                .map(output -> symbolAllocator.newSymbol(output))
                .collect(toImmutableList());

        // each sub-aggregation contributes every group once, with NULL in place of the outputs of the other sub-aggregations
        ImmutableList.Builder<PlanNode> unionSources = ImmutableList.builder();
        ImmutableListMultimap.Builder<Symbol, Symbol> unionOutputToInputs = ImmutableListMultimap.builder();
        for (Map<Symbol, Aggregation> aggregations : aggregationsByArguments.values()) {
            SubAggregation subAggregation = buildSubAggregation(aggregationNode, aggregations, copyPlan);
            Assignments.Builder assignments = Assignments.builder();
            for (Symbol groupingKey : groupingKeys) {
                Symbol input = subAggregation.symbols().get(groupingKey);
                assignments.putIdentity(input);
                unionOutputToInputs.put(groupingKey, input);
            }
            for (int i = 0; i < aggregationOutputs.size(); i++) {
                Symbol output = aggregationOutputs.get(i);
                Symbol input;
                if (aggregations.containsKey(output)) {
                    input = subAggregation.symbols().get(output);
                    assignments.putIdentity(input);
                }
                else {
                    input = symbolAllocator.newSymbol(output);
                    assignments.put(input, new Constant(output.type(), null));
                }
                unionOutputToInputs.put(unionAggregationOutputs.get(i), input);
            }
            unionSources.add(new ProjectNode(idAllocator.getNextId(), subAggregation.node(), assignments.build()));
        }
        UnionNode union = new UnionNode(
                idAllocator.getNextId(),
                unionSources.build(),
                unionOutputToInputs.build(),
                ImmutableList.<Symbol>builder().addAll(groupingKeys).addAll(unionAggregationOutputs).build());

        // any_value skips NULL, so it picks the single value produced for the group by the owning sub-aggregation
        ImmutableMap.Builder<Symbol, Aggregation> mergedAggregations = ImmutableMap.builder();
        for (int i = 0; i < aggregationOutputs.size(); i++) {
            Symbol output = aggregationOutputs.get(i);
            ResolvedFunction anyValue = metadata.resolveBuiltinFunction(getCharVarcharCoercion(session), "any_value", ImmutableList.of(output.type()));
            mergedAggregations.put(output, new Aggregation(
                    anyValue,
                    ImmutableList.of(unionAggregationOutputs.get(i).toSymbolReference()),
                    false,
                    Optional.empty(),
                    Optional.empty(),
                    Optional.empty()));
        }
        return Optional.of(AggregationNode.builderFrom(aggregationNode)
                .setSource(union)
                .setAggregations(mergedAggregations.buildOrThrow())
                .build());
    }

    private static SubAggregation buildSubAggregation(
            AggregationNode aggregationNode,
            Map<Symbol, Aggregation> aggregations,
            BiFunction<PlanNode, List<Symbol>, NodeAndMappings> copyPlan)
    {
        List<Symbol> originalSymbols = ImmutableList.<Symbol>builder()
                .addAll(aggregationNode.getGroupingKeys())
                .addAll(aggregations.keySet())
                .build();
        // copy the plan so that both plan node ids and symbols are not duplicated between sub aggregations
        NodeAndMappings copied = copyPlan.apply(AggregationNode.builderFrom(aggregationNode).setAggregations(aggregations).build(), originalSymbols);
        ImmutableMap.Builder<Symbol, Symbol> symbols = ImmutableMap.builder();
        for (int i = 0; i < originalSymbols.size(); i++) {
            symbols.put(originalSymbols.get(i), copied.getFields().get(i));
        }
        return new SubAggregation((AggregationNode) copied.getNode(), symbols.buildOrThrow());
    }

    // symbols maps each grouping key and aggregation output of the original aggregation to its counterpart in the copied node
    private record SubAggregation(AggregationNode node, Map<Symbol, Symbol> symbols) {}
}
