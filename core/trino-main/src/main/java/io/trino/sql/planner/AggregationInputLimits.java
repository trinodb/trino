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
import com.google.common.collect.ImmutableSet;
import io.trino.spi.function.BoundSignature;
import io.trino.spi.function.CatalogSchemaFunctionName;
import io.trino.spi.type.DecimalType;
import io.trino.spi.type.Type;
import io.trino.spi.type.TypeOperators;
import io.trino.sql.ir.Reference;
import io.trino.sql.planner.plan.AggregationNode;
import io.trino.sql.planner.plan.AggregationNode.Aggregation;
import io.trino.sql.planner.plan.AggregationNode.InputLimit;
import io.trino.sql.planner.plan.ExchangeNode;
import io.trino.sql.planner.plan.LimitNode;
import io.trino.sql.planner.plan.PlanNode;
import io.trino.sql.planner.plan.ProjectNode;
import io.trino.sql.planner.plan.TopNNode;

import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.function.UnaryOperator;

import static com.google.common.collect.ImmutableList.toImmutableList;
import static com.google.common.collect.Iterables.getOnlyElement;
import static io.trino.metadata.GlobalFunctionCatalog.builtinFunctionName;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.DoubleType.DOUBLE;
import static io.trino.spi.type.RealType.REAL;
import static io.trino.sql.planner.plan.AggregationNode.Step.FINAL;
import static io.trino.sql.planner.plan.AggregationNode.Step.INTERMEDIATE;

/**
 * Lets an aggregation skip input rows of groups that the TopN above it drops, when the first sort key is a grouping
 * key:
 * <pre>
 *     top n by a, c                          top n by a, c
 *       final aggregation by a, b     -->      final aggregation by a, b
 *         partial aggregation by a, b            partial aggregation by a, b, only of the first n values of a
 * </pre>
 * The first n values of a belong to at least n groups, and the TopN puts those groups ahead of every other group. So
 * its result has none of the groups that are missing rows.
 */
public final class AggregationInputLimits
{
    /**
     * Each driver keeps this many values, and inserts in order
     */
    public static final int MAX_COUNT = 1_000;

    private static final Set<CatalogSchemaFunctionName> SUPPORTED_FUNCTIONS = ImmutableSet.of(
            builtinFunctionName("approx_distinct"),
            builtinFunctionName("avg"),
            builtinFunctionName("bool_and"),
            builtinFunctionName("bool_or"),
            builtinFunctionName("count"),
            builtinFunctionName("count_if"),
            builtinFunctionName("max"),
            builtinFunctionName("min"));
    private static final CatalogSchemaFunctionName SUM = builtinFunctionName("sum");
    // Values of this precision overflow a sum, which has a precision of 38, only after 10^19 rows
    private static final int MAX_SUM_PRECISION = 19;

    private AggregationInputLimits() {}

    /**
     * Limits the input of the aggregations below a TopN, or returns empty if there is none that can skip rows.
     *
     * @param resolve returns the node that a source stands for
     */
    public static Optional<PlanNode> limitInput(TopNNode topN, TypeOperators typeOperators, UnaryOperator<PlanNode> resolve)
    {
        OrderingScheme ordering = topN.getOrderingScheme();
        Symbol key = ordering.orderBy().getFirst();
        // The output of a partial TopN can have groups that are missing rows
        if (topN.getStep() == TopNNode.Step.PARTIAL || topN.getCount() == 0 || topN.getCount() > MAX_COUNT || !typeOperators.isSortKeyPrefixSupported(key.type())) {
            return Optional.empty();
        }
        return limitSources(topN, ImmutableList.of(key), new InputLimit(key, ordering.ordering(key), (int) topN.getCount()), resolve);
    }

    /**
     * Limits the aggregations of raw input below a node. The nodes above them, up to the TopN, neither compute anything
     * from groups that are missing rows, which could fail, nor drop any of the first groups.
     */
    private static Optional<PlanNode> limitAggregations(PlanNode node, InputLimit limit, UnaryOperator<PlanNode> resolve)
    {
        Symbol key = limit.key();
        return switch (node) {
            case TopNNode topN when topN.getStep() == TopNNode.Step.PARTIAL && topN.getCount() >= limit.count() && startsWith(topN.getOrderingScheme(), limit) -> limitSources(topN, ImmutableList.of(key), limit, resolve);
            // A partial TopN over parallel streams is a TopN of each stream, a merge and this limit
            case LimitNode partial when partial.isPartial() && !partial.isWithTies() && partial.getCount() >= limit.count() && !partial.getPreSortedInputs().isEmpty() && partial.getPreSortedInputs().getFirst().equals(key) -> limitSources(partial, ImmutableList.of(key), limit, resolve);
            case AggregationNode aggregation when !supportsInputLimit(aggregation) || !aggregation.getGroupingKeys().contains(key) -> Optional.empty();
            case AggregationNode aggregation when aggregation.getStep() == FINAL -> limitSources(aggregation, ImmutableList.of(key), limit, resolve);
            // A streaming aggregation finishes groups as it reads
            case AggregationNode aggregation when aggregation.getStep() == INTERMEDIATE || aggregation.getInputLimit().isPresent() || aggregation.isStreamable() -> Optional.empty();
            case AggregationNode aggregation -> Optional.of(AggregationNode.builderFrom(aggregation)
                    .setInputLimit(Optional.of(limit))
                    .build());
            case ExchangeNode exchange when !exchange.isSharedRead() -> {
                int output = exchange.getOutputSymbols().indexOf(key);
                List<Symbol> keys = exchange.getInputs().stream()
                        .map(inputs -> inputs.get(output))
                        .collect(toImmutableList());
                yield limitSources(exchange, keys, limit, resolve);
            }
            case ProjectNode project when project.getAssignments().expressions().stream().allMatch(Reference.class::isInstance) -> limitSources(project, ImmutableList.of(Symbol.from(project.getAssignments().get(key))), limit, resolve);
            default -> Optional.empty();
        };
    }

    private static boolean startsWith(OrderingScheme ordering, InputLimit limit)
    {
        return ordering.orderBy().getFirst().equals(limit.key()) && ordering.ordering(limit.key()) == limit.sortOrder();
    }

    /**
     * @param keys the sort key in each of the sources
     */
    private static Optional<PlanNode> limitSources(PlanNode node, List<Symbol> keys, InputLimit limit, UnaryOperator<PlanNode> resolve)
    {
        boolean limited = false;
        ImmutableList.Builder<PlanNode> newSources = ImmutableList.builder();
        for (int i = 0; i < keys.size(); i++) {
            PlanNode source = node.getSources().get(i);
            Optional<PlanNode> newSource = limitAggregations(resolve.apply(source), new InputLimit(keys.get(i), limit.sortOrder(), limit.count()), resolve);
            limited |= newSource.isPresent();
            newSources.add(newSource.orElse(source));
        }
        if (!limited) {
            return Optional.empty();
        }
        return Optional.of(node.replaceChildren(newSources.build()));
    }

    /**
     * Whether the results of the aggregation are the same, for the groups that have all their rows, when other groups
     * are missing rows. A group that is missing rows must not fail the query either, except for a sum of bigint.
     */
    public static boolean supportsInputLimit(AggregationNode aggregation)
    {
        return aggregation.getGroupingSetCount() == 1
                && !aggregation.getGroupingKeys().isEmpty()
                && aggregation.getGroupIdSymbol().isEmpty()
                && aggregation.getAggregations().values().stream().allMatch(AggregationInputLimits::cannotFailOnMissingRows);
    }

    private static boolean cannotFailOnMissingRows(Aggregation aggregation)
    {
        BoundSignature signature = aggregation.getResolvedFunction().signature();
        List<Type> arguments = signature.getArgumentTypes();
        if (arguments.size() > 1) {
            return false;
        }
        if (!signature.getName().equals(SUM)) {
            return SUPPORTED_FUNCTIONS.contains(signature.getName());
        }
        // The sum of a decimal is checked for overflow only once it is complete, so without its negative values a sum
        // could overflow. So could the sum of a bigint near 2^63. That is accepted, because it already depends on the
        // order of the rows, and the sum of every integer type is a sum of bigint.
        Type type = getOnlyElement(arguments);
        return type.equals(BIGINT)
                || type.equals(DOUBLE)
                || type.equals(REAL)
                || (type instanceof DecimalType decimalType && decimalType.getPrecision() <= MAX_SUM_PRECISION);
    }
}
