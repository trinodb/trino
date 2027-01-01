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
package io.trino.sql.planner.v2.cascades.cost;

import io.trino.sql.ir.Reference;
import io.trino.sql.planner.Symbol;
import io.trino.sql.planner.plan.Assignments;
import io.trino.sql.planner.plan.TableScanNode;
import io.trino.sql.planner.v2.cascades.operator.LogicalAggregation;
import io.trino.sql.planner.v2.cascades.operator.LogicalDistinctLimit;
import io.trino.sql.planner.v2.cascades.operator.LogicalFilter;
import io.trino.sql.planner.v2.cascades.operator.LogicalGroupId;
import io.trino.sql.planner.v2.cascades.operator.LogicalJoin;
import io.trino.sql.planner.v2.cascades.operator.LogicalLimit;
import io.trino.sql.planner.v2.cascades.operator.LogicalMarkIn;
import io.trino.sql.planner.v2.cascades.operator.LogicalOpaque;
import io.trino.sql.planner.v2.cascades.operator.LogicalOpaqueLeaf;
import io.trino.sql.planner.v2.cascades.operator.LogicalOperator;
import io.trino.sql.planner.v2.cascades.operator.LogicalOutput;
import io.trino.sql.planner.v2.cascades.operator.LogicalProject;
import io.trino.sql.planner.v2.cascades.operator.LogicalSecurityBarrier;
import io.trino.sql.planner.v2.cascades.operator.LogicalSpatialJoin;
import io.trino.sql.planner.v2.cascades.operator.LogicalTableScan;
import io.trino.sql.planner.v2.cascades.operator.LogicalTableWriter;
import io.trino.sql.planner.v2.cascades.operator.LogicalTopN;
import io.trino.sql.planner.v2.cascades.operator.LogicalTopNRanking;
import io.trino.sql.planner.v2.cascades.operator.LogicalUnion;
import io.trino.sql.planner.v2.cascades.operator.LogicalValues;
import io.trino.sql.planner.v2.cascades.property.FilterableWork;
import io.trino.sql.planner.v2.cascades.property.GroupProperties;
import io.trino.sql.planner.v2.cascades.property.SymbolTable;
import it.unimi.dsi.fastutil.ints.Int2DoubleMap;
import it.unimi.dsi.fastutil.ints.Int2DoubleOpenHashMap;
import it.unimi.dsi.fastutil.ints.IntImmutableList;

import java.util.List;
import java.util.OptionalDouble;
import java.util.stream.IntStream;

import static com.google.common.collect.Iterables.getOnlyElement;
import static io.trino.sql.planner.v2.cascades.cost.CascadesCostModel.WEIGHTS;
import static io.trino.sql.planner.v2.cascades.cost.CascadesCostModel.buildCost;
import static io.trino.sql.planner.v2.cascades.cost.CascadesCostModel.distributedAggregationCost;
import static io.trino.sql.planner.v2.cascades.cost.CascadesCostModel.probeCost;
import static java.lang.Double.isNaN;
import static java.util.Objects.requireNonNull;

/**
 * Estimates what the dynamic filters of a join save.
 * <p>
 * A join sends the keys of its build side to the table scan that the keys of its probe side come from.
 * Rows that will not find a match then never leave the scan, no matter how many operators there are
 * between the scan and the join.
 */
public final class DynamicFilterEstimator
{
    // With more values than this, a filter is too large to collect, or to evaluate for every row
    private static final double MAX_DISTINCT_VALUES = 500_000;
    // A scan stops evaluating a filter that keeps more than this. The session property
    // dynamic_row_filtering_selectivity_threshold can change it, but rarely does.
    private static final double MAX_SELECTIVITY = 0.7;

    private final SymbolTable symbols;
    private final CostWeights weights;

    public DynamicFilterEstimator(SymbolTable symbols)
    {
        this(symbols, WEIGHTS);
    }

    DynamicFilterEstimator(SymbolTable symbols, CostWeights weights)
    {
        this.symbols = requireNonNull(symbols, "symbols is null");
        this.weights = requireNonNull(weights, "weights is null");
    }

    /**
     * @param selectivity the fraction of the rows that pass the filter
     * @param filteredWork what the operators between the scan and the join, and the join itself, would cost
     *         without the filter
     */
    private record DynamicFilter(double selectivity, double filteredWork)
    {
        static final DynamicFilter NONE = new DynamicFilter(1, 0);

        double savedWork()
        {
            return filteredWork * (1 - selectivity);
        }
    }

    /**
     * An input of a join.
     */
    private record Side(GroupProperties rows, FilterableWork filterable)
    {
        Side(OperatorContext context, int input)
        {
            this(context.input(input), context.filterableWork().get(input));
        }
    }

    /**
     * Returns the cost that the operators below a join, and the join itself, avoid.
     */
    double savedWork(LogicalJoin join, OperatorContext context)
    {
        return dynamicFilter(join, new Side(context, 0), new Side(context, 1)).savedWork();
    }

    /**
     * Returns the work that a filter on an output symbol of an operator would affect.
     */
    public FilterableWork filterableWork(LogicalOperator operator, OperatorContext context)
    {
        return switch (operator) {
            case LogicalTableScan(TableScanNode node) -> tableWork(node);
            case LogicalFilter _, LogicalSecurityBarrier _ -> getOnlyElement(context.filterableWork());
            case LogicalProject(Assignments assignments) -> projectedWork(assignments, getOnlyElement(context.filterableWork()));
            case LogicalJoin join -> joinedWork(join, context);
            case LogicalMarkIn _, LogicalSpatialJoin _ -> addedWork(context.input(0).outputSymbols().stream(), weights.apply(probeCost(context.input(0).outputRowCount())), context);
            case LogicalAggregation aggregation when aggregation.groupingSetCount() == 1 -> addedWork(aggregation.groupingKeys().intStream(), weights.apply(distributedAggregationCost(aggregation, context)), context);
            case LogicalUnion union -> unionWork(union, context.filterableWork());
            // A filter would change the rows that these return
            case LogicalValues _, LogicalOpaqueLeaf _, LogicalTableWriter _, LogicalAggregation _, LogicalTopN _, LogicalLimit _, LogicalOutput _, LogicalGroupId _, LogicalTopNRanking _, LogicalDistinctLimit _, LogicalOpaque _ -> FilterableWork.none();
        };
    }

    private FilterableWork tableWork(TableScanNode node)
    {
        Int2DoubleMap work = new Int2DoubleOpenHashMap();
        node.getOutputSymbols().forEach(symbol -> work.put(symbols.id(symbol), 0));
        return new FilterableWork(work);
    }

    private FilterableWork projectedWork(Assignments assignments, FilterableWork input)
    {
        Int2DoubleMap work = new Int2DoubleOpenHashMap();
        assignments.forEach((output, expression) -> {
            if (expression instanceof Reference reference) {
                input.get(symbols.id(Symbol.from(reference))).ifPresent(cost -> work.put(symbols.id(output), cost));
            }
        });
        return new FilterableWork(work);
    }

    private FilterableWork joinedWork(LogicalJoin join, OperatorContext context)
    {
        Side left = new Side(context, 0);
        Side right = new Side(context, 1);
        DynamicFilter leftFilter = dynamicFilter(join, left, right);
        DynamicFilter rightFilter = dynamicFilter(join.flip(), right, left);
        Int2DoubleMap work = new Int2DoubleOpenHashMap(left.filterable().cost().size() + right.filterable().cost().size());
        // Rows that are missing before an outer join would come back with nulls
        if (!join.type().preservesRight()) {
            addJoinedWork(join, left, leftFilter, rightFilter, work);
        }
        if (!join.type().preservesLeft()) {
            addJoinedWork(join, right, rightFilter, leftFilter, work);
        }
        return new FilterableWork(work);
    }

    /**
     * @param ownFilter the filter on this side if it is the probe side
     * @param otherFilter the filter on the other side if this is the build side
     */
    private void addJoinedWork(LogicalJoin join, Side side, DynamicFilter ownFilter, DynamicFilter otherFilter, Int2DoubleMap work)
    {
        double rows = side.rows().outputRowCount();
        side.filterable().cost().int2DoubleEntrySet().forEach(entry -> {
            if (join.outputSymbols().contains(entry.getIntKey())) {
                double cost = entry.getDoubleValue();
                double probed = (cost + weights.apply(probeCost(rows))) * ownFilter.selectivity();
                // With fewer rows on the build side, its dynamic filter also removes more
                double built = cost + weights.apply(buildCost(rows)) + otherFilter.filteredWork() * otherFilter.selectivity();
                work.put(entry.getIntKey(), Math.min(probed, built));
            }
        });
    }

    private static FilterableWork addedWork(IntStream symbols, double cost, OperatorContext context)
    {
        Int2DoubleMap work = new Int2DoubleOpenHashMap();
        symbols.forEach(symbol -> context.filterableWork().getFirst().get(symbol).ifPresent(costBelow -> work.put(symbol, costBelow + cost)));
        return new FilterableWork(work);
    }

    private static FilterableWork unionWork(LogicalUnion union, List<FilterableWork> inputs)
    {
        Int2DoubleMap work = new Int2DoubleOpenHashMap();
        for (int input = 0; input < inputs.size(); input++) {
            IntImmutableList inputSymbols = union.inputSymbols().get(input);
            for (int i = 0; i < inputSymbols.size(); i++) {
                int output = union.output().getInt(i);
                inputs.get(input).get(inputSymbols.getInt(i)).ifPresent(cost -> work.mergeDouble(output, cost, Double::sum));
            }
        }
        return new FilterableWork(work);
    }

    /**
     * Returns the dynamic filter that saves the most, among those for the keys of a join.
     */
    private DynamicFilter dynamicFilter(LogicalJoin join, Side probe, Side build)
    {
        DynamicFilter best = DynamicFilter.NONE;
        boolean needsUnmatchedRows = switch (join.type()) {
            case LEFT, FULL, LEFT_ANTI, LEFT_MARK -> true;
            case INNER, RIGHT, LEFT_SEMI, RIGHT_SEMI, RIGHT_ANTI, RIGHT_MARK -> false;
        };
        if (needsUnmatchedRows) {
            return best;
        }
        for (int i = 0; i < join.leftKeys().size(); i++) {
            OptionalDouble workBelow = probe.filterable().get(join.leftKeys().getInt(i));
            if (workBelow.isPresent()) {
                DynamicFilter filter = new DynamicFilter(
                        selectivity(join.leftKeys().getInt(i), join.rightKeys().getInt(i), probe.rows(), build.rows()),
                        workBelow.orElseThrow() + weights.apply(probeCost(probe.rows().outputRowCount())));
                if (filter.savedWork() > best.savedWork()) {
                    best = filter;
                }
            }
        }
        return best;
    }

    /**
     * Returns the fraction of the probe rows that a dynamic filter is expected to keep.
     * <p>
     * A guess at the selectivity of a predicate on the build side is right on average, but the predicate may
     * also keep almost nothing. A filter that looks useless can then still remove nearly every row, and one that
     * looks useful can turn out to be too large. So this is the average over all fractions of the build rows that
     * the predicate may keep, where the probability to keep at most a fraction {@code x} is
     * {@code x^(guess / (1 - guess))}. This is the simplest distribution whose average is the guess.
     */
    private double selectivity(int probeKey, int buildKey, GroupProperties probe, GroupProperties build)
    {
        double probeValues = Math.min(distinctValues(probeKey, probe), probe.outputRowCount());
        double maxFilterValues = Math.min(MAX_DISTINCT_VALUES, probeValues * MAX_SELECTIVITY);
        if (isNaN(maxFilterValues) || maxFilterValues == 0) {
            return 1;
        }
        double guess = build.guessedSelectivity();
        double buildRows = Math.max(build.outputRowCount(), 1);
        double maxBuildRows = buildRows / guess;
        double buildValues = distinctValues(buildKey, build);
        // Even if nothing is known about the values, there cannot be more of them than rows
        buildValues = isNaN(buildValues) ? maxBuildRows : Math.min(buildValues, maxBuildRows);

        // Up to this fraction, every row has another value, and the filter is not too large
        double maxFraction = Math.min(buildValues, maxFilterValues) / maxBuildRows;
        double probability = maxFraction == 1 ? 1 : Math.pow(maxFraction, guess / (1 - guess));
        double saved = probability * (1 - maxFraction * buildRows / probeValues);
        if (buildValues <= maxFilterValues) {
            // With more rows, there are no more values
            saved += (1 - probability) * (1 - buildValues / probeValues);
        }
        return 1 - saved;
    }

    private double distinctValues(int symbol, GroupProperties rows)
    {
        return rows.stats().getSymbolStatistics(symbols.symbol(symbol)).getDistinctValuesCount();
    }
}
