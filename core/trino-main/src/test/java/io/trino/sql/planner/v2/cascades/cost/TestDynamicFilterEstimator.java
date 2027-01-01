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

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import io.trino.cost.PlanNodeStatsEstimate;
import io.trino.cost.SymbolStatsEstimate;
import io.trino.sql.planner.Symbol;
import io.trino.sql.planner.v2.cascades.operator.LogicalAggregation;
import io.trino.sql.planner.v2.cascades.operator.LogicalJoin;
import io.trino.sql.planner.v2.cascades.operator.LogicalMarkIn;
import io.trino.sql.planner.v2.cascades.operator.LogicalOperator;
import io.trino.sql.planner.v2.cascades.property.FilterableWork;
import io.trino.sql.planner.v2.cascades.property.GroupProperties;
import io.trino.sql.planner.v2.cascades.property.LogicalProperties;
import io.trino.sql.planner.v2.cascades.property.PropertyPool;
import io.trino.sql.planner.v2.cascades.property.RowConstraints;
import io.trino.sql.planner.v2.cascades.property.RowEstimate;
import io.trino.sql.planner.v2.cascades.property.StatsConfidence;
import io.trino.sql.planner.v2.cascades.property.SymbolTable;
import it.unimi.dsi.fastutil.ints.Int2DoubleOpenHashMap;
import org.junit.jupiter.api.Test;

import java.util.function.ToDoubleFunction;

import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.BooleanType.BOOLEAN;
import static io.trino.sql.planner.plan.AggregationNode.Step.SINGLE;
import static io.trino.sql.planner.plan.JoinType.INNER;
import static io.trino.sql.planner.v2.cascades.cost.CascadesCostModel.WEIGHTS;
import static io.trino.sql.planner.v2.cascades.cost.CascadesCostModel.probeCost;
import static io.trino.sql.planner.v2.cascades.operator.LogicalJoinBuilder.join;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.offset;

class TestDynamicFilterEstimator
{
    private static final CascadesSettings SETTINGS = CascadesSettings.builder()
            .taskCount(8)
            .taskConcurrency(8)
            .maxBroadcastSizeInBytes(100)
            .maxTaskMemoryInBytes(1_000_000)
            .maxLargeBroadcastMemoryInBytes(100_000)
            .build();

    private final SymbolTable symbols = new SymbolTable();

    @Test
    void testRowsThatAnotherFilterAlreadyRemoves()
    {
        Symbol product = new Symbol(BIGINT, "product");
        Symbol store = new Symbol(BIGINT, "store");
        Symbol visitedStore = new Symbol(BIGINT, "visited_store");
        // Few products are sold in many stores, and there are many visits of few stores
        GroupProperties sales = rows(1_000, store, 1_000);
        GroupProperties visits = rows(10_000, visitedStore, 10);
        FilterableWork salesScan = new FilterableWork(new Int2DoubleOpenHashMap(ImmutableMap.of(symbols.id(product), 1_000_000.0, symbols.id(store), 1_000_000.0)));
        LogicalJoin join = join(symbols, INNER, store, visitedStore).output(product).build();
        OperatorContext context = new OperatorContext(rows(100, product, 10), ImmutableList.of(sales, visits), ImmutableList.of(salesScan, FilterableWork.none()), new PropertyPool(), SETTINGS, ImmutableList.of());

        // The visits are the larger input, but the sales can still become the probe side. The filter for the few
        // stores then leaves only 1% of the sales for a filter on the product.
        assertThat(new DynamicFilterEstimator(symbols).filterableWork(join, context).get(symbols.id(product)))
                .hasValueCloseTo(0.01 * (1_000_000 + WEIGHTS.apply(probeCost(1_000))), offset(1e-6));
    }

    @Test
    void testGuessedPredicateCanKeepAlmostNothing()
    {
        Symbol store = new Symbol(BIGINT, "store");
        Symbol goodStore = new Symbol(BIGINT, "good_store");
        LogicalJoin join = join(symbols, INNER, store, goodStore).output(store).build();

        // There are visits of every store
        assertThat(savedWork(join, rows(1_000, store, 1_000), rows(10_000, goodStore, 1_000)))
                .isEqualTo(0);
        // With a predicate that keeps half of the visits on average, less than 700 of them remain with a probability
        // of 3.5%. The filter is useful then, and keeps 35% of the stores on average.
        assertThat(savedWork(join, rows(1_000, store, 1_000), rows(10_000, goodStore, 1_000, 0.5)))
                .isCloseTo(0.035 * 0.65 * (1_000_000 + WEIGHTS.apply(probeCost(1_000))), offset(1e-6));
    }

    @Test
    void testFilterAvoidsMemoryOfAggregation()
    {
        Symbol store = new Symbol(BIGINT, "store");

        // The tasks do not have the memory for a million groups
        assertThat(aggregationWork(store, 1_000_000)).isGreaterThan(5 * aggregationWork(store, 10));
    }

    @Test
    void testWorkScalesWithWeights()
    {
        Symbol store = new Symbol(BIGINT, "store");
        Symbol goodStore = new Symbol(BIGINT, "good_store");
        Symbol match = new Symbol(BOOLEAN, "match");
        GroupProperties sales = rows(1_000, store, 1_000);
        GroupProperties goodStores = rows(10, goodStore, 10);
        for (LogicalOperator operator : ImmutableList.of(
                join(symbols, INNER, store, goodStore).output(store).build(),
                new LogicalMarkIn(symbols.id(store), symbols.id(goodStore), symbols.id(match)),
                LogicalAggregation.groupBy(SINGLE, symbols.ids(ImmutableList.of(store)), ImmutableMap.of()))) {
            ToDoubleFunction<Double> work = weight -> {
                FilterableWork scan = new FilterableWork(new Int2DoubleOpenHashMap(ImmutableMap.of(symbols.id(store), 1_000_000 * weight)));
                OperatorContext context = new OperatorContext(sales, ImmutableList.of(sales, goodStores), ImmutableList.of(scan, FilterableWork.none()), new PropertyPool(), SETTINGS, ImmutableList.of());
                return new DynamicFilterEstimator(symbols, new CostWeights(weight, weight, weight, weight)).filterableWork(operator, context).get(symbols.id(store)).orElseThrow();
            };
            assertThat(work.applyAsDouble(4.0)).describedAs(operator.toString()).isEqualTo(4 * work.applyAsDouble(1.0));
        }
    }

    private double aggregationWork(Symbol store, double groups)
    {
        LogicalAggregation aggregation = LogicalAggregation.groupBy(SINGLE, symbols.ids(ImmutableList.of(store)), ImmutableMap.of());
        FilterableWork scan = new FilterableWork(new Int2DoubleOpenHashMap(ImmutableMap.of(symbols.id(store), 0.0)));
        OperatorContext context = new OperatorContext(rows(groups, store, groups), ImmutableList.of(rows(1_000_000, store, groups)), ImmutableList.of(scan), new PropertyPool(), SETTINGS, ImmutableList.of());
        return new DynamicFilterEstimator(symbols).filterableWork(aggregation, context).get(symbols.id(store)).orElseThrow();
    }

    private double savedWork(LogicalJoin join, GroupProperties probe, GroupProperties build)
    {
        FilterableWork scan = new FilterableWork(new Int2DoubleOpenHashMap(ImmutableMap.of(join.leftKeys().getInt(0), 1_000_000.0)));
        return new DynamicFilterEstimator(symbols).savedWork(join, new OperatorContext(probe, ImmutableList.of(probe, build), ImmutableList.of(scan, FilterableWork.none()), new PropertyPool(), SETTINGS, ImmutableList.of()));
    }

    private GroupProperties rows(double rowCount, Symbol symbol, double distinctValues)
    {
        return rows(rowCount, symbol, distinctValues, 1);
    }

    private GroupProperties rows(double rowCount, Symbol symbol, double distinctValues, double guessedSelectivity)
    {
        return new GroupProperties(
                new LogicalProperties(symbols.set(ImmutableList.of(symbol)), RowConstraints.none(), false),
                new RowEstimate(
                        new PlanNodeStatsEstimate(rowCount, ImmutableMap.of(symbol, SymbolStatsEstimate.builder().setDistinctValuesCount(distinctValues).build())),
                        StatsConfidence.EXACT,
                        guessedSelectivity,
                        rowCount * 8));
    }
}
