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
import io.trino.spi.connector.ConnectorPartitioningHandle;
import io.trino.spi.predicate.TupleDomain;
import io.trino.sql.planner.OptimizerConfig.JoinDistributionType;
import io.trino.sql.planner.PartitioningHandle;
import io.trino.sql.planner.Symbol;
import io.trino.sql.planner.plan.PlanNodeId;
import io.trino.sql.planner.plan.TableScanNode;
import io.trino.sql.planner.v2.cascades.operator.EnforceRemoteGather;
import io.trino.sql.planner.v2.cascades.operator.EnforceRemoteHash;
import io.trino.sql.planner.v2.cascades.operator.LogicalJoin;
import io.trino.sql.planner.v2.cascades.operator.PhysicalHashJoin;
import io.trino.sql.planner.v2.cascades.operator.PhysicalOperator;
import io.trino.sql.planner.v2.cascades.operator.PhysicalTableScan;
import io.trino.sql.planner.v2.cascades.property.DistributionSpec;
import io.trino.sql.planner.v2.cascades.property.DistributionSpec.Broadcast;
import io.trino.sql.planner.v2.cascades.property.DistributionSpec.Distributed;
import io.trino.sql.planner.v2.cascades.property.DistributionSpec.Hash;
import io.trino.sql.planner.v2.cascades.property.DistributionSpec.Single;
import io.trino.sql.planner.v2.cascades.property.DistributionSpec.Source;
import io.trino.sql.planner.v2.cascades.property.FilterableWork;
import io.trino.sql.planner.v2.cascades.property.GroupProperties;
import io.trino.sql.planner.v2.cascades.property.InputGoals;
import io.trino.sql.planner.v2.cascades.property.LogicalProperties;
import io.trino.sql.planner.v2.cascades.property.OptimizationGoal;
import io.trino.sql.planner.v2.cascades.property.PropertyPool;
import io.trino.sql.planner.v2.cascades.property.RowConstraints;
import io.trino.sql.planner.v2.cascades.property.RowEstimate;
import io.trino.sql.planner.v2.cascades.property.StatsConfidence;
import io.trino.sql.planner.v2.cascades.property.SymbolSet;
import io.trino.sql.planner.v2.cascades.property.SymbolTable;
import io.trino.testing.TestingTransactionHandle;
import it.unimi.dsi.fastutil.ints.Int2DoubleOpenHashMap;
import it.unimi.dsi.fastutil.ints.IntImmutableList;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.function.ToDoubleFunction;

import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.sql.ir.Booleans.FALSE;
import static io.trino.sql.planner.OptimizerConfig.JoinDistributionType.AUTOMATIC;
import static io.trino.sql.planner.OptimizerConfig.JoinDistributionType.BROADCAST;
import static io.trino.sql.planner.OptimizerConfig.JoinDistributionType.PARTITIONED;
import static io.trino.sql.planner.SystemPartitioningHandle.FIXED_HASH_DISTRIBUTION;
import static io.trino.sql.planner.plan.JoinType.INNER;
import static io.trino.sql.planner.v2.cascades.operator.LogicalJoinBuilder.join;
import static io.trino.sql.planner.v2.cascades.property.FilterableWork.none;
import static io.trino.testing.TestingHandles.TEST_CATALOG_HANDLE;
import static io.trino.testing.TestingHandles.TEST_TABLE_HANDLE;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.withinPercentage;

class TestCascadesCostModel
{
    private static final int TASKS = 10;
    private static final double TASK_MEMORY = 1_000_000;
    // together with the overhead of the hash table, this many rows of the build side fit into the memory of a task
    private static final double ROWS_PER_TASK = TASK_MEMORY / 40;

    private static final CascadesSettings SETTINGS = settings(AUTOMATIC);
    private static final Symbol PROBE_KEY = new Symbol(BIGINT, "probe_key");
    private static final Symbol BUILD_KEY = new Symbol(BIGINT, "build_key");

    private final SymbolTable symbols = new SymbolTable();
    private final CascadesCostModel costModel = new CascadesCostModel(symbols);

    @Test
    void testBuildSideThatDoesNotFitIntoMemory()
    {
        double fits = partitionedJoinCost(TASKS * ROWS_PER_TASK);
        double withinMemory = fits - partitionedJoinCost(TASKS * ROWS_PER_TASK / 2);
        double beyondMemory = partitionedJoinCost(TASKS * ROWS_PER_TASK * 1.5) - fits;
        assertThat(beyondMemory).isGreaterThan(withinMemory * 3);
    }

    @Test
    void testBroadcastNeedsMemoryOnEveryTask()
    {
        // The same rows fit when every task only gets a part of them
        double rows = 2 * ROWS_PER_TASK;
        assertThat(joinCost(new Distributed(), new Broadcast(), rows)).isGreaterThan(TASKS * partitionedJoinCost(rows));
    }

    @Test
    void testIdleTasksCount()
    {
        double rows = ROWS_PER_TASK / 2;
        assertThat(joinCost(new Single(), new Single(), rows)).isCloseTo(TASKS * partitionedJoinCost(rows), withinPercentage(0.1));
    }

    @Test
    void testFilterRunsForEveryPairWithEqualKeys()
    {
        Symbol key = new Symbol(BIGINT, "key");
        LogicalJoin join = join(symbols, INNER, key, key).filter(FALSE).build();
        ToDoubleFunction<Double> costWithDistinctKeys = distinctKeys -> {
            GroupProperties input = rows(10_000, SymbolSet.empty(), ImmutableMap.of(key, SymbolStatsEstimate.builder().setDistinctValuesCount(distinctKeys).build()));
            PropertyPool properties = new PropertyPool();
            OptimizationGoal goal = properties.goal(properties.properties(hash(key)));
            return costModel.localCost(
                    new PhysicalHashJoin(join),
                    InputGoals.of(goal, goal),
                    new OperatorContext(rows(1), ImmutableList.of(input, input), ImmutableList.of(none(), none()), properties, SETTINGS, ImmutableList.of()));
        };
        assertThat(costWithDistinctKeys.applyAsDouble(10.0)).isGreaterThan(10 * costWithDistinctKeys.applyAsDouble(10_000.0));
    }

    @Test
    void testTasksWaitForKeyWithFewValues()
    {
        Symbol key = new Symbol(BIGINT, "key");
        ToDoubleFunction<Double> costWithDistinctKeys = distinctKeys -> {
            GroupProperties rows = rows(1_000_000, symbols.set(ImmutableList.of(key)), ImmutableMap.of(key, SymbolStatsEstimate.builder().setDistinctValuesCount(distinctKeys).build()));
            return costModel.localCost(
                    new EnforceRemoteHash(ids(key), FIXED_HASH_DISTRIBUTION, false),
                    InputGoals.none(),
                    new OperatorContext(rows, ImmutableList.of(rows), ImmutableList.of(none()), new PropertyPool(), SETTINGS, ImmutableList.of()));
        };
        assertThat(costWithDistinctKeys.applyAsDouble(5.0)).isGreaterThan(2 * costWithDistinctKeys.applyAsDouble(100_000.0));
    }

    @Test
    void testCostsScaleWithWeights()
    {
        // Costs are only compared with each other, so their unit cannot matter. This fails if a cost is weighted twice, or never.
        List<ToDoubleFunction<Double>> costs = ImmutableList.of(
                this::selectiveJoinCost,
                weight -> cost(costModel(weight), new EnforceRemoteGather(), rows(1_000)),
                weight -> costModel(weight).roughJoinCost(join(symbols, INNER, PROBE_KEY, BUILD_KEY).build(), rows(1_000), rows(10), rows(1), true, SETTINGS),
                weight -> costModel(weight).roughFilterCost(rows(1_000)));
        for (int i = 0; i < costs.size(); i++) {
            assertThat(costs.get(i).applyAsDouble(4.0)).describedAs("cost " + i).isEqualTo(4 * costs.get(i).applyAsDouble(1.0));
        }
        // The first join is one that saves work below it
        assertThat(selectiveJoinCost(1)).isNegative();
    }

    private CascadesCostModel costModel(double weight)
    {
        return new CascadesCostModel(symbols, new CostWeights(weight, weight, weight, weight));
    }

    private double selectiveJoinCost(double weight)
    {
        GroupProperties probe = rows(1_000, symbols.set(ImmutableList.of(PROBE_KEY)), ImmutableMap.of(PROBE_KEY, SymbolStatsEstimate.builder().setDistinctValuesCount(1_000).build()));
        FilterableWork scan = new FilterableWork(new Int2DoubleOpenHashMap(ImmutableMap.of(symbols.id(PROBE_KEY), 1_000_000 * weight)));
        PropertyPool properties = new PropertyPool();
        return costModel(weight).localCost(
                new PhysicalHashJoin(join(symbols, INNER, PROBE_KEY, BUILD_KEY).build()),
                InputGoals.of(properties.goal(properties.properties(hash(PROBE_KEY))), properties.goal(properties.properties(hash(BUILD_KEY)))),
                new OperatorContext(rows(1), ImmutableList.of(probe, rows(10)), ImmutableList.of(scan, none()), properties, SETTINGS, ImmutableList.of()));
    }

    @Test
    void testRoughCostFollowsDistributionType()
    {
        assertThat(roughJoinCost(100_000, 1, PARTITIONED)).isGreaterThan(2 * roughJoinCost(100_000, 1, BROADCAST));
        assertThat(roughJoinCost(100_000, 1, AUTOMATIC)).isEqualTo(roughJoinCost(100_000, 1, BROADCAST));
    }

    @Test
    void testRoughCostOfBroadcastOverLimit()
    {
        // Without large broadcasts, a join that no plan uses cannot change which other joins look good
        assertThat(roughJoinCost(100_000_000, 10, false, AUTOMATIC)).isEqualTo(roughJoinCost(100_000_000, 10, PARTITIONED));
        // With them, the cost includes the risk
        assertThat(roughJoinCost(100_000_000, 10, true, AUTOMATIC))
                .isLessThan(roughJoinCost(100_000_000, 10, PARTITIONED))
                .isGreaterThan(roughJoinCost(100_000_000, 10, BROADCAST));
    }

    private double roughJoinCost(double probeRows, double buildRows, JoinDistributionType distributionType)
    {
        return roughJoinCost(probeRows, buildRows, false, distributionType);
    }

    private double roughJoinCost(double probeRows, double buildRows, boolean largeBroadcasts, JoinDistributionType distributionType)
    {
        LogicalJoin join = join(symbols, INNER, PROBE_KEY, BUILD_KEY).build();
        return costModel.roughJoinCost(join, rows(probeRows), rows(buildRows), rows(1), largeBroadcasts, settings(distributionType));
    }

    @Test
    void testBucketsAreOnlyUsedToSaveAnExchange()
    {
        PartitioningHandle buckets = new PartitioningHandle(Optional.of(TEST_CATALOG_HANDLE), Optional.of(TestingTransactionHandle.create()), new ConnectorPartitioningHandle() {});
        TableScanNode node = new TableScanNode(new PlanNodeId("scan"), TEST_TABLE_HANDLE, ImmutableList.of(), ImmutableMap.of(), TupleDomain.all(), Optional.empty(), false, Optional.empty());
        double scan = cost(new PhysicalTableScan(node, new Source()));
        double bucketedScan = cost(new PhysicalTableScan(node, new Hash(ids(PROBE_KEY), buckets)));
        double exchange = cost(new EnforceRemoteHash(ids(PROBE_KEY), FIXED_HASH_DISTRIBUTION, false));
        double exchangeToBuckets = cost(new EnforceRemoteHash(ids(PROBE_KEY), buckets, false));

        assertThat(bucketedScan).isGreaterThan(scan);
        assertThat(exchangeToBuckets).isGreaterThan(exchange);
        assertThat(bucketedScan + exchangeToBuckets).isLessThan(scan + 2 * exchange);
    }

    private static CascadesSettings settings(JoinDistributionType joinDistributionType)
    {
        return CascadesSettings.builder()
                .taskCount(TASKS)
                .taskConcurrency(1)
                .joinDistributionType(joinDistributionType)
                .maxBroadcastSizeInBytes(100)
                .maxTaskMemoryInBytes(TASK_MEMORY)
                .maxLargeBroadcastMemoryInBytes(TASK_MEMORY / 10)
                .build();
    }

    private double cost(PhysicalOperator operator)
    {
        return cost(costModel, operator, rows(1));
    }

    private static double cost(CascadesCostModel costModel, PhysicalOperator operator, GroupProperties rows)
    {
        OperatorContext context = new OperatorContext(rows, ImmutableList.of(rows), ImmutableList.of(none()), new PropertyPool(), SETTINGS, ImmutableList.of());
        return costModel.localCost(operator, InputGoals.none(), context);
    }

    private double partitionedJoinCost(double buildRows)
    {
        return joinCost(hash(PROBE_KEY), hash(BUILD_KEY), buildRows);
    }

    private double joinCost(DistributionSpec probe, DistributionSpec build, double buildRows)
    {
        PropertyPool properties = new PropertyPool();
        OperatorContext context = new OperatorContext(rows(1), ImmutableList.of(rows(1), rows(buildRows)), ImmutableList.of(none(), none()), properties, SETTINGS, ImmutableList.of());
        LogicalJoin join = join(symbols, INNER, PROBE_KEY, BUILD_KEY).build();
        return costModel.localCost(
                new PhysicalHashJoin(join),
                InputGoals.of(properties.goal(properties.properties(probe)), properties.goal(properties.properties(build))),
                context);
    }

    private DistributionSpec hash(Symbol key)
    {
        return new Hash(ids(key));
    }

    private IntImmutableList ids(Symbol symbol)
    {
        return symbols.ids(ImmutableList.of(symbol));
    }

    private static GroupProperties rows(double rowCount)
    {
        return rows(rowCount, SymbolSet.empty(), ImmutableMap.of());
    }

    private static GroupProperties rows(double rowCount, SymbolSet outputSymbols, Map<Symbol, SymbolStatsEstimate> symbolStatistics)
    {
        return new GroupProperties(
                new LogicalProperties(outputSymbols, RowConstraints.none(), false),
                new RowEstimate(new PlanNodeStatsEstimate(rowCount, symbolStatistics), StatsConfidence.EXACT, 1, rowCount * 24));
    }
}
