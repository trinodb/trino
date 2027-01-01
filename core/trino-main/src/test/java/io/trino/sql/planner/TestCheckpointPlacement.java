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
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ImmutableSet;
import io.airlift.units.DataSize;
import io.trino.Session;
import io.trino.cost.CachingStatsProvider;
import io.trino.cost.CachingTableStatsProvider;
import io.trino.cost.PlanCostEstimate;
import io.trino.cost.PlanNodeStatsEstimate;
import io.trino.cost.StatsAndCosts;
import io.trino.cost.StatsProvider;
import io.trino.execution.scheduler.CheckpointRegions;
import io.trino.metadata.Metadata;
import io.trino.metadata.TableHandle;
import io.trino.operator.RetryPolicy;
import io.trino.plugin.tpch.TpchColumnHandle;
import io.trino.plugin.tpch.TpchTableHandle;
import io.trino.spi.predicate.TupleDomain;
import io.trino.sql.ir.Call;
import io.trino.sql.ir.Expression;
import io.trino.sql.planner.assertions.BasePlanTest;
import io.trino.sql.planner.plan.Assignments;
import io.trino.sql.planner.plan.CheckpointNode;
import io.trino.sql.planner.plan.DynamicFilterId;
import io.trino.sql.planner.plan.ExchangeNode;
import io.trino.sql.planner.plan.FilterNode;
import io.trino.sql.planner.plan.JoinNode;
import io.trino.sql.planner.plan.JoinNode.EquiJoinClause;
import io.trino.sql.planner.plan.LimitNode;
import io.trino.sql.planner.plan.PlanNode;
import io.trino.sql.planner.plan.PlanNodeId;
import io.trino.sql.planner.plan.ProjectNode;
import io.trino.sql.planner.plan.TableScanNode;
import io.trino.sql.planner.plan.TableWriterNode;
import io.trino.testing.TestingTransactionHandle;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;

import java.util.Arrays;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.function.Function;

import static com.google.common.collect.ImmutableList.toImmutableList;
import static com.google.common.collect.ImmutableSet.toImmutableSet;
import static com.google.common.collect.Iterables.getOnlyElement;
import static io.airlift.units.DataSize.Unit.GIGABYTE;
import static io.airlift.units.DataSize.Unit.KILOBYTE;
import static io.airlift.units.DataSize.Unit.MEGABYTE;
import static io.airlift.units.DataSize.Unit.TERABYTE;
import static io.trino.SystemSessionProperties.QUERY_CHECKPOINT_MIN_WORK;
import static io.trino.SystemSessionProperties.QUERY_CHECKPOINT_MODE;
import static io.trino.SystemSessionProperties.RETRY_POLICY;
import static io.trino.SystemSessionProperties.SHARE_COMMON_FRAGMENTS;
import static io.trino.SystemSessionProperties.getCharVarcharCoercion;
import static io.trino.execution.querystats.PlanOptimizersStatsCollector.createPlanOptimizersStatsCollector;
import static io.trino.execution.warnings.WarningCollector.NOOP;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.DoubleType.DOUBLE;
import static io.trino.spi.type.VarbinaryType.VARBINARY;
import static io.trino.sql.DynamicFilters.createDynamicFilterExpression;
import static io.trino.sql.planner.CheckpointMode.BALANCED;
import static io.trino.sql.planner.CheckpointMode.EXTENSIVE;
import static io.trino.sql.planner.CheckpointMode.LIGHT;
import static io.trino.sql.planner.CheckpointMode.OFF;
import static io.trino.sql.planner.CheckpointPlacement.placeCheckpoints;
import static io.trino.sql.planner.LogicalPlanner.Stage.OPTIMIZED_AND_VALIDATED;
import static io.trino.sql.planner.SystemPartitioningHandle.SINGLE_DISTRIBUTION;
import static io.trino.sql.planner.optimizations.PlanNodeSearcher.searchFrom;
import static io.trino.sql.planner.plan.AggregationNode.singleAggregation;
import static io.trino.sql.planner.plan.AggregationNode.singleGroupingSet;
import static io.trino.sql.planner.plan.ExchangeNode.Scope.REMOTE;
import static io.trino.sql.planner.plan.ExchangeNode.Type.GATHER;
import static io.trino.sql.planner.plan.ExchangeNode.partitionedExchange;
import static io.trino.sql.planner.plan.JoinType.INNER;
import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.TestInstance.Lifecycle.PER_CLASS;

/**
 * The scan of the lineitem table returns about 500 kB, and the scan of the orders table about 130 kB.
 */
@TestInstance(PER_CLASS)
class TestCheckpointPlacement
        extends BasePlanTest
{
    private static final DynamicFilterId DYNAMIC_FILTER = new DynamicFilterId("filter");

    private final PlanNodeIdAllocator idAllocator = new PlanNodeIdAllocator();
    private Metadata metadata;
    private Symbol lineitemKey;
    private TableScanNode lineitem;
    private Symbol ordersKey;
    private TableScanNode orders;

    @BeforeAll
    void setUp()
    {
        metadata = getPlanTester().getPlannerContext().getMetadata();
        lineitemKey = new Symbol(BIGINT, "lineitem_key");
        lineitem = scan("lineitem", "partkey", lineitemKey);
        ordersKey = new Symbol(BIGINT, "orders_key");
        orders = scan("orders", "custkey", ordersKey);
    }

    private TableScanNode scan(String table, String column, Symbol symbol)
    {
        TableHandle handle = new TableHandle(getCurrentCatalogHandle(), new TpchTableHandle("tiny", table, 0.01), TestingTransactionHandle.create());
        return new TableScanNode(idAllocator.getNextId(), handle, ImmutableList.of(symbol), ImmutableMap.of(symbol, new TpchColumnHandle(column, BIGINT)), TupleDomain.all(), Optional.empty(), false, Optional.of(false));
    }

    @Test
    void testReducedRows()
    {
        // Scans, exchanges, and aggregates about 1.5 MB, and returns about 20 kB. The join still has to process the orders.
        PlanNode aggregation = aggregate(lineitem);
        PlanNode plan = joinOrders(aggregation, ImmutableMap.of());
        assertCheckpoints(new CheckpointPolicy(DataSize.of(1, MEGABYTE), 0.1, true, true), plan, aggregation);

        // The plan is cheap
        assertCheckpoints(new CheckpointPolicy(DataSize.of(10, MEGABYTE), 0.1, true, true), plan);
        // The checkpoint costs too much
        assertCheckpoints(new CheckpointPolicy(DataSize.of(1, MEGABYTE), 0.001, true, true), plan);
        // Without the join, there is nothing left to do
        assertCheckpoints(new CheckpointPolicy(DataSize.of(1, MEGABYTE), 0.1, true, true), remoteExchange(aggregation, lineitemKey));
        // Nobody knows what the plan costs
        assertCheckpoints(_ -> _ -> PlanNodeStatsEstimate.unknown(), new CheckpointPolicy(DataSize.of(0, MEGABYTE), 0.1, true, true), plan);
    }

    @Test
    void testUnrepeatableRows()
    {
        // A checkpoint is never worth its cost
        CheckpointPolicy policy = new CheckpointPolicy(DataSize.of(400, KILOBYTE), 0, true, true);
        assertCheckpoints(policy, joinOrders(lineitem, ImmutableMap.of()));

        PlanNode limit = new LimitNode(idAllocator.getNextId(), lineitem, 50_000, false);
        assertCheckpoints(policy, joinOrders(limit, ImmutableMap.of()), limit);

        Expression random = new Call(metadata.resolveBuiltinFunction(getCharVarcharCoercion(getPlanTester().getDefaultSession()), "random", ImmutableList.of()), ImmutableList.of());
        PlanNode project = new ProjectNode(
                idAllocator.getNextId(),
                lineitem,
                Assignments.builder()
                        .putIdentity(lineitemKey)
                        .put(new Symbol(DOUBLE, "random"), random)
                        .build());
        assertCheckpoints(policy, joinOrders(project, ImmutableMap.of()), project);

        // The work before the exchange is cheap, and everything above it runs again together with it
        assertCheckpoints(new CheckpointPolicy(DataSize.of(600, KILOBYTE), 0, true, true), joinOrders(limit, ImmutableMap.of()));
    }

    @Test
    void testWriter()
    {
        PlanNode plan = writer(lineitem);
        assertCheckpoints(new CheckpointPolicy(DataSize.of(400, KILOBYTE), 0, true, true), plan, lineitem);
        assertCheckpoints(new CheckpointPolicy(DataSize.of(600, KILOBYTE), 0, true, true), plan);
    }

    @Test
    void testSharedFragments()
    {
        // Both sides of a join read the same aggregation. The filter of the join does not hold for the build side.
        PlanNode aggregation = aggregate(filter(lineitem, lineitemKey));
        Symbol copyKey = new Symbol(BIGINT, "copy_key");
        PlanNode copy = aggregate(new TableScanNode(idAllocator.getNextId(), lineitem.getTable(), ImmutableList.of(copyKey), ImmutableMap.of(copyKey, lineitem.getAssignments().get(lineitemKey)), TupleDomain.all(), Optional.empty(), false, Optional.of(false)));
        PlanNode plan = join(remoteExchange(aggregation, lineitemKey), remoteExchange(copy, copyKey), ImmutableMap.of(DYNAMIC_FILTER, copyKey));
        // The copy on the probe side is the one that stays, and the only one that runs
        assertCheckpoints(new CheckpointPolicy(DataSize.of(1, MEGABYTE), 1, true, true), plan, aggregation);

        // Both readers are below the limit, so they run again together
        PlanNode limit = new LimitNode(idAllocator.getNextId(), plan, 10, false);
        assertCheckpoints(new CheckpointPolicy(DataSize.of(1, MEGABYTE), 0, true, true), joinOrders(limit, ImmutableMap.of()), limit);

        // Here the limit would run again without the other reader
        limit = new LimitNode(idAllocator.getNextId(), remoteExchange(aggregation, lineitemKey), 10, false);
        assertCheckpoints(new CheckpointPolicy(DataSize.of(1, MEGABYTE), 0, true, true), join(remoteExchange(limit, lineitemKey), remoteExchange(copy, copyKey), ImmutableMap.of(DYNAMIC_FILTER, copyKey)));
    }

    @Test
    void testUnion()
    {
        // The other side of the union is cheap. One exchange reads both sides, and cannot mix checkpoints with running tasks.
        PlanNode aggregation = aggregate(lineitem);
        PlanNode union = new ExchangeNode(
                idAllocator.getNextId(),
                GATHER,
                REMOTE,
                new PartitioningScheme(Partitioning.create(SINGLE_DISTRIBUTION, ImmutableList.of()), ImmutableList.of(lineitemKey)),
                ImmutableList.of(aggregation, orders),
                ImmutableList.of(ImmutableList.of(lineitemKey), ImmutableList.of(ordersKey)),
                Optional.empty());
        assertCheckpoints(new CheckpointPolicy(DataSize.of(1, MEGABYTE), 1, true, true), singleAggregation(idAllocator.getNextId(), union, ImmutableMap.of(), singleGroupingSet(ImmutableList.of(lineitemKey))));
    }

    @Test
    void testDynamicFilter()
    {
        // The stage that reads the checkpoint also produces the filter, and only starts after the checkpoint is complete
        PlanNode limit = new LimitNode(idAllocator.getNextId(), filter(lineitem, lineitemKey), 50_000, false);
        assertCheckpoints(new CheckpointPolicy(DataSize.of(400, KILOBYTE), 0, true, true), joinOrders(limit, ImmutableMap.of(DYNAMIC_FILTER, ordersKey)));
    }

    @Test
    void testModes()
    {
        Set<CheckpointMode> all = ImmutableSet.of(LIGHT, BALANCED, EXTENSIVE);

        // Reads the table, sends it to the aggregation, and processes it there
        PlanNode aggregation = aggregate(lineitem);
        PlanNode plan = joinOrders(aggregation, ImmutableMap.of());
        assertThat(modesWithCheckpoint(plan, aggregation, DataSize.of(1, TERABYTE), DataSize.of(10, GIGABYTE))).isEqualTo(all);
        assertThat(modesWithCheckpoint(plan, aggregation, DataSize.of(1, TERABYTE), DataSize.of(100, GIGABYTE))).containsExactly(BALANCED, EXTENSIVE);
        assertThat(modesWithCheckpoint(plan, aggregation, DataSize.of(100, GIGABYTE), DataSize.of(1, GIGABYTE))).containsExactly(BALANCED, EXTENSIVE);
        assertThat(modesWithCheckpoint(plan, aggregation, DataSize.of(1, TERABYTE), DataSize.of(900, GIGABYTE))).containsExactly(EXTENSIVE);
        assertThat(modesWithCheckpoint(plan, aggregation, DataSize.of(10, GIGABYTE), DataSize.of(1, KILOBYTE))).containsExactly(EXTENSIVE);
        assertThat(modesWithCheckpoint(plan, aggregation, DataSize.of(1, GIGABYTE), DataSize.of(1, KILOBYTE))).isEmpty();

        // Returns other rows when it runs again
        PlanNode limit = new LimitNode(idAllocator.getNextId(), lineitem, 50_000, false);
        assertThat(modesWithCheckpoint(joinOrders(limit, ImmutableMap.of()), limit, DataSize.of(5, TERABYTE), DataSize.of(5, TERABYTE))).containsExactly(BALANCED, EXTENSIVE);

        assertThat(modesWithCheckpoint(writer(aggregation), aggregation, DataSize.of(1, TERABYTE), DataSize.of(10, GIGABYTE))).isEqualTo(all);
        assertThat(modesWithCheckpoint(writer(aggregation), aggregation, DataSize.of(1, TERABYTE), DataSize.of(100, GIGABYTE))).containsExactly(BALANCED, EXTENSIVE);
        assertThat(modesWithCheckpoint(writer(lineitem), lineitem, DataSize.of(100, GIGABYTE), DataSize.of(100, GIGABYTE))).containsExactly(BALANCED, EXTENSIVE);
    }

    @Test
    void testRetryPolicy()
    {
        assertThat(plansCheckpoint(RetryPolicy.QUERY, EXTENSIVE)).isTrue();
        assertThat(plansCheckpoint(RetryPolicy.QUERY, OFF)).isFalse();
        // Fault-tolerant execution stores the output of every stage on its own
        assertThat(plansCheckpoint(RetryPolicy.TASK, EXTENSIVE)).isFalse();
        // The query is not retried, so nothing ever reads the same rows again
        assertThat(plansCheckpoint(RetryPolicy.NONE, EXTENSIVE)).isFalse();
    }

    private boolean plansCheckpoint(RetryPolicy retryPolicy, CheckpointMode mode)
    {
        Session session = Session.builder(getPlanTester().getDefaultSession())
                .setSystemProperty(RETRY_POLICY, retryPolicy.name())
                .setSystemProperty(QUERY_CHECKPOINT_MODE, mode.name())
                .setSystemProperty(QUERY_CHECKPOINT_MIN_WORK, "1MB")
                .build();
        SubPlan plan = getPlanTester().inTransaction(session, transactionSession -> getPlanTester().createSubPlans(
                transactionSession,
                getPlanTester().createPlan(
                        transactionSession,
                        "SELECT * FROM (SELECT partkey, count(*) lines FROM lineitem GROUP BY partkey) JOIN orders ON partkey = custkey",
                        getPlanTester().getPlanOptimizers(false),
                        OPTIMIZED_AND_VALIDATED,
                        NOOP,
                        createPlanOptimizersStatsCollector()),
                false));
        return plan.getAllFragments().stream().anyMatch(fragment -> fragment.getRoot() instanceof CheckpointNode);
    }

    /**
     * @param tableSize the size of each table
     * @param resultSize what the result node returns
     */
    private Set<CheckpointMode> modesWithCheckpoint(PlanNode plan, PlanNode result, DataSize tableSize, DataSize resultSize)
    {
        StatsProvider statistics = node -> {
            if (!searchFrom(node).where(result::equals).matches()) {
                return statisticsOfSize(tableSize);
            }
            return statisticsOfSize(resultSize);
        };
        return Arrays.stream(CheckpointMode.values())
                .filter(mode -> mode.getPolicy().stream().anyMatch(policy -> !checkpoints(_ -> statistics, policy, plan).isEmpty()))
                .collect(toImmutableSet());
    }

    private static PlanNodeStatsEstimate statisticsOfSize(DataSize size)
    {
        // a column of this type has 8 bytes for the value, and one that tells whether it is null
        return PlanNodeStatsEstimate.builder()
                .setOutputRowCount(size.toBytes() / 9.0)
                .build();
    }

    private PlanNode filter(PlanNode source, Symbol key)
    {
        return new FilterNode(
                idAllocator.getNextId(),
                source,
                createDynamicFilterExpression(metadata, getCharVarcharCoercion(getPlanTester().getDefaultSession()), DYNAMIC_FILTER, BIGINT, key.toSymbolReference()));
    }

    private PlanNode writer(PlanNode source)
    {
        return new TableWriterNode(
                idAllocator.getNextId(),
                remoteExchange(source, lineitemKey),
                new TestingWriterTarget(),
                new Symbol(BIGINT, "rows"),
                new Symbol(VARBINARY, "fragment"),
                ImmutableList.of(lineitemKey),
                ImmutableList.of("key"),
                Optional.empty(),
                Optional.empty(),
                Optional.empty());
    }

    private ExchangeNode remoteExchange(PlanNode source, Symbol key)
    {
        return partitionedExchange(idAllocator.getNextId(), REMOTE, source, ImmutableList.of(key));
    }

    private PlanNode aggregate(PlanNode source)
    {
        List<Symbol> keys = source.getOutputSymbols();
        return singleAggregation(idAllocator.getNextId(), remoteExchange(source, getOnlyElement(keys)), ImmutableMap.of(), singleGroupingSet(keys));
    }

    private PlanNode joinOrders(PlanNode probe, ImmutableMap<DynamicFilterId, Symbol> dynamicFilters)
    {
        return join(remoteExchange(probe, lineitemKey), remoteExchange(orders, ordersKey), dynamicFilters);
    }

    private PlanNode join(PlanNode probe, PlanNode build, ImmutableMap<DynamicFilterId, Symbol> dynamicFilters)
    {
        return new JoinNode(
                idAllocator.getNextId(),
                INNER,
                probe,
                build,
                ImmutableList.of(new EquiJoinClause(lineitemKey, getOnlyElement(build.getOutputSymbols()))),
                ImmutableList.of(lineitemKey),
                ImmutableList.of(),
                false,
                Optional.empty(),
                Optional.empty(),
                Optional.empty(),
                dynamicFilters,
                Optional.empty());
    }

    /**
     * @param expected the nodes whose rows go to a checkpoint
     */
    private void assertCheckpoints(CheckpointPolicy policy, PlanNode plan, PlanNode... expected)
    {
        assertCheckpoints(
                session -> new CachingStatsProvider(getPlanTester().getStatsCalculator(), session, new CachingTableStatsProvider(metadata, session, () -> false)),
                policy,
                plan,
                expected);
    }

    private void assertCheckpoints(Function<Session, StatsProvider> statistics, CheckpointPolicy policy, PlanNode plan, PlanNode... expected)
    {
        assertThat(checkpoints(statistics, policy, plan)).containsExactlyElementsOf(Arrays.stream(expected).map(PlanNode::getId).toList());
    }

    private List<PlanNodeId> checkpoints(Function<Session, StatsProvider> statistics, CheckpointPolicy policy, PlanNode plan)
    {
        Session sharingSession = Session.builder(getPlanTester().getDefaultSession())
                .setSystemProperty(SHARE_COMMON_FRAGMENTS, "true")
                .build();
        return getPlanTester().inTransaction(sharingSession, session -> {
            // registers the catalog for the transaction
            metadata.getCatalogHandle(session, session.getCatalog().orElseThrow());
            StatsAndCosts statsAndCosts = StatsAndCosts.create(plan, statistics.apply(session), _ -> PlanCostEstimate.unknown());
            SubPlan placed = placeCheckpoints(getPlanTester().createSubPlans(session, new Plan(plan, statsAndCosts), false), policy);
            // fails if a region cannot run again on its own
            CheckpointRegions.create(placed.getAllFragments());
            return placed.getAllFragments().stream()
                    .map(PlanFragment::getRoot)
                    .filter(CheckpointNode.class::isInstance)
                    .map(checkpoint -> getOnlyElement(checkpoint.getSources()).getId())
                    .collect(toImmutableList());
        });
    }
}
