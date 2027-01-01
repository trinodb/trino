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
import io.trino.connector.MockConnectorColumnHandle;
import io.trino.connector.MockConnectorFactory;
import io.trino.connector.MockConnectorTableHandle;
import io.trino.connector.TestingTableFunctions.SimpleTableFunction;
import io.trino.metadata.InternalFunctionBundle;
import io.trino.metadata.SqlAggregationFunction;
import io.trino.plugin.tpch.TpchConnectorFactory;
import io.trino.plugin.tpch.TpchTableHandle;
import io.trino.spi.connector.ColumnHandle;
import io.trino.spi.connector.ColumnMetadata;
import io.trino.spi.connector.ConnectorTableHandle;
import io.trino.spi.connector.ConstraintApplicationResult;
import io.trino.spi.connector.JoinApplicationResult;
import io.trino.spi.connector.SchemaTableName;
import io.trino.spi.connector.TableFunctionApplicationResult;
import io.trino.spi.function.AggregationFunctionMetadata;
import io.trino.spi.function.FunctionMetadata;
import io.trino.spi.function.Signature;
import io.trino.spi.predicate.Domain;
import io.trino.spi.predicate.TupleDomain;
import io.trino.spi.statistics.Estimate;
import io.trino.spi.statistics.TableStatistics;
import io.trino.spi.type.FunctionType;
import io.trino.sql.DynamicFilters.Descriptor;
import io.trino.sql.ir.ComparisonOperator;
import io.trino.sql.planner.plan.AggregationNode;
import io.trino.sql.planner.plan.DynamicFilterId;
import io.trino.sql.planner.plan.FilterNode;
import io.trino.sql.planner.plan.JoinNode;
import io.trino.sql.planner.plan.PlanNode;
import io.trino.sql.planner.plan.ProjectNode;
import io.trino.sql.planner.plan.SemiJoinNode;
import io.trino.sql.planner.plan.TableScanNode;
import io.trino.sql.planner.plan.WindowNode;
import io.trino.testing.PlanTester;
import org.intellij.lang.annotations.Language;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;

import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.function.Predicate;
import java.util.stream.Stream;

import static com.google.common.collect.ImmutableList.toImmutableList;
import static com.google.common.collect.ImmutableSet.toImmutableSet;
import static io.airlift.units.DataSize.Unit.KILOBYTE;
import static io.airlift.units.DataSize.Unit.MEGABYTE;
import static io.airlift.units.DataSize.Unit.PETABYTE;
import static io.trino.SystemSessionProperties.COLLECT_PLAN_STATISTICS_FOR_ALL_QUERIES;
import static io.trino.SystemSessionProperties.DEFAULT_FILTER_FACTOR_ENABLED;
import static io.trino.SystemSessionProperties.FILTERING_SEMI_JOIN_TO_INNER;
import static io.trino.SystemSessionProperties.JOIN_DISTRIBUTION_TYPE;
import static io.trino.SystemSessionProperties.JOIN_REORDERING_STRATEGY;
import static io.trino.SystemSessionProperties.RETRY_POLICY;
import static io.trino.SystemSessionProperties.SHARE_COMMON_FRAGMENTS;
import static io.trino.SystemSessionProperties.USE_EXACT_PARTITIONING;
import static io.trino.SystemSessionProperties.USE_TABLE_SCAN_NODE_PARTITIONING;
import static io.trino.execution.querystats.PlanOptimizersStatsCollector.createPlanOptimizersStatsCollector;
import static io.trino.execution.warnings.WarningCollector.NOOP;
import static io.trino.plugin.tpch.TpchMetadata.TINY_SCHEMA_NAME;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.BooleanType.BOOLEAN;
import static io.trino.sql.DynamicFilters.extractDynamicFilters;
import static io.trino.sql.ir.ComparisonOperator.EQUAL;
import static io.trino.sql.ir.ComparisonOperator.GREATER_THAN_OR_EQUAL;
import static io.trino.sql.ir.ComparisonOperator.LESS_THAN_OR_EQUAL;
import static io.trino.sql.planner.LogicalPlanner.Stage.OPTIMIZED_AND_VALIDATED;
import static io.trino.sql.planner.optimizations.PlanNodeSearcher.searchFrom;
import static io.trino.testing.TestingHandles.TEST_CATALOG_NAME;
import static io.trino.testing.TestingSession.testSessionBuilder;
import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.TestInstance.Lifecycle.PER_CLASS;

@TestInstance(PER_CLASS)
public class TestCommonFragmentDeduplicator
{
    @Language("SQL")
    private static final String SELF_JOIN =
            """
            WITH t AS (SELECT orderkey % 5000 k, sum(quantity) quantity FROM lineitem GROUP BY orderkey % 5000)
            SELECT a.k, a.quantity, b.quantity
            FROM t a JOIN t b ON a.k = b.k + 1
            """;

    private static final SchemaTableName FUNCTION_TABLE = new SchemaTableName("system", "simple_table");
    private static final SchemaTableName JOINED_TABLE = new SchemaTableName("system", "joined");

    private PlanTester planTester;

    @BeforeAll
    public void setUp()
    {
        Session session = testSessionBuilder()
                .setCatalog(TEST_CATALOG_NAME)
                .setSchema(TINY_SCHEMA_NAME)
                .setSystemProperty(JOIN_DISTRIBUTION_TYPE, "PARTITIONED")
                .build();
        planTester = PlanTester.create(session);
        planTester.createCatalog(TEST_CATALOG_NAME, new TpchConnectorFactory(), ImmutableMap.of());
        planTester.addFunctions(new InternalFunctionBundle(
                planningAggregation(FunctionMetadata.aggregateBuilder("volatile_agg")
                        .signature(Signature.builder().argumentType(BIGINT).returnType(BIGINT).build())
                        .description("")
                        .nondeterministic()
                        .build()),
                planningAggregation(FunctionMetadata.aggregateBuilder("lambda_agg")
                        .signature(Signature.builder().argumentType(BIGINT).argumentType(new FunctionType(ImmutableList.of(), BIGINT)).returnType(BIGINT).build())
                        .description("")
                        .build())));

        planTester.createCatalog(
                "mock",
                MockConnectorFactory.builder()
                        .withGetColumns(_ -> ImmutableList.of(new ColumnMetadata("x", BOOLEAN)))
                        .withGetTableStatistics(_ -> TableStatistics.builder().setRowCount(Estimate.of(100)).build())
                        .withTableFunctions(ImmutableSet.of(new SimpleTableFunction()))
                        .withApplyTableFunction((_, _) -> Optional.of(new TableFunctionApplicationResult<>(
                                new MockConnectorTableHandle(FUNCTION_TABLE),
                                ImmutableList.of(new MockConnectorColumnHandle("x", BOOLEAN)))))
                        .withApplyFilter((_, handle, constraint) -> {
                            MockConnectorTableHandle table = (MockConnectorTableHandle) handle;
                            TupleDomain<ColumnHandle> filter = table.getConstraint().intersect(constraint.getSummary());
                            if (filter.equals(table.getConstraint())) {
                                return Optional.empty();
                            }
                            return Optional.of(new ConstraintApplicationResult<>(
                                    new MockConnectorTableHandle(table.getTableName(), filter, table.getColumns()),
                                    TupleDomain.all(),
                                    constraint.getExpression(),
                                    false));
                        })
                        .withApplyJoin((_, _, left, right, _, _, _, _) -> {
                            // joins of two copies stay in the engine
                            if (left.equals(right)) {
                                return Optional.empty();
                            }
                            return Optional.of(new JoinApplicationResult<>(
                                    new MockConnectorTableHandle(JOINED_TABLE),
                                    ImmutableMap.of(new MockConnectorColumnHandle("x", BOOLEAN), new MockConnectorColumnHandle("left_x", BOOLEAN)),
                                    ImmutableMap.of(new MockConnectorColumnHandle("x", BOOLEAN), new MockConnectorColumnHandle("right_x", BOOLEAN)),
                                    false));
                        })
                        .build(),
                ImmutableMap.of());
    }

    private static SqlAggregationFunction planningAggregation(FunctionMetadata functionMetadata)
    {
        return new SqlAggregationFunction(functionMetadata, AggregationFunctionMetadata.builder().intermediateType(BIGINT).build()) {};
    }

    @AfterAll
    public void tearDown()
    {
        planTester.close();
        planTester = null;
    }

    @Test
    public void testSharedWithoutRetries()
    {
        assertThat(fragmentCount("NONE", true)).isLessThan(fragmentCount("NONE", false));
    }

    @Test
    public void testRepeatedExternalDynamicFilter()
    {
        @Language("SQL") String sql =
                """
                WITH t AS (SELECT linenumber, partkey, suppkey, sum(quantity) total FROM lineitem GROUP BY linenumber, partkey, suppkey)
                SELECT sum(u.total)
                FROM (
                    SELECT linenumber, partkey, suppkey, total FROM t
                    UNION ALL
                    SELECT linenumber, partkey, suppkey, total + 1 FROM t
                    UNION ALL
                    SELECT linenumber, partkey, suppkey + 1, total FROM t
                ) u JOIN customer b ON u.linenumber = b.nationkey AND b.custkey BETWEEN u.partkey AND u.suppkey
                """;
        // Both BETWEEN bounds use the dynamic filter on b.custkey. Only the first two scans can consume both bounds.
        Set<ComparisonOperator> bothBounds = ImmutableSet.of(LESS_THAN_OR_EQUAL, GREATER_THAN_OR_EQUAL);
        Set<ComparisonOperator> lowerBound = ImmutableSet.of(LESS_THAN_OR_EQUAL);
        assertThat(scanBounds(sql, false)).containsExactlyInAnyOrder(bothBounds, bothBounds, lowerBound);
        assertThat(scanBounds(sql, true)).containsExactlyInAnyOrder(bothBounds, lowerBound);
    }

    @Test
    public void testDynamicFilterOfNestedSharedFragment()
    {
        // The dynamic filter of the join applies to both references of s in the union, but not to the last reference of p,
        // which reads the same copy of s.
        assertLineitemScanFilterCounts(
                """
                WITH
                    s AS (SELECT partkey, suppkey, sum(quantity) quantity FROM lineitem GROUP BY partkey, suppkey),
                    p AS (SELECT partkey, quantity FROM s WHERE quantity > 10)
                SELECT sum(u.quantity)
                FROM (SELECT partkey, quantity FROM s UNION ALL SELECT partkey, quantity FROM p) u
                JOIN part ON u.partkey = part.partkey
                WHERE part.size = 1
                UNION ALL
                SELECT sum(p.quantity) FROM partsupp JOIN p ON partsupp.partkey = p.partkey
                """,
                ImmutableList.of(0, 1, 1),
                ImmutableList.of(0));
    }

    @Test
    public void testCopyWithoutFilterJoinsSharedPair()
    {
        // The first two copies share a scan with their filter on partkey, and the last copy has no filter.
        // Only the shared scan loses a filter, on the probe side of the join with part, so all three copies share it.
        assertLineitemScanFilterCounts(
                """
                WITH t AS (SELECT partkey, suppkey, sum(quantity) quantity FROM lineitem GROUP BY partkey, suppkey)
                SELECT sum(u.quantity)
                FROM (SELECT partkey, quantity FROM t UNION ALL SELECT partkey, quantity + 1 FROM t) u
                JOIN part ON u.partkey = part.partkey
                WHERE part.size = 1
                UNION ALL
                SELECT sum(t.quantity) FROM partsupp JOIN t ON partsupp.suppkey = t.suppkey
                """,
                ImmutableList.of(0, 1, 1),
                ImmutableList.of(0));
    }

    @Test
    public void testSharedPairKeepsFilterOfBuildSide()
    {
        // a and b share a scan that keeps the filter from the join with c. Without that filter, b would put more rows
        // into the hash table of the join with a, so c does not share the scan.
        assertLineitemScanFilterCounts(
                """
                WITH t AS (SELECT partkey, sum(quantity) quantity FROM lineitem GROUP BY partkey)
                SELECT sum(a.quantity), sum(b.quantity), sum(c.quantity)
                FROM t a JOIN t b ON a.partkey = b.partkey JOIN t c ON b.partkey = c.partkey
                """,
                ImmutableList.of(0, 1, 2),
                ImmutableList.of(0, 1));
    }

    @Test
    public void testNestedCopiesDoNotLoseAllFilters()
    {
        // The two references of s are shared first, which leaves their scan only the filter on suppkey.
        // The scan of p has only the filter on partkey, so one scan for all of them would have no filter.
        assertLineitemScanFilterCounts(
                """
                WITH
                    s AS (SELECT partkey, suppkey, sum(quantity) quantity FROM lineitem GROUP BY partkey, suppkey),
                    p AS (SELECT partkey, suppkey + 1 suppkey, quantity FROM s WHERE quantity > 10)
                SELECT sum(v.quantity)
                FROM (
                    SELECT u.suppkey, u.quantity
                    FROM (SELECT partkey, suppkey, quantity FROM s UNION ALL SELECT partkey, suppkey, quantity FROM p) u
                    JOIN part ON u.partkey = part.partkey
                    WHERE part.size = 1
                    UNION ALL
                    SELECT s.suppkey, s.quantity FROM s LEFT JOIN customer ON s.partkey = customer.custkey
                ) v
                JOIN supplier ON v.suppkey = supplier.suppkey
                WHERE supplier.nationkey = 1
                """,
                ImmutableList.of(1, 1, 2),
                ImmutableList.of(1, 1));
    }

    @Test
    public void testAggregationOnBuildSideKeepsFilter()
    {
        // An aggregation reads the filtered scan, and its result is the build side of the join with partsupp.
        // Without the filter, more rows would get into that hash table, so the scans are not shared.
        assertLineitemScanFilterCounts(
                """
                WITH s AS (SELECT partkey, suppkey, sum(quantity) quantity FROM lineitem GROUP BY partkey, suppkey)
                SELECT sum(s.quantity)
                FROM partsupp JOIN s ON partsupp.partkey = s.partkey JOIN part ON s.partkey = part.partkey
                WHERE part.size = 1
                UNION ALL
                SELECT sum(quantity) FROM s
                """,
                ImmutableList.of(0, 1),
                ImmutableList.of(0, 1));
    }

    @Test
    public void testSelfJoinOnBuildSideIsShared()
    {
        // a loses its filter, but the join with b drops the additional rows.
        // So it does not matter that the result of this join is the build side of the join with partsupp.
        assertLineitemScanFilterCounts(
                """
                WITH t AS (SELECT partkey, sum(quantity) quantity FROM lineitem GROUP BY partkey)
                SELECT count(*), sum(v.quantity)
                FROM partsupp JOIN (
                    SELECT a.partkey, a.quantity + b.quantity quantity FROM t a JOIN t b ON a.partkey = b.partkey
                ) v ON partsupp.partkey = v.partkey
                """,
                ImmutableList.of(0, 1),
                ImmutableList.of(0));
    }

    @Test
    public void testBuildSideDoesNotShareScanThatLostFilter()
    {
        // The two references of p are shared first, so their scan has no filter anymore.
        // The reference of s is on a build side and keeps its own scan with the filter.
        assertLineitemScanFilterCounts(
                """
                WITH
                    s AS (SELECT partkey, suppkey, sum(quantity) quantity FROM lineitem GROUP BY partkey, suppkey),
                    p AS (SELECT partkey, quantity FROM s WHERE quantity > 10)
                SELECT sum(u.quantity)
                FROM (
                    SELECT s.partkey, s.quantity FROM partsupp JOIN s ON partsupp.partkey = s.partkey
                    UNION ALL
                    SELECT partkey, quantity FROM p
                ) u
                JOIN part ON u.partkey = part.partkey
                WHERE part.size = 1
                UNION ALL
                SELECT sum(p.quantity) FROM partsupp JOIN p ON partsupp.partkey = p.partkey
                """,
                ImmutableList.of(0, 1, 1),
                ImmutableList.of(0, 1));
    }

    @Test
    public void testBuildSideDoesNotShareAggregationOfReplacedScan()
    {
        // The first reference of p reads the scan of s, which has no filter, instead of its own.
        // The second reference of p is on a build side, so it keeps its filter and does not share the aggregation of the first one.
        assertLineitemScanFilterCounts(
                """
                WITH
                    s AS (SELECT partkey, suppkey, sum(quantity) quantity FROM lineitem GROUP BY partkey, suppkey),
                    p AS (SELECT partkey, quantity FROM s WHERE quantity > 10)
                SELECT sum(s.quantity) FROM partsupp JOIN s ON partsupp.partkey = s.partkey
                UNION ALL
                SELECT sum(u.quantity)
                FROM (
                    SELECT partkey, quantity FROM p
                    UNION ALL
                    SELECT p.partkey, p.quantity
                    FROM partsupp JOIN p ON partsupp.partkey = p.partkey JOIN supplier ON partsupp.suppkey = supplier.suppkey
                ) u
                JOIN part ON u.partkey = part.partkey
                WHERE part.size = 1
                """,
                ImmutableList.of(0, 1, 1),
                ImmutableList.of(0, 1));
    }

    @Test
    public void testCopiesKeepFiltersOfSmallBuildSide()
    {
        // Each copy has a different filter on supplier, which is small, but is the build side of a join that filters lineitem.
        // A shared copy would lose both, and read more of lineitem than any of the two copies.
        assertLineitemScanFilterCounts(
                """
                WITH t AS (
                    SELECT s.nationkey, sum(l.quantity) quantity
                    FROM lineitem l JOIN supplier s ON l.suppkey = s.suppkey
                    GROUP BY s.nationkey)
                SELECT count(*), sum(t.quantity) FROM t JOIN nation n ON t.nationkey = n.nationkey WHERE n.name = 'FRANCE'
                UNION ALL
                SELECT count(*), sum(t.quantity) FROM t JOIN nation n ON t.nationkey = n.nationkey WHERE n.regionkey = 2
                """,
                ImmutableList.of(1, 1),
                ImmutableList.of(1, 1));
    }

    @Test
    public void testFilterOnSmallScanOfBuildSideIsNotKept()
    {
        // The first copy is a build side and loses the filter on supplier from the join with nation.
        // That does not count, because supplier is small and the other copy has no filter.
        assertLineitemScanFilterCounts(
                """
                WITH t AS (
                    SELECT supplier.nationkey, sum(lineitem.quantity) quantity
                    FROM lineitem JOIN supplier ON lineitem.suppkey = supplier.suppkey
                    GROUP BY supplier.nationkey)
                SELECT sum(t.quantity)
                FROM customer JOIN t ON customer.nationkey = t.nationkey JOIN nation ON t.nationkey = nation.nationkey
                WHERE nation.regionkey = 1
                UNION ALL
                SELECT sum(quantity) FROM t
                """,
                ImmutableList.of(1, 1),
                ImmutableList.of(1));
    }

    /**
     * Checks how many dynamic filters each scan of lineitem has, without and with sharing.
     */
    private void assertLineitemScanFilterCounts(@Language("SQL") String sql, List<Integer> notShared, List<Integer> shared)
    {
        Session session = Session.builder(planTester.getDefaultSession())
                .setSystemProperty(JOIN_REORDERING_STRATEGY, "NONE")
                .setSystemProperty(USE_EXACT_PARTITIONING, "true")
                // the size of the output has to be known
                .setSystemProperty(COLLECT_PLAN_STATISTICS_FOR_ALL_QUERIES, "true")
                .build();
        assertThat(lineitemScanFilters(session, false, sql).stream().map(Set::size).sorted()).containsExactlyElementsOf(notShared);
        assertThat(lineitemScanFilters(session, true, sql).stream().map(Set::size).sorted()).containsExactlyElementsOf(shared);
    }

    @Test
    public void testDynamicFilterWithoutReader()
    {
        // the shared scans of lineitem and orders do not read the dynamic filters of the first join and of the semi join
        @Language("SQL") String sql =
                """
                WITH
                    l AS (SELECT partkey FROM lineitem),
                    o AS (SELECT custkey FROM orders)
                SELECT count(*) FROM l a JOIN l b ON a.partkey = b.partkey
                UNION ALL
                SELECT count(*) FROM o WHERE custkey IN (SELECT suppkey FROM supplier)
                UNION ALL
                SELECT count(*) FROM customer LEFT JOIN o ON customer.custkey = o.custkey
                UNION ALL
                SELECT count(*) FROM partsupp JOIN part ON partsupp.partkey = part.partkey WHERE part.size = 1
                """;
        Session session = Session.builder(planTester.getDefaultSession())
                .setSystemProperty(JOIN_REORDERING_STRATEGY, "NONE")
                .setSystemProperty(USE_TABLE_SCAN_NODE_PARTITIONING, "false")
                .setSystemProperty(FILTERING_SEMI_JOIN_TO_INNER, "false")
                .build();
        assertThat(producedDynamicFilters(session, false, sql)).hasSize(3);
        assertThat(producedDynamicFilters(session, true, sql)).hasSize(1);
    }

    private Set<DynamicFilterId> producedDynamicFilters(Session session, boolean share, @Language("SQL") String sql)
    {
        return fragments(session, share, sql).stream()
                .flatMap(fragment -> searchFrom(fragment.getRoot()).findAll().stream())
                .flatMap(node -> switch (node) {
                    case JoinNode join -> join.getDynamicFilters().keySet().stream();
                    case SemiJoinNode semiJoin -> semiJoin.getDynamicFilterId().stream();
                    default -> Stream.of();
                })
                .collect(toImmutableSet());
    }

    /**
     * Returns the dynamic filters of each scan of lineitem.
     */
    private List<Set<DynamicFilterId>> lineitemScanFilters(Session session, boolean share, @Language("SQL") String sql)
    {
        return fragments(session, share, sql).stream()
                .filter(fragment -> searchFrom(fragment.getRoot()).where(node -> node instanceof TableScanNode scan && scan.getTable().connectorHandle() instanceof TpchTableHandle table && table.tableName().equals("lineitem")).matches())
                .map(fragment -> searchFrom(fragment.getRoot()).whereIsInstanceOfAny(FilterNode.class).findAll().stream()
                        .map(FilterNode.class::cast)
                        .flatMap(filter -> extractDynamicFilters(filter.getPredicate()).dynamicConjuncts().stream())
                        .map(Descriptor::getId)
                        .collect(toImmutableSet()))
                .collect(toImmutableList());
    }

    @Test
    public void testNotSharedWithTaskRetries()
    {
        // the fault-tolerant scheduler does not support fragments that have several consumers
        assertThat(fragmentCount("TASK", true)).isEqualTo(fragmentCount("TASK", false));
        // a query retry runs all fragments again
        assertThat(fragmentCount("QUERY", true)).isEqualTo(fragmentCount("NONE", true));
    }

    @Test
    public void testNonDeterministicAggregationArgument()
    {
        assertNotShared(
                """
                WITH t AS (SELECT lambda_agg(orderkey, () -> random(BIGINT '2')) v FROM orders GROUP BY custkey)
                SELECT a.v FROM t a JOIN t b ON a.v = b.v
                """,
                AggregationNode.class);
    }

    @Test
    public void testNonDeterministicAggregateFunction()
    {
        assertNotShared(
                """
                WITH t AS (SELECT volatile_agg(orderkey) v FROM orders GROUP BY custkey)
                SELECT a.v FROM t a JOIN t b ON a.v = b.v
                """,
                AggregationNode.class);
    }

    @Test
    public void testNonDeterministicWindowFunction()
    {
        // The limit gives the fragment containing the window a known output size so it is eligible for sharing.
        assertNotShared(
                """
                WITH t AS (SELECT volatile_agg(orderkey) OVER (PARTITION BY custkey) AS v FROM orders LIMIT 10)
                SELECT a.v FROM t a JOIN t b ON a.v = b.v
                """,
                WindowNode.class);
    }

    @Test
    public void testNonDeterministicProjection()
    {
        // the partial aggregations below the projections can be shared, the projections themselves are not
        @Language("SQL") String sql =
                """
                WITH t AS (SELECT orderkey % 5000 k, sum(quantity) * random() r FROM lineitem GROUP BY orderkey % 5000)
                SELECT count(*) FROM t a JOIN t b ON a.k = b.k + 1 WHERE a.r < b.r
                """;
        assertThat(nodeCount(sql, false, TestCommonFragmentDeduplicator::isNonDeterministicProjection)).isEqualTo(2);
        assertThat(nodeCount(sql, true, TestCommonFragmentDeduplicator::isNonDeterministicProjection)).isEqualTo(2);
    }

    private static boolean isNonDeterministicProjection(PlanNode node)
    {
        return node instanceof ProjectNode project &&
                !project.getAssignments().expressions().stream().allMatch(DeterminismEvaluator::isDeterministic);
    }

    @Test
    public void testOutputSizeLimit()
    {
        SubPlan small = subPlan(planTester.getDefaultSession(), false, SELF_JOIN);
        SubPlan large = subPlan(planTester.getDefaultSession(), false, SELF_JOIN.replace("orderkey % 5000", "partkey").replace("lineitem", "sf3000.lineitem"));
        Session withoutDefaultEstimate = Session.builder(planTester.getDefaultSession())
                .setSystemProperty(DEFAULT_FILTER_FACTOR_ENABLED, "false")
                .build();
        SubPlan unknown = subPlan(withoutDefaultEstimate, false, SELF_JOIN.replace("FROM lineitem", "FROM lineitem WHERE regexp_like(comment, 'special')"));

        // without a configured limit, output that stays in memory has to be known to be small
        assertThat(isShared(small, Optional.empty(), false)).isTrue();
        assertThat(isShared(large, Optional.empty(), false)).isFalse();
        assertThat(isShared(unknown, Optional.empty(), false)).isFalse();

        // output that can spill may have any size
        assertThat(isShared(small, Optional.empty(), true)).isTrue();
        assertThat(isShared(large, Optional.empty(), true)).isTrue();
        assertThat(isShared(unknown, Optional.empty(), true)).isTrue();

        // a configured limit applies in both cases, and an unknown size may exceed it
        for (boolean outputCanSpill : ImmutableList.of(false, true)) {
            assertThat(isShared(small, Optional.of(DataSize.of(1, KILOBYTE)), outputCanSpill)).isFalse();
            assertThat(isShared(small, Optional.of(DataSize.of(100, MEGABYTE)), outputCanSpill)).isTrue();
            assertThat(isShared(large, Optional.of(DataSize.of(100, MEGABYTE)), outputCanSpill)).isFalse();
            assertThat(isShared(large, Optional.of(DataSize.of(1, PETABYTE)), outputCanSpill)).isTrue();
            assertThat(isShared(unknown, Optional.of(DataSize.of(1, PETABYTE)), outputCanSpill)).isFalse();
        }
    }

    private static boolean isShared(SubPlan plan, Optional<DataSize> maxOutputSize, boolean outputCanSpill)
    {
        return CommonFragmentDeduplicator.deduplicate(plan, maxOutputSize, outputCanSpill).getAllFragments().size() < plan.getAllFragments().size();
    }

    @Test
    public void testScanOfTableFunction()
    {
        // Two calls of a function may return different rows, even if the scans that replace them are equal
        assertTableFunctionNotShared("SELECT x FROM %s", new MockConnectorTableHandle(FUNCTION_TABLE));
        // Each pushdown gives the scan another handle
        assertTableFunctionNotShared(
                "SELECT x FROM %s WHERE x IS NOT NULL",
                new MockConnectorTableHandle(
                        FUNCTION_TABLE,
                        TupleDomain.withColumnDomains(ImmutableMap.of(new MockConnectorColumnHandle("x", BOOLEAN), Domain.notNull(BOOLEAN))),
                        Optional.empty()));
        assertTableFunctionNotShared("SELECT l.x FROM %s l JOIN mock.system.other r ON l.x = r.x", new MockConnectorTableHandle(JOINED_TABLE));
        assertTableFunctionNotShared("SELECT r.x FROM mock.system.other l JOIN %s r ON l.x = r.x", new MockConnectorTableHandle(JOINED_TABLE));
    }

    /**
     * Checks that two copies of the source are shared when it reads a table, but not when a table function was replaced with that table.
     */
    private void assertTableFunctionNotShared(String source, MockConnectorTableHandle scannedTable)
    {
        String sql = "WITH t AS (" + source + ") SELECT count(*) FROM t a JOIN t b ON a.x = b.x";
        String table = sql.formatted("mock.system.simple_table");
        String function = sql.formatted("TABLE(mock.system.simple_table_function('x'))");
        assertThat(scannedTables(table, false)).containsExactly(scannedTable, scannedTable);
        assertThat(scannedTables(table, true)).containsExactly(scannedTable);
        assertThat(scannedTables(function, false)).containsExactly(scannedTable, scannedTable);
        assertThat(scannedTables(function, true)).containsExactly(scannedTable, scannedTable);
    }

    private List<ConnectorTableHandle> scannedTables(@Language("SQL") String sql, boolean share)
    {
        return fragments(sql, "NONE", share).stream()
                .flatMap(fragment -> searchFrom(fragment.getRoot()).whereIsInstanceOfAny(TableScanNode.class).findAll().stream())
                .map(TableScanNode.class::cast)
                .map(scan -> scan.getTable().connectorHandle())
                .collect(toImmutableList());
    }

    @Test
    public void testZeroColumnBuildWithUnknownRowCount()
    {
        @Language("SQL") String sql =
                """
                WITH t AS (SELECT * FROM orders WHERE regexp_like(comment, 'special.*requests'))
                SELECT count(*) FROM nation CROSS JOIN t a CROSS JOIN t b
                """;
        Session session = Session.builder(planTester.getDefaultSession())
                .setSystemProperty(JOIN_REORDERING_STRATEGY, "NONE")
                .setSystemProperty(DEFAULT_FILTER_FACTOR_ENABLED, "false")
                .build();
        assertThat(fragments(session, true, sql)).hasSameSizeAs(fragments(session, false, sql));

        Session estimated = Session.builder(session).setSystemProperty(DEFAULT_FILTER_FACTOR_ENABLED, "true").build();
        assertThat(fragments(estimated, true, sql)).hasSizeLessThan(fragments(estimated, false, sql).size());
    }

    private void assertNotShared(@Language("SQL") String sql, Class<? extends PlanNode> nodeType)
    {
        int original = nodeCount(sql, false, nodeType::isInstance);
        assertThat(original).isGreaterThanOrEqualTo(2);
        assertThat(nodeCount(sql, true, nodeType::isInstance)).isEqualTo(original);
    }

    private int nodeCount(@Language("SQL") String sql, boolean share, Predicate<PlanNode> predicate)
    {
        return fragments(sql, "NONE", share).stream()
                .mapToInt(fragment -> searchFrom(fragment.getRoot()).where(predicate).count())
                .sum();
    }

    private List<Set<ComparisonOperator>> scanBounds(@Language("SQL") String sql, boolean share)
    {
        Session session = Session.builder(planTester.getDefaultSession())
                .setSystemProperty(JOIN_REORDERING_STRATEGY, "NONE")
                .setSystemProperty(USE_TABLE_SCAN_NODE_PARTITIONING, "false")
                .build();
        return fragments(session, share, sql).stream()
                .flatMap(fragment -> searchFrom(fragment.getRoot()).whereIsInstanceOfAny(FilterNode.class).findAll().stream())
                .map(FilterNode.class::cast)
                .map(filter -> extractDynamicFilters(filter.getPredicate()).dynamicConjuncts().stream()
                        .map(Descriptor::getOperator)
                        .filter(operator -> operator != EQUAL)
                        .collect(toImmutableSet()))
                .collect(toImmutableList());
    }

    private int fragmentCount(String retryPolicy, boolean share)
    {
        return fragments(SELF_JOIN, retryPolicy, share).size();
    }

    private List<PlanFragment> fragments(@Language("SQL") String sql, String retryPolicy, boolean share)
    {
        Session session = Session.builder(planTester.getDefaultSession())
                .setSystemProperty(RETRY_POLICY, retryPolicy)
                .build();
        return fragments(session, share, sql);
    }

    private List<PlanFragment> fragments(Session session, boolean share, @Language("SQL") String sql)
    {
        return subPlan(session, share, sql).getAllFragments();
    }

    private SubPlan subPlan(Session session, boolean share, @Language("SQL") String sql)
    {
        Session testSession = Session.builder(session).setSystemProperty(SHARE_COMMON_FRAGMENTS, Boolean.toString(share)).build();
        return planTester.inTransaction(testSession, transactionSession -> {
            Plan plan = planTester.createPlan(transactionSession, sql, planTester.getPlanOptimizers(false), OPTIMIZED_AND_VALIDATED, NOOP, createPlanOptimizersStatsCollector());
            return planTester.createSubPlans(transactionSession, plan, false);
        });
    }
}
