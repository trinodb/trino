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
package io.trino.sql.planner.optimizations;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import io.airlift.units.DataSize;
import io.trino.Session;
import io.trino.connector.MockConnectorColumnHandle;
import io.trino.connector.MockConnectorFactory;
import io.trino.connector.MockConnectorPlugin;
import io.trino.connector.MockConnectorTableHandle;
import io.trino.spi.connector.ColumnMetadata;
import io.trino.spi.statistics.ColumnStatistics;
import io.trino.spi.statistics.Estimate;
import io.trino.spi.statistics.TableStatistics;
import io.trino.sql.ir.IsNull;
import io.trino.sql.ir.Reference;
import io.trino.sql.planner.assertions.BasePlanTest;
import io.trino.sql.planner.plan.AggregationNode;
import io.trino.sql.planner.plan.DynamicFilterSourceNode;
import io.trino.sql.planner.plan.FilterNode;
import io.trino.sql.planner.plan.SortNode;
import io.trino.sql.planner.plan.TableScanNode;
import io.trino.sql.planner.plan.TableWriterNode;
import io.trino.testing.PlanTester;
import org.intellij.lang.annotations.Language;
import org.junit.jupiter.api.Test;

import java.util.Optional;
import java.util.OptionalInt;

import static io.airlift.units.DataSize.Unit.GIGABYTE;
import static io.airlift.units.DataSize.Unit.KILOBYTE;
import static io.airlift.units.DataSize.Unit.MEGABYTE;
import static io.trino.SystemSessionProperties.DETERMINE_PARTITION_COUNT_FOR_WRITE_ENABLED;
import static io.trino.SystemSessionProperties.FAULT_TOLERANT_EXECUTION_MAX_PARTITION_COUNT;
import static io.trino.SystemSessionProperties.FAULT_TOLERANT_EXECUTION_MIN_PARTITION_COUNT;
import static io.trino.SystemSessionProperties.JOIN_DISTRIBUTION_TYPE;
import static io.trino.SystemSessionProperties.JOIN_REORDERING_STRATEGY;
import static io.trino.SystemSessionProperties.MAX_HASH_PARTITION_COUNT;
import static io.trino.SystemSessionProperties.MAX_WRITER_TASK_COUNT;
import static io.trino.SystemSessionProperties.MIN_HASH_PARTITION_COUNT;
import static io.trino.SystemSessionProperties.MIN_HASH_PARTITION_COUNT_FOR_WRITE;
import static io.trino.SystemSessionProperties.MIN_INPUT_ROWS_PER_TASK;
import static io.trino.SystemSessionProperties.MIN_INPUT_SIZE_PER_TASK;
import static io.trino.SystemSessionProperties.QUERY_MAX_MEMORY_PER_NODE;
import static io.trino.SystemSessionProperties.RETRY_POLICY;
import static io.trino.SystemSessionProperties.SCALE_WRITERS;
import static io.trino.spi.statistics.TableStatistics.empty;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.VarcharType.VARCHAR;
import static io.trino.sql.planner.SystemPartitioningHandle.FIXED_ARBITRARY_DISTRIBUTION;
import static io.trino.sql.planner.SystemPartitioningHandle.FIXED_BROADCAST_DISTRIBUTION;
import static io.trino.sql.planner.SystemPartitioningHandle.FIXED_HASH_DISTRIBUTION;
import static io.trino.sql.planner.assertions.PlanMatchPattern.anyTree;
import static io.trino.sql.planner.assertions.PlanMatchPattern.exchange;
import static io.trino.sql.planner.assertions.PlanMatchPattern.filter;
import static io.trino.sql.planner.assertions.PlanMatchPattern.join;
import static io.trino.sql.planner.assertions.PlanMatchPattern.node;
import static io.trino.sql.planner.assertions.PlanMatchPattern.output;
import static io.trino.sql.planner.assertions.PlanMatchPattern.project;
import static io.trino.sql.planner.assertions.PlanMatchPattern.tableScan;
import static io.trino.sql.planner.plan.ExchangeNode.Scope.LOCAL;
import static io.trino.sql.planner.plan.ExchangeNode.Scope.REMOTE;
import static io.trino.sql.planner.plan.ExchangeNode.Type.GATHER;
import static io.trino.sql.planner.plan.ExchangeNode.Type.REPARTITION;
import static io.trino.sql.planner.plan.ExchangeNode.Type.REPLICATE;
import static io.trino.sql.planner.plan.JoinType.INNER;
import static io.trino.testing.TestingSession.testSessionBuilder;

public class TestDeterminePartitionCount
        extends BasePlanTest
{
    @Override
    protected PlanTester createPlanTester()
    {
        String catalogName = "mock";
        MockConnectorFactory connectorFactory = MockConnectorFactory.builder()
                .withGetTableHandle((_, tableName) -> {
                    if (tableName.getTableName().equals("table_with_stats_a")
                            || tableName.getTableName().equals("table_with_stats_b")
                            || tableName.getTableName().equals("small_table_with_stats")
                            || tableName.getTableName().equals("large_table_with_stats_a")
                            || tableName.getTableName().equals("large_table_with_stats_b")
                            || tableName.getTableName().equals("low_ndv_large_table_with_stats")
                            || tableName.getTableName().equals("unknown_ndv_large_table_with_stats")
                            || tableName.getTableName().equals("table_without_stats_a")
                            || tableName.getTableName().equals("table_without_stats_b")) {
                        return new MockConnectorTableHandle(tableName);
                    }
                    return null;
                })
                .withGetColumns(_ -> ImmutableList.of(
                        new ColumnMetadata("column_a", VARCHAR),
                        new ColumnMetadata("column_b", VARCHAR)))
                .withGetTableStatistics(tableName -> {
                    if (tableName.getTableName().equals("table_with_stats_a")
                            || tableName.getTableName().equals("table_with_stats_b")) {
                        return new TableStatistics(
                                Estimate.of(200),
                                ImmutableMap.of(
                                        new MockConnectorColumnHandle("column_a", VARCHAR), new ColumnStatistics(Estimate.of(0), Estimate.of(10000), Estimate.of(DataSize.of(100, MEGABYTE).toBytes()), Optional.empty()),
                                        new MockConnectorColumnHandle("column_b", VARCHAR), new ColumnStatistics(Estimate.of(0), Estimate.of(10000), Estimate.of(DataSize.of(100, MEGABYTE).toBytes()), Optional.empty())));
                    }
                    if (tableName.getTableName().equals("small_table_with_stats")) {
                        return new TableStatistics(
                                Estimate.of(20),
                                ImmutableMap.of(
                                        new MockConnectorColumnHandle("column_a", VARCHAR), new ColumnStatistics(Estimate.of(0), Estimate.of(20), Estimate.of(DataSize.of(1, KILOBYTE).toBytes()), Optional.empty()),
                                        new MockConnectorColumnHandle("column_b", VARCHAR), new ColumnStatistics(Estimate.of(0), Estimate.of(20), Estimate.of(DataSize.of(1, KILOBYTE).toBytes()), Optional.empty())));
                    }
                    if (tableName.getTableName().equals("large_table_with_stats_a")
                            || tableName.getTableName().equals("large_table_with_stats_b")) {
                        return new TableStatistics(
                                Estimate.of(4_000_000),
                                ImmutableMap.of(
                                        new MockConnectorColumnHandle("column_a", VARCHAR), new ColumnStatistics(Estimate.of(0), Estimate.of(4_000_000), Estimate.of(DataSize.of(1, GIGABYTE).toBytes()), Optional.empty()),
                                        new MockConnectorColumnHandle("column_b", VARCHAR), new ColumnStatistics(Estimate.of(0), Estimate.of(4_000_000), Estimate.of(DataSize.of(1, GIGABYTE).toBytes()), Optional.empty())));
                    }
                    if (tableName.getTableName().equals("low_ndv_large_table_with_stats")) {
                        return new TableStatistics(
                                Estimate.of(4_000_000),
                                ImmutableMap.of(
                                        new MockConnectorColumnHandle("column_a", VARCHAR), new ColumnStatistics(Estimate.of(0), Estimate.of(10), Estimate.of(DataSize.of(1, GIGABYTE).toBytes()), Optional.empty()),
                                        new MockConnectorColumnHandle("column_b", VARCHAR), new ColumnStatistics(Estimate.of(0), Estimate.of(10), Estimate.of(DataSize.of(1, GIGABYTE).toBytes()), Optional.empty())));
                    }
                    if (tableName.getTableName().equals("unknown_ndv_large_table_with_stats")) {
                        return new TableStatistics(
                                Estimate.of(40_000_000),
                                ImmutableMap.of(
                                        new MockConnectorColumnHandle("column_a", VARCHAR), new ColumnStatistics(Estimate.of(0), Estimate.unknown(), Estimate.of(DataSize.of(10, GIGABYTE).toBytes()), Optional.empty()),
                                        new MockConnectorColumnHandle("column_b", VARCHAR), new ColumnStatistics(Estimate.of(0), Estimate.unknown(), Estimate.of(DataSize.of(10, GIGABYTE).toBytes()), Optional.empty())));
                    }
                    return empty();
                })
                .withName(catalogName)
                .build();

        Session session = testSessionBuilder()
                .setCatalog(catalogName)
                .setSchema("default")
                .build();
        PlanTester planTester = PlanTester.create(session, 100);
        planTester.installPlugin(new MockConnectorPlugin(connectorFactory));
        planTester.createCatalog(catalogName, catalogName, ImmutableMap.of());
        planTester.createCatalog("mock_second", catalogName, ImmutableMap.of());
        return planTester;
    }

    @Test
    public void testSimpleSelect()
    {
        @Language("SQL") String query = "SELECT * FROM table_with_stats_a";

        // DeterminePartitionCount optimizer rule should not fire since no remote exchanges are present
        assertDistributedPlan(
                query,
                Session.builder(getPlanTester().getDefaultSession())
                        .setSystemProperty(MAX_HASH_PARTITION_COUNT, "100")
                        .setSystemProperty(MIN_HASH_PARTITION_COUNT, "4")
                        .setSystemProperty(MIN_INPUT_SIZE_PER_TASK, "20MB")
                        .setSystemProperty(MIN_INPUT_ROWS_PER_TASK, "400")
                        .build(),
                output(
                        node(TableScanNode.class)));
    }

    @Test
    public void testSimpleFilter()
    {
        @Language("SQL") String query = "SELECT column_a FROM table_with_stats_a WHERE column_b IS NULL";

        // DeterminePartitionCount optimizer rule should not fire since no remote exchanges are present
        assertDistributedPlan(
                query,
                Session.builder(getPlanTester().getDefaultSession())
                        .setSystemProperty(MAX_HASH_PARTITION_COUNT, "100")
                        .setSystemProperty(MIN_HASH_PARTITION_COUNT, "4")
                        .setSystemProperty(MIN_INPUT_SIZE_PER_TASK, "20MB")
                        .setSystemProperty(MIN_INPUT_ROWS_PER_TASK, "400")
                        .build(),
                output(
                        project(
                                filter(
                                        new IsNull(new Reference(BIGINT, "column_b")),
                                        tableScan("table_with_stats_a", ImmutableMap.of("column_a", "column_a", "column_b", "column_b"))))));
    }

    @Test
    public void testSimpleCount()
    {
        @Language("SQL") String query = "SELECT count(*) FROM table_with_stats_a";

        // DeterminePartitionCount optimizer rule should not fire since no remote repartition exchanges are present
        assertDistributedPlan(
                query,
                Session.builder(getPlanTester().getDefaultSession())
                        .setSystemProperty(MAX_HASH_PARTITION_COUNT, "100")
                        .setSystemProperty(MIN_HASH_PARTITION_COUNT, "4")
                        .setSystemProperty(MIN_INPUT_SIZE_PER_TASK, "20MB")
                        .setSystemProperty(MIN_INPUT_ROWS_PER_TASK, "400")
                        .build(),
                output(
                        node(AggregationNode.class,
                                exchange(LOCAL,
                                        exchange(REMOTE, GATHER, OptionalInt.empty(),
                                                node(AggregationNode.class,
                                                        node(TableScanNode.class)))))));
    }

    @Test
    public void testPlanWhenTableStatisticsArePresent()
    {
        @Language("SQL") String query =
                """
                SELECT count(column_a) FROM table_with_stats_a group by column_b
                """;

        // DeterminePartitionCount optimizer rule should fire and set the partitionCount to 10 for remote exchanges
        assertDistributedPlan(
                query,
                Session.builder(getPlanTester().getDefaultSession())
                        .setSystemProperty(MAX_HASH_PARTITION_COUNT, "21")
                        .setSystemProperty(MIN_HASH_PARTITION_COUNT, "4")
                        .setSystemProperty(MIN_INPUT_SIZE_PER_TASK, "20MB")
                        .setSystemProperty(MIN_INPUT_ROWS_PER_TASK, "400")
                        .build(),
                output(
                        project(
                                node(AggregationNode.class,
                                        exchange(LOCAL,
                                                exchange(REMOTE, REPARTITION, OptionalInt.of(10),
                                                        node(AggregationNode.class,
                                                                node(TableScanNode.class))))))));
    }

    @Test
    public void testDoesNotSetPartitionCountWhenNodeCountIsSmall()
    {
        @Language("SQL") String query =
                """
                SELECT count(column_a) FROM table_with_stats_a group by column_b
                """;

        // DeterminePartitionCount shouldn't put partition count when 2 * "determined partition count"
        // is greater or equal to number of workers.
        assertDistributedPlan(
                query,
                Session.builder(getPlanTester().getDefaultSession())
                        .setSystemProperty(MAX_HASH_PARTITION_COUNT, "20")
                        .setSystemProperty(MIN_HASH_PARTITION_COUNT, "4")
                        .setSystemProperty(MIN_INPUT_SIZE_PER_TASK, "20MB")
                        .setSystemProperty(MIN_INPUT_ROWS_PER_TASK, "400")
                        .build(),
                output(
                        project(
                                node(AggregationNode.class,
                                        exchange(LOCAL,
                                                exchange(REMOTE, REPARTITION, OptionalInt.empty(),
                                                        node(AggregationNode.class,
                                                                node(TableScanNode.class))))))));
    }

    @Test
    public void testDoesNotSetPartitionCountWhenNodeCountIsCloseToMinPartitionCount()
    {
        @Language("SQL") String query =
                """
                SELECT count(column_a) FROM table_with_stats_a group by column_b
                """;

        // DeterminePartitionCount shouldn't put partition count when 2 * MIN_HASH_PARTITION_COUNT
        // is greater or equal to number of workers.
        assertDistributedPlan(
                query,
                Session.builder(getPlanTester().getDefaultSession())
                        .setSystemProperty(MAX_HASH_PARTITION_COUNT, "8")
                        .setSystemProperty(MIN_HASH_PARTITION_COUNT, "4")
                        .setSystemProperty(MIN_INPUT_SIZE_PER_TASK, "20MB")
                        .setSystemProperty(MIN_INPUT_ROWS_PER_TASK, "400")
                        .build(),
                output(
                        project(
                                node(AggregationNode.class,
                                        exchange(LOCAL,
                                                exchange(REMOTE, REPARTITION, OptionalInt.empty(),
                                                        node(AggregationNode.class,
                                                                node(TableScanNode.class))))))));

        // DeterminePartitionCount should still put partition count for FTE
        assertDistributedPlan(
                query,
                Session.builder(getPlanTester().getDefaultSession())
                        .setSystemProperty(RETRY_POLICY, "task")
                        .setSystemProperty(MAX_HASH_PARTITION_COUNT, "8")
                        .setSystemProperty(MIN_HASH_PARTITION_COUNT, "4")
                        .setSystemProperty(MIN_INPUT_SIZE_PER_TASK, "20MB")
                        .setSystemProperty(MIN_INPUT_ROWS_PER_TASK, "400")
                        .build(),
                output(
                        project(
                                node(AggregationNode.class,
                                        exchange(LOCAL,
                                                exchange(REMOTE, REPARTITION, OptionalInt.of(10),
                                                        node(AggregationNode.class,
                                                                node(TableScanNode.class))))))));
    }

    @Test
    public void testPlanWhenTableStatisticsAreAbsent()
    {
        @Language("SQL") String query =
                """
                SELECT * FROM table_without_stats_a as a JOIN table_without_stats_b as b ON a.column_a = b.column_a
                """;

        // DeterminePartitionCount optimizer rule should not fire and partitionCount will remain empty for remote exchanges
        assertDistributedPlan(
                query,
                Session.builder(getPlanTester().getDefaultSession())
                        .setSystemProperty(MAX_HASH_PARTITION_COUNT, "10")
                        .setSystemProperty(MIN_HASH_PARTITION_COUNT, "4")
                        .setSystemProperty(MIN_INPUT_SIZE_PER_TASK, "20MB")
                        .setSystemProperty(MIN_INPUT_ROWS_PER_TASK, "400")
                        .build(),
                output(
                        join(INNER, builder -> builder
                                .equiCriteria("column_a", "column_a_0")
                                .right(exchange(LOCAL,
                                        exchange(REMOTE,
                                                OptionalInt.empty(),
                                                tableScan("table_without_stats_b", ImmutableMap.of("column_a_0", "column_a", "column_b_1", "column_b")))))
                                .left(exchange(REMOTE, OptionalInt.empty(),
                                        node(FilterNode.class,
                                                tableScan("table_without_stats_a", ImmutableMap.of("column_a", "column_a", "column_b", "column_b"))))))));
    }

    @Test
    public void testPlanWhenCrossJoinIsPresent()
    {
        @Language("SQL") String query =
                """
                SELECT * FROM table_with_stats_a CROSS JOIN table_with_stats_b
                """;

        // DeterminePartitionCount optimizer rule should not fire and partitionCount will remain empty for remote exchanges
        assertDistributedPlan(
                query,
                Session.builder(getPlanTester().getDefaultSession())
                        .setSystemProperty(MAX_HASH_PARTITION_COUNT, "10")
                        .setSystemProperty(MIN_HASH_PARTITION_COUNT, "4")
                        .setSystemProperty(MIN_INPUT_SIZE_PER_TASK, "20MB")
                        .setSystemProperty(MIN_INPUT_ROWS_PER_TASK, "400")
                        .build(),
                output(
                        join(INNER, builder -> builder
                                .right(exchange(LOCAL,
                                        exchange(REMOTE,
                                                OptionalInt.empty(),
                                                tableScan("table_with_stats_b", ImmutableMap.of("column_a_0", "column_a", "column_b_1", "column_b")))))
                                .left(tableScan("table_with_stats_a", ImmutableMap.of("column_a", "column_a", "column_b", "column_b"))))));
    }

    @Test
    public void testPlanWhenCrossJoinIsScalar()
    {
        @Language("SQL") String query =
                """
                SELECT * FROM table_with_stats_a CROSS JOIN (select max(column_a) from table_with_stats_b) t(a)
                """;

        // DeterminePartitionCount optimizer rule should not fire since no remote repartitioning exchanges are present
        assertDistributedPlan(
                query,
                Session.builder(getPlanTester().getDefaultSession())
                        .setSystemProperty(MAX_HASH_PARTITION_COUNT, "20")
                        .setSystemProperty(MIN_HASH_PARTITION_COUNT, "4")
                        .setSystemProperty(MIN_INPUT_SIZE_PER_TASK, "20MB")
                        .setSystemProperty(MIN_INPUT_ROWS_PER_TASK, "400")
                        .build(),
                output(
                        join(INNER, builder -> builder
                                .right(
                                        exchange(LOCAL,
                                                exchange(REMOTE, REPLICATE, OptionalInt.empty(),
                                                        node(AggregationNode.class,
                                                                exchange(LOCAL,
                                                                        exchange(REMOTE, GATHER, OptionalInt.empty(),
                                                                                node(AggregationNode.class,
                                                                                        node(TableScanNode.class))))))))
                                .left(node(TableScanNode.class)))));
    }

    @Test
    public void testPlanWhenJoinNodeStatsAreAbsent()
    {
        @Language("SQL") String query =
                """
                SELECT * FROM table_with_stats_a as a JOIN table_with_stats_b as b ON a.column_b = b.column_b
                """;

        // DeterminePartitionCount optimizer rule should not fire and partitionCount will remain empty for remote exchanges
        assertDistributedPlan(
                query,
                Session.builder(getPlanTester().getDefaultSession())
                        .setSystemProperty(MAX_HASH_PARTITION_COUNT, "10")
                        .setSystemProperty(MIN_HASH_PARTITION_COUNT, "4")
                        .setSystemProperty(MIN_INPUT_SIZE_PER_TASK, "20MB")
                        .setSystemProperty(MIN_INPUT_ROWS_PER_TASK, "400")
                        .build(),
                output(
                        join(INNER, builder -> builder
                                .equiCriteria("column_b", "column_b_1")
                                .right(exchange(LOCAL,
                                        exchange(REMOTE,
                                                OptionalInt.empty(),
                                                tableScan("table_with_stats_b", ImmutableMap.of("column_a_0", "column_a", "column_b_1", "column_b")))))
                                .left(exchange(REMOTE, OptionalInt.empty(),
                                        node(FilterNode.class,
                                                tableScan("table_with_stats_a", ImmutableMap.of("column_a", "column_a", "column_b", "column_b"))))))));
    }

    @Test
    public void testPlanWhenJoinNodeOutputIsBiggerThanRowsScanned()
    {
        @Language("SQL") String query =
                """
                SELECT a.column_a FROM table_with_stats_a as a JOIN table_with_stats_b as b ON a.column_a = b.column_a
                """;

        // DeterminePartitionCount optimizer rule should fire and set the partitionCount to 10 for remote exchanges
        assertDistributedPlan(
                query,
                Session.builder(getPlanTester().getDefaultSession())
                        .setSystemProperty(MAX_HASH_PARTITION_COUNT, "50")
                        .setSystemProperty(MIN_HASH_PARTITION_COUNT, "4")
                        .setSystemProperty(MIN_INPUT_SIZE_PER_TASK, "20MB")
                        .setSystemProperty(MIN_INPUT_ROWS_PER_TASK, "400")
                        .build(),
                output(
                        join(INNER, builder -> builder
                                .equiCriteria("column_a", "column_a_0")
                                .right(exchange(LOCAL,
                                        // partition count should be more than 5 because of the presence of expanding join operation
                                        exchange(REMOTE,
                                                OptionalInt.of(10),
                                                tableScan("table_with_stats_b", ImmutableMap.of("column_a_0", "column_a")))))
                                .left(exchange(REMOTE, OptionalInt.of(10),
                                        node(FilterNode.class,
                                                tableScan("table_with_stats_a", ImmutableMap.of("column_a", "column_a"))))))));
    }

    @Test
    public void testEstimatedPartitionCountShouldNotBeGreaterThanMaxLimit()
    {
        @Language("SQL") String query =
                """
                SELECT * FROM table_with_stats_a as a JOIN table_with_stats_b as b ON a.column_a = b.column_a
                """;

        // DeterminePartitionCount optimizer rule should not fire and partitionCount will remain empty for remote exchanges
        assertDistributedPlan(
                query,
                Session.builder(getPlanTester().getDefaultSession())
                        .setSystemProperty(MAX_HASH_PARTITION_COUNT, "5")
                        .setSystemProperty(MIN_HASH_PARTITION_COUNT, "2")
                        .setSystemProperty(MIN_INPUT_SIZE_PER_TASK, "20MB")
                        .setSystemProperty(MIN_INPUT_ROWS_PER_TASK, "400")
                        .build(),
                output(
                        join(INNER, builder -> builder
                                .equiCriteria("column_a", "column_a_0")
                                .right(exchange(LOCAL,
                                        exchange(REMOTE,
                                                OptionalInt.empty(),
                                                tableScan("table_with_stats_b", ImmutableMap.of("column_a_0", "column_a", "column_b_1", "column_b")))))
                                .left(exchange(REMOTE, OptionalInt.empty(),
                                        node(FilterNode.class,
                                                tableScan("table_with_stats_a", ImmutableMap.of("column_a", "column_a", "column_b", "column_b"))))))));
    }

    @Test
    public void testEstimatedPartitionCountShouldNotBeLessThanMinLimit()
    {
        @Language("SQL") String query =
                """
                SELECT a.column_a FROM table_with_stats_a as a JOIN table_with_stats_b as b ON a.column_a = b.column_a
                """;

        // DeterminePartitionCount optimizer rule estimate the partition count to 10 but because min limit is 15, it will set it to 15
        assertDistributedPlan(
                query,
                Session.builder(getPlanTester().getDefaultSession())
                        .setSystemProperty(MAX_HASH_PARTITION_COUNT, "40")
                        .setSystemProperty(MIN_HASH_PARTITION_COUNT, "15")
                        .setSystemProperty(MIN_INPUT_SIZE_PER_TASK, "20MB")
                        .setSystemProperty(MIN_INPUT_ROWS_PER_TASK, "400")
                        .build(),
                output(
                        join(INNER, builder -> builder
                                .equiCriteria("column_a", "column_a_0")
                                .right(exchange(LOCAL,
                                        exchange(REMOTE,
                                                OptionalInt.of(15),
                                                tableScan("table_with_stats_b", ImmutableMap.of("column_a_0", "column_a")))))
                                .left(exchange(REMOTE, OptionalInt.of(15),
                                        node(FilterNode.class,
                                                tableScan("table_with_stats_a", ImmutableMap.of("column_a", "column_a"))))))));
    }

    @Test
    public void testPlanWhenUnionNodeOutputIsBiggerThanJoinOutput()
    {
        @Language("SQL") String query =
                """
                SELECT a.column_b
                FROM table_with_stats_a as a
                JOIN table_with_stats_b as b
                ON a.column_a = b.column_a
                UNION ALL
                SELECT column_b
                FROM table_with_stats_b
                """;

        // DeterminePartitionCount optimizer rule should fire and set the partitionCount to 20 for remote exchanges
        assertDistributedPlan(
                query,
                Session.builder(getPlanTester().getDefaultSession())
                        .setSystemProperty(MAX_HASH_PARTITION_COUNT, "50")
                        .setSystemProperty(MIN_HASH_PARTITION_COUNT, "4")
                        .setSystemProperty(MIN_INPUT_SIZE_PER_TASK, "20MB")
                        .setSystemProperty(MIN_INPUT_ROWS_PER_TASK, "400")
                        .build(),
                output(
                        exchange(REMOTE,
                                GATHER,
                                join(INNER, builder -> builder
                                        .equiCriteria("column_a", "column_a_1")
                                        .right(exchange(LOCAL,
                                                // partition count should be 15 with just join node but since we also have union, it should be 20
                                                exchange(REMOTE,
                                                        REPARTITION,
                                                        OptionalInt.of(20),
                                                        tableScan("table_with_stats_b", ImmutableMap.of("column_a_1", "column_a")))))
                                        // partition count should be 15 with just join node but since we also have union, it should be 20
                                        .left(exchange(REMOTE, REPARTITION, OptionalInt.of(20),
                                                node(FilterNode.class,
                                                        tableScan("table_with_stats_a", ImmutableMap.of("column_a", "column_a", "column_b_0", "column_b")))))),
                                tableScan("table_with_stats_b", ImmutableMap.of("column_b_4", "column_b")))));
    }

    @Test
    public void testPartitionCountDoesNotExceedMaxWriterTaskCount()
    {
        assertWriterPartitionCount(100, 10);
        assertWriterPartitionCount(5, 5);
    }

    private void assertWriterPartitionCount(int maxWriterTaskCount, int expectedPartitionCount)
    {
        assertDistributedPlan(
                "INSERT INTO table_without_stats_a SELECT * FROM table_with_stats_a",
                Session.builder(getPlanTester().getDefaultSession())
                        .setSystemProperty(DETERMINE_PARTITION_COUNT_FOR_WRITE_ENABLED, "true")
                        .setSystemProperty(MAX_HASH_PARTITION_COUNT, "100")
                        .setSystemProperty(MIN_HASH_PARTITION_COUNT_FOR_WRITE, "4")
                        .setSystemProperty(MIN_INPUT_SIZE_PER_TASK, "20MB")
                        .setSystemProperty(MIN_INPUT_ROWS_PER_TASK, "400")
                        .setSystemProperty(SCALE_WRITERS, "false")
                        .setSystemProperty(MAX_WRITER_TASK_COUNT, Integer.toString(maxWriterTaskCount))
                        .build(),
                anyTree(
                        node(TableWriterNode.class,
                                exchange(LOCAL,
                                        exchange(REMOTE,
                                                REPARTITION,
                                                OptionalInt.of(expectedPartitionCount),
                                                node(TableScanNode.class))))));
    }

    @Test
    public void testPlanWhenEstimatedPartitionCountBasedOnRowsIsMoreThanOutputSize()
    {
        @Language("SQL") String query =
                """
                SELECT count(column_a) FROM table_with_stats_a group by column_b
                """;

        // DeterminePartitionCount optimizer rule should fire and set the partitionCount to 10 for remote exchanges
        // based on rows count
        assertDistributedPlan(
                query,
                Session.builder(getPlanTester().getDefaultSession())
                        .setSystemProperty(MAX_HASH_PARTITION_COUNT, "100")
                        .setSystemProperty(MIN_HASH_PARTITION_COUNT, "4")
                        .setSystemProperty(MIN_INPUT_SIZE_PER_TASK, "20MB")
                        .setSystemProperty(MIN_INPUT_ROWS_PER_TASK, "20")
                        .build(),
                output(
                        project(
                                node(AggregationNode.class,
                                        exchange(LOCAL,
                                                exchange(REMOTE, REPARTITION, OptionalInt.of(10),
                                                        node(AggregationNode.class,
                                                                node(TableScanNode.class))))))));
    }

    @Test
    public void testFireWithTaskRetries()
    {
        @Language("SQL") String query =
                """
                SELECT count(column_a) FROM table_with_stats_a group by column_b
                """;
        assertDistributedPlan(
                query,
                Session.builder(getPlanTester().getDefaultSession())
                        .setSystemProperty(RETRY_POLICY, "task")
                        .setSystemProperty(FAULT_TOLERANT_EXECUTION_MAX_PARTITION_COUNT, "21")
                        .setSystemProperty(FAULT_TOLERANT_EXECUTION_MIN_PARTITION_COUNT, "4")
                        .setSystemProperty(MIN_INPUT_SIZE_PER_TASK, "20MB")
                        .setSystemProperty(MIN_INPUT_ROWS_PER_TASK, "400")
                        .build(),
                output(
                        project(
                                node(AggregationNode.class,
                                        exchange(LOCAL,
                                                exchange(REMOTE, REPARTITION, FIXED_HASH_DISTRIBUTION, OptionalInt.of(10),
                                                        node(AggregationNode.class,
                                                                node(TableScanNode.class))))))));
    }

    @Test
    public void testFireWithTaskRetriesMinEnforced()
    {
        @Language("SQL") String query =
                """
                SELECT count(column_a) FROM table_with_stats_a group by column_b
                """;
        assertDistributedPlan(
                query,
                Session.builder(getPlanTester().getDefaultSession())
                        .setSystemProperty(RETRY_POLICY, "task")
                        .setSystemProperty(FAULT_TOLERANT_EXECUTION_MAX_PARTITION_COUNT, "21")
                        .setSystemProperty(FAULT_TOLERANT_EXECUTION_MIN_PARTITION_COUNT, "10")
                        .setSystemProperty(MIN_INPUT_SIZE_PER_TASK, "20MB")
                        .setSystemProperty(MIN_INPUT_ROWS_PER_TASK, "400")
                        .build(),
                output(
                        project(
                                node(AggregationNode.class,
                                        exchange(LOCAL,
                                                exchange(REMOTE, REPARTITION, FIXED_HASH_DISTRIBUTION, OptionalInt.of(10),
                                                        node(AggregationNode.class,
                                                                node(TableScanNode.class))))))));
    }

    @Test
    public void testFireWithTaskRetriesMaxEnforced()
    {
        @Language("SQL") String query =
                """
                SELECT count(column_a) FROM table_with_stats_a group by column_b
                """;
        assertDistributedPlan(
                query,
                Session.builder(getPlanTester().getDefaultSession())
                        .setSystemProperty(RETRY_POLICY, "task")
                        .setSystemProperty(FAULT_TOLERANT_EXECUTION_MAX_PARTITION_COUNT, "9")
                        .setSystemProperty(FAULT_TOLERANT_EXECUTION_MIN_PARTITION_COUNT, "4")
                        .setSystemProperty(MIN_INPUT_SIZE_PER_TASK, "20MB")
                        .setSystemProperty(MIN_INPUT_ROWS_PER_TASK, "400")
                        .build(),
                output(
                        project(
                                node(AggregationNode.class,
                                        exchange(LOCAL,
                                                exchange(REMOTE, REPARTITION, FIXED_HASH_DISTRIBUTION, OptionalInt.empty(),
                                                        node(AggregationNode.class,
                                                                node(TableScanNode.class))))))));
    }

    @Test
    public void testFireWithTaskRetriesJoinHashDistribution()
    {
        @Language("SQL") String query =
                """
                SELECT a.column_a FROM table_with_stats_a as a JOIN table_with_stats_b as b ON a.column_a = b.column_a
                """;

        assertDistributedPlan(
                query,
                Session.builder(getPlanTester().getDefaultSession())
                        .setSystemProperty(RETRY_POLICY, "task")
                        .setSystemProperty(FAULT_TOLERANT_EXECUTION_MAX_PARTITION_COUNT, "50")
                        .setSystemProperty(FAULT_TOLERANT_EXECUTION_MIN_PARTITION_COUNT, "4")
                        .setSystemProperty(MIN_INPUT_SIZE_PER_TASK, "20MB")
                        .setSystemProperty(MIN_INPUT_ROWS_PER_TASK, "400")
                        .build(),
                output(
                        join(INNER, builder -> builder
                                .equiCriteria("column_a", "column_a_0")
                                .left(exchange(REMOTE, REPARTITION, FIXED_HASH_DISTRIBUTION, OptionalInt.of(10),
                                        node(FilterNode.class,
                                                tableScan("table_with_stats_a", ImmutableMap.of("column_a", "column_a")))))
                                .right(exchange(LOCAL,
                                        exchange(REMOTE, REPARTITION, FIXED_HASH_DISTRIBUTION, OptionalInt.of(10),
                                                node(DynamicFilterSourceNode.class,
                                                        tableScan("table_with_stats_b", ImmutableMap.of("column_a_0", "column_a")))))))));
    }

    @Test
    public void testFireWithTaskRetriesJoinBroadcastJoin()
    {
        @Language("SQL") String query =
                """
                SELECT a.column_a FROM table_with_stats_a as a JOIN table_with_stats_b as b ON a.column_a = b.column_a
                """;

        assertDistributedPlan(
                query,
                Session.builder(getPlanTester().getDefaultSession())
                        .setSystemProperty(RETRY_POLICY, "task")
                        .setSystemProperty(FAULT_TOLERANT_EXECUTION_MAX_PARTITION_COUNT, "50")
                        .setSystemProperty(FAULT_TOLERANT_EXECUTION_MIN_PARTITION_COUNT, "4")
                        .setSystemProperty(MIN_INPUT_SIZE_PER_TASK, "20MB")
                        .setSystemProperty(MIN_INPUT_ROWS_PER_TASK, "400")
                        .setSystemProperty(JOIN_DISTRIBUTION_TYPE, "broadcast")
                        .build(),
                output(
                        join(INNER, builder -> builder
                                .equiCriteria("column_a", "column_a_0")
                                .left(node(FilterNode.class,
                                        tableScan("table_with_stats_a", ImmutableMap.of("column_a", "column_a"))))
                                .right(exchange(LOCAL,
                                        exchange(REMOTE, REPLICATE, FIXED_BROADCAST_DISTRIBUTION, OptionalInt.empty(),
                                                node(DynamicFilterSourceNode.class,
                                                        tableScan("table_with_stats_b", ImmutableMap.of("column_a_0", "column_a")))))))));
    }

    @Test
    public void testFireWithTaskRetriesTwoPartitionedJoins()
    {
        @Language("SQL") String query =
                """
                SELECT a.column_a FROM
                   (table_with_stats_a as a JOIN table_with_stats_b as b ON a.column_a = b.column_a)
                   JOIN
                   small_table_with_stats s ON a.column_b = s.column_b
                """;

        assertDistributedPlan(
                query,
                Session.builder(getPlanTester().getDefaultSession())
                        .setSystemProperty(RETRY_POLICY, "task")
                        .setSystemProperty(FAULT_TOLERANT_EXECUTION_MAX_PARTITION_COUNT, "50")
                        .setSystemProperty(FAULT_TOLERANT_EXECUTION_MIN_PARTITION_COUNT, "4")
                        .setSystemProperty(MIN_INPUT_SIZE_PER_TASK, "20MB")
                        .setSystemProperty(MIN_INPUT_ROWS_PER_TASK, "400")
                        .setSystemProperty(JOIN_DISTRIBUTION_TYPE, "partitioned") // enforce partitioned joins
                        .setSystemProperty(JOIN_REORDERING_STRATEGY, "none") // keep syntactic order
                        .build(),
                output(
                        join(INNER, builder -> builder
                                .equiCriteria("column_b", "column_b_3")
                                .left(exchange(REMOTE, REPARTITION, FIXED_HASH_DISTRIBUTION, OptionalInt.of(15),
                                        join(INNER, builder2 -> builder2
                                                .equiCriteria("column_a", "column_a_0")
                                                .left(exchange(REMOTE, REPARTITION, FIXED_HASH_DISTRIBUTION, OptionalInt.of(15),
                                                        node(FilterNode.class,
                                                                tableScan("table_with_stats_a", ImmutableMap.of("column_a", "column_a", "column_b", "column_b")))))
                                                .right(exchange(LOCAL,
                                                        exchange(REMOTE, REPARTITION, FIXED_HASH_DISTRIBUTION, OptionalInt.of(15),
                                                                node(DynamicFilterSourceNode.class,
                                                                        tableScan("table_with_stats_b", ImmutableMap.of("column_a_0", "column_a")))))))))
                                .right(exchange(LOCAL,
                                        exchange(REMOTE, REPARTITION, FIXED_HASH_DISTRIBUTION, OptionalInt.of(15),
                                                node(DynamicFilterSourceNode.class,
                                                        tableScan("small_table_with_stats", ImmutableMap.of("column_b_3", "column_b")))))))));
    }

    @Test
    public void testFireWithTaskRetriesTwoBroadcastJoins()
    {
        @Language("SQL") String query =
                """
                SELECT a.column_a FROM
                   (table_with_stats_a as a JOIN table_with_stats_b as b ON a.column_a = b.column_a)
                   JOIN
                   small_table_with_stats s ON a.column_b = s.column_b
                """;

        assertDistributedPlan(
                query,
                Session.builder(getPlanTester().getDefaultSession())
                        .setSystemProperty(FAULT_TOLERANT_EXECUTION_MAX_PARTITION_COUNT, "50")
                        .setSystemProperty(FAULT_TOLERANT_EXECUTION_MIN_PARTITION_COUNT, "4")
                        .setSystemProperty(MIN_INPUT_SIZE_PER_TASK, "20MB")
                        .setSystemProperty(MIN_INPUT_ROWS_PER_TASK, "400")
                        .setSystemProperty(JOIN_DISTRIBUTION_TYPE, "broadcast") // enforce broadcast joins
                        .setSystemProperty(JOIN_REORDERING_STRATEGY, "none") // keep syntactic order
                        .build(),
                output(
                        join(INNER, builder -> builder
                                .equiCriteria("column_b", "column_b_3")
                                .left(join(INNER, builder2 -> builder2
                                        .equiCriteria("column_a", "column_a_0")
                                        .left(node(FilterNode.class,
                                                tableScan("table_with_stats_a", ImmutableMap.of("column_a", "column_a", "column_b", "column_b"))))
                                        .right(exchange(LOCAL,
                                                exchange(REMOTE,
                                                        REPLICATE,
                                                        FIXED_BROADCAST_DISTRIBUTION,
                                                        OptionalInt.empty(),
                                                        tableScan("table_with_stats_b", ImmutableMap.of("column_a_0", "column_a")))))))
                                .right(exchange(LOCAL,
                                        exchange(REMOTE,
                                                REPLICATE,
                                                FIXED_BROADCAST_DISTRIBUTION,
                                                OptionalInt.empty(),
                                                tableScan("small_table_with_stats", ImmutableMap.of("column_b_3", "column_b"))))))));
    }

    @Test
    public void testFireWithTaskRetriesBroadcastJoinOverPartitionedJoin()
    {
        @Language("SQL") String query =
                """
                SELECT a.column_a FROM
                   (table_with_stats_a as a JOIN table_with_stats_b as b ON a.column_a = b.column_a)
                   JOIN
                   small_table_with_stats s ON a.column_b = s.column_b
                """;

        assertDistributedPlan(
                query,
                Session.builder(getPlanTester().getDefaultSession())
                        .setSystemProperty(RETRY_POLICY, "task")
                        .setSystemProperty(FAULT_TOLERANT_EXECUTION_MAX_PARTITION_COUNT, "50")
                        .setSystemProperty(FAULT_TOLERANT_EXECUTION_MIN_PARTITION_COUNT, "4")
                        .setSystemProperty(MIN_INPUT_SIZE_PER_TASK, "20MB")
                        .setSystemProperty(MIN_INPUT_ROWS_PER_TASK, "400")
                        .setSystemProperty(JOIN_REORDERING_STRATEGY, "none") // keep syntactic order
                        .build(),
                output(
                        join(INNER, builder -> builder
                                .equiCriteria("column_b", "column_b_3")
                                .left(join(INNER, builder2 -> builder2
                                        .equiCriteria("column_a", "column_a_0")
                                        .left(exchange(REMOTE, REPARTITION, FIXED_HASH_DISTRIBUTION, OptionalInt.of(15),
                                                node(FilterNode.class,
                                                        tableScan("table_with_stats_a", ImmutableMap.of("column_a", "column_a", "column_b", "column_b")))))
                                        .right(exchange(LOCAL,
                                                exchange(REMOTE, REPARTITION, FIXED_HASH_DISTRIBUTION, OptionalInt.of(15),
                                                        node(DynamicFilterSourceNode.class,
                                                                tableScan("table_with_stats_b", ImmutableMap.of("column_a_0", "column_a"))))))))
                                .right(exchange(LOCAL,
                                        exchange(REMOTE, REPLICATE, FIXED_BROADCAST_DISTRIBUTION, OptionalInt.empty(),
                                                node(DynamicFilterSourceNode.class,
                                                        tableScan("small_table_with_stats", ImmutableMap.of("column_b_3", "column_b")))))))));
    }

    @Test
    public void testFireWithTaskRetriesArbitraryExchangeOverHashDistributedStage()
    {
        @Language("SQL") String query =
                """
                SELECT j.column_a FROM
                   ((SELECT a.column_a, a.column_b FROM table_with_stats_a as a JOIN table_with_stats_b as b ON a.column_a = b.column_a) UNION ALL SELECT * FROM small_table_with_stats s) j
                   JOIN
                   small_table_with_stats s2 ON j.column_b = s2.column_b
                """;

        assertDistributedPlan(
                query,
                Session.builder(getPlanTester().getDefaultSession())
                        .setSystemProperty(RETRY_POLICY, "task")
                        .setSystemProperty(FAULT_TOLERANT_EXECUTION_MAX_PARTITION_COUNT, "50")
                        .setSystemProperty(FAULT_TOLERANT_EXECUTION_MIN_PARTITION_COUNT, "4")
                        .setSystemProperty(MIN_INPUT_SIZE_PER_TASK, "20MB")
                        .setSystemProperty(MIN_INPUT_ROWS_PER_TASK, "400")
                        .setSystemProperty(JOIN_REORDERING_STRATEGY, "none") // keep syntactic order
                        .build(),
                output(
                        join(INNER, builder -> builder
                                .ignoreEquiCriteria() // criteria uses new symbols output by exchange left exchange which cannot be expressed in plan matcher
                                .left(exchange(
                                        REMOTE,
                                        REPARTITION,
                                        FIXED_ARBITRARY_DISTRIBUTION,
                                        OptionalInt.empty(),
                                        join(INNER, builder2 -> builder2
                                                .equiCriteria("column_a_0", "column_a_2")
                                                .left(exchange(REMOTE, REPARTITION, FIXED_HASH_DISTRIBUTION, OptionalInt.of(15),
                                                        node(FilterNode.class,
                                                                tableScan("table_with_stats_a", ImmutableMap.of("column_a_0", "column_a", "column_b_1", "column_b")))))
                                                .right(exchange(LOCAL,
                                                        exchange(REMOTE, REPARTITION, FIXED_HASH_DISTRIBUTION, OptionalInt.of(15),
                                                                node(DynamicFilterSourceNode.class,
                                                                        tableScan("table_with_stats_b", ImmutableMap.of("column_a_2", "column_a"))))))),
                                        node(FilterNode.class,
                                                tableScan("small_table_with_stats", ImmutableMap.of("column_a_4", "column_a", "column_b_5", "column_b")))))

                                .right(exchange(LOCAL,
                                        exchange(REMOTE, REPLICATE, FIXED_BROADCAST_DISTRIBUTION, OptionalInt.empty(),
                                                node(DynamicFilterSourceNode.class,
                                                        tableScan("small_table_with_stats", ImmutableMap.of("column_b_7", "column_b")))))))));
    }

    @Test
    public void testSpooledGroupByPartitionCountScaling()
    {
        // Projecting only count(column_b) produces 4M BIGINT rows (~36 MB < 128 MB), so scaling to 8 partitions
        // is driven strictly by MIN_SPOOLED_OUTPUT_ROWS_PER_TASK (4M / 500k = 8).
        @Language("SQL") String query =
                """
                SELECT count(column_b) FROM large_table_with_stats_a GROUP BY column_a
                """;

        Session baseSession = spooledSizingBaseSession();

        // Without protocol spooling, 2 GB / 4M rows is capped at 4 partitions
        assertDistributedPlan(
                query,
                baseSession,
                output(
                        project(
                                node(AggregationNode.class,
                                        exchange(LOCAL,
                                                exchange(REMOTE, REPARTITION, OptionalInt.of(4),
                                                        node(AggregationNode.class,
                                                                node(TableScanNode.class))))))));

        // With protocol spooling, 4M output rows scale to 8 partitions (500k rows per task)
        assertDistributedPlan(
                query,
                spooled(baseSession),
                output(
                        project(
                                node(AggregationNode.class,
                                        exchange(LOCAL,
                                                exchange(REMOTE, REPARTITION, OptionalInt.of(8),
                                                        node(AggregationNode.class,
                                                                node(TableScanNode.class))))))));

        // Under retry_policy=TASK, hash-partitioned root stages also scale by spooled output
        Session taskRetrySession = Session.builder(baseSession)
                .setSystemProperty(RETRY_POLICY, "task")
                .setSystemProperty(FAULT_TOLERANT_EXECUTION_MAX_PARTITION_COUNT, "50")
                .setSystemProperty(FAULT_TOLERANT_EXECUTION_MIN_PARTITION_COUNT, "4")
                .build();
        assertDistributedPlan(
                query,
                taskRetrySession,
                output(
                        project(
                                node(AggregationNode.class,
                                        exchange(LOCAL,
                                                exchange(REMOTE, REPARTITION, OptionalInt.of(4),
                                                        node(AggregationNode.class,
                                                                node(TableScanNode.class))))))));
        assertDistributedPlan(
                query,
                spooled(taskRetrySession),
                output(
                        project(
                                node(AggregationNode.class,
                                        exchange(LOCAL,
                                                exchange(REMOTE, REPARTITION, OptionalInt.of(8),
                                                        node(AggregationNode.class,
                                                                node(TableScanNode.class))))))));
    }

    @Test
    public void testSpooledGroupBySmallOutputRemainsCompact()
    {
        @Language("SQL") String query =
                """
                SELECT column_a, count(column_b) FROM low_ndv_large_table_with_stats GROUP BY column_a
                """;

        // With min_hash_partition_count = 1 and query_max_memory_per_node = 1GB, 2 GB input requires 4 partitions
        // while 10 output rows only require 1; spooled sizing raises partition count via max(...) rather than replacing 4 with 1.
        Session session = Session.builder(spooledSizingBaseSession())
                .setSystemProperty(MIN_HASH_PARTITION_COUNT, "1")
                .build();
        assertDistributedPlan(
                query,
                spooled(session),
                output(
                        node(AggregationNode.class,
                                exchange(LOCAL,
                                        exchange(REMOTE, REPARTITION, OptionalInt.of(4),
                                                node(AggregationNode.class,
                                                        node(TableScanNode.class)))))));
    }

    @Test
    public void testSpooledGroupByUnknownOutputStatsKeepsInputBasedCount()
    {
        @Language("SQL") String query =
                """
                SELECT column_a, count(column_b) FROM unknown_ndv_large_table_with_stats GROUP BY column_a
                """;

        Session baseSession = spooledSizingBaseSession();

        // Without NDV on the grouping key, output stats are unknown; keep the input-based count (40 from 20 GB * 2 / 1 GB)
        // instead of returning empty and dropping the partition-count cap entirely.
        assertDistributedPlan(
                query,
                baseSession,
                output(
                        node(AggregationNode.class,
                                exchange(LOCAL,
                                        exchange(REMOTE, REPARTITION, OptionalInt.of(40),
                                                node(AggregationNode.class,
                                                        node(TableScanNode.class)))))));

        assertDistributedPlan(
                query,
                spooled(baseSession),
                output(
                        node(AggregationNode.class,
                                exchange(LOCAL,
                                        exchange(REMOTE, REPARTITION, OptionalInt.of(40),
                                                node(AggregationNode.class,
                                                        node(TableScanNode.class)))))));
    }

    @Test
    public void testSpooledJoinPartitionCountScaling()
    {
        @Language("SQL") String query =
                """
                SELECT a.column_a, b.column_b
                FROM large_table_with_stats_a a
                JOIN large_table_with_stats_b b ON a.column_a = b.column_a
                """;

        Session baseSession = Session.builder(spooledSizingBaseSession())
                .setSystemProperty(JOIN_DISTRIBUTION_TYPE, "partitioned")
                .setSystemProperty(JOIN_REORDERING_STRATEGY, "none")
                .build();

        // Without protocol spooling, capped at 6 partitions (3 GB input * 2 / 1 GB query_max_memory_per_node)
        assertDistributedPlan(
                query,
                baseSession,
                output(
                        join(INNER, builder -> builder
                                .equiCriteria("column_a", "column_a_0")
                                .left(exchange(REMOTE, REPARTITION, OptionalInt.of(6),
                                        node(FilterNode.class,
                                                tableScan("large_table_with_stats_a", ImmutableMap.of("column_a", "column_a")))))
                                .right(exchange(LOCAL,
                                        exchange(REMOTE,
                                                REPARTITION,
                                                OptionalInt.of(6),
                                                tableScan("large_table_with_stats_b", ImmutableMap.of("column_a_0", "column_a", "column_b_1", "column_b"))))))));

        // With protocol spooling, 2 GB / 4M rows output scales to 16 partitions (size-driven: 2 GB / 128 MB = 16 > 4M / 500k = 8)
        assertDistributedPlan(
                query,
                spooled(baseSession),
                output(
                        join(INNER, builder -> builder
                                .equiCriteria("column_a", "column_a_0")
                                .left(exchange(REMOTE, REPARTITION, OptionalInt.of(16),
                                        node(FilterNode.class,
                                                tableScan("large_table_with_stats_a", ImmutableMap.of("column_a", "column_a")))))
                                .right(exchange(LOCAL,
                                        exchange(REMOTE,
                                                REPARTITION,
                                                OptionalInt.of(16),
                                                tableScan("large_table_with_stats_b", ImmutableMap.of("column_a_0", "column_a", "column_b_1", "column_b"))))))));
    }

    @Test
    public void testSpooledCrossCatalogUnionPartitionCountScaling()
    {
        @Language("SQL") String query =
                """
                SELECT column_a FROM large_table_with_stats_a
                UNION ALL
                SELECT column_a FROM mock_second.default.large_table_with_stats_b
                """;

        // Cross-catalog spooled UNION ALL runs on FIXED_ARBITRARY_DISTRIBUTION (8M rows / 2 GB -> 16 partitions)
        assertDistributedPlan(
                query,
                spooled(spooledSizingBaseSession()),
                output(
                        exchange(REMOTE,
                                REPARTITION,
                                FIXED_ARBITRARY_DISTRIBUTION,
                                OptionalInt.of(16),
                                node(TableScanNode.class),
                                node(TableScanNode.class))));
    }

    @Test
    public void testSpooledOrderedQueryDoesNotScaleUpstreamExchange()
    {
        @Language("SQL") String query =
                """
                SELECT column_a, count(column_b) FROM large_table_with_stats_a GROUP BY column_a ORDER BY column_a
                """;

        // Root stage is REMOTE GATHER (single node), so spooling scaling does not apply to upstream hash exchange
        assertDistributedPlan(
                query,
                spooled(spooledSizingBaseSession()),
                output(
                        exchange(REMOTE, GATHER, OptionalInt.empty(),
                                exchange(LOCAL,
                                        node(SortNode.class,
                                                exchange(REMOTE, REPARTITION, OptionalInt.of(4),
                                                        node(AggregationNode.class,
                                                                exchange(LOCAL,
                                                                        exchange(REMOTE, REPARTITION, OptionalInt.of(4),
                                                                                node(AggregationNode.class,
                                                                                        node(TableScanNode.class)))))))))));
    }

    private Session spooledSizingBaseSession()
    {
        return Session.builder(getPlanTester().getDefaultSession())
                .setSystemProperty(MAX_HASH_PARTITION_COUNT, "100")
                .setSystemProperty(MIN_HASH_PARTITION_COUNT, "4")
                .setSystemProperty(MIN_INPUT_SIZE_PER_TASK, "5GB")
                .setSystemProperty(MIN_INPUT_ROWS_PER_TASK, "10000000")
                .setSystemProperty(QUERY_MAX_MEMORY_PER_NODE, "1GB")
                .build();
    }

    private static Session spooled(Session session)
    {
        return Session.builder(session)
                .setQueryDataEncoding(Optional.of("json+zstd"))
                .build();
    }
}
