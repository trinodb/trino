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
package io.trino.execution;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ImmutableSet;
import io.trino.Session;
import io.trino.connector.MockConnectorColumnHandle;
import io.trino.connector.MockConnectorFactory;
import io.trino.connector.MockConnectorPlugin;
import io.trino.connector.MockConnectorTableHandle;
import io.trino.spi.connector.BucketFunction;
import io.trino.spi.connector.ColumnHandle;
import io.trino.spi.connector.ColumnMetadata;
import io.trino.spi.connector.ConnectorBucketNodeMap;
import io.trino.spi.connector.ConnectorNodePartitioningProvider;
import io.trino.spi.connector.ConnectorPartitioningHandle;
import io.trino.spi.connector.ConnectorSession;
import io.trino.spi.connector.ConnectorSplit;
import io.trino.spi.connector.ConnectorSplitSource;
import io.trino.spi.connector.ConnectorTablePartitioning;
import io.trino.spi.connector.ConnectorTableProperties;
import io.trino.spi.connector.ConnectorTransactionHandle;
import io.trino.spi.connector.DynamicFilterSnapshot;
import io.trino.spi.connector.FixedSplitSource;
import io.trino.spi.connector.SchemaTableName;
import io.trino.spi.predicate.Domain;
import io.trino.spi.predicate.TupleDomain;
import io.trino.spi.type.Type;
import io.trino.testing.AbstractTestQueryFramework;
import io.trino.testing.DistributedQueryRunner;
import io.trino.testing.QueryRunner;
import io.trino.testing.QueryRunner.MaterializedResultWithPlan;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.function.ToIntFunction;

import static io.trino.SystemSessionProperties.JOIN_DISTRIBUTION_TYPE;
import static io.trino.SystemSessionProperties.JOIN_REORDERING_STRATEGY;
import static io.trino.SystemSessionProperties.MAX_HASH_PARTITION_COUNT;
import static io.trino.SystemSessionProperties.MIN_HASH_PARTITION_COUNT;
import static io.trino.SystemSessionProperties.TABLE_SCAN_NODE_PARTITIONING_MIN_BUCKET_TO_TASK_RATIO;
import static io.trino.connector.MockConnector.MockConnectorSplit.MOCK_CONNECTOR_SPLIT;
import static io.trino.spi.connector.ConnectorBucketNodeMap.createBucketNodeMap;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.testing.TestingSession.testSessionBuilder;
import static java.util.concurrent.TimeUnit.SECONDS;
import static org.assertj.core.api.Assertions.assertThat;

final class TestStageScheduler
        extends AbstractTestQueryFramework
{
    private static final String MOCK_CATALOG = "mock";
    private static final String TABLE_NAME = "test_table";
    private static final SchemaTableName SCHEMA_TABLE_NAME = new SchemaTableName("default", TABLE_NAME);
    private static final ConnectorPartitioningHandle PARTITIONING_HANDLE = new TestPartitionHandle();
    private static final SchemaTableName DELAYED_BUCKETED_TABLE = new SchemaTableName("default", "delayed_bucketed_table");
    private static final SchemaTableName PROBE_TABLE = new SchemaTableName("default", "probe_table");
    private static final SchemaTableName REMOTE_PROBE_TABLE = new SchemaTableName("default", "remote_probe_table");
    private static final SchemaTableName BUILD_TABLE = new SchemaTableName("default", "build_table");
    private static final SchemaTableName BUCKETED_PROBE_TABLE = new SchemaTableName("default", "bucketed_probe_table");
    private static final SchemaTableName COLOCATED_PROBE_TABLE = new SchemaTableName("default", "colocated_probe_table");
    private static final SchemaTableName SHARED_FILTER_PROBE_TABLE = new SchemaTableName("default", "shared_filter_probe_table");
    private static final Set<SchemaTableName> BUCKETED_TABLES = ImmutableSet.of(SCHEMA_TABLE_NAME, DELAYED_BUCKETED_TABLE, BUCKETED_PROBE_TABLE, COLOCATED_PROBE_TABLE, SHARED_FILTER_PROBE_TABLE);
    private static final ColumnHandle KEY_COLUMN_HANDLE = new MockConnectorColumnHandle("key", BIGINT);
    private static final ColumnHandle VALUE_COLUMN_HANDLE = new MockConnectorColumnHandle("value", BIGINT);

    private final CompletableFuture<DynamicFilterSnapshot> probeDynamicFilterSnapshot = new CompletableFuture<>();
    private final CompletableFuture<DynamicFilterSnapshot> bucketedProbeDynamicFilterSnapshot = new CompletableFuture<>();
    private final CompletableFuture<DynamicFilterSnapshot> colocatedProbeDynamicFilterSnapshot = new CompletableFuture<>();
    private final CompletableFuture<DynamicFilterSnapshot> remoteProbeDynamicFilterSnapshot = new CompletableFuture<>();
    private final CompletableFuture<DynamicFilterSnapshot> sharedFilterProbeDynamicFilterSnapshot = new CompletableFuture<>();

    @Override
    protected QueryRunner createQueryRunner()
            throws Exception
    {
        QueryRunner queryRunner = DistributedQueryRunner.builder(
                        testSessionBuilder()
                                .setCatalog(MOCK_CATALOG)
                                .setSchema("default")
                                .build())
                .setWorkerCount(2)
                .build();

        queryRunner.installPlugin(
                new MockConnectorPlugin(
                        MockConnectorFactory.builder()
                                .withGetColumns(_ -> ImmutableList.of(
                                        new ColumnMetadata("key", BIGINT),
                                        new ColumnMetadata("value", BIGINT)))
                                .withGetTableProperties((_, tableHandle) -> {
                                    if (BUCKETED_TABLES.contains(((MockConnectorTableHandle) tableHandle).getTableName())) {
                                        return new ConnectorTableProperties(
                                                TupleDomain.all(),
                                                Optional.of(new ConnectorTablePartitioning(PARTITIONING_HANDLE, ImmutableList.of(KEY_COLUMN_HANDLE), true)),
                                                Optional.empty(),
                                                ImmutableList.of());
                                    }
                                    return new ConnectorTableProperties();
                                })
                                .withPartitionProvider(new TestPartitioningProvider())
                                .withData(schemaTableName -> {
                                    if (BUCKETED_TABLES.contains(schemaTableName)) {
                                        ImmutableList.Builder<List<?>> rows = ImmutableList.builder();
                                        for (int i = 0; i < 25; i++) {
                                            rows.add(ImmutableList.of((long) (i % 5), (long) i));
                                        }
                                        return rows.build();
                                    }
                                    if (schemaTableName.equals(PROBE_TABLE) || schemaTableName.equals(REMOTE_PROBE_TABLE)) {
                                        ImmutableList.Builder<List<?>> rows = ImmutableList.builder();
                                        for (int i = 0; i < 5; i++) {
                                            rows.add(ImmutableList.of((long) i, (long) i));
                                        }
                                        return rows.build();
                                    }
                                    if (schemaTableName.equals(BUILD_TABLE)) {
                                        return ImmutableList.of(ImmutableList.of(1L, 1L), ImmutableList.of(3L, 3L));
                                    }
                                    return ImmutableList.of();
                                })
                                .withSplitSources(this::createSplitSource)
                                .build()));
        queryRunner.createCatalog(MOCK_CATALOG, "mock", ImmutableMap.of());
        return queryRunner;
    }

    @Test
    void testTaskCountMatchesPartitionCount()
    {
        Session session = Session.builder(getSession())
                .setSystemProperty(MAX_HASH_PARTITION_COUNT, "1")
                .setSystemProperty(MIN_HASH_PARTITION_COUNT, "1")
                .setSystemProperty(TABLE_SCAN_NODE_PARTITIONING_MIN_BUCKET_TO_TASK_RATIO, "0")
                .build();

        DistributedQueryRunner queryRunner = getDistributedQueryRunner();

        MaterializedResultWithPlan result = queryRunner.executeWithPlan(session, "SELECT count(*) FROM mock.default.test_table GROUP BY key");

        assertThat(result.result().getMaterializedRows())
                .hasSize(5)
                .allMatch(row -> (long) row.getField(0) == 5);

        QueryInfo queryInfo = queryRunner.getCoordinator()
                .getQueryManager()
                .getFullQueryInfo(result.queryId());
        List<StageInfo> stages = StagesInfo.getAllStages(queryInfo.getStages());
        StageInfo partitionedStage = stages.stream()
                .filter(stage -> stage.plan() != null && stage.plan().fragment().getPartitioning().getConnectorHandle() instanceof TestPartitionHandle)
                .findFirst()
                .orElseThrow(() -> new AssertionError("No stage with connector partitioning found"));

        assertThat(partitionedStage.tasks()).hasSize(1);
    }

    @Test
    void testDynamicFilterFromFixedSourceStageDuringSplitEnumeration()
    {
        assertThat(computeScalar(
                joinSession("PARTITIONED"),
                "SELECT count(*) FROM delayed_bucketed_table t JOIN probe_table p ON t.key = p.key JOIN build_table b ON t.key = b.key AND p.value = b.value"))
                .isEqualTo(10L);

        assertThat(probeDynamicFilterSnapshot.join()).isEqualTo(new DynamicFilterSnapshot(
                TupleDomain.withColumnDomains(ImmutableMap.of(
                        KEY_COLUMN_HANDLE, Domain.multipleValues(BIGINT, ImmutableList.of(1L, 3L)),
                        VALUE_COLUMN_HANDLE, Domain.multipleValues(BIGINT, ImmutableList.of(1L, 3L)))),
                true));
    }

    @Test
    void testBroadcastDynamicFilterInFixedSourceStageDuringSplitEnumeration()
    {
        assertThat(computeScalar(joinSession("BROADCAST"), "SELECT count(*) FROM bucketed_probe_table t JOIN build_table b ON t.value = b.value"))
                .isEqualTo(2L);

        assertThat(bucketedProbeDynamicFilterSnapshot.join()).isEqualTo(new DynamicFilterSnapshot(
                TupleDomain.withColumnDomains(ImmutableMap.of(VALUE_COLUMN_HANDLE, Domain.multipleValues(BIGINT, ImmutableList.of(1L, 3L)))),
                true));
    }

    @Test
    void testBroadcastDynamicFilterConsumedInsideAndOutsideFixedSourceStage()
    {
        assertThat(computeScalar(
                joinSession("BROADCAST"),
                "SELECT count(*) FROM shared_filter_probe_table t JOIN remote_probe_table p ON t.value = p.value JOIN build_table b ON t.value = b.value"))
                .isEqualTo(2L);

        assertThat(sharedFilterProbeDynamicFilterSnapshot.join()).isEqualTo(new DynamicFilterSnapshot(
                TupleDomain.withColumnDomains(ImmutableMap.of(VALUE_COLUMN_HANDLE, Domain.multipleValues(BIGINT, ImmutableList.of(1L, 3L)))),
                true));
        assertThat(remoteProbeDynamicFilterSnapshot.join()).isEqualTo(new DynamicFilterSnapshot(
                TupleDomain.withColumnDomains(ImmutableMap.of(VALUE_COLUMN_HANDLE, Domain.multipleValues(BIGINT, ImmutableList.of(1L, 3L)))),
                true));
    }

    @Test
    void testColocatedDynamicFilterInFixedSourceStageDuringSplitEnumeration()
    {
        assertThat(computeScalar(joinSession("PARTITIONED"), "SELECT count(*) FROM colocated_probe_table t JOIN test_table b ON t.key = b.key WHERE b.value IN (1, 3)"))
                .isEqualTo(10L);

        assertThat(colocatedProbeDynamicFilterSnapshot.join()).isEqualTo(new DynamicFilterSnapshot(
                TupleDomain.withColumnDomains(ImmutableMap.of(KEY_COLUMN_HANDLE, Domain.multipleValues(BIGINT, ImmutableList.of(1L, 3L)))),
                true));
    }

    private Session joinSession(String joinDistributionType)
    {
        return Session.builder(getSession())
                .setSystemProperty(JOIN_DISTRIBUTION_TYPE, joinDistributionType)
                .setSystemProperty(JOIN_REORDERING_STRATEGY, "NONE")
                .setSystemProperty(TABLE_SCAN_NODE_PARTITIONING_MIN_BUCKET_TO_TASK_RATIO, "0")
                .build();
    }

    private Optional<ConnectorSplitSource> createSplitSource(SchemaTableName tableName)
    {
        // Bucketed table splits are enumerated only after the probe table split source runs
        if (tableName.equals(DELAYED_BUCKETED_TABLE)) {
            return Optional.of(new FixedSplitSource(MOCK_CONNECTOR_SPLIT)
            {
                @Override
                public CompletableFuture<List<ConnectorSplit>> getNextBatch(int maxSize, DynamicFilterSnapshot dynamicFilterSnapshot)
                {
                    return probeDynamicFilterSnapshot.thenCompose(_ -> super.getNextBatch(maxSize, dynamicFilterSnapshot));
                }
            });
        }
        if (tableName.equals(PROBE_TABLE)) {
            return Optional.of(dynamicFilterRecordingSplitSource(probeDynamicFilterSnapshot));
        }
        if (tableName.equals(BUCKETED_PROBE_TABLE)) {
            return Optional.of(dynamicFilterRecordingSplitSource(bucketedProbeDynamicFilterSnapshot));
        }
        if (tableName.equals(REMOTE_PROBE_TABLE)) {
            return Optional.of(dynamicFilterRecordingSplitSource(remoteProbeDynamicFilterSnapshot));
        }
        if (tableName.equals(COLOCATED_PROBE_TABLE)) {
            return Optional.of(dynamicFilterRecordingSplitSource(colocatedProbeDynamicFilterSnapshot));
        }
        if (tableName.equals(SHARED_FILTER_PROBE_TABLE)) {
            return Optional.of(dynamicFilterRecordingSplitSource(sharedFilterProbeDynamicFilterSnapshot));
        }
        return Optional.empty();
    }

    private static ConnectorSplitSource dynamicFilterRecordingSplitSource(CompletableFuture<DynamicFilterSnapshot> firstBatchDynamicFilter)
    {
        return new FixedSplitSource(MOCK_CONNECTOR_SPLIT)
        {
            @Override
            public CompletableFuture<List<ConnectorSplit>> getNextBatch(int maxSize, DynamicFilterSnapshot dynamicFilterSnapshot)
            {
                firstBatchDynamicFilter.complete(dynamicFilterSnapshot);
                return super.getNextBatch(maxSize, dynamicFilterSnapshot);
            }

            @Override
            public long getRequestedDynamicFilterWaitTimeoutMillis()
            {
                return SECONDS.toMillis(10);
            }
        };
    }

    public record TestPartitionHandle()
            implements ConnectorPartitioningHandle {}

    private static class TestPartitioningProvider
            implements ConnectorNodePartitioningProvider
    {
        @Override
        public Optional<ConnectorBucketNodeMap> getBucketNodeMapping(
                ConnectorTransactionHandle transactionHandle,
                ConnectorSession session,
                ConnectorPartitioningHandle partitioningHandle)
        {
            if (partitioningHandle.equals(PARTITIONING_HANDLE)) {
                return Optional.of(createBucketNodeMap(1));
            }
            throw new IllegalArgumentException("Unknown partitioning handle: " + partitioningHandle);
        }

        @Override
        public ToIntFunction<ConnectorSplit> getSplitBucketFunction(
                ConnectorTransactionHandle transactionHandle,
                ConnectorSession session,
                ConnectorPartitioningHandle partitioningHandle,
                int bucketCount)
        {
            return _ -> 0;
        }

        @Override
        public BucketFunction getBucketFunction(
                ConnectorTransactionHandle transactionHandle,
                ConnectorSession session,
                ConnectorPartitioningHandle partitioningHandle,
                List<Type> partitionChannelTypes,
                int bucketCount)
        {
            return (_, _) -> 0;
        }
    }
}
