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
package io.trino.plugin.hive;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ImmutableSet;
import io.airlift.slice.Slice;
import io.airlift.slice.Slices;
import io.airlift.stats.CounterStat;
import io.airlift.units.DataSize;
import io.trino.filesystem.Location;
import io.trino.filesystem.TrinoFileSystem;
import io.trino.filesystem.cache.NoopSplitAffinityProvider;
import io.trino.filesystem.memory.MemoryFileSystemFactory;
import io.trino.metastore.Column;
import io.trino.metastore.HivePartition;
import io.trino.metastore.Partition;
import io.trino.metastore.Table;
import io.trino.plugin.hive.HiveColumnHandle.ColumnType;
import io.trino.plugin.hive.fs.DirectoryLister;
import io.trino.plugin.hive.fs.TrinoFileStatusRemoteIterator;
import io.trino.plugin.hive.metastore.SemiTransactionalHiveMetastore;
import io.trino.plugin.hive.metastore.file.FileHiveMetastore;
import io.trino.plugin.hive.metastore.file.FileHiveMetastoreConfig;
import io.trino.spi.NodeVersion;
import io.trino.spi.connector.ColumnHandle;
import io.trino.spi.connector.ConnectorExpressionEvaluator;
import io.trino.spi.connector.ConnectorSplit;
import io.trino.spi.connector.ConnectorSplitSource;
import io.trino.spi.connector.Constraint;
import io.trino.spi.connector.DynamicFilterSnapshot;
import io.trino.spi.connector.SchemaTableName;
import io.trino.spi.predicate.Domain;
import io.trino.spi.predicate.NullableValue;
import io.trino.spi.predicate.TupleDomain;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;
import org.junit.jupiter.api.Timeout;

import java.io.OutputStream;
import java.util.ArrayList;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Future;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.IntConsumer;
import java.util.stream.IntStream;

import static com.google.common.collect.ImmutableList.toImmutableList;
import static com.google.common.collect.ImmutableMap.toImmutableMap;
import static com.google.common.collect.Iterators.peekingIterator;
import static com.google.common.util.concurrent.MoreExecutors.directExecutor;
import static io.airlift.concurrent.MoreFutures.getFutureValue;
import static io.airlift.concurrent.Threads.daemonThreadsNamed;
import static io.airlift.slice.Slices.utf8Slice;
import static io.airlift.units.DataSize.Unit.MEGABYTE;
import static io.trino.metastore.HiveType.HIVE_INT;
import static io.trino.metastore.HiveType.HIVE_STRING;
import static io.trino.plugin.hive.HiveColumnHandle.createBaseColumn;
import static io.trino.plugin.hive.HiveStorageFormat.ORC;
import static io.trino.plugin.hive.HiveTestUtils.SESSION;
import static io.trino.plugin.hive.TableType.EXTERNAL_TABLE;
import static io.trino.plugin.hive.acid.AcidTransaction.NO_ACID_TRANSACTION;
import static io.trino.spi.type.IntegerType.INTEGER;
import static io.trino.spi.type.VarcharType.VARCHAR;
import static io.trino.type.InternalTypeManager.TESTING_TYPE_MANAGER;
import static java.util.concurrent.Executors.newCachedThreadPool;
import static java.util.concurrent.Executors.newSingleThreadScheduledExecutor;
import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.TestInstance.Lifecycle.PER_CLASS;

@TestInstance(PER_CLASS)
public class TestHiveSplitManagerPartitionBatching
{
    private static final String SCHEMA = "test_schema";
    private static final String TABLE_NAME = "test_table";
    private static final SchemaTableName SCHEMA_TABLE_NAME = new SchemaTableName(SCHEMA, TABLE_NAME);
    private static final String TABLE_LOCATION = "memory:///warehouse/test_table";

    private static final Column DATA_COLUMN = new Column("a", HIVE_INT, Optional.empty(), ImmutableMap.of());
    private static final Column PARTITION_COLUMN = new Column("ds", HIVE_STRING, Optional.empty(), ImmutableMap.of());
    private static final HiveColumnHandle DATA_COLUMN_HANDLE = createBaseColumn("a", 0, HIVE_INT, INTEGER, ColumnType.REGULAR, Optional.empty());
    private static final HiveColumnHandle PARTITION_COLUMN_HANDLE = createBaseColumn("ds", 1, HIVE_STRING, VARCHAR, ColumnType.PARTITION_KEY, Optional.empty());

    private final ExecutorService executor = newCachedThreadPool(daemonThreadsNamed(getClass().getSimpleName() + "-%s"));
    private final ScheduledExecutorService heartbeatExecutor = newSingleThreadScheduledExecutor(daemonThreadsNamed(getClass().getSimpleName() + "-heartbeat-%s"));

    @AfterAll
    public void tearDown()
    {
        executor.shutdownNow();
        heartbeatExecutor.shutdownNow();
    }

    @Test
    public void testSparseSelectiveDynamicFilterBatchesAfterPruning()
    {
        List<HivePartition> allPartitions = createPartitions(100);
        TupleDomain<ColumnHandle> everyTenthFilter = partitionValuesFilter(
                IntStream.iterate(0, i -> i < 100, i -> i + 10)
                        .mapToObj(Integer::toString)
                        .collect(toImmutableList()));

        // min=2, max=10 with 10 spread matches across 100 partitions:
        // produces 3 RPCs of sizes [2, 4, 4] instead of 10 sparse 1-partition RPCs
        CountingHiveMetastore smallBatchMetastore = new CountingHiveMetastore(allPartitions);
        DynamicFilterState smallBatchDf = dynamicFilterState(everyTenthFilter);
        List<HivePartitionMetadata> smallBatchResult = drainMetadata(
                createSplitManager(smallBatchMetastore, 2, 10),
                createSemiTransactionalMetastore(smallBatchMetastore),
                allPartitions.iterator(),
                smallBatchDf,
                createTableHandle(allPartitions, TupleDomain.all()));

        assertThat(smallBatchResult)
                .extracting(metadata -> metadata.getHivePartition().getPartitionId())
                .containsExactly("ds=0", "ds=10", "ds=20", "ds=30", "ds=40", "ds=50", "ds=60", "ds=70", "ds=80", "ds=90");
        assertThat(smallBatchMetastore.getPartitionBatchSizes())
                .containsExactly(2, 4, 4);
        assertThat(smallBatchMetastore.getPartitionBatches())
                .containsExactly(
                        ImmutableList.of("ds=0", "ds=10"),
                        ImmutableList.of("ds=20", "ds=30", "ds=40", "ds=50"),
                        ImmutableList.of("ds=60", "ds=70", "ds=80", "ds=90"));

        // min=10, max=100 with 10 spread matches across 100 partitions:
        // produces 1 RPC of size [10] instead of 4 RPCs [1, 2, 4, 3]
        CountingHiveMetastore defaultBatchMetastore = new CountingHiveMetastore(allPartitions);
        DynamicFilterState defaultBatchDf = dynamicFilterState(everyTenthFilter);
        List<HivePartitionMetadata> defaultBatchResult = drainMetadata(
                createSplitManager(defaultBatchMetastore, 10, 100),
                createSemiTransactionalMetastore(defaultBatchMetastore),
                allPartitions.iterator(),
                defaultBatchDf,
                createTableHandle(allPartitions, TupleDomain.all()));

        assertThat(defaultBatchResult).hasSize(10);
        assertThat(defaultBatchMetastore.getPartitionBatchSizes())
                .containsExactly(10);
    }

    @Test
    public void testNoneDynamicFilterShortCircuitsWithoutIteratingOrCallingMetastore()
    {
        List<HivePartition> allPartitions = createPartitions(100);
        DynamicFilterState noneDf = dynamicFilterState(TupleDomain.none());

        // Direct batching helper: zero elements read, zero hasNext calls
        CountingIterator<HivePartition> directIterator = new CountingIterator<>(allPartitions.iterator());
        Iterator<List<HivePartition>> batches = HiveSplitManager.partitionExponentially(
                directIterator,
                10,
                100,
                noneDf,
                ImmutableList.of(PARTITION_COLUMN_HANDLE),
                TupleDomain.all());
        assertThat(batches.hasNext()).isFalse();
        assertThat(directIterator.getHasNextCalls()).isEqualTo(0);
        assertThat(directIterator.getNextCalls()).isEqualTo(0);

        // Through getPartitionMetadata: zero getPartitionsByNames RPCs and remaining partitions are not consumed
        // (only the single element peeked by getPartitionMetadata to check for UNPARTITIONED_ID)
        CountingHiveMetastore metastore = new CountingHiveMetastore(allPartitions);
        CountingIterator<HivePartition> metadataIterator = new CountingIterator<>(allPartitions.iterator());
        List<HivePartitionMetadata> metadata = drainMetadata(
                createSplitManager(metastore, 10, 100),
                createSemiTransactionalMetastore(metastore),
                metadataIterator,
                noneDf,
                createTableHandle(allPartitions, TupleDomain.all()));

        assertThat(metadata).isEmpty();
        assertThat(metastore.getPartitionBatches()).isEmpty();
        assertThat(metadataIterator.getNextCalls()).isEqualTo(1);
    }

    @Test
    public void testNonPartitionDynamicFilterIntersectingCompactPredicateToNoneShortCircuits()
    {
        List<HivePartition> allPartitions = createPartitions(50);
        CountingHiveMetastore metastore = new CountingHiveMetastore(allPartitions);
        CountingIterator<HivePartition> iterator = new CountingIterator<>(allPartitions.iterator());

        TupleDomain<HiveColumnHandle> compactEffectivePredicate = TupleDomain.withColumnDomains(
                ImmutableMap.of(DATA_COLUMN_HANDLE, Domain.singleValue(INTEGER, 1L)));
        TupleDomain<ColumnHandle> disjointDataDynamicFilter = TupleDomain.withColumnDomains(
                ImmutableMap.of(DATA_COLUMN_HANDLE, Domain.singleValue(INTEGER, 2L)));

        List<HivePartitionMetadata> metadata = drainMetadata(
                createSplitManager(metastore, 10, 100),
                createSemiTransactionalMetastore(metastore),
                iterator,
                dynamicFilterState(disjointDataDynamicFilter),
                createTableHandle(allPartitions, compactEffectivePredicate));

        assertThat(metadata).isEmpty();
        assertThat(metastore.getPartitionBatches()).isEmpty();
        assertThat(iterator.getNextCalls()).isEqualTo(1);
    }

    @Test
    public void testNonMatchingDynamicFilterMakesZeroMetastoreCalls()
    {
        List<HivePartition> allPartitions = createPartitions(100);
        CountingHiveMetastore metastore = new CountingHiveMetastore(allPartitions);
        TupleDomain<ColumnHandle> nonMatchingFilter = partitionValuesFilter(ImmutableList.of("nonexistent"));

        List<HivePartitionMetadata> metadata = drainMetadata(
                createSplitManager(metastore, 10, 100),
                createSemiTransactionalMetastore(metastore),
                allPartitions.iterator(),
                dynamicFilterState(nonMatchingFilter),
                createTableHandle(allPartitions, TupleDomain.all()));

        assertThat(metadata).isEmpty();
        assertThat(metastore.getPartitionBatches()).isEmpty();
    }

    @Test
    public void testNoEagerLookaheadPastBatchSize()
    {
        List<HivePartition> allPartitions = createPartitions(10);
        DynamicFilterState allDf = dynamicFilterState(TupleDomain.all());

        // Direct batching helper: consuming Batch 1 (size 2) advances underlying iterator by exactly 2, not 3
        CountingIterator<HivePartition> directIterator = new CountingIterator<>(allPartitions.iterator());
        Iterator<List<HivePartition>> batches = HiveSplitManager.partitionExponentially(
                directIterator,
                2,
                10,
                allDf,
                ImmutableList.of(PARTITION_COLUMN_HANDLE),
                TupleDomain.all());

        List<HivePartition> batch1 = batches.next();
        assertThat(batch1)
                .extracting(HivePartition::getPartitionId)
                .containsExactly("ds=0", "ds=1");
        assertThat(directIterator.getNextCalls()).isEqualTo(2);
        assertThat(directIterator.getHasNextCalls()).isEqualTo(2);

        List<HivePartition> batch2 = batches.next();
        assertThat(batch2)
                .extracting(HivePartition::getPartitionId)
                .containsExactly("ds=2", "ds=3", "ds=4", "ds=5");
        assertThat(directIterator.getNextCalls()).isEqualTo(6);
        assertThat(directIterator.getHasNextCalls()).isEqualTo(6);

        // Through getPartitionMetadata: pulling 2 metadata entries issues 1 RPC of size 2 and advances iterator by exactly 2
        CountingHiveMetastore metastore = new CountingHiveMetastore(allPartitions);
        CountingIterator<HivePartition> metadataIterator = new CountingIterator<>(allPartitions.iterator());
        HiveSplitManager splitManager = createSplitManager(metastore, 2, 10);
        Iterator<HivePartitionMetadata> metadata = splitManager.getPartitionMetadata(
                SESSION,
                createSemiTransactionalMetastore(metastore),
                testTable(),
                peekingIterator(metadataIterator),
                Optional.empty(),
                ImmutableSet.of("a"),
                allDf,
                createTableHandle(allPartitions, TupleDomain.all()));

        assertThat(metadata.next().getHivePartition().getPartitionId()).isEqualTo("ds=0");
        assertThat(metadata.next().getHivePartition().getPartitionId()).isEqualTo("ds=1");
        assertThat(metastore.getPartitionBatchSizes()).containsExactly(2);
        assertThat(metadataIterator.getNextCalls()).isEqualTo(2);
        assertThat(metadataIterator.getHasNextCalls()).isEqualTo(2);
    }

    @Test
    public void testMidScanDynamicFilterTightening()
    {
        List<HivePartition> allPartitions = createPartitions(20);

        // Case 1: Tighten to none() between Batch 1 and Batch 2
        CountingHiveMetastore metastoreBetweenBatches = new CountingHiveMetastore(allPartitions);
        CountingIterator<HivePartition> iteratorBetweenBatches = new CountingIterator<>(allPartitions.iterator());
        DynamicFilterState dfBetweenBatches = dynamicFilterState(TupleDomain.all());
        Iterator<HivePartitionMetadata> metadata = createSplitManager(metastoreBetweenBatches, 2, 10).getPartitionMetadata(
                SESSION,
                createSemiTransactionalMetastore(metastoreBetweenBatches),
                testTable(),
                peekingIterator(iteratorBetweenBatches),
                Optional.empty(),
                ImmutableSet.of("a"),
                dfBetweenBatches,
                createTableHandle(allPartitions, TupleDomain.all()));

        assertThat(metadata.next().getHivePartition().getPartitionId()).isEqualTo("ds=0");
        assertThat(metadata.next().getHivePartition().getPartitionId()).isEqualTo("ds=1");
        assertThat(metastoreBetweenBatches.getPartitionBatchSizes()).containsExactly(2);
        assertThat(iteratorBetweenBatches.getNextCalls()).isEqualTo(2);

        dfBetweenBatches.update(new DynamicFilterSnapshot(TupleDomain.none(), true));
        assertThat(metadata.hasNext()).isFalse();
        assertThat(metastoreBetweenBatches.getPartitionBatchSizes()).containsExactly(2);
        assertThat(iteratorBetweenBatches.getNextCalls()).isEqualTo(2);

        // Case 2: Tighten to none() mid-batch while scanning
        CountingHiveMetastore metastoreMidBatchNone = new CountingHiveMetastore(allPartitions);
        DynamicFilterState dfMidBatchNone = dynamicFilterState(TupleDomain.all());
        CountingIterator<HivePartition> iteratorMidBatchNone = new CountingIterator<>(allPartitions.iterator(), count -> {
            if (count == 2) {
                dfMidBatchNone.update(new DynamicFilterSnapshot(TupleDomain.none(), true));
            }
        });
        List<HivePartitionMetadata> midBatchNoneResult = drainMetadata(
                createSplitManager(metastoreMidBatchNone, 4, 10),
                createSemiTransactionalMetastore(metastoreMidBatchNone),
                iteratorMidBatchNone,
                dfMidBatchNone,
                createTableHandle(allPartitions, TupleDomain.all()));

        assertThat(midBatchNoneResult).isEmpty();
        assertThat(metastoreMidBatchNone.getPartitionBatches()).isEmpty();
        assertThat(iteratorMidBatchNone.getNextCalls()).isEqualTo(2);

        // Case 3: Tighten to selective filter mid-batch prunes already-buffered non-matching partitions
        CountingHiveMetastore metastoreMidBatchSelective = new CountingHiveMetastore(allPartitions);
        DynamicFilterState dfMidBatchSelective = dynamicFilterState(TupleDomain.all());
        CountingIterator<HivePartition> iteratorMidBatchSelective = new CountingIterator<>(allPartitions.iterator(), count -> {
            if (count == 2) {
                dfMidBatchSelective.update(new DynamicFilterSnapshot(partitionValuesFilter(ImmutableList.of("10", "15")), true));
            }
        });
        List<HivePartitionMetadata> midBatchSelectiveResult = drainMetadata(
                createSplitManager(metastoreMidBatchSelective, 4, 10),
                createSemiTransactionalMetastore(metastoreMidBatchSelective),
                iteratorMidBatchSelective,
                dfMidBatchSelective,
                createTableHandle(allPartitions, TupleDomain.all()));

        assertThat(midBatchSelectiveResult)
                .extracting(entry -> entry.getHivePartition().getPartitionId())
                .containsExactly("ds=10", "ds=15");
        assertThat(metastoreMidBatchSelective.getPartitionBatches())
                .containsExactly(ImmutableList.of("ds=10", "ds=15"));
    }

    @Test
    @Timeout(10)
    public void testCancelStopsScanningWithoutMetastoreRpc()
            throws Exception
    {
        List<HivePartition> allPartitions = createPartitions(20);

        // Case 1: Cancelled before first pull (without ever receiving a snapshot)
        CountingHiveMetastore preCancelledMetastore = new CountingHiveMetastore(allPartitions);
        DynamicFilterState preCancelledDf = new DynamicFilterState();
        preCancelledDf.cancel();
        assertThat(preCancelledDf.isCancelled()).isTrue();
        CountingIterator<HivePartition> preCancelledIterator = new CountingIterator<>(allPartitions.iterator());
        List<HivePartitionMetadata> preCancelledResult = drainMetadata(
                createSplitManager(preCancelledMetastore, 2, 10),
                createSemiTransactionalMetastore(preCancelledMetastore),
                preCancelledIterator,
                preCancelledDf,
                createTableHandle(allPartitions, TupleDomain.all()));
        assertThat(preCancelledResult).isEmpty();
        assertThat(preCancelledMetastore.getPartitionBatches()).isEmpty();
        assertThat(preCancelledIterator.getNextCalls()).isEqualTo(1);

        // Case 2: Cancelled while blocked waiting for first snapshot in get(20, SECONDS)
        CountingHiveMetastore waitingMetastore = new CountingHiveMetastore(allPartitions);
        DynamicFilterState waitingDf = new DynamicFilterState();
        Iterator<HivePartitionMetadata> waitingMetadata = createSplitManager(waitingMetastore, 2, 10).getPartitionMetadata(
                SESSION,
                createSemiTransactionalMetastore(waitingMetastore),
                testTable(),
                peekingIterator(allPartitions.iterator()),
                Optional.empty(),
                ImmutableSet.of("a"),
                waitingDf,
                createTableHandle(allPartitions, TupleDomain.all()));

        CountDownLatch started = new CountDownLatch(1);
        Future<Boolean> hasNextFuture = executor.submit(() -> {
            started.countDown();
            return waitingMetadata.hasNext();
        });
        assertThat(started.await(5, TimeUnit.SECONDS)).isTrue();
        waitingDf.cancel();
        assertThat(hasNextFuture.get(5, TimeUnit.SECONDS)).isFalse();
        assertThat(waitingMetastore.getPartitionBatches()).isEmpty();

        // Case 3: Cancelled between Batch 1 and Batch 2
        CountingHiveMetastore betweenBatchesMetastore = new CountingHiveMetastore(allPartitions);
        DynamicFilterState betweenBatchesDf = dynamicFilterState(TupleDomain.all());
        CountingIterator<HivePartition> betweenBatchesIterator = new CountingIterator<>(allPartitions.iterator());
        Iterator<HivePartitionMetadata> betweenBatchesMetadata = createSplitManager(betweenBatchesMetastore, 2, 10).getPartitionMetadata(
                SESSION,
                createSemiTransactionalMetastore(betweenBatchesMetastore),
                testTable(),
                peekingIterator(betweenBatchesIterator),
                Optional.empty(),
                ImmutableSet.of("a"),
                betweenBatchesDf,
                createTableHandle(allPartitions, TupleDomain.all()));

        assertThat(betweenBatchesMetadata.next().getHivePartition().getPartitionId()).isEqualTo("ds=0");
        assertThat(betweenBatchesMetadata.next().getHivePartition().getPartitionId()).isEqualTo("ds=1");
        betweenBatchesDf.cancel();
        assertThat(betweenBatchesMetadata.hasNext()).isFalse();
        assertThat(betweenBatchesMetastore.getPartitionBatchSizes()).containsExactly(2);
        assertThat(betweenBatchesIterator.getNextCalls()).isEqualTo(2);

        // Case 4: Cancelled mid-batch during scan
        CountingHiveMetastore midBatchMetastore = new CountingHiveMetastore(allPartitions);
        DynamicFilterState midBatchDf = dynamicFilterState(TupleDomain.all());
        CountingIterator<HivePartition> midBatchIterator = new CountingIterator<>(allPartitions.iterator(), count -> {
            if (count == 2) {
                midBatchDf.cancel();
            }
        });
        List<HivePartitionMetadata> midBatchResult = drainMetadata(
                createSplitManager(midBatchMetastore, 4, 10),
                createSemiTransactionalMetastore(midBatchMetastore),
                midBatchIterator,
                midBatchDf,
                createTableHandle(allPartitions, TupleDomain.all()));
        assertThat(midBatchResult).isEmpty();
        assertThat(midBatchMetastore.getPartitionBatches()).isEmpty();
        assertThat(midBatchIterator.getNextCalls()).isEqualTo(2);
    }

    @Test
    @Timeout(10)
    public void testGetSplitsEndToEndBatchingWithDynamicFilter()
            throws Exception
    {
        List<HivePartition> allPartitions = createPartitions(100);
        MemoryFileSystemFactory fileSystemFactory = new MemoryFileSystemFactory();
        TrinoFileSystem fileSystem = fileSystemFactory.create(SESSION);
        for (int i = 0; i < 100; i++) {
            Location fileLocation = Location.of(TABLE_LOCATION + "/ds=" + i + "/file_" + i);
            try (OutputStream out = fileSystem.newOutputFile(fileLocation).create()) {
                out.write(1);
            }
        }

        CountingHiveMetastore metastore = new CountingHiveMetastore(allPartitions);
        SemiTransactionalHiveMetastore semiTransactionalMetastore = createSemiTransactionalMetastore(metastore, fileSystemFactory);
        HiveTransactionManager transactionManager = new HiveTransactionManager((_, _) -> new TestingTransactionalMetadata(semiTransactionalMetastore));
        HiveTransactionHandle transactionHandle = new HiveTransactionHandle(true);
        transactionManager.begin(transactionHandle);

        HiveSplitManager splitManager = new HiveSplitManager(
                transactionManager,
                new HivePartitionManager(1000, 100),
                fileSystemFactory,
                executor,
                new CounterStat(),
                1000,
                DataSize.of(16, MEGABYTE),
                10,
                100,
                1,
                null,
                false,
                TESTING_TYPE_MANAGER,
                new NoopSplitAffinityProvider(),
                1000,
                ConnectorExpressionEvaluator.NO_OP);

        ConnectorSplitSource splitSource = splitManager.getSplits(
                transactionHandle,
                SESSION,
                createTableHandle(allPartitions, TupleDomain.all()),
                ImmutableSet.of(PARTITION_COLUMN_HANDLE),
                Constraint.alwaysTrue());

        // Dynamic filter is evaluated lazily; getSplits must not issue getPartitionsByNames RPCs
        assertThat(metastore.getPartitionBatches()).isEmpty();

        TupleDomain<ColumnHandle> everyTenthFilter = partitionValuesFilter(
                IntStream.iterate(0, i -> i < 100, i -> i + 10)
                        .mapToObj(Integer::toString)
                        .collect(toImmutableList()));
        DynamicFilterSnapshot snapshot = new DynamicFilterSnapshot(everyTenthFilter, true);

        List<ConnectorSplit> splits = new ArrayList<>();
        while (!splitSource.isFinished()) {
            splits.addAll(getFutureValue(splitSource.getNextBatch(100, snapshot)));
        }
        splitSource.close();

        assertThat(splits).hasSize(10);
        assertThat(metastore.getPartitionBatchSizes()).containsExactly(10);
    }

    private HiveSplitManager createSplitManager(CountingHiveMetastore metastore, int minBatchSize, int maxBatchSize)
    {
        MemoryFileSystemFactory fileSystemFactory = new MemoryFileSystemFactory();
        SemiTransactionalHiveMetastore semiTransactionalMetastore = createSemiTransactionalMetastore(metastore, fileSystemFactory);
        HiveTransactionManager transactionManager = new HiveTransactionManager((_, _) -> new TestingTransactionalMetadata(semiTransactionalMetastore));
        return new HiveSplitManager(
                transactionManager,
                new HivePartitionManager(1000, 100),
                fileSystemFactory,
                executor,
                new CounterStat(),
                1000,
                DataSize.of(16, MEGABYTE),
                minBatchSize,
                maxBatchSize,
                1,
                null,
                false,
                TESTING_TYPE_MANAGER,
                new NoopSplitAffinityProvider(),
                1000,
                ConnectorExpressionEvaluator.NO_OP);
    }

    private SemiTransactionalHiveMetastore createSemiTransactionalMetastore(CountingHiveMetastore metastore)
    {
        return createSemiTransactionalMetastore(metastore, new MemoryFileSystemFactory());
    }

    private SemiTransactionalHiveMetastore createSemiTransactionalMetastore(CountingHiveMetastore metastore, MemoryFileSystemFactory fileSystemFactory)
    {
        SemiTransactionalHiveMetastore semiTransactionalMetastore = new SemiTransactionalHiveMetastore(
                TESTING_TYPE_MANAGER,
                false,
                fileSystemFactory,
                metastore,
                directExecutor(),
                directExecutor(),
                directExecutor(),
                100,
                false,
                false,
                false,
                Optional.empty(),
                heartbeatExecutor,
                new TableInvalidationCallback() {});
        semiTransactionalMetastore.beginQuery(SESSION);
        return semiTransactionalMetastore;
    }

    private static List<HivePartitionMetadata> drainMetadata(
            HiveSplitManager splitManager,
            SemiTransactionalHiveMetastore metastore,
            Iterator<HivePartition> partitions,
            DynamicFilterState dynamicFilterState,
            HiveTableHandle tableHandle)
    {
        Iterator<HivePartitionMetadata> iterator = splitManager.getPartitionMetadata(
                SESSION,
                metastore,
                testTable(),
                peekingIterator(partitions),
                Optional.empty(),
                ImmutableSet.of("a"),
                dynamicFilterState,
                tableHandle);
        return ImmutableList.copyOf(iterator);
    }

    private static DynamicFilterState dynamicFilterState(TupleDomain<ColumnHandle> predicate)
    {
        DynamicFilterState state = new DynamicFilterState();
        state.update(new DynamicFilterSnapshot(predicate, true));
        return state;
    }

    private static TupleDomain<ColumnHandle> partitionValuesFilter(List<String> values)
    {
        List<Slice> slices = values.stream()
                .map(Slices::utf8Slice)
                .collect(toImmutableList());
        return TupleDomain.withColumnDomains(ImmutableMap.of(PARTITION_COLUMN_HANDLE, Domain.multipleValues(VARCHAR, slices)));
    }

    private static List<HivePartition> createPartitions(int count)
    {
        return IntStream.range(0, count)
                .mapToObj(i -> new HivePartition(
                        SCHEMA_TABLE_NAME,
                        "ds=" + i,
                        ImmutableMap.of(PARTITION_COLUMN_HANDLE, NullableValue.of(VARCHAR, utf8Slice(Integer.toString(i))))))
                .collect(toImmutableList());
    }

    private static Table testTable()
    {
        return Table.builder()
                .setDatabaseName(SCHEMA)
                .setTableName(TABLE_NAME)
                .setTableType(EXTERNAL_TABLE.name())
                .setOwner(Optional.of("test"))
                .setDataColumns(ImmutableList.of(DATA_COLUMN))
                .setPartitionColumns(ImmutableList.of(PARTITION_COLUMN))
                .withStorage(storage -> storage
                        .setStorageFormat(ORC.toStorageFormat())
                        .setLocation(TABLE_LOCATION))
                .build();
    }

    private static HiveTableHandle createTableHandle(List<HivePartition> partitions, TupleDomain<HiveColumnHandle> compactEffectivePredicate)
    {
        return new HiveTableHandle(
                SCHEMA,
                TABLE_NAME,
                Optional.of(ImmutableMap.of()),
                ImmutableList.of(PARTITION_COLUMN_HANDLE),
                ImmutableList.of(DATA_COLUMN_HANDLE),
                Optional.empty(),
                Optional.of(partitions),
                compactEffectivePredicate,
                TupleDomain.all(),
                Optional.empty(),
                Optional.empty(),
                Optional.empty(),
                ImmutableSet.of(),
                ImmutableSet.of(DATA_COLUMN_HANDLE),
                NO_ACID_TRANSACTION,
                false,
                Optional.empty());
    }

    private static class CountingHiveMetastore
            extends FileHiveMetastore
    {
        private final Table table;
        private final Map<String, Partition> partitionsByName;
        private final List<List<String>> partitionBatches = new CopyOnWriteArrayList<>();

        CountingHiveMetastore(List<HivePartition> partitions)
        {
            super(new NodeVersion("testversion"),
                    new MemoryFileSystemFactory(),
                    false,
                    new FileHiveMetastoreConfig()
                            .setCatalogDirectory("memory:///metastore")
                            .setMetastoreUser("test")
                            .setDisableLocationChecks(true));
            this.table = testTable();
            this.partitionsByName = partitions.stream()
                    .collect(toImmutableMap(
                            HivePartition::getPartitionId,
                            partition -> {
                                String value = partition.getPartitionId().substring("ds=".length());
                                return Partition.builder()
                                        .setDatabaseName(SCHEMA)
                                        .setTableName(TABLE_NAME)
                                        .setValues(ImmutableList.of(value))
                                        .setColumns(ImmutableList.of(DATA_COLUMN))
                                        .setParameters(ImmutableMap.of())
                                        .withStorage(storage -> storage
                                                .setStorageFormat(ORC.toStorageFormat())
                                                .setLocation(TABLE_LOCATION + "/" + partition.getPartitionId()))
                                        .build();
                            }));
        }

        @Override
        public synchronized Optional<Table> getTable(String databaseName, String tableName)
        {
            if (SCHEMA.equals(databaseName) && TABLE_NAME.equals(tableName)) {
                return Optional.of(table);
            }
            return Optional.empty();
        }

        @Override
        public synchronized Map<String, Optional<Partition>> getPartitionsByNames(Table table, List<String> partitionNames)
        {
            partitionBatches.add(ImmutableList.copyOf(partitionNames));
            return partitionNames.stream()
                    .collect(toImmutableMap(
                            name -> name,
                            name -> Optional.ofNullable(partitionsByName.get(name))));
        }

        List<List<String>> getPartitionBatches()
        {
            return ImmutableList.copyOf(partitionBatches);
        }

        List<Integer> getPartitionBatchSizes()
        {
            return partitionBatches.stream()
                    .map(List::size)
                    .collect(toImmutableList());
        }
    }

    private static class CountingIterator<T>
            implements Iterator<T>
    {
        private final Iterator<T> delegate;
        private final IntConsumer onNext;
        private final AtomicInteger hasNextCalls = new AtomicInteger();
        private final AtomicInteger nextCalls = new AtomicInteger();

        CountingIterator(Iterator<T> delegate)
        {
            this(delegate, _ -> {});
        }

        CountingIterator(Iterator<T> delegate, IntConsumer onNext)
        {
            this.delegate = delegate;
            this.onNext = onNext;
        }

        @Override
        public boolean hasNext()
        {
            hasNextCalls.incrementAndGet();
            return delegate.hasNext();
        }

        @Override
        public T next()
        {
            T value = delegate.next();
            int count = nextCalls.incrementAndGet();
            onNext.accept(count);
            return value;
        }

        int getHasNextCalls()
        {
            return hasNextCalls.get();
        }

        int getNextCalls()
        {
            return nextCalls.get();
        }
    }

    private static class TestingTransactionalMetadata
            implements TransactionalMetadata
    {
        private final SemiTransactionalHiveMetastore metastore;
        private final DirectoryLister directoryLister = (fs, _, location) -> new TrinoFileStatusRemoteIterator(fs.listFiles(location), _ -> true);

        TestingTransactionalMetadata(SemiTransactionalHiveMetastore metastore)
        {
            this.metastore = metastore;
        }

        @Override
        public SemiTransactionalHiveMetastore getMetastore()
        {
            return metastore;
        }

        @Override
        public DirectoryLister getDirectoryLister()
        {
            return directoryLister;
        }

        @Override
        public void commit() {}

        @Override
        public void rollback() {}
    }
}
