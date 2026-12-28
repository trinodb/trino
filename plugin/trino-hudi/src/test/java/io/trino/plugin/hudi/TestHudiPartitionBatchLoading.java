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
package io.trino.plugin.hudi;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ImmutableSet;
import com.google.common.reflect.Reflection;
import io.airlift.slice.Slices;
import io.trino.filesystem.Location;
import io.trino.filesystem.cache.NoopSplitAffinityProvider;
import io.trino.metastore.Column;
import io.trino.metastore.HiveMetastore;
import io.trino.metastore.Partition;
import io.trino.metastore.StorageFormat;
import io.trino.metastore.Table;
import io.trino.plugin.hive.HiveColumnHandle;
import io.trino.plugin.hive.parquet.ParquetReaderConfig;
import io.trino.plugin.hive.util.AsyncQueue;
import io.trino.plugin.hudi.partition.HiveHudiPartitionInfo;
import io.trino.plugin.hudi.partition.HudiPartitionInfo;
import io.trino.plugin.hudi.query.HudiDirectoryLister;
import io.trino.plugin.hudi.split.HudiBackgroundSplitLoader;
import io.trino.plugin.hudi.split.HudiSplitWeightProvider;
import io.trino.spi.TrinoException;
import io.trino.spi.connector.ConnectorSession;
import io.trino.spi.connector.ConnectorSplit;
import io.trino.spi.predicate.Domain;
import io.trino.spi.predicate.TupleDomain;
import io.trino.spi.predicate.ValueSet;
import io.trino.testing.TestingConnectorSession;
import org.apache.hudi.common.model.HoodieTableType;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Future;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Function;

import static com.google.common.collect.ImmutableList.toImmutableList;
import static com.google.common.collect.ImmutableMap.toImmutableMap;
import static io.airlift.concurrent.Threads.daemonThreadsNamed;
import static io.trino.hive.formats.HiveClassNames.MAPRED_PARQUET_OUTPUT_FORMAT_CLASS;
import static io.trino.hive.formats.HiveClassNames.PARQUET_HIVE_SERDE_CLASS;
import static io.trino.metastore.HiveType.HIVE_STRING;
import static io.trino.metastore.Partitions.toPartitionValues;
import static io.trino.plugin.hive.HiveColumnHandle.ColumnType.PARTITION_KEY;
import static io.trino.plugin.hive.HiveColumnHandle.createBaseColumn;
import static io.trino.plugin.hive.TableType.EXTERNAL_TABLE;
import static io.trino.plugin.hudi.HudiErrorCode.HUDI_PARTITION_NOT_FOUND;
import static io.trino.plugin.hudi.partition.HiveHudiPartitionInfo.NON_PARTITION;
import static io.trino.spi.type.VarcharType.VARCHAR;
import static io.trino.testing.assertions.Assert.assertEqualsIgnoreOrder;
import static io.trino.testing.assertions.TrinoExceptionAssert.assertTrinoExceptionThrownBy;
import static java.lang.String.format;
import static java.util.Objects.requireNonNull;
import static java.util.concurrent.Executors.newCachedThreadPool;
import static java.util.concurrent.TimeUnit.SECONDS;
import static org.assertj.core.api.Assertions.assertThat;

public class TestHudiPartitionBatchLoading
{
    private static final String DATABASE_NAME = "test_db";
    private static final String TABLE_NAME = "test_hudi_table";
    private static final String TABLE_BASE_PATH = "memory:///warehouse/test_hudi_table";
    private static final StorageFormat STORAGE_FORMAT = StorageFormat.create(
            PARQUET_HIVE_SERDE_CLASS,
            "org.apache.hudi.hadoop.HoodieParquetInputFormat",
            MAPRED_PARQUET_OUTPUT_FORMAT_CLASS);
    private static final Column DATA_COLUMN = new Column("id", HIVE_STRING, Optional.empty(), ImmutableMap.of());
    private static final Column PARTITION_COLUMN = new Column("dt", HIVE_STRING, Optional.empty(), ImmutableMap.of());
    private static final HiveColumnHandle PARTITION_COLUMN_HANDLE = createBaseColumn("dt", 1, HIVE_STRING, VARCHAR, PARTITION_KEY, Optional.empty());

    @Test
    public void testPartitionedTableUsesExponentialBatching()
            throws Exception
    {
        List<String> partitionNames = createPartitionNames(25);
        CountingHiveMetastore metastore = new CountingHiveMetastore(createPartitions(partitionNames, ImmutableSet.of()));
        Table table = createTable(true);
        HudiTableHandle tableHandle = createTableHandle(true, TupleDomain.all());
        HudiDirectoryLister directoryLister = createDirectoryLister(table, tableHandle, metastore.proxy(), partitionNames, TestHudiPartitionBatchLoading::singleFileForPartition);

        try (ExecutorService executor = newCachedThreadPool(daemonThreadsNamed("hudi-batch-test-%s"))) {
            AsyncQueue<ConnectorSplit> queue = new AsyncQueue<>(100, executor);
            AtomicReference<Throwable> error = new AtomicReference<>();
            HudiBackgroundSplitLoader splitLoader = new HudiBackgroundSplitLoader(
                    createSession(4),
                    metastore.proxy(),
                    table,
                    tableHandle,
                    directoryLister,
                    queue,
                    executor,
                    HudiSplitWeightProvider.uniformStandardWeightProvider(),
                    new NoopSplitAffinityProvider(),
                    partitionNames,
                    throwable -> error.compareAndSet(null, throwable));

            Future<?> loaderFuture = executor.submit(splitLoader);
            List<HudiSplit> splits = drainSplits(queue);
            loaderFuture.get(10, SECONDS);

            assertThat(error.get()).isNull();
            assertThat(splits).hasSize(25);
            assertEqualsIgnoreOrder(
                    splits.stream().map(split -> split.partitionKeys().getFirst().value()).collect(toImmutableList()),
                    partitionNames.stream().map(name -> name.substring("dt=".length())).collect(toImmutableList()));

            assertThat(metastore.getPartitionCalls()).isZero();
            assertThat(metastore.getPartitionsByNamesBatches())
                    .extracting(List::size)
                    .containsExactly(10, 15);
        }
    }

    @Test
    public void testUnpartitionedTableSkipsMetastorePartitionCalls()
            throws Exception
    {
        List<String> partitionNames = ImmutableList.of(NON_PARTITION);
        CountingHiveMetastore metastore = new CountingHiveMetastore(ImmutableMap.of());
        Table table = createTable(false);
        HudiTableHandle tableHandle = createTableHandle(false, TupleDomain.all());
        HudiDirectoryLister directoryLister = createDirectoryLister(table, tableHandle, metastore.proxy(), partitionNames, TestHudiPartitionBatchLoading::singleFileForPartition);

        try (ExecutorService executor = newCachedThreadPool(daemonThreadsNamed("hudi-unpart-test-%s"))) {
            AsyncQueue<ConnectorSplit> queue = new AsyncQueue<>(100, executor);
            AtomicReference<Throwable> error = new AtomicReference<>();
            HudiBackgroundSplitLoader splitLoader = new HudiBackgroundSplitLoader(
                    createSession(4),
                    metastore.proxy(),
                    table,
                    tableHandle,
                    directoryLister,
                    queue,
                    executor,
                    HudiSplitWeightProvider.uniformStandardWeightProvider(),
                    new NoopSplitAffinityProvider(),
                    partitionNames,
                    throwable -> error.compareAndSet(null, throwable));

            Future<?> loaderFuture = executor.submit(splitLoader);
            List<HudiSplit> splits = drainSplits(queue);
            loaderFuture.get(10, SECONDS);

            assertThat(error.get()).isNull();
            assertThat(splits).hasSize(1);
            assertThat(splits.getFirst().partitionKeys()).isEmpty();
            assertThat(splits.getFirst().location()).isEqualTo(TABLE_BASE_PATH + "/part.parquet");
            assertThat(metastore.getPartitionCalls()).isZero();
            assertThat(metastore.getPartitionsByNamesBatches()).isEmpty();
        }
    }

    @Test
    public void testPredicateFilteredPartitionsNotRequestedFromMetastore()
            throws Exception
    {
        List<String> partitionNames = createPartitionNames(25);
        // Mark a pruned partition as missing in HMS to verify predicate filtering runs before HMS calls
        Set<String> missingPrunedPartitions = ImmutableSet.of("dt=2024-01-02");
        CountingHiveMetastore metastore = new CountingHiveMetastore(createPartitions(partitionNames, missingPrunedPartitions));
        Table table = createTable(true);
        TupleDomain<HiveColumnHandle> partitionPredicate = TupleDomain.withColumnDomains(ImmutableMap.of(
                PARTITION_COLUMN_HANDLE, Domain.create(
                        ValueSet.of(
                                VARCHAR,
                                Slices.utf8Slice("2024-01-03"),
                                Slices.utf8Slice("2024-01-07"),
                                Slices.utf8Slice("2024-01-19"),
                                Slices.utf8Slice("2024-01-24")),
                        false)));
        HudiTableHandle tableHandle = createTableHandle(true, partitionPredicate);
        HudiDirectoryLister directoryLister = createDirectoryLister(table, tableHandle, metastore.proxy(), partitionNames, TestHudiPartitionBatchLoading::singleFileForPartition);

        try (ExecutorService executor = newCachedThreadPool(daemonThreadsNamed("hudi-pred-test-%s"))) {
            AsyncQueue<ConnectorSplit> queue = new AsyncQueue<>(100, executor);
            AtomicReference<Throwable> error = new AtomicReference<>();
            HudiBackgroundSplitLoader splitLoader = new HudiBackgroundSplitLoader(
                    createSession(4),
                    metastore.proxy(),
                    table,
                    tableHandle,
                    directoryLister,
                    queue,
                    executor,
                    HudiSplitWeightProvider.uniformStandardWeightProvider(),
                    new NoopSplitAffinityProvider(),
                    partitionNames,
                    throwable -> error.compareAndSet(null, throwable));

            Future<?> loaderFuture = executor.submit(splitLoader);
            List<HudiSplit> splits = drainSplits(queue);
            loaderFuture.get(10, SECONDS);

            assertThat(error.get()).isNull();
            assertThat(splits).hasSize(4);
            assertThat(metastore.getPartitionCalls()).isZero();
            assertThat(metastore.getPartitionsByNamesBatches())
                    .containsExactly(ImmutableList.of("dt=2024-01-03", "dt=2024-01-07", "dt=2024-01-19", "dt=2024-01-24"));
        }
    }

    @Test
    public void testAllPartitionsPrunedMakesNoMetastoreCalls()
            throws Exception
    {
        List<String> partitionNames = createPartitionNames(15);
        CountingHiveMetastore metastore = new CountingHiveMetastore(createPartitions(partitionNames, ImmutableSet.of()));
        Table table = createTable(true);
        TupleDomain<HiveColumnHandle> partitionPredicate = TupleDomain.withColumnDomains(ImmutableMap.of(
                PARTITION_COLUMN_HANDLE, Domain.singleValue(VARCHAR, Slices.utf8Slice("2099-12-31"))));
        HudiTableHandle tableHandle = createTableHandle(true, partitionPredicate);
        HudiDirectoryLister directoryLister = createDirectoryLister(table, tableHandle, metastore.proxy(), partitionNames, TestHudiPartitionBatchLoading::singleFileForPartition);

        try (ExecutorService executor = newCachedThreadPool(daemonThreadsNamed("hudi-all-pruned-test-%s"))) {
            AsyncQueue<ConnectorSplit> queue = new AsyncQueue<>(100, executor);
            AtomicReference<Throwable> error = new AtomicReference<>();
            HudiBackgroundSplitLoader splitLoader = new HudiBackgroundSplitLoader(
                    createSession(4),
                    metastore.proxy(),
                    table,
                    tableHandle,
                    directoryLister,
                    queue,
                    executor,
                    HudiSplitWeightProvider.uniformStandardWeightProvider(),
                    new NoopSplitAffinityProvider(),
                    partitionNames,
                    throwable -> error.compareAndSet(null, throwable));

            Future<?> loaderFuture = executor.submit(splitLoader);
            List<HudiSplit> splits = drainSplits(queue);
            loaderFuture.get(10, SECONDS);

            assertThat(error.get()).isNull();
            assertThat(splits).isEmpty();
            assertThat(metastore.getPartitionCalls()).isZero();
            assertThat(metastore.getPartitionsByNamesBatches()).isEmpty();
        }
    }

    @Test
    public void testMissingPartitionThrowsWhenConsumedWithNoFallback()
            throws Exception
    {
        List<String> partitionNames = createPartitionNames(5);
        Set<String> missingPartitions = ImmutableSet.of("dt=2024-01-03");
        CountingHiveMetastore metastore = new CountingHiveMetastore(createPartitions(partitionNames, missingPartitions));
        Table table = createTable(true);
        HudiTableHandle tableHandle = createTableHandle(true, TupleDomain.all());
        HudiDirectoryLister directoryLister = createDirectoryLister(table, tableHandle, metastore.proxy(), partitionNames, TestHudiPartitionBatchLoading::singleFileForPartition);

        try (ExecutorService executor = newCachedThreadPool(daemonThreadsNamed("hudi-missing-test-%s"))) {
            AsyncQueue<ConnectorSplit> queue = new AsyncQueue<>(100, executor);
            AtomicReference<Throwable> error = new AtomicReference<>();
            HudiBackgroundSplitLoader splitLoader = new HudiBackgroundSplitLoader(
                    createSession(1),
                    metastore.proxy(),
                    table,
                    tableHandle,
                    directoryLister,
                    queue,
                    executor,
                    HudiSplitWeightProvider.uniformStandardWeightProvider(),
                    new NoopSplitAffinityProvider(),
                    partitionNames,
                    throwable -> {
                        error.compareAndSet(null, throwable);
                        queue.finish();
                    });

            Future<?> loaderFuture = executor.submit(splitLoader);
            drainSplits(queue);
            loaderFuture.get(10, SECONDS);

            assertThat(error.get())
                    .isInstanceOf(TrinoException.class)
                    .hasMessageContaining("dt=2024-01-03");
            assertThat(((TrinoException) error.get()).getErrorCode()).isEqualTo(HUDI_PARTITION_NOT_FOUND.toErrorCode());
            assertThat(metastore.getPartitionCalls()).isZero();
            assertThat(metastore.getPartitionsByNamesBatches()).containsExactly(partitionNames);
        }
    }

    @Test
    public void testMissingPartitionDoesNotFailEarlyWhenQueueFinished()
            throws Exception
    {
        List<String> partitionNames = createPartitionNames(12);
        // Partition 3 is in the first batch of 10, but after partitions 1 and 2
        Set<String> missingPartitions = ImmutableSet.of("dt=2024-01-03");
        CountingHiveMetastore metastore = new CountingHiveMetastore(createPartitions(partitionNames, missingPartitions));
        Table table = createTable(true);
        HudiTableHandle tableHandle = createTableHandle(true, TupleDomain.all());

        CountDownLatch enteredSecondPartition = new CountDownLatch(1);
        CountDownLatch releaseSecondPartition = new CountDownLatch(1);
        HudiDirectoryLister directoryLister = createDirectoryLister(
                table,
                tableHandle,
                metastore.proxy(),
                partitionNames,
                partitionInfo -> {
                    String relativePath = partitionInfo.getRelativePartitionPath();
                    if (relativePath.equals("dt=2024-01-02")) {
                        enteredSecondPartition.countDown();
                        try {
                            assertThat(releaseSecondPartition.await(10, SECONDS)).isTrue();
                        }
                        catch (InterruptedException e) {
                            Thread.currentThread().interrupt();
                            throw new RuntimeException(e);
                        }
                    }
                    return singleFileForPartition(partitionInfo);
                });

        try (ExecutorService executor = newCachedThreadPool(daemonThreadsNamed("hudi-limit-test-%s"))) {
            AsyncQueue<ConnectorSplit> queue = new AsyncQueue<>(100, executor);
            AtomicReference<Throwable> error = new AtomicReference<>();
            HudiBackgroundSplitLoader splitLoader = new HudiBackgroundSplitLoader(
                    createSession(1),
                    metastore.proxy(),
                    table,
                    tableHandle,
                    directoryLister,
                    queue,
                    executor,
                    HudiSplitWeightProvider.uniformStandardWeightProvider(),
                    new NoopSplitAffinityProvider(),
                    partitionNames,
                    throwable -> error.compareAndSet(null, throwable));

            Future<?> loaderFuture = executor.submit(splitLoader);

            // Wait until the first batch (including missing dt=2024-01-03) has been loaded and worker is on dt=2024-01-02
            assertThat(enteredSecondPartition.await(10, SECONDS)).isTrue();

            // Consume the first partition's split and finish the queue to simulate LIMIT completing early
            List<ConnectorSplit> consumed = queue.getBatchAsync(1).get(10, SECONDS);
            assertThat(consumed).hasSize(1);
            queue.finish();
            assertThat(queue.isFinished()).isTrue();

            // Let the worker finish dt=2024-01-02; it must observe queue.isFinished() and exit before dt=2024-01-03
            releaseSecondPartition.countDown();
            loaderFuture.get(10, SECONDS);

            assertThat(error.get()).isNull();
            assertThat(metastore.getPartitionCalls()).isZero();
            // Only the first batch of 10 was fetched; batch 2 (partitions 11-12) was never loaded
            assertThat(metastore.getPartitionsByNamesBatches())
                    .containsExactly(partitionNames.subList(0, 10));
        }
    }

    @Test
    public void testDuplicatePartitionNamesDeduplicated()
            throws Exception
    {
        List<String> uniquePartitions = ImmutableList.of("dt=2024-01-01", "dt=2024-01-02", "dt=2024-01-03");
        List<String> duplicatedPartitions = ImmutableList.of(
                "dt=2024-01-01",
                "dt=2024-01-02",
                "dt=2024-01-01",
                "dt=2024-01-03",
                "dt=2024-01-02");
        CountingHiveMetastore metastore = new CountingHiveMetastore(createPartitions(uniquePartitions, ImmutableSet.of()));
        Table table = createTable(true);
        HudiTableHandle tableHandle = createTableHandle(true, TupleDomain.all());
        HudiDirectoryLister directoryLister = createDirectoryLister(table, tableHandle, metastore.proxy(), duplicatedPartitions, TestHudiPartitionBatchLoading::singleFileForPartition);

        try (ExecutorService executor = newCachedThreadPool(daemonThreadsNamed("hudi-dup-test-%s"))) {
            AsyncQueue<ConnectorSplit> queue = new AsyncQueue<>(100, executor);
            AtomicReference<Throwable> error = new AtomicReference<>();
            HudiBackgroundSplitLoader splitLoader = new HudiBackgroundSplitLoader(
                    createSession(4),
                    metastore.proxy(),
                    table,
                    tableHandle,
                    directoryLister,
                    queue,
                    executor,
                    HudiSplitWeightProvider.uniformStandardWeightProvider(),
                    new NoopSplitAffinityProvider(),
                    duplicatedPartitions,
                    throwable -> error.compareAndSet(null, throwable));

            Future<?> loaderFuture = executor.submit(splitLoader);
            List<HudiSplit> splits = drainSplits(queue);
            loaderFuture.get(10, SECONDS);

            assertThat(error.get()).isNull();
            assertThat(splits).hasSize(3);
            assertThat(metastore.getPartitionCalls()).isZero();
            assertThat(metastore.getPartitionsByNamesBatches()).containsExactly(uniquePartitions);
        }
    }

    @Test
    public void testParallelSplitGenerationWithinSingleBatch()
            throws Exception
    {
        List<String> partitionNames = createPartitionNames(4);
        CountingHiveMetastore metastore = new CountingHiveMetastore(createPartitions(partitionNames, ImmutableSet.of()));
        Table table = createTable(true);
        HudiTableHandle tableHandle = createTableHandle(true, TupleDomain.all());

        CountDownLatch allWorkersInListStatus = new CountDownLatch(4);
        HudiDirectoryLister directoryLister = createDirectoryLister(
                table,
                tableHandle,
                metastore.proxy(),
                partitionNames,
                partitionInfo -> {
                    allWorkersInListStatus.countDown();
                    try {
                        assertThat(allWorkersInListStatus.await(10, SECONDS)).isTrue();
                    }
                    catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                        throw new RuntimeException(e);
                    }
                    return singleFileForPartition(partitionInfo);
                });

        try (ExecutorService executor = newCachedThreadPool(daemonThreadsNamed("hudi-parallel-test-%s"))) {
            AsyncQueue<ConnectorSplit> queue = new AsyncQueue<>(100, executor);
            AtomicReference<Throwable> error = new AtomicReference<>();
            HudiBackgroundSplitLoader splitLoader = new HudiBackgroundSplitLoader(
                    createSession(4),
                    metastore.proxy(),
                    table,
                    tableHandle,
                    directoryLister,
                    queue,
                    executor,
                    HudiSplitWeightProvider.uniformStandardWeightProvider(),
                    new NoopSplitAffinityProvider(),
                    partitionNames,
                    throwable -> error.compareAndSet(null, throwable));

            Future<?> loaderFuture = executor.submit(splitLoader);
            List<HudiSplit> splits = drainSplits(queue);
            loaderFuture.get(10, SECONDS);

            assertThat(error.get()).isNull();
            assertThat(allWorkersInListStatus.getCount()).isZero();
            assertThat(splits).hasSize(4);
            assertThat(metastore.getPartitionCalls()).isZero();
            assertThat(metastore.getPartitionsByNamesBatches()).containsExactly(partitionNames);
        }
    }

    @Test
    public void testHiveHudiPartitionInfoDeferredMissingState()
    {
        CountingHiveMetastore metastore = new CountingHiveMetastore(ImmutableMap.of());
        Table table = createTable(true);
        HiveHudiPartitionInfo partitionInfo = new HiveHudiPartitionInfo(
                "dt=2024-01-99",
                table.getPartitionColumns(),
                ImmutableList.of(PARTITION_COLUMN_HANDLE),
                TupleDomain.all(),
                table,
                metastore.proxy());

        // Preloading a missing partition must not throw eagerly
        partitionInfo.loadPartitionInfo(Optional.empty());

        // Consumption throws HUDI_PARTITION_NOT_FOUND with zero fallback getPartition RPCs
        assertTrinoExceptionThrownBy(partitionInfo::getRelativePartitionPath)
                .hasErrorCode(HUDI_PARTITION_NOT_FOUND)
                .hasMessageContaining("dt=2024-01-99");
        assertTrinoExceptionThrownBy(partitionInfo::getHivePartitionKeys)
                .hasErrorCode(HUDI_PARTITION_NOT_FOUND)
                .hasMessageContaining("dt=2024-01-99");
        assertThat(metastore.getPartitionCalls()).isZero();
    }

    private static ConnectorSession createSession(int splitGeneratorParallelism)
    {
        HudiConfig config = new HudiConfig()
                .setSplitGeneratorParallelism(splitGeneratorParallelism);
        HudiSessionProperties sessionProperties = new HudiSessionProperties(config, new ParquetReaderConfig());
        return TestingConnectorSession.builder()
                .setPropertyMetadata(sessionProperties.getSessionProperties())
                .build();
    }

    private static Table createTable(boolean partitioned)
    {
        return Table.builder()
                .setDatabaseName(DATABASE_NAME)
                .setTableName(TABLE_NAME)
                .setTableType(EXTERNAL_TABLE.name())
                .setOwner(Optional.of("test"))
                .setDataColumns(ImmutableList.of(DATA_COLUMN))
                .setPartitionColumns(partitioned ? ImmutableList.of(PARTITION_COLUMN) : ImmutableList.of())
                .setParameters(ImmutableMap.of())
                .withStorage(storage -> storage
                        .setStorageFormat(STORAGE_FORMAT)
                        .setLocation(TABLE_BASE_PATH))
                .build();
    }

    private static HudiTableHandle createTableHandle(boolean partitioned, TupleDomain<HiveColumnHandle> partitionPredicates)
    {
        return new HudiTableHandle(
                DATABASE_NAME,
                TABLE_NAME,
                TABLE_BASE_PATH,
                HoodieTableType.COPY_ON_WRITE,
                partitioned ? ImmutableList.of(PARTITION_COLUMN_HANDLE) : ImmutableList.of(),
                partitionPredicates,
                TupleDomain.all());
    }

    private static List<String> createPartitionNames(int count)
    {
        ImmutableList.Builder<String> names = ImmutableList.builderWithExpectedSize(count);
        for (int i = 1; i <= count; i++) {
            names.add(format("dt=2024-01-%02d", i));
        }
        return names.build();
    }

    private static Map<String, Optional<Partition>> createPartitions(List<String> partitionNames, Set<String> missingPartitions)
    {
        ImmutableMap.Builder<String, Optional<Partition>> partitions = ImmutableMap.builderWithExpectedSize(partitionNames.size());
        for (String partitionName : partitionNames) {
            if (missingPartitions.contains(partitionName)) {
                partitions.put(partitionName, Optional.empty());
            }
            else {
                Partition partition = Partition.builder()
                        .setDatabaseName(DATABASE_NAME)
                        .setTableName(TABLE_NAME)
                        .setValues(toPartitionValues(partitionName))
                        .setColumns(ImmutableList.of(DATA_COLUMN))
                        .withStorage(storage -> storage
                                .setStorageFormat(STORAGE_FORMAT)
                                .setLocation(TABLE_BASE_PATH + "/" + partitionName))
                        .build();
                partitions.put(partitionName, Optional.of(partition));
            }
        }
        return partitions.buildOrThrow();
    }

    private static HudiDirectoryLister createDirectoryLister(
            Table table,
            HudiTableHandle tableHandle,
            HiveMetastore metastore,
            List<String> partitionNames,
            Function<HudiPartitionInfo, List<HudiFileStatus>> listStatusFunction)
    {
        List<HiveColumnHandle> partitionColumnHandles = tableHandle.getPartitionColumns();
        Map<String, HudiPartitionInfo> partitionInfoMap = partitionNames.stream()
                .distinct()
                .collect(toImmutableMap(
                        Function.identity(),
                        partitionName -> new HiveHudiPartitionInfo(
                                partitionName,
                                table.getPartitionColumns(),
                                partitionColumnHandles,
                                tableHandle.getPartitionPredicates(),
                                table,
                                metastore)));
        return new HudiDirectoryLister()
        {
            @Override
            public List<HudiFileStatus> listStatus(HudiPartitionInfo partitionInfo)
            {
                return listStatusFunction.apply(partitionInfo);
            }

            @Override
            public Optional<HudiPartitionInfo> getPartitionInfo(String partition)
            {
                return Optional.ofNullable(partitionInfoMap.get(partition));
            }

            @Override
            public void close() {}
        };
    }

    private static List<HudiFileStatus> singleFileForPartition(HudiPartitionInfo partitionInfo)
    {
        String relativePath = partitionInfo.getRelativePartitionPath();
        Location fileLocation = relativePath.isEmpty()
                ? Location.of(TABLE_BASE_PATH + "/part.parquet")
                : Location.of(TABLE_BASE_PATH + "/" + relativePath + "/part.parquet");
        return ImmutableList.of(new HudiFileStatus(fileLocation, false, 1024, 0, 1024));
    }

    private static List<HudiSplit> drainSplits(AsyncQueue<ConnectorSplit> queue)
            throws Exception
    {
        List<HudiSplit> splits = new ArrayList<>();
        while (!queue.isFinished()) {
            List<ConnectorSplit> batch = queue.getBatchAsync(100).get(10, SECONDS);
            for (ConnectorSplit split : batch) {
                splits.add((HudiSplit) split);
            }
        }
        return splits;
    }

    private static final class CountingHiveMetastore
    {
        private final Map<String, Optional<Partition>> partitionsByName;
        private final AtomicInteger getPartitionCalls = new AtomicInteger();
        private final List<List<String>> getPartitionsByNamesBatches = new CopyOnWriteArrayList<>();
        private final HiveMetastore proxy;

        private CountingHiveMetastore(Map<String, Optional<Partition>> partitionsByName)
        {
            this.partitionsByName = ImmutableMap.copyOf(requireNonNull(partitionsByName, "partitionsByName is null"));
            this.proxy = Reflection.newProxy(HiveMetastore.class, (_, method, args) -> {
                return switch (method.getName()) {
                    case "getPartition" -> {
                        getPartitionCalls.incrementAndGet();
                        @SuppressWarnings("unchecked")
                        List<String> values = (List<String>) args[1];
                        String name = "dt=" + values.getFirst();
                        yield this.partitionsByName.getOrDefault(name, Optional.empty());
                    }
                    case "getPartitionsByNames" -> {
                        @SuppressWarnings("unchecked")
                        List<String> requestedNames = ImmutableList.copyOf((List<String>) args[1]);
                        assertThat(requestedNames)
                                .as("getPartitionsByNames must not be called with an empty list")
                                .isNotEmpty();
                        assertThat(requestedNames)
                                .as("getPartitionsByNames must not receive NON_PARTITION")
                                .doesNotContain(NON_PARTITION);
                        assertThat(requestedNames)
                                .as("getPartitionsByNames must not receive duplicate partition names")
                                .doesNotHaveDuplicates();
                        getPartitionsByNamesBatches.add(requestedNames);
                        ImmutableMap.Builder<String, Optional<Partition>> result = ImmutableMap.builderWithExpectedSize(requestedNames.size());
                        for (String name : requestedNames) {
                            result.put(name, this.partitionsByName.getOrDefault(name, Optional.empty()));
                        }
                        yield result.buildOrThrow();
                    }
                    case "toString" -> "CountingHiveMetastore";
                    default -> throw new UnsupportedOperationException("Unexpected HiveMetastore call: " + method.getName());
                };
            });
        }

        public HiveMetastore proxy()
        {
            return proxy;
        }

        public int getPartitionCalls()
        {
            return getPartitionCalls.get();
        }

        public List<List<String>> getPartitionsByNamesBatches()
        {
            return ImmutableList.copyOf(getPartitionsByNamesBatches);
        }
    }
}
