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
package io.trino.plugin.deltalake.statistics;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ImmutableSet;
import com.google.common.io.Resources;
import io.airlift.json.JsonCodecFactory;
import io.airlift.stats.cardinality.HyperLogLog;
import io.airlift.units.Duration;
import io.trino.plugin.base.metrics.FileFormatDataSourceStats;
import io.trino.plugin.deltalake.DefaultDeltaLakeFileSystemFactory;
import io.trino.plugin.deltalake.DeltaLakeColumnHandle;
import io.trino.plugin.deltalake.DeltaLakeConfig;
import io.trino.plugin.deltalake.DeltaLakeTableCredentials;
import io.trino.plugin.deltalake.DeltaLakeTableHandle;
import io.trino.plugin.deltalake.NoOpTableCredentialsProvider;
import io.trino.plugin.deltalake.transactionlog.AddFileEntry;
import io.trino.plugin.deltalake.transactionlog.MetadataEntry;
import io.trino.plugin.deltalake.transactionlog.ProtocolEntry;
import io.trino.plugin.deltalake.transactionlog.TableSnapshot;
import io.trino.plugin.deltalake.transactionlog.TransactionLogAccess;
import io.trino.plugin.deltalake.transactionlog.checkpoint.CheckpointSchemaManager;
import io.trino.plugin.deltalake.transactionlog.reader.FileSystemTransactionLogReaderFactory;
import io.trino.plugin.hive.parquet.ParquetReaderConfig;
import io.trino.spi.TrinoException;
import io.trino.spi.connector.ConnectorSession;
import io.trino.spi.connector.SchemaTableName;
import io.trino.spi.predicate.Domain;
import io.trino.spi.predicate.TupleDomain;
import io.trino.spi.statistics.Estimate;
import io.trino.spi.statistics.TableStatistics;
import io.trino.spi.type.TypeManager;
import io.trino.testing.TestingConnectorContext;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.io.IOException;
import java.time.Instant;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalInt;
import java.util.OptionalLong;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.Stream;

import static com.google.common.util.concurrent.MoreExecutors.newDirectExecutorService;
import static io.trino.hdfs.HdfsTestUtils.HDFS_FILE_SYSTEM_FACTORY;
import static io.trino.plugin.deltalake.DeltaLakeColumnType.REGULAR;
import static io.trino.plugin.deltalake.DeltaLakeErrorCode.DELTA_LAKE_INVALID_SCHEMA;
import static io.trino.plugin.deltalake.DeltaTestingConnectorSession.SESSION;
import static io.trino.plugin.deltalake.TestingDeltaLakeUtils.createTable;
import static io.trino.plugin.deltalake.metastore.DeltaTableType.EXTERNAL_TABLE;
import static io.trino.spi.type.DoubleType.DOUBLE;
import static io.trino.testing.assertions.Assert.assertEventually;
import static java.lang.Thread.State.WAITING;
import static java.util.concurrent.TimeUnit.SECONDS;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

public class TestCachingTableStatisticsProvider
{
    private static final DeltaLakeColumnHandle VALUE_COLUMN = new DeltaLakeColumnHandle("val", DOUBLE, OptionalInt.empty(), "val", DOUBLE, REGULAR, Optional.empty());

    private final TypeManager typeManager = new TestingConnectorContext().getTypeManager();
    private final CountingTransactionLogAccess transactionLogAccess = new CountingTransactionLogAccess(typeManager);
    private final CachingExtendedStatisticsAccess statisticsAccess = createStatisticsAccess(new DeltaLakeConfig());

    @Test
    public void testStatisticsCachedForSameVersion()
    {
        CachingTableStatisticsProvider provider = new CachingTableStatisticsProvider(typeManager, transactionLogAccess, statisticsAccess, new DeltaLakeConfig());
        DeltaLakeTableHandle tableHandle = registerTable("basic_multi_file");
        DeltaLakeTableHandle projectedHandle = tableHandle.withProjectedColumns(ImmutableSet.of(VALUE_COLUMN));
        TableSnapshot tableSnapshot = loadSnapshot(tableHandle);
        int loadsBefore = transactionLogAccess.activeFilesLoads();

        TableStatistics projected = provider.getTableStatistics(SESSION, projectedHandle, tableSnapshot, Optional.empty());
        assertThat(provider.getTableStatistics(SESSION, projectedHandle, tableSnapshot, Optional.empty())).isSameAs(projected);
        assertThat(transactionLogAccess.activeFilesLoads() - loadsBefore).isEqualTo(1);

        TableStatistics first = provider.getTableStatistics(SESSION, tableHandle, tableSnapshot, Optional.empty());
        assertThat(transactionLogAccess.activeFilesLoads() - loadsBefore).isEqualTo(2);
        assertThat(provider.getTableStatistics(SESSION, projectedHandle, tableSnapshot, Optional.empty())).isSameAs(first);
        assertThat(transactionLogAccess.activeFilesLoads() - loadsBefore).isEqualTo(2);

        DeltaLakeTableHandle constrainedHandle = new DeltaLakeTableHandle(
                tableHandle.getSchemaName(),
                tableHandle.getTableName(),
                tableHandle.tableType(),
                tableHandle.getLocation(),
                tableHandle.getMetadataEntry(),
                tableHandle.getProtocolEntry(),
                TupleDomain.all(),
                TupleDomain.withColumnDomains(ImmutableMap.of(VALUE_COLUMN, Domain.singleValue(DOUBLE, 42.0))),
                tableHandle.isMerge(),
                tableHandle.getProjectedColumns(),
                tableHandle.getAnalyzeHandle(),
                0,
                tableHandle.isTimeTravel());
        assertThat(first.getRowCount()).isEqualTo(Estimate.of(2));
        assertThat(provider.getTableStatistics(SESSION, constrainedHandle, tableSnapshot, Optional.empty()).getRowCount()).isEqualTo(Estimate.of(1));
        assertThat(transactionLogAccess.activeFilesLoads() - loadsBefore).isEqualTo(3);

        provider.invalidateCache(tableHandle.getSchemaTableName(), Optional.of(tableHandle.getLocation()));
        provider.getTableStatistics(SESSION, tableHandle, tableSnapshot, Optional.empty());
        assertThat(transactionLogAccess.activeFilesLoads() - loadsBefore).isEqualTo(4);
    }

    @Test
    @Timeout(60)
    public void testConcurrentLoadWithWiderProjection()
            throws Exception
    {
        CachingTableStatisticsProvider provider = new CachingTableStatisticsProvider(typeManager, transactionLogAccess, statisticsAccess, new DeltaLakeConfig());
        DeltaLakeTableHandle tableHandle = registerTable("basic_multi_file");
        TableSnapshot tableSnapshot = loadSnapshot(tableHandle);

        transactionLogAccess.blockNextLoad();
        Thread narrow = new Thread(() -> provider.getTableStatistics(SESSION, tableHandle.withProjectedColumns(ImmutableSet.of()), tableSnapshot, Optional.empty()));
        narrow.start();
        transactionLogAccess.awaitBlockedLoad();

        AtomicReference<TableStatistics> wide = new AtomicReference<>();
        Thread wideThread = new Thread(() -> wide.set(provider.getTableStatistics(SESSION, tableHandle.withProjectedColumns(ImmutableSet.of(VALUE_COLUMN)), tableSnapshot, Optional.empty())));
        wideThread.start();
        assertEventually(() -> assertThat(wideThread.getState()).isEqualTo(WAITING));
        transactionLogAccess.releaseLoad();
        narrow.join();
        wideThread.join();

        assertThat(wide.get().getColumnStatistics()).containsKey(VALUE_COLUMN);
    }

    @Test
    public void testExtendedStatisticsReadOnEveryCall()
    {
        InMemoryExtendedStatisticsAccess extendedStatistics = new InMemoryExtendedStatisticsAccess();
        CachingExtendedStatisticsAccess cachingStatisticsAccess = new CachingExtendedStatisticsAccess(extendedStatistics, new DeltaLakeConfig());
        CachingTableStatisticsProvider provider = new CachingTableStatisticsProvider(typeManager, transactionLogAccess, cachingStatisticsAccess, new DeltaLakeConfig());
        DeltaLakeTableHandle tableHandle = registerTable("basic_multi_file");
        TableSnapshot tableSnapshot = loadSnapshot(tableHandle);
        int loadsBefore = transactionLogAccess.activeFilesLoads();

        assertThat(provider.getTableStatistics(SESSION, tableHandle, tableSnapshot, Optional.empty()).getColumnStatistics().get(VALUE_COLUMN).getDistinctValuesCount()).isEqualTo(Estimate.unknown());

        HyperLogLog ndvSummary = HyperLogLog.newInstance(4096);
        ndvSummary.add(1);
        ndvSummary.add(2);
        ndvSummary.add(3);
        cachingStatisticsAccess.updateExtendedStatistics(
                SESSION,
                tableHandle.getSchemaTableName(),
                tableHandle.getLocation(),
                Optional.empty(),
                new ExtendedStatistics(Instant.EPOCH, ImmutableMap.of("val", DeltaLakeColumnStatistics.create(OptionalLong.empty(), ndvSummary)), Optional.empty()));
        assertThat(provider.getTableStatistics(SESSION, tableHandle, tableSnapshot, Optional.empty()).getColumnStatistics().get(VALUE_COLUMN).getDistinctValuesCount()).isEqualTo(Estimate.of(3));
        assertThat(transactionLogAccess.activeFilesLoads() - loadsBefore).isEqualTo(1);
    }

    @Test
    public void testCacheDisabledWithZeroTtl()
    {
        DeltaLakeConfig config = new DeltaLakeConfig().setTableStatisticsCacheTtl(new Duration(0, SECONDS));
        CachingTableStatisticsProvider provider = new CachingTableStatisticsProvider(typeManager, transactionLogAccess, createStatisticsAccess(config), config);
        DeltaLakeTableHandle tableHandle = registerTable("basic_multi_file");
        TableSnapshot tableSnapshot = loadSnapshot(tableHandle);
        int loadsBefore = transactionLogAccess.activeFilesLoads();

        provider.getTableStatistics(SESSION, tableHandle, tableSnapshot, Optional.empty());
        provider.getTableStatistics(SESSION, tableHandle, tableSnapshot, Optional.empty());
        assertThat(transactionLogAccess.activeFilesLoads() - loadsBefore).isEqualTo(2);
    }

    @Test
    public void testConnectorErrorsKeepErrorCode()
    {
        DeltaLakeTableHandle tableHandle = registerTable("basic_multi_file");
        TableSnapshot tableSnapshot = loadSnapshot(tableHandle);
        transactionLogAccess.failActiveFilesLoads();

        for (DeltaLakeConfig config : ImmutableList.of(new DeltaLakeConfig(), new DeltaLakeConfig().setTableStatisticsCacheTtl(new Duration(0, SECONDS)))) {
            CachingTableStatisticsProvider provider = new CachingTableStatisticsProvider(typeManager, transactionLogAccess, statisticsAccess, config);
            assertThatThrownBy(() -> provider.getTableStatistics(SESSION, tableHandle, tableSnapshot, Optional.empty()))
                    .isInstanceOfSatisfying(TrinoException.class, e -> assertThat(e.getErrorCode()).isEqualTo(DELTA_LAKE_INVALID_SCHEMA.toErrorCode()));
        }
    }

    private static CachingExtendedStatisticsAccess createStatisticsAccess(DeltaLakeConfig config)
    {
        return new CachingExtendedStatisticsAccess(
                new MetaDirStatisticsAccess(
                        new DefaultDeltaLakeFileSystemFactory(HDFS_FILE_SYSTEM_FACTORY, new NoOpTableCredentialsProvider()),
                        new JsonCodecFactory().jsonCodec(ExtendedStatistics.class)),
                config);
    }

    private DeltaLakeTableHandle registerTable(String directoryName)
    {
        String tableLocation = Resources.getResource("statistics/" + directoryName).toExternalForm();
        SchemaTableName schemaTableName = new SchemaTableName("db_name", directoryName);
        TableSnapshot tableSnapshot;
        try {
            tableSnapshot = transactionLogAccess.loadSnapshot(SESSION, createTable(schemaTableName, tableLocation), Optional.empty(), Optional.empty());
        }
        catch (IOException e) {
            throw new RuntimeException(e);
        }
        MetadataEntry metadataEntry = transactionLogAccess.getMetadataEntry(SESSION, HDFS_FILE_SYSTEM_FACTORY.create(SESSION), tableSnapshot);
        return new DeltaLakeTableHandle(
                schemaTableName.getSchemaName(),
                schemaTableName.getTableName(),
                EXTERNAL_TABLE,
                tableLocation,
                metadataEntry,
                new ProtocolEntry(1, 2, Optional.empty(), Optional.empty()),
                TupleDomain.all(),
                TupleDomain.all(),
                false,
                Optional.empty(),
                Optional.empty(),
                0,
                false);
    }

    private TableSnapshot loadSnapshot(DeltaLakeTableHandle tableHandle)
    {
        try {
            return transactionLogAccess.loadSnapshot(SESSION, tableHandle, Optional.empty(), Optional.empty());
        }
        catch (IOException e) {
            throw new RuntimeException(e);
        }
    }

    private static class CountingTransactionLogAccess
            extends TransactionLogAccess
    {
        private final AtomicInteger activeFilesLoads = new AtomicInteger();
        private final AtomicBoolean blockNextLoad = new AtomicBoolean();
        private final CountDownLatch loadBlocked = new CountDownLatch(1);
        private final CountDownLatch loadReleased = new CountDownLatch(1);
        private volatile boolean failActiveFilesLoads;

        public CountingTransactionLogAccess(TypeManager typeManager)
        {
            super(typeManager,
                    new CheckpointSchemaManager(typeManager),
                    new DeltaLakeConfig(),
                    new FileFormatDataSourceStats(),
                    new DefaultDeltaLakeFileSystemFactory(HDFS_FILE_SYSTEM_FACTORY, new NoOpTableCredentialsProvider()),
                    new ParquetReaderConfig(),
                    newDirectExecutorService(),
                    new FileSystemTransactionLogReaderFactory(new DefaultDeltaLakeFileSystemFactory(HDFS_FILE_SYSTEM_FACTORY, new NoOpTableCredentialsProvider())));
        }

        @Override
        public Stream<AddFileEntry> getActiveFiles(ConnectorSession session, DeltaLakeTableHandle tableHandle, Optional<DeltaLakeTableCredentials> tableCredentials, TableSnapshot tableSnapshot)
        {
            activeFilesLoads.incrementAndGet();
            if (blockNextLoad.compareAndSet(true, false)) {
                loadBlocked.countDown();
                try {
                    loadReleased.await();
                }
                catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    throw new RuntimeException(e);
                }
            }
            if (failActiveFilesLoads) {
                throw new TrinoException(DELTA_LAKE_INVALID_SCHEMA, "Failed to load active files");
            }
            return super.getActiveFiles(session, tableHandle, tableCredentials, tableSnapshot);
        }

        public void blockNextLoad()
        {
            blockNextLoad.set(true);
        }

        public void awaitBlockedLoad()
                throws InterruptedException
        {
            loadBlocked.await();
        }

        public void releaseLoad()
        {
            loadReleased.countDown();
        }

        public void failActiveFilesLoads()
        {
            failActiveFilesLoads = true;
        }

        public int activeFilesLoads()
        {
            return activeFilesLoads.get();
        }
    }

    private static class InMemoryExtendedStatisticsAccess
            implements ExtendedStatisticsAccess
    {
        private final Map<String, ExtendedStatistics> statistics = new ConcurrentHashMap<>();

        @Override
        public Optional<ExtendedStatistics> readExtendedStatistics(ConnectorSession session, SchemaTableName schemaTableName, String tableLocation, Optional<DeltaLakeTableCredentials> tableCredentials)
        {
            return Optional.ofNullable(statistics.get(tableLocation));
        }

        @Override
        public void updateExtendedStatistics(ConnectorSession session, SchemaTableName schemaTableName, String tableLocation, Optional<DeltaLakeTableCredentials> tableCredentials, ExtendedStatistics statistics)
        {
            this.statistics.put(tableLocation, statistics);
        }

        @Override
        public void deleteExtendedStatistics(ConnectorSession session, SchemaTableName schemaTableName, String tableLocation, Optional<DeltaLakeTableCredentials> tableCredentials)
        {
            statistics.remove(tableLocation);
        }
    }
}
