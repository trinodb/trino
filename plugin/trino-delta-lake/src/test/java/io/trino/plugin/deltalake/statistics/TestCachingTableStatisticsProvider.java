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

import java.io.IOException;
import java.util.Optional;
import java.util.OptionalInt;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.Stream;

import static com.google.common.util.concurrent.MoreExecutors.newDirectExecutorService;
import static io.trino.hdfs.HdfsTestUtils.HDFS_FILE_SYSTEM_FACTORY;
import static io.trino.plugin.deltalake.DeltaLakeColumnType.REGULAR;
import static io.trino.plugin.deltalake.DeltaLakeErrorCode.DELTA_LAKE_INVALID_SCHEMA;
import static io.trino.plugin.deltalake.DeltaTestingConnectorSession.SESSION;
import static io.trino.plugin.deltalake.TestingDeltaLakeUtils.createTable;
import static io.trino.plugin.deltalake.metastore.DeltaTableType.EXTERNAL_TABLE;
import static io.trino.spi.type.DoubleType.DOUBLE;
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
        CachingTableStatisticsProvider provider = new CachingTableStatisticsProvider(
                new FileBasedTableStatisticsProvider(typeManager, transactionLogAccess, statisticsAccess),
                new DeltaLakeConfig());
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
    public void testCacheDisabledWithZeroTtl()
    {
        DeltaLakeConfig config = new DeltaLakeConfig().setTableStatisticsCacheTtl(new Duration(0, SECONDS));
        CachingTableStatisticsProvider provider = new CachingTableStatisticsProvider(
                new FileBasedTableStatisticsProvider(typeManager, transactionLogAccess, createStatisticsAccess(config)),
                config);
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
            CachingTableStatisticsProvider provider = new CachingTableStatisticsProvider(
                    new FileBasedTableStatisticsProvider(typeManager, transactionLogAccess, statisticsAccess),
                    config);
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
            if (failActiveFilesLoads) {
                throw new TrinoException(DELTA_LAKE_INVALID_SCHEMA, "Failed to load active files");
            }
            return super.getActiveFiles(session, tableHandle, tableCredentials, tableSnapshot);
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
}
