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
package io.trino.plugin.deltalake;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ImmutableSet;
import io.airlift.json.JsonCodecFactory;
import io.airlift.units.DataSize;
import io.trino.filesystem.Location;
import io.trino.filesystem.cache.NoopSplitAffinityProvider;
import io.trino.filesystem.memory.MemoryFileSystemFactory;
import io.trino.metastore.HiveMetastoreFactory;
import io.trino.plugin.base.metrics.FileFormatDataSourceStats;
import io.trino.plugin.deltalake.metastore.DeltaLakeTableMetadataScheduler;
import io.trino.plugin.deltalake.metastore.DeltaLakeTableOperationsProvider;
import io.trino.plugin.deltalake.metastore.file.DeltaLakeFileMetastoreTableOperationsProvider;
import io.trino.plugin.deltalake.statistics.CachingExtendedStatisticsAccess;
import io.trino.plugin.deltalake.statistics.CachingTableStatisticsProvider;
import io.trino.plugin.deltalake.statistics.ExtendedStatistics;
import io.trino.plugin.deltalake.statistics.MetaDirStatisticsAccess;
import io.trino.plugin.deltalake.transactionlog.AddFileEntry;
import io.trino.plugin.deltalake.transactionlog.DeletionVectorEntry;
import io.trino.plugin.deltalake.transactionlog.DeltaLakeSchemaSupport;
import io.trino.plugin.deltalake.transactionlog.MetadataEntry;
import io.trino.plugin.deltalake.transactionlog.ProtocolEntry;
import io.trino.plugin.deltalake.transactionlog.TableSnapshot;
import io.trino.plugin.deltalake.transactionlog.TransactionLogAccess;
import io.trino.plugin.deltalake.transactionlog.checkpoint.CheckpointSchemaManager;
import io.trino.plugin.deltalake.transactionlog.checkpoint.CheckpointWriterManager;
import io.trino.plugin.deltalake.transactionlog.checkpoint.LastCheckpoint;
import io.trino.plugin.deltalake.transactionlog.reader.FileSystemTransactionLogReaderFactory;
import io.trino.plugin.deltalake.transactionlog.reader.TransactionLogReaderFactory;
import io.trino.plugin.deltalake.transactionlog.writer.FileSystemTransactionLogWriterFactory;
import io.trino.plugin.deltalake.transactionlog.writer.NoIsolationSynchronizer;
import io.trino.plugin.deltalake.transactionlog.writer.TransactionLogSynchronizerManager;
import io.trino.plugin.hive.HiveColumnHandle;
import io.trino.plugin.hive.HiveTransactionHandle;
import io.trino.plugin.hive.parquet.ParquetReaderConfig;
import io.trino.plugin.hive.parquet.ParquetWriterConfig;
import io.trino.spi.NodeVersion;
import io.trino.spi.SplitWeight;
import io.trino.spi.connector.ConnectorExpressionEvaluator;
import io.trino.spi.connector.ConnectorSession;
import io.trino.spi.connector.ConnectorSplit;
import io.trino.spi.connector.ConnectorSplitSource;
import io.trino.spi.connector.Constraint;
import io.trino.spi.connector.DynamicFilterSnapshot;
import io.trino.spi.predicate.Domain;
import io.trino.spi.predicate.TupleDomain;
import io.trino.spi.predicate.ValueSet;
import io.trino.spi.type.RowType;
import io.trino.spi.type.TypeManager;
import io.trino.testing.TestingConnectorContext;
import io.trino.testing.TestingConnectorSession;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Optional;
import java.util.OptionalInt;
import java.util.concurrent.ExecutionException;
import java.util.stream.Collectors;
import java.util.stream.Stream;

import static com.google.common.util.concurrent.MoreExecutors.newDirectExecutorService;
import static io.airlift.json.JsonCodec.jsonCodec;
import static io.airlift.slice.Slices.utf8Slice;
import static io.trino.hdfs.HdfsTestUtils.HDFS_FILE_SYSTEM_FACTORY;
import static io.trino.node.TestingInternalNodeManager.CURRENT_NODE;
import static io.trino.plugin.deltalake.DeltaLakeColumnType.REGULAR;
import static io.trino.plugin.deltalake.metastore.DeltaTableType.MANAGED_TABLE;
import static io.trino.plugin.deltalake.transactionlog.DeltaLakeSchemaSupport.ColumnMappingMode.NONE;
import static io.trino.plugin.hive.metastore.file.TestingFileHiveMetastore.createTestingFileHiveMetastore;
import static io.trino.spi.predicate.Range.greaterThanOrEqual;
import static io.trino.spi.type.VarcharType.VARCHAR;
import static io.trino.type.InternalTypeManager.TESTING_TYPE_MANAGER;
import static java.lang.Math.clamp;
import static org.assertj.core.api.Assertions.assertThat;

public class TestDeltaLakeSplitManager
{
    private static final String TABLE_PATH = "/path/to/a/table";
    private static final String FILE_PATH = "directory/file";
    private static final String FULL_PATH = TABLE_PATH + "/" + FILE_PATH;
    private static final MetadataEntry metadataEntry = new MetadataEntry(
            "id",
            "name",
            "description",
            new MetadataEntry.Format("provider", ImmutableMap.of()),
            "{\"type\":\"struct\",\"fields\":[{\"name\":\"val\",\"type\":\"double\",\"nullable\":true,\"metadata\":{}}]}",
            ImmutableList.of(),
            ImmutableMap.of(),
            0);
    private static final MetadataEntry nestedMetadataEntry = new MetadataEntry(
            "id",
            "nested",
            "description",
            new MetadataEntry.Format("provider", ImmutableMap.of()),
            """
            {"type":"struct","fields":[
              {"name":"id","type":"integer","nullable":false,"metadata":{}},
              {"name":"meta","type":{"type":"struct","fields":[
                {"name":"k","type":"integer","nullable":true,"metadata":{}},
                {"name":"v","type":"string","nullable":true,"metadata":{}}
              ]},"nullable":true,"metadata":{}}
            ]}
            """,
            ImmutableList.of(),
            ImmutableMap.of(),
            0);
    private static final MetadataEntry nameMappedNestedMetadataEntry = new MetadataEntry(
            "id",
            "nested_name_mapped",
            "description",
            new MetadataEntry.Format("provider", ImmutableMap.of()),
            """
            {"type":"struct","fields":[
              {"name":"id","type":"integer","nullable":false,"metadata":{"delta.columnMapping.physicalName":"id_physical"}},
              {"name":"meta","type":{"type":"struct","fields":[
                {"name":"k","type":"integer","nullable":true,"metadata":{"delta.columnMapping.physicalName":"k_physical"}},
                {"name":"v","type":"string","nullable":true,"metadata":{"delta.columnMapping.physicalName":"v_physical"}}
              ]},"nullable":true,"metadata":{"delta.columnMapping.physicalName":"meta_physical"}}
            ]}
            """,
            ImmutableList.of(),
            ImmutableMap.of("delta.columnMapping.mode", "name"),
            0);
    private static final ProtocolEntry nestedProtocolEntry = new ProtocolEntry(1, 2, Optional.empty(), Optional.empty());
    private static final ProtocolEntry nameMappedNestedProtocolEntry = new ProtocolEntry(1, 2, Optional.empty(), Optional.empty());
    private static final DeltaLakeTableHandle tableHandle = new DeltaLakeTableHandle(
            "schema",
            "table",
            MANAGED_TABLE,
            TABLE_PATH,
            metadataEntry,
            new ProtocolEntry(1, 2, Optional.empty(), Optional.empty()),
            TupleDomain.all(),
            TupleDomain.all(),
            false,
            Optional.empty(),
            Optional.empty(),
            0,
            false);
    private static final DeltaLakeTableHandle optimizeTableHandle = new DeltaLakeTableHandle(
            "schema",
            "table",
            MANAGED_TABLE,
            TABLE_PATH,
            metadataEntry,
            new ProtocolEntry(1, 2, Optional.empty(), Optional.empty()),
            TupleDomain.all(),
            TupleDomain.all(),
            ImmutableSet.of(),
            false,
            Optional.empty(),
            Optional.empty(),
            false,
            true, // isOptimize
            Optional.of(DataSize.ofBytes(1_000_000)),
            0,
            false);
    private final HiveTransactionHandle transactionHandle = new HiveTransactionHandle(true);

    @Test
    public void testAbsolutePathSplits()
            throws Exception
    {
        testAbsolutePathSplits("file://path/to/file", "file://path/to/file");
        testAbsolutePathSplits("abfs://ct@st.dfs.core.windows.net/path/to/file", "abfs://ct@st.dfs.core.windows.net/path/to/file");
        testAbsolutePathSplits("hdfs://path/to/file", "hdfs://path/to/file");
        testAbsolutePathSplits("s3://my-s3-bucket/path/to//file", "s3://my-s3-bucket/path/to//file");
        testAbsolutePathSplits("s3://my-s3-bucket/path/to//file/", "s3://my-s3-bucket/path/to//file/");
        testAbsolutePathSplits("gs://my-gcp-bucket/path/to/file", "gs://my-gcp-bucket/path/to/file");
        testAbsolutePathSplits("abfs://ct@st.dfs.core.windows.net/+ab+/a%25/a%2525/path/to/file", "abfs://ct@st.dfs.core.windows.net/+ab+/a%/a%25/path/to/file");
    }

    private void testAbsolutePathSplits(String absoluteRawEncodedFilePath, String absoluteDecodedParsedFilePath)
            throws Exception
    {
        long fileSize = 20_000;
        List<AddFileEntry> addFileEntries = ImmutableList.of(addFileEntryOfSize(absoluteRawEncodedFilePath, fileSize));
        DeltaLakeConfig deltaLakeConfig = new DeltaLakeConfig()
                .setMaxSplitSize(DataSize.ofBytes(5_000));
        double minimumAssignedSplitWeight = deltaLakeConfig.getMinimumAssignedSplitWeight().toDouble();

        DeltaLakeSplitManager splitManager = setupSplitManager(addFileEntries, deltaLakeConfig);
        List<DeltaLakeSplit> splits = getSplits(splitManager, deltaLakeConfig);
        long maxSplitSize = deltaLakeConfig.getMaxSplitSize().toBytes();
        List<DeltaLakeSplit> expected = ImmutableList.of(
                makeSplit(absoluteDecodedParsedFilePath, 0, 5_000, fileSize, maxSplitSize, minimumAssignedSplitWeight),
                makeSplit(absoluteDecodedParsedFilePath, 5_000, 5_000, fileSize, maxSplitSize, minimumAssignedSplitWeight),
                makeSplit(absoluteDecodedParsedFilePath, 10_000, 5_000, fileSize, maxSplitSize, minimumAssignedSplitWeight),
                makeSplit(absoluteDecodedParsedFilePath, 15_000, 5_000, fileSize, maxSplitSize, minimumAssignedSplitWeight));

        assertThat(splits).isEqualTo(expected);
    }

    @Test
    public void testSplitSizes()
            throws ExecutionException, InterruptedException
    {
        long fileSize = 50_000;
        List<AddFileEntry> addFileEntries = ImmutableList.of(addFileEntryOfSize(FILE_PATH, fileSize));
        DeltaLakeConfig deltaLakeConfig = new DeltaLakeConfig()
                .setMaxSplitSize(DataSize.ofBytes(20_000));
        double minimumAssignedSplitWeight = deltaLakeConfig.getMinimumAssignedSplitWeight().toDouble();

        DeltaLakeSplitManager splitManager = setupSplitManager(addFileEntries, deltaLakeConfig);
        List<DeltaLakeSplit> splits = getSplits(splitManager, deltaLakeConfig);

        long maxSplitSize = deltaLakeConfig.getMaxSplitSize().toBytes();
        List<DeltaLakeSplit> expected = ImmutableList.of(
                makeSplit(FULL_PATH, 0, 20_000, fileSize, maxSplitSize, minimumAssignedSplitWeight),
                makeSplit(FULL_PATH, 20_000, 20_000, fileSize, maxSplitSize, minimumAssignedSplitWeight),
                makeSplit(FULL_PATH, 40_000, 10_000, fileSize, maxSplitSize, minimumAssignedSplitWeight));

        assertThat(splits).isEqualTo(expected);
    }

    @Test
    public void testSplitsFromMultipleFiles()
            throws ExecutionException, InterruptedException
    {
        long firstFileSize = 1_000;
        long secondFileSize = 20_000;
        List<AddFileEntry> addFileEntries = ImmutableList.of(addFileEntryOfSize(FILE_PATH, firstFileSize), addFileEntryOfSize(FILE_PATH, secondFileSize));
        DeltaLakeConfig deltaLakeConfig = new DeltaLakeConfig()
                .setMaxSplitSize(DataSize.ofBytes(10_000));
        double minimumAssignedSplitWeight = deltaLakeConfig.getMinimumAssignedSplitWeight().toDouble();

        DeltaLakeSplitManager splitManager = setupSplitManager(addFileEntries, deltaLakeConfig);

        List<DeltaLakeSplit> splits = getSplits(splitManager, deltaLakeConfig);
        long maxSplitSize = deltaLakeConfig.getMaxSplitSize().toBytes();
        List<DeltaLakeSplit> expected = ImmutableList.of(
                makeSplit(FULL_PATH, 0, 1_000, firstFileSize, maxSplitSize, minimumAssignedSplitWeight),
                makeSplit(FULL_PATH, 0, 10_000, secondFileSize, maxSplitSize, minimumAssignedSplitWeight),
                makeSplit(FULL_PATH, 10_000, 10_000, secondFileSize, maxSplitSize, minimumAssignedSplitWeight));
        assertThat(splits).isEqualTo(expected);
    }

    @Test
    public void testOptimizeSingleFileWithDeletionVector()
            throws ExecutionException, InterruptedException
    {
        AddFileEntry fileWithDv = addFileEntryWithDeletionVector(FILE_PATH, 100L);
        DeltaLakeConfig config = new DeltaLakeConfig();
        DeltaLakeSplitManager splitManager = setupSplitManager(ImmutableList.of(fileWithDv), config);

        ConnectorSplitSource splitSource = splitManager.getSplits(
                transactionHandle,
                testingConnectorSessionWithConfig(config),
                optimizeTableHandle,
                ImmutableSet.of(),
                Constraint.alwaysTrue());

        List<ConnectorSplit> splits = splitSource.getNextBatch(10, new DynamicFilterSnapshot(TupleDomain.all(), true)).get();

        assertThat(splits).hasSize(1);
    }

    @Test
    public void testNestedRowStatisticsPruneFiles()
            throws ExecutionException, InterruptedException
    {
        DeltaLakeColumnHandle nestedValue = nestedValueColumnHandle();
        DeltaLakeTableHandle nestedTableHandle = nestedTableHandle(
                nestedMetadataEntry,
                nestedProtocolEntry,
                nestedValue,
                Domain.singleValue(VARCHAR, utf8Slice("val_3")));

        DeltaLakeConfig config = new DeltaLakeConfig().setMaxSplitSize(DataSize.ofBytes(1_000_000));
        DeltaLakeSplitManager splitManager = setupSplitManager(nestedStatisticsFiles(), config, nestedTableHandle);

        List<DeltaLakeSplit> splits = getSplits(splitManager, config, nestedTableHandle);

        assertThat(splits).extracting(DeltaLakeSplit::path)
                .containsExactly(TABLE_PATH + "/file-3.parquet");
    }

    @Test
    public void testNestedRowStatisticsPruneAllFilesForNonMatchingPredicate()
            throws ExecutionException, InterruptedException
    {
        DeltaLakeColumnHandle nestedValue = nestedValueColumnHandle();
        DeltaLakeTableHandle nestedTableHandle = nestedTableHandle(
                nestedMetadataEntry,
                nestedProtocolEntry,
                nestedValue,
                Domain.create(ValueSet.ofRanges(greaterThanOrEqual(VARCHAR, utf8Slice("zzz"))), false));

        DeltaLakeConfig config = new DeltaLakeConfig().setMaxSplitSize(DataSize.ofBytes(1_000_000));
        DeltaLakeSplitManager splitManager = setupSplitManager(nestedStatisticsFiles(), config, nestedTableHandle);

        assertThat(getSplits(splitManager, config, nestedTableHandle)).isEmpty();
    }

    @Test
    public void testNestedRowStatisticsPruneFilesWithNameColumnMapping()
            throws ExecutionException, InterruptedException
    {
        DeltaLakeColumnHandle nestedValue = nestedValueColumnHandle(nameMappedNestedMetadataEntry, nameMappedNestedProtocolEntry);
        DeltaLakeTableHandle nestedTableHandle = nestedTableHandle(
                nameMappedNestedMetadataEntry,
                nameMappedNestedProtocolEntry,
                nestedValue,
                Domain.singleValue(VARCHAR, utf8Slice("val_3")));

        DeltaLakeConfig config = new DeltaLakeConfig().setMaxSplitSize(DataSize.ofBytes(1_000_000));
        DeltaLakeSplitManager splitManager = setupSplitManager(
                nestedStatisticsFiles("meta_physical", "k_physical", "v_physical"),
                config,
                nestedTableHandle);

        assertThat(getSplits(splitManager, config, nestedTableHandle))
                .extracting(DeltaLakeSplit::path)
                .containsExactly(TABLE_PATH + "/file-3.parquet");
    }

    @Test
    public void testNestedRowPredicateIsPushedToParquet()
    {
        DeltaLakeColumnHandle nestedValue = nestedValueColumnHandle();
        Domain domain = Domain.singleValue(VARCHAR, utf8Slice("val_3"));

        TupleDomain<HiveColumnHandle> parquetPredicate = DeltaLakePageSourceProvider.getParquetTupleDomain(
                TupleDomain.withColumnDomains(ImmutableMap.of(nestedValue, domain)),
                NONE,
                ImmutableMap.of());

        assertThat(parquetPredicate.getDomains().orElseThrow())
                .containsEntry(nestedValue.toHiveColumnHandle(), domain);
    }

    private static DeltaLakeTableHandle nestedTableHandle(
            MetadataEntry metadataEntry,
            ProtocolEntry protocolEntry,
            DeltaLakeColumnHandle column,
            Domain domain)
    {
        return new DeltaLakeTableHandle(
                "schema",
                "nested",
                MANAGED_TABLE,
                TABLE_PATH,
                metadataEntry,
                protocolEntry,
                TupleDomain.all(),
                TupleDomain.withColumnDomains(ImmutableMap.of(column, domain)),
                false,
                Optional.empty(),
                Optional.empty(),
                0,
                false);
    }

    private static DeltaLakeColumnHandle nestedValueColumnHandle()
    {
        return nestedValueColumnHandle(nestedMetadataEntry, nestedProtocolEntry);
    }

    private static DeltaLakeColumnHandle nestedValueColumnHandle(MetadataEntry metadataEntry, ProtocolEntry protocolEntry)
    {
        DeltaLakeColumnMetadata metadata = DeltaLakeSchemaSupport.extractSchema(metadataEntry, protocolEntry, TESTING_TYPE_MANAGER).stream()
                .filter(column -> column.name().equals("meta"))
                .findFirst()
                .orElseThrow();
        RowType physicalType = (RowType) metadata.physicalColumnType();
        return new DeltaLakeColumnHandle(
                metadata.name(),
                metadata.type(),
                metadata.fieldId(),
                metadata.physicalName(),
                metadata.physicalColumnType(),
                REGULAR,
                Optional.of(new DeltaLakeColumnProjectionInfo(
                        VARCHAR,
                        ImmutableList.of(1),
                        ImmutableList.of(physicalType.getFields().get(1).getName().orElseThrow()))));
    }

    private static List<AddFileEntry> nestedStatisticsFiles()
    {
        return nestedStatisticsFiles("meta", "k", "v");
    }

    private static List<AddFileEntry> nestedStatisticsFiles(String baseColumnName, String keyColumnName, String valueColumnName)
    {
        ImmutableList.Builder<AddFileEntry> files = ImmutableList.builder();
        for (int value = 1; value <= 5; value++) {
            String stats =
                    """
                    {
                      "numRecords": 1,
                      "minValues": {"%2$s": {"%3$s": %1$d, "%4$s": "val_%1$d"}},
                      "maxValues": {"%2$s": {"%3$s": %1$d, "%4$s": "val_%1$d"}},
                      "nullCount": {"%2$s": {"%3$s": 0, "%4$s": 0}}
                    }
                    """.formatted(value, baseColumnName, keyColumnName, valueColumnName);
            files.add(new AddFileEntry(
                    "file-%d.parquet".formatted(value),
                    ImmutableMap.of(),
                    100,
                    0,
                    true,
                    Optional.of(stats),
                    Optional.empty(),
                    ImmutableMap.of(),
                    Optional.empty()));
        }
        return files.build();
    }

    private DeltaLakeSplitManager setupSplitManager(List<AddFileEntry> addFileEntries, DeltaLakeConfig deltaLakeConfig)
    {
        return setupSplitManager(addFileEntries, deltaLakeConfig, tableHandle);
    }

    private DeltaLakeSplitManager setupSplitManager(
            List<AddFileEntry> addFileEntries,
            DeltaLakeConfig deltaLakeConfig,
            DeltaLakeTableHandle tableHandle)
    {
        TestingConnectorContext context = new TestingConnectorContext();
        TypeManager typeManager = context.getTypeManager();

        DeltaLakeFileSystemFactory fileSystemFactory = new DefaultDeltaLakeFileSystemFactory(HDFS_FILE_SYSTEM_FACTORY, new NoOpTableCredentialsProvider());
        TransactionLogAccess transactionLogAccess = new TransactionLogAccess(
                typeManager,
                new CheckpointSchemaManager(typeManager),
                deltaLakeConfig,
                new FileFormatDataSourceStats(),
                fileSystemFactory,
                new ParquetReaderConfig(),
                newDirectExecutorService(),
                new FileSystemTransactionLogReaderFactory(fileSystemFactory))
        {
            @Override
            public Stream<AddFileEntry> getActiveFiles(
                    ConnectorSession session,
                    DeltaLakeTableHandle tableHandle,
                    Optional<DeltaLakeTableCredentials> tableCredentials,
                    TableSnapshot tableSnapshot)
            {
                return addFileEntries.stream();
            }
        };

        CheckpointWriterManager checkpointWriterManager = new CheckpointWriterManager(
                typeManager,
                new CheckpointSchemaManager(typeManager),
                new DefaultDeltaLakeFileSystemFactory(HDFS_FILE_SYSTEM_FACTORY, new NoOpTableCredentialsProvider()),
                new NodeVersion("test_version"),
                transactionLogAccess,
                new FileFormatDataSourceStats(),
                jsonCodec(LastCheckpoint.class),
                new DeltaLakeConfig(),
                new ParquetWriterConfig(),
                newDirectExecutorService());

        TransactionLogReaderFactory transactionLogReaderFactory = new FileSystemTransactionLogReaderFactory(fileSystemFactory);
        HiveMetastoreFactory hiveMetastoreFactory = HiveMetastoreFactory.ofInstance(createTestingFileHiveMetastore(new MemoryFileSystemFactory(), Location.of("memory:///")), false);
        CachingExtendedStatisticsAccess statisticsAccess = new CachingExtendedStatisticsAccess(new MetaDirStatisticsAccess(new DefaultDeltaLakeFileSystemFactory(HDFS_FILE_SYSTEM_FACTORY, new NoOpTableCredentialsProvider()), new JsonCodecFactory().jsonCodec(ExtendedStatistics.class)), new DeltaLakeConfig());
        DeltaLakeTableOperationsProvider tableOperationsProvider = new DeltaLakeFileMetastoreTableOperationsProvider(hiveMetastoreFactory, hiveMetastoreFactory);
        DeltaLakeMetadataFactory metadataFactory = new DeltaLakeMetadataFactory(
                hiveMetastoreFactory,
                new DefaultDeltaLakeFileSystemFactory(HDFS_FILE_SYSTEM_FACTORY, new NoOpTableCredentialsProvider()),
                transactionLogAccess,
                typeManager,
                new DeltaLakeConfig(),
                jsonCodec(DataFileInfo.class),
                jsonCodec(DeltaLakeMergeResult.class),
                new FileSystemTransactionLogWriterFactory(new TransactionLogSynchronizerManager(ImmutableMap.of(), new NoIsolationSynchronizer(new DefaultDeltaLakeFileSystemFactory(HDFS_FILE_SYSTEM_FACTORY, new NoOpTableCredentialsProvider())))),
                CURRENT_NODE,
                checkpointWriterManager,
                statisticsAccess,
                new CachingTableStatisticsProvider(typeManager, transactionLogAccess, statisticsAccess, new DeltaLakeConfig()),
                true,
                false,
                new NodeVersion("test_version"),
                new DeltaLakeTableMetadataScheduler(CURRENT_NODE, TESTING_TYPE_MANAGER, tableOperationsProvider, Integer.MAX_VALUE, new DeltaLakeConfig()),
                tableOperationsProvider,
                newDirectExecutorService(),
                transactionLogReaderFactory,
                ConnectorExpressionEvaluator.NO_OP,
                new NoOpTableCredentialsProvider());

        ConnectorSession session = testingConnectorSessionWithConfig(deltaLakeConfig);
        DeltaLakeTransactionManager deltaLakeTransactionManager = new DeltaLakeTransactionManager(metadataFactory);
        deltaLakeTransactionManager.begin(transactionHandle);
        deltaLakeTransactionManager.get(transactionHandle, session.getIdentity()).getSnapshot(session, tableHandle);
        return new DeltaLakeSplitManager(
                typeManager,
                transactionLogAccess,
                newDirectExecutorService(),
                deltaLakeConfig,
                new DefaultDeltaLakeFileSystemFactory(HDFS_FILE_SYSTEM_FACTORY, new NoOpTableCredentialsProvider()),
                deltaLakeTransactionManager,
                new NoopSplitAffinityProvider(),
                ConnectorExpressionEvaluator.NO_OP);
    }

    private AddFileEntry addFileEntryOfSize(String path, long fileSize)
    {
        return new AddFileEntry(path, ImmutableMap.of(), fileSize, 0, false, Optional.empty(), Optional.empty(), ImmutableMap.of(), Optional.empty());
    }

    private AddFileEntry addFileEntryWithDeletionVector(String path, long fileSize)
    {
        DeletionVectorEntry dvEntry = new DeletionVectorEntry(
                "u",
                "random_id",
                OptionalInt.empty(),
                1,
                1);

        return new AddFileEntry(
                path,
                ImmutableMap.of(),
                fileSize,
                0L,
                false,
                Optional.empty(),
                Optional.empty(),
                ImmutableMap.of(),
                Optional.of(dvEntry));
    }

    private DeltaLakeSplit makeSplit(String path, long start, long splitSize, long fileSize, long maxSplitSize, double minimumAssignedSplitWeight)
    {
        SplitWeight splitWeight = SplitWeight.fromProportion(clamp((double) splitSize / maxSplitSize, minimumAssignedSplitWeight, 1.0));
        return new DeltaLakeSplit(path, start, splitSize, fileSize, Optional.empty(), 0, Optional.empty(), Optional.empty(), splitWeight, TupleDomain.all(), ImmutableMap.of());
    }

    private List<DeltaLakeSplit> getSplits(DeltaLakeSplitManager splitManager, DeltaLakeConfig deltaLakeConfig)
            throws ExecutionException, InterruptedException
    {
        return getSplits(splitManager, deltaLakeConfig, tableHandle);
    }

    private List<DeltaLakeSplit> getSplits(
            DeltaLakeSplitManager splitManager,
            DeltaLakeConfig deltaLakeConfig,
            DeltaLakeTableHandle tableHandle)
            throws ExecutionException, InterruptedException
    {
        ConnectorSplitSource splitSource = splitManager.getSplits(
                transactionHandle,
                testingConnectorSessionWithConfig(deltaLakeConfig),
                tableHandle,
                ImmutableSet.of(),
                Constraint.alwaysTrue());
        ImmutableList.Builder<DeltaLakeSplit> splits = ImmutableList.builder();
        while (!splitSource.isFinished()) {
            List<ConnectorSplit> nextBatch = splitSource.getNextBatch(10, new DynamicFilterSnapshot(TupleDomain.all(), true)).get();
            splits.addAll(
                    nextBatch.stream()
                            .map(split -> (DeltaLakeSplit) split)
                            .collect(Collectors.toList()));
        }
        return splits.build();
    }

    private ConnectorSession testingConnectorSessionWithConfig(DeltaLakeConfig deltaLakeConfig)
    {
        DeltaLakeSessionProperties sessionProperties = new DeltaLakeSessionProperties(deltaLakeConfig, new ParquetReaderConfig(), new ParquetWriterConfig());
        return TestingConnectorSession.builder()
                .setPropertyMetadata(sessionProperties.getSessionProperties())
                .build();
    }
}
