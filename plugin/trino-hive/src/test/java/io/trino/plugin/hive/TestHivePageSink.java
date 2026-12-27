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

import com.google.common.base.Joiner;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ImmutableSet;
import io.airlift.slice.Slices;
import io.airlift.units.DataSize;
import io.trino.filesystem.FileEntry;
import io.trino.filesystem.FileIterator;
import io.trino.filesystem.Location;
import io.trino.filesystem.TrinoFileSystemFactory;
import io.trino.filesystem.memory.MemoryFileSystemFactory;
import io.trino.metastore.Column;
import io.trino.metastore.HiveMetastore;
import io.trino.metastore.HiveMetastoreFactory;
import io.trino.metastore.SortingColumn;
import io.trino.metastore.Table;
import io.trino.operator.FlatHashStrategyCompiler;
import io.trino.operator.GroupByHashPageIndexerFactory;
import io.trino.operator.NullSafeHashCompiler;
import io.trino.plugin.hive.HiveWritableTableHandle.BucketInfo;
import io.trino.plugin.hive.acid.AcidTransaction;
import io.trino.plugin.hive.metastore.HivePageSinkMetadata;
import io.trino.spi.Page;
import io.trino.spi.PageBuilder;
import io.trino.spi.SplitWeight;
import io.trino.spi.block.Block;
import io.trino.spi.block.BlockBuilder;
import io.trino.spi.block.RowBlock;
import io.trino.spi.block.RunLengthEncodedBlock;
import io.trino.spi.connector.ConnectorMergeSink;
import io.trino.spi.connector.ConnectorPageSink;
import io.trino.spi.connector.ConnectorPageSource;
import io.trino.spi.connector.ConnectorTableHandle;
import io.trino.spi.connector.DynamicFilter;
import io.trino.spi.connector.MemoryContext;
import io.trino.spi.connector.SchemaTableName;
import io.trino.spi.connector.SourcePage;
import io.trino.spi.security.ConnectorIdentity;
import io.trino.spi.type.Type;
import io.trino.spi.type.TypeOperators;
import io.trino.testing.MaterializedResult;
import io.trino.tpch.LineItem;
import io.trino.tpch.LineItemColumn;
import io.trino.tpch.LineItemGenerator;
import io.trino.tpch.TpchColumnType;
import io.trino.tpch.TpchColumnTypes;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalInt;
import java.util.Set;
import java.util.function.Function;
import java.util.stream.Stream;

import static com.google.common.collect.ImmutableList.toImmutableList;
import static io.airlift.concurrent.MoreFutures.getFutureValue;
import static io.airlift.json.JsonCodec.jsonCodec;
import static io.airlift.units.DataSize.Unit.BYTE;
import static io.airlift.units.DataSize.Unit.MEGABYTE;
import static io.trino.block.BlockAssertions.createIntsBlock;
import static io.trino.block.BlockAssertions.createLongsBlock;
import static io.trino.hdfs.HdfsTestUtils.HDFS_FILE_SYSTEM_FACTORY;
import static io.trino.hive.thrift.metastore.hive_metastoreConstants.FILE_INPUT_FORMAT;
import static io.trino.metastore.AcidOperation.MERGE;
import static io.trino.metastore.HiveType.HIVE_LONG;
import static io.trino.metastore.SortingColumn.Order.ASCENDING;
import static io.trino.orc.OrcWriter.OrcOperation.DELETE;
import static io.trino.plugin.hive.HiveColumnHandle.ColumnType.PARTITION_KEY;
import static io.trino.plugin.hive.HiveColumnHandle.ColumnType.REGULAR;
import static io.trino.plugin.hive.HiveColumnHandle.createBaseColumn;
import static io.trino.plugin.hive.HiveCompressionOption.LZ4;
import static io.trino.plugin.hive.HiveCompressionOption.NONE;
import static io.trino.plugin.hive.HiveStorageFormat.AVRO;
import static io.trino.plugin.hive.HiveStorageFormat.ORC;
import static io.trino.plugin.hive.HiveStorageFormat.PARQUET;
import static io.trino.plugin.hive.HiveTestUtils.PAGE_SORTER;
import static io.trino.plugin.hive.HiveTestUtils.getDefaultHiveFileWriterFactories;
import static io.trino.plugin.hive.HiveTestUtils.getDefaultHivePageSourceFactories;
import static io.trino.plugin.hive.HiveTestUtils.getHiveSession;
import static io.trino.plugin.hive.LocationHandle.WriteMode.DIRECT_TO_TARGET_EXISTING_DIRECTORY;
import static io.trino.plugin.hive.LocationHandle.WriteMode.DIRECT_TO_TARGET_NEW_DIRECTORY;
import static io.trino.plugin.hive.TableType.MANAGED_TABLE;
import static io.trino.plugin.hive.acid.AcidSchema.ACID_COLUMN_NAMES;
import static io.trino.plugin.hive.acid.AcidSchema.createAcidColumnTrinoTypes;
import static io.trino.plugin.hive.acid.AcidTransaction.NO_ACID_TRANSACTION;
import static io.trino.plugin.hive.metastore.file.TestingFileHiveMetastore.createTestingFileHiveMetastore;
import static io.trino.plugin.hive.orc.OrcFileWriter.computeBucketValue;
import static io.trino.plugin.hive.util.AcidTables.deleteDeltaSubdir;
import static io.trino.plugin.hive.util.HiveBucketing.BucketingVersion.BUCKETING_V2;
import static io.trino.plugin.hive.util.HiveTypeTranslator.toHiveType;
import static io.trino.plugin.hive.util.SerdeConstants.LIST_COLUMNS;
import static io.trino.plugin.hive.util.SerdeConstants.LIST_COLUMN_TYPES;
import static io.trino.spi.connector.ConnectorMergeSink.DELETE_OPERATION_NUMBER;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.DateType.DATE;
import static io.trino.spi.type.DoubleType.DOUBLE;
import static io.trino.spi.type.IntegerType.INTEGER;
import static io.trino.spi.type.RowType.field;
import static io.trino.spi.type.RowType.rowType;
import static io.trino.spi.type.TinyintType.TINYINT;
import static io.trino.spi.type.VarcharType.VARCHAR;
import static io.trino.spi.type.VarcharType.createUnboundedVarcharType;
import static io.trino.testing.MaterializedResult.materializeSourceDataStream;
import static io.trino.testing.TestingPageSinkId.TESTING_PAGE_SINK_ID;
import static io.trino.tpch.LineItemColumn.SHIP_MODE;
import static io.trino.type.InternalTypeManager.TESTING_TYPE_MANAGER;
import static java.lang.Math.round;
import static java.lang.String.format;
import static java.util.stream.Collectors.toList;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

public class TestHivePageSink
{
    private static final int NUM_ROWS = 1000;
    private static final String SCHEMA_NAME = "test";
    private static final String TABLE_NAME = "test";
    private static final long MERGE_WRITE_ID = 7;
    private static final List<Type> ACID_TYPES = createAcidColumnTrinoTypes(rowType(field("value", BIGINT)));
    private static final int WRITER_0_BUCKET = computeBucketValue(0, 0);
    private static final int WRITER_0_OTHER_STATEMENT_BUCKET = computeBucketValue(0, 1);
    private static final int WRITER_1_BUCKET = computeBucketValue(1, 0);
    private static final int WRITER_2_BUCKET = computeBucketValue(2, 0);
    private static final int WRITER_3_BUCKET = computeBucketValue(3, 0);

    @Test
    void testAllFormats()
            throws Exception
    {
        HiveConfig config = new HiveConfig();
        SortingFileWriterConfig sortingFileWriterConfig = new SortingFileWriterConfig();

        TrinoFileSystemFactory fileSystemFactory = new MemoryFileSystemFactory();
        HiveMetastore metastore = createTestingFileHiveMetastore(fileSystemFactory, Location.of("memory:///metastore"));
        for (HiveStorageFormat format : HiveStorageFormat.values()) {
            if (format == HiveStorageFormat.CSV) {
                // CSV supports only the unbounded VARCHAR type, which is not provided by lineitem
                continue;
            }
            if (format == HiveStorageFormat.REGEX) {
                // REGEX format is readonly
                continue;
            }
            if (format == HiveStorageFormat.ESRI) {
                // ESRI format is readonly
                continue;
            }
            if (format == HiveStorageFormat.ESRI_GEO_JSON) {
                // ESRI_GEO_JSON format is readonly
                continue;
            }
            if (format == HiveStorageFormat.SEQUENCEFILE_PROTOBUF) {
                // SEQUENCEFILE_PROTOBUF format is readonly
                continue;
            }
            config.setHiveStorageFormat(format);
            config.setHiveCompressionCodec(NONE);
            long uncompressedLength = writeTestFile(fileSystemFactory, config, sortingFileWriterConfig, metastore, makeFileName(config));
            assertThat(uncompressedLength).isGreaterThan(0L);

            for (HiveCompressionOption codec : HiveCompressionOption.values()) {
                if (codec == NONE) {
                    continue;
                }
                config.setHiveCompressionCodec(codec);

                // TODO (https://github.com/trinodb/trino/issues/9142) LZ4 is not supported with native Parquet writer
                if (!isSupportedCodec(format, codec)) {
                    assertThatThrownBy(() -> writeTestFile(fileSystemFactory, config, sortingFileWriterConfig, metastore, makeFileName(config)))
                            .hasMessage("Compression codec " + codec + " not supported for " + format.humanName());
                    continue;
                }

                long length = writeTestFile(fileSystemFactory, config, sortingFileWriterConfig, metastore, makeFileName(config));
                assertThat(uncompressedLength > length)
                        .describedAs(format("%s with %s compressed to %s which is not less than %s", format, codec, length, uncompressedLength))
                        .isTrue();
            }
        }
    }

    @Test
    public void testCloseIdleWritersWhenIdleWriterMinFileSizeLimitIsReached()
            throws IOException
    {
        testCloseIdleWriters(DataSize.of(1, BYTE), 2, 1);
    }

    @Test
    public void testCloseIdleWritersWhenIdleWriterMinFileSizeLimitIsNotReached()
            throws IOException
    {
        testCloseIdleWriters(DataSize.of(100, MEGABYTE), 1, 1);
    }

    @Test
    public void testSortingFileWriterMemoryTracking()
    {
        HiveConfig config = new HiveConfig()
                .setHiveStorageFormat(ORC)
                .setHiveCompressionCodec(NONE)
                .setMaxPartitionsPerWriter(1000);
        SortingFileWriterConfig sortingFileWriterConfig = new SortingFileWriterConfig();

        TrinoFileSystemFactory fileSystemFactory = new MemoryFileSystemFactory();
        HiveMetastore metastore = createTestingFileHiveMetastore(fileSystemFactory, Location.of("memory:///metastore"));

        HiveTransactionHandle transaction = new HiveTransactionHandle(false);
        HiveWriterStats stats = new HiveWriterStats();
        List<HiveColumnHandle> columnHandles = getPartitionedColumnHandles(LineItemColumn.ORDER_KEY.getColumnName());
        Location location = makeFileName(config);

        BucketInfo bucketInfo = new BucketInfo(
                ImmutableList.of(LineItemColumn.STATUS.getColumnName()),
                BUCKETING_V2,
                1,
                ImmutableList.of(new SortingColumn(LineItemColumn.STATUS.getColumnName(), ASCENDING)));
        ConnectorPageSink pageSink = createPageSink(
                fileSystemFactory,
                transaction,
                config,
                sortingFileWriterConfig,
                metastore,
                location,
                stats,
                columnHandles,
                ImmutableList.of(LineItemColumn.ORDER_KEY.getColumnName()),
                Optional.of(bucketInfo));
        for (int i = 0; i < 10; i++) {
            int rangeStart = i * 100;
            pageSink.appendPage(createPage(lineItem -> lineItem.orderKey() >= rangeStart && lineItem.orderKey() < rangeStart + 100, 100));
        }

        assertThat(pageSink.getMemoryUsage()).isGreaterThan(40_000_000);
    }

    @Test
    void testMergeSinkSortsDeletedRows()
            throws IOException
    {
        testMergeSinkSortsDeletedRows(new SortingFileWriterConfig(), 0);
    }

    @Test
    void testMergeSinkSortsDeletedRowsWithTemporaryFiles()
            throws IOException
    {
        // each page fills the sort buffer, so adding the next page writes the buffered rows to a temporary file
        testMergeSinkSortsDeletedRows(new SortingFileWriterConfig().setWriterSortBufferSize(DataSize.of(1, BYTE)), 2);
    }

    @Test
    void testMergeSinkSortsDeletedRowsWithCombinedTemporaryFiles()
            throws IOException
    {
        // finishing writes the last page to a third temporary file, so two of the three are combined before the final merge
        testMergeSinkSortsDeletedRows(new SortingFileWriterConfig().setWriterSortBufferSize(DataSize.of(1, BYTE)).setMaxOpenSortFiles(2), 2);
    }

    private static void testMergeSinkSortsDeletedRows(SortingFileWriterConfig sortingFileWriterConfig, int expectedTemporaryFiles)
            throws IOException
    {
        HiveConfig config = new HiveConfig()
                .setHiveStorageFormat(ORC)
                .setHiveCompressionCodec(NONE);
        TrinoFileSystemFactory fileSystemFactory = new MemoryFileSystemFactory();
        Location location = makeFileName(config);

        ConnectorMergeSink mergeSink = createMergeSink(fileSystemFactory, config, sortingFileWriterConfig, location, Optional.empty());
        storeDeletesOfSeveralWriters(mergeSink);
        assertThat(countTemporarySortFiles(fileSystemFactory, location)).isEqualTo(expectedTemporaryFiles);
        getFutureValue(mergeSink.finish());

        // a reader applies only the delete file named like the data file, so the rows of each writer go to its own file
        int delete = DELETE.getOperationNumber();
        assertDeleteFiles(fileSystemFactory, config, location, ImmutableMap.of(
                "bucket_00000", MaterializedResult.resultBuilder(ACID_TYPES)
                        .row(delete, 3L, WRITER_0_BUCKET, 5L, MERGE_WRITE_ID, null)
                        .row(delete, 3L, WRITER_0_OTHER_STATEMENT_BUCKET, 2L, MERGE_WRITE_ID, null)
                        .row(delete, 6L, WRITER_0_BUCKET, 0L, MERGE_WRITE_ID, null)
                        .row(delete, 6L, WRITER_0_BUCKET, 1L, MERGE_WRITE_ID, null)
                        .row(delete, 6L, WRITER_0_BUCKET, 9L, MERGE_WRITE_ID, null)
                        .build(),
                "bucket_00001", MaterializedResult.resultBuilder(ACID_TYPES)
                        .row(delete, 1L, WRITER_1_BUCKET, 6L, MERGE_WRITE_ID, null)
                        .row(delete, 3L, WRITER_1_BUCKET, 4L, MERGE_WRITE_ID, null)
                        .row(delete, 4L, WRITER_1_BUCKET, 3L, MERGE_WRITE_ID, null)
                        .row(delete, 4L, WRITER_1_BUCKET, 8L, MERGE_WRITE_ID, null)
                        .row(delete, 5L, WRITER_1_BUCKET, 2L, MERGE_WRITE_ID, null)
                        .build(),
                "bucket_00003", MaterializedResult.resultBuilder(ACID_TYPES)
                        .row(delete, 2L, WRITER_3_BUCKET, 7L, MERGE_WRITE_ID, null)
                        .row(delete, 6L, WRITER_3_BUCKET, 0L, MERGE_WRITE_ID, null)
                        .build()));
        assertThat(countTemporarySortFiles(fileSystemFactory, location)).isZero();
    }

    @Test
    void testMergeSinksOfOnePartitionUseSeparateTemporaryFiles()
            throws IOException
    {
        HiveConfig config = new HiveConfig()
                .setHiveStorageFormat(ORC)
                .setHiveCompressionCodec(NONE);
        SortingFileWriterConfig sortingFileWriterConfig = new SortingFileWriterConfig().setWriterSortBufferSize(DataSize.of(1, BYTE));
        TrinoFileSystemFactory fileSystemFactory = new MemoryFileSystemFactory();
        Location location = makeFileName(config);

        // the deletes of an unbucketed table are spread over several tasks, so several sinks write the same delete delta
        ConnectorMergeSink firstMergeSink = createMergeSink(fileSystemFactory, config, sortingFileWriterConfig, location, Optional.empty());
        ConnectorMergeSink secondMergeSink = createMergeSink(fileSystemFactory, config, sortingFileWriterConfig, location, Optional.empty());
        firstMergeSink.storeMergedRows(createDeletePage(
                createLongsBlock(6L, 3L, 3L),
                createIntsBlock(WRITER_0_BUCKET, WRITER_2_BUCKET, WRITER_0_BUCKET),
                createLongsBlock(1L, 4L, 5L)));
        secondMergeSink.storeMergedRows(createDeletePage(
                createLongsBlock(5L, 4L),
                createIntsBlock(WRITER_1_BUCKET, WRITER_3_BUCKET),
                createLongsBlock(2L, 8L)));
        firstMergeSink.storeMergedRows(createDeletePage(
                createLongsBlock(2L, 6L),
                createIntsBlock(WRITER_2_BUCKET, WRITER_0_BUCKET),
                createLongsBlock(7L, 0L)));
        secondMergeSink.storeMergedRows(createDeletePage(
                createLongsBlock(1L, 4L),
                createIntsBlock(WRITER_1_BUCKET, WRITER_3_BUCKET),
                createLongsBlock(6L, 3L)));
        assertThat(countTemporarySortFiles(fileSystemFactory, location)).isEqualTo(2);
        getFutureValue(firstMergeSink.finish());
        getFutureValue(secondMergeSink.finish());

        int delete = DELETE.getOperationNumber();
        assertDeleteFiles(fileSystemFactory, config, location, ImmutableMap.of(
                "bucket_00000", MaterializedResult.resultBuilder(ACID_TYPES)
                        .row(delete, 3L, WRITER_0_BUCKET, 5L, MERGE_WRITE_ID, null)
                        .row(delete, 6L, WRITER_0_BUCKET, 0L, MERGE_WRITE_ID, null)
                        .row(delete, 6L, WRITER_0_BUCKET, 1L, MERGE_WRITE_ID, null)
                        .build(),
                "bucket_00001", MaterializedResult.resultBuilder(ACID_TYPES)
                        .row(delete, 1L, WRITER_1_BUCKET, 6L, MERGE_WRITE_ID, null)
                        .row(delete, 5L, WRITER_1_BUCKET, 2L, MERGE_WRITE_ID, null)
                        .build(),
                "bucket_00002", MaterializedResult.resultBuilder(ACID_TYPES)
                        .row(delete, 2L, WRITER_2_BUCKET, 7L, MERGE_WRITE_ID, null)
                        .row(delete, 3L, WRITER_2_BUCKET, 4L, MERGE_WRITE_ID, null)
                        .build(),
                "bucket_00003", MaterializedResult.resultBuilder(ACID_TYPES)
                        .row(delete, 4L, WRITER_3_BUCKET, 3L, MERGE_WRITE_ID, null)
                        .row(delete, 4L, WRITER_3_BUCKET, 8L, MERGE_WRITE_ID, null)
                        .build()));
        assertThat(countTemporarySortFiles(fileSystemFactory, location)).isZero();
    }

    @Test
    void testMergeSinkWritesDeletesOfBucketedTableToBucketFile()
            throws IOException
    {
        HiveConfig config = new HiveConfig()
                .setHiveStorageFormat(ORC)
                .setHiveCompressionCodec(NONE);
        TrinoFileSystemFactory fileSystemFactory = new MemoryFileSystemFactory();
        Location location = makeFileName(config);

        BucketInfo bucketInfo = new BucketInfo(ImmutableList.of("value"), BUCKETING_V2, 4, ImmutableList.of());
        ConnectorMergeSink mergeSink = createMergeSink(fileSystemFactory, config, new SortingFileWriterConfig(), location, Optional.of(bucketInfo));
        // Hive bucketing puts the value 6 in bucket 2 of 4
        mergeSink.storeMergedRows(createDeletePage(
                6L,
                createLongsBlock(6L, 3L, 2L, 3L),
                createIntsBlock(WRITER_0_BUCKET, WRITER_1_BUCKET, WRITER_3_BUCKET, WRITER_0_BUCKET),
                createLongsBlock(1L, 4L, 7L, 5L)));
        getFutureValue(mergeSink.finish());

        // the merge writer of a bucket writes every deleted row it receives to the one delete file of the bucket, sorted by the row ids alone
        int delete = DELETE.getOperationNumber();
        assertDeleteFiles(fileSystemFactory, config, location, ImmutableMap.of(
                "bucket_00002", MaterializedResult.resultBuilder(ACID_TYPES)
                        .row(delete, 2L, WRITER_3_BUCKET, 7L, MERGE_WRITE_ID, null)
                        .row(delete, 3L, WRITER_0_BUCKET, 5L, MERGE_WRITE_ID, null)
                        .row(delete, 3L, WRITER_1_BUCKET, 4L, MERGE_WRITE_ID, null)
                        .row(delete, 6L, WRITER_0_BUCKET, 1L, MERGE_WRITE_ID, null)
                        .build()));
    }

    @Test
    void testMergeSinkAbortAfterFinishRemovesDeleteFiles()
            throws IOException
    {
        HiveConfig config = new HiveConfig()
                .setHiveStorageFormat(ORC)
                .setHiveCompressionCodec(NONE);
        SortingFileWriterConfig sortingFileWriterConfig = new SortingFileWriterConfig().setWriterSortBufferSize(DataSize.of(1, BYTE));
        TrinoFileSystemFactory fileSystemFactory = new MemoryFileSystemFactory();
        Location location = makeFileName(config);

        // a sink is aborted after it finished when the query fails before the sink reports what it wrote
        ConnectorMergeSink mergeSink = createMergeSink(fileSystemFactory, config, sortingFileWriterConfig, location, Optional.empty());
        storeDeletesOfSeveralWriters(mergeSink);
        getFutureValue(mergeSink.finish());
        assertThat(listFileNames(fileSystemFactory, location)).isEqualTo(ImmutableSet.of("bucket_00000", "bucket_00001", "bucket_00003"));
        mergeSink.abort();
        assertThat(listFileNames(fileSystemFactory, location)).isEmpty();
    }

    // The deletes of rows of three writers. The rows of each page are unsorted, and the last page holds the rows of one writer only.
    private static void storeDeletesOfSeveralWriters(ConnectorMergeSink mergeSink)
    {
        mergeSink.storeMergedRows(createDeletePage(
                createLongsBlock(6L, 3L, 3L, 6L, 6L),
                createIntsBlock(WRITER_0_BUCKET, WRITER_1_BUCKET, WRITER_0_BUCKET, WRITER_3_BUCKET, WRITER_0_BUCKET),
                createLongsBlock(1L, 4L, 5L, 0L, 0L)));
        mergeSink.storeMergedRows(createDeletePage(
                createLongsBlock(5L, 3L, 6L, 2L),
                createIntsBlock(WRITER_1_BUCKET, WRITER_0_OTHER_STATEMENT_BUCKET, WRITER_0_BUCKET, WRITER_3_BUCKET),
                createLongsBlock(2L, 2L, 9L, 7L)));
        mergeSink.storeMergedRows(createDeletePage(
                createLongsBlock(4L, 4L, 1L),
                createIntsBlock(WRITER_1_BUCKET, WRITER_1_BUCKET, WRITER_1_BUCKET),
                createLongsBlock(8L, 3L, 6L)));
    }

    private static ConnectorMergeSink createMergeSink(
            TrinoFileSystemFactory fileSystemFactory,
            HiveConfig config,
            SortingFileWriterConfig sortingFileWriterConfig,
            Location location,
            Optional<BucketInfo> bucketInfo)
    {
        HiveMetastore metastore = createTestingFileHiveMetastore(fileSystemFactory, Location.of("memory:///metastore"));
        Table.Builder table = Table.builder()
                .setDatabaseName(SCHEMA_NAME)
                .setTableName(TABLE_NAME)
                .setOwner(Optional.empty())
                .setTableType(MANAGED_TABLE.name())
                .setDataColumns(ImmutableList.of(new Column("value", HIVE_LONG, Optional.empty(), ImmutableMap.of())))
                .setParameters(ImmutableMap.of("transactional", "true"));
        table.getStorageBuilder()
                .setStorageFormat(ORC.toStorageFormat())
                .setLocation(location.toString());
        HiveInsertTableHandle insertHandle = new HiveInsertTableHandle(
                SCHEMA_NAME,
                TABLE_NAME,
                ImmutableList.of(createBaseColumn("value", 0, HIVE_LONG, BIGINT, REGULAR, Optional.empty())),
                new HivePageSinkMetadata(new SchemaTableName(SCHEMA_NAME, TABLE_NAME), Optional.of(table.build()), ImmutableMap.of()),
                new LocationHandle(location, location, DIRECT_TO_TARGET_EXISTING_DIRECTORY),
                bucketInfo,
                ORC,
                ORC,
                new AcidTransaction(MERGE, 1, MERGE_WRITE_ID),
                false);
        HiveTableHandle tableHandle = new HiveTableHandle(SCHEMA_NAME, TABLE_NAME, ImmutableMap.of(), ImmutableList.of(), ImmutableList.of(), Optional.empty());
        return createPageSinkProvider(fileSystemFactory, config, sortingFileWriterConfig, metastore, new HiveWriterStats())
                .createMergeSink(new HiveTransactionHandle(false), getHiveSession(config), new HiveMergeTableHandle(tableHandle, insertHandle), Optional.empty(), TESTING_PAGE_SINK_ID, MemoryContext.NO_LIMIT);
    }

    private static void assertDeleteFiles(TrinoFileSystemFactory fileSystemFactory, HiveConfig config, Location location, Map<String, MaterializedResult> expectedFiles)
            throws IOException
    {
        Location deleteDelta = location.appendPath(deleteDeltaSubdir(MERGE_WRITE_ID, 0));
        assertThat(listFileNames(fileSystemFactory, deleteDelta)).isEqualTo(expectedFiles.keySet());
        ImmutableList.Builder<HiveColumnHandle> acidColumns = ImmutableList.builder();
        for (int i = 0; i < ACID_TYPES.size(); i++) {
            acidColumns.add(createBaseColumn(ACID_COLUMN_NAMES.get(i), i, toHiveType(ACID_TYPES.get(i)), ACID_TYPES.get(i), REGULAR, Optional.empty()));
        }
        for (Map.Entry<String, MaterializedResult> expectedFile : expectedFiles.entrySet()) {
            try (ConnectorPageSource pageSource = createPageSource(fileSystemFactory, new HiveTransactionHandle(false), config, deleteDelta.appendPath(expectedFile.getKey()), acidColumns.build())) {
                assertThat(materializeSourceDataStream(pageSource, ACID_TYPES))
                        .containsExactlyElementsOf(expectedFile.getValue());
            }
        }
    }

    private static Set<String> listFileNames(TrinoFileSystemFactory fileSystemFactory, Location location)
            throws IOException
    {
        ImmutableSet.Builder<String> fileNames = ImmutableSet.builder();
        FileIterator files = fileSystemFactory.create(ConnectorIdentity.ofUser("test")).listFiles(location);
        while (files.hasNext()) {
            fileNames.add(files.next().location().fileName());
        }
        return fileNames.build();
    }

    private static int countTemporarySortFiles(TrinoFileSystemFactory fileSystemFactory, Location location)
            throws IOException
    {
        int count = 0;
        FileIterator files = fileSystemFactory.create(ConnectorIdentity.ofUser("test")).listFiles(location);
        while (files.hasNext()) {
            if (files.next().location().fileName().startsWith(".tmp-sort.")) {
                count++;
            }
        }
        return count;
    }

    private static Page createDeletePage(Block originalTransactions, Block buckets, Block rowIds)
    {
        return createDeletePage(null, originalTransactions, buckets, rowIds);
    }

    private static Page createDeletePage(Long value, Block originalTransactions, Block buckets, Block rowIds)
    {
        int positionCount = rowIds.getPositionCount();
        return new Page(
                RunLengthEncodedBlock.create(BIGINT, value, positionCount),
                RunLengthEncodedBlock.create(TINYINT, (long) DELETE_OPERATION_NUMBER, positionCount),
                RunLengthEncodedBlock.create(INTEGER, 0L, positionCount),
                RowBlock.fromFieldBlocks(positionCount, new Block[] {originalTransactions, buckets, rowIds}));
    }

    private void testCloseIdleWriters(DataSize idleWritersMinFileSize, int expectedTruckFiles, int expectedShipFiles)
            throws IOException
    {
        HiveConfig config = new HiveConfig()
                .setIdleWriterMinFileSize(idleWritersMinFileSize)
                .setHiveStorageFormat(PARQUET)
                .setHiveCompressionCodec(NONE);
        SortingFileWriterConfig sortingFileWriterConfig = new SortingFileWriterConfig();

        TrinoFileSystemFactory fileSystemFactory = new MemoryFileSystemFactory();
        HiveMetastore metastore = createTestingFileHiveMetastore(fileSystemFactory, Location.of("memory:///metastore"));

        HiveTransactionHandle transaction = new HiveTransactionHandle(false);
        HiveWriterStats stats = new HiveWriterStats();
        List<HiveColumnHandle> columnHandles = getPartitionedColumnHandles(SHIP_MODE.getColumnName());
        Location location = makeFileName(config);
        ConnectorPageSink pageSink = createPageSink(fileSystemFactory, transaction, config, sortingFileWriterConfig, metastore, location, stats, columnHandles);
        Page truckPage = createPage(lineItem -> lineItem.shipMode().equals("TRUCK"));
        Page shipPage = createPage(lineItem -> lineItem.shipMode().equals("SHIP"));

        pageSink.appendPage(truckPage);
        pageSink.appendPage(shipPage);
        // This call will mark the truck and ship partition as idle.
        pageSink.closeIdleWriters();

        // This call will mark the ship partition as non-idle.
        pageSink.appendPage(shipPage);
        // This call will close the truck partition if idleWritersMinFileSize limit is reached since
        // it is still idle.
        pageSink.closeIdleWriters();

        pageSink.appendPage(truckPage);
        pageSink.appendPage(shipPage);

        getFutureValue(pageSink.finish());
        FileIterator fileIterator = fileSystemFactory.create(ConnectorIdentity.ofUser("test")).listFiles(location);

        int truckFileCount = 0;
        int shipFileCount = 0;
        while (fileIterator.hasNext()) {
            FileEntry file = fileIterator.next();
            if (file.location().toString().contains("TRUCK")) {
                truckFileCount++;
            }
            else if (file.location().toString().contains("SHIP")) {
                shipFileCount++;
            }
        }
        assertThat(truckFileCount).isEqualTo(expectedTruckFiles);
        assertThat(shipFileCount).isEqualTo(expectedShipFiles);
    }

    private static boolean isSupportedCodec(HiveStorageFormat storageFormat, HiveCompressionOption compressionOption)
    {
        if ((storageFormat == AVRO || storageFormat == PARQUET) && compressionOption == LZ4) {
            return false;
        }
        return true;
    }

    private static Location makeFileName(HiveConfig config)
    {
        return Location.of("memory:///" + config.getHiveStorageFormat().name() + "." + config.getHiveCompressionCodec().name());
    }

    private static long writeTestFile(TrinoFileSystemFactory fileSystemFactory, HiveConfig config, SortingFileWriterConfig sortingFileWriterConfig, HiveMetastore metastore, Location location)
            throws IOException
    {
        HiveTransactionHandle transaction = new HiveTransactionHandle(false);
        HiveWriterStats stats = new HiveWriterStats();
        ConnectorPageSink pageSink = createPageSink(fileSystemFactory, transaction, config, sortingFileWriterConfig, metastore, location, stats, getColumnHandles());
        List<LineItemColumn> columns = getTestColumns();
        List<Type> columnTypes = columns.stream()
                .map(LineItemColumn::getType)
                .map(TestHivePageSink::getType)
                .map(hiveType -> TESTING_TYPE_MANAGER.getType(hiveType.getTypeDescriptor()))
                .collect(toList());
        Page page = createPage(_ -> true);
        pageSink.appendPage(page);
        getFutureValue(pageSink.finish());

        FileIterator fileIterator = fileSystemFactory.create(ConnectorIdentity.ofUser("test")).listFiles(location);
        FileEntry fileEntry = fileIterator.next();
        assertThat(fileIterator.hasNext()).isFalse();

        List<Page> pages = new ArrayList<>();
        try (ConnectorPageSource pageSource = createPageSource(fileSystemFactory, transaction, config, fileEntry.location(), getColumnHandles())) {
            while (!pageSource.isFinished()) {
                SourcePage nextPage = pageSource.getNextSourcePage();
                if (nextPage != null) {
                    pages.add(nextPage.getPage());
                }
            }
        }

        MaterializedResult expectedResults = toMaterializedResult(columnTypes, ImmutableList.of(page));
        MaterializedResult results = toMaterializedResult(columnTypes, pages);
        assertThat(results).containsExactlyElementsOf(expectedResults);
        assertThat(round(stats.getInputPageSizeInBytes().getAllTime().getMax())).isEqualTo(page.getRetainedSizeInBytes());
        return fileEntry.length();
    }

    private static Page createPage(Function<LineItem, Boolean> filter)
    {
        return createPage(filter, NUM_ROWS);
    }

    private static Page createPage(Function<LineItem, Boolean> filter, int rowCount)
    {
        List<LineItemColumn> columns = getTestColumns();
        List<Type> columnTypes = columns.stream()
                .map(LineItemColumn::getType)
                .map(TestHivePageSink::getType)
                .map(hiveType -> TESTING_TYPE_MANAGER.getType(hiveType.getTypeDescriptor()))
                .collect(toList());
        PageBuilder pageBuilder = new PageBuilder(columnTypes);
        int rows = 0;
        for (LineItem lineItem : new LineItemGenerator(0.01, 1, 1)) {
            if (!filter.apply(lineItem)) {
                continue;
            }
            rows++;
            if (rows >= rowCount) {
                break;
            }
            pageBuilder.declarePosition();
            for (int i = 0; i < columns.size(); i++) {
                LineItemColumn column = columns.get(i);
                BlockBuilder blockBuilder = pageBuilder.getBlockBuilder(i);
                switch (column.getType().getBase()) {
                    case IDENTIFIER -> {
                        BIGINT.writeLong(blockBuilder, column.getIdentifier(lineItem));
                    }
                    case INTEGER -> {
                        INTEGER.writeLong(blockBuilder, column.getInteger(lineItem));
                    }
                    case DATE -> {
                        DATE.writeLong(blockBuilder, column.getDate(lineItem));
                    }
                    case DOUBLE -> {
                        DOUBLE.writeDouble(blockBuilder, column.getDouble(lineItem));
                    }
                    case VARCHAR -> {
                        createUnboundedVarcharType().writeSlice(blockBuilder, Slices.utf8Slice(column.getString(lineItem)));
                    }
                    default -> {
                        throw new IllegalArgumentException("Unsupported type " + column.getType());
                    }
                }
            }
        }
        return pageBuilder.build();
    }

    static MaterializedResult toMaterializedResult(List<Type> types, List<Page> pages)
    {
        // materialize pages
        MaterializedResult.Builder resultBuilder = MaterializedResult.resultBuilder(types);
        for (Page outputPage : pages) {
            resultBuilder.page(outputPage);
        }
        return resultBuilder.build();
    }

    private static ConnectorPageSource createPageSource(TrinoFileSystemFactory fileSystemFactory, HiveTransactionHandle transaction, HiveConfig config, Location location, List<HiveColumnHandle> columnHandles)
            throws IOException
    {
        long length = fileSystemFactory.create(ConnectorIdentity.ofUser("test")).newInputFile(location).length();
        Map<String, String> splitProperties = ImmutableMap.<String, String>builder()
                .put(FILE_INPUT_FORMAT, config.getHiveStorageFormat().getInputFormat())
                .put(LIST_COLUMNS, Joiner.on(',').join(columnHandles.stream().map(HiveColumnHandle::getName).collect(toImmutableList())))
                .put(LIST_COLUMN_TYPES, Joiner.on(',').join(columnHandles.stream().map(HiveColumnHandle::getHiveType).map(hiveType -> hiveType.getHiveTypeName().toString()).collect(toImmutableList())))
                .buildOrThrow();
        HiveSplit split = new HiveSplit(
                "",
                location.toString(),
                0,
                length,
                length,
                0,
                new Schema(config.getHiveStorageFormat().getSerde(), false, splitProperties),
                ImmutableList.of(),
                ImmutableList.of(),
                Optional.empty(),
                OptionalInt.empty(),
                OptionalInt.empty(),
                false,
                ImmutableMap.of(),
                Optional.empty(),
                Optional.empty(),
                Optional.empty(),
                SplitWeight.standard());
        ConnectorTableHandle table = new HiveTableHandle(SCHEMA_NAME, TABLE_NAME, ImmutableMap.of(), ImmutableList.of(), ImmutableList.of(), Optional.empty());
        HivePageSourceProvider provider = new HivePageSourceProvider(
                TESTING_TYPE_MANAGER,
                config,
                getDefaultHivePageSourceFactories(fileSystemFactory, config));
        return provider.createPageSource(transaction, getHiveSession(config), split, table, Optional.empty(), ImmutableList.copyOf(columnHandles), DynamicFilter.EMPTY, MemoryContext.NO_LIMIT);
    }

    private static ConnectorPageSink createPageSink(
            TrinoFileSystemFactory fileSystemFactory,
            HiveTransactionHandle transaction,
            HiveConfig config,
            SortingFileWriterConfig sortingFileWriterConfig,
            HiveMetastore metastore,
            Location location,
            HiveWriterStats stats,
            List<HiveColumnHandle> columnHandles)
    {
        return createPageSink(
                fileSystemFactory,
                transaction,
                config,
                sortingFileWriterConfig,
                metastore,
                location,
                stats,
                columnHandles,
                ImmutableList.of(),
                Optional.empty());
    }

    private static ConnectorPageSink createPageSink(
            TrinoFileSystemFactory fileSystemFactory,
            HiveTransactionHandle transaction,
            HiveConfig config,
            SortingFileWriterConfig sortingFileWriterConfig,
            HiveMetastore metastore,
            Location location,
            HiveWriterStats stats,
            List<HiveColumnHandle> columnHandles,
            List<String> partitionedBy,
            Optional<BucketInfo> bucketInfo)
    {
        LocationHandle locationHandle = new LocationHandle(location, location, DIRECT_TO_TARGET_NEW_DIRECTORY);
        HiveOutputTableHandle handle = new HiveOutputTableHandle(
                SCHEMA_NAME,
                TABLE_NAME,
                columnHandles,
                new HivePageSinkMetadata(new SchemaTableName(SCHEMA_NAME, TABLE_NAME), metastore.getTable(SCHEMA_NAME, TABLE_NAME), ImmutableMap.of()),
                locationHandle,
                config.getHiveStorageFormat(),
                config.getHiveStorageFormat(),
                partitionedBy,
                bucketInfo,
                "test",
                ImmutableMap.of(),
                NO_ACID_TRANSACTION,
                false,
                false);
        return createPageSinkProvider(fileSystemFactory, config, sortingFileWriterConfig, metastore, stats)
                .createPageSink(transaction, getHiveSession(config), handle, Optional.empty(), TESTING_PAGE_SINK_ID);
    }

    private static HivePageSinkProvider createPageSinkProvider(
            TrinoFileSystemFactory fileSystemFactory,
            HiveConfig config,
            SortingFileWriterConfig sortingFileWriterConfig,
            HiveMetastore metastore,
            HiveWriterStats stats)
    {
        return new HivePageSinkProvider(
                getDefaultHiveFileWriterFactories(config, fileSystemFactory),
                fileSystemFactory,
                PAGE_SORTER,
                HiveMetastoreFactory.ofInstance(metastore, false),
                new GroupByHashPageIndexerFactory(new FlatHashStrategyCompiler(new TypeOperators(), new NullSafeHashCompiler(new TypeOperators()))),
                TESTING_TYPE_MANAGER,
                config,
                sortingFileWriterConfig,
                new HiveLocationService(HDFS_FILE_SYSTEM_FACTORY, config),
                jsonCodec(PartitionUpdate.class),
                stats);
    }

    private static List<HiveColumnHandle> getColumnHandles()
    {
        ImmutableList.Builder<HiveColumnHandle> handles = ImmutableList.builder();
        List<LineItemColumn> columns = getTestColumns();
        for (int i = 0; i < columns.size(); i++) {
            LineItemColumn column = columns.get(i);
            Type type = getType(column.getType());
            handles.add(createBaseColumn(column.getColumnName(), i, toHiveType(type), type, REGULAR, Optional.empty()));
        }
        return handles.build();
    }

    private static List<HiveColumnHandle> getPartitionedColumnHandles(String partitionColumn)
    {
        ImmutableList.Builder<HiveColumnHandle> handles = ImmutableList.builder();
        List<LineItemColumn> columns = getTestColumns();
        for (int i = 0; i < columns.size(); i++) {
            LineItemColumn column = columns.get(i);
            Type type = getType(column.getType());
            if (column.getColumnName().equals(partitionColumn)) {
                handles.add(createBaseColumn(column.getColumnName(), i, toHiveType(type), type, PARTITION_KEY, Optional.empty()));
            }
            else {
                handles.add(createBaseColumn(column.getColumnName(), i, toHiveType(type), type, REGULAR, Optional.empty()));
            }
        }
        return handles.build();
    }

    private static List<LineItemColumn> getTestColumns()
    {
        return Stream.of(LineItemColumn.values())
                // Not all the formats support DATE
                .filter(column -> !column.getType().equals(TpchColumnTypes.DATE))
                .collect(toList());
    }

    private static Type getType(TpchColumnType type)
    {
        return switch (type.getBase()) {
            case IDENTIFIER -> BIGINT;
            case INTEGER -> INTEGER;
            case DATE -> DATE;
            case DOUBLE -> DOUBLE;
            case VARCHAR -> VARCHAR;
        };
    }
}
