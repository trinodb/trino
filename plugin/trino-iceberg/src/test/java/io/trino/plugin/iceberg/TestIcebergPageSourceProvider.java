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
package io.trino.plugin.iceberg;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ListMultimap;
import io.airlift.slice.Slice;
import io.airlift.slice.Slices;
import io.airlift.units.DataSize;
import io.trino.filesystem.hdfs.HdfsFileSystemFactory;
import io.trino.filesystem.local.LocalInputFile;
import io.trino.memory.context.AggregatedMemoryContext;
import io.trino.operator.FlatHashStrategyCompiler;
import io.trino.operator.NullSafeHashCompiler;
import io.trino.parquet.DiskRange;
import io.trino.parquet.ParquetDataSource;
import io.trino.parquet.ParquetDataSourceId;
import io.trino.parquet.cache.MemoryParquetFooterCache;
import io.trino.parquet.cache.ParquetFooterCache;
import io.trino.parquet.cache.ParquetFooterCacheKey;
import io.trino.parquet.metadata.ParquetMetadata;
import io.trino.parquet.reader.ChunkedInputStream;
import io.trino.parquet.reader.MetadataReader;
import io.trino.parquet.writer.ParquetWriterOptions;
import io.trino.plugin.base.metrics.FileFormatDataSourceStats;
import io.trino.plugin.hive.orc.OrcReaderConfig;
import io.trino.plugin.hive.orc.OrcWriterConfig;
import io.trino.plugin.hive.parquet.ParquetReaderConfig;
import io.trino.plugin.hive.parquet.ParquetWriterConfig;
import io.trino.plugin.iceberg.delete.DeleteFile;
import io.trino.plugin.iceberg.encryption.IcebergEncryptionConfig;
import io.trino.spi.BlocksHashFactory;
import io.trino.spi.Page;
import io.trino.spi.block.Block;
import io.trino.spi.block.BlockBuilder;
import io.trino.spi.connector.ColumnHandle;
import io.trino.spi.connector.ConnectorPageSource;
import io.trino.spi.connector.DynamicFilter;
import io.trino.spi.connector.EmptyPageSource;
import io.trino.spi.connector.FixedPageSource;
import io.trino.spi.connector.MemoryContext;
import io.trino.spi.connector.SourcePage;
import io.trino.spi.predicate.Domain;
import io.trino.spi.predicate.TupleDomain;
import io.trino.spi.type.Type;
import io.trino.spi.type.TypeOperators;
import io.trino.testing.TestingConnectorSession;
import org.apache.iceberg.FileContent;
import org.apache.iceberg.FileFormat;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.avro.Avro;
import org.apache.iceberg.data.GenericRecord;
import org.apache.iceberg.data.Record;
import org.apache.iceberg.data.avro.DataWriter;
import org.apache.iceberg.data.parquet.GenericParquetWriter;
import org.apache.iceberg.inmemory.InMemoryOutputFile;
import org.apache.iceberg.io.FileAppender;
import org.apache.iceberg.parquet.Parquet;
import org.apache.iceberg.types.Types;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.atomic.AtomicLong;
import java.util.stream.LongStream;

import static com.google.common.util.concurrent.MoreExecutors.newDirectExecutorService;
import static io.airlift.units.DataSize.Unit.BYTE;
import static io.trino.hdfs.HdfsTestUtils.HDFS_ENVIRONMENT;
import static io.trino.hdfs.HdfsTestUtils.HDFS_FILE_SYSTEM_STATS;
import static io.trino.memory.context.AggregatedMemoryContext.newSimpleAggregatedMemoryContext;
import static io.trino.parquet.ParquetTestUtils.writeParquetFile;
import static io.trino.plugin.iceberg.ColumnIdentity.TypeCategory.PRIMITIVE;
import static io.trino.plugin.iceberg.IcebergFileFormat.AVRO;
import static io.trino.plugin.iceberg.IcebergFileFormat.PARQUET;
import static io.trino.plugin.iceberg.IcebergTestUtils.ENCRYPTION_MANAGER_FACTORY;
import static io.trino.plugin.iceberg.IcebergTestUtils.FILE_IO_FACTORY;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.VarcharType.VARCHAR;
import static io.trino.type.InternalTypeManager.TESTING_TYPE_MANAGER;
import static java.lang.Math.min;
import static java.lang.Math.toIntExact;
import static org.apache.iceberg.TableProperties.PARQUET_COMPRESSION;
import static org.apache.iceberg.TableProperties.PARQUET_PAGE_ROW_LIMIT;
import static org.apache.iceberg.TableProperties.PARQUET_PAGE_SIZE_BYTES;
import static org.apache.iceberg.TableProperties.PARQUET_ROW_GROUP_SIZE_BYTES;
import static org.apache.iceberg.types.Types.NestedField.optional;
import static org.assertj.core.api.Assertions.assertThat;

class TestIcebergPageSourceProvider
{
    private static final OrcReaderConfig ORC_READER_CONFIG = new OrcReaderConfig();
    private static final ParquetReaderConfig PARQUET_READER_CONFIG = new ParquetReaderConfig();

    @Test
    void testMemoryTrackingWithEqualityDeletes(@TempDir Path tempDir)
            throws IOException
    {
        // Define columns
        ColumnIdentity regionkeyIdentity = new ColumnIdentity(1, "regionkey", PRIMITIVE, ImmutableList.of());
        IcebergColumnHandle regionkeyHandle = IcebergColumnHandle.optional(regionkeyIdentity).columnType(BIGINT).build();
        ColumnIdentity nameIdentity = new ColumnIdentity(2, "name", PRIMITIVE, ImmutableList.of());
        IcebergColumnHandle nameHandle = IcebergColumnHandle.optional(nameIdentity).columnType(VARCHAR).build();

        Schema tableSchema = new Schema(
                optional(regionkeyIdentity.getId(), "regionkey", Types.LongType.get()),
                optional(nameIdentity.getId(), "name", Types.StringType.get()));

        // Write data file
        Path dataFilePath = tempDir.resolve("data.parquet");
        writeParquetFileToDisk(dataFilePath,
                ImmutableList.of(BIGINT, VARCHAR),
                ImmutableList.of("regionkey", "name"),
                new Page(
                        createBigintBlock(1L, 2L, 3L),
                        createVarcharBlock("AMERICA", "ASIA", "EUROPE")));

        // Write equality delete file (deletes regionkey=1)
        Path deleteFilePath = tempDir.resolve("delete.parquet");
        writeParquetFileToDisk(
                deleteFilePath,
                ImmutableList.of(BIGINT),
                ImmutableList.of("regionkey"),
                new Page(createBigintBlock(1L)));

        LocalInputFile dataInputFile = new LocalInputFile(dataFilePath.toFile());
        LocalInputFile deleteInputFile = new LocalInputFile(deleteFilePath.toFile());

        DeleteFile equalityDelete = new DeleteFile(
                FileContent.EQUALITY_DELETES,
                deleteInputFile.location().toString(),
                FileFormat.PARQUET,
                1, // recordCount
                deleteInputFile.length(),
                ImmutableList.of(regionkeyIdentity.getId()), // equalityFieldIds
                OptionalLong.empty(),
                OptionalLong.empty(),
                1L, // dataSequenceNumber
                OptionalLong.empty(),
                Optional.empty(),
                Optional.empty());

        AtomicLong sharedMemoryUsage = new AtomicLong();
        IcebergPageSourceProvider provider = createPageSourceProvider(sharedMemoryUsage::set);

        assertThat(sharedMemoryUsage.get()).isEqualTo(0);

        // Create a page source with equality deletes
        try (ConnectorPageSource pageSource = provider.createPageSource(
                createSession(),
                ImmutableList.of(regionkeyHandle, nameHandle),
                tableSchema,
                PartitionSpec.unpartitioned(),
                new PartitionData(new Object[] {}),
                ImmutableList.of(equalityDelete),
                DynamicFilter.EMPTY,
                TupleDomain.all(),
                TupleDomain.all(),
                dataInputFile.location().toString(),
                0,
                dataInputFile.length(),
                dataInputFile.length(),
                3, // fileRecordCount
                PARQUET,
                new IcebergTableCredentials(ImmutableMap.of(), ImmutableList.of()),
                OptionalLong.of(0), // dataSequenceNumber
                OptionalLong.empty(),
                Optional.empty(),
                newSimpleAggregatedMemoryContext(),
                Optional.empty())) {
            // The provider opens deletes on a direct executor, so the opened equality delete file is tracked before any
            // page is read. The split thread decodes it on its first read, releasing the page source and tracking the filter.
            assertThat(sharedMemoryUsage.get()).isGreaterThan(0);
            pageSource.getNextSourcePage();
            long memoryUsageAfterLoad = sharedMemoryUsage.get();
            assertThat(memoryUsageAfterLoad).isGreaterThan(100);

            while (!pageSource.isFinished()) {
                pageSource.getNextSourcePage();
            }

            // The filter is shared across splits, so reading the remaining pages does not change its tracked size
            assertThat(sharedMemoryUsage.get()).isEqualTo(memoryUsageAfterLoad);
        }
    }

    @Test
    void testMemoryTrackingWhenReadingOnlyPartitionColumns(@TempDir Path tempDir)
            throws IOException
    {
        ColumnIdentity regionkeyIdentity = new ColumnIdentity(1, "regionkey", PRIMITIVE, ImmutableList.of());
        IcebergColumnHandle regionkeyHandle = IcebergColumnHandle.optional(regionkeyIdentity).columnType(BIGINT).build();
        Schema tableSchema = new Schema(optional(regionkeyIdentity.getId(), "regionkey", Types.LongType.get()));

        Path dataFilePath = tempDir.resolve("data.parquet");
        writeParquetFileToDisk(dataFilePath, ImmutableList.of(BIGINT), ImmutableList.of("regionkey"), new Page(createBigintBlock(1L, 1L, 1L)));
        LocalInputFile dataInputFile = new LocalInputFile(dataFilePath.toFile());

        IcebergPageSourceProvider provider = createPageSourceProvider(MemoryContext.NO_LIMIT);
        AggregatedMemoryContext memoryContext = newSimpleAggregatedMemoryContext();
        try (ConnectorPageSource pageSource = provider.createPageSource(
                createSession(),
                ImmutableList.of(regionkeyHandle),
                tableSchema,
                PartitionSpec.builderFor(tableSchema).identity("regionkey").build(),
                new PartitionData(new Object[] {1L}),
                ImmutableList.of(),
                DynamicFilter.EMPTY,
                TupleDomain.all(),
                TupleDomain.all(),
                dataInputFile.location().toString(),
                0,
                dataInputFile.length(),
                dataInputFile.length(),
                3, // fileRecordCount
                PARQUET,
                new IcebergTableCredentials(ImmutableMap.of(), ImmutableList.of()),
                OptionalLong.of(0), // dataSequenceNumber
                OptionalLong.empty(),
                Optional.empty(),
                memoryContext,
                Optional.empty())) {
            // the pages are generated from the partition value, without reading the data file
            assertThat(pageSource).isInstanceOf(FixedPageSource.class);
            assertThat(memoryContext.getBytes()).isPositive();
        }
    }

    @Test
    void testMemoryTrackingWithAvroDataFile(@TempDir Path tempDir)
            throws IOException
    {
        ColumnIdentity regionkeyIdentity = new ColumnIdentity(1, "regionkey", PRIMITIVE, ImmutableList.of());
        IcebergColumnHandle regionkeyHandle = IcebergColumnHandle.optional(regionkeyIdentity).columnType(BIGINT).build();
        Schema tableSchema = new Schema(optional(regionkeyIdentity.getId(), "regionkey", Types.LongType.get()));

        Path dataFilePath = tempDir.resolve("data.avro");
        writeAvroFileToDisk(dataFilePath, tableSchema, ImmutableList.of(
                GenericRecord.create(tableSchema).copy("regionkey", 1L),
                GenericRecord.create(tableSchema).copy("regionkey", 2L),
                GenericRecord.create(tableSchema).copy("regionkey", 3L)));
        LocalInputFile dataInputFile = new LocalInputFile(dataFilePath.toFile());

        IcebergPageSourceProvider provider = createPageSourceProvider(MemoryContext.NO_LIMIT);
        AggregatedMemoryContext memoryContext = newSimpleAggregatedMemoryContext();
        try (ConnectorPageSource pageSource = provider.createPageSource(
                createSession(),
                ImmutableList.of(regionkeyHandle),
                tableSchema,
                PartitionSpec.unpartitioned(),
                new PartitionData(new Object[] {}),
                ImmutableList.of(),
                DynamicFilter.EMPTY,
                TupleDomain.all(),
                TupleDomain.all(),
                dataInputFile.location().toString(),
                0,
                dataInputFile.length(),
                dataInputFile.length(),
                3, // fileRecordCount
                AVRO,
                new IcebergTableCredentials(ImmutableMap.of(), ImmutableList.of()),
                OptionalLong.of(0), // dataSequenceNumber
                OptionalLong.empty(),
                Optional.empty(),
                memoryContext,
                Optional.empty())) {
            SourcePage page = pageSource.getNextSourcePage();
            assertThat(page.getPositionCount()).isEqualTo(3);
            // the page builder retains the blocks of the returned page
            assertThat(memoryContext.getBytes()).isGreaterThanOrEqualTo(page.getSizeInBytes());
            // the memory must not be accounted for again when getMemoryUsage is polled
            assertThat(pageSource.getMemoryUsage()).isZero();
        }
        assertThat(memoryContext.getBytes()).isZero();
    }

    @Test
    void testParquetFooterCacheMissAndHit()
            throws IOException
    {
        Slice parquetBytes = writeParquetFile(
                ParquetWriterOptions.builder().build(),
                ImmutableList.of(BIGINT),
                ImmutableList.of("regionkey"),
                ImmutableList.of(new Page(createBigintBlock(1L, 2L, 3L))));
        ParquetFooterCacheKey key = new ParquetFooterCacheKey("file:///data.parquet", parquetBytes.length());
        TestingParquetFooterCache cache = new TestingParquetFooterCache();

        RecordingParquetDataSource missDataSource = new RecordingParquetDataSource(parquetBytes);
        ParquetMetadata missMetadata = MetadataReader.readFooter(missDataSource, PARQUET_READER_CONFIG.toParquetReaderOptions(), Optional.empty(), Optional.empty(), cache, key);

        assertThat(cache.gets).isEqualTo(1);
        assertThat(cache.puts).isEqualTo(1);
        assertThat(missDataSource.tailReadLengths).isNotEmpty();

        RecordingParquetDataSource hitDataSource = new RecordingParquetDataSource(parquetBytes);
        ParquetMetadata hitMetadata = MetadataReader.readFooter(hitDataSource, PARQUET_READER_CONFIG.toParquetReaderOptions(), Optional.empty(), Optional.empty(), cache, key);

        assertThat(cache.gets).isEqualTo(2);
        assertThat(cache.puts).isEqualTo(1);
        assertThat(hitDataSource.tailReadLengths).isEmpty();
        assertThat(hitMetadata.getBlocks()).hasSameSizeAs(missMetadata.getBlocks());
    }

    @Test
    void testCorruptParquetFooterCacheFallsBack()
            throws IOException
    {
        Slice parquetBytes = writeParquetFile(
                ParquetWriterOptions.builder().build(),
                ImmutableList.of(BIGINT),
                ImmutableList.of("regionkey"),
                ImmutableList.of(new Page(createBigintBlock(1L, 2L, 3L))));
        ParquetFooterCacheKey key = new ParquetFooterCacheKey("file:///data.parquet", parquetBytes.length());
        TestingParquetFooterCache cache = new TestingParquetFooterCache();
        cache.values.put(key, Slices.allocate(8));

        RecordingParquetDataSource dataSource = new RecordingParquetDataSource(parquetBytes);
        MetadataReader.readFooter(dataSource, PARQUET_READER_CONFIG.toParquetReaderOptions(), Optional.empty(), Optional.empty(), cache, key);

        assertThat(cache.invalidations).isEqualTo(1);
        assertThat(cache.puts).isEqualTo(1);
        assertThat(dataSource.tailReadLengths).isNotEmpty();
    }

    @Test
    void testMemoryParquetFooterCacheIsBoundedByBytes()
    {
        MemoryParquetFooterCache cache = new MemoryParquetFooterCache(DataSize.of(8, BYTE));
        ParquetFooterCacheKey oversizedKey = new ParquetFooterCacheKey("file:///large.parquet", 100);
        ParquetFooterCacheKey maxSizeKey = new ParquetFooterCacheKey("file:///max.parquet", 100);

        cache.put(oversizedKey, Slices.allocate(9));
        cache.put(maxSizeKey, Slices.allocate(8));

        assertThat(cache.get(oversizedKey)).isEmpty();
        assertThat(cache.get(maxSizeKey)).isPresent();
    }

    @Test
    void testParquetRowGroupPruningWithLimit(@TempDir Path tempDir)
            throws IOException
    {
        ColumnIdentity idIdentity = new ColumnIdentity(1, "id", PRIMITIVE, ImmutableList.of());
        IcebergColumnHandle idHandle = IcebergColumnHandle.optional(idIdentity).columnType(BIGINT).build();
        ColumnIdentity payloadIdentity = new ColumnIdentity(2, "payload", PRIMITIVE, ImmutableList.of());
        IcebergColumnHandle payloadHandle = IcebergColumnHandle.optional(payloadIdentity).columnType(VARCHAR).build();
        Schema tableSchema = new Schema(
                optional(idIdentity.getId(), "id", Types.LongType.get()),
                optional(payloadIdentity.getId(), "payload", Types.StringType.get()));

        Path dataFilePath = tempDir.resolve("multi_row_group.parquet");
        long totalRows = 4_000;
        byte[] parquetBytes = writeMultiRowGroupIcebergParquetFile(dataFilePath, tableSchema, totalRows, 32 * 1024);

        ParquetMetadata metadata = MetadataReader.readFooter(
                new RecordingParquetDataSource(Slices.wrappedBuffer(parquetBytes)),
                PARQUET_READER_CONFIG.toParquetReaderOptions(),
                Optional.empty(),
                Optional.empty());
        assertThat(metadata.getBlocks().size()).isGreaterThanOrEqualTo(4);
        long firstRowGroupRows = metadata.getBlocks().get(0).rowCount();
        long secondRowGroupRows = metadata.getBlocks().get(1).rowCount();

        LocalInputFile dataInputFile = new LocalInputFile(dataFilePath.toFile());
        IcebergPageSourceProvider provider = createPageSourceProvider(MemoryContext.NO_LIMIT);
        TestingConnectorSession session = createSession(ImmutableMap.of("parquet_small_file_threshold", "0B"));

        // Without limit: reads all row groups
        ReadResult fullResult = readParquetRows(provider, session, ImmutableList.of(idHandle, payloadHandle), tableSchema, dataInputFile, totalRows, ImmutableList.of(), DynamicFilter.EMPTY, TupleDomain.all(), OptionalLong.empty());
        assertThat(fullResult.rowCount()).isEqualTo(totalRows);

        // Limit within first row group: sub-row-group OffsetIndex pruning reads only the first page(s) and exact limit rows
        ReadResult singleRowResult = readParquetRows(provider, session, ImmutableList.of(idHandle, payloadHandle), tableSchema, dataInputFile, totalRows, ImmutableList.of(), DynamicFilter.EMPTY, TupleDomain.all(), OptionalLong.of(1));
        assertThat(singleRowResult.rowCount()).isEqualTo(1);
        ReadResult singleGroupResult = readParquetRows(provider, session, ImmutableList.of(idHandle, payloadHandle), tableSchema, dataInputFile, totalRows, ImmutableList.of(), DynamicFilter.EMPTY, TupleDomain.all(), OptionalLong.of(firstRowGroupRows));
        assertThat(singleGroupResult.rowCount()).isEqualTo(firstRowGroupRows);
        assertThat(singleRowResult.completedBytes()).isLessThan(singleGroupResult.completedBytes());
        assertThat(singleGroupResult.completedBytes()).isLessThan(fullResult.completedBytes());

        // Limit spanning two row groups: reads row group 0 plus only leading page(s) of row group 1
        ReadResult acrossTwoGroupsResult = readParquetRows(provider, session, ImmutableList.of(idHandle, payloadHandle), tableSchema, dataInputFile, totalRows, ImmutableList.of(), DynamicFilter.EMPTY, TupleDomain.all(), OptionalLong.of(firstRowGroupRows + 1));
        assertThat(acrossTwoGroupsResult.rowCount()).isEqualTo(firstRowGroupRows + 1);
        ReadResult wholeTwoGroupsResult = readParquetRows(provider, session, ImmutableList.of(idHandle, payloadHandle), tableSchema, dataInputFile, totalRows, ImmutableList.of(), DynamicFilter.EMPTY, TupleDomain.all(), OptionalLong.of(firstRowGroupRows + secondRowGroupRows));
        assertThat(wholeTwoGroupsResult.rowCount()).isEqualTo(firstRowGroupRows + secondRowGroupRows);
        assertThat(acrossTwoGroupsResult.completedBytes()).isLessThan(wholeTwoGroupsResult.completedBytes());
        assertThat(wholeTwoGroupsResult.completedBytes()).isLessThan(fullResult.completedBytes());

        // Limit larger than total rows: reads all row groups
        ReadResult largeLimitResult = readParquetRows(provider, session, ImmutableList.of(idHandle, payloadHandle), tableSchema, dataInputFile, totalRows, ImmutableList.of(), DynamicFilter.EMPTY, TupleDomain.all(), OptionalLong.of(totalRows + 100));
        assertThat(largeLimitResult.rowCount()).isEqualTo(totalRows);

        // Limit 0: returns EmptyPageSource immediately with 0 bytes read
        try (ConnectorPageSource zeroLimitPageSource = provider.createPageSource(
                session,
                ImmutableList.of(idHandle, payloadHandle),
                tableSchema,
                PartitionSpec.unpartitioned(),
                new PartitionData(new Object[] {}),
                ImmutableList.of(),
                DynamicFilter.EMPTY,
                TupleDomain.all(),
                TupleDomain.all(),
                OptionalLong.of(0),
                dataInputFile.location().toString(),
                0,
                dataInputFile.length(),
                dataInputFile.length(),
                totalRows,
                PARQUET,
                new IcebergTableCredentials(ImmutableMap.of(), ImmutableList.of()),
                OptionalLong.of(0),
                OptionalLong.empty(),
                Optional.empty(),
                newSimpleAggregatedMemoryContext(),
                Optional.empty())) {
            assertThat(zeroLimitPageSource).isInstanceOf(EmptyPageSource.class);
        }
    }

    @Test
    void testParquetLimitPruningDisabledWithDeletesAndFilters(@TempDir Path tempDir)
            throws IOException
    {
        ColumnIdentity idIdentity = new ColumnIdentity(1, "id", PRIMITIVE, ImmutableList.of());
        IcebergColumnHandle idHandle = IcebergColumnHandle.optional(idIdentity).columnType(BIGINT).build();
        ColumnIdentity payloadIdentity = new ColumnIdentity(2, "payload", PRIMITIVE, ImmutableList.of());
        IcebergColumnHandle payloadHandle = IcebergColumnHandle.optional(payloadIdentity).columnType(VARCHAR).build();
        Schema tableSchema = new Schema(
                optional(idIdentity.getId(), "id", Types.LongType.get()),
                optional(payloadIdentity.getId(), "payload", Types.StringType.get()));

        Path dataFilePath = tempDir.resolve("multi_row_group_guarded.parquet");
        long totalRows = 4_000;
        byte[] parquetBytes = writeMultiRowGroupIcebergParquetFile(dataFilePath, tableSchema, totalRows, 32 * 1024);

        ParquetMetadata metadata = MetadataReader.readFooter(
                new RecordingParquetDataSource(Slices.wrappedBuffer(parquetBytes)),
                PARQUET_READER_CONFIG.toParquetReaderOptions(),
                Optional.empty(),
                Optional.empty());
        assertThat(metadata.getBlocks().size()).isGreaterThanOrEqualTo(4);
        long firstRowGroupRows = metadata.getBlocks().get(0).rowCount();
        long lastRowGroupRows = metadata.getBlocks().getLast().rowCount();

        // Write equality delete file (with Iceberg field IDs) deleting every row in the first row group
        Path deleteFilePath = tempDir.resolve("delete_first_group.parquet");
        Schema deleteSchema = new Schema(optional(idIdentity.getId(), "id", Types.LongType.get()));
        writeIcebergParquetFileToDisk(
                deleteFilePath,
                deleteSchema,
                LongStream.range(0, firstRowGroupRows)
                        .mapToObj(id -> GenericRecord.create(deleteSchema).copy("id", id))
                        .toList(),
                32 * 1024);

        LocalInputFile dataInputFile = new LocalInputFile(dataFilePath.toFile());
        LocalInputFile deleteInputFile = new LocalInputFile(deleteFilePath.toFile());
        DeleteFile equalityDelete = new DeleteFile(
                FileContent.EQUALITY_DELETES,
                deleteInputFile.location().toString(),
                FileFormat.PARQUET,
                firstRowGroupRows,
                deleteInputFile.length(),
                ImmutableList.of(idIdentity.getId()),
                OptionalLong.empty(),
                OptionalLong.empty(),
                1L,
                OptionalLong.empty(),
                Optional.empty(),
                Optional.empty());

        IcebergPageSourceProvider provider = createPageSourceProvider(MemoryContext.NO_LIMIT);
        TestingConnectorSession session = createSession(ImmutableMap.of("parquet_small_file_threshold", "0B"));

        // With deletes: row groups must NOT be pruned by limit, so rows after the deleted first group are returned
        ReadResult deletedResult = readParquetRows(
                provider,
                session,
                ImmutableList.of(idHandle, payloadHandle),
                tableSchema,
                dataInputFile,
                totalRows,
                ImmutableList.of(equalityDelete),
                DynamicFilter.EMPTY,
                TupleDomain.all(),
                OptionalLong.of(1));
        assertThat(deletedResult.rowCount()).isEqualTo(totalRows - firstRowGroupRows);

        // With unenforced predicate targeting only the last row: must NOT prune by limit, so the last row group is read
        TupleDomain<IcebergColumnHandle> lastRowPredicate = TupleDomain.withColumnDomains(
                ImmutableMap.of(idHandle, Domain.singleValue(BIGINT, totalRows - 1)));
        ReadResult predicateResult = readParquetRows(
                provider,
                session,
                ImmutableList.of(idHandle, payloadHandle),
                tableSchema,
                dataInputFile,
                totalRows,
                ImmutableList.of(),
                DynamicFilter.EMPTY,
                lastRowPredicate,
                OptionalLong.of(1));
        assertThat(predicateResult.rowCount()).isEqualTo(lastRowGroupRows);

        // With dynamic filter targeting only the last row: must NOT prune by limit, so the last row group is read
        DynamicFilter lastRowDynamicFilter = new StaticDynamicFilter(
                TupleDomain.withColumnDomains(ImmutableMap.of(idHandle, Domain.singleValue(BIGINT, totalRows - 1))));
        ReadResult dynamicFilterResult = readParquetRows(
                provider,
                session,
                ImmutableList.of(idHandle, payloadHandle),
                tableSchema,
                dataInputFile,
                totalRows,
                ImmutableList.of(),
                lastRowDynamicFilter,
                TupleDomain.all(),
                OptionalLong.of(1));
        assertThat(dynamicFilterResult.rowCount()).isEqualTo(lastRowGroupRows);
    }

    @Test
    void testPartitionOnlyScanCapsRowsWithLimit(@TempDir Path tempDir)
            throws IOException
    {
        ColumnIdentity regionkeyIdentity = new ColumnIdentity(1, "regionkey", PRIMITIVE, ImmutableList.of());
        IcebergColumnHandle regionkeyHandle = IcebergColumnHandle.optional(regionkeyIdentity).columnType(BIGINT).build();
        Schema tableSchema = new Schema(optional(regionkeyIdentity.getId(), "regionkey", Types.LongType.get()));

        Path dataFilePath = tempDir.resolve("partition_only.parquet");
        writeParquetFileToDisk(dataFilePath, ImmutableList.of(BIGINT), ImmutableList.of("regionkey"), new Page(createBigintBlock(1L, 1L, 1L)));
        LocalInputFile dataInputFile = new LocalInputFile(dataFilePath.toFile());

        IcebergPageSourceProvider provider = createPageSourceProvider(MemoryContext.NO_LIMIT);
        try (ConnectorPageSource pageSource = provider.createPageSource(
                createSession(),
                ImmutableList.of(regionkeyHandle),
                tableSchema,
                PartitionSpec.builderFor(tableSchema).identity("regionkey").build(),
                new PartitionData(new Object[] {1L}),
                ImmutableList.of(),
                DynamicFilter.EMPTY,
                TupleDomain.all(),
                TupleDomain.all(),
                OptionalLong.of(7),
                dataInputFile.location().toString(),
                0,
                dataInputFile.length(),
                dataInputFile.length(),
                100,
                PARQUET,
                new IcebergTableCredentials(ImmutableMap.of(), ImmutableList.of()),
                OptionalLong.of(0),
                OptionalLong.empty(),
                Optional.empty(),
                newSimpleAggregatedMemoryContext(),
                Optional.empty())) {
            assertThat(pageSource).isInstanceOf(FixedPageSource.class);
            long rowCount = 0;
            while (!pageSource.isFinished()) {
                SourcePage page = pageSource.getNextSourcePage();
                if (page != null) {
                    rowCount += page.getPositionCount();
                }
            }
            assertThat(rowCount).isEqualTo(7);
        }
    }

    private record ReadResult(long rowCount, long completedBytes) {}

    private static ReadResult readParquetRows(
            IcebergPageSourceProvider provider,
            TestingConnectorSession session,
            List<IcebergColumnHandle> columns,
            Schema tableSchema,
            LocalInputFile dataInputFile,
            long fileRecordCount,
            List<DeleteFile> deletes,
            DynamicFilter dynamicFilter,
            TupleDomain<IcebergColumnHandle> unenforcedPredicate,
            OptionalLong limit)
            throws IOException
    {
        try (ConnectorPageSource pageSource = provider.createPageSource(
                session,
                columns,
                tableSchema,
                PartitionSpec.unpartitioned(),
                new PartitionData(new Object[] {}),
                deletes,
                dynamicFilter,
                unenforcedPredicate,
                TupleDomain.all(),
                limit,
                dataInputFile.location().toString(),
                0,
                dataInputFile.length(),
                dataInputFile.length(),
                fileRecordCount,
                PARQUET,
                new IcebergTableCredentials(ImmutableMap.of(), ImmutableList.of()),
                OptionalLong.of(0),
                OptionalLong.empty(),
                Optional.empty(),
                newSimpleAggregatedMemoryContext(),
                Optional.empty())) {
            long rowCount = 0;
            while (!pageSource.isFinished()) {
                SourcePage page = pageSource.getNextSourcePage();
                if (page != null) {
                    page.getPage();
                    rowCount += page.getPositionCount();
                }
            }
            return new ReadResult(rowCount, pageSource.getCompletedBytes());
        }
    }

    private static class StaticDynamicFilter
            implements DynamicFilter
    {
        private final TupleDomain<ColumnHandle> predicate;

        public StaticDynamicFilter(TupleDomain<ColumnHandle> predicate)
        {
            this.predicate = predicate;
        }

        @Override
        public Set<ColumnHandle> getColumnsCovered()
        {
            return predicate.getDomains().orElseThrow().keySet();
        }

        @Override
        public CompletableFuture<?> isBlocked()
        {
            return NOT_BLOCKED;
        }

        @Override
        public boolean isComplete()
        {
            return true;
        }

        @Override
        public boolean isAwaitable()
        {
            return false;
        }

        @Override
        public TupleDomain<ColumnHandle> getCurrentPredicate()
        {
            return predicate;
        }
    }

    private static byte[] writeMultiRowGroupIcebergParquetFile(Path path, Schema schema, long rowCount, int rowGroupSizeBytes)
            throws IOException
    {
        List<Record> records = new ArrayList<>(toIntExact(rowCount));
        for (long id = 0; id < rowCount; id++) {
            Record record = GenericRecord.create(schema);
            record.setField("id", id);
            record.setField("payload", "payload-" + id + "-" + "x".repeat(120));
            records.add(record);
        }
        return writeIcebergParquetFileToDisk(path, schema, records, rowGroupSizeBytes);
    }

    private static byte[] writeIcebergParquetFileToDisk(Path path, Schema schema, List<Record> records, int rowGroupSizeBytes)
            throws IOException
    {
        InMemoryOutputFile outputFile = new InMemoryOutputFile();
        try (FileAppender<Record> writer = Parquet.write(outputFile)
                .schema(schema)
                .createWriterFunc(GenericParquetWriter::create)
                .set(PARQUET_COMPRESSION, "uncompressed")
                .set(PARQUET_ROW_GROUP_SIZE_BYTES, Integer.toString(rowGroupSizeBytes))
                .set(PARQUET_PAGE_SIZE_BYTES, "4096")
                .set(PARQUET_PAGE_ROW_LIMIT, "64")
                .build()) {
            writer.addAll(records);
        }
        byte[] bytes = outputFile.toByteArray();
        Files.write(path, bytes);
        return bytes;
    }

    private static void writeParquetFileToDisk(Path path, List<Type> types, List<String> columnNames, Page page)
            throws IOException
    {
        Slice parquetBytes = writeParquetFile(ParquetWriterOptions.builder().build(), types, columnNames, ImmutableList.of(page));
        Files.write(path, parquetBytes.getBytes());
    }

    private static void writeAvroFileToDisk(Path path, Schema schema, List<Record> records)
            throws IOException
    {
        InMemoryOutputFile outputFile = new InMemoryOutputFile();
        try (FileAppender<Record> writer = Avro.write(outputFile)
                .schema(schema)
                .createWriterFunc(DataWriter::create)
                .build()) {
            writer.addAll(records);
        }
        Files.write(path, outputFile.toByteArray());
    }

    private static Block createBigintBlock(long... values)
    {
        BlockBuilder builder = BIGINT.createFixedSizeBlockBuilder(values.length);
        for (long value : values) {
            BIGINT.writeLong(builder, value);
        }
        return builder.build();
    }

    private static Block createVarcharBlock(String... values)
    {
        BlockBuilder builder = VARCHAR.createBlockBuilder(null, values.length);
        for (String value : values) {
            VARCHAR.writeString(builder, value);
        }
        return builder.build();
    }

    private static TestingConnectorSession createSession()
    {
        return createSession(ImmutableMap.of());
    }

    private static TestingConnectorSession createSession(Map<String, Object> propertyValues)
    {
        return TestingConnectorSession.builder()
                .setPropertyMetadata(new IcebergSessionProperties(
                        new IcebergConfig(),
                        new IcebergEncryptionConfig(),
                        ORC_READER_CONFIG,
                        new OrcWriterConfig(),
                        PARQUET_READER_CONFIG,
                        new ParquetWriterConfig()).getSessionProperties())
                .setPropertyValues(propertyValues)
                .build();
    }

    private static IcebergPageSourceProvider createPageSourceProvider(MemoryContext memoryContext)
    {
        BlocksHashFactory blocksHashFactory = new FlatHashStrategyCompiler(new TypeOperators(), new NullSafeHashCompiler(new TypeOperators())).createBlocksHashFactory();
        return new IcebergPageSourceProvider(
                new DefaultIcebergFileSystemFactory(new HdfsFileSystemFactory(HDFS_ENVIRONMENT, HDFS_FILE_SYSTEM_STATS)),
                FILE_IO_FACTORY,
                new FileFormatDataSourceStats(),
                ORC_READER_CONFIG.toOrcReaderOptions(),
                PARQUET_READER_CONFIG.toParquetReaderOptions(),
                TESTING_TYPE_MANAGER,
                ParquetFooterCache.noop(),
                blocksHashFactory,
                ENCRYPTION_MANAGER_FACTORY,
                memoryContext,
                new IcebergConfig().getDomainCompactionThreshold(),
                newDirectExecutorService());
    }

    private static class TestingParquetFooterCache
            implements ParquetFooterCache
    {
        private final Map<ParquetFooterCacheKey, Slice> values = new HashMap<>();
        private int gets;
        private int puts;
        private int invalidations;

        @Override
        public Optional<Slice> get(ParquetFooterCacheKey key)
        {
            gets++;
            return Optional.ofNullable(values.get(key));
        }

        @Override
        public void put(ParquetFooterCacheKey key, Slice footerBytes)
        {
            puts++;
            values.put(key, footerBytes.copy());
        }

        @Override
        public void invalidate(ParquetFooterCacheKey key)
        {
            invalidations++;
            values.remove(key);
        }
    }

    private static class RecordingParquetDataSource
            implements ParquetDataSource
    {
        private final ParquetDataSourceId id = new ParquetDataSourceId("recording");
        private final Slice input;
        private final List<Integer> tailReadLengths = new ArrayList<>();
        private long readBytes;

        public RecordingParquetDataSource(Slice input)
        {
            this.input = input;
        }

        @Override
        public ParquetDataSourceId getId()
        {
            return id;
        }

        @Override
        public long getReadBytes()
        {
            return readBytes;
        }

        @Override
        public long getReadTimeNanos()
        {
            return 0;
        }

        @Override
        public long getEstimatedSize()
        {
            return input.length();
        }

        @Override
        public Slice readTail(int length)
        {
            tailReadLengths.add(length);
            int readSize = toIntExact(min(input.length(), length));
            readBytes += readSize;
            return input.slice(input.length() - readSize, readSize);
        }

        @Override
        public Slice readFully(long position, int length)
        {
            readBytes += length;
            return input.slice(toIntExact(position), length);
        }

        @Override
        public <K> Map<K, ChunkedInputStream> planRead(ListMultimap<K, DiskRange> diskRanges, AggregatedMemoryContext memoryContext)
        {
            throw new UnsupportedOperationException();
        }
    }
}
