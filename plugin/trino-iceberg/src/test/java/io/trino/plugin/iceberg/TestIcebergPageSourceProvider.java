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
import com.google.common.collect.ImmutableSet;
import com.google.common.collect.ListMultimap;
import io.airlift.slice.Slice;
import io.airlift.slice.Slices;
import io.airlift.units.DataSize;
import io.trino.filesystem.ForwardingTrinoFileSystem;
import io.trino.filesystem.Location;
import io.trino.filesystem.TrinoFileSystemFactory;
import io.trino.filesystem.TrinoInputFile;
import io.trino.filesystem.hdfs.HdfsFileSystemFactory;
import io.trino.filesystem.local.LocalInputFile;
import io.trino.filesystem.memory.MemoryFileSystemFactory;
import io.trino.filesystem.memory.MemoryInputFile;
import io.trino.memory.context.AggregatedMemoryContext;
import io.trino.operator.FlatHashStrategyCompiler;
import io.trino.operator.NullSafeHashCompiler;
import io.trino.parquet.DiskRange;
import io.trino.parquet.ParquetDataSource;
import io.trino.parquet.ParquetDataSourceId;
import io.trino.parquet.ParquetPrefetchLimiter;
import io.trino.parquet.cache.MemoryParquetFooterCache;
import io.trino.parquet.cache.ParquetFooterCache;
import io.trino.parquet.cache.ParquetFooterCacheKey;
import io.trino.parquet.metadata.ParquetMetadata;
import io.trino.parquet.reader.ChunkedInputStream;
import io.trino.parquet.reader.MetadataReader;
import io.trino.parquet.writer.ParquetWriterOptions;
import io.trino.plugin.base.metrics.FileFormatDataSourceStats;
import io.trino.plugin.base.metrics.LongCount;
import io.trino.plugin.hive.HiveTransactionHandle;
import io.trino.plugin.hive.orc.OrcReaderConfig;
import io.trino.plugin.hive.orc.OrcWriterConfig;
import io.trino.plugin.hive.parquet.ParquetReaderConfig;
import io.trino.plugin.hive.parquet.ParquetWriterConfig;
import io.trino.plugin.iceberg.delete.DeleteFile;
import io.trino.plugin.iceberg.encryption.IcebergEncryptionConfig;
import io.trino.spi.BlocksHashFactory;
import io.trino.spi.Page;
import io.trino.spi.SplitWeight;
import io.trino.spi.block.Block;
import io.trino.spi.block.BlockBuilder;
import io.trino.spi.connector.ColumnHandle;
import io.trino.spi.connector.ConnectorPageSource;
import io.trino.spi.connector.ConnectorSession;
import io.trino.spi.connector.DynamicFilter;
import io.trino.spi.connector.EmptyPageSource;
import io.trino.spi.connector.FixedPageSource;
import io.trino.spi.connector.MemoryContext;
import io.trino.spi.connector.SourcePage;
import io.trino.spi.metrics.Metric;
import io.trino.spi.predicate.Domain;
import io.trino.spi.predicate.TupleDomain;
import io.trino.spi.type.Type;
import io.trino.spi.type.TypeOperators;
import io.trino.testing.TestingConnectorSession;
import org.apache.avro.SchemaBuilder;
import org.apache.avro.file.DataFileWriter;
import org.apache.avro.generic.GenericData;
import org.apache.avro.generic.GenericDatumWriter;
import org.apache.iceberg.FileContent;
import org.apache.iceberg.FileFormat;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.PartitionSpecParser;
import org.apache.iceberg.Schema;
import org.apache.iceberg.SchemaParser;
import org.apache.iceberg.avro.Avro;
import org.apache.iceberg.data.GenericRecord;
import org.apache.iceberg.data.Record;
import org.apache.iceberg.data.avro.DataWriter;
import org.apache.iceberg.data.parquet.GenericParquetWriter;
import org.apache.iceberg.inmemory.InMemoryOutputFile;
import org.apache.iceberg.io.FileAppender;
import org.apache.iceberg.io.FileWriter;
import org.apache.iceberg.mapping.MappedField;
import org.apache.iceberg.mapping.MappingUtil;
import org.apache.iceberg.mapping.NameMapping;
import org.apache.iceberg.parquet.Parquet;
import org.apache.iceberg.types.Types;
import org.apache.iceberg.types.Types.LongType;
import org.apache.iceberg.types.Types.StringType;
import org.apache.iceberg.types.Types.StructType;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalInt;
import java.util.OptionalLong;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Function;
import java.util.stream.LongStream;

import static com.google.common.collect.Iterables.getOnlyElement;
import static com.google.common.util.concurrent.MoreExecutors.newDirectExecutorService;
import static io.airlift.slice.Slices.utf8Slice;
import static io.airlift.units.DataSize.Unit.BYTE;
import static io.trino.hdfs.HdfsTestUtils.HDFS_ENVIRONMENT;
import static io.trino.hdfs.HdfsTestUtils.HDFS_FILE_SYSTEM_STATS;
import static io.trino.memory.context.AggregatedMemoryContext.newSimpleAggregatedMemoryContext;
import static io.trino.parquet.AbstractParquetDataSource.PREFETCHED_BYTES;
import static io.trino.parquet.ParquetTestUtils.writeParquetFile;
import static io.trino.plugin.iceberg.ColumnIdentity.TypeCategory.PRIMITIVE;
import static io.trino.plugin.iceberg.IcebergErrorCode.ICEBERG_BAD_DATA;
import static io.trino.plugin.iceberg.IcebergFileFormat.AVRO;
import static io.trino.plugin.iceberg.IcebergFileFormat.PARQUET;
import static io.trino.plugin.iceberg.IcebergSessionProperties.PARQUET_PREFETCH_ENABLED;
import static io.trino.plugin.iceberg.IcebergTestUtils.ENCRYPTION_MANAGER_FACTORY;
import static io.trino.plugin.iceberg.IcebergTestUtils.FILE_IO_FACTORY;
import static io.trino.plugin.iceberg.IcebergUtil.getColumnHandle;
import static io.trino.plugin.iceberg.IcebergUtil.getProjectedColumns;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.TypeUtils.writeNativeValue;
import static io.trino.spi.type.VarcharType.VARCHAR;
import static io.trino.testing.assertions.TrinoExceptionAssert.assertTrinoExceptionThrownBy;
import static io.trino.type.InternalTypeManager.TESTING_TYPE_MANAGER;
import static java.lang.Math.min;
import static java.lang.Math.toIntExact;
import static org.apache.iceberg.Files.localOutput;
import static org.apache.iceberg.MetadataColumns.ROW_POSITION;
import static org.apache.iceberg.TableProperties.PARQUET_COMPRESSION;
import static org.apache.iceberg.TableProperties.PARQUET_PAGE_ROW_LIMIT;
import static org.apache.iceberg.TableProperties.PARQUET_PAGE_SIZE_BYTES;
import static org.apache.iceberg.TableProperties.PARQUET_ROW_GROUP_SIZE_BYTES;
import static org.apache.iceberg.encryption.EncryptedFiles.plainAsEncryptedOutput;
import static org.apache.iceberg.formats.FormatModelRegistry.dataWriteBuilder;
import static org.apache.iceberg.types.Types.NestedField.optional;
import static org.assertj.core.api.Assertions.assertThat;

class TestIcebergPageSourceProvider
{
    private static final OrcReaderConfig ORC_READER_CONFIG = new OrcReaderConfig();
    private static final ParquetReaderConfig PARQUET_READER_CONFIG = new ParquetReaderConfig();
    private static final int ROWS = 4096;
    private static final long PARTITION = 7;
    private static final Schema SCHEMA = new Schema(
            optional(1, "name", StringType.get()),
            optional(2, "label", StringType.get()),
            optional(3, "nested", StructType.of(optional(4, "value", StringType.get()))),
            optional(5, "part", LongType.get()));
    private static final PartitionSpec SPEC = PartitionSpec.builderFor(SCHEMA).identity("part").build();
    private static final IcebergColumnHandle NAME = column(1);
    private static final IcebergColumnHandle LABEL = column(2);
    private static final IcebergColumnHandle NESTED_VALUE = column(4);
    private static final IcebergColumnHandle PART = column(5);

    private enum Projection
    {
        PLAIN(false, NAME),
        // Partition values, metadata and the dereferenced struct are built by the wrapper or cover nothing
        CONSTANTS_AND_DEREFERENCE(false, PART, IcebergColumnHandle.pathColumnHandle(), NAME, getColumnHandle(ROW_POSITION, TESTING_TYPE_MANAGER), NESTED_VALUE),
        // The delete filter loads the label dictionary, but the page hides the label behind the partition value transform
        UNPROJECTED_DELETE_COLUMN(true, PART, NAME),
        // The delete filter selects within the page the caller gets, which still holds both dictionaries
        PROJECTED_DELETE_COLUMN(true, NAME, LABEL);

        private final boolean deleteByLabel;
        private final List<IcebergColumnHandle> columns;

        Projection(boolean deleteByLabel, IcebergColumnHandle... columns)
        {
            this.deleteByLabel = deleteByLabel;
            this.columns = ImmutableList.copyOf(columns);
        }
    }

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
                ImmutableSet.of(),
                TupleDomain.all(),
                OptionalLong.empty(),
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
                ImmutableSet.of(),
                TupleDomain.all(),
                OptionalLong.empty(),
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
                ImmutableSet.of(),
                TupleDomain.all(),
                OptionalLong.empty(),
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

    // A V2 scan subtracts the coverage a page source reports from the page it charges, so Iceberg's wrappers
    // must report the dictionaries of exactly the file columns they pass through
    @ParameterizedTest
    @EnumSource
    void testCoverageOfPassedFileColumns(Projection projection, @TempDir Path directory)
            throws IOException
    {
        Split split = writeSplit(directory);
        long name = coveredBytes(split, ImmutableList.of(NAME), false);
        // The label has a dictionary of its own
        long nameAndLabel = coveredBytes(split, ImmutableList.of(NAME, LABEL), false);
        assertThat(name).isPositive().isLessThan(nameAndLabel);
        assertThat(coveredBytes(split, projection.columns, projection.deleteByLabel)).isEqualTo(projection.columns.contains(LABEL) ? nameAndLabel : name);
    }

    @Test
    void testEqualityDeleteOnProjectedColumn(@TempDir Path directory)
            throws IOException
    {
        List<String> labels = new ArrayList<>();
        try (ConnectorPageSource source = openSplit(writeSplit(directory), ImmutableList.of(NAME, LABEL), true, TupleDomain.all(), MemoryContext.NO_LIMIT)) {
            while (!source.isFinished()) {
                SourcePage page = source.getNextSourcePage();
                if (page != null) {
                    Block block = page.getBlock(1);
                    for (int position = 0; position < page.getPositionCount(); position++) {
                        labels.add(VARCHAR.getSlice(block, position).toStringUtf8());
                    }
                }
            }
        }
        // The rows carry eight labels in turn, and one of them is deleted
        assertThat(labels).hasSize(ROWS / 8 * 7).doesNotContain("label-3");
    }

    @ParameterizedTest
    @EnumSource(names = {"ORC", "PARQUET"})
    void testPrunedSplitReleasesReaderAtOpen(IcebergFileFormat format, @TempDir Path directory)
            throws IOException
    {
        Split split = writeSplit(directory, format);
        TupleDomain<IcebergColumnHandle> absent = TupleDomain.withColumnDomains(ImmutableMap.of(NAME, Domain.singleValue(VARCHAR, utf8Slice("absent"))));
        AtomicLong splitBytes = new AtomicLong();
        // Other callers keep the reader open until the first read, as every split did before
        try (ConnectorPageSource pruned = openSplit(split, ImmutableList.of(NAME), false, absent, splitBytes::set);
                ConnectorPageSource unfinished = createPageSourceProvider(MemoryContext.NO_LIMIT).createPageSource(
                        createSession(),
                        ImmutableList.of(NAME),
                        SCHEMA,
                        SPEC,
                        new PartitionData(new Object[] {PARTITION}),
                        ImmutableList.of(),
                        DynamicFilter.EMPTY,
                        absent,
                        ImmutableSet.of(),
                        TupleDomain.all(),
                        OptionalLong.empty(),
                        split.data(),
                        0,
                        split.dataSize(),
                        split.dataSize(),
                        ROWS,
                        split.format(),
                        new IcebergTableCredentials(ImmutableMap.of(), ImmutableList.of()),
                        OptionalLong.of(0),
                        OptionalLong.empty(),
                        Optional.empty(),
                        newSimpleAggregatedMemoryContext(),
                        Optional.empty())) {
            assertThat(splitBytes.get()).isZero();
            assertThat(pruned.isFinished()).isTrue();
            assertThat(unfinished.isFinished()).isFalse();
            assertThat(pruned.getNextSourcePage()).isNull();
            assertThat(unfinished.getNextSourcePage()).isNull();
            assertThat(unfinished.isFinished()).isTrue();
            // The split reads the same rows and input
            assertThat(pruned.getCompletedPositions()).isEqualTo(unfinished.getCompletedPositions()).hasValue(0);
            assertThat(pruned.getCompletedBytes()).isPositive().isEqualTo(unfinished.getCompletedBytes());
            assertThat(pruned.getMetrics()).isEqualTo(unfinished.getMetrics());
        }
    }

    @Test
    void testAvroDuplicateFieldIdFromNameMapping(@TempDir Path tempDir)
            throws IOException
    {
        org.apache.avro.Schema avroSchema = SchemaBuilder.record("record")
                .fields()
                .optionalLong("x")
                .optionalLong("y")
                .endRecord();
        Path dataFilePath = tempDir.resolve("duplicate_id.avro");
        try (DataFileWriter<GenericData.Record> writer = new DataFileWriter<>(new GenericDatumWriter<>(avroSchema))) {
            writer.create(avroSchema, dataFilePath.toFile());
            GenericData.Record record = new GenericData.Record(avroSchema);
            record.put("x", 1L);
            record.put("y", 2L);
            writer.append(record);
        }
        LocalInputFile dataInputFile = new LocalInputFile(dataFilePath.toFile());

        Schema tableSchema = new Schema(optional(1, "x", Types.LongType.get()));
        NameMapping nameMapping = NameMapping.of(MappedField.of(1, ImmutableList.of("x", "y")));
        IcebergColumnHandle columnHandle = IcebergColumnHandle.optional(new ColumnIdentity(1, "x", PRIMITIVE, ImmutableList.of()))
                .columnType(BIGINT)
                .build();

        IcebergPageSourceProvider provider = createPageSourceProvider(MemoryContext.NO_LIMIT);
        assertTrinoExceptionThrownBy(() -> provider.createPageSource(
                createSession(),
                ImmutableList.of(columnHandle),
                tableSchema,
                PartitionSpec.unpartitioned(),
                new PartitionData(new Object[] {}),
                ImmutableList.of(),
                DynamicFilter.EMPTY,
                TupleDomain.all(),
                ImmutableSet.of(),
                TupleDomain.all(),
                OptionalLong.empty(),
                dataInputFile.location().toString(),
                0,
                dataInputFile.length(),
                dataInputFile.length(),
                1,
                AVRO,
                new IcebergTableCredentials(ImmutableMap.of(), ImmutableList.of()),
                OptionalLong.of(0),
                OptionalLong.empty(),
                Optional.of(nameMapping),
                newSimpleAggregatedMemoryContext(),
                Optional.empty()))
                .hasErrorCode(ICEBERG_BAD_DATA)
                .hasMessageContaining("Duplicate Iceberg field ID 1");
    }

    @Test
    void testParquetPrefetch()
            throws IOException
    {
        Location remoteFile = Location.of("s3://bucket/data.parquet");
        assertThat(readParquetFileMetrics(remoteFile, ImmutableMap.of())).doesNotContainKey(PREFETCHED_BYTES);
        assertThat(readParquetFileMetrics(remoteFile, ImmutableMap.of(PARQUET_PREFETCH_ENABLED, true)))
                .hasEntrySatisfying(PREFETCHED_BYTES, bytes -> assertThat(((LongCount) bytes).getTotal()).isPositive());
        // only reads from object storage are prefetched, and a location without a scheme is in HDFS
        for (String location : ImmutableList.of("local:///data.parquet", "hdfs://namenode/data.parquet", "/data.parquet")) {
            assertThat(readParquetFileMetrics(Location.of(location), ImmutableMap.of(PARQUET_PREFETCH_ENABLED, true))).doesNotContainKey(PREFETCHED_BYTES);
        }
    }

    private static Map<String, Metric<?>> readParquetFileMetrics(Location location, Map<String, Object> sessionProperties)
            throws IOException
    {
        ColumnIdentity regionkeyIdentity = new ColumnIdentity(1, "regionkey", PRIMITIVE, ImmutableList.of());
        IcebergColumnHandle regionkeyHandle = IcebergColumnHandle.optional(regionkeyIdentity).columnType(BIGINT).build();
        Schema tableSchema = new Schema(optional(regionkeyIdentity.getId(), "regionkey", Types.LongType.get()));
        Slice data = writeParquetFile(ParquetWriterOptions.builder().build(), ImmutableList.of(BIGINT), ImmutableList.of("regionkey"), ImmutableList.of(new Page(createBigintBlock(1L, 2L, 3L))));

        TrinoFileSystemFactory fileSystemFactory = identity -> new ForwardingTrinoFileSystem(new MemoryFileSystemFactory().create(identity))
        {
            @Override
            public TrinoInputFile newInputFile(Location location, long length)
            {
                return new MemoryInputFile(location, data);
            }
        };
        ConnectorSession session = createSession(ImmutableMap.<String, Object>builder()
                .put("parquet_small_file_threshold", "0B")
                .putAll(sessionProperties)
                .buildOrThrow());
        try (ConnectorPageSource pageSource = createPageSourceProvider(fileSystemFactory, MemoryContext.NO_LIMIT).createPageSource(
                session,
                ImmutableList.of(regionkeyHandle),
                tableSchema,
                PartitionSpec.unpartitioned(),
                new PartitionData(new Object[] {}),
                ImmutableList.of(),
                DynamicFilter.EMPTY,
                TupleDomain.all(),
                ImmutableSet.of(),
                TupleDomain.all(),
                OptionalLong.empty(),
                location.toString(),
                0,
                data.length(),
                data.length(),
                3, // fileRecordCount
                PARQUET,
                new IcebergTableCredentials(ImmutableMap.of(), ImmutableList.of()),
                OptionalLong.of(0), // dataSequenceNumber
                OptionalLong.empty(),
                Optional.of(MappingUtil.create(tableSchema)), // the file has no field ids
                newSimpleAggregatedMemoryContext(),
                Optional.empty())) {
            Page page = pageSource.getNextSourcePage().getPage();
            assertThat(BIGINT.getLong(page.getBlock(0), 0)).isEqualTo(1L);
            return pageSource.getMetrics().getMetrics();
        }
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

    private static long coveredBytes(Split split, List<IcebergColumnHandle> columns, boolean deleteByLabel)
            throws IOException
    {
        AtomicLong splitBytes = new AtomicLong();
        MemoryContext splitMemory = splitBytes::set;
        try (ConnectorPageSource source = openSplit(split, columns, deleteByLabel, TupleDomain.all(), splitMemory)) {
            SourcePage page = null;
            while (page == null) {
                page = source.getNextSourcePage();
            }
            assertThat(page.getPage().getChannelCount()).isEqualTo(columns.size());
            assertThat(source.coveredBytes(MemoryContext.NO_LIMIT, page)).isZero();
            long covered = source.coveredBytes(splitMemory, page);
            // The checks the V2 scan makes
            assertThat(covered)
                    .isLessThanOrEqualTo(page.getRetainedSizeInBytes())
                    .isLessThanOrEqualTo(splitBytes.get());
            return covered;
        }
    }

    private record Split(IcebergFileFormat format, String data, long dataSize, String delete, long deleteSize) {}

    private static Split writeSplit(Path directory)
            throws IOException
    {
        return writeSplit(directory, PARQUET);
    }

    private static Split writeSplit(Path directory, IcebergFileFormat format)
            throws IOException
    {
        Path data = directory.resolve("data");
        write(data, format, SCHEMA, row -> GenericRecord.create(SCHEMA).copy(ImmutableMap.of(
                "name", "name-%02d-%s".formatted(row % 16, "x".repeat(64)),
                "label", "label-" + row % 8,
                "nested", GenericRecord.create(SCHEMA.findType("nested").asStructType()).copy("value", "value-" + row % 4),
                "part", PARTITION)), ROWS);
        Schema deleteSchema = SCHEMA.select("label");
        Path delete = directory.resolve("delete.parquet");
        write(delete, PARQUET, deleteSchema, _ -> GenericRecord.create(deleteSchema).copy("label", "label-3"), 1);
        return new Split(format, location(data), data.toFile().length(), location(delete), delete.toFile().length());
    }

    private static void write(Path path, IcebergFileFormat format, Schema schema, Function<Integer, Record> rows, int count)
            throws IOException
    {
        try (FileWriter<Record, ?> writer = dataWriteBuilder(format.toIceberg(), Record.class, plainAsEncryptedOutput(localOutput(path.toFile())))
                .schema(schema)
                .spec(PartitionSpec.unpartitioned())
                .build()) {
            for (int row = 0; row < count; row++) {
                writer.write(rows.apply(row));
            }
        }
    }

    private static String location(Path path)
    {
        return new LocalInputFile(path.toFile()).location().toString();
    }

    private static ConnectorPageSource openSplit(Split split, List<IcebergColumnHandle> columns, boolean deleteByLabel, TupleDomain<IcebergColumnHandle> predicate, MemoryContext splitMemory)
    {
        List<DeleteFile> deletes = ImmutableList.of();
        if (deleteByLabel) {
            deletes = ImmutableList.of(new DeleteFile(
                    FileContent.EQUALITY_DELETES,
                    split.delete(),
                    FileFormat.PARQUET,
                    1,
                    split.deleteSize(),
                    ImmutableList.of(LABEL.getId()),
                    OptionalLong.empty(),
                    OptionalLong.empty(),
                    1,
                    OptionalLong.empty(),
                    Optional.empty(),
                    Optional.empty()));
        }
        IcebergSplit icebergSplit = new IcebergSplit(
                split.data(),
                0,
                split.dataSize(),
                split.dataSize(),
                ROWS,
                split.format(),
                SPEC.specId(),
                ImmutableList.of(writeNativeValue(BIGINT, PARTITION)),
                deletes,
                SplitWeight.standard(),
                TupleDomain.all(),
                Optional.empty(),
                OptionalLong.of(0),
                OptionalLong.empty(),
                Optional.empty());
        IcebergTableHandle table = new IcebergTableHandle(
                "test",
                "test",
                TableType.DATA,
                OptionalLong.empty(),
                SchemaParser.toJson(SCHEMA),
                OptionalInt.of(SPEC.specId()),
                ImmutableMap.of(SPEC.specId(), PartitionSpecParser.toJson(SPEC)),
                Optional.empty(),
                2,
                predicate,
                TupleDomain.all(),
                ImmutableSet.of(),
                OptionalLong.empty(),
                ImmutableSet.copyOf(columns),
                Optional.empty(),
                split.data(),
                ImmutableMap.of(),
                Optional.empty(),
                false,
                Optional.empty(),
                ImmutableSet.of(),
                Optional.of(false));
        return createPageSourceProvider(MemoryContext.NO_LIMIT).createPageSource(
                new HiveTransactionHandle(false),
                createSession(),
                icebergSplit,
                table,
                Optional.of(new IcebergTableCredentials(ImmutableMap.of(), ImmutableList.of())),
                ImmutableList.copyOf(columns),
                DynamicFilter.EMPTY,
                splitMemory);
    }

    private static IcebergColumnHandle column(int fieldId)
    {
        return getOnlyElement(getProjectedColumns(SCHEMA, TESTING_TYPE_MANAGER, ImmutableSet.of(fieldId)));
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

        LocalInputFile dataInputFile = new LocalInputFile(dataFilePath.toFile());
        IcebergPageSourceProvider provider = createPageSourceProvider(MemoryContext.NO_LIMIT);
        TestingConnectorSession session = createSession(ImmutableMap.of("parquet_small_file_threshold", "0B"));
        List<IcebergColumnHandle> columns = ImmutableList.of(idHandle, payloadHandle);

        // SPI entry point propagates IcebergTableHandle.getLimit() into ParquetReader
        IcebergTableHandle limitedHandle = new IcebergTableHandle(
                "schema",
                "table",
                TableType.DATA,
                OptionalLong.empty(),
                SchemaParser.toJson(tableSchema),
                OptionalInt.of(PartitionSpec.unpartitioned().specId()),
                ImmutableMap.of(PartitionSpec.unpartitioned().specId(), PartitionSpecParser.toJson(PartitionSpec.unpartitioned())),
                Optional.empty(),
                2,
                TupleDomain.all(),
                TupleDomain.all(),
                ImmutableSet.of(),
                OptionalLong.of(1),
                ImmutableSet.of(idHandle, payloadHandle),
                Optional.empty(),
                tempDir.toUri().toString(),
                ImmutableMap.of(),
                Optional.empty(),
                false,
                Optional.empty(),
                ImmutableSet.of(),
                Optional.of(false));
        IcebergSplit split = new IcebergSplit(
                dataInputFile.location().toString(),
                0, // start
                dataInputFile.length(),
                dataInputFile.length(),
                totalRows,
                PARQUET,
                PartitionSpec.unpartitioned().specId(),
                ImmutableList.of(),
                ImmutableList.of(),
                SplitWeight.standard(),
                TupleDomain.all(),
                Optional.empty(),
                OptionalLong.of(0),
                OptionalLong.empty(),
                Optional.empty());
        ReadResult spiSingleRowResult;
        try (ConnectorPageSource spiPageSource = provider.createPageSource(
                new HiveTransactionHandle(false),
                session,
                split,
                limitedHandle,
                Optional.of(new IcebergTableCredentials(ImmutableMap.of(), ImmutableList.of())),
                ImmutableList.of(idHandle, payloadHandle),
                DynamicFilter.EMPTY,
                MemoryContext.NO_LIMIT)) {
            spiSingleRowResult = consumePageSource(spiPageSource);
        }
        assertThat(spiSingleRowResult.rowCount()).isEqualTo(1);

        ReadResult fullResult = readParquetRows(
                provider,
                session,
                columns,
                tableSchema,
                dataInputFile,
                totalRows,
                ImmutableList.of(), // deletes
                DynamicFilter.EMPTY,
                OptionalLong.empty());
        assertThat(fullResult.rowCount()).isEqualTo(totalRows);

        ReadResult singleGroupResult = readParquetRows(
                provider,
                session,
                columns,
                tableSchema,
                dataInputFile,
                totalRows,
                ImmutableList.of(), // deletes
                DynamicFilter.EMPTY,
                OptionalLong.of(firstRowGroupRows));
        assertThat(singleGroupResult.rowCount()).isEqualTo(firstRowGroupRows);
        assertThat(spiSingleRowResult.completedBytes()).isLessThan(singleGroupResult.completedBytes());
        assertThat(singleGroupResult.completedBytes()).isLessThan(fullResult.completedBytes());

        // Limit 0 returns EmptyPageSource immediately without reading the file
        try (ConnectorPageSource zeroLimitPageSource = provider.createPageSource(
                session,
                columns,
                tableSchema,
                PartitionSpec.unpartitioned(),
                new PartitionData(new Object[] {}),
                ImmutableList.of(), // deletes
                DynamicFilter.EMPTY,
                TupleDomain.all(),
                ImmutableSet.of(),
                TupleDomain.all(),
                OptionalLong.of(0),
                dataInputFile.location().toString(),
                0, // start
                dataInputFile.length(),
                dataInputFile.length(),
                totalRows,
                PARQUET,
                new IcebergTableCredentials(ImmutableMap.of(), ImmutableList.of()),
                OptionalLong.of(0), // dataSequenceNumber
                OptionalLong.empty(),
                Optional.empty(),
                newSimpleAggregatedMemoryContext(),
                Optional.empty())) {
            assertThat(zeroLimitPageSource).isInstanceOf(EmptyPageSource.class);
        }
    }

    @Test
    void testParquetLimitPruningDisabledWithDeletesAndDynamicFilter(@TempDir Path tempDir)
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
                1L, // dataSequenceNumber
                OptionalLong.empty(),
                Optional.empty(),
                Optional.empty());

        IcebergPageSourceProvider provider = createPageSourceProvider(MemoryContext.NO_LIMIT);
        TestingConnectorSession session = createSession(ImmutableMap.of("parquet_small_file_threshold", "0B"));
        List<IcebergColumnHandle> columns = ImmutableList.of(idHandle, payloadHandle);

        // With deletes: row groups must NOT be pruned by limit, so rows after the deleted first group are returned
        ReadResult deletedResult = readParquetRows(
                provider,
                session,
                columns,
                tableSchema,
                dataInputFile,
                totalRows,
                ImmutableList.of(equalityDelete),
                DynamicFilter.EMPTY,
                OptionalLong.of(1));
        assertThat(deletedResult.rowCount()).isEqualTo(totalRows - firstRowGroupRows);

        // With dynamic filter targeting only the last row: must NOT prune by limit, so the file's last id is returned
        DynamicFilter lastRowDynamicFilter = new StaticDynamicFilter(
                TupleDomain.withColumnDomains(ImmutableMap.of(idHandle, Domain.singleValue(BIGINT, totalRows - 1))));
        ReadResult dynamicFilterResult = readParquetRows(
                provider,
                session,
                columns,
                tableSchema,
                dataInputFile,
                totalRows,
                ImmutableList.of(), // deletes
                lastRowDynamicFilter,
                OptionalLong.of(1));
        assertThat(dynamicFilterResult.ids()).contains(totalRows - 1);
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
        assertThat(readPartitionOnlyRowCount(provider, regionkeyHandle, tableSchema, dataInputFile, 3, OptionalLong.of(2))).isEqualTo(2);
        assertThat(readPartitionOnlyRowCount(provider, regionkeyHandle, tableSchema, dataInputFile, 3, OptionalLong.of(7))).isEqualTo(3);
    }

    private static long readPartitionOnlyRowCount(
            IcebergPageSourceProvider provider,
            IcebergColumnHandle regionkeyHandle,
            Schema tableSchema,
            LocalInputFile dataInputFile,
            long fileRecordCount,
            OptionalLong limit)
            throws IOException
    {
        try (ConnectorPageSource pageSource = provider.createPageSource(
                createSession(),
                ImmutableList.of(regionkeyHandle),
                tableSchema,
                PartitionSpec.builderFor(tableSchema).identity("regionkey").build(),
                new PartitionData(new Object[] {1L}),
                ImmutableList.of(), // deletes
                DynamicFilter.EMPTY,
                TupleDomain.all(),
                ImmutableSet.of(),
                TupleDomain.all(),
                limit,
                dataInputFile.location().toString(),
                0, // start
                dataInputFile.length(),
                dataInputFile.length(),
                fileRecordCount,
                PARQUET,
                new IcebergTableCredentials(ImmutableMap.of(), ImmutableList.of()),
                OptionalLong.of(0), // dataSequenceNumber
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
            return rowCount;
        }
    }

    private record ReadResult(long rowCount, long completedBytes, List<Long> ids) {}

    private static ReadResult readParquetRows(
            IcebergPageSourceProvider provider,
            TestingConnectorSession session,
            List<IcebergColumnHandle> columns,
            Schema tableSchema,
            LocalInputFile dataInputFile,
            long fileRecordCount,
            List<DeleteFile> deletes,
            DynamicFilter dynamicFilter,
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
                TupleDomain.all(),
                ImmutableSet.of(),
                TupleDomain.all(),
                limit,
                dataInputFile.location().toString(),
                0, // start
                dataInputFile.length(),
                dataInputFile.length(),
                fileRecordCount,
                PARQUET,
                new IcebergTableCredentials(ImmutableMap.of(), ImmutableList.of()),
                OptionalLong.of(0), // dataSequenceNumber
                OptionalLong.empty(),
                Optional.empty(),
                newSimpleAggregatedMemoryContext(),
                Optional.empty())) {
            return consumePageSource(pageSource);
        }
    }

    private static ReadResult consumePageSource(ConnectorPageSource pageSource)
    {
        long rowCount = 0;
        ImmutableList.Builder<Long> ids = ImmutableList.builder();
        while (!pageSource.isFinished()) {
            SourcePage page = pageSource.getNextSourcePage();
            if (page != null) {
                Page materialized = page.getPage();
                Block idBlock = materialized.getBlock(0);
                for (int position = 0; position < materialized.getPositionCount(); position++) {
                    ids.add(BIGINT.getLong(idBlock, position));
                }
                rowCount += materialized.getPositionCount();
            }
        }
        return new ReadResult(rowCount, pageSource.getCompletedBytes(), ids.build());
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
        return createPageSourceProvider(new HdfsFileSystemFactory(HDFS_ENVIRONMENT, HDFS_FILE_SYSTEM_STATS), memoryContext);
    }

    private static IcebergPageSourceProvider createPageSourceProvider(TrinoFileSystemFactory fileSystemFactory, MemoryContext memoryContext)
    {
        BlocksHashFactory blocksHashFactory = new FlatHashStrategyCompiler(new TypeOperators(), new NullSafeHashCompiler(new TypeOperators())).createBlocksHashFactory();
        return new IcebergPageSourceProvider(
                new DefaultIcebergFileSystemFactory(fileSystemFactory),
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
                newDirectExecutorService(),
                new ParquetPrefetchLimiter(newDirectExecutorService()));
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
