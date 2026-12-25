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
import io.trino.spi.connector.ConnectorPageSource;
import io.trino.spi.connector.ConnectorSession;
import io.trino.spi.connector.DynamicFilter;
import io.trino.spi.connector.FixedPageSource;
import io.trino.spi.connector.MemoryContext;
import io.trino.spi.connector.SourcePage;
import io.trino.spi.metrics.Metric;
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
import org.apache.iceberg.Schema;
import org.apache.iceberg.avro.Avro;
import org.apache.iceberg.data.GenericRecord;
import org.apache.iceberg.data.Record;
import org.apache.iceberg.data.avro.DataWriter;
import org.apache.iceberg.inmemory.InMemoryOutputFile;
import org.apache.iceberg.io.FileAppender;
import org.apache.iceberg.mapping.MappedField;
import org.apache.iceberg.mapping.MappingUtil;
import org.apache.iceberg.mapping.NameMapping;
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
import java.util.concurrent.atomic.AtomicLong;

import static com.google.common.util.concurrent.MoreExecutors.newDirectExecutorService;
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
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.VarcharType.VARCHAR;
import static io.trino.testing.assertions.TrinoExceptionAssert.assertTrinoExceptionThrownBy;
import static io.trino.type.InternalTypeManager.TESTING_TYPE_MANAGER;
import static java.lang.Math.min;
import static java.lang.Math.toIntExact;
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
                ImmutableSet.of(),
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
                ImmutableSet.of(),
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
                ImmutableSet.of(),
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
