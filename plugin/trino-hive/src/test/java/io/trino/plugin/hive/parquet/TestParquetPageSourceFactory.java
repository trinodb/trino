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
package io.trino.plugin.hive.parquet;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import io.trino.filesystem.Location;
import io.trino.filesystem.memory.MemoryFileSystemFactory;
import io.trino.metastore.HiveType;
import io.trino.parquet.ParquetDataSource;
import io.trino.parquet.ParquetReaderOptions;
import io.trino.parquet.metadata.ParquetMetadata;
import io.trino.parquet.reader.FileParquetDataSource;
import io.trino.parquet.reader.MetadataReader;
import io.trino.parquet.writer.ParquetWriterOptions;
import io.trino.plugin.base.metrics.FileFormatDataSourceStats;
import io.trino.plugin.hive.HiveColumnHandle;
import io.trino.plugin.hive.HiveColumnProjectionInfo;
import io.trino.plugin.hive.HiveConfig;
import io.trino.plugin.hive.HiveStorageFormat;
import io.trino.plugin.hive.Schema;
import io.trino.spi.Page;
import io.trino.spi.block.Block;
import io.trino.spi.block.BlockBuilder;
import io.trino.spi.block.DictionaryBlock;
import io.trino.spi.block.VariableWidthBlock;
import io.trino.spi.connector.ConnectorPageSource;
import io.trino.spi.connector.ConnectorPageSource.WithPageMemory;
import io.trino.spi.connector.MemoryContext;
import io.trino.spi.connector.SourcePage;
import io.trino.spi.predicate.Domain;
import io.trino.spi.predicate.TupleDomain;
import io.trino.spi.security.ConnectorIdentity;
import io.trino.spi.type.IntegerType;
import io.trino.spi.type.RowType;
import io.trino.spi.type.Type;
import org.apache.parquet.example.data.Group;
import org.apache.parquet.example.data.simple.SimpleGroupFactory;
import org.apache.parquet.hadoop.ParquetWriter;
import org.apache.parquet.hadoop.example.ExampleParquetWriter;
import org.apache.parquet.io.LocalOutputFile;
import org.apache.parquet.io.api.Binary;
import org.apache.parquet.schema.GroupType;
import org.apache.parquet.schema.MessageType;
import org.apache.parquet.schema.PrimitiveType;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalInt;
import java.util.concurrent.atomic.AtomicLong;

import static io.airlift.slice.SizeOf.sizeOf;
import static io.airlift.slice.Slices.utf8Slice;
import static io.trino.parquet.ParquetTestUtils.writeParquetFile;
import static io.trino.plugin.hive.HiveColumnHandle.ColumnType.REGULAR;
import static io.trino.plugin.hive.HiveColumnHandle.createBaseColumn;
import static io.trino.plugin.hive.HiveTestUtils.SESSION;
import static io.trino.plugin.hive.TestHiveReaderProjectionsUtil.ROWTYPE_OF_PRIMITIVES;
import static io.trino.plugin.hive.TestHiveReaderProjectionsUtil.ROWTYPE_OF_ROW_AND_PRIMITIVES;
import static io.trino.plugin.hive.TestHiveReaderProjectionsUtil.createProjectedColumnHandle;
import static io.trino.plugin.hive.TestHiveReaderProjectionsUtil.createTestFullColumns;
import static io.trino.plugin.hive.acid.AcidTransaction.NO_ACID_TRANSACTION;
import static io.trino.plugin.hive.parquet.ParquetPageSourceFactory.projectSufficientColumns;
import static io.trino.plugin.hive.util.HiveTypeTranslator.toHiveType;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.RowType.rowType;
import static io.trino.spi.type.VarbinaryType.VARBINARY;
import static io.trino.spi.type.VarcharType.VARCHAR;
import static java.nio.charset.StandardCharsets.UTF_8;
import static org.apache.parquet.column.ParquetProperties.WriterVersion.PARQUET_2_0;
import static org.apache.parquet.hadoop.metadata.CompressionCodecName.UNCOMPRESSED;
import static org.apache.parquet.schema.MessageTypeParser.parseMessageType;
import static org.apache.parquet.schema.PrimitiveType.PrimitiveTypeName.FIXED_LEN_BYTE_ARRAY;
import static org.apache.parquet.schema.PrimitiveType.PrimitiveTypeName.INT32;
import static org.apache.parquet.schema.Type.Repetition.OPTIONAL;
import static org.apache.parquet.schema.Type.Repetition.REQUIRED;
import static org.assertj.core.api.Assertions.assertThat;

public class TestParquetPageSourceFactory
{
    @Test
    public void testGetNestedMixedRepetitionColumnType()
    {
        testGetNestedMixedRepetitionColumnType(true);
        testGetNestedMixedRepetitionColumnType(false);
    }

    private void testGetNestedMixedRepetitionColumnType(boolean useColumnNames)
    {
        RowType rowType = rowType(
                RowType.field(
                        "optional_level2",
                        rowType(RowType.field(
                                "required_level3",
                                IntegerType.INTEGER))));
        HiveColumnHandle columnHandle = new HiveColumnHandle(
                "optional_level1",
                0,
                HiveType.valueOf("struct<optional_level2:struct<required_level3:int>>"),
                rowType,
                Optional.of(
                        new HiveColumnProjectionInfo(
                                ImmutableList.of(1, 1),
                                ImmutableList.of("optional_level2", "required_level3"),
                                toHiveType(IntegerType.INTEGER),
                                IntegerType.INTEGER)),
                REGULAR,
                Optional.empty());
        MessageType fileSchema = new MessageType(
                "hive_schema",
                new GroupType(OPTIONAL, "optional_level1",
                        new GroupType(
                                OPTIONAL,
                                "optional_level2",
                                new PrimitiveType(REQUIRED, INT32, "required_level3"))));
        assertThat(ParquetPageSourceFactory.getColumnType(columnHandle, fileSchema, useColumnNames).get()).isEqualTo(fileSchema.getType("optional_level1"));
    }

    private static final List<String> TEST_COLUMN_NAMES = ImmutableList.of(
            "col_bigint",
            "col_struct_of_primitives",
            "col_struct_of_non_primitives",
            "col_partition_key_1",
            "col_partition_key_2");

    private static final Map<String, Type> TEST_COLUMN_TYPES = ImmutableMap.<String, Type>builder()
            .put("col_bigint", BIGINT)
            .put("col_struct_of_primitives", ROWTYPE_OF_PRIMITIVES)
            .put("col_struct_of_non_primitives", ROWTYPE_OF_ROW_AND_PRIMITIVES)
            .put("col_partition_key_1", BIGINT)
            .put("col_partition_key_2", BIGINT)
            .buildOrThrow();

    private static final Map<String, HiveColumnHandle> TEST_FULL_COLUMNS = createTestFullColumns(TEST_COLUMN_NAMES, TEST_COLUMN_TYPES);

    @Test
    void testNoProjections()
    {
        List<HiveColumnHandle> columns = new ArrayList<>(TEST_FULL_COLUMNS.values());
        List<HiveColumnHandle> sufficientColumns = projectSufficientColumns(columns);
        assertThat(sufficientColumns)
                .describedAs("Full columns should not require any adaptation")
                .isEqualTo(columns);
    }

    @Test
    void testProjectSufficientColumns()
    {
        List<HiveColumnHandle> columns = ImmutableList.of(
                createProjectedColumnHandle(TEST_FULL_COLUMNS.get("col_struct_of_primitives"), ImmutableList.of(0)),
                createProjectedColumnHandle(TEST_FULL_COLUMNS.get("col_struct_of_primitives"), ImmutableList.of(1)),
                createProjectedColumnHandle(TEST_FULL_COLUMNS.get("col_bigint"), ImmutableList.of()),
                createProjectedColumnHandle(TEST_FULL_COLUMNS.get("col_struct_of_non_primitives"), ImmutableList.of(0, 1)),
                createProjectedColumnHandle(TEST_FULL_COLUMNS.get("col_struct_of_non_primitives"), ImmutableList.of(0)));

        List<HiveColumnHandle> sufficientColumns = projectSufficientColumns(columns);
        assertThat(sufficientColumns.get(0)).isEqualTo(columns.get(0));
        assertThat(sufficientColumns.get(1)).isEqualTo(columns.get(1));
        assertThat(sufficientColumns.get(2)).isEqualTo(columns.get(2));
        assertThat(sufficientColumns.get(3)).isEqualTo(columns.get(4));
    }

    @Test
    void testPrunedSplitReleasesReaderAtOpen()
            throws IOException
    {
        BlockBuilder values = BIGINT.createBlockBuilder(null, 1_000);
        for (long value = 0; value < 1_000; value++) {
            BIGINT.writeLong(values, value);
        }
        byte[] file = writeParquetFile(ParquetWriterOptions.builder().build(), ImmutableList.of(BIGINT), ImmutableList.of("value"), ImmutableList.of(new Page(values.build()))).getBytes();
        MemoryFileSystemFactory fileSystemFactory = new MemoryFileSystemFactory();
        Location location = Location.of("memory:///pruned.parquet");
        fileSystemFactory.create(ConnectorIdentity.ofUser("test")).newOutputFile(location).createOrOverwrite(file);
        HiveColumnHandle value = createBaseColumn("value", 0, toHiveType(BIGINT), BIGINT, REGULAR, Optional.empty());
        TupleDomain<HiveColumnHandle> outsideFile = TupleDomain.withColumnDomains(ImmutableMap.of(value, Domain.singleValue(BIGINT, 1_000L)));

        AtomicLong splitBytes = new AtomicLong(-1);
        try (ConnectorPageSource pageSource = createPageSource(fileSystemFactory, location, file.length, ImmutableList.of(value), outsideFile, splitBytes::set)) {
            // No row group can match, so the reader closes and releases its split memory before the first read
            assertThat(pageSource.isFinished()).isTrue();
            assertThat(splitBytes).hasValue(0);
            assertThat(pageSource.getNextSourcePage()).isNull();
            assertThat(pageSource.getCompletedPositions()).hasValue(0);
            // The file footer was still read
            assertThat(pageSource.getCompletedBytes()).isPositive();
        }
    }

    @Test
    void testCoveredBytesRequireSplitMemory()
            throws IOException
    {
        int rowCount = 4_096;
        int dictionarySize = 1_024;
        BlockBuilder values = VARCHAR.createBlockBuilder(null, rowCount);
        for (int position = 0; position < rowCount; position++) {
            VARCHAR.writeSlice(values, utf8Slice("%04d".formatted(position % dictionarySize) + "x".repeat(60)));
        }
        byte[] file = writeParquetFile(ParquetWriterOptions.builder().build(), ImmutableList.of(VARCHAR), ImmutableList.of("value"), ImmutableList.of(new Page(values.build()))).getBytes();
        MemoryFileSystemFactory fileSystemFactory = new MemoryFileSystemFactory();
        Location location = Location.of("memory:///dictionary.parquet");
        fileSystemFactory.create(ConnectorIdentity.ofUser("test")).newOutputFile(location).createOrOverwrite(file);
        HiveColumnHandle value = createBaseColumn("value", 0, toHiveType(VARCHAR), VARCHAR, REGULAR, Optional.empty());

        AtomicLong splitBytes = new AtomicLong();
        MemoryContext splitMemory = splitBytes::set;
        WithPageMemory pageSource = (WithPageMemory) createPageSource(fileSystemFactory, location, file.length, ImmutableList.of(value), splitMemory);
        long dictionaryBytes;
        SourcePage next;
        try (pageSource) {
            SourcePage page = pageSource.getNextSourcePage();
            assertThat(pageSource.coveredBytes(splitMemory, page)).isZero();
            Block block = page.getBlock(0);
            assertThat(VARCHAR.getSlice(block, 0).toStringUtf8()).isEqualTo("0000" + "x".repeat(60));
            VariableWidthBlock dictionary = (VariableWidthBlock) block.getUnderlyingValueBlock();
            // Decoding copies the distinct values into an array of the dictionary's own
            assertThat(dictionary.getRawSlice().isCompact()).isTrue();
            assertThat(dictionary.getRawSlice().byteArray()).hasSize(dictionarySize * 64);
            dictionaryBytes = sizeOf(dictionary.getRawSlice().byteArray()) + sizeOf(dictionary.getRawOffsets());
            long reserved = splitBytes.get();
            assertThat(pageSource.coveredBytes(splitMemory, page))
                    .isEqualTo(dictionaryBytes)
                    .isLessThanOrEqualTo(page.getRetainedSizeInBytes())
                    .isLessThanOrEqualTo(reserved);
            // Another context or none covers nothing, and asking reserves nothing
            AtomicLong otherBytes = new AtomicLong(reserved);
            assertThat(pageSource.coveredBytes(otherBytes::set, page)).isZero();
            assertThat(pageSource.coveredBytes(MemoryContext.NO_LIMIT, page)).isZero();
            assertThat(otherBytes.get()).isEqualTo(reserved);
            assertThat(splitBytes.get()).isEqualTo(reserved);

            // A page stops covering once the next one, over the same dictionary, is read
            next = pageSource.getNextSourcePage();
            assertThat(pageSource.coveredBytes(splitMemory, page)).isZero();
            Block nextBlock = next.getBlock(0);
            assertThat(nextBlock).isInstanceOf(DictionaryBlock.class);
            assertThat(((VariableWidthBlock) nextBlock.getUnderlyingValueBlock()).getRawSlice().byteArray()).isSameAs(dictionary.getRawSlice().byteArray());
            for (int position = 0; position < next.getPositionCount(); position++) {
                assertThat(VARCHAR.getSlice(nextBlock, position).toStringUtf8()).isEqualTo("%04d".formatted((page.getPositionCount() + position) % dictionarySize) + "x".repeat(60));
            }
            assertThat(pageSource.coveredBytes(splitMemory, next)).isEqualTo(dictionaryBytes);
        }
        assertThat(pageSource.coveredBytes(splitMemory, next)).isZero();
        assertThat(splitBytes.get()).isZero();

        try (ConnectorPageSource unlimited = createPageSource(fileSystemFactory, location, file.length, ImmutableList.of(value), MemoryContext.NO_LIMIT)) {
            SourcePage unlimitedPage = unlimited.getNextSourcePage();
            unlimitedPage.getBlock(0);
            assertThat(((WithPageMemory) unlimited).coveredBytes(MemoryContext.NO_LIMIT, unlimitedPage)).isZero();
        }

        // A wrapper fills in a column missing from the file, the way Hive fills in a partition key, and repeats the
        // file column. It reports the coverage of the column it passes through, once.
        HiveColumnHandle missing = createBaseColumn("missing", 1, toHiveType(VARCHAR), VARCHAR, REGULAR, Optional.empty());
        WithPageMemory wrapped = (WithPageMemory) createPageSource(fileSystemFactory, location, file.length, ImmutableList.of(value, missing, value), splitMemory);
        SourcePage wrappedPage;
        try (wrapped) {
            wrappedPage = wrapped.getNextSourcePage();
            Page loaded = wrappedPage.getPage();
            assertThat(loaded.getBlock(2)).isSameAs(loaded.getBlock(0));
            assertThat(wrapped.coveredBytes(splitMemory, wrappedPage))
                    .isEqualTo(dictionaryBytes)
                    .isLessThanOrEqualTo(wrappedPage.getRetainedSizeInBytes());
        }
        assertThat(wrapped.coveredBytes(splitMemory, wrappedPage)).isZero();
        assertThat(splitBytes.get()).isZero();
    }

    @Test
    void testCoveredBytesCountSharedArrayOnce(@TempDir Path directory)
            throws IOException
    {
        // Version 2 of the format dictionary encodes fixed-length columns, and a small uncompressed file is read in place
        MessageType schema = parseMessageType("message fixed { required fixed_len_byte_array(16) first; required fixed_len_byte_array(16) second; }");
        Path path = directory.resolve("fixed.parquet");
        try (ParquetWriter<Group> writer = ExampleParquetWriter.builder(new LocalOutputFile(path))
                .withType(schema)
                .withWriterVersion(PARQUET_2_0)
                .withCompressionCodec(UNCOMPRESSED)
                .withDictionaryEncoding(true)
                .build()) {
            SimpleGroupFactory factory = new SimpleGroupFactory(schema);
            for (int row = 0; row < 1_024; row++) {
                writer.write(factory.newGroup()
                        .append("first", Binary.fromConstantByteArray(fixedValue("first", row % 4)))
                        .append("second", Binary.fromConstantByteArray(fixedValue("second", row % 3))));
            }
        }
        try (ParquetDataSource dataSource = new FileParquetDataSource(path.toFile(), ParquetReaderOptions.defaultOptions())) {
            ParquetMetadata metadata = MetadataReader.readFooter(dataSource, Optional.empty());
            assertThat(metadata.getBlocks()).hasSize(1);
            assertThat(metadata.getBlocks().getFirst().columns()).hasSize(2).allSatisfy(column -> {
                assertThat(column.getPrimitiveType().getPrimitiveTypeName()).isEqualTo(FIXED_LEN_BYTE_ARRAY);
                assertThat(column.getCodec()).isEqualTo(UNCOMPRESSED);
                assertThat(column.getEncodingStats().hasDictionaryPages()).isTrue();
                assertThat(column.getEncodingStats().hasNonDictionaryEncodedPages()).isFalse();
            });
        }
        byte[] file = Files.readAllBytes(path);
        assertThat((long) file.length).isLessThan(new ParquetReaderConfig().getSmallFileThreshold().toBytes());
        MemoryFileSystemFactory fileSystemFactory = new MemoryFileSystemFactory();
        Location location = Location.of("memory:///fixed.parquet");
        fileSystemFactory.create(ConnectorIdentity.ofUser("test")).newOutputFile(location).createOrOverwrite(file);
        List<HiveColumnHandle> columns = ImmutableList.of(
                createBaseColumn("first", 0, toHiveType(VARBINARY), VARBINARY, REGULAR, Optional.empty()),
                createBaseColumn("second", 1, toHiveType(VARBINARY), VARBINARY, REGULAR, Optional.empty()));

        AtomicLong splitBytes = new AtomicLong();
        MemoryContext splitMemory = splitBytes::set;
        WithPageMemory pageSource = (WithPageMemory) createPageSource(fileSystemFactory, location, file.length, columns, splitMemory);
        SourcePage page;
        try (pageSource) {
            assertThat(pageSource.getNextSourcePage().getPositionCount()).isOne();
            page = pageSource.getNextSourcePage();
            assertThat(page.getPositionCount()).isEqualTo(2);
            // Asking before the loads makes each load add its column's coverage
            assertThat(pageSource.coveredBytes(splitMemory, page)).isZero();
            Block first = page.getBlock(0);
            VariableWidthBlock firstDictionary = (VariableWidthBlock) first.getUnderlyingValueBlock();
            byte[] shared = firstDictionary.getRawSlice().byteArray();
            assertThat(shared).hasSize(file.length);
            long firstOffsets = sizeOf(firstDictionary.getRawOffsets());
            assertThat(pageSource.coveredBytes(splitMemory, page)).isBetween(firstOffsets, firstOffsets + sizeOf(shared));
            Block second = page.getBlock(1);
            VariableWidthBlock secondDictionary = (VariableWidthBlock) second.getUnderlyingValueBlock();
            assertThat(secondDictionary.getRawSlice().byteArray()).isSameAs(shared);
            assertThat(secondDictionary.getRawOffsets()).isNotSameAs(firstDictionary.getRawOffsets());
            assertThat(first).isInstanceOf(DictionaryBlock.class);
            assertThat(second).isInstanceOf(DictionaryBlock.class);
            for (int position = 0; position < page.getPositionCount(); position++) {
                assertThat(VARBINARY.getSlice(first, position).getBytes()).isEqualTo(fixedValue("first", (1 + position) % 4));
                assertThat(VARBINARY.getSlice(second, position).getBytes()).isEqualTo(fixedValue("second", (1 + position) % 3));
            }

            // The shared array counts at most once, beside each column's own offsets
            long offsets = firstOffsets + sizeOf(secondDictionary.getRawOffsets());
            long covered = pageSource.coveredBytes(splitMemory, page);
            // Both dictionaries view the whole file in place rather than a compact array of their own, so only the offsets earn credit
            assertThat(covered).isEqualTo(offsets);
            assertThat(splitBytes.get()).isGreaterThanOrEqualTo(covered);
            assertThat(page.getPage().getBlock(1)).isSameAs(second);
            assertThat(pageSource.coveredBytes(splitMemory, page)).isEqualTo(covered);
        }
        assertThat(pageSource.coveredBytes(splitMemory, page)).isZero();
        assertThat(splitBytes.get()).isZero();
    }

    private static byte[] fixedValue(String column, int entry)
    {
        return "%-16s".formatted(column + entry).getBytes(UTF_8);
    }

    private static ConnectorPageSource createPageSource(MemoryFileSystemFactory fileSystemFactory, Location location, long length, List<HiveColumnHandle> columns, MemoryContext memoryContext)
    {
        return createPageSource(fileSystemFactory, location, length, columns, TupleDomain.all(), memoryContext);
    }

    private static ConnectorPageSource createPageSource(
            MemoryFileSystemFactory fileSystemFactory,
            Location location,
            long length,
            List<HiveColumnHandle> columns,
            TupleDomain<HiveColumnHandle> effectivePredicate,
            MemoryContext memoryContext)
    {
        return new ParquetPageSourceFactory(fileSystemFactory, new FileFormatDataSourceStats(), Optional.empty(), new ParquetReaderConfig(), new HiveConfig())
                .createPageSource(
                        SESSION,
                        location,
                        0,
                        length,
                        length,
                        0,
                        new Schema(HiveStorageFormat.PARQUET.getSerde(), false, ImmutableMap.of()),
                        columns,
                        effectivePredicate,
                        Optional.empty(),
                        OptionalInt.empty(),
                        false,
                        NO_ACID_TRANSACTION,
                        memoryContext)
                .orElseThrow();
    }
}
