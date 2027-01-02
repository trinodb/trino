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
package io.trino.parquet.reader;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import io.airlift.slice.Slice;
import io.airlift.units.DataSize;
import io.trino.parquet.ParquetDataSource;
import io.trino.parquet.ParquetReaderOptions;
import io.trino.parquet.metadata.BlockMetadata;
import io.trino.parquet.metadata.ColumnChunkMetadata;
import io.trino.parquet.metadata.IndexReference;
import io.trino.parquet.metadata.ParquetMetadata;
import io.trino.parquet.writer.ParquetWriterOptions;
import io.trino.spi.Page;
import io.trino.spi.block.ArrayBlockBuilder;
import io.trino.spi.block.Block;
import io.trino.spi.block.BlockBuilder;
import io.trino.spi.block.DictionaryBlock;
import io.trino.spi.block.MapBlockBuilder;
import io.trino.spi.block.RowBlockBuilder;
import io.trino.spi.connector.SourcePage;
import io.trino.spi.predicate.Domain;
import io.trino.spi.predicate.Range;
import io.trino.spi.predicate.TupleDomain;
import io.trino.spi.predicate.ValueSet;
import io.trino.spi.type.ArrayType;
import io.trino.spi.type.MapType;
import io.trino.spi.type.Type;
import io.trino.spi.type.TypeOperators;
import org.apache.parquet.bytes.BytesInput;
import org.apache.parquet.bytes.HeapByteBufferAllocator;
import org.apache.parquet.column.ColumnDescriptor;
import org.apache.parquet.column.Encoding;
import org.apache.parquet.column.statistics.Statistics;
import org.apache.parquet.column.values.plain.PlainValuesWriter;
import org.apache.parquet.column.values.rle.RunLengthBitPackingHybridValuesWriter;
import org.apache.parquet.example.data.Group;
import org.apache.parquet.example.data.simple.SimpleGroupFactory;
import org.apache.parquet.format.PageHeader;
import org.apache.parquet.format.PageLocation;
import org.apache.parquet.format.Util;
import org.apache.parquet.hadoop.ParquetFileWriter;
import org.apache.parquet.hadoop.ParquetWriter;
import org.apache.parquet.hadoop.example.ExampleParquetWriter;
import org.apache.parquet.internal.column.columnindex.OffsetIndex;
import org.apache.parquet.io.LocalOutputFile;
import org.apache.parquet.schema.MessageType;
import org.apache.parquet.schema.Types;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Optional;
import java.util.Random;
import java.util.Set;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.BiPredicate;
import java.util.function.Consumer;
import java.util.stream.IntStream;
import java.util.stream.LongStream;

import static com.google.common.collect.Iterables.getOnlyElement;
import static io.airlift.slice.Slices.utf8Slice;
import static io.airlift.slice.Slices.wrappedBuffer;
import static io.airlift.units.DataSize.Unit.KILOBYTE;
import static io.trino.memory.context.AggregatedMemoryContext.newSimpleAggregatedMemoryContext;
import static io.trino.parquet.ParquetMetadataConverter.fromParquetOffsetIndex;
import static io.trino.parquet.ParquetReaderUtils.isOnlyDictionaryEncodingPages;
import static io.trino.parquet.ParquetTestUtils.createParquetReader;
import static io.trino.parquet.ParquetTestUtils.writeParquetFile;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.DoubleType.DOUBLE;
import static io.trino.spi.type.RowType.field;
import static io.trino.spi.type.RowType.rowType;
import static io.trino.spi.type.VarcharType.VARCHAR;
import static java.lang.Math.toIntExact;
import static org.apache.parquet.column.ParquetProperties.WriterVersion.PARQUET_2_0;
import static org.apache.parquet.hadoop.ParquetFileWriter.Mode.OVERWRITE;
import static org.apache.parquet.hadoop.metadata.CompressionCodecName.UNCOMPRESSED;
import static org.apache.parquet.schema.LogicalTypeAnnotation.listType;
import static org.apache.parquet.schema.PrimitiveType.PrimitiveTypeName.INT64;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class TestParquetReaderOffsetIndexSeek
{
    private static final int ROWS = 20_000;
    private static final int ROW_GROUP_ROWS = 6_000;
    private static final ArrayType ARRAY_TYPE = new ArrayType(BIGINT);
    private static final ArrayType NESTED_ARRAY_TYPE = new ArrayType(ARRAY_TYPE);
    private static final MapType MAP_TYPE = new MapType(BIGINT, BIGINT, new TypeOperators());
    private static final Type ROW_TYPE = rowType(field("a", BIGINT), field("b", BIGINT));
    private static final List<Type> TYPES = ImmutableList.of(BIGINT, ARRAY_TYPE, NESTED_ARRAY_TYPE, MAP_TYPE, ROW_TYPE);
    private static final List<String> COLUMN_NAMES = ImmutableList.of("id", "values", "nested", "map", "row");

    @Test
    void testSkippingPagesOfNestedColumns()
            throws IOException
    {
        // only the nested columns are read, so that the pages skipped by the flat column reader are not counted.
        // The column chunks are larger than the buffer, so the offset indexes are read to skip pages
        ParquetReaderOptions options = ParquetReaderOptions.builder()
                .withMaxReadBlockRowCount(50)
                .withMaxBufferSize(DataSize.of(4, KILOBYTE))
                .build();
        Page expected = createExpectedPage();
        Slice file = writeTrinoFile(expected);
        Page nestedColumns = expected.getColumns(1, 2, 3, 4);
        List<Type> types = TYPES.subList(1, TYPES.size());
        List<String> columnNames = COLUMN_NAMES.subList(1, COLUMN_NAMES.size());
        int totalPages = read(dataSource(file, options), options, types, columnNames, nestedColumns, (_, _) -> true).dataPageReadCount();
        ReadResult result = read(dataSource(file, options), options, types, columnNames, nestedColumns, TestParquetReaderOffsetIndexSeek::isEndOfRowGroup);
        assertThat(result.readPositions()).isGreaterThan(0);
        assertThat(result.dataPageReadCount()).isLessThan(totalPages);
    }

    @Test
    void testSkippedPagesAreNotRead()
            throws IOException
    {
        Page expected = createExpectedPage();
        Slice file = writeTrinoFile(expected);
        assertSkippedPagesAreNotRead(file, expected);
    }

    private static void assertSkippedPagesAreNotRead(Slice file, Page expected)
            throws IOException
    {
        // The buffer is smaller than the column chunks, so they are read in parts and the parts covered by skipped pages are not read.
        // The id column is read lazily too, so pages of a flat column are skipped as well.
        ParquetReaderOptions options = ParquetReaderOptions.builder()
                .withMaxReadBlockRowCount(50)
                .withMaxBufferSize(DataSize.of(4, KILOBYTE))
                .build();
        Page reordered = expected.getColumns(1, 2, 3, 4, 0);
        List<Type> types = ImmutableList.of(ARRAY_TYPE, NESTED_ARRAY_TYPE, MAP_TYPE, ROW_TYPE, BIGINT);
        List<String> columnNames = ImmutableList.of("values", "nested", "map", "row", "id");
        ReadResult all = read(dataSource(file, options), options, types, columnNames, reordered, (_, _) -> true);
        ReadResult endOfRowGroups = read(dataSource(file, options), options, types, columnNames, reordered, TestParquetReaderOffsetIndexSeek::isEndOfRowGroup);
        assertThat(endOfRowGroups.readPositions()).isGreaterThan(0);
        // dictionary pages are always read
        assertThat(endOfRowGroups.readBytes()).isLessThan(all.readBytes() * 3 / 4);

        // The nested columns would hide the savings of the flat column, so the bytes read for the id column alone are compared
        Page withId = expected.getColumns(1, 0);
        Page withoutId = expected.getColumns(1);
        List<Type> withIdTypes = ImmutableList.of(ARRAY_TYPE, BIGINT);
        List<String> withIdNames = ImmutableList.of("values", "id");
        List<Type> withoutIdTypes = ImmutableList.of(ARRAY_TYPE);
        List<String> withoutIdNames = ImmutableList.of("values");
        long idAll = read(dataSource(file, options), options, withIdTypes, withIdNames, withId, (_, _) -> true).readBytes()
                - read(dataSource(file, options), options, withoutIdTypes, withoutIdNames, withoutId, (_, _) -> true).readBytes();
        long idEndOfRowGroups = read(dataSource(file, options), options, withIdTypes, withIdNames, withId, TestParquetReaderOffsetIndexSeek::isEndOfRowGroup).readBytes()
                - read(dataSource(file, options), options, withoutIdTypes, withoutIdNames, withoutId, TestParquetReaderOffsetIndexSeek::isEndOfRowGroup).readBytes();
        assertThat(idEndOfRowGroups).isLessThan(idAll * 3 / 4);

        readRandomColumnSelections(file, options, types, columnNames, reordered, 11);
    }

    @Test
    void testOffsetIndexNotReadForSmallColumnChunks()
            throws IOException
    {
        // The column chunks are smaller than the buffer, so the offset indexes are not read and the pages are decoded to skip them
        ParquetReaderOptions options = ParquetReaderOptions.builder()
                .withMaxReadBlockRowCount(50)
                .build();
        Page expected = createExpectedPage();
        Slice file = writeTrinoFile(expected);
        Page nestedColumns = expected.getColumns(1, 2, 3, 4);
        List<Type> types = TYPES.subList(1, TYPES.size());
        List<String> columnNames = COLUMN_NAMES.subList(1, COLUMN_NAMES.size());
        ParquetMetadata metadata = MetadataReader.readFooter(new TestingParquetDataSource(file, options), Optional.empty());
        assertThat(metadata.getBlocks())
                .flatMap(BlockMetadata::columns)
                .allSatisfy(column -> assertThat(column.getOffsetIndexReference()).isNotNull());

        int totalPages = read(dataSource(file, options), options, types, columnNames, nestedColumns, (_, _) -> true).dataPageReadCount();
        ReadResult result = read(dataSource(file, options), options, types, columnNames, nestedColumns, TestParquetReaderOffsetIndexSeek::isEndOfRowGroup);
        assertThat(result.readPositions()).isGreaterThan(0);
        assertThat(result.dataPageReadCount()).isEqualTo(totalPages);
        // the data is read with a single request, as the file is smaller than the buffer
        assertThat(result.dataRequests()).isEqualTo(1);
    }

    @Test
    void testOffsetIndexNotUsedWhenColumnIndexIsDisabled()
            throws IOException
    {
        ParquetReaderOptions options = ParquetReaderOptions.builder()
                .withMaxReadBlockRowCount(50)
                .withUseColumnIndex(false)
                .build();
        Page expected = createExpectedPage();
        Slice file = writeTrinoFile(expected);
        Page nestedColumns = expected.getColumns(1, 2, 3, 4);
        List<Type> types = TYPES.subList(1, TYPES.size());
        List<String> columnNames = COLUMN_NAMES.subList(1, COLUMN_NAMES.size());
        int totalPages = read(dataSource(file, options), options, types, columnNames, nestedColumns, (_, _) -> true).dataPageReadCount();
        ReadResult result = read(dataSource(file, options), options, types, columnNames, nestedColumns, TestParquetReaderOffsetIndexSeek::isEndOfRowGroup);
        assertThat(result.readPositions()).isGreaterThan(0);
        assertThat(result.dataPageReadCount()).isEqualTo(totalPages);
    }

    @Test
    void testRandomSkipPatterns()
            throws IOException
    {
        Page expected = createExpectedPage();
        readRandomColumnSelections(writeTrinoFile(expected), ParquetReaderOptions.builder().withMaxReadBlockRowCount(50).build(), TYPES, COLUMN_NAMES, expected, 42);
    }

    @Test
    void testFileWrittenByParquetJava(@TempDir Path directory)
            throws IOException
    {
        MessageType schema = Types.buildMessage()
                .required(INT64).named("id")
                .optionalGroup().as(listType())
                .repeatedGroup()
                .optional(INT64).named("element")
                .named("list")
                .named("values")
                .named("test");
        List<Type> types = ImmutableList.of(BIGINT, ARRAY_TYPE);
        List<String> columnNames = ImmutableList.of("id", "values");
        Path file = directory.resolve("values.parquet");
        ArrayBlockBuilder arrays = ARRAY_TYPE.createBlockBuilder(null, ROWS);
        BlockBuilder ids = BIGINT.createBlockBuilder(null, ROWS);
        try (ParquetWriter<Group> writer = ExampleParquetWriter.builder(new LocalOutputFile(file))
                .withType(schema)
                .withWriteMode(OVERWRITE)
                .withRowGroupRowCountLimit(ROW_GROUP_ROWS)
                .withPageRowCountLimit(40)
                .build()) {
            SimpleGroupFactory factory = new SimpleGroupFactory(schema);
            for (long rowIndex = 0; rowIndex < ROWS; rowIndex++) {
                long row = rowIndex;
                Group group = factory.newGroup().append("id", row);
                BIGINT.writeLong(ids, row);
                if (row % 11 == 0) {
                    arrays.appendNull();
                }
                else {
                    Group list = group.addGroup("values");
                    long length = row % 7 == 0 ? 0 : row % 5 + 1;
                    for (long i = 0; i < length; i++) {
                        list.addGroup("list").append("element", row * 10 + i);
                    }
                    arrays.buildEntry(elements -> {
                        for (long i = 0; i < length; i++) {
                            BIGINT.writeLong(elements, row * 10 + i);
                        }
                    });
                }
                writer.write(group);
            }
        }
        Page expected = new Page(ids.build(), arrays.build());
        Slice slice = wrappedBuffer(Files.readAllBytes(file));

        // only the nested column is read, so that the pages skipped by the flat column reader are not counted
        List<Type> nestedTypes = ImmutableList.of(ARRAY_TYPE);
        List<String> nestedColumnNames = ImmutableList.of("values");
        Page nestedColumns = expected.getColumns(1);
        // the column chunks are larger than the buffer, so the offset indexes are read to skip pages
        ParquetReaderOptions options = ParquetReaderOptions.builder()
                .withMaxReadBlockRowCount(50)
                .withMaxBufferSize(DataSize.of(4, KILOBYTE))
                .build();
        int totalPages = read(dataSource(slice, options), options, nestedTypes, nestedColumnNames, nestedColumns, (_, _) -> true).dataPageReadCount();
        assertThat(read(dataSource(slice, options), options, nestedTypes, nestedColumnNames, nestedColumns, TestParquetReaderOffsetIndexSeek::isEndOfRowGroup).dataPageReadCount()).isLessThan(totalPages);
        readRandomColumnSelections(slice, options, types, columnNames, expected, 7);
    }

    @Test
    void testFileWithRowsSplitBetweenPages(@TempDir Path directory)
            throws IOException
    {
        // Every row has five values and the pages have seven, so rows continue on the next page, as in files of writers that split rows.
        // The first row index of a page is the number of rows started before it.
        Path file = directory.resolve("split-rows.parquet");
        Page expected = writeRepeatedColumnFile(file, 5, 7);

        // The column chunk is larger than the buffer, so the offset index is read to skip pages
        ParquetReaderOptions options = ParquetReaderOptions.builder()
                .withMaxReadBlockRowCount(50)
                .withMaxBufferSize(DataSize.of(4, KILOBYTE))
                .build();
        Slice slice = wrappedBuffer(Files.readAllBytes(file));
        List<Type> types = ImmutableList.of(ARRAY_TYPE);
        List<String> columnNames = ImmutableList.of("values");
        int totalPages = read(dataSource(slice, options), options, types, columnNames, expected, (_, _) -> true).dataPageReadCount();
        assertThat(read(dataSource(slice, options), options, types, columnNames, expected, TestParquetReaderOffsetIndexSeek::isEndOfRowGroup).dataPageReadCount()).isLessThan(totalPages);
        readRandomColumnSelections(slice, options, types, columnNames, expected, 5);
    }

    // Writes the values column without a dictionary page, where every row has valuesPerRow values and every page has valuesPerPage values
    private static Page writeRepeatedColumnFile(Path file, int valuesPerRow, int valuesPerPage)
            throws IOException
    {
        MessageType schema = Types.buildMessage()
                .optionalGroup().as(listType())
                .repeatedGroup()
                .optional(INT64).named("element")
                .named("list")
                .named("values")
                .named("test");
        ColumnDescriptor column = schema.getColumnDescription(new String[] {"values", "list", "element"});
        ArrayBlockBuilder arrays = ARRAY_TYPE.createBlockBuilder(null, ROWS);
        for (long row = 0; row < ROWS; row++) {
            long rowIndex = row;
            arrays.buildEntry(elements -> {
                for (int i = 0; i < valuesPerRow; i++) {
                    BIGINT.writeLong(elements, rowIndex * 10 + i);
                }
            });
        }
        Page expected = new Page(arrays.build());

        ParquetFileWriter writer = new ParquetFileWriter(new LocalOutputFile(file), schema, OVERWRITE, 128 * 1024 * 1024, 8 * 1024 * 1024);
        writer.start();
        writer.startBlock(ROWS);
        int valueCount = ROWS * valuesPerRow;
        writer.startColumn(column, valueCount, UNCOMPRESSED);
        for (int start = 0; start < valueCount; start += valuesPerPage) {
            int count = Math.min(valuesPerPage, valueCount - start);
            RunLengthBitPackingHybridValuesWriter repetition = new RunLengthBitPackingHybridValuesWriter(1, count + 1, count + 1, HeapByteBufferAllocator.getInstance());
            RunLengthBitPackingHybridValuesWriter definition = new RunLengthBitPackingHybridValuesWriter(2, count + 1, count + 1, HeapByteBufferAllocator.getInstance());
            PlainValuesWriter values = new PlainValuesWriter(count * Long.BYTES, count * Long.BYTES, HeapByteBufferAllocator.getInstance());
            long rowsStarted = 0;
            for (int value = start; value < start + count; value++) {
                boolean startsRow = value % valuesPerRow == 0;
                rowsStarted += startsRow ? 1 : 0;
                repetition.writeInteger(startsRow ? 0 : 1);
                definition.writeInteger(3);
                values.writeLong((value / valuesPerRow) * 10L + value % valuesPerRow);
            }
            BytesInput bytes = BytesInput.concat(repetition.getBytes(), definition.getBytes(), values.getBytes());
            writer.writeDataPage(count, toIntExact(bytes.size()), bytes, Statistics.createStats(column.getPrimitiveType()), rowsStarted, Encoding.RLE, Encoding.RLE, Encoding.PLAIN);
        }
        writer.endColumn();
        writer.endBlock();
        writer.end(ImmutableMap.of());
        return expected;
    }

    @Test
    void testOffsetIndexNotMatchingColumnChunk()
            throws IOException
    {
        Slice file = writeTrinoFile(createExpectedPage());
        ColumnChunkMetadata chunk = MetadataReader.readFooter(new TestingParquetDataSource(file, ParquetReaderOptions.defaultOptions()), Optional.empty())
                .getBlocks().getFirst().columns().getFirst();
        long start = chunk.getStartingPos();
        long end = start + chunk.getTotalSize();

        assertThat(loadOffsetIndex(chunk, 100, page(start, 10, 0), page(start + 10, 10, 40))).isNotNull();
        assertThat(loadOffsetIndex(chunk, 100, page(start, 10, 0), page(end - 1, 1, 100))).isNotNull();
        // a page which continues the last row of the previous page has the same first row as the next page
        assertThat(loadOffsetIndex(chunk, 100, page(start, 10, 0), page(start + 10, 10, 40), page(start + 20, 10, 40))).isNotNull();

        // the pages have to be within the column chunk
        assertThat(loadOffsetIndex(chunk, 100, page(start - 1, 10, 0), page(start + 10, 10, 40))).isNull();
        assertThat(loadOffsetIndex(chunk, 100, page(start, 10, 0), page(end, 10, 40))).isNull();
        // and in increasing order
        assertThat(loadOffsetIndex(chunk, 100, page(start + 10, 10, 0), page(start + 10, 10, 40))).isNull();
        assertThat(loadOffsetIndex(chunk, 100, page(start + 10, 10, 0), page(start, 10, 40))).isNull();
        // the first page starts at the first row, and the first rows do not decrease or go past the end of the row group
        assertThat(loadOffsetIndex(chunk, 100, page(start, 10, 5), page(start + 10, 10, 40))).isNull();
        assertThat(loadOffsetIndex(chunk, 100, page(start, 10, 0), page(start + 10, 10, 50), page(start + 20, 10, 40))).isNull();
        assertThat(loadOffsetIndex(chunk, 100, page(start, 10, 0), page(start + 10, 10, 101))).isNull();
        // the pages are not empty
        assertThat(loadOffsetIndex(chunk, 100, page(start, 0, 0), page(start + 10, 10, 40))).isNull();
        // the index has pages
        assertThat(loadOffsetIndex(chunk, 100)).isNull();
    }

    @Test
    void testSelectedPositionsAfterSkippedPages()
            throws IOException
    {
        int rowCount = 5_000;
        Random random = new Random(42);
        double[] values = new double[rowCount];
        BlockBuilder valueBuilder = DOUBLE.createBlockBuilder(null, rowCount);
        for (int row = 0; row < rowCount; row++) {
            values[row] = random.nextDouble();
            DOUBLE.writeDouble(valueBuilder, values[row]);
        }
        // Every page holds 200 rows
        Slice file = writeParquetFile(
                ParquetWriterOptions.builder()
                        .setMaxPageValueCount(200)
                        .setBatchSize(10)
                        .setDictionaryDisabledColumns(Set.of("value"))
                        .build(),
                ImmutableList.of(DOUBLE),
                ImmutableList.of("value"),
                ImmutableList.of(new Page(valueBuilder.build())));
        // The column chunk is larger than the buffer, so its offset index is read to skip pages
        ParquetReaderOptions options = ParquetReaderOptions.builder()
                .withMaxReadBlockRowCount(1_000)
                .withMaxBufferSize(DataSize.of(4, KILOBYTE))
                .build();
        CountingParquetDataSource dataSource = dataSource(file, options);
        try (ParquetReader reader = createParquetReader(
                dataSource,
                MetadataReader.readFooter(dataSource, options, Optional.empty(), Optional.empty()),
                options,
                newSimpleAggregatedMemoryContext(),
                ImmutableList.of(DOUBLE),
                ImmutableList.of("value"),
                TupleDomain.all())) {
            // The column is not read for the batches before the second one of 1000 rows, which hold more pages than the reader looks ahead
            int row = 0;
            SourcePage page = reader.nextPage();
            while (row < 2_000) {
                row += page.getPositionCount();
                page = reader.nextPage();
            }
            assertThat(page.getPositionCount()).isEqualTo(1_000);

            // The first rows of the batch are in a single page, which is the only page read
            int[] positions = new int[20];
            for (int position = 0; position < positions.length; position++) {
                positions[position] = position;
            }
            page.selectPositions(positions, 0, positions.length);
            Block block = page.getBlock(0);
            for (int position = 0; position < positions.length; position++) {
                assertThat(DOUBLE.getDouble(block, position)).isEqualTo(values[row + position]);
            }
            assertThat(reader.getDataPageReadCount()).isEqualTo(1);
        }
    }

    @Test
    void testOffsetIndexFromColumnIndexStore()
            throws IOException
    {
        // Small chunks use the row group column index store instead of the large chunk offset loader
        ParquetReaderOptions options = ParquetReaderOptions.builder()
                .withMaxReadBlockRowCount(50)
                .build();
        Page expected = createExpectedPage();
        Slice file = writeTrinoFile(expected);
        // Matches every page of the first row group, but not every row, so the column index store is read for it
        TupleDomain<String> predicate = TupleDomain.withColumnDomains(ImmutableMap.of("id", Domain.create(ValueSet.ofRanges(Range.greaterThanOrEqual(BIGINT, 5L)), false)));
        int totalPages = read(dataSource(file, options), options, TYPES, COLUMN_NAMES, expected, predicate, 0, (_, _) -> true).dataPageReadCount();
        ReadResult result = read(dataSource(file, options), options, TYPES, COLUMN_NAMES, expected, predicate, 0, TestParquetReaderOffsetIndexSeek::isEndOfRowGroup);
        assertThat(result.dataPageReadCount()).isLessThan(totalPages);
    }

    @Test
    void testSelectedPositionsSkipPagesWithinRowRanges()
            throws IOException
    {
        // The ids are sorted, so the column index of the id column selects the row ranges of the predicate.
        // The payloads of the first rows are dictionary encoded, and the dictionary falls back to plain values after them,
        // so the payload column chunk starts with a dictionary page, followed by pages that do not line up with the id pages.
        int rowCount = 4_000;
        Random random = new Random(42);
        BlockBuilder ids = BIGINT.createBlockBuilder(null, rowCount);
        BlockBuilder payloads = VARCHAR.createBlockBuilder(null, rowCount);
        List<String> expectedPayloads = new ArrayList<>();
        for (int row = 0; row < rowCount; row++) {
            StringBuilder payload = new StringBuilder("first");
            if (row >= 100) {
                payload.setLength(0);
                random.ints(60 + random.nextInt(80), 'a', 'z' + 1).forEach(payload::appendCodePoint);
            }
            BIGINT.writeLong(ids, row);
            VARCHAR.writeString(payloads, payload.toString());
            expectedPayloads.add(payload.toString());
        }
        Slice file = writeParquetFile(
                ParquetWriterOptions.builder()
                        .setMaxPageValueCount(100)
                        .setBatchSize(10)
                        .setMaxPageSize(DataSize.of(4, KILOBYTE))
                        .setMaxDictionaryPageSize(DataSize.of(1, KILOBYTE))
                        .build(),
                ImmutableList.of(BIGINT, VARCHAR),
                ImmutableList.of("id", "payload"),
                ImmutableList.of(new Page(ids.build(), payloads.build())));
        // The column chunks are read in parts of the buffer size, so the parts holding only skipped pages are not read
        ParquetReaderOptions options = ParquetReaderOptions.builder()
                .withMaxReadBlockRowCount(400)
                .withMaxBufferSize(DataSize.of(4, KILOBYTE))
                .withMaxMergeDistance(DataSize.of(4, KILOBYTE))
                .build();
        ColumnChunkMetadata payloadChunk = MetadataReader.readFooter(new TestingParquetDataSource(file, options), Optional.empty())
                .getBlocks().getFirst().columns().getLast();
        assertThat(payloadChunk.hasDictionaryPage()).isTrue();

        // The two ranges leave out the pages between them, so the pages to read have gaps between them
        TupleDomain<String> predicate = TupleDomain.withColumnDomains(ImmutableMap.of("id", Domain.create(
                ValueSet.ofRanges(Range.range(BIGINT, 500L, true, 1_499L, true), Range.range(BIGINT, 2_500L, true, 3_499L, true)),
                false)));
        // The filter passes only the first 20 rows of a batch, a single run at its start, so the pages after it are skipped
        int[] firstRows = IntStream.range(0, 20).toArray();
        ReadResult all = readWithSelection(file, options, predicate, expectedPayloads, _ -> {});
        ReadResult selected = readWithSelection(file, options, predicate, expectedPayloads, page -> page.selectPositions(firstRows, 0, firstRows.length));
        assertThat(selected.readPositions()).isPositive().isLessThan(all.readPositions() / 4);
        assertThat(selected.dataPageReadCount()).isLessThan(all.dataPageReadCount() * 3 / 4);
        // Every part is read whole by a request of its own, so leaving parts out saves both bytes and requests
        assertThat(selected.readBytes()).isLessThan(all.readBytes());
        assertThat(selected.dataRequests()).isLessThan(all.dataRequests());
    }

    @Test
    void testDictionaryDecodedOnlyForPagesUsingIt()
            throws IOException
    {
        // The first payloads repeat, so their pages are dictionary encoded. The dictionary falls back to plain values after them.
        int rowCount = 2_000;
        Random random = new Random(42);
        ArrayType arrayType = new ArrayType(VARCHAR);
        List<Type> types = ImmutableList.of(BIGINT, VARCHAR, arrayType);
        List<String> columnNames = ImmutableList.of("id", "payload", "payloads");
        BlockBuilder ids = BIGINT.createBlockBuilder(null, rowCount);
        BlockBuilder flatPayloads = VARCHAR.createBlockBuilder(null, rowCount);
        ArrayBlockBuilder nestedPayloads = arrayType.createBlockBuilder(null, rowCount);
        for (int row = 0; row < rowCount; row++) {
            BIGINT.writeLong(ids, row);
            if (row % 7 == 0) {
                flatPayloads.appendNull();
                nestedPayloads.appendNull();
                continue;
            }
            StringBuilder payload = new StringBuilder("repeated" + row % 10);
            if (row >= 500) {
                random.ints(60, 'a', 'z' + 1).forEach(payload::appendCodePoint);
            }
            VARCHAR.writeString(flatPayloads, payload.toString());
            nestedPayloads.buildEntry(elements -> VARCHAR.writeString(elements, payload.toString()));
        }
        Page expected = new Page(ids.build(), flatPayloads.build(), nestedPayloads.build());
        Slice file = writeParquetFile(
                ParquetWriterOptions.builder()
                        .setMaxPageValueCount(100)
                        .setBatchSize(10)
                        .setMaxDictionaryPageSize(DataSize.of(1, KILOBYTE))
                        .build(),
                types,
                columnNames,
                ImmutableList.of(expected));

        // Leaves out the first two dictionary encoded pages, but not the others
        readFrom(file, types, columnNames, expected, 200);

        // A dictionary which cannot be decompressed fails only the reads which need it
        byte[] corrupted = file.getBytes();
        List<ColumnChunkMetadata> chunks = MetadataReader.readFooter(new TestingParquetDataSource(file, ParquetReaderOptions.defaultOptions()), Optional.empty())
                .getBlocks().getFirst().columns();
        for (ColumnChunkMetadata chunk : chunks.subList(1, chunks.size())) {
            assertThat(chunk.hasDictionaryPage()).isTrue();
            int offset = toIntExact(chunk.getDictionaryPageOffset());
            ByteArrayInputStream input = new ByteArrayInputStream(corrupted, offset, corrupted.length - offset);
            PageHeader header = Util.readPageHeader(input);
            int dataOffset = corrupted.length - input.available();
            Arrays.fill(corrupted, dataOffset, dataOffset + header.getCompressed_page_size(), (byte) 0xFF);
        }
        for (int column = 1; column < types.size(); column++) {
            List<Type> readTypes = ImmutableList.of(BIGINT, types.get(column));
            List<String> readNames = ImmutableList.of("id", columnNames.get(column));
            Page readColumns = expected.getColumns(0, column);
            readFrom(wrappedBuffer(corrupted), readTypes, readNames, readColumns, 1_000);
            assertThatThrownBy(() -> readFrom(wrappedBuffer(corrupted), readTypes, readNames, readColumns, 200))
                    .isInstanceOf(RuntimeException.class);
        }
    }

    @Test
    void testDictionaryBlocksWithoutFirstPage()
            throws IOException
    {
        // Every page has 100 rows with the same value, so the column index leaves out the first two pages
        int rowCount = 2_000;
        BlockBuilder values = VARCHAR.createBlockBuilder(null, rowCount);
        for (int row = 0; row < rowCount; row++) {
            VARCHAR.writeString(values, "value%02d".formatted(row / 100));
        }
        List<Type> types = ImmutableList.of(VARCHAR);
        List<String> columnNames = ImmutableList.of("value");
        Slice file = writeParquetFile(
                ParquetWriterOptions.builder()
                        .setMaxPageValueCount(100)
                        .setBatchSize(10)
                        .build(),
                types,
                columnNames,
                ImmutableList.of(new Page(values.build())));
        ParquetReaderOptions options = ParquetReaderOptions.defaultOptions();
        ParquetDataSource dataSource = new TestingParquetDataSource(file, options);
        ParquetMetadata metadata = MetadataReader.readFooter(dataSource, Optional.empty());
        assertThat(isOnlyDictionaryEncodingPages(getOnlyElement(getOnlyElement(metadata.getBlocks()).columns()))).isTrue();

        TupleDomain<String> predicate = TupleDomain.withColumnDomains(ImmutableMap.of("value", Domain.create(ValueSet.ofRanges(Range.greaterThanOrEqual(VARCHAR, utf8Slice("value02"))), false)));
        try (ParquetReader reader = createParquetReader(dataSource, metadata, options, newSimpleAggregatedMemoryContext(), types, columnNames, predicate)) {
            int row = 200;
            for (SourcePage page = reader.nextPage(); page != null; page = reader.nextPage()) {
                Block block = page.getBlock(0);
                // A single value is never a dictionary block
                if (block.getPositionCount() > 1) {
                    assertThat(block).isInstanceOf(DictionaryBlock.class);
                }
                for (int position = 0; position < block.getPositionCount(); position++) {
                    assertThat(VARCHAR.getSlice(block, position).toStringUtf8()).isEqualTo("value%02d".formatted((row + position) / 100));
                }
                row += block.getPositionCount();
            }
            assertThat(row).isEqualTo(rowCount);
        }
    }

    private static void readFrom(Slice file, List<Type> types, List<String> columnNames, Page expected, int firstRow)
            throws IOException
    {
        ParquetReaderOptions options = ParquetReaderOptions.defaultOptions();
        TupleDomain<String> predicate = TupleDomain.withColumnDomains(ImmutableMap.of("id", Domain.create(ValueSet.ofRanges(Range.greaterThanOrEqual(BIGINT, (long) firstRow)), false)));
        read(dataSource(file, options), options, types, columnNames, expected, predicate, firstRow, (_, _) -> true);
    }

    // Reads the ids of every batch as a filter would, and the payloads of the batches of at least 100 rows, the only ones the filter passes,
    // so the payloads of the other batches are skipped. The selection is applied to these batches.
    private static ReadResult readWithSelection(Slice file, ParquetReaderOptions options, TupleDomain<String> predicate, List<String> expectedPayloads, Consumer<SourcePage> select)
            throws IOException
    {
        CountingParquetDataSource dataSource = dataSource(file, options);
        ParquetMetadata metadata = MetadataReader.readFooter(dataSource, options, Optional.empty(), Optional.empty());
        int footerRequests = dataSource.requests();
        long readPositions = 0;
        try (ParquetReader reader = createParquetReader(dataSource, metadata, options, newSimpleAggregatedMemoryContext(), ImmutableList.of(BIGINT, VARCHAR), ImmutableList.of("id", "payload"), predicate)) {
            for (SourcePage page = reader.nextPage(); page != null; page = reader.nextPage()) {
                page.getBlock(0);
                if (page.getPositionCount() < 100) {
                    continue;
                }
                select.accept(page);
                Block ids = page.getBlock(0);
                Block payloads = page.getBlock(1);
                for (int position = 0; position < page.getPositionCount(); position++) {
                    assertThat(VARCHAR.getSlice(payloads, position).toStringUtf8()).isEqualTo(expectedPayloads.get(toIntExact(BIGINT.getLong(ids, position))));
                }
                readPositions += page.getPositionCount();
            }
            return new ReadResult(readPositions, reader.getDataPageReadCount(), dataSource.getReadBytes(), dataSource.requests() - footerRequests);
        }
    }

    @Test
    void testLastPageOfFilteredOffsetIndexWithV2Pages(@TempDir Path directory)
            throws IOException
    {
        // Every page has 100 rows, and the ids are sorted, so the column index of the id column selects the rows [100, 700) of the pages holding the ids
        // of the predicate. The filtered offset index ends with the page of rows [600, 700), and leaves out the pages of the row group after it.
        MessageType schema = Types.buildMessage()
                .required(INT64).named("id")
                .required(INT64).named("value")
                .named("test");
        Path file = directory.resolve("v2-pages.parquet");
        try (ParquetWriter<Group> writer = ExampleParquetWriter.builder(new LocalOutputFile(file))
                .withType(schema)
                .withWriteMode(OVERWRITE)
                .withWriterVersion(PARQUET_2_0)
                .withDictionaryEncoding(false)
                .withPageRowCountLimit(100)
                .build()) {
            SimpleGroupFactory factory = new SimpleGroupFactory(schema);
            for (long row = 0; row < 2_000; row++) {
                writer.write(factory.newGroup().append("id", row).append("value", row * 3));
            }
        }
        ParquetReaderOptions options = ParquetReaderOptions.builder()
                .withMaxReadBlockRowCount(50)
                .build();
        ParquetDataSource dataSource = new TestingParquetDataSource(wrappedBuffer(Files.readAllBytes(file)), options);
        ParquetMetadata metadata = MetadataReader.readFooter(dataSource, options, Optional.empty(), Optional.empty());
        ColumnChunkMetadata valueChunk = getOnlyElement(metadata.getBlocks()).columns().getLast();
        // Data pages V2 give their row counts, which are checked against the offset index
        assertThat(valueChunk.getEncodingStats().usesV2Pages()).isTrue();

        TupleDomain<String> predicate = TupleDomain.withColumnDomains(ImmutableMap.of("id", Domain.create(ValueSet.ofRanges(Range.range(BIGINT, 150L, true, 649L, true)), false)));
        try (ParquetReader reader = createParquetReader(dataSource, metadata, options, newSimpleAggregatedMemoryContext(), ImmutableList.of(BIGINT, BIGINT), ImmutableList.of("id", "value"), predicate)) {
            List<Long> ids = new ArrayList<>();
            for (SourcePage page = reader.nextPage(); page != null; page = reader.nextPage()) {
                Block idBlock = page.getBlock(0);
                long firstId = BIGINT.getLong(idBlock, 0);
                // The values are read only in the last batch, so the pages before it are skipped by the offset index, which then checks the last page
                if (firstId >= 650) {
                    Block valueBlock = page.getBlock(1);
                    for (int position = 0; position < page.getPositionCount(); position++) {
                        assertThat(BIGINT.getLong(valueBlock, position)).isEqualTo(BIGINT.getLong(idBlock, position) * 3);
                    }
                }
                for (int position = 0; position < page.getPositionCount(); position++) {
                    ids.add(BIGINT.getLong(idBlock, position));
                }
            }
            assertThat(ids).isEqualTo(LongStream.range(100, 700).boxed().toList());
        }
    }

    @Test
    void testFlatPageWithFewerValuesThanOffsetIndex()
            throws IOException
    {
        // Every page of the id column has 100 values, and the rewritten offset index gives the sixth page 200 rows
        assertThatThrownBy(() -> readIdColumnAfterSkippingRows(rewriteOffsetIndex(writeTrinoFile(createExpectedPage()), offsetIndex -> offsetIndex.getPage_locations().get(6).setFirst_row_index(700)), 600))
                .hasStackTraceContaining("values to skip in a page of 100 values");
    }

    @Test
    void testFlatPageWithOtherValueCountThanOffsetIndex()
            throws IOException
    {
        // The fourth page has 100 values, and the rewritten offset index gives it 150 rows, while the values to skip in it still fit
        assertThatThrownBy(() -> readIdColumnAfterSkippingRows(rewriteOffsetIndex(writeTrinoFile(createExpectedPage()), offsetIndex -> offsetIndex.getPage_locations().get(4).setFirst_row_index(450)), 300))
                .hasStackTraceContaining("has 150 rows in data page 3, but the page has 100 values");
    }

    @Test
    void testOffsetIndexLeavingOutPage(@TempDir Path directory)
            throws IOException
    {
        // Every page has two rows, and the column has no dictionary page, so the first page is read when the reader is created
        Path file = directory.resolve("left-out-page.parquet");
        writeRepeatedColumnFile(file, 2, 4);
        // The index no longer has the second page, so it gives the first page four rows and the page that follows it the rows of the third page
        byte[] rewritten = rewriteOffsetIndex(wrappedBuffer(Files.readAllBytes(file)), offsetIndex -> offsetIndex.getPage_locations().remove(1));

        ParquetReaderOptions options = ParquetReaderOptions.builder()
                .withMaxReadBlockRowCount(5)
                .withMaxBufferSize(DataSize.of(4, KILOBYTE))
                .build();
        ParquetDataSource dataSource = new TestingParquetDataSource(wrappedBuffer(rewritten), options);
        try (ParquetReader reader = createParquetReader(
                dataSource,
                MetadataReader.readFooter(dataSource, options, Optional.empty(), Optional.empty()),
                options,
                newSimpleAggregatedMemoryContext(),
                ImmutableList.of(ARRAY_TYPE),
                ImmutableList.of("values"),
                TupleDomain.all())) {
            reader.nextPage();
            SourcePage page = reader.nextPage();
            // The first page is skipped by its row count, and the page that is read next is not the one the index has after it
            assertThatThrownBy(() -> page.getBlock(0))
                    .hasStackTraceContaining("has data page 1 at offset");
        }
    }

    // Reads the id column in the first batch after the given row, which skips the rows before it
    private static void readIdColumnAfterSkippingRows(byte[] file, int row)
            throws IOException
    {
        ParquetReaderOptions options = ParquetReaderOptions.builder()
                .withMaxReadBlockRowCount(61)
                .withMaxBufferSize(DataSize.of(4, KILOBYTE))
                .build();
        ParquetDataSource dataSource = new TestingParquetDataSource(wrappedBuffer(file), options);
        try (ParquetReader reader = createParquetReader(
                dataSource,
                MetadataReader.readFooter(dataSource, options, Optional.empty(), Optional.empty()),
                options,
                newSimpleAggregatedMemoryContext(),
                ImmutableList.of(BIGINT),
                ImmutableList.of("id"),
                TupleDomain.all())) {
            int skipped = 0;
            while (skipped <= row) {
                skipped += reader.nextPage().getPositionCount();
            }
            reader.nextPage().getBlock(0);
        }
    }

    // Rewrites the offset index of the first column in place, an index which is shorter leaves bytes behind that are not read
    private static byte[] rewriteOffsetIndex(Slice file, Consumer<org.apache.parquet.format.OffsetIndex> rewrite)
            throws IOException
    {
        byte[] bytes = file.getBytes();
        IndexReference reference = MetadataReader.readFooter(new TestingParquetDataSource(file, ParquetReaderOptions.defaultOptions()), Optional.empty())
                .getBlocks().getFirst().columns().getFirst().getOffsetIndexReference();
        org.apache.parquet.format.OffsetIndex offsetIndex = Util.readOffsetIndex(new ByteArrayInputStream(bytes, toIntExact(reference.getOffset()), reference.getLength()));
        rewrite.accept(offsetIndex);
        ByteArrayOutputStream rewritten = new ByteArrayOutputStream();
        Util.writeOffsetIndex(offsetIndex, rewritten);
        assertThat(rewritten.size()).isLessThanOrEqualTo(reference.getLength());
        System.arraycopy(rewritten.toByteArray(), 0, bytes, toIntExact(reference.getOffset()), rewritten.size());
        return bytes;
    }

    private static PageLocation page(long offset, int compressedPageSize, long firstRowIndex)
    {
        return new PageLocation(offset, compressedPageSize, firstRowIndex);
    }

    private static OffsetIndex loadOffsetIndex(ColumnChunkMetadata chunk, long rowGroupRowCount, PageLocation... pages)
    {
        return ParquetReader.usableOffsetIndex(fromParquetOffsetIndex(new org.apache.parquet.format.OffsetIndex(ImmutableList.copyOf(pages))), chunk, rowGroupRowCount);
    }

    // The columns are read only at the end of every row group, so the readers have to skip over most of its pages.
    // A row group whose columns are not read at all is skipped without reading any of its pages.
    private static boolean isEndOfRowGroup(int row, int column)
    {
        return row % ROW_GROUP_ROWS >= ROW_GROUP_ROWS - 500 || row >= ROWS - 500;
    }

    private static void readRandomColumnSelections(Slice file, ParquetReaderOptions options, List<Type> types, List<String> columnNames, Page expected, long seed)
            throws IOException
    {
        Random random = new Random(seed);
        for (int iteration = 0; iteration < 20; iteration++) {
            double probability = random.nextDouble();
            long selectionSeed = random.nextLong();
            read(dataSource(file, options), options, types, columnNames, expected, (row, column) -> new Random(selectionSeed + row * 31L + column).nextDouble() < probability);
        }
    }

    private static ReadResult read(CountingParquetDataSource dataSource, ParquetReaderOptions options, List<Type> types, List<String> columnNames, Page expected, BiPredicate<Integer, Integer> readColumn)
            throws IOException
    {
        return read(dataSource, options, types, columnNames, expected, TupleDomain.all(), 0, readColumn);
    }

    private static ReadResult read(CountingParquetDataSource dataSource, ParquetReaderOptions options, List<Type> types, List<String> columnNames, Page expected, TupleDomain<String> predicate, int firstRow, BiPredicate<Integer, Integer> readColumn)
            throws IOException
    {
        ParquetMetadata metadata = MetadataReader.readFooter(dataSource, options, Optional.empty(), Optional.empty());
        int footerRequests = dataSource.requests();
        long readPositions = 0;
        int dataPageReadCount;
        try (ParquetReader reader = createParquetReader(
                dataSource,
                metadata,
                options,
                newSimpleAggregatedMemoryContext(),
                types,
                columnNames,
                predicate)) {
            // the id column is read in every batch to verify the position of the rows
            boolean hasIds = columnNames.getFirst().equals("id");
            int row = firstRow;
            for (SourcePage page = reader.nextPage(); page != null; page = reader.nextPage()) {
                if (hasIds) {
                    Block ids = page.getBlock(0);
                    for (int position = 0; position < page.getPositionCount(); position++) {
                        assertThat(BIGINT.getLong(ids, position)).isEqualTo(row + position);
                    }
                }
                for (int column = hasIds ? 1 : 0; column < types.size(); column++) {
                    if (readColumn.test(row, column)) {
                        Block actual = page.getBlock(column);
                        for (int position = 0; position < page.getPositionCount(); position++) {
                            assertThat(types.get(column).getObjectValue(actual, position))
                                    .isEqualTo(types.get(column).getObjectValue(expected.getBlock(column), row + position));
                        }
                        readPositions += page.getPositionCount();
                    }
                }
                row += page.getPositionCount();
            }
            assertThat(row).isEqualTo(expected.getPositionCount());
            dataPageReadCount = reader.getDataPageReadCount();
        }
        return new ReadResult(readPositions, dataPageReadCount, dataSource.getReadBytes(), dataSource.requests() - footerRequests);
    }

    private static Page createExpectedPage()
    {
        BlockBuilder ids = BIGINT.createBlockBuilder(null, ROWS);
        ArrayBlockBuilder arrays = ARRAY_TYPE.createBlockBuilder(null, ROWS);
        ArrayBlockBuilder nestedArrays = NESTED_ARRAY_TYPE.createBlockBuilder(null, ROWS);
        MapBlockBuilder maps = MAP_TYPE.createBlockBuilder(null, ROWS);
        RowBlockBuilder rows = (RowBlockBuilder) ROW_TYPE.createBlockBuilder(null, ROWS);
        for (long rowIndex = 0; rowIndex < ROWS; rowIndex++) {
            long row = rowIndex;
            BIGINT.writeLong(ids, row);

            // null, empty and non-empty arrays of various lengths
            if (row % 11 == 0) {
                arrays.appendNull();
            }
            else {
                long length = row % 7 == 0 ? 0 : row % 5 + 1;
                arrays.buildEntry(elements -> {
                    for (long i = 0; i < length; i++) {
                        BIGINT.writeLong(elements, row * 10 + i);
                    }
                });
            }

            if (row % 13 == 0) {
                nestedArrays.appendNull();
            }
            else {
                nestedArrays.buildEntry(elements -> {
                    for (long inner = 0; inner < row % 4; inner++) {
                        if (inner == 1 && row % 3 == 0) {
                            elements.appendNull();
                            continue;
                        }
                        long length = (row + inner) % 3;
                        ARRAY_TYPE.writeObject(elements, createBigintArray(row * 100 + inner * 10, length));
                    }
                });
            }

            if (row % 9 == 0) {
                maps.appendNull();
            }
            else {
                maps.buildEntry((keys, values) -> {
                    for (long i = 0; i < row % 4; i++) {
                        BIGINT.writeLong(keys, i);
                        BIGINT.writeLong(values, row + i);
                    }
                });
            }

            if (row % 6 == 0) {
                rows.appendNull();
            }
            else {
                rows.buildEntry(fields -> {
                    BIGINT.writeLong(fields.get(0), row);
                    if (row % 5 == 0) {
                        fields.get(1).appendNull();
                    }
                    else {
                        BIGINT.writeLong(fields.get(1), row * 2);
                    }
                });
            }
        }
        return new Page(ids.build(), arrays.build(), nestedArrays.build(), maps.build(), rows.build());
    }

    private static Block createBigintArray(long start, long length)
    {
        BlockBuilder builder = BIGINT.createBlockBuilder(null, toIntExact(length));
        for (long i = 0; i < length; i++) {
            BIGINT.writeLong(builder, start + i);
        }
        return builder.build();
    }

    private static CountingParquetDataSource dataSource(Slice file, ParquetReaderOptions options)
            throws IOException
    {
        return new CountingParquetDataSource(file, options);
    }

    private static Slice writeTrinoFile(Page page)
            throws IOException
    {
        return writeParquetFile(
                ParquetWriterOptions.builder()
                        .setMaxPageValueCount(100)
                        .setBatchSize(10)
                        .setMaxRowGroupRowCount(ROW_GROUP_ROWS)
                        .build(),
                TYPES,
                COLUMN_NAMES,
                ImmutableList.of(page));
    }

    private record ReadResult(long readPositions, int dataPageReadCount, long readBytes, int dataRequests) {}

    private static class CountingParquetDataSource
            extends TestingParquetDataSource
    {
        private final AtomicInteger requests = new AtomicInteger();

        private CountingParquetDataSource(Slice input, ParquetReaderOptions options)
                throws IOException
        {
            super(input, options);
        }

        @Override
        protected void readInternal(long position, byte[] buffer, int bufferOffset, int bufferLength)
                throws IOException
        {
            requests.incrementAndGet();
            super.readInternal(position, buffer, bufferOffset, bufferLength);
        }

        private int requests()
        {
            return requests.get();
        }
    }
}
