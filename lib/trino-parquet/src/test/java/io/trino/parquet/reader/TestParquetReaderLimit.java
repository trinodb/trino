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
import io.trino.parquet.Column;
import io.trino.parquet.ParquetDataSource;
import io.trino.parquet.ParquetReaderOptions;
import io.trino.parquet.metadata.ColumnChunkMetadata;
import io.trino.parquet.metadata.FileMetadata;
import io.trino.parquet.metadata.ParquetMetadata;
import io.trino.parquet.predicate.TupleDomainParquetPredicate;
import io.trino.parquet.writer.ParquetWriterOptions;
import io.trino.spi.Page;
import io.trino.spi.block.ArrayBlockBuilder;
import io.trino.spi.block.Block;
import io.trino.spi.block.BlockBuilder;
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
import org.apache.parquet.format.OffsetIndex;
import org.apache.parquet.format.PageLocation;
import org.apache.parquet.hadoop.ParquetFileWriter;
import org.apache.parquet.io.LocalOutputFile;
import org.apache.parquet.io.MessageColumnIO;
import org.apache.parquet.schema.MessageType;
import org.apache.parquet.schema.Types;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalLong;

import static com.google.common.base.Throwables.throwIfUnchecked;
import static io.airlift.slice.Slices.wrappedBuffer;
import static io.airlift.units.DataSize.Unit.KILOBYTE;
import static io.trino.memory.context.AggregatedMemoryContext.newSimpleAggregatedMemoryContext;
import static io.trino.parquet.ParquetMetadataConverter.fromParquetOffsetIndex;
import static io.trino.parquet.ParquetTestUtils.writeParquetFile;
import static io.trino.parquet.ParquetTypeUtils.constructField;
import static io.trino.parquet.ParquetTypeUtils.getColumnIO;
import static io.trino.parquet.ParquetTypeUtils.getDescriptors;
import static io.trino.parquet.ParquetTypeUtils.lookupColumnByName;
import static io.trino.parquet.predicate.PredicateUtils.buildPredicate;
import static io.trino.parquet.predicate.PredicateUtils.getFilteredRowGroups;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.RowType.field;
import static io.trino.spi.type.RowType.rowType;
import static io.trino.spi.type.VarcharType.VARCHAR;
import static java.lang.Math.min;
import static java.lang.Math.toIntExact;
import static java.util.Locale.ENGLISH;
import static org.apache.parquet.hadoop.ParquetFileWriter.Mode.OVERWRITE;
import static org.apache.parquet.hadoop.metadata.CompressionCodecName.UNCOMPRESSED;
import static org.apache.parquet.schema.LogicalTypeAnnotation.listType;
import static org.apache.parquet.schema.PrimitiveType.PrimitiveTypeName.INT64;
import static org.assertj.core.api.Assertions.assertThat;
import static org.joda.time.DateTimeZone.UTC;

class TestParquetReaderLimit
{
    private static final int TOTAL_ROWS = 4_000;
    private static final int ROW_GROUP_ROWS = 1_200;
    private static final ArrayType ARRAY_TYPE = new ArrayType(BIGINT);
    private static final MapType MAP_TYPE = new MapType(BIGINT, BIGINT, new TypeOperators());
    private static final Type ROW_TYPE = rowType(field("a", BIGINT), field("b", BIGINT));
    private static final List<Type> TYPES = ImmutableList.of(BIGINT, VARCHAR, ARRAY_TYPE, MAP_TYPE, ROW_TYPE);
    private static final List<String> COLUMN_NAMES = ImmutableList.of("id", "payload", "values", "map", "row");

    @Test
    void testLimitPrunesPagesAndRowGroups()
            throws IOException
    {
        Page expected = createExpectedPage(TOTAL_ROWS);
        Slice file = writeMultiRowGroupFile(expected);
        ParquetReaderOptions options = ParquetReaderOptions.builder()
                .withMaxBufferSize(DataSize.of(4, KILOBYTE))
                .withMaxMergeDistance(DataSize.of(1, KILOBYTE))
                .build();

        ParquetMetadata metadata = MetadataReader.readFooter(new TestingParquetDataSource(file, options), Optional.empty());
        assertThat(metadata.getBlocks().size()).isGreaterThanOrEqualTo(3);
        long firstGroupRows = metadata.getBlocks().get(0).rowCount();
        long secondGroupRows = metadata.getBlocks().get(1).rowCount();

        ReadResult full = readWithLimit(file, options, TYPES, COLUMN_NAMES, expected, TupleDomain.all(), OptionalLong.empty(), false);
        assertThat(full.rowCount()).isEqualTo(TOTAL_ROWS);

        // Limit 0 reads nothing
        ReadResult zero = readWithLimit(file, options, TYPES, COLUMN_NAMES, expected, TupleDomain.all(), OptionalLong.of(0), false);
        assertThat(zero.rowCount()).isZero();
        assertThat(zero.dataPageReadCount()).isZero();

        // Limit 1 reads only the first page(s) of row group 0, skipping trailing pages inside row group 0
        ReadResult one = readWithLimit(file, options, TYPES, COLUMN_NAMES, expected, TupleDomain.all(), OptionalLong.of(1), false);
        assertThat(one.rowCount()).isEqualTo(1);
        ReadResult wholeFirstGroup = readWithLimit(file, options, TYPES, COLUMN_NAMES, expected, TupleDomain.all(), OptionalLong.of(firstGroupRows), false);
        assertThat(wholeFirstGroup.rowCount()).isEqualTo(firstGroupRows);
        assertThat(one.dataPageReadCount()).isLessThan(wholeFirstGroup.dataPageReadCount());
        assertThat(one.readBytes()).isLessThan(wholeFirstGroup.readBytes());
        assertThat(wholeFirstGroup.readBytes()).isLessThan(full.readBytes());

        // Mid-first-group limit
        ReadResult midFirst = readWithLimit(file, options, TYPES, COLUMN_NAMES, expected, TupleDomain.all(), OptionalLong.of(150), false);
        assertThat(midFirst.rowCount()).isEqualTo(150);
        assertThat(midFirst.dataPageReadCount()).isLessThan(wholeFirstGroup.dataPageReadCount());

        // Crossing into the second row group prunes trailing pages of row group 1 and skips row group 2+
        long acrossTwoGroupsLimit = firstGroupRows + 50;
        ReadResult acrossTwoGroups = readWithLimit(file, options, TYPES, COLUMN_NAMES, expected, TupleDomain.all(), OptionalLong.of(acrossTwoGroupsLimit), false);
        assertThat(acrossTwoGroups.rowCount()).isEqualTo(acrossTwoGroupsLimit);
        ReadResult wholeTwoGroups = readWithLimit(file, options, TYPES, COLUMN_NAMES, expected, TupleDomain.all(), OptionalLong.of(firstGroupRows + secondGroupRows), false);
        assertThat(acrossTwoGroups.dataPageReadCount()).isLessThan(wholeTwoGroups.dataPageReadCount());
        assertThat(acrossTwoGroups.readBytes()).isLessThan(wholeTwoGroups.readBytes());

        // Limit larger than total rows returns everything
        ReadResult oversized = readWithLimit(file, options, TYPES, COLUMN_NAMES, expected, TupleDomain.all(), OptionalLong.of(TOTAL_ROWS + 500), false);
        assertThat(oversized.rowCount()).isEqualTo(TOTAL_ROWS);
    }

    @Test
    void testLimitWithColumnIndexDisabled()
            throws IOException
    {
        Page expected = createExpectedPage(TOTAL_ROWS);
        Slice file = writeMultiRowGroupFile(expected);
        ParquetReaderOptions options = ParquetReaderOptions.builder()
                .withUseColumnIndex(false)
                .withMaxBufferSize(DataSize.of(4, KILOBYTE))
                .build();

        ReadResult full = readWithLimit(file, options, TYPES, COLUMN_NAMES, expected, TupleDomain.all(), OptionalLong.empty(), false);
        ReadResult limited = readWithLimit(file, options, TYPES, COLUMN_NAMES, expected, TupleDomain.all(), OptionalLong.of(25), false);
        assertThat(limited.rowCount()).isEqualTo(25);
        // Even without OffsetIndex, later row groups are pruned
        assertThat(limited.readBytes()).isLessThan(full.readBytes());
    }

    @Test
    void testLimitWithRowNumberColumnAndPredicate()
            throws IOException
    {
        Page expected = createExpectedPage(TOTAL_ROWS);
        Slice file = writeMultiRowGroupFile(expected);
        ParquetReaderOptions options = ParquetReaderOptions.builder()
                .withMaxBufferSize(DataSize.of(4, KILOBYTE))
                .build();

        // Append row number column with plain limit
        ReadResult withRowNumber = readWithLimit(file, options, TYPES, COLUMN_NAMES, expected, TupleDomain.all(), OptionalLong.of(123), true);
        assertThat(withRowNumber.rowCount()).isEqualTo(123);

        // Combine column-index predicate with limit
        TupleDomain<String> predicate = TupleDomain.withColumnDomains(ImmutableMap.of(
                "id", Domain.create(ValueSet.ofRanges(Range.greaterThanOrEqual(BIGINT, 500L)), false)));
        ParquetMetadata metadata = MetadataReader.readFooter(new TestingParquetDataSource(file, options), Optional.empty());
        try (ParquetReader reader = createReader(
                new TestingParquetDataSource(file, options),
                metadata,
                options,
                ImmutableList.of(BIGINT),
                ImmutableList.of("id"),
                predicate,
                OptionalLong.of(40),
                true)) {
            long rows = 0;
            while (true) {
                SourcePage page = reader.nextPage();
                if (page == null) {
                    break;
                }
                Block idBlock = page.getBlock(0);
                Block rowNumberBlock = page.getBlock(1);
                for (int i = 0; i < page.getPositionCount(); i++) {
                    long id = BIGINT.getLong(idBlock, i);
                    long rowNumber = BIGINT.getLong(rowNumberBlock, i);
                    assertThat(id).isEqualTo(rowNumber);
                }
                rows += page.getPositionCount();
            }
            assertThat(rows).isEqualTo(40);
        }
    }

    @Test
    void testLimitOnRepeatedColumnWithRowsSplitAcrossPages(@TempDir Path directory)
            throws IOException
    {
        // Every row has 5 values and every page has 7 values, so rows split across pages
        int rowCount = 200;
        Path filePath = directory.resolve("split-rows.parquet");
        Page expected = writeRepeatedColumnFile(filePath, rowCount, 5, 7);
        Slice file = wrappedBuffer(Files.readAllBytes(filePath));
        ParquetReaderOptions options = ParquetReaderOptions.builder()
                .withMaxBufferSize(DataSize.of(1, KILOBYTE))
                .withMaxMergeDistance(DataSize.ofBytes(0))
                .build();

        List<Type> types = ImmutableList.of(ARRAY_TYPE);
        List<String> columnNames = ImmutableList.of("values");
        ReadResult full = readWithLimit(file, options, types, columnNames, expected, TupleDomain.all(), OptionalLong.empty(), false);
        assertThat(full.rowCount()).isEqualTo(rowCount);

        for (long limit : new long[] {0, 1, 2, 3, 4, 7, 10, 25, 50}) {
            ReadResult limited = readWithLimit(file, options, types, columnNames, expected, TupleDomain.all(), OptionalLong.of(limit), false);
            assertThat(limited.rowCount()).isEqualTo(limit);
            assertThat(limited.dataPageReadCount()).isLessThan(full.dataPageReadCount());
        }
    }

    @Test
    void testUsableOffsetIndexRejectsPageExceedingChunkEnd()
            throws IOException
    {
        Slice file = writeMultiRowGroupFile(createExpectedPage(200));
        ColumnChunkMetadata chunk = MetadataReader.readFooter(new TestingParquetDataSource(file, ParquetReaderOptions.defaultOptions()), Optional.empty())
                .getBlocks().getFirst().columns().getFirst();
        long start = chunk.getStartingPos();
        long end = start + chunk.getTotalSize();

        assertThat(ParquetReader.usableOffsetIndex(
                fromParquetOffsetIndex(new OffsetIndex(ImmutableList.of(
                        new PageLocation(start, 10, 0),
                        new PageLocation(end - 5, 10, 40)))),
                chunk,
                200))
                .isNull();
    }

    private record ReadResult(long rowCount, long readBytes, int dataPageReadCount) {}

    private static ReadResult readWithLimit(
            Slice file,
            ParquetReaderOptions options,
            List<Type> types,
            List<String> columnNames,
            Page expected,
            TupleDomain<String> predicate,
            OptionalLong limit,
            boolean appendRowNumber)
            throws IOException
    {
        TestingParquetDataSource dataSource = new TestingParquetDataSource(file, options);
        ParquetMetadata metadata = MetadataReader.readFooter(dataSource, Optional.empty());
        long footerReadBytes = dataSource.getReadBytes();

        int row = 0;
        int dataPageReadCount;
        try (ParquetReader reader = createReader(dataSource, metadata, options, types, columnNames, predicate, limit, appendRowNumber)) {
            while (true) {
                SourcePage page = reader.nextPage();
                if (page == null) {
                    break;
                }
                for (int channel = 0; channel < types.size(); channel++) {
                    Block actualBlock = page.getBlock(channel);
                    Block expectedBlock = expected.getBlock(channel);
                    Type type = types.get(channel);
                    for (int position = 0; position < page.getPositionCount(); position++) {
                        assertThat(type.getObjectValue(actualBlock, position))
                                .isEqualTo(type.getObjectValue(expectedBlock, row + position));
                    }
                }
                if (appendRowNumber) {
                    Block rowNumberBlock = page.getBlock(types.size());
                    for (int position = 0; position < page.getPositionCount(); position++) {
                        assertThat(BIGINT.getLong(rowNumberBlock, position)).isEqualTo(row + position);
                    }
                }
                row += page.getPositionCount();
            }
            dataPageReadCount = reader.getDataPageReadCount();
        }
        return new ReadResult(row, dataSource.getReadBytes() - footerReadBytes, dataPageReadCount);
    }

    private static ParquetReader createReader(
            ParquetDataSource dataSource,
            ParquetMetadata parquetMetadata,
            ParquetReaderOptions options,
            List<Type> types,
            List<String> columnNames,
            TupleDomain<String> predicate,
            OptionalLong limit,
            boolean appendRowNumber)
            throws IOException
    {
        FileMetadata fileMetaData = parquetMetadata.getFileMetaData();
        MessageType fileSchema = fileMetaData.getSchema();
        MessageColumnIO messageColumnIO = getColumnIO(fileSchema, fileSchema);
        ImmutableList.Builder<Column> columnFields = ImmutableList.builder();
        for (int i = 0; i < types.size(); i++) {
            columnFields.add(new Column(
                    messageColumnIO.getName(),
                    constructField(types.get(i), lookupColumnByName(messageColumnIO, columnNames.get(i))).orElseThrow()));
        }
        Map<List<String>, ColumnDescriptor> descriptorsByPath = getDescriptors(fileSchema, fileSchema);
        TupleDomain<ColumnDescriptor> parquetTupleDomain = predicate.transformKeys(
                columnName -> descriptorsByPath.get(ImmutableList.of(columnName.toLowerCase(ENGLISH))));
        TupleDomainParquetPredicate parquetPredicate = buildPredicate(fileSchema, parquetTupleDomain, descriptorsByPath, UTC);
        List<RowGroupInfo> rowGroups = getFilteredRowGroups(
                0,
                dataSource.getEstimatedSize(),
                dataSource,
                parquetMetadata,
                ImmutableList.of(parquetTupleDomain),
                ImmutableList.of(parquetPredicate),
                descriptorsByPath,
                UTC,
                1000,
                options);
        return new ParquetReader(
                Optional.ofNullable(fileMetaData.getCreatedBy()),
                columnFields.build(),
                appendRowNumber,
                rowGroups,
                dataSource,
                UTC,
                newSimpleAggregatedMemoryContext(),
                options,
                exception -> {
                    throwIfUnchecked(exception);
                    return new RuntimeException(exception);
                },
                ImmutableList.of(parquetPredicate),
                Optional.empty(),
                Optional.empty(),
                limit);
    }

    private static Slice writeMultiRowGroupFile(Page expected)
            throws IOException
    {
        ParquetWriterOptions writerOptions = ParquetWriterOptions.builder()
                .setMaxBlockSize(DataSize.of(16, KILOBYTE))
                .setMaxPageSize(DataSize.of(2, KILOBYTE))
                .setBatchSize(50)
                .build();
        ImmutableList.Builder<Page> pages = ImmutableList.builder();
        for (int offset = 0; offset < expected.getPositionCount(); offset += ROW_GROUP_ROWS) {
            pages.add(expected.getRegion(offset, min(ROW_GROUP_ROWS, expected.getPositionCount() - offset)));
        }
        return writeParquetFile(writerOptions, TYPES, COLUMN_NAMES, pages.build());
    }

    private static Page createExpectedPage(int rowCount)
    {
        BlockBuilder ids = BIGINT.createFixedSizeBlockBuilder(rowCount);
        BlockBuilder payloads = VARCHAR.createBlockBuilder(null, rowCount);
        ArrayBlockBuilder arrays = ARRAY_TYPE.createBlockBuilder(null, rowCount);
        MapBlockBuilder maps = MAP_TYPE.createBlockBuilder(null, rowCount);
        RowBlockBuilder rows = (RowBlockBuilder) ROW_TYPE.createBlockBuilder(null, rowCount);

        for (int row = 0; row < rowCount; row++) {
            long rowValue = row;
            BIGINT.writeLong(ids, rowValue);
            VARCHAR.writeString(payloads, "payload-" + rowValue + "-" + "x".repeat(48));

            if (row % 7 == 0) {
                arrays.appendNull();
            }
            else {
                int length = row % 5;
                arrays.buildEntry(elements -> {
                    for (int i = 0; i < length; i++) {
                        BIGINT.writeLong(elements, rowValue * 10 + i);
                    }
                });
            }

            if (row % 9 == 0) {
                maps.appendNull();
            }
            else {
                int length = row % 3 + 1;
                maps.buildEntry((keys, values) -> {
                    for (int i = 0; i < length; i++) {
                        BIGINT.writeLong(keys, i);
                        BIGINT.writeLong(values, rowValue * 100 + i);
                    }
                });
            }

            if (row % 11 == 0) {
                rows.appendNull();
            }
            else {
                rows.buildEntry(fields -> {
                    BIGINT.writeLong(fields.get(0), rowValue);
                    BIGINT.writeLong(fields.get(1), rowValue * 2);
                });
            }
        }
        return new Page(ids.build(), payloads.build(), arrays.build(), maps.build(), rows.build());
    }

    private static Page writeRepeatedColumnFile(Path file, int rowCount, int valuesPerRow, int valuesPerPage)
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
        ArrayBlockBuilder arrays = ARRAY_TYPE.createBlockBuilder(null, rowCount);
        for (long row = 0; row < rowCount; row++) {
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
        writer.startBlock(rowCount);
        int valueCount = rowCount * valuesPerRow;
        writer.startColumn(column, valueCount, UNCOMPRESSED);
        for (int start = 0; start < valueCount; start += valuesPerPage) {
            int count = min(valuesPerPage, valueCount - start);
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
}
