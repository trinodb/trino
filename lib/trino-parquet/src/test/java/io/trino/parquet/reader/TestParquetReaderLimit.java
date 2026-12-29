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
import io.trino.parquet.ParquetReaderOptions;
import io.trino.parquet.metadata.ParquetMetadata;
import io.trino.parquet.writer.ParquetWriterOptions;
import io.trino.plugin.base.metrics.LongCount;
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
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Optional;
import java.util.OptionalLong;

import static io.airlift.slice.Slices.wrappedBuffer;
import static io.airlift.units.DataSize.Unit.KILOBYTE;
import static io.airlift.units.DataSize.Unit.MEGABYTE;
import static io.trino.memory.context.AggregatedMemoryContext.newSimpleAggregatedMemoryContext;
import static io.trino.parquet.ParquetTestUtils.createParquetReader;
import static io.trino.parquet.ParquetTestUtils.writeParquetFile;
import static io.trino.parquet.reader.ParquetReader.COLUMN_INDEX_ROWS_FILTERED;
import static io.trino.parquet.reader.TestParquetReaderOffsetIndexSeek.rewriteOffsetIndex;
import static io.trino.parquet.reader.TestParquetReaderOffsetIndexSeek.writeRepeatedColumnFile;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.RowType.field;
import static io.trino.spi.type.RowType.rowType;
import static io.trino.spi.type.VarcharType.VARCHAR;
import static java.lang.Math.min;
import static org.assertj.core.api.Assertions.assertThat;

class TestParquetReaderLimit
{
    private static final int TOTAL_ROWS = 4_000;
    private static final int ROW_GROUP_ROWS = 1_000;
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
        assertThat(metadata.getBlocks()).hasSize(TOTAL_ROWS / ROW_GROUP_ROWS);
        long firstGroupRows = metadata.getBlocks().get(0).rowCount();
        long secondGroupRows = metadata.getBlocks().get(1).rowCount();

        ReadResult full = readWithLimit(file, options, TYPES, COLUMN_NAMES, expected, TupleDomain.all(), OptionalLong.empty(), false);
        assertThat(full.rowCount()).isEqualTo(TOTAL_ROWS);

        // Limit 0 reads nothing
        ReadResult zero = readWithLimit(file, options, TYPES, COLUMN_NAMES, expected, TupleDomain.all(), OptionalLong.of(0), false);
        assertThat(zero.rowCount()).isZero();
        assertThat(zero.dataPageReadCount()).isZero();

        // Limit 1 reads only the first page(s) of non-repeated columns in row group 0, skipping trailing pages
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
        ParquetReaderOptions disabledOptions = ParquetReaderOptions.builder()
                .withUseColumnIndex(false)
                .withMaxBufferSize(DataSize.of(1, MEGABYTE))
                .build();
        ParquetReaderOptions enabledOptions = ParquetReaderOptions.builder()
                .withUseColumnIndex(true)
                .withMaxBufferSize(DataSize.of(1, MEGABYTE))
                .build();

        List<Type> flatTypes = ImmutableList.of(BIGINT, VARCHAR);
        List<String> flatColumns = ImmutableList.of("id", "payload");
        Page flatExpected = expected.getColumns(0, 1);

        ReadResult full = readWithLimit(file, disabledOptions, flatTypes, flatColumns, flatExpected, TupleDomain.all(), OptionalLong.empty(), false);
        ReadResult wholeFirstGroup = readWithLimit(file, disabledOptions, flatTypes, flatColumns, flatExpected, TupleDomain.all(), OptionalLong.of(ROW_GROUP_ROWS), false);
        ReadResult limitedDisabled = readWithLimit(file, disabledOptions, flatTypes, flatColumns, flatExpected, TupleDomain.all(), OptionalLong.of(25), false);
        ReadResult limitedEnabled = readWithLimit(file, enabledOptions, flatTypes, flatColumns, flatExpected, TupleDomain.all(), OptionalLong.of(25), false);

        assertThat(limitedDisabled.rowCount()).isEqualTo(25);
        // Without column/offset index, trailing row groups are still pruned, but the whole boundary row group is fetched
        assertThat(limitedDisabled.readBytes()).isEqualTo(wholeFirstGroup.readBytes());
        assertThat(limitedDisabled.readBytes()).isLessThan(full.readBytes());
        assertThat(limitedEnabled.readBytes()).isLessThan(limitedDisabled.readBytes());
    }

    @Test
    void testLimitWithRowNumberColumnAndColumnIndexPredicate()
            throws IOException
    {
        // Two columns where row group 0 has non-overlapping page ranges (yielding 0 selected rows in RG 0)
        // and row groups 1..3 have partial page matches so COLUMN_INDEX_ROWS_FILTERED and limit-loop row-range accounting are exercised
        int rowCount = 4 * ROW_GROUP_ROWS;
        BlockBuilder aBuilder = BIGINT.createFixedSizeBlockBuilder(rowCount);
        BlockBuilder bBuilder = BIGINT.createFixedSizeBlockBuilder(rowCount);
        for (int row = 0; row < rowCount; row++) {
            int inGroup = row % ROW_GROUP_ROWS;
            if (row < ROW_GROUP_ROWS) {
                // RG 0: a is 0..999, b is 999..0; predicate (a >= 700 AND b >= 700) matches RG stats but has 0 overlapping page rows
                BIGINT.writeLong(aBuilder, inGroup);
                BIGINT.writeLong(bBuilder, ROW_GROUP_ROWS - 1 - inGroup);
            }
            else {
                // RG 1..3: both a and b increase 0..999; predicate selects only the trailing ~300 rows of each group
                BIGINT.writeLong(aBuilder, inGroup);
                BIGINT.writeLong(bBuilder, inGroup);
            }
        }
        Page page = new Page(aBuilder.build(), bBuilder.build());
        List<Type> types = ImmutableList.of(BIGINT, BIGINT);
        List<String> names = ImmutableList.of("a", "b");
        Slice file = writeParquetFile(
                ParquetWriterOptions.builder()
                        .setMaxBlockSize(DataSize.of(16, MEGABYTE))
                        .setMaxRowGroupRowCount(ROW_GROUP_ROWS)
                        .setMaxPageSize(DataSize.of(512, KILOBYTE))
                        .setBatchSize(50)
                        .setMaxPageValueCount(100)
                        .build(),
                types,
                names,
                ImmutableList.of(page));

        ParquetReaderOptions options = ParquetReaderOptions.builder().build();
        // Plain limit with row number column
        ReadResult plainWithRowNumber = readWithLimit(file, options, types, names, page, TupleDomain.all(), OptionalLong.of(123), true);
        assertThat(plainWithRowNumber.rowCount()).isEqualTo(123);

        // Predicate selects 0 rows in RG 0 (filtered by non-overlapping column indexes) and ~300 rows per RG in RG 1..3.
        // Limit 400 spans RG 1 (~300 selected rows) + part of RG 2 (~100 rows), so ignoring blockRowRanges in the limit loop would stop in RG 0 or RG 1 and under-return.
        TupleDomain<String> predicate = TupleDomain.withColumnDomains(ImmutableMap.of(
                "a", Domain.create(ValueSet.ofRanges(Range.greaterThanOrEqual(BIGINT, 700L)), false),
                "b", Domain.create(ValueSet.ofRanges(Range.greaterThanOrEqual(BIGINT, 700L)), false)));

        TestingParquetDataSource dataSource = new TestingParquetDataSource(file, options);
        ParquetMetadata metadata = MetadataReader.readFooter(dataSource, Optional.empty());
        assertThat(metadata.getBlocks()).hasSize(4);

        try (ParquetReader reader = createParquetReader(
                dataSource,
                metadata,
                options,
                newSimpleAggregatedMemoryContext(),
                types,
                names,
                predicate,
                OptionalLong.of(400),
                true)) {
            long rows = 0;
            while (true) {
                SourcePage sourcePage = reader.nextPage();
                if (sourcePage == null) {
                    break;
                }
                Block aBlock = sourcePage.getBlock(0);
                Block rowNumberBlock = sourcePage.getBlock(2);
                for (int i = 0; i < sourcePage.getPositionCount(); i++) {
                    long rowNumber = BIGINT.getLong(rowNumberBlock, i);
                    assertThat(rowNumber).isGreaterThanOrEqualTo(ROW_GROUP_ROWS);
                    assertThat(BIGINT.getLong(aBlock, i)).isEqualTo(rowNumber % ROW_GROUP_ROWS);
                }
                rows += sourcePage.getPositionCount();
            }
            assertThat(rows).isEqualTo(400);
            LongCount filteredMetric = (LongCount) reader.getMetrics().getMetrics().get(COLUMN_INDEX_ROWS_FILTERED);
            assertThat(filteredMetric).isNotNull();
            // RG 0 filtered all 1000 rows, RG 1 filtered 700 rows, RG 2 filtered 700 rows
            assertThat(filteredMetric.getTotal()).isEqualTo(ROW_GROUP_ROWS + 700 + 700);
        }
    }

    @Test
    void testLimitOnRepeatedColumnWithRowsSplitAcrossPages(@TempDir Path directory)
            throws IOException
    {
        // Every row has 5 values and every page has 7 values, so rows split across pages.
        // Prefix offset-index pruning is skipped for repeated columns, while the row cap still applies.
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
        }
    }

    @Test
    void testLimitFallsBackOnCorruptOffsetIndex()
            throws IOException
    {
        Page expected = createExpectedPage(ROW_GROUP_ROWS);
        List<Type> flatTypes = ImmutableList.of(BIGINT, VARCHAR);
        List<String> flatColumns = ImmutableList.of("id", "payload");
        Page flatExpected = expected.getColumns(0, 1);
        Slice validFile = writeParquetFile(
                ParquetWriterOptions.builder()
                        .setMaxBlockSize(DataSize.of(16, MEGABYTE))
                        .setMaxRowGroupRowCount(ROW_GROUP_ROWS)
                        .setMaxPageValueCount(100)
                        .setBatchSize(50)
                        .build(),
                flatTypes,
                flatColumns,
                ImmutableList.of(flatExpected));
        ParquetReaderOptions options = ParquetReaderOptions.builder().build();

        // Removing page 1 creates a non-contiguous gap in the offset index; usableOffsetIndex must reject it so values do not shift
        Slice missingPageFile = wrappedBuffer(rewriteOffsetIndex(validFile, index -> {
            assertThat(index.getPage_locations().size()).isGreaterThanOrEqualTo(3);
            index.getPage_locations().remove(1);
        }));
        ReadResult missingPageResult = readWithLimit(missingPageFile, options, flatTypes, flatColumns, flatExpected, TupleDomain.all(), OptionalLong.of(150), false);
        assertThat(missingPageResult.rowCount()).isEqualTo(150);

        // An empty offset index must be skipped without NPE in TrinoColumnIndexStore and fall back to a full read
        Slice emptyIndexFile = wrappedBuffer(rewriteOffsetIndex(validFile, index -> index.getPage_locations().clear()));
        ReadResult emptyIndexResult = readWithLimit(emptyIndexFile, options, flatTypes, flatColumns, flatExpected, TupleDomain.all(), OptionalLong.of(150), false);
        assertThat(emptyIndexResult.rowCount()).isEqualTo(150);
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
        try (ParquetReader reader = createParquetReader(
                dataSource,
                metadata,
                options,
                newSimpleAggregatedMemoryContext(),
                types,
                columnNames,
                predicate,
                limit,
                appendRowNumber)) {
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

    private static Slice writeMultiRowGroupFile(Page expected)
            throws IOException
    {
        ParquetWriterOptions writerOptions = ParquetWriterOptions.builder()
                .setMaxBlockSize(DataSize.of(16, MEGABYTE))
                .setMaxRowGroupRowCount(ROW_GROUP_ROWS)
                .setMaxPageSize(DataSize.of(2, KILOBYTE))
                .setMaxPageValueCount(100)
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
}
