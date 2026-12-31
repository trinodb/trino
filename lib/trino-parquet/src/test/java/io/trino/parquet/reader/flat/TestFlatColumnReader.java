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
package io.trino.parquet.reader.flat;

import com.google.common.collect.ImmutableList;
import io.airlift.compress.v3.snappy.SnappyCompressor;
import io.airlift.slice.Slices;
import io.trino.parquet.DataPage;
import io.trino.parquet.DataPageV1;
import io.trino.parquet.DictionaryPage;
import io.trino.parquet.ParquetDataSourceId;
import io.trino.parquet.ParquetEncoding;
import io.trino.parquet.ParquetReaderOptions;
import io.trino.parquet.PrimitiveField;
import io.trino.parquet.reader.AbstractColumnReaderTest;
import io.trino.parquet.reader.ColumnChunk;
import io.trino.parquet.reader.ColumnReader;
import io.trino.parquet.reader.ColumnReaderFactory;
import io.trino.parquet.reader.FilteredRowRanges;
import io.trino.parquet.reader.FilteredRowRanges.RowRange;
import io.trino.parquet.reader.PageReader;
import io.trino.parquet.reader.TestingColumnReader.ColumnReaderFormat;
import io.trino.parquet.reader.TestingColumnReader.DataPageVersion;
import io.trino.spi.block.Block;
import org.apache.parquet.bytes.HeapByteBufferAllocator;
import org.apache.parquet.column.ColumnDescriptor;
import org.apache.parquet.column.values.ValuesWriter;
import org.apache.parquet.column.values.dictionary.DictionaryValuesWriter;
import org.apache.parquet.column.values.rle.RunLengthBitPackingHybridValuesWriter;
import org.apache.parquet.filter2.columnindex.RowRanges;
import org.apache.parquet.schema.PrimitiveType;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Optional;
import java.util.OptionalInt;
import java.util.OptionalLong;
import java.util.Random;
import java.util.stream.IntStream;
import java.util.stream.LongStream;

import static io.trino.memory.context.AggregatedMemoryContext.newSimpleAggregatedMemoryContext;
import static io.trino.parquet.ParquetEncoding.BIT_PACKED;
import static io.trino.parquet.ParquetEncoding.PLAIN;
import static io.trino.parquet.ParquetEncoding.RLE;
import static io.trino.parquet.ParquetEncoding.RLE_DICTIONARY;
import static io.trino.parquet.reader.TestingColumnReader.DataPageVersion.V1;
import static io.trino.parquet.reader.TestingColumnReader.getDictionaryPage;
import static io.trino.parquet.reader.TestingRowRanges.toRowRanges;
import static io.trino.parquet.reader.TestingValuesWriters.getValuesWriter;
import static io.trino.spi.type.IntegerType.INTEGER;
import static org.apache.parquet.format.CompressionCodec.SNAPPY;
import static org.apache.parquet.format.CompressionCodec.UNCOMPRESSED;
import static org.apache.parquet.schema.PrimitiveType.PrimitiveTypeName.INT32;
import static org.apache.parquet.schema.Type.Repetition.OPTIONAL;
import static org.apache.parquet.schema.Type.Repetition.REQUIRED;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.joda.time.DateTimeZone.UTC;

/**
 * The purpose of this class is to cover all code paths of FlatColumnReader with all supported data types.
 */
public class TestFlatColumnReader
        extends AbstractColumnReaderTest
{
    private static final PrimitiveType TYPE = new PrimitiveType(REQUIRED, INT32, "");
    private static final PrimitiveType OPTIONAL_TYPE = new PrimitiveType(OPTIONAL, INT32, "");
    private static final PrimitiveField NULLABLE_FIELD = new PrimitiveField(INTEGER, false, new ColumnDescriptor(new String[] {"test"}, TYPE, 0, 0), 0);
    private static final PrimitiveField OPTIONAL_FIELD = new PrimitiveField(INTEGER, false, new ColumnDescriptor(new String[] {"test"}, OPTIONAL_TYPE, 0, 1), 0);
    private static final PrimitiveField FIELD = new PrimitiveField(INTEGER, true, new ColumnDescriptor(new String[] {"test"}, TYPE, 0, 0), 0);
    private static final SnappyCompressor SNAPPY_COMPRESSOR = SnappyCompressor.create();
    private static final RowRanges PAGE_FILTERING_ROW_RANGES = toRowRanges(new RowRange(5, 12), new RowRange(15, 33), new RowRange(37, 44));

    @Override
    protected ColumnReader createColumnReader(PrimitiveField field)
    {
        ColumnReaderFactory columnReaderFactory = new ColumnReaderFactory(UTC, ParquetReaderOptions.defaultOptions());
        ColumnReader columnReader = columnReaderFactory.create(field, newSimpleAggregatedMemoryContext());
        assertThat(columnReader).isInstanceOf(FlatColumnReader.class);
        return columnReader;
    }

    @Test
    public void testReadPageV1BitPacked()
            throws IOException
    {
        FlatColumnReader<?> reader = (FlatColumnReader<?>) createColumnReader(NULLABLE_FIELD);
        reader.setPageReader(getSimplePageReaderMock(BIT_PACKED), Optional.empty());
        reader.prepareNextRead(1);

        assertThatThrownBy(reader::readNullable)
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("Invalid definition level encoding: BIT_PACKED");
    }

    @Test
    public void testReadPageV1BitPackedNoNulls()
            throws IOException
    {
        FlatColumnReader<?> reader = (FlatColumnReader<?>) createColumnReader(FIELD);
        reader.setPageReader(getSimplePageReaderMock(BIT_PACKED), Optional.empty());
        reader.prepareNextRead(1);

        reader.readNonNull();
    }

    @Test
    public void testReadPageV1RleNoNulls()
            throws IOException
    {
        FlatColumnReader<?> reader = (FlatColumnReader<?>) createColumnReader(FIELD);
        assertThat(FIELD.isRequired()).isTrue();
        assertThat(FIELD.getDescriptor().getMaxDefinitionLevel()).isEqualTo(0);
        reader.setPageReader(getSimplePageReaderMock(RLE), Optional.empty());
        reader.prepareNextRead(1);

        Block block = reader.readNonNull().getBlock();
        assertThat(block.getPositionCount()).isEqualTo(1);
        assertThat(INTEGER.getInt(block, 0)).isEqualTo(42);
    }

    @Test
    public void testReadPageV1RleOnlyNulls()
            throws IOException
    {
        FlatColumnReader<?> reader = (FlatColumnReader<?>) createColumnReader(NULLABLE_FIELD);
        assertThat(NULLABLE_FIELD.isRequired()).isFalse();
        assertThat(NULLABLE_FIELD.getDescriptor().getMaxDefinitionLevel()).isEqualTo(0);
        reader.setPageReader(getNullOnlyPageReaderMock(), Optional.empty());
        reader.prepareNextRead(1);

        Block block = reader.readNullable().getBlock();
        assertThat(block.getPositionCount()).isEqualTo(1);
        assertThat(block.isNull(0)).isTrue();
    }

    @Test
    public void testReadSelectedPositions()
            throws IOException
    {
        FlatColumnReader<?> reader = (FlatColumnReader<?>) createColumnReader(FIELD);
        reader.setPageReader(getPlainPageReaderMock(
                        createPlainDataPage(0, 1, 2, 3, 4),
                        createPlainDataPage(5, 6, 7, 8, 9),
                        createPlainDataPage(10, 11, 12, 13, 14),
                        createPlainDataPage(15, 16)),
                Optional.empty());

        reader.prepareNextRead(15);
        Block selected = reader.readPrimitive(new int[] {99, 1, 2, 11, 14, 99}, 1, 4).getBlock();
        assertThat(intValues(selected)).containsExactly(1, 2, 11, 14);

        reader.prepareNextRead(2);
        assertThat(intValues(reader.readPrimitive().getBlock())).containsExactly(15, 16);
    }

    @ParameterizedTest
    @MethodSource("io.trino.parquet.reader.TestingColumnReader#readersWithPageVersions")
    public <T> void testReadSelectedPositionsAllTypes(DataPageVersion version, ColumnReaderFormat<T> format)
            throws IOException
    {
        PrimitiveField field = createField(format, true);
        ColumnReader reader = createColumnReader(field);
        ValuesWriter writer = format.getValuesWriter(version);

        T[] firstPageValues = format.write(writer, new Integer[] {0, 1, 2, 3, 4, 5, 6, 7, 8, 9});
        DataPage firstPage = createDataPage(version, writer, field, new int[0], new int[10]);
        T[] secondPageValues = format.resetAndWrite(writer, new Integer[] {10, 11, 12, 13, 14, 15, 16, 17, 18, 19});
        DataPage secondPage = createDataPage(version, writer, field, new int[0], new int[10]);

        reader.setPageReader(getPageReaderMock(List.of(firstPage, secondPage), null), Optional.empty());
        reader.prepareNextRead(20);
        Block selected = reader.readPrimitive(new int[] {1, 2, 12, 19}, 0, 4).getBlock();

        format.assertBlock(firstPageValues, selected, 1, 0, 2);
        format.assertBlock(secondPageValues, selected, 2, 2, 1);
        format.assertBlock(secondPageValues, selected, 9, 3, 1);
    }

    @ParameterizedTest
    @MethodSource("io.trino.parquet.reader.TestingColumnReader#readersWithPageVersions")
    public <T> void testReadSelectedNullablePositionsAllTypes(DataPageVersion version, ColumnReaderFormat<T> format)
            throws IOException
    {
        PrimitiveField field = createField(format, false);
        ColumnReader reader = createColumnReader(field);
        ValuesWriter writer = format.getValuesWriter(version);
        T[] values = format.write(writer, new Integer[] {0, null, 2, 3, null, 5, 6, null, 8, 9});
        DataPage page = createNullableDataPage(version, writer, field, false, true, false, false, true, false, false, true, false, false);

        reader.setPageReader(getPageReaderMock(List.of(page), null), Optional.empty());
        reader.prepareNextRead(10);
        Block selected = reader.readPrimitive(new int[] {1, 2, 4, 7, 9}, 0, 5).getBlock();

        format.assertBlock(values, selected, 1, 0, 2);
        format.assertBlock(values, selected, 4, 2, 1);
        format.assertBlock(values, selected, 7, 3, 1);
        format.assertBlock(values, selected, 9, 4, 1);
    }

    @ParameterizedTest
    @MethodSource("io.trino.parquet.reader.TestingColumnReader#dictionaryReadersWithPageVersions")
    public <T> void testReadSelectedDictionaryPositionsAllTypes(DataPageVersion version, ColumnReaderFormat<T> format)
            throws IOException
    {
        PrimitiveField field = createField(format, true);
        ColumnReader reader = createColumnReader(field);
        DictionaryValuesWriter writer = format.getDictionaryWriter();
        T[] values = format.write(writer, new Integer[] {0, 1, 2, 3, 4, 5, 6, 7, 8, 9});
        DataPage page = createDataPage(version, RLE_DICTIONARY, writer, field, new int[0], new int[10]);
        DictionaryPage dictionaryPage = getDictionaryPage(writer);

        reader.setPageReader(getPageReaderMock(List.of(page), dictionaryPage), Optional.empty());
        reader.prepareNextRead(10);
        Block selected = reader.readPrimitive(new int[] {1, 2, 7, 9}, 0, 4).getBlock();

        format.assertBlock(values, selected, 1, 0, 2);
        format.assertBlock(values, selected, 7, 2, 1);
        format.assertBlock(values, selected, 9, 3, 1);
    }

    @Test
    public void testReadEmptySelection()
            throws IOException
    {
        FlatColumnReader<?> reader = (FlatColumnReader<?>) createColumnReader(FIELD);
        reader.setPageReader(getPlainPageReaderMock(
                        createPlainDataPage(0, 1, 2, 3, 4),
                        createPlainDataPage(5, 6, 7, 8, 9),
                        createPlainDataPage(10, 11)),
                Optional.empty());

        reader.prepareNextRead(10);
        assertThat(reader.readPrimitive(new int[0], 0, 0).getBlock().getPositionCount()).isZero();

        reader.prepareNextRead(2);
        assertThat(intValues(reader.readPrimitive().getBlock())).containsExactly(10, 11);
    }

    @Test
    public void testEmptySelectionsDeferCompressedPageAcrossBatches()
            throws IOException
    {
        FlatColumnReader<?> reader = (FlatColumnReader<?>) createColumnReader(FIELD);
        PageReader pageReader = getPlainPageReaderMock(
                createPlainDataPage(0, 1, 2, 3, 4, 5, 6, 7, 8, 9),
                createPlainDataPage(10, 11));
        reader.setPageReader(pageReader, Optional.empty());

        reader.prepareNextRead(4);
        assertThat(reader.readPrimitive(new int[0], 0, 0).getBlock().getPositionCount()).isZero();
        assertThat(pageReader.getDataPageReadCount()).isZero();

        reader.prepareNextRead(6);
        assertThat(reader.readPrimitive(new int[0], 0, 0).getBlock().getPositionCount()).isZero();
        assertThat(pageReader.getDataPageReadCount()).isZero();

        reader.prepareNextRead(2);
        assertThat(intValues(reader.readPrimitive().getBlock())).containsExactly(10, 11);
        assertThat(pageReader.getDataPageReadCount()).isOne();
    }

    @Test
    public void testSelectedPositionOpensDeferredCompressedPage()
            throws IOException
    {
        FlatColumnReader<?> reader = (FlatColumnReader<?>) createColumnReader(FIELD);
        PageReader pageReader = getPlainPageReaderMock(
                createPlainDataPage(0, 1, 2, 3, 4, 5, 6, 7, 8, 9),
                createPlainDataPage(10, 11));
        reader.setPageReader(pageReader, Optional.empty());

        reader.prepareNextRead(4);
        assertThat(reader.readPrimitive(new int[0], 0, 0).getBlock().getPositionCount()).isZero();
        assertThat(pageReader.getDataPageReadCount()).isZero();

        reader.prepareNextRead(4);
        assertThat(intValues(reader.readPrimitive(new int[] {1}, 0, 1).getBlock())).containsExactly(5);
        assertThat(pageReader.getDataPageReadCount()).isOne();

        reader.prepareNextRead(4);
        assertThat(intValues(reader.readPrimitive().getBlock())).containsExactly(8, 9, 10, 11);
        assertThat(pageReader.getDataPageReadCount()).isEqualTo(2);
    }

    @Test
    public void testNullableSelectedPositionsOpenDeferredCompressedPage()
            throws IOException
    {
        FlatColumnReader<?> reader = (FlatColumnReader<?>) createColumnReader(OPTIONAL_FIELD);
        PageReader pageReader = getPlainPageReaderMock(
                createNullablePage(0, null, 2, 3, 4, null, 6, 7, 8, 9),
                createNullablePage(10, 11));
        reader.setPageReader(pageReader, Optional.empty());

        reader.prepareNextRead(4);
        assertThat(reader.readPrimitive(new int[0], 0, 0).getBlock().getPositionCount()).isZero();
        assertThat(pageReader.getDataPageReadCount()).isZero();

        reader.prepareNextRead(4);
        assertThat(nullableIntValues(reader.readPrimitive(new int[] {1, 2}, 0, 2).getBlock())).containsExactly(null, 6);
        assertThat(pageReader.getDataPageReadCount()).isOne();
    }

    @Test
    public void testReadSelectedPositionsSkipsDataPages()
            throws IOException
    {
        FlatColumnReader<?> reader = (FlatColumnReader<?>) createColumnReader(FIELD);
        PageReader pageReader = getPlainPageReaderMock(
                createPlainDataPage(0, 1, 2, 3, 4),
                createPlainDataPage(5, 6, 7, 8, 9),
                createPlainDataPage(10, 11, 12, 13, 14),
                createPlainDataPage(15, 16, 17, 18, 19));
        reader.setPageReader(pageReader, Optional.empty());

        reader.prepareNextRead(20);
        assertThat(reader.preparePageFilteredRead(new int[] {11, 12}, 0, 2, Long.MAX_VALUE)).isPositive();
        ColumnChunk selectedChunk = reader.readPrimitivePageFiltered(new int[] {11, 12}, 0, 2);
        Block selected = selectedChunk.getBlock();

        assertThat(intValues(selected)).containsExactly(11, 12);
        assertThat(selectedChunk.getMaxBlockSize()).isGreaterThan(selected.getSizeInBytes());
        assertThat(pageReader.getDataPageReadCount()).isOne();
        assertThat(pageReader.hasNext()).isFalse();
    }

    @Test
    public void testPageLookaheadIsByteBounded()
            throws IOException
    {
        FlatColumnReader<?> reader = (FlatColumnReader<?>) createColumnReader(FIELD);
        PageReader pageReader = getPlainPageReaderMock(
                createPlainDataPage(0, 1, 2, 3, 4),
                createPlainDataPage(5, 6, 7, 8, 9),
                createPlainDataPage(10, 11, 12, 13, 14));
        reader.setPageReader(pageReader, Optional.empty());

        reader.prepareNextRead(15);
        assertThat(reader.preparePageFilteredRead(new int[] {11}, 0, 1, 1)).isEqualTo(5 * Integer.BYTES);
    }

    @Test
    public void testReadNullablePositionsWithPageFiltering()
            throws IOException
    {
        FlatColumnReader<?> reader = (FlatColumnReader<?>) createColumnReader(OPTIONAL_FIELD);
        PageReader pageReader = getPlainPageReaderMock(
                createNullablePage(0, null, 2, 3, null),
                createNullablePage(5, null, 7, null, 9),
                createNullablePage(10, 11, null, 13, 14));
        reader.setPageReader(pageReader, Optional.empty());

        reader.prepareNextRead(15);
        int[] positions = {1, 11};
        assertThat(reader.preparePageFilteredRead(positions, 0, positions.length, Long.MAX_VALUE)).isPositive();
        Block selected = reader.readPrimitivePageFiltered(positions, 0, positions.length).getBlock();

        assertThat(nullableIntValues(selected)).containsExactly(null, 11);
        assertThat(pageReader.getDataPageReadCount()).isEqualTo(2);
    }

    @Test
    public void testReadPositionsWithPageFilteringInRowRanges()
            throws IOException
    {
        for (PrimitiveField field : List.of(FIELD, OPTIONAL_FIELD)) {
            // The first row in the row ranges starts in the middle of the first page, the last ends in the middle of the last page
            assertPageFilteredReadInRowRanges(field, 0, false, new int[] {0, 34}, 2);
            // The last row in the row ranges of a page and the first of the next page
            assertPageFilteredReadInRowRanges(field, 0, false, new int[] {12, 13}, 2);
            // The first and the last rows in the row ranges of a page with a gap between ranges
            assertPageFilteredReadInRowRanges(field, 0, false, new int[] {23, 29}, 1);
            // The batch starts in the middle of a page which was read
            assertPageFilteredReadInRowRanges(field, 7, true, new int[] {0, 27}, 3);
            // The batch starts after rows which were skipped, and only the page holding the selected rows is read
            assertPageFilteredReadInRowRanges(field, 7, false, new int[] {6, 15}, 1);
            // A batch defers a page past the gap between ranges, and a later batch skips the rest of it
            assertSkipRestOfPageDeferredAcrossRangeGap(field);
        }
    }

    private void assertPageFilteredReadInRowRanges(PrimitiveField field, int leadingRowCount, boolean readLeadingRows, int[] positions, int expectedDataPageReadCount)
            throws IOException
    {
        List<Integer> rowsInRanges = LongStream.range(0, 50).filter(row -> PAGE_FILTERING_ROW_RANGES.isOverlapping(row, row)).mapToObj(Math::toIntExact).toList();

        FlatColumnReader<?> reader = (FlatColumnReader<?>) createColumnReader(field);
        PageReader pageReader = createPageReaderOfRows(field);
        reader.setPageReader(pageReader, Optional.of(new FilteredRowRanges(PAGE_FILTERING_ROW_RANGES)));

        reader.prepareNextRead(leadingRowCount);
        if (readLeadingRows) {
            assertThat(nullableIntValues(reader.readPrimitive().getBlock())).isEqualTo(expectedValues(field, rowsInRanges.subList(0, leadingRowCount)));
        }
        reader.prepareNextRead(rowsInRanges.size() - leadingRowCount);
        assertThat(reader.preparePageFilteredRead(positions, 0, positions.length, Long.MAX_VALUE)).isPositive();
        Block selected = reader.readPrimitivePageFiltered(positions, 0, positions.length).getBlock();

        List<Integer> selectedRows = Arrays.stream(positions).mapToObj(position -> rowsInRanges.get(leadingRowCount + position)).toList();
        assertThat(nullableIntValues(selected)).isEqualTo(expectedValues(field, selectedRows));
        assertThat(pageReader.getDataPageReadCount()).isEqualTo(expectedDataPageReadCount);
    }

    private void assertSkipRestOfPageDeferredAcrossRangeGap(PrimitiveField field)
            throws IOException
    {
        FlatColumnReader<?> reader = (FlatColumnReader<?>) createColumnReader(field);
        PageReader pageReader = createPageReaderOfRows(field);
        reader.setPageReader(pageReader, Optional.of(new FilteredRowRanges(PAGE_FILTERING_ROW_RANGES)));

        // The batch of rows 5 to 15 selects only row 5, so the page of rows [10, 20) is deferred after rows 13 and 14, which are outside of the ranges
        reader.prepareNextRead(9);
        int[] positions = {0};
        assertThat(reader.preparePageFilteredRead(positions, 0, positions.length, Long.MAX_VALUE)).isPositive();
        assertThat(nullableIntValues(reader.readPrimitivePageFiltered(positions, 0, positions.length).getBlock())).isEqualTo(expectedValues(field, List.of(5)));

        // The batch of rows 16 to 19, the rest of the deferred page, is not read, so the next batch skips it
        reader.prepareNextRead(4);
        reader.prepareNextRead(3);
        assertThat(nullableIntValues(reader.readPrimitive().getBlock())).isEqualTo(expectedValues(field, List.of(20, 21, 22)));
        // The deferred page is never read
        assertThat(pageReader.getDataPageReadCount()).isEqualTo(2);
    }

    // Pages of rows [0, 10), [10, 20), [20, 30), [30, 40), [40, 50) holding the row index, or null for every seventh row when nullable
    private PageReader createPageReaderOfRows(PrimitiveField field)
            throws IOException
    {
        List<DataPage> pages = new ArrayList<>();
        for (int firstRow = 0; firstRow < 50; firstRow += 10) {
            DataPageV1 page = (DataPageV1) createPageOfRows(field, firstRow, firstRow + 10);
            // The reader owns the buffers it decompresses pages into, so it can look ahead past a page it read
            byte[] uncompressed = page.getSlice().getBytes();
            byte[] compressed = new byte[SNAPPY_COMPRESSOR.maxCompressedLength(uncompressed.length)];
            int compressedLength = SNAPPY_COMPRESSOR.compress(uncompressed, 0, uncompressed.length, compressed, 0, compressed.length);
            pages.add(new DataPageV1(
                    Slices.wrappedBuffer(compressed, 0, compressedLength),
                    page.getValueCount(),
                    page.getUncompressedSize(),
                    OptionalLong.of(firstRow),
                    page.getRepetitionLevelEncoding(),
                    page.getDefinitionLevelEncoding(),
                    page.getValueEncoding(),
                    page.getPageIndex()));
        }
        return new PageReader(new ParquetDataSourceId("test"), SNAPPY, pages.iterator(), false, false, Optional.empty(), -1, -1);
    }

    private DataPage createPageOfRows(PrimitiveField field, int firstRow, int endRow)
            throws IOException
    {
        Integer[] values = expectedValues(field, IntStream.range(firstRow, endRow).boxed().toList()).toArray(Integer[]::new);
        if (field.isRequired()) {
            return createPlainDataPage(Arrays.stream(values).mapToInt(Integer::intValue).toArray());
        }
        return createNullablePage(values);
    }

    private static List<Integer> expectedValues(PrimitiveField field, List<Integer> rows)
    {
        return rows.stream()
                .map(row -> field.isRequired() || row % 7 != 3 ? row : null)
                .toList();
    }

    @Test
    public void testSelectedRunOutsideBatch()
            throws IOException
    {
        FlatColumnReader<?> reader = (FlatColumnReader<?>) createColumnReader(FIELD);
        reader.setPageReader(getPlainPageReaderMock(createPlainDataPage(0, 1, 2, 3)), Optional.empty());
        reader.prepareNextRead(4);

        assertThatThrownBy(() -> reader.readPrimitive(new int[] {3, 4}, 0, 2))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("position 4 is outside of batch size 4");
    }

    @Test
    public void testReadSelectedNullablePositions()
            throws IOException
    {
        FlatColumnReader<?> reader = (FlatColumnReader<?>) createColumnReader(OPTIONAL_FIELD);
        reader.setPageReader(getPlainPageReaderMock(
                        createNullablePage(0, null, 2, 3, null),
                        createNullablePage(5, null, 7, null, 9)),
                Optional.empty());

        reader.prepareNextRead(10);
        Block selected = reader.readPrimitive(new int[] {1, 2, 3, 6, 8, 9}, 0, 6).getBlock();
        assertThat(nullableIntValues(selected)).containsExactly(null, 2, 3, null, null, 9);
    }

    @Test
    public void testReadSelectedDictionaryPositions()
            throws IOException
    {
        DictionaryValuesWriter writer = (DictionaryValuesWriter) getValuesWriter(RLE_DICTIONARY, INT32, OptionalInt.empty());
        for (int value : new int[] {10, 11, 10, 12, 11, 13, 10, 13}) {
            writer.writeInteger(value);
        }
        DataPage page = createDataPage(V1, RLE_DICTIONARY, writer, FIELD, new int[0], new int[8]);
        DictionaryPage dictionaryPage = getDictionaryPage(writer);

        FlatColumnReader<?> reader = (FlatColumnReader<?>) createColumnReader(FIELD);
        reader.setPageReader(getPageReaderMock(List.of(page), dictionaryPage), Optional.empty());
        reader.prepareNextRead(8);

        Block selected = reader.readPrimitive(new int[] {0, 2, 3, 6, 7}, 0, 5).getBlock();
        assertThat(intValues(selected)).containsExactly(10, 10, 12, 10, 13);
    }

    @Test
    public void testReadSelectedPositionsRandomized()
            throws IOException
    {
        int rowCount = 257;
        List<Integer> rowsInRanges = LongStream.range(0, 50).filter(row -> PAGE_FILTERING_ROW_RANGES.isOverlapping(row, row)).mapToObj(Math::toIntExact).toList();

        Random random = new Random(918273645L);
        for (PrimitiveField field : List.of(FIELD, OPTIONAL_FIELD)) {
            for (int iteration = 0; iteration < 50; iteration++) {
                FlatColumnReader<?> reader = (FlatColumnReader<?>) createColumnReader(field);
                reader.setPageReader(
                        getPlainPageReaderMock(
                                createPageOfRows(field, 0, 64),
                                createPageOfRows(field, 64, 129),
                                createPageOfRows(field, 129, 200),
                                createPageOfRows(field, 200, rowCount)),
                        Optional.empty());
                assertReadSelectedPositions(field, reader, IntStream.range(0, rowCount).boxed().toList(), randomPositions(random, rowCount));

                reader = (FlatColumnReader<?>) createColumnReader(field);
                reader.setPageReader(createPageReaderOfRows(field), Optional.of(new FilteredRowRanges(PAGE_FILTERING_ROW_RANGES)));
                assertReadSelectedPositions(field, reader, rowsInRanges, randomPositions(random, rowsInRanges.size()));
            }
        }
    }

    private static int[] randomPositions(Random random, int rowCount)
    {
        return random.ints(rowCount, 0, rowCount)
                .distinct()
                .limit(random.nextInt(rowCount + 1))
                .sorted()
                .toArray();
    }

    private static void assertReadSelectedPositions(PrimitiveField field, FlatColumnReader<?> reader, List<Integer> rows, int[] positions)
    {
        reader.prepareNextRead(rows.size());
        Block selected = reader.readPrimitive(positions, 0, positions.length).getBlock();
        assertThat(nullableIntValues(selected)).isEqualTo(expectedValues(field, Arrays.stream(positions).mapToObj(rows::get).toList()));
    }

    private static PageReader getSimplePageReaderMock(ParquetEncoding encoding)
            throws IOException
    {
        ValuesWriter writer = getValuesWriter(PLAIN, INT32, OptionalInt.empty());
        writer.writeInteger(42);
        byte[] valueBytes = writer.getBytes().toByteArray();
        List<DataPage> pages = ImmutableList.of(new DataPageV1(
                Slices.wrappedBuffer(valueBytes),
                1,
                valueBytes.length,
                OptionalLong.empty(),
                encoding,
                encoding,
                PLAIN,
                0));
        return new PageReader(new ParquetDataSourceId("test"), UNCOMPRESSED, pages.iterator(), false, false, Optional.empty(), -1, -1);
    }

    private static DataPage createPlainDataPage(int... values)
            throws IOException
    {
        ValuesWriter writer = getValuesWriter(PLAIN, INT32, OptionalInt.empty());
        for (int value : values) {
            writer.writeInteger(value);
        }
        byte[] valueBytes = writer.getBytes().toByteArray();
        return new DataPageV1(
                Slices.wrappedBuffer(valueBytes),
                values.length,
                valueBytes.length,
                OptionalLong.empty(),
                RLE,
                RLE,
                PLAIN,
                0);
    }

    private DataPage createNullablePage(Integer... values)
            throws IOException
    {
        ValuesWriter writer = getValuesWriter(PLAIN, INT32, OptionalInt.empty());
        boolean[] isNull = new boolean[values.length];
        for (int index = 0; index < values.length; index++) {
            if (values[index] == null) {
                isNull[index] = true;
            }
            else {
                writer.writeInteger(values[index]);
            }
        }
        return createNullableDataPage(V1, writer, OPTIONAL_FIELD, isNull);
    }

    private static PageReader getPlainPageReaderMock(DataPage... pages)
    {
        return new PageReader(new ParquetDataSourceId("test"), UNCOMPRESSED, ImmutableList.copyOf(pages).iterator(), false, false, Optional.empty(), -1, -1);
    }

    private static List<Integer> intValues(Block block)
    {
        ImmutableList.Builder<Integer> values = ImmutableList.builder();
        for (int position = 0; position < block.getPositionCount(); position++) {
            values.add(INTEGER.getInt(block, position));
        }
        return values.build();
    }

    private static List<Integer> nullableIntValues(Block block)
    {
        List<Integer> values = new ArrayList<>(block.getPositionCount());
        for (int position = 0; position < block.getPositionCount(); position++) {
            values.add(block.isNull(position) ? null : INTEGER.getInt(block, position));
        }
        return values;
    }

    private static PageReader getNullOnlyPageReaderMock()
            throws IOException
    {
        RunLengthBitPackingHybridValuesWriter nullsWriter = new RunLengthBitPackingHybridValuesWriter(1, 1, 1, HeapByteBufferAllocator.getInstance());
        nullsWriter.writeInteger(0);
        byte[] nullBytes = nullsWriter.getBytes().toByteArray();
        List<DataPage> pages = ImmutableList.of(new DataPageV1(
                Slices.wrappedBuffer(nullBytes),
                1,
                nullBytes.length,
                OptionalLong.empty(),
                RLE,
                RLE,
                PLAIN,
                0));
        return new PageReader(new ParquetDataSourceId("test"), UNCOMPRESSED, pages.iterator(), false, false, Optional.empty(), -1, -1);
    }
}
