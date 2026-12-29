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

import io.trino.parquet.DataPage;
import io.trino.parquet.DataPageV1;
import io.trino.parquet.DataPageV2;
import io.trino.parquet.DictionaryPage;
import io.trino.parquet.ParquetReaderOptions;
import io.trino.parquet.PresenceField;
import io.trino.parquet.PrimitiveField;
import io.trino.parquet.reader.FilteredRowRanges.RowRange;
import io.trino.parquet.reader.TestingColumnReader.DataPageVersion;
import jakarta.annotation.Nullable;
import org.apache.parquet.column.ColumnDescriptor;
import org.apache.parquet.column.values.ValuesWriter;
import org.apache.parquet.column.values.dictionary.DictionaryValuesWriter;
import org.apache.parquet.internal.column.columnindex.OffsetIndex;
import org.apache.parquet.internal.column.columnindex.OffsetIndexBuilder;
import org.apache.parquet.schema.PrimitiveType;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import java.io.IOException;
import java.util.List;
import java.util.Optional;
import java.util.OptionalInt;
import java.util.OptionalLong;
import java.util.function.Supplier;

import static io.trino.memory.context.AggregatedMemoryContext.newSimpleAggregatedMemoryContext;
import static io.trino.parquet.ParquetEncoding.PLAIN;
import static io.trino.parquet.ParquetEncoding.RLE_DICTIONARY;
import static io.trino.parquet.reader.AbstractColumnReaderTest.createDataPage;
import static io.trino.parquet.reader.AbstractColumnReaderTest.getPageReaderMock;
import static io.trino.parquet.reader.TestingColumnReader.getDictionaryPage;
import static io.trino.parquet.reader.TestingRowRanges.toRowRanges;
import static io.trino.parquet.reader.TestingValuesWriters.getValuesWriter;
import static io.trino.spi.type.IntegerType.INTEGER;
import static org.apache.parquet.schema.PrimitiveType.PrimitiveTypeName.INT32;
import static org.apache.parquet.schema.Type.Repetition.OPTIONAL;
import static org.apache.parquet.schema.Type.Repetition.REQUIRED;
import static org.assertj.core.api.Assertions.assertThat;
import static org.joda.time.DateTimeZone.UTC;

class TestLevelsOnlyColumnReader
{
    @ParameterizedTest
    @EnumSource(DataPageVersion.class)
    void testRepeatedRowAcrossTwoDataPages(DataPageVersion version)
            throws IOException
    {
        PrimitiveField field = createField(false, 1, 2);
        ValuesWriter writer = getValuesWriter(PLAIN, INT32, OptionalInt.empty());
        writer.writeInteger(10);
        DataPage page1 = createDataPage(version, writer, field, new int[] {0, 1}, new int[] {2, 1}, 0);
        writer.writeInteger(20);
        writer.writeInteger(30);
        DataPage page2 = createDataPage(version, writer, field, new int[] {1, 0, 1}, new int[] {2, 0, 2}, 1);

        ColumnLevels actual = assertLevelsMatch(field, List.of(page1, page2), null, Optional.empty(), 2);
        assertThat(actual.definitionLevels()).containsExactly(2, 1, 2, 0, 2);
        assertThat(actual.repetitionLevels()).containsExactly(0, 1, 1, 0, 1);
    }

    @ParameterizedTest
    @EnumSource(DataPageVersion.class)
    void testSkipCrossingPageBoundary(DataPageVersion version)
            throws IOException
    {
        PrimitiveField field = createField(false, 1, 2);
        ValuesWriter writer = getValuesWriter(PLAIN, INT32, OptionalInt.empty());
        writer.writeInteger(1);
        DataPage page1 = createDataPage(version, writer, field, new int[] {0, 1}, new int[] {2, 1}, 0);
        writer.writeInteger(2);
        writer.writeInteger(3);
        DataPage page2 = createDataPage(version, writer, field, new int[] {1, 0, 1}, new int[] {2, 0, 2}, 1);
        writer.writeInteger(4);
        DataPage page3 = createDataPage(version, writer, field, new int[] {1, 0}, new int[] {2, 1}, 2);

        Supplier<OffsetIndex> offsetIndexLoader = () -> {
            OffsetIndexBuilder offsetIndex = OffsetIndexBuilder.getBuilder();
            offsetIndex.add(0, 100, 0);
            offsetIndex.add(100, 100, 1);
            offsetIndex.add(200, 100, 2);
            return offsetIndex.build();
        };

        ColumnReader nestedReader = createNestedReader(field);
        LevelsReader levelsReader = createLevelsReader(field);
        nestedReader.setPageReader(getPageReaderMock(List.of(page1, page2, page3), null, offsetIndexLoader, 3), Optional.empty());
        levelsReader.setPageReader(getPageReaderMock(List.of(page1, page2, page3), null, offsetIndexLoader, 3), Optional.empty());

        nestedReader.prepareNextRead(1);
        nestedReader.prepareNextRead(2);
        levelsReader.prepareNextRead(1);
        levelsReader.prepareNextRead(2);

        ColumnChunk expected = nestedReader.readPrimitive();
        ColumnLevels actual = levelsReader.readLevels();
        assertThat(actual.definitionLevels()).containsExactly(expected.getDefinitionLevels());
        assertThat(actual.repetitionLevels()).containsExactly(expected.getRepetitionLevels());
        assertThat(actual.definitionLevels()).containsExactly(0, 2, 2, 1);
        assertThat(actual.repetitionLevels()).containsExactly(0, 1, 1, 0);
        assertThat(levelsReader.getDataPageReadCount()).isEqualTo(2);
    }

    @ParameterizedTest
    @EnumSource(DataPageVersion.class)
    void testFilteredRowRanges(DataPageVersion version)
            throws IOException
    {
        PrimitiveField field = createField(false, 1, 2);
        ValuesWriter writer = getValuesWriter(PLAIN, INT32, OptionalInt.empty());
        writer.writeInteger(1);
        writer.writeInteger(2);
        DataPage page1 = withFirstRowIndex(createDataPage(version, writer, field, new int[] {0, 1, 0, 0}, new int[] {2, 1, 0, 2}, 0), 0);
        writer.writeInteger(3);
        DataPage page2 = withFirstRowIndex(createDataPage(version, writer, field, new int[] {0, 1, 0}, new int[] {1, 2, 0}, 1), 3);

        FilteredRowRanges rowRanges = new FilteredRowRanges(toRowRanges(
                new RowRange(1, 1),
                new RowRange(3, 4)));

        ColumnLevels actual = assertLevelsMatch(field, List.of(page1, page2), null, Optional.of(rowRanges), 3);
        assertThat(actual.definitionLevels()).containsExactly(0, 1, 2, 0);
        assertThat(actual.repetitionLevels()).containsExactly(0, 0, 1, 0);
    }

    @ParameterizedTest
    @EnumSource(DataPageVersion.class)
    void testDictionaryEncodedColumn(DataPageVersion version)
            throws IOException
    {
        PrimitiveField field = createField(false, 1, 2);
        DictionaryValuesWriter dictionaryWriter = (DictionaryValuesWriter) getValuesWriter(RLE_DICTIONARY, INT32, OptionalInt.empty());
        dictionaryWriter.writeInteger(100);
        dictionaryWriter.writeInteger(200);
        dictionaryWriter.writeInteger(100);
        DataPage page = createDataPage(version, RLE_DICTIONARY, dictionaryWriter, field, new int[] {0, 1, 0, 1}, new int[] {2, 1, 2, 2}, 0);
        DictionaryPage dictionaryPage = getDictionaryPage(dictionaryWriter);

        ColumnLevels actual = assertLevelsMatch(field, List.of(page), dictionaryPage, Optional.empty(), 2);
        assertThat(actual.definitionLevels()).containsExactly(2, 1, 2, 2);
        assertThat(actual.repetitionLevels()).containsExactly(0, 1, 0, 1);
    }

    @ParameterizedTest
    @EnumSource(DataPageVersion.class)
    void testRequiredParentNoDefinitionLevel(DataPageVersion version)
            throws IOException
    {
        PrimitiveField field = createField(true, 0, 0);
        ValuesWriter writer = getValuesWriter(PLAIN, INT32, OptionalInt.empty());
        writer.writeInteger(1);
        writer.writeInteger(2);
        writer.writeInteger(3);
        DataPage page = createDataPage(version, writer, field, new int[0], new int[] {0, 0, 0}, 0);

        ColumnLevels actual = assertLevelsMatch(field, List.of(page), null, Optional.empty(), 3);
        assertThat(actual.definitionLevels()).containsExactly(0, 0, 0);
        assertThat(actual.repetitionLevels()).containsExactly(0, 0, 0);
    }

    @ParameterizedTest
    @EnumSource(DataPageVersion.class)
    void testConsecutivePrepareNextReadSkipsBatches(DataPageVersion version)
            throws IOException
    {
        PrimitiveField field = createField(false, 0, 2);
        ValuesWriter writer = getValuesWriter(PLAIN, INT32, OptionalInt.empty());
        writer.writeInteger(1);
        writer.writeInteger(2);
        writer.writeInteger(3);
        DataPage page = createDataPage(version, writer, field, new int[0], new int[] {0, 2, 1, 2, 2, 0}, 0);

        ColumnReader nestedReader = createNestedReader(field);
        LevelsReader levelsReader = createLevelsReader(field);
        nestedReader.setPageReader(getPageReaderMock(List.of(page), null), Optional.empty());
        levelsReader.setPageReader(getPageReaderMock(List.of(page), null), Optional.empty());

        nestedReader.prepareNextRead(2);
        nestedReader.prepareNextRead(2);
        levelsReader.prepareNextRead(2);
        levelsReader.prepareNextRead(2);

        ColumnChunk expected = nestedReader.readPrimitive();
        ColumnLevels actual = levelsReader.readLevels();
        assertThat(actual.definitionLevels()).containsExactly(expected.getDefinitionLevels());
        assertThat(actual.repetitionLevels()).containsExactly(expected.getRepetitionLevels());
        assertThat(actual.definitionLevels()).containsExactly(1, 2);
        assertThat(actual.repetitionLevels()).containsExactly(0, 0);

        nestedReader.prepareNextRead(1);
        levelsReader.prepareNextRead(1);
        ColumnChunk nextExpected = nestedReader.readPrimitive();
        ColumnLevels nextActual = levelsReader.readLevels();
        assertThat(nextActual.definitionLevels()).containsExactly(nextExpected.getDefinitionLevels());
        assertThat(nextActual.repetitionLevels()).containsExactly(nextExpected.getRepetitionLevels());
        assertThat(nextActual.definitionLevels()).containsExactly(2);
        assertThat(nextActual.repetitionLevels()).containsExactly(0);
    }

    @ParameterizedTest
    @EnumSource(DataPageVersion.class)
    void testAllNullParent(DataPageVersion version)
            throws IOException
    {
        PrimitiveField field = createField(false, 0, 2);
        ValuesWriter writer = getValuesWriter(PLAIN, INT32, OptionalInt.empty());
        DataPage page = createDataPage(version, writer, field, new int[0], new int[] {0, 0, 0, 0}, 0);

        ColumnLevels actual = assertLevelsMatch(field, List.of(page), null, Optional.empty(), 4);
        assertThat(actual.definitionLevels()).containsExactly(0, 0, 0, 0);
        assertThat(actual.repetitionLevels()).containsExactly(0, 0, 0, 0);
    }

    private static ColumnLevels assertLevelsMatch(
            PrimitiveField field,
            List<DataPage> pages,
            @Nullable DictionaryPage dictionaryPage,
            Optional<FilteredRowRanges> rowRanges,
            int batchSize)
    {
        ColumnReader nestedReader = createNestedReader(field);
        LevelsReader levelsReader = createLevelsReader(field);

        PageReader nestedPageReader = getPageReaderMock(pages, dictionaryPage);
        PageReader levelsPageReader = getPageReaderMock(pages, dictionaryPage);

        nestedReader.setPageReader(nestedPageReader, rowRanges);
        levelsReader.setPageReader(levelsPageReader, rowRanges);

        nestedReader.prepareNextRead(batchSize);
        levelsReader.prepareNextRead(batchSize);

        ColumnChunk expected = nestedReader.readPrimitive();
        ColumnLevels actual = levelsReader.readLevels();
        assertThat(actual.definitionLevels()).containsExactly(expected.getDefinitionLevels());
        assertThat(actual.repetitionLevels()).containsExactly(expected.getRepetitionLevels());
        return actual;
    }

    private static PrimitiveField createField(boolean required, int maxRepetitionLevel, int maxDefinitionLevel)
    {
        PrimitiveType type = new PrimitiveType(required ? REQUIRED : OPTIONAL, INT32, "leaf");
        ColumnDescriptor descriptor = new ColumnDescriptor(
                // Two path segments force NestedColumnReader instead of FlatColumnReader
                new String[] {"parent", "leaf"},
                type,
                maxRepetitionLevel,
                maxDefinitionLevel);
        return new PrimitiveField(INTEGER, required, descriptor, 1);
    }

    private static ColumnReader createNestedReader(PrimitiveField field)
    {
        ColumnReaderFactory factory = new ColumnReaderFactory(UTC, ParquetReaderOptions.defaultOptions());
        ColumnReader reader = factory.create(field, newSimpleAggregatedMemoryContext());
        assertThat(reader).isInstanceOf(NestedColumnReader.class);
        return reader;
    }

    private static LevelsReader createLevelsReader(PrimitiveField field)
    {
        ColumnReaderFactory factory = new ColumnReaderFactory(UTC, ParquetReaderOptions.defaultOptions());
        return factory.createLevelsReader(new PresenceField(field.getId(), field.getDescriptor()), newSimpleAggregatedMemoryContext());
    }

    private static DataPage withFirstRowIndex(DataPage page, long firstRowIndex)
    {
        return switch (page) {
            case DataPageV1 v1 -> new DataPageV1(
                    v1.getSlice(),
                    v1.getValueCount(),
                    v1.getUncompressedSize(),
                    OptionalLong.of(firstRowIndex),
                    v1.getRepetitionLevelEncoding(),
                    v1.getDefinitionLevelEncoding(),
                    v1.getValueEncoding(),
                    v1.getPageIndex());
            case DataPageV2 v2 -> new DataPageV2(
                    v2.getRowCount(),
                    v2.getNullCount(),
                    v2.getValueCount(),
                    v2.getRepetitionLevels(),
                    v2.getDefinitionLevels(),
                    v2.getDataEncoding(),
                    v2.getSlice(),
                    v2.getUncompressedSize(),
                    OptionalLong.of(firstRowIndex),
                    v2.getStatistics(),
                    v2.isCompressed(),
                    v2.getPageIndex());
        };
    }
}
