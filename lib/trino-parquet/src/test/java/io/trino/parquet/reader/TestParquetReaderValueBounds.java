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
import io.trino.parquet.Column;
import io.trino.parquet.ParquetDataSource;
import io.trino.parquet.ParquetReaderOptions;
import io.trino.parquet.metadata.BlockMetadata;
import io.trino.parquet.metadata.ParquetMetadata;
import io.trino.parquet.metadata.PrunedBlockMetadata;
import io.trino.parquet.writer.ParquetWriterOptions;
import io.trino.spi.Page;
import io.trino.spi.PageBuilder;
import io.trino.spi.block.Block;
import io.trino.spi.block.BlockBuilder;
import io.trino.spi.block.RowBlockBuilder;
import io.trino.spi.connector.SourcePage;
import io.trino.spi.predicate.Domain;
import io.trino.spi.predicate.Range;
import io.trino.spi.predicate.TupleDomain;
import io.trino.spi.predicate.ValueSet;
import io.trino.spi.type.RowType;
import io.trino.spi.type.Type;
import org.apache.parquet.io.GroupColumnIO;
import org.apache.parquet.io.MessageColumnIO;
import org.apache.parquet.schema.LogicalTypeAnnotation;
import org.apache.parquet.schema.MessageType;
import org.apache.parquet.schema.Types;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.util.List;
import java.util.Optional;
import java.util.OptionalLong;

import static io.airlift.slice.Slices.utf8Slice;
import static io.trino.memory.context.AggregatedMemoryContext.newSimpleAggregatedMemoryContext;
import static io.trino.parquet.ParquetTestUtils.createParquetReader;
import static io.trino.parquet.ParquetTestUtils.writeParquetFile;
import static io.trino.parquet.ParquetTypeUtils.constructField;
import static io.trino.parquet.ParquetTypeUtils.getColumnIO;
import static io.trino.parquet.ParquetTypeUtils.getDescriptors;
import static io.trino.parquet.ParquetTypeUtils.lookupColumnByName;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.DateType.DATE;
import static io.trino.spi.type.DoubleType.DOUBLE;
import static io.trino.spi.type.IntegerType.INTEGER;
import static io.trino.spi.type.RowType.field;
import static io.trino.spi.type.RowType.rowType;
import static io.trino.spi.type.TypeUtils.readNativeValue;
import static io.trino.spi.type.VarcharType.VARCHAR;
import static org.apache.parquet.schema.PrimitiveType.PrimitiveTypeName.INT32;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.joda.time.DateTimeZone.UTC;

public class TestParquetReaderValueBounds
{
    private static final int ROW_COUNT = 5_000;
    private static final int ROW_GROUP_ROWS = 1_000;

    private static final int ASCENDING = 0;
    private static final int DESCENDING = 1;
    private static final int DAY = 2;
    private static final int NULLABLE = 3;
    private static final int ONLY_NULL = 4;
    private static final int FLOATING = 5;
    private static final int TEXT = 6;
    private static final int WIDENED = 7;

    private static final List<String> COLUMN_NAMES = ImmutableList.of("ascending", "descending", "day", "nullable", "only_null", "floating", "text", "widened");
    private static final List<Type> WRITER_TYPES = ImmutableList.of(BIGINT, INTEGER, DATE, BIGINT, BIGINT, DOUBLE, VARCHAR, INTEGER);
    private static final List<Type> READER_TYPES = ImmutableList.of(BIGINT, INTEGER, DATE, BIGINT, BIGINT, DOUBLE, VARCHAR, BIGINT);

    @Test
    public void testValueBounds()
            throws IOException
    {
        Slice file = writeTestFile();
        ParquetDataSource dataSource = new TestingParquetDataSource(file, ParquetReaderOptions.defaultOptions());
        ParquetMetadata parquetMetadata = MetadataReader.readFooter(dataSource, Optional.empty());
        List<BlockMetadata> rowGroups = parquetMetadata.getBlocks();
        assertThat(rowGroups).hasSizeGreaterThan(1);

        try (ParquetReader reader = createParquetReader(dataSource, parquetMetadata, READER_TYPES, COLUMN_NAMES)) {
            int rowGroup = 0;
            long rowGroupStart = 0;
            long row = 0;
            Domain previousBounds = null;
            for (SourcePage page = reader.nextPage(); page != null; page = reader.nextPage()) {
                if (row == rowGroupStart + rowGroups.get(rowGroup).rowCount()) {
                    rowGroupStart = row;
                    rowGroup++;
                    previousBounds = null;
                }
                long first = rowGroupStart;
                long last = rowGroupStart + rowGroups.get(rowGroup).rowCount() - 1;
                // a page never crosses a row group
                assertThat(row + page.getPositionCount() - 1).isLessThanOrEqualTo(last);

                assertThat(page.getValueBounds(ASCENDING)).contains(notNull(Range.range(BIGINT, first, true, last, true)));
                assertThat(page.getValueBounds(DESCENDING)).contains(notNull(Range.range(INTEGER, -last, true, -first, true)));
                assertThat(page.getValueBounds(DAY)).contains(notNull(Range.range(DATE, first / 10, true, last / 10, true)));
                assertThat(page.getValueBounds(ONLY_NULL)).contains(Domain.onlyNull(BIGINT));
                // INT32 column widened to BIGINT
                assertThat(page.getValueBounds(WIDENED)).contains(notNull(Range.range(BIGINT, first, true, last, true)));

                // the reader only reports integer and date columns
                assertThat(page.getValueBounds(FLOATING)).isEmpty();
                assertThat(page.getValueBounds(TEXT)).isEmpty();

                long firstNonNull = first % 7 == 0 ? first + 1 : first;
                long lastNonNull = last % 7 == 0 ? last - 1 : last;
                Domain expectedNullable = Domain.create(ValueSet.ofRanges(Range.range(BIGINT, firstNonNull * 3, true, lastNonNull * 3, true)), true);
                Domain nullableBounds = page.getValueBounds(NULLABLE).orElseThrow();
                assertThat(nullableBounds).isEqualTo(expectedNullable);

                // querying bounds must not load or decode column data
                assertThat(page.getSizeInBytes()).isZero();

                Block nullable = page.getBlock(NULLABLE);
                for (int position = 0; position < page.getPositionCount(); position++) {
                    assertThat(nullableBounds.includesNullableValue(readNativeValue(BIGINT, nullable, position))).isTrue();
                }

                // pages of one row group share the instance, as consumers cache their decision by identity
                Domain bounds = page.getValueBounds(ASCENDING).orElseThrow();
                assertThat(page.getValueBounds(ASCENDING).orElseThrow()).isSameAs(bounds);
                if (previousBounds != null) {
                    assertThat(bounds).isSameAs(previousBounds);
                }
                previousBounds = bounds;

                row += page.getPositionCount();
            }
            assertThat(row).isEqualTo(ROW_COUNT);
            assertThat(rowGroup).isEqualTo(rowGroups.size() - 1);
        }
    }

    @Test
    public void testIgnoreStatisticsReportsNoBounds()
            throws IOException
    {
        Slice file = writeTestFile();
        ParquetReaderOptions options = ParquetReaderOptions.builder()
                .withIgnoreStatistics(true)
                .build();
        ParquetDataSource dataSource = new TestingParquetDataSource(file, options);
        ParquetMetadata parquetMetadata = MetadataReader.readFooter(dataSource, Optional.empty());

        try (ParquetReader reader = createParquetReader(dataSource, parquetMetadata, options, newSimpleAggregatedMemoryContext(), READER_TYPES, COLUMN_NAMES, TupleDomain.all())) {
            SourcePage page = reader.nextPage();
            assertThat(page).isNotNull();
            for (int channel = 0; channel < READER_TYPES.size(); channel++) {
                assertThat(page.getValueBounds(channel)).isEmpty();
            }
        }
    }

    @Test
    public void testNestedColumnAndRowNumber()
            throws IOException
    {
        RowType nestedType = rowType(field("leaf", BIGINT));
        PageBuilder nestedPageBuilder = new PageBuilder(ImmutableList.of(BIGINT, nestedType));
        for (int row = 0; row < 100; row++) {
            nestedPageBuilder.declarePosition();
            BIGINT.writeLong(nestedPageBuilder.getBlockBuilder(0), row);
            RowBlockBuilder rowBuilder = (RowBlockBuilder) nestedPageBuilder.getBlockBuilder(1);
            long leafValue = row * 10L;
            rowBuilder.buildEntry(fieldBuilders -> BIGINT.writeLong(fieldBuilders.getFirst(), leafValue));
        }
        Slice nestedFile = writeParquetFile(
                ParquetWriterOptions.builder().build(),
                ImmutableList.of(BIGINT, nestedType),
                ImmutableList.of("top", "nested"),
                ImmutableList.of(nestedPageBuilder.build()));
        ParquetDataSource nestedSource = new TestingParquetDataSource(nestedFile, ParquetReaderOptions.defaultOptions());
        ParquetMetadata nestedMetadata = MetadataReader.readFooter(nestedSource, Optional.empty());
        MessageType nestedSchema = nestedMetadata.getFileMetaData().getSchema();
        MessageColumnIO columnIO = getColumnIO(nestedSchema, nestedSchema);
        GroupColumnIO nestedColumnIO = (GroupColumnIO) lookupColumnByName(columnIO, "nested");
        List<Column> columns = ImmutableList.of(
                new Column("top", constructField(nestedSource.getId(), BIGINT, lookupColumnByName(columnIO, "top")).orElseThrow()),
                new Column("nested", constructField(nestedSource.getId(), BIGINT, nestedColumnIO.getChild("leaf")).orElseThrow()));
        List<RowGroupInfo> rowGroups = ImmutableList.of(new RowGroupInfo(
                PrunedBlockMetadata.createPrunedColumnsMetadata(
                        nestedMetadata.getBlocks().getFirst(),
                        nestedSource.getId(),
                        getDescriptors(nestedSchema, nestedSchema)),
                0,
                Optional.empty()));

        try (ParquetReader reader = new ParquetReader(
                Optional.ofNullable(nestedMetadata.getFileMetaData().getCreatedBy()),
                columns,
                true,
                rowGroups,
                nestedSource,
                UTC,
                newSimpleAggregatedMemoryContext(),
                ParquetReaderOptions.defaultOptions(),
                RuntimeException::new,
                ImmutableList.of(),
                Optional.empty(),
                Optional.empty(),
                OptionalLong.empty())) {
            SourcePage page = reader.nextPage();
            assertThat(page).isNotNull();
            assertThat(page.getValueBounds(0)).contains(notNull(Range.range(BIGINT, 0L, true, 99L, true)));
            // projected nested primitive leaf has path length > 1
            assertThat(page.getValueBounds(1)).isEmpty();
            // appended row number channel has no bounds
            assertThat(page.getValueBounds(2)).isEmpty();
            assertThatThrownBy(() -> page.getValueBounds(3))
                    .isInstanceOf(IndexOutOfBoundsException.class);
        }
    }

    @Test
    public void testUnsignedInt()
            throws IOException
    {
        // unsigned integer logical type annotation is not reported
        MessageType unsignedSchema = new MessageType(
                "trino_schema",
                Types.optional(INT32).as(LogicalTypeAnnotation.intType(32, false)).named("unsigned_col"));
        BlockBuilder unsignedBuilder = INTEGER.createBlockBuilder(null, 100);
        for (int row = 0; row < 100; row++) {
            INTEGER.writeLong(unsignedBuilder, row);
        }
        Slice unsignedFile = writeParquetFile(
                ParquetWriterOptions.builder().build(),
                unsignedSchema,
                ImmutableMap.of(ImmutableList.of("unsigned_col"), INTEGER),
                ImmutableList.of(new Page(unsignedBuilder.build())));
        ParquetDataSource unsignedSource = new TestingParquetDataSource(unsignedFile, ParquetReaderOptions.defaultOptions());
        ParquetMetadata unsignedMetadata = MetadataReader.readFooter(unsignedSource, Optional.empty());
        try (ParquetReader reader = createParquetReader(unsignedSource, unsignedMetadata, ImmutableList.of(BIGINT), ImmutableList.of("unsigned_col"))) {
            SourcePage page = reader.nextPage();
            assertThat(page).isNotNull();
            assertThat(page.getValueBounds(0)).isEmpty();
        }
    }

    private static Slice writeTestFile()
            throws IOException
    {
        return writeParquetFile(
                ParquetWriterOptions.builder()
                        .setMaxRowGroupRowCount(ROW_GROUP_ROWS)
                        .build(),
                WRITER_TYPES,
                COLUMN_NAMES,
                ImmutableList.of(createPage()));
    }

    private static Domain notNull(Range range)
    {
        return Domain.create(ValueSet.ofRanges(range), false);
    }

    private static Page createPage()
    {
        PageBuilder pageBuilder = new PageBuilder(WRITER_TYPES);
        for (int row = 0; row < ROW_COUNT; row++) {
            pageBuilder.declarePosition();
            BIGINT.writeLong(pageBuilder.getBlockBuilder(ASCENDING), row);
            INTEGER.writeLong(pageBuilder.getBlockBuilder(DESCENDING), -row);
            DATE.writeLong(pageBuilder.getBlockBuilder(DAY), row / 10);
            if (row % 7 == 0) {
                pageBuilder.getBlockBuilder(NULLABLE).appendNull();
            }
            else {
                BIGINT.writeLong(pageBuilder.getBlockBuilder(NULLABLE), row * 3L);
            }
            pageBuilder.getBlockBuilder(ONLY_NULL).appendNull();
            DOUBLE.writeDouble(pageBuilder.getBlockBuilder(FLOATING), row / 2.0);
            VARCHAR.writeSlice(pageBuilder.getBlockBuilder(TEXT), utf8Slice("value " + row));
            INTEGER.writeLong(pageBuilder.getBlockBuilder(WIDENED), row);
        }
        return pageBuilder.build();
    }
}
