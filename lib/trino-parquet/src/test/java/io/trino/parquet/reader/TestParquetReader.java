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
import com.google.common.collect.ImmutableSet;
import com.google.common.collect.ListMultimap;
import com.google.common.io.Resources;
import com.google.common.util.concurrent.ListenableFuture;
import io.airlift.slice.Slice;
import io.airlift.units.DataSize;
import io.trino.memory.context.AggregatedMemoryContext;
import io.trino.memory.context.MemoryReservationHandler;
import io.trino.parquet.Column;
import io.trino.parquet.DiskRange;
import io.trino.parquet.GroupField;
import io.trino.parquet.ParquetCorruptionException;
import io.trino.parquet.ParquetDataSource;
import io.trino.parquet.ParquetDataSourceId;
import io.trino.parquet.ParquetReaderOptions;
import io.trino.parquet.PresenceField;
import io.trino.parquet.PrimitiveField;
import io.trino.parquet.metadata.BlockMetadata;
import io.trino.parquet.metadata.ColumnChunkMetadata;
import io.trino.parquet.metadata.ParquetMetadata;
import io.trino.parquet.predicate.TupleDomainParquetPredicate;
import io.trino.parquet.writer.ParquetWriterOptions;
import io.trino.plugin.base.metrics.LongCount;
import io.trino.spi.Page;
import io.trino.spi.TrinoException;
import io.trino.spi.block.ArrayBlock;
import io.trino.spi.block.Block;
import io.trino.spi.block.BlockBuilder;
import io.trino.spi.block.DictionaryBlock;
import io.trino.spi.block.LongArrayBlock;
import io.trino.spi.block.MapBlock;
import io.trino.spi.block.RowBlock;
import io.trino.spi.block.VariableWidthBlock;
import io.trino.spi.connector.SourcePage;
import io.trino.spi.metrics.Count;
import io.trino.spi.metrics.Metric;
import io.trino.spi.metrics.Metrics;
import io.trino.spi.predicate.Domain;
import io.trino.spi.predicate.Range;
import io.trino.spi.predicate.TupleDomain;
import io.trino.spi.predicate.ValueSet;
import io.trino.spi.type.ArrayType;
import io.trino.spi.type.BooleanType;
import io.trino.spi.type.DecimalType;
import io.trino.spi.type.LongTimestamp;
import io.trino.spi.type.MapType;
import io.trino.spi.type.RowType;
import io.trino.spi.type.SqlTimestamp;
import io.trino.spi.type.TimestampType;
import io.trino.spi.type.Type;
import io.trino.spi.type.TypeOperators;
import org.apache.parquet.column.ColumnDescriptor;
import org.apache.parquet.column.statistics.IntStatistics;
import org.apache.parquet.example.data.Group;
import org.apache.parquet.example.data.simple.SimpleGroupFactory;
import org.apache.parquet.format.ColumnOrder;
import org.apache.parquet.format.FileMetaData;
import org.apache.parquet.format.IEEE754TotalOrder;
import org.apache.parquet.format.TypeDefinedOrder;
import org.apache.parquet.hadoop.ParquetWriter;
import org.apache.parquet.hadoop.example.ExampleParquetWriter;
import org.apache.parquet.io.LocalOutputFile;
import org.apache.parquet.io.MessageColumnIO;
import org.apache.parquet.schema.MessageType;
import org.apache.parquet.schema.MessageTypeParser;
import org.apache.parquet.schema.PrimitiveType.PrimitiveTypeName;
import org.apache.parquet.schema.Types;
import org.joda.time.DateTimeZone;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.File;
import java.io.IOException;
import java.io.InterruptedIOException;
import java.net.URISyntaxException;
import java.nio.file.Path;
import java.time.Instant;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Future;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.stream.IntStream;
import java.util.stream.LongStream;

import static com.google.common.collect.ImmutableList.toImmutableList;
import static com.google.common.collect.Iterables.getOnlyElement;
import static com.google.common.util.concurrent.Futures.immediateVoidFuture;
import static com.google.common.util.concurrent.Uninterruptibles.awaitUninterruptibly;
import static io.airlift.slice.SizeOf.sizeOf;
import static io.airlift.slice.Slices.utf8Slice;
import static io.airlift.units.DataSize.Unit.KILOBYTE;
import static io.trino.memory.context.AggregatedMemoryContext.newRootAggregatedMemoryContext;
import static io.trino.memory.context.AggregatedMemoryContext.newSimpleAggregatedMemoryContext;
import static io.trino.parquet.AbstractParquetDataSource.PREFETCHED_BYTES_UNUSED;
import static io.trino.parquet.ParquetMetadataConverter.isMinMaxStatsSupported;
import static io.trino.parquet.ParquetTestUtils.createArrayBlock;
import static io.trino.parquet.ParquetTestUtils.createParquetReader;
import static io.trino.parquet.ParquetTestUtils.createRowBlock;
import static io.trino.parquet.ParquetTestUtils.generateInputPages;
import static io.trino.parquet.ParquetTestUtils.writeParquetFile;
import static io.trino.parquet.ParquetTypeUtils.constructField;
import static io.trino.parquet.ParquetTypeUtils.getColumnIO;
import static io.trino.parquet.ParquetTypeUtils.getDescriptors;
import static io.trino.parquet.ParquetTypeUtils.lookupColumnByName;
import static io.trino.parquet.predicate.PredicateUtils.buildPredicate;
import static io.trino.parquet.predicate.PredicateUtils.getFilteredRowGroups;
import static io.trino.parquet.reader.ParquetReader.COLUMN_INDEX_ROWS_FILTERED;
import static io.trino.parquet.reader.ParquetReader.SELECTED_POSITIONS_PUSHDOWNS;
import static io.trino.parquet.reader.ParquetReader.isRowSelectionBeneficial;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.DateType.DATE;
import static io.trino.spi.type.DecimalType.createDecimalType;
import static io.trino.spi.type.DoubleType.DOUBLE;
import static io.trino.spi.type.IntegerType.INTEGER;
import static io.trino.spi.type.RowType.field;
import static io.trino.spi.type.RowType.rowType;
import static io.trino.spi.type.TimestampType.TIMESTAMP_MILLIS;
import static io.trino.spi.type.TimestampType.createTimestampType;
import static io.trino.spi.type.TypeUtils.readNativeValue;
import static io.trino.spi.type.VarcharType.VARCHAR;
import static io.trino.type.JsonType.JSON;
import static java.lang.Math.max;
import static java.lang.Math.min;
import static java.lang.Math.toIntExact;
import static java.util.Collections.singletonList;
import static java.util.concurrent.Executors.newVirtualThreadPerTaskExecutor;
import static java.util.concurrent.TimeUnit.MINUTES;
import static java.util.concurrent.TimeUnit.SECONDS;
import static org.apache.parquet.hadoop.ParquetFileWriter.Mode.OVERWRITE;
import static org.apache.parquet.schema.LogicalTypeAnnotation.TimeUnit.MILLIS;
import static org.apache.parquet.schema.LogicalTypeAnnotation.TimeUnit.NANOS;
import static org.apache.parquet.schema.LogicalTypeAnnotation.intType;
import static org.apache.parquet.schema.LogicalTypeAnnotation.timestampType;
import static org.apache.parquet.schema.PrimitiveType.PrimitiveTypeName.BINARY;
import static org.apache.parquet.schema.PrimitiveType.PrimitiveTypeName.BOOLEAN;
import static org.apache.parquet.schema.PrimitiveType.PrimitiveTypeName.FIXED_LEN_BYTE_ARRAY;
import static org.apache.parquet.schema.PrimitiveType.PrimitiveTypeName.INT32;
import static org.apache.parquet.schema.PrimitiveType.PrimitiveTypeName.INT64;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.joda.time.DateTimeZone.UTC;

public class TestParquetReader
{
    private static final int COVERED_ROW_GROUP_ROWS = 8_192;
    private static final int COVERED_DICTIONARY_SIZE = 1_024;
    private static final int COVERED_VALUE_LENGTH = 64;

    @Test
    public void testSelectedPositionsPushdownHeuristic()
    {
        assertThat(isRowSelectionBeneficial(8_192, 0, 0, 8_192, INT32, false, false, 4, 1)).isTrue();

        // Required fixed-width values use a 5% selectivity limit.
        assertThat(isRowSelectionBeneficial(8_192, 410, 16, 500, INT32, false, false, 4, 1)).isTrue();
        assertThat(isRowSelectionBeneficial(8_192, 411, 16, 500, INT32, false, false, 4, 1)).isFalse();

        // Every value family uses the same locality requirement.
        assertThat(isRowSelectionBeneficial(8_192, 409, 25, 300, INT32, false, false, 4, 1)).isTrue();
        assertThat(isRowSelectionBeneficial(8_192, 409, 26, 300, INT32, false, false, 4, 1)).isFalse();

        // One large skipped range cannot make a fragmented remainder worthwhile.
        assertThat(isRowSelectionBeneficial(8_192, 409, 25, 7_350, INT32, false, false, 4, 1)).isFalse();

        // Boolean row-level skipping requires a selection-aware packed decoder.
        assertThat(isRowSelectionBeneficial(8_192, 409, 16, 500, BOOLEAN, false, false, 1, 1)).isFalse();

        // Nullable fixed-width readers use a 20% limit.
        assertThat(isRowSelectionBeneficial(8_192, 1_638, 16, 500, INT32, false, true, 4, 1)).isTrue();
        assertThat(isRowSelectionBeneficial(8_192, 1_639, 16, 500, INT32, false, true, 4, 1)).isFalse();
        assertThat(isRowSelectionBeneficial(8_192, 1_638, 16, 500, FIXED_LEN_BYTE_ARRAY, false, true, 16, 1)).isTrue();

        // Dictionary indexes share a 10% limit across physical value types.
        assertThat(isRowSelectionBeneficial(8_192, 819, 16, 500, INT32, true, false, 1, 1)).isTrue();
        assertThat(isRowSelectionBeneficial(8_192, 820, 16, 500, INT32, true, false, 1, 1)).isFalse();
        assertThat(isRowSelectionBeneficial(8_192, 819, 16, 500, BINARY, true, false, 1, 1)).isTrue();
        assertThat(isRowSelectionBeneficial(8_192, 819, 16, 500, BINARY, true, true, 1, 1)).isTrue();

        // Plain binary values use a 25% limit independent of value width.
        assertThat(isRowSelectionBeneficial(8_192, 2_048, 16, 400, BINARY, false, false, 256, 50)).isTrue();
        assertThat(isRowSelectionBeneficial(8_192, 2_049, 16, 400, BINARY, false, false, 256, 50)).isFalse();
        assertThat(isRowSelectionBeneficial(8_192, 2_048, 16, 400, BINARY, false, true, 256, 50)).isTrue();

        // Very wide values use row-level decoding only for small projections.
        assertThat(isRowSelectionBeneficial(8_192, 2_048, 16, 400, BINARY, false, false, 1_024, 4)).isTrue();
        assertThat(isRowSelectionBeneficial(8_192, 2_048, 16, 400, BINARY, false, false, 1_024, 5)).isFalse();
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    public void testSelectedPositionsPushdownDisabled(boolean forceSelectedPositionsPushdown)
            throws IOException
    {
        int rowCount = 4_096;
        List<String> columnNames = ImmutableList.of("column");
        List<Type> types = ImmutableList.of(BIGINT);
        ParquetReaderOptions readerOptions = ParquetReaderOptions.builder()
                .withSelectedPositionsPushdownEnabled(false)
                .build();
        ParquetDataSource dataSource = new TestingParquetDataSource(
                writeParquetFile(
                        ParquetWriterOptions.builder().build(),
                        types,
                        columnNames,
                        generateInputPages(types, rowCount, 1)),
                readerOptions);
        ParquetMetadata parquetMetadata = MetadataReader.readFooter(dataSource, Optional.empty());
        try (ParquetReader reader = createParquetReader(
                dataSource,
                parquetMetadata,
                readerOptions,
                newSimpleAggregatedMemoryContext(),
                types,
                columnNames,
                TupleDomain.all(),
                forceSelectedPositionsPushdown)) {
            long firstRow = 0;
            SourcePage page = reader.nextPage();
            while (page.getPositionCount() < 1_024) {
                firstRow += page.getPositionCount();
                page = reader.nextPage();
            }

            int originalPositionCount = page.getPositionCount();
            int[] positions = IntStream.range(400, 440).toArray();
            assertThat(page.trySelectPositions(positions, 0, positions.length)).isFalse();
            assertThat(page.getPositionCount()).isEqualTo(originalPositionCount);
            assertThat(reader.getSelectedPositionsPushdownCount()).isZero();
            assertThat(reader.getMetrics().getMetrics()).containsEntry(SELECTED_POSITIONS_PUSHDOWNS, new LongCount(0));

            page.selectPositions(positions, 0, positions.length);
            assertThat(page.getPositionCount()).isEqualTo(positions.length);
            long pageFirstRow = firstRow;
            assertThat(blockValues(page.getBlock(0))).containsExactlyElementsOf(
                    IntStream.range(400, 440).mapToLong(position -> pageFirstRow + position).boxed().toList());
            assertThat(reader.getSelectedPositionsPushdownCount()).isZero();
            assertThat(reader.getSelectedPositionsFallbackCount()).isOne();
            assertThat(reader.getMetrics().getMetrics()).containsEntry(SELECTED_POSITIONS_PUSHDOWNS, new LongCount(0));
        }
    }

    @Test
    public void testTrySelectPositionsFailureIsTransformed()
            throws IOException
    {
        int rowCount = 4_096;
        List<String> columnNames = ImmutableList.of("payload");
        List<Type> types = ImmutableList.of(VARCHAR);
        BlockBuilder values = VARCHAR.createBlockBuilder(null, rowCount);
        for (int position = 0; position < rowCount; position++) {
            VARCHAR.writeSlice(values, utf8Slice("%08d".formatted(position)));
        }
        Slice parquetFile = writeParquetFile(
                ParquetWriterOptions.builder()
                        .setDictionaryDisabledColumns(ImmutableSet.of("payload"))
                        .setMaxPageSize(DataSize.ofBytes(8_192))
                        .build(),
                types,
                columnNames,
                ImmutableList.of(new Page(values.build())));

        // Verify UncheckedIOException (wrapping ParquetCorruptionException from maxPageReadSize) is unwrapped and transformed
        ParquetReaderOptions corruptionOptions = ParquetReaderOptions.builder()
                .withMaxPageReadSize(DataSize.ofBytes(1))
                .build();
        ParquetMetadata parquetMetadata = MetadataReader.readFooter(
                new TestingParquetDataSource(parquetFile, corruptionOptions),
                Optional.empty());
        assertThat(parquetMetadata.getBlocks().getFirst().columns().getFirst().getEncodingStats().hasDictionaryEncodedPages()).isFalse();

        try (ParquetReader reader = createParquetReader(
                new TestingParquetDataSource(parquetFile, corruptionOptions),
                parquetMetadata,
                corruptionOptions,
                newSimpleAggregatedMemoryContext(),
                types,
                columnNames,
                TupleDomain.all(),
                false,
                UTC,
                exception -> new IllegalStateException("transformed", exception))) {
            SourcePage page = reader.nextPage();
            while (page.getPositionCount() < 1_024) {
                page = reader.nextPage();
            }

            // A single run at the page edge skips ROW pushdown, so the PAGE probe initializes the column reader
            int[] edgeRun = IntStream.range(0, 40).toArray();
            SourcePage failingPage = page;
            assertThatThrownBy(() -> failingPage.trySelectPositions(edgeRun, 0, edgeRun.length))
                    .isInstanceOf(IllegalStateException.class)
                    .hasMessage("transformed")
                    .cause()
                    .isInstanceOf(ParquetCorruptionException.class)
                    .hasMessageContaining("exceeds maximum allowed size");
        }

        // Verify RuntimeException thrown while probing page-filtered pushdown is also transformed
        ParquetReaderOptions defaultOptions = ParquetReaderOptions.defaultOptions();
        ParquetDataSource failingDataSource = new TestingParquetDataSource(parquetFile, defaultOptions)
        {
            @Override
            protected void readInternal(long position, byte[] buffer, int bufferOffset, int bufferLength)
            {
                throw new IllegalArgumentException("synthetic runtime failure");
            }
        };
        try (ParquetReader reader = createParquetReader(
                failingDataSource,
                parquetMetadata,
                defaultOptions,
                newSimpleAggregatedMemoryContext(),
                types,
                columnNames,
                TupleDomain.all(),
                false,
                UTC,
                exception -> new IllegalStateException("transformed", exception))) {
            SourcePage page = reader.nextPage();
            while (page.getPositionCount() < 1_024) {
                page = reader.nextPage();
            }

            int[] edgeRun = IntStream.range(0, 40).toArray();
            SourcePage failingPage = page;
            assertThatThrownBy(() -> failingPage.trySelectPositions(edgeRun, 0, edgeRun.length))
                    .isInstanceOf(IllegalStateException.class)
                    .hasMessage("transformed")
                    .cause()
                    .isInstanceOf(IllegalArgumentException.class)
                    .hasMessage("synthetic runtime failure");
        }
    }

    @Test
    public void testTrySelectPositionsRejectedAfterAcceptedRetainedSizeAccounting()
            throws IOException
    {
        int rowCount = 4_096;
        List<String> columnNames = ImmutableList.of("column");
        List<Type> types = ImmutableList.of(BIGINT);
        BlockBuilder values = BIGINT.createFixedSizeBlockBuilder(rowCount);
        for (int position = 0; position < rowCount; position++) {
            BIGINT.writeLong(values, position);
        }
        ParquetDataSource dataSource = new TestingParquetDataSource(
                writeParquetFile(
                        ParquetWriterOptions.builder()
                                .setMaxPageValueCount(rowCount)
                                .build(),
                        types,
                        columnNames,
                        ImmutableList.of(new Page(values.build()))),
                ParquetReaderOptions.defaultOptions());
        ParquetMetadata parquetMetadata = MetadataReader.readFooter(dataSource, Optional.empty());
        try (ParquetReader reader = createParquetReader(dataSource, parquetMetadata, newSimpleAggregatedMemoryContext(), types, columnNames)) {
            long firstRow = 0;
            SourcePage page = reader.nextPage();
            while (page.getPositionCount() < 1_024) {
                firstRow += page.getPositionCount();
                page = reader.nextPage();
            }

            int[] firstSelection = IntStream.range(400, 440).toArray();
            assertThat(page.trySelectPositions(firstSelection, 0, firstSelection.length)).isTrue();
            assertRetainedSizeAccounting(page);

            // Second selection is not strictly ascending, so trySelectPositions returns false and clears cached read modes
            int[] rejectedSelection = {2, 1};
            assertThat(page.trySelectPositions(rejectedSelection, 0, rejectedSelection.length)).isFalse();
            assertThat(page.getPositionCount()).isEqualTo(firstSelection.length);
            assertRetainedSizeAccounting(page);

            long pageFirstRow = firstRow;
            assertThat(blockValues(page.getBlock(0))).containsExactlyElementsOf(
                    IntStream.range(400, 440).mapToLong(position -> pageFirstRow + position).boxed().toList());
            assertRetainedSizeAccounting(page);
        }
    }

    private static void assertRetainedSizeAccounting(SourcePage page)
    {
        long[] retainedBytes = {0};
        page.retainedBytesForEachPart((_, bytes) -> retainedBytes[0] += bytes);
        assertThat(retainedBytes[0]).isEqualTo(page.getRetainedSizeInBytes());
    }

    @Test
    public void testColumnReaderMemoryUsage()
            throws IOException
    {
        // Write a file with 100 rows per row-group
        List<String> columnNames = ImmutableList.of("columnA", "columnB");
        List<Type> types = ImmutableList.of(INTEGER, BIGINT);

        ParquetDataSource dataSource = new TestingParquetDataSource(
                writeParquetFile(
                        ParquetWriterOptions.builder()
                                .setMaxBlockSize(DataSize.ofBytes(1000))
                                .build(),
                        types,
                        columnNames,
                        generateInputPages(types, 100, 5)),
                ParquetReaderOptions.defaultOptions());
        ParquetMetadata parquetMetadata = MetadataReader.readFooter(dataSource, Optional.empty());
        assertThat(parquetMetadata.getBlocks().size()).isGreaterThan(1);
        // Verify file has only non-dictionary encodings as dictionary memory usage is already tested in TestFlatColumnReader#testMemoryUsage
        parquetMetadata.getBlocks().forEach(block -> {
            block.columns()
                    .forEach(columnChunkMetaData -> assertThat(columnChunkMetaData.getEncodingStats().hasDictionaryEncodedPages()).isFalse());
            assertThat(block.rowCount()).isEqualTo(100);
        });

        AggregatedMemoryContext memoryContext = newSimpleAggregatedMemoryContext();
        ParquetReader reader = createParquetReader(dataSource, parquetMetadata, memoryContext, types, columnNames);

        SourcePage page = reader.nextPage();
        assertThat(memoryContext.getBytes()).isEqualTo(0);
        page.getBlock(0);
        // Memory usage due to reading data and decoding parquet page of 1st block
        long initialMemoryUsage = memoryContext.getBytes();
        assertThat(initialMemoryUsage).isGreaterThan(0);

        // Memory usage due to decoding parquet page of 2nd block
        page.getBlock(1);
        long currentMemoryUsage = memoryContext.getBytes();
        assertThat(currentMemoryUsage).isGreaterThan(initialMemoryUsage);

        // Memory usage does not change until next row group (1 page per row-group)
        long rowGroupRowCount = parquetMetadata.getBlocks().get(0).rowCount();
        int rowsRead = page.getPositionCount();
        while (rowsRead < rowGroupRowCount) {
            rowsRead += reader.nextPage().getPositionCount();
            if (rowsRead <= rowGroupRowCount) {
                assertThat(memoryContext.getBytes()).isEqualTo(currentMemoryUsage);
            }
        }

        // New row-group should release memory from old column readers, while using some memory for data read
        reader.nextPage();
        assertThat(memoryContext.getBytes()).isBetween(1L, currentMemoryUsage - 1);

        reader.close();
        assertThat(memoryContext.getBytes()).isEqualTo(0);
    }

    @Test
    public void testColumnChunksReleasedOnceRead()
            throws IOException
    {
        // One row group with one compressed page per column, whose two column chunks are read as one range
        int rowCount = 100;
        List<String> columnNames = ImmutableList.of("columnA", "columnB");
        List<Type> types = ImmutableList.of(BIGINT, BIGINT);
        ParquetDataSource dataSource = new TestingParquetDataSource(
                writeParquetFile(ParquetWriterOptions.builder().build(), types, columnNames, generateInputPages(types, rowCount, 1)),
                ParquetReaderOptions.defaultOptions());
        ParquetMetadata parquetMetadata = MetadataReader.readFooter(dataSource, Optional.empty());
        List<ColumnChunkMetadata> columnChunks = getOnlyElement(parquetMetadata.getBlocks()).columns();
        long rangeBytes = columnChunks.getLast().getStartingPos() + columnChunks.getLast().getTotalSize() - columnChunks.getFirst().getStartingPos();

        // The memory charged to each kind of context, and the page charge when the range is released
        Map<String, Long> charges = new HashMap<>();
        AtomicLong pageChargeAtRelease = new AtomicLong(-1);
        AggregatedMemoryContext memoryContext = newRootAggregatedMemoryContext(new MemoryReservationHandler()
        {
            @Override
            public ListenableFuture<Void> reserveMemory(String allocationTag, long delta)
            {
                if (allocationTag.equals("ReferenceCountedReader") && delta < 0) {
                    pageChargeAtRelease.set(charges.getOrDefault(ColumnReader.class.getSimpleName(), 0L));
                }
                charges.merge(allocationTag, delta, Long::sum);
                return immediateVoidFuture();
            }

            @Override
            public boolean tryReserveMemory(String allocationTag, long delta)
            {
                reserveMemory(allocationTag, delta);
                return true;
            }
        }, 0);

        try (ParquetReader reader = createParquetReader(dataSource, parquetMetadata, memoryContext, types, columnNames)) {
            SourcePage page = reader.nextPage();
            // The first batch ends before the row group does
            assertThat(page.getPositionCount()).isLessThan(rowCount);

            // The range stays while the second column is still to be read from it
            page.getBlock(0);
            assertThat(charges).containsEntry("ReferenceCountedReader", rangeBytes);

            // Once both columns have read and charged their only page, the range is released before the row group ends
            page.getBlock(1);
            assertThat(charges).containsEntry("ReferenceCountedReader", 0L);
            // Both pages are charged before the range is released
            assertThat(pageChargeAtRelease.get()).isPositive().isEqualTo(charges.get(ColumnReader.class.getSimpleName()));
        }
    }

    @Test
    public void testDecodingContinuesDuringPrefetch()
            throws Exception
    {
        PrefetchTestFile file = createPrefetchTestFile(5_000, 5_000);
        ColumnChunkMetadata key = file.columnChunk(0, 0);
        // The first page must fit before the prefetch threshold at a quarter of the buffer.
        int bufferSize = 8 * 1024;
        ParquetReaderOptions options = file.prefetchOptions(DataSize.ofBytes(bufferSize));
        try (BlockingParquetDataSource dataSource = new BlockingParquetDataSource(file.data(), options);
                ParquetReader reader = file.createReader(dataSource, options, newSimpleAggregatedMemoryContext(), 1, TupleDomain.all())) {
            // a few rows do not tell whether more than the first buffer is needed
            List<Long> values = new ArrayList<>(blockValues(reader.nextPage().getBlock(0)));
            assertThat(dataSource.getPrefetchCount()).isZero();
            // the first buffer has more rows than these batches
            while (dataSource.getPrefetchCount() == 0) {
                values.addAll(blockValues(reader.nextPage().getBlock(0)));
            }
            DiskRange firstBuffer = new DiskRange(key.getStartingPos(), bufferSize);
            DiskRange secondBuffer = new DiskRange(key.getStartingPos() + bufferSize, bufferSize);
            assertThat(dataSource.getDirectReads()).containsExactly(firstBuffer);
            assertThat(dataSource.awaitStartedPrefetches(1)).containsExactly(secondBuffer);
            assertThat(dataSource.getRunningPrefetches()).isEqualTo(1);

            dataSource.unblockPrefetches();
            for (SourcePage page = reader.nextPage(); page != null; page = reader.nextPage()) {
                values.addAll(blockValues(page.getBlock(0)));
            }
            assertThat(values).containsExactlyElementsOf(LongStream.range(0, 5_000).boxed().toList());
            assertThat(dataSource.getDirectReads()).containsExactly(firstBuffer);
            assertThat(dataSource.getReadBytes()).isEqualTo(key.getTotalSize());
        }
    }

    @Test
    public void testRemainingColumnsPrefetchedForSelectedRows()
            throws Exception
    {
        PrefetchTestFile file = createPrefetchTestFile(1_000, 1_000);
        // every column chunk is one read
        ParquetReaderOptions options = file.prefetchOptions(file.maxColumnChunkSize());
        try (BlockingParquetDataSource dataSource = new BlockingParquetDataSource(file.data(), options);
                ParquetReader reader = file.createReader(dataSource, options, newSimpleAggregatedMemoryContext(), 3, TupleDomain.all())) {
            // removing deleted rows does not tell which columns are needed
            reader.nextPage();
            SourcePage page = reader.nextPage();
            page.selectPositions(new int[] {1}, 0, 1);
            // the filter removes every row
            page.getBlock(0);
            page.trySelectPositions(new int[0], 0, 0);
            assertThat(dataSource.getPrefetchCount()).isZero();
        }

        // the filter keeps the only row of the first page, or one of the two rows of the second page
        for (int[] positions : new int[][] {{0}, {1}}) {
            try (BlockingParquetDataSource dataSource = new BlockingParquetDataSource(file.data(), options);
                    ParquetReader reader = file.createReader(dataSource, options, newSimpleAggregatedMemoryContext(), 3, TupleDomain.all())) {
                SourcePage page = reader.nextPage();
                if (positions[0] == 1) {
                    page = reader.nextPage();
                }
                List<Long> keys = blockValues(page.getBlock(0));
                // the remaining columns are needed even when the selection is not applied
                assertThat(page.trySelectPositions(positions, 0, 1)).isFalse();
                // both fields of the row column are read
                assertThat(dataSource.awaitStartedPrefetches(3)).containsExactly(file.columnRange(0, 1), file.columnRange(0, 2), file.columnRange(0, 3));
                assertThat(dataSource.getRunningPrefetches()).isEqualTo(3);

                dataSource.unblockPrefetches();
                assertThat(blockValues(page.getBlock(1))).isEqualTo(keys.stream().map(TestParquetReader::scramble).toList());
                page.getBlock(2);
                assertThat(dataSource.getDirectReads()).containsExactly(file.columnRange(0, 0));
            }
        }
    }

    @Test
    public void testNextRowGroupPrefetched()
            throws Exception
    {
        PrefetchTestFile file = createPrefetchTestFile(3_000, 1_000);
        ParquetReaderOptions options = file.prefetchOptions(file.maxColumnChunkSize());
        // matches no row of the second row group
        TupleDomain<String> predicate = TupleDomain.withColumnDomains(ImmutableMap.of(
                "key", Domain.create(ValueSet.ofRanges(Range.lessThan(BIGINT, 1_000L), Range.greaterThanOrEqual(BIGINT, 2_000L)), false)));
        try (BlockingParquetDataSource dataSource = new BlockingParquetDataSource(file.data(), options);
                ParquetReader reader = file.createReader(dataSource, options, newSimpleAggregatedMemoryContext(), 3, predicate)) {
            SourcePage page = reader.nextPage();
            page.getBlock(0);
            page.getBlock(1);
            int rowCount = page.getPositionCount();
            while (rowCount < 500) {
                assertThat(dataSource.getPrefetchCount()).isZero();
                rowCount += reader.nextPage().getPositionCount();
            }

            // the columns used in the first row group are prefetched from the third one, while the first one is still being read
            page = reader.nextPage();
            assertThat(dataSource.awaitStartedPrefetches(2)).containsExactly(file.columnRange(2, 0), file.columnRange(2, 1));
            assertThat(blockValues(page.getBlock(0))).startsWith((long) rowCount);
            assertThat(dataSource.getPrefetchCount()).isEqualTo(2);
        }

        // the next row group may use half of the maximum size, which is taken by the unread row column of the first row group
        DataSize rowColumnSize = DataSize.ofBytes(file.columnRange(0, 2).length() + file.columnRange(0, 3).length());
        ParquetReaderOptions limitedOptions = ParquetReaderOptions.builder(options)
                .withMaxPrefetchSize(DataSize.ofBytes(2 * rowColumnSize.toBytes()))
                .withMaxReadBlockRowCount(100)
                .build();
        try (BlockingParquetDataSource dataSource = new BlockingParquetDataSource(file.data(), limitedOptions);
                ParquetReader reader = file.createReader(dataSource, limitedOptions, newSimpleAggregatedMemoryContext(), 3, predicate)) {
            SourcePage page = reader.nextPage();
            page.getBlock(0);
            page.getBlock(1);
            page.trySelectPositions(new int[] {0}, 0, 1);
            assertThat(dataSource.awaitStartedPrefetches(2)).containsExactly(file.columnRange(0, 2), file.columnRange(0, 3));
            int rowCount = page.getPositionCount();
            while (rowCount < 700) {
                page = reader.nextPage();
                rowCount += page.getPositionCount();
            }
            assertThat(dataSource.getPrefetchCount()).isEqualTo(2);

            // the refused columns of the third row group are prefetched as soon as there is space
            dataSource.unblockPrefetches();
            page.getBlock(2);
            reader.nextPage();
            assertThat(dataSource.awaitStartedPrefetches(2)).containsExactly(file.columnRange(2, 0), file.columnRange(2, 1));
        }
    }

    @Test
    public void testNextRowGroupPrefetchedBesideUnfinishedColumn()
            throws Exception
    {
        PrefetchTestFile file = createPrefetchTestFile(2_000, 1_000);
        // the value column is read in three parts, and the smaller key column in two
        DiskRange key = file.columnRange(0, 0);
        DiskRange value = file.columnRange(0, 1);
        long partSize = value.length() / 3 + 1;
        assertThat(key.length()).isBetween(partSize + 1, 2 * partSize);
        ParquetReaderOptions options = ParquetReaderOptions.builder(file.prefetchOptions(DataSize.ofBytes(partSize)))
                .withMaxReadBlockRowCount(100)
                .build();
        try (BlockingParquetDataSource dataSource = new BlockingParquetDataSource(file.data(), options);
                ParquetReader reader = file.createReader(dataSource, options, newSimpleAggregatedMemoryContext(), 2, TupleDomain.all())) {
            dataSource.unblockPrefetches();
            SourcePage page = reader.nextPage();
            // the value column is not read further, so its third part is not needed yet
            page.getBlock(1);
            int rowCount = page.getPositionCount();
            while (rowCount < 700) {
                page.getBlock(0);
                page = reader.nextPage();
                rowCount += page.getPositionCount();
            }
            assertThat(dataSource.awaitStartedPrefetches(3)).containsExactly(
                    new DiskRange(key.offset() + partSize, key.length() - partSize),
                    new DiskRange(value.offset() + partSize, partSize),
                    new DiskRange(file.columnRange(1, 0).offset(), partSize));
            assertThat(dataSource.getPrefetchCount()).isEqualTo(3);
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    public void testPrefetchReadsSameData(boolean filter)
            throws IOException
    {
        PrefetchTestFile file = createPrefetchTestFile(20_000, 4_000);
        // some of the row groups, and some pages of the other ones, match the predicate
        TupleDomain<String> predicate = TupleDomain.withColumnDomains(ImmutableMap.of(
                "key", Domain.create(ValueSet.ofRanges(
                        Range.range(BIGINT, 1_000L, true, 3_000L, true),
                        Range.range(BIGINT, 13_000L, true, 13_500L, true),
                        Range.greaterThan(BIGINT, 15_000L)), false)));
        // column chunks read in parts, in one read each, and together with another one
        long columnChunkSize = file.maxColumnChunkSize().toBytes();
        for (DataSize bufferSize : ImmutableList.of(DataSize.of(2, KILOBYTE), DataSize.ofBytes(columnChunkSize), DataSize.ofBytes(columnChunkSize * 2))) {
            ParquetReaderOptions prefetch = file.prefetchOptions(bufferSize);
            ParquetReaderOptions noPrefetch = ParquetReaderOptions.builder(prefetch).withPrefetchEnabled(false).build();

            BlockingParquetDataSource expectedDataSource = new BlockingParquetDataSource(file.data(), noPrefetch);
            List<Object> expected = readPrefetchTestFile(file, expectedDataSource, noPrefetch, predicate, filter);
            assertThat(expected).isNotEmpty();
            assertThat(expectedDataSource.getPrefetchCount()).isZero();
            assertThat(expectedDataSource.getMetrics().getMetrics()).isEmpty();

            BlockingParquetDataSource dataSource = new BlockingParquetDataSource(file.data(), prefetch);
            dataSource.unblockPrefetches();
            assertThat(readPrefetchTestFile(file, dataSource, prefetch, predicate, filter)).isEqualTo(expected);
            assertThat(dataSource.getPrefetchCount()).isPositive();
            if (!filter) {
                // every range is used, so any read outside of the matching row groups and pages shows as additional bytes
                assertThat(dataSource.getReadBytes()).isEqualTo(expectedDataSource.getReadBytes());
                assertThat(dataSource.getMetrics().getMetrics()).containsEntry(PREFETCHED_BYTES_UNUSED, new LongCount(0));
            }
        }
    }

    private static List<Object> readPrefetchTestFile(PrefetchTestFile file, ParquetDataSource dataSource, ParquetReaderOptions options, TupleDomain<String> predicate, boolean filter)
            throws IOException
    {
        List<Object> rows = new ArrayList<>();
        AggregatedMemoryContext memoryContext = newSimpleAggregatedMemoryContext();
        try (ParquetReader reader = file.createReader(dataSource, options, memoryContext, 3, predicate)) {
            for (SourcePage sourcePage = reader.nextPage(); sourcePage != null; sourcePage = reader.nextPage()) {
                if (filter) {
                    List<Long> keys = blockValues(sourcePage.getBlock(0));
                    // keeps some rows, with long gaps
                    int[] positions = IntStream.range(0, keys.size())
                            .filter(position -> keys.get(position) % 1_700 < 3)
                            .toArray();
                    if (!sourcePage.trySelectPositions(positions, 0, positions.length)) {
                        sourcePage.selectPositions(positions, 0, positions.length);
                    }
                    if (positions.length == 0) {
                        continue;
                    }
                }
                Page page = sourcePage.getPage();
                for (int position = 0; position < page.getPositionCount(); position++) {
                    for (int channel = 0; channel < file.types().size(); channel++) {
                        rows.add(file.types().get(channel).getObjectValue(page.getBlock(channel), position));
                    }
                }
            }
        }
        assertThat(memoryContext.getBytes()).isZero();
        return rows;
    }

    @Test
    public void testCloseDuringPrefetch()
            throws Exception
    {
        PrefetchTestFile file = createPrefetchTestFile(1_000, 1_000);
        ParquetReaderOptions options = file.prefetchOptions(file.maxColumnChunkSize());
        CountDownLatch interrupted = new CountDownLatch(1);
        CountDownLatch readCanEnd = new CountDownLatch(1);
        BlockingParquetDataSource dataSource = new BlockingParquetDataSource(file.data(), options)
        {
            @Override
            protected Metrics readPrefetched(long position, byte[] buffer)
                    throws IOException
            {
                try {
                    return super.readPrefetched(position, buffer);
                }
                catch (InterruptedIOException e) {
                    interrupted.countDown();
                    awaitUninterruptibly(readCanEnd);
                    throw e;
                }
            }
        };
        AggregatedMemoryContext memoryContext = newSimpleAggregatedMemoryContext();
        try (dataSource;
                ParquetReader reader = file.createReader(dataSource, options, memoryContext, 2, TupleDomain.all())) {
            SourcePage page = reader.nextPage();
            page.getBlock(0);
            page.trySelectPositions(new int[] {0}, 0, 1);
            assertThat(dataSource.awaitStartedPrefetches(1)).containsExactly(file.columnRange(0, 1));

            try (ExecutorService executor = newVirtualThreadPerTaskExecutor()) {
                Future<?> closed = executor.submit(() -> {
                    reader.close();
                    return null;
                });
                try {
                    assertThat(interrupted.await(30, SECONDS)).isTrue();
                    // the read still uses its buffer, so it is still charged
                    assertThat(memoryContext.getBytes()).isGreaterThanOrEqualTo(file.columnRange(0, 1).length());
                    assertThat(closed.isDone()).isFalse();
                }
                finally {
                    readCanEnd.countDown();
                }
                closed.get(30, SECONDS);
            }
        }
        assertThat(memoryContext.getBytes()).isZero();
    }

    /**
     * Writes a file with the column key, which is the row number, and the columns value and row, which has two fields, with values that do not compress well
     */
    private static PrefetchTestFile createPrefetchTestFile(int rowCount, int rowGroupRowCount)
            throws IOException
    {
        List<String> columnNames = ImmutableList.of("key", "value", "row");
        List<Type> types = ImmutableList.of(BIGINT, BIGINT, rowType(field("x", BIGINT), field("y", BIGINT)));
        ImmutableList.Builder<Page> pages = ImmutableList.builder();
        for (int firstRow = 0; firstRow < rowCount; firstRow += rowGroupRowCount) {
            long[] keys = LongStream.range(firstRow, firstRow + rowGroupRowCount).toArray();
            Block[] scrambled = new Block[3];
            for (int i = 0; i < scrambled.length; i++) {
                int factor = i + 1;
                scrambled[i] = new LongArrayBlock(rowGroupRowCount, Optional.empty(), Arrays.stream(keys).map(key -> scramble(key) * factor).toArray());
            }
            pages.add(new Page(
                    new LongArrayBlock(rowGroupRowCount, Optional.empty(), keys),
                    scrambled[0],
                    RowBlock.fromFieldBlocks(rowGroupRowCount, new Block[] {scrambled[1], scrambled[2]})));
        }
        Slice data = writeParquetFile(
                ParquetWriterOptions.builder()
                        .setMaxRowGroupRowCount(rowGroupRowCount)
                        .setMaxPageValueCount(200)
                        .setBatchSize(100)
                        .build(),
                types,
                columnNames,
                pages.build());
        ParquetMetadata metadata = MetadataReader.readFooter(new TestingParquetDataSource(data, ParquetReaderOptions.defaultOptions()), Optional.empty());
        assertThat(metadata.getBlocks()).hasSize(rowCount / rowGroupRowCount);
        return new PrefetchTestFile(data, metadata, types, columnNames);
    }

    private static long scramble(long key)
    {
        return key * 0x9E3779B97F4A7C15L;
    }

    private record PrefetchTestFile(Slice data, ParquetMetadata metadata, List<Type> types, List<String> columnNames)
    {
        public ParquetReader createReader(ParquetDataSource dataSource, ParquetReaderOptions options, AggregatedMemoryContext memoryContext, int columnCount, TupleDomain<String> predicate)
                throws IOException
        {
            return createParquetReader(dataSource, metadata, options, memoryContext, types.subList(0, columnCount), columnNames.subList(0, columnCount), predicate);
        }

        public ParquetReaderOptions prefetchOptions(DataSize maxBufferSize)
        {
            return ParquetReaderOptions.builder()
                    .withMaxBufferSize(maxBufferSize)
                    .withPrefetchEnabled(true)
                    .build();
        }

        public ColumnChunkMetadata columnChunk(int rowGroup, int column)
                throws IOException
        {
            return metadata.getBlocks().get(rowGroup).columns().get(column);
        }

        public DiskRange columnRange(int rowGroup, int column)
                throws IOException
        {
            ColumnChunkMetadata columnChunk = columnChunk(rowGroup, column);
            return new DiskRange(columnChunk.getStartingPos(), columnChunk.getTotalSize());
        }

        public DataSize maxColumnChunkSize()
                throws IOException
        {
            return DataSize.ofBytes(metadata.getBlocks().stream()
                    .flatMap(block -> block.columns().stream())
                    .mapToLong(ColumnChunkMetadata::getTotalSize)
                    .max()
                    .orElseThrow());
        }
    }

    @Test
    public void testEmptyRowRangesWithColumnIndex()
            throws URISyntaxException, IOException
    {
        List<String> columnNames = ImmutableList.of("l_shipdate", "l_commitdate");
        List<Type> types = ImmutableList.of(DATE, DATE);

        ParquetDataSource dataSource = new FileParquetDataSource(
                new File(Resources.getResource("lineitem_sorted_by_shipdate/data.parquet").toURI()),
                ParquetReaderOptions.defaultOptions());
        ParquetMetadata parquetMetadata = MetadataReader.readFooter(dataSource, Optional.empty());
        assertThat(parquetMetadata.getBlocks()).hasSize(2);
        try (ParquetReader reader = createParquetReader(dataSource, parquetMetadata, ParquetReaderOptions.defaultOptions(), newSimpleAggregatedMemoryContext(), types, columnNames, sortedLineitemPageSkippingPredicate())) {
            SourcePage page = reader.nextPage();
            int rowsRead = 0;
            while (page != null) {
                rowsRead += page.getPositionCount();
                page = reader.nextPage();
            }
            assertThat(rowsRead).isEqualTo(2387);
            Map<String, Metric<?>> metrics = reader.getMetrics().getMetrics();
            assertThat(metrics).containsKey(COLUMN_INDEX_ROWS_FILTERED);
            // Column index should filter at least the first row group
            assertThat(((Count<?>) metrics.get(COLUMN_INDEX_ROWS_FILTERED)).getTotal())
                    .isGreaterThanOrEqualTo(parquetMetadata.getBlocks().get(0).rowCount());
        }
    }

    @Test
    public void testLazyBlockReadFailureIsTransformed()
            throws URISyntaxException, IOException
    {
        List<String> columnNames = ImmutableList.of("l_comment");
        List<Type> types = ImmutableList.of(VARCHAR);
        // Page size limit is exceeded by every page, so loading the lazy block fails with ParquetCorruptionException
        ParquetReaderOptions options = ParquetReaderOptions.builder()
                .withMaxPageReadSize(DataSize.ofBytes(1))
                .build();
        File file = new File(Resources.getResource("lineitem_sorted_by_shipdate/data.parquet").toURI());
        ParquetMetadata parquetMetadata = MetadataReader.readFooter(new FileParquetDataSource(file, options), Optional.empty());

        try (ParquetReader reader = createParquetReader(
                new FileParquetDataSource(file, options),
                parquetMetadata,
                options,
                newSimpleAggregatedMemoryContext(),
                types,
                columnNames,
                TupleDomain.all(),
                false,
                UTC,
                exception -> new IllegalStateException("transformed", exception))) {
            SourcePage page = reader.nextPage();
            assertThat(page).isNotNull();
            assertThatThrownBy(() -> page.getBlock(0))
                    .isInstanceOf(IllegalStateException.class)
                    .hasMessage("transformed")
                    .hasCauseInstanceOf(ParquetCorruptionException.class);
        }
    }

    @Test
    public void testRowNumbersWithColumnIndex()
            throws URISyntaxException, IOException
    {
        List<String> columnNames = ImmutableList.of("l_shipdate", "l_commitdate", "l_comment");
        List<Type> types = ImmutableList.of(DATE, DATE, VARCHAR);
        ParquetReaderOptions options = ParquetReaderOptions.defaultOptions();
        File file = new File(Resources.getResource("lineitem_sorted_by_shipdate/data.parquet").toURI());
        ParquetMetadata parquetMetadata = MetadataReader.readFooter(new FileParquetDataSource(file, options), Optional.empty());

        List<Slice> comments = new ArrayList<>();
        try (ParquetReader reader = createParquetReader(new FileParquetDataSource(file, options), parquetMetadata, options, newSimpleAggregatedMemoryContext(), types, columnNames, TupleDomain.all())) {
            for (SourcePage page = reader.nextPage(); page != null; page = reader.nextPage()) {
                Block comment = page.getBlock(2);
                for (int position = 0; position < comment.getPositionCount(); position++) {
                    comments.add(VARCHAR.getSlice(comment, position));
                }
            }
        }

        try (ParquetReader reader = createParquetReaderWithRowNumbers(new FileParquetDataSource(file, options), parquetMetadata, options, types, columnNames, ImmutableList.of(sortedLineitemPageSkippingPredicate()))) {
            int rowsRead = 0;
            for (SourcePage page = reader.nextPage(); page != null; page = reader.nextPage()) {
                rowsRead += page.getPositionCount();
                // Drop the first position twice before loading the row number block
                for (int i = 0; i < 2 && page.getPositionCount() > 1; i++) {
                    int[] positions = IntStream.range(0, page.getPositionCount()).toArray();
                    page.selectPositions(positions, 1, page.getPositionCount() - 1);
                }
                Block comment = page.getBlock(2);
                Block rowNumber = page.getBlock(3);
                for (int position = 0; position < page.getPositionCount(); position++) {
                    assertThat(VARCHAR.getSlice(comment, position)).isEqualTo(comments.get(toIntExact(BIGINT.getLong(rowNumber, position))));
                }
            }
            assertThat(rowsRead).isEqualTo(2387);
            assertThat(reader.getMetrics().getMetrics()).containsKey(COLUMN_INDEX_ROWS_FILTERED);
        }
    }

    @Test
    public void testSelectPositionsOnLoadedBlocks()
            throws IOException
    {
        List<String> columnNames = ImmutableList.of("columna", "columnb");
        List<Type> types = ImmutableList.of(BIGINT, BIGINT);

        // columnA has row number values, columnB has row number * 10
        int rowCount = 100;
        BlockBuilder columnA = BIGINT.createFixedSizeBlockBuilder(rowCount);
        BlockBuilder columnB = BIGINT.createFixedSizeBlockBuilder(rowCount);
        for (int i = 0; i < rowCount; i++) {
            BIGINT.writeLong(columnA, i);
            BIGINT.writeLong(columnB, i * 10L);
        }
        ParquetDataSource dataSource = new TestingParquetDataSource(
                writeParquetFile(
                        ParquetWriterOptions.builder().build(),
                        types,
                        columnNames,
                        ImmutableList.of(new Page(rowCount, columnA.build(), columnB.build()))),
                ParquetReaderOptions.defaultOptions());
        ParquetMetadata parquetMetadata = MetadataReader.readFooter(dataSource, Optional.empty());
        try (ParquetReader reader = createParquetReader(dataSource, parquetMetadata, newSimpleAggregatedMemoryContext(), types, columnNames)) {
            // batch sizes grow from 1, skip to a page with at least 8 positions
            long firstRow = 0;
            SourcePage page = reader.nextPage();
            while (page.getPositionCount() < 8) {
                firstRow += page.getPositionCount();
                page = reader.nextPage();
            }

            page.selectPositions(new int[] {1, 3, 5, 7}, 0, 4);
            assertThat(blockValues(page.getBlock(0))).containsExactly(firstRow + 1, firstRow + 3, firstRow + 5, firstRow + 7);
            assertThat(page.getSizeInBytes()).isEqualTo(page.getBlock(0).getSizeInBytes());

            // select again with positions relative to the previous selection
            page.selectPositions(new int[] {1, 2}, 0, 2);
            assertThat(page.getPositionCount()).isEqualTo(2);
            // columnA was loaded before the second selection, columnB is loaded after it
            assertThat(blockValues(page.getBlock(0))).containsExactly(firstRow + 3, firstRow + 5);
            assertThat(page.getSizeInBytes()).isEqualTo(page.getBlock(0).getSizeInBytes());
            assertThat(blockValues(page.getBlock(1))).containsExactly((firstRow + 3) * 10, (firstRow + 5) * 10);

            SourcePage nextPage = reader.nextPage();
            assertThat(blockValues(nextPage.getBlock(1)))
                    .startsWith((firstRow + 8) * 10, (firstRow + 9) * 10, (firstRow + 10) * 10);
        }
    }

    @Test
    public void testPageIndexNotReadForFullyMatchingRowGroups()
            throws URISyntaxException, IOException
    {
        List<String> columnNames = ImmutableList.of("l_shipdate", "l_commitdate");
        List<Type> types = ImmutableList.of(DATE, DATE);
        ParquetReaderOptions options = ParquetReaderOptions.defaultOptions();
        File file = new File(Resources.getResource("lineitem_sorted_by_shipdate/data.parquet").toURI());
        ParquetMetadata parquetMetadata = MetadataReader.readFooter(
                new FileParquetDataSource(file, options),
                DataSize.ofBytes(8),
                Optional.empty(),
                Optional.empty(),
                Optional.empty());
        assertThat(parquetMetadata.getPrefetchedMetadata()).isEmpty();
        assertThat(parquetMetadata.getBlocks()).hasSize(2);
        long rowCount = parquetMetadata.getBlocks().stream()
                .mapToLong(BlockMetadata::rowCount)
                .sum();

        // Row group statistics prove that every row matches
        TupleDomain<String> allRowsPredicate = TupleDomain.withColumnDomains(ImmutableMap.of(
                "l_shipdate", Domain.create(ValueSet.ofRanges(Range.greaterThan(DATE, LocalDate.of(1900, 1, 1).toEpochDay())), false)));

        ReadSummary unfiltered = readAllPages(file, parquetMetadata, types, columnNames, TupleDomain.all());
        ReadSummary allRows = readAllPages(file, parquetMetadata, types, columnNames, allRowsPredicate);
        assertThat(unfiltered.rows()).isEqualTo(rowCount);
        assertThat(allRows).isEqualTo(unfiltered);

        // The page index is fetched when it can exclude pages
        ReadSummary pageSkipping = readAllPages(file, parquetMetadata, types, columnNames, sortedLineitemPageSkippingPredicate());
        assertThat(pageSkipping.rows()).isEqualTo(2387);
        assertThat(pageSkipping.dataSourceReads()).isGreaterThan(unfiltered.dataSourceReads());
    }

    private static ReadSummary readAllPages(File file, ParquetMetadata parquetMetadata, List<Type> types, List<String> columnNames, TupleDomain<String> predicate)
            throws IOException
    {
        ParquetReaderOptions options = ParquetReaderOptions.defaultOptions();
        AtomicInteger reads = new AtomicInteger();
        ParquetDataSource dataSource = new FileParquetDataSource(file, options)
        {
            @Override
            protected void readInternal(long position, byte[] buffer, int bufferOffset, int bufferLength)
                    throws IOException
            {
                reads.incrementAndGet();
                super.readInternal(position, buffer, bufferOffset, bufferLength);
            }
        };
        long rows = 0;
        try (ParquetReader reader = createParquetReader(dataSource, parquetMetadata, options, newSimpleAggregatedMemoryContext(), types, columnNames, predicate)) {
            for (SourcePage page = reader.nextPage(); page != null; page = reader.nextPage()) {
                // Load every column
                page.getPage();
                rows += page.getPositionCount();
            }
        }
        return new ReadSummary(rows, reads.get());
    }

    private record ReadSummary(long rows, int dataSourceReads) {}

    // The predicate and the sorted file are prepared so that page indexes result in non-overlapping row ranges
    // which eliminate the entire first row group while the second row group still has to be read
    private static TupleDomain<String> sortedLineitemPageSkippingPredicate()
    {
        return TupleDomain.withColumnDomains(
                ImmutableMap.of(
                        "l_shipdate", Domain.multipleValues(DATE, ImmutableList.of(LocalDate.of(1993, 1, 1).toEpochDay(), LocalDate.of(1997, 1, 1).toEpochDay())),
                        "l_commitdate", Domain.create(ValueSet.ofRanges(Range.greaterThan(DATE, LocalDate.of(1995, 1, 1).toEpochDay())), false)));
    }

    @Test
    public void testPageIndexWithDisjuncts()
            throws IOException
    {
        List<Type> types = ImmutableList.of(BIGINT, BIGINT);
        List<String> columnNames = ImmutableList.of("a", "b");
        ParquetReaderOptions options = ParquetReaderOptions.defaultOptions();
        ParquetDataSource source = new TestingParquetDataSource(
                writeParquetFile(
                        ParquetWriterOptions.builder().setMaxPageValueCount(100).setBatchSize(50).build(),
                        types,
                        columnNames,
                        generateInputPages(types, 100, LongStream.range(0, 300).boxed().toList())),
                options);
        ParquetMetadata metadata = MetadataReader.readFooter(source, Optional.empty());
        List<TupleDomain<String>> disjuncts = ImmutableList.of(
                TupleDomain.withColumnDomains(ImmutableMap.of("a", Domain.singleValue(BIGINT, 5L))),
                TupleDomain.withColumnDomains(ImmutableMap.of("b", Domain.singleValue(BIGINT, 250L))));
        try (ParquetReader reader = createParquetReaderWithRowNumbers(source, metadata, options, types, columnNames, disjuncts)) {
            ImmutableList.Builder<Long> values = ImmutableList.builder();
            for (SourcePage page = reader.nextPage(); page != null; page = reader.nextPage()) {
                values.addAll(blockValues(page.getBlock(0)));
            }
            assertThat(values.build()).containsExactlyElementsOf(LongStream.range(0, 300)
                    .filter(value -> value < 100 || value >= 200)
                    .boxed()
                    .toList());
        }

        // Without b in the projection, its disjunct cannot exclude any page.
        try (ParquetReader reader = createParquetReaderWithRowNumbers(source, metadata, options, ImmutableList.of(BIGINT), ImmutableList.of("a"), disjuncts)) {
            long rows = 0;
            for (SourcePage page = reader.nextPage(); page != null; page = reader.nextPage()) {
                rows += page.getPositionCount();
            }
            assertThat(rows).isEqualTo(300);
        }
    }

    private static ParquetReader createParquetReaderWithRowNumbers(
            ParquetDataSource dataSource,
            ParquetMetadata parquetMetadata,
            ParquetReaderOptions options,
            List<Type> types,
            List<String> columnNames,
            List<TupleDomain<String>> disjuncts)
            throws IOException
    {
        MessageType fileSchema = parquetMetadata.getFileMetaData().getSchema();
        MessageColumnIO messageColumnIO = getColumnIO(fileSchema, fileSchema);
        ImmutableList.Builder<Column> columnFields = ImmutableList.builder();
        for (int i = 0; i < types.size(); i++) {
            columnFields.add(new Column(columnNames.get(i), constructField(dataSource.getId(), types.get(i), lookupColumnByName(messageColumnIO, columnNames.get(i))).orElseThrow()));
        }
        Map<List<String>, ColumnDescriptor> descriptorsByPath = getDescriptors(fileSchema, fileSchema);
        List<TupleDomain<ColumnDescriptor>> parquetTupleDomains = disjuncts.stream()
                .map(predicate -> predicate.transformKeys(columnName -> descriptorsByPath.get(ImmutableList.of(columnName))))
                .collect(toImmutableList());
        List<TupleDomainParquetPredicate> parquetPredicates = parquetTupleDomains.stream()
                .map(domain -> buildPredicate(fileSchema, domain, descriptorsByPath, UTC))
                .collect(toImmutableList());
        var memoryContext = newSimpleAggregatedMemoryContext();
        List<RowGroupInfo> rowGroups = getFilteredRowGroups(
                0,
                dataSource.getEstimatedSize(),
                dataSource,
                parquetMetadata,
                parquetTupleDomains,
                parquetPredicates,
                descriptorsByPath,
                UTC,
                1000,
                options,
                memoryContext);
        return new ParquetReader(
                Optional.empty(),
                columnFields.build(),
                true,
                rowGroups,
                dataSource,
                UTC,
                memoryContext,
                options,
                RuntimeException::new,
                parquetPredicates,
                Optional.empty(),
                Optional.empty());
    }

    @Test
    public void testRepeatedSelectionsWithInterleavedColumnLoads()
            throws IOException
    {
        int rowCount = 65_536;
        List<String> columnNames = ImmutableList.of("filter_a", "filter_b", "projected");
        List<Type> types = ImmutableList.of(BIGINT, BIGINT, BIGINT);
        BlockBuilder filterA = BIGINT.createFixedSizeBlockBuilder(rowCount);
        BlockBuilder filterB = BIGINT.createFixedSizeBlockBuilder(rowCount);
        BlockBuilder projected = BIGINT.createFixedSizeBlockBuilder(rowCount);
        for (int position = 0; position < rowCount; position++) {
            BIGINT.writeLong(filterA, position);
            BIGINT.writeLong(filterB, position * 10L);
            BIGINT.writeLong(projected, position * 100L);
        }

        ParquetDataSource dataSource = new TestingParquetDataSource(
                writeParquetFile(
                        ParquetWriterOptions.builder()
                                .setMaxPageValueCount(1_024)
                                .build(),
                        types,
                        columnNames,
                        ImmutableList.of(new Page(rowCount, filterA.build(), filterB.build(), projected.build()))),
                ParquetReaderOptions.defaultOptions());
        ParquetMetadata parquetMetadata = MetadataReader.readFooter(dataSource, Optional.empty());
        try (ParquetReader reader = createParquetReader(
                dataSource,
                parquetMetadata,
                ParquetReaderOptions.defaultOptions(),
                newSimpleAggregatedMemoryContext(),
                types,
                columnNames,
                TupleDomain.all(),
                true)) {
            for (SourcePage page = reader.nextPage(); page != null; page = reader.nextPage()) {
                Block firstFilterBlock = page.getBlock(0);
                int[] firstSelection = IntStream.range(0, page.getPositionCount())
                        .filter(position -> BIGINT.getLong(firstFilterBlock, position) % 512 < 8)
                        .toArray();
                if (firstSelection.length == 0) {
                    continue;
                }
                page.selectPositions(firstSelection, 0, firstSelection.length);

                Block secondFilterBlock = page.getBlock(1);
                int[] secondSelection = IntStream.range(0, page.getPositionCount())
                        .filter(position -> (BIGINT.getLong(secondFilterBlock, position) / 10) % 2 == 0)
                        .toArray();
                if (secondSelection.length == 0) {
                    continue;
                }
                boolean positionsRemoved = secondSelection.length < page.getPositionCount();
                assertThat(page.trySelectPositions(secondSelection, 0, secondSelection.length)).isEqualTo(positionsRemoved);

                Block projectedBlock = page.getBlock(2);
                for (int position = 0; position < page.getPositionCount(); position++) {
                    assertThat(BIGINT.getLong(projectedBlock, position))
                            .isEqualTo(BIGINT.getLong(page.getBlock(0), position) * 100);
                }
            }
        }
    }

    @Test
    public void testUnselectedReadsShareDictionary()
            throws IOException
    {
        int rowCount = 8_192;
        int dictionarySize = 1_024;
        List<Type> types = ImmutableList.of(VARCHAR);
        List<String> columnNames = ImmutableList.of("value");
        BlockBuilder values = VARCHAR.createBlockBuilder(null, rowCount);
        for (int position = 0; position < rowCount; position++) {
            VARCHAR.writeSlice(values, utf8Slice("%04d".formatted(position % dictionarySize) + "x".repeat(60)));
        }
        ParquetDataSource dataSource = new TestingParquetDataSource(
                writeParquetFile(
                        ParquetWriterOptions.builder().setMaxPageValueCount(rowCount).build(),
                        types,
                        columnNames,
                        ImmutableList.of(new Page(values.build()))),
                ParquetReaderOptions.defaultOptions());
        ParquetMetadata parquetMetadata = MetadataReader.readFooter(dataSource, Optional.empty());
        try (ParquetReader reader = createParquetReader(dataSource, parquetMetadata, newSimpleAggregatedMemoryContext(), types, columnNames)) {
            int firstPosition = 0;
            SourcePage page = reader.nextPage();
            while (page.getPositionCount() < 128) {
                firstPosition += page.getPositionCount();
                page = reader.nextPage();
            }
            DictionaryBlock first = (DictionaryBlock) page.getBlock(0);
            DictionaryBlock second = (DictionaryBlock) reader.nextPage().getBlock(0);
            assertThat(first.getDictionary().getPositionCount()).isEqualTo(dictionarySize);
            assertThat(second.getDictionary()).isSameAs(first.getDictionary());
            assertThat(VARCHAR.getSlice(first, 0).toStringUtf8()).isEqualTo("%04d".formatted(firstPosition % dictionarySize) + "x".repeat(60));
            assertThat(VARCHAR.getSlice(second, 0).toStringUtf8()).isEqualTo("%04d".formatted((firstPosition + first.getPositionCount()) % dictionarySize) + "x".repeat(60));
        }
    }

    @Test
    public void testCoveredBytesFollowReservedDictionary()
            throws IOException
    {
        AggregatedMemoryContext memoryContext = newSimpleAggregatedMemoryContext();
        try (ParquetReader reader = createDictionaryReader(memoryContext)) {
            SourcePage page = nextPage(reader, 128);

            // The BIGINT dictionary is reserved, but its values are decoded into separate arrays
            assertThat(reader.coveredBytes(page)).isZero();
            page.getBlock(1);
            assertThat(reader.coveredBytes(page)).isZero();

            Block loaded = page.getBlock(0);
            VariableWidthBlock dictionary = (VariableWidthBlock) loaded.getUnderlyingValueBlock();
            assertThat(dictionary.getRawSlice().byteArray()).hasSize(COVERED_DICTIONARY_SIZE * COVERED_VALUE_LENGTH);
            long dictionaryBytes = sharedBytes(loaded, dictionary);
            assertThat(dictionaryBytes).isEqualTo(sizeOf(dictionary.getRawSlice().byteArray()) + sizeOf(dictionary.getRawOffsets()));
            assertThat(reader.coveredBytes(page)).isEqualTo(dictionaryBytes);
            assertThat(memoryContext.getBytes()).isGreaterThanOrEqualTo(dictionaryBytes);
            assertThat(page.getPage().getBlock(0)).isSameAs(loaded);
            assertThat(reader.coveredBytes(page)).isEqualTo(dictionaryBytes);

            int[] positions = {0, 1, 2};
            page.selectPositions(positions, 0, positions.length);
            assertThat(sharedBytes(page.getBlock(0), dictionary)).isEqualTo(dictionaryBytes);
            assertThat(reader.coveredBytes(page)).isEqualTo(dictionaryBytes);

            // A small selection read after advancing is compacted into arrays the reader does not hold
            SourcePage selected = reader.nextPage();
            assertThat(reader.coveredBytes(page)).isZero();
            selected.selectPositions(positions, 0, positions.length);
            Block compacted = selected.getBlock(0);
            assertThat(reader.coveredBytes(selected)).isEqualTo(sharedBytes(compacted, dictionary)).isZero();
        }
        assertThat(memoryContext.getBytes()).isZero();
    }

    @Test
    public void testCoveredBytesOfOptionalSelection()
            throws IOException
    {
        AggregatedMemoryContext memoryContext = newSimpleAggregatedMemoryContext();
        try (ParquetReader reader = createDictionaryReader(memoryContext)) {
            // An optional selection the reader accepts copies a loaded column, so the answer given before it is not reused
            SourcePage page = nextPage(reader, 1_024);
            int rows = page.getPositionCount();
            Block loaded = page.getBlock(0);
            VariableWidthBlock dictionary = (VariableWidthBlock) loaded.getUnderlyingValueBlock();
            long dictionaryBytes = sharedBytes(loaded, dictionary);
            assertThat(reader.coveredBytes(page)).isEqualTo(dictionaryBytes).isPositive();
            long reserved = memoryContext.getBytes();
            int pushdowns = reader.getSelectedPositionsPushdownCount();
            int fallbacks = reader.getSelectedPositionsFallbackCount();

            // A single run at the page edge is refused, and the page and its answer stay as they were
            int[] edge = {0, 1, 2};
            assertThat(page.trySelectPositions(edge, 0, edge.length)).isFalse();
            assertThat(page.getPositionCount()).isEqualTo(rows);
            assertThat(page.getBlock(0)).isSameAs(loaded);
            assertThat(reader.coveredBytes(page)).isEqualTo(dictionaryBytes);
            assertThat(reader.getSelectedPositionsPushdownCount()).isEqualTo(pushdowns);
            assertThat(reader.getSelectedPositionsFallbackCount()).isEqualTo(fallbacks);

            // A short interior run is read by row from the lazy column, and the loaded values are copied out of the dictionary
            int[] interior = {400, 401, 402};
            List<String> expected = Arrays.stream(interior).mapToObj(position -> VARCHAR.getSlice(loaded, position).toStringUtf8()).toList();
            assertThat(page.trySelectPositions(interior, 0, interior.length)).isTrue();
            Block copied = page.getBlock(0);
            VariableWidthBlock copiedValues = (VariableWidthBlock) copied.getUnderlyingValueBlock();
            assertThat(copiedValues.getRawSlice().byteArray()).isNotSameAs(dictionary.getRawSlice().byteArray());
            assertThat(copiedValues.getRawOffsets()).isNotSameAs(dictionary.getRawOffsets());
            assertThat(reader.coveredBytes(page)).isEqualTo(sharedBytes(copied, dictionary)).isZero();
            assertThat(memoryContext.getBytes()).isEqualTo(reserved);
            Block selectedIds = page.getBlock(1);
            assertThat(reader.coveredBytes(page)).isZero();
            assertThat(reader.getSelectedPositionsPushdownCount()).isEqualTo(pushdowns + 1);
            assertThat(reader.getSelectedPositionsFallbackCount()).isEqualTo(fallbacks);
            assertThat(page.getPositionCount()).isEqualTo(interior.length);
            for (int position = 0; position < interior.length; position++) {
                String value = VARCHAR.getSlice(copied, position).toStringUtf8();
                assertThat(value).isEqualTo(expected.get(position));
                // Each value names the entry its id holds
                assertThat(value).isEqualTo(dictionaryValue(toIntExact(BIGINT.getLong(selectedIds, position)), COVERED_VALUE_LENGTH));
            }
            assertThat(memoryContext.getBytes()).isGreaterThanOrEqualTo(dictionaryBytes);

            // The dictionary stays reserved, so the following page earns its credit again
            SourcePage subsequent = reader.nextPage();
            assertThat(reader.coveredBytes(subsequent)).isZero();
            assertThat(sharedBytes(subsequent.getBlock(0), dictionary)).isEqualTo(dictionaryBytes);
            assertThat(reader.coveredBytes(subsequent)).isEqualTo(dictionaryBytes);
        }
        assertThat(memoryContext.getBytes()).isZero();
    }

    @Test
    public void testCoveredBytesAcrossRowGroups()
            throws IOException
    {
        AggregatedMemoryContext memoryContext = newSimpleAggregatedMemoryContext();
        try (ParquetReader reader = createDictionaryReader(memoryContext)) {
            SourcePage last = reader.nextPage();
            long rowsRead = last.getPositionCount();
            while (rowsRead < COVERED_ROW_GROUP_ROWS) {
                last = reader.nextPage();
                rowsRead += last.getPositionCount();
            }
            assertThat(rowsRead).isEqualTo(COVERED_ROW_GROUP_ROWS);
            Block retained = last.getBlock(0);
            VariableWidthBlock dictionary = (VariableWidthBlock) retained.getUnderlyingValueBlock();
            long dictionaryBytes = sharedBytes(retained, dictionary);
            assertThat(reader.coveredBytes(last)).isEqualTo(dictionaryBytes).isPositive();

            // The next row group decodes an equal dictionary into new arrays, while the old block stays readable
            SourcePage next = reader.nextPage();
            assertThat(reader.coveredBytes(last)).isZero();
            assertThat(VARCHAR.getSlice(retained, 0).toStringUtf8())
                    .isEqualTo(dictionaryValue((COVERED_ROW_GROUP_ROWS - last.getPositionCount()) % COVERED_DICTIONARY_SIZE, COVERED_VALUE_LENGTH));
            Block nextLoaded = next.getBlock(0);
            VariableWidthBlock nextDictionary = (VariableWidthBlock) nextLoaded.getUnderlyingValueBlock();
            assertThat(nextDictionary.getRawSlice().byteArray()).isNotSameAs(dictionary.getRawSlice().byteArray()).hasSize(COVERED_DICTIONARY_SIZE * COVERED_VALUE_LENGTH);
            assertThat(sharedBytes(nextLoaded, dictionary)).isZero();
            assertThat(reader.coveredBytes(next)).isEqualTo(sharedBytes(nextLoaded, nextDictionary)).isEqualTo(dictionaryBytes);

            // The end of the data releases the last row group, though its last page stays current
            SourcePage end = next;
            for (SourcePage following = reader.nextPage(); following != null; following = reader.nextPage()) {
                end = following;
                end.getBlock(0);
                assertThat(reader.coveredBytes(end)).isEqualTo(dictionaryBytes);
            }
            assertThat(reader.coveredBytes(end)).isZero();
        }
        assertThat(memoryContext.getBytes()).isZero();
    }

    /// Two row groups of dictionary-encoded columns: a value and the id of its dictionary entry.
    private static ParquetReader createDictionaryReader(AggregatedMemoryContext memoryContext)
            throws IOException
    {
        List<Type> types = ImmutableList.of(VARCHAR, BIGINT);
        List<String> columnNames = ImmutableList.of("value", "id");
        BlockBuilder values = VARCHAR.createBlockBuilder(null, 2 * COVERED_ROW_GROUP_ROWS);
        BlockBuilder ids = BIGINT.createFixedSizeBlockBuilder(2 * COVERED_ROW_GROUP_ROWS);
        for (int position = 0; position < 2 * COVERED_ROW_GROUP_ROWS; position++) {
            VARCHAR.writeSlice(values, utf8Slice(dictionaryValue(position % COVERED_DICTIONARY_SIZE, COVERED_VALUE_LENGTH)));
            BIGINT.writeLong(ids, position % COVERED_DICTIONARY_SIZE);
        }
        ParquetDataSource dataSource = new TestingParquetDataSource(
                writeParquetFile(
                        ParquetWriterOptions.builder()
                                .setMaxRowGroupRowCount(COVERED_ROW_GROUP_ROWS)
                                .setMaxPageValueCount(COVERED_ROW_GROUP_ROWS)
                                .build(),
                        types,
                        columnNames,
                        ImmutableList.of(new Page(values.build(), ids.build()))),
                ParquetReaderOptions.defaultOptions());
        ParquetMetadata parquetMetadata = MetadataReader.readFooter(dataSource, Optional.empty());
        assertThat(parquetMetadata.getBlocks()).hasSize(2);
        parquetMetadata.getBlocks().forEach(block -> block.columns()
                .forEach(column -> assertThat(column.getEncodingStats().hasNonDictionaryEncodedPages()).isFalse()));
        return createParquetReader(dataSource, parquetMetadata, memoryContext, types, columnNames);
    }

    private static SourcePage nextPage(ParquetReader reader, int minPositions)
            throws IOException
    {
        SourcePage page = reader.nextPage();
        while (page.getPositionCount() < minPositions) {
            page = reader.nextPage();
        }
        return page;
    }

    private static String dictionaryValue(int index, int length)
    {
        return "%04d".formatted(index) + "x".repeat(length - 4);
    }

    private static long sharedBytes(Block block, VariableWidthBlock dictionary)
    {
        if (!(block.getUnderlyingValueBlock() instanceof VariableWidthBlock values)) {
            return 0;
        }
        long sharedBytes = 0;
        if (values.getRawSlice().byteArray() == dictionary.getRawSlice().byteArray()) {
            sharedBytes += sizeOf(dictionary.getRawSlice().byteArray());
        }
        if (values.getRawOffsets() == dictionary.getRawOffsets()) {
            sharedBytes += sizeOf(dictionary.getRawOffsets());
        }
        return sharedBytes;
    }

    @Test
    public void testAcceptedSelectionCompactsLoadedSelectedAndFallbackBlocks()
            throws IOException
    {
        int rowCount = 4_096;
        ArrayType arrayType = new ArrayType(BIGINT);
        List<String> columnNames = ImmutableList.of("payload", "filter", "fallback", "nested");
        List<Type> types = ImmutableList.of(VARCHAR, BIGINT, BooleanType.BOOLEAN, arrayType);
        BlockBuilder payload = VARCHAR.createBlockBuilder(null, rowCount);
        BlockBuilder filter = BIGINT.createFixedSizeBlockBuilder(rowCount);
        BlockBuilder fallback = BooleanType.BOOLEAN.createFixedSizeBlockBuilder(rowCount);
        for (int position = 0; position < rowCount; position++) {
            VARCHAR.writeSlice(payload, utf8Slice("%08d".formatted(position) + "x".repeat(248)));
            BIGINT.writeLong(filter, position);
            BooleanType.BOOLEAN.writeBoolean(fallback, position % 2 == 0);
        }
        Block nested = createArrayBlock(Optional.empty(), rowCount);

        ParquetDataSource dataSource = new TestingParquetDataSource(
                writeParquetFile(
                        ParquetWriterOptions.builder()
                                .setMaxPageValueCount(rowCount)
                                .build(),
                        types,
                        columnNames,
                        ImmutableList.of(new Page(rowCount, payload.build(), filter.build(), fallback.build(), nested))),
                ParquetReaderOptions.defaultOptions());
        ParquetMetadata parquetMetadata = MetadataReader.readFooter(dataSource, Optional.empty());
        try (ParquetReader reader = createParquetReader(dataSource, parquetMetadata, newSimpleAggregatedMemoryContext(), types, columnNames)) {
            long firstRow = 0;
            SourcePage page = reader.nextPage();
            while (page.getPositionCount() < 1_024) {
                firstRow += page.getPositionCount();
                page = reader.nextPage();
            }

            page.getBlock(1);
            int[] positions = IntStream.range(400, 500).toArray();
            assertThat(page.trySelectPositions(positions, 0, positions.length)).isTrue();

            Block selectedPayload = page.getBlock(0);
            Block selectedFilter = page.getBlock(1);
            Block selectedFallback = page.getBlock(2);
            Block selectedNested = page.getBlock(3);
            for (int index = 0; index < positions.length; index++) {
                long expectedValue = firstRow + positions[index];
                assertThat(VARCHAR.getSlice(selectedPayload, index).toStringUtf8())
                        .isEqualTo("%08d".formatted(expectedValue) + "x".repeat(248));
                assertThat(BIGINT.getLong(selectedFilter, index)).isEqualTo(expectedValue);
                assertThat(BooleanType.BOOLEAN.getBoolean(selectedFallback, index)).isEqualTo(expectedValue % 2 == 0);
                assertThat(arrayType.getObjectValue(selectedNested, index))
                        .isEqualTo(arrayType.getObjectValue(nested, toIntExact(expectedValue)));
            }
            for (Block block : ImmutableList.of(selectedPayload, selectedFilter, selectedFallback, selectedNested)) {
                assertThat(block.getPositionCount()).isEqualTo(positions.length);
                assertThat(block.getRetainedSizeInBytes()).isLessThanOrEqualTo(block.getSizeInBytes() * 2);
            }
        }
    }

    @Test
    public void testSelectNonAscendingPositions()
            throws IOException
    {
        List<String> columnNames = ImmutableList.of("column");
        List<Type> types = ImmutableList.of(BIGINT);
        int rowCount = 100;
        BlockBuilder values = BIGINT.createFixedSizeBlockBuilder(rowCount);
        for (int i = 0; i < rowCount; i++) {
            BIGINT.writeLong(values, i);
        }

        ParquetDataSource dataSource = new TestingParquetDataSource(
                writeParquetFile(
                        ParquetWriterOptions.builder().build(),
                        types,
                        columnNames,
                        ImmutableList.of(new Page(values.build()))),
                ParquetReaderOptions.defaultOptions());
        ParquetMetadata parquetMetadata = MetadataReader.readFooter(dataSource, Optional.empty());
        try (ParquetReader reader = createParquetReader(dataSource, parquetMetadata, newSimpleAggregatedMemoryContext(), types, columnNames)) {
            long firstRow = 0;
            SourcePage page = reader.nextPage();
            while (page.getPositionCount() < 4) {
                firstRow += page.getPositionCount();
                page = reader.nextPage();
            }

            int[] positions = new int[13];
            positions[10] = 3;
            positions[11] = 1;
            positions[12] = 3;
            page.selectPositions(positions, 10, 3);
            assertThat(page.getPositionCount()).isEqualTo(3);
            assertThat(blockValues(page.getBlock(0))).containsExactly(firstRow + 3, firstRow + 1, firstRow + 3);
            assertThat(reader.getSelectedPositionsPushdownCount()).isZero();
            assertThat(reader.getSelectedPositionsFallbackCount()).isOne();
        }
    }

    @Test
    public void testSingleSelectedRunAtPageEdgeFallsBack()
            throws IOException
    {
        int rowCount = 4_096;
        List<String> columnNames = ImmutableList.of("column");
        List<Type> types = ImmutableList.of(BIGINT);
        BlockBuilder values = BIGINT.createFixedSizeBlockBuilder(rowCount);
        for (int position = 0; position < rowCount; position++) {
            BIGINT.writeLong(values, position);
        }

        ParquetDataSource dataSource = new TestingParquetDataSource(
                writeParquetFile(
                        ParquetWriterOptions.builder()
                                .setMaxPageValueCount(rowCount)
                                .build(),
                        types,
                        columnNames,
                        ImmutableList.of(new Page(values.build()))),
                ParquetReaderOptions.defaultOptions());
        ParquetMetadata parquetMetadata = MetadataReader.readFooter(dataSource, Optional.empty());
        try (ParquetReader reader = createParquetReader(dataSource, parquetMetadata, newSimpleAggregatedMemoryContext(), types, columnNames)) {
            long firstRow = 0;
            SourcePage page = reader.nextPage();
            while (page.getPositionCount() < 1_024) {
                firstRow += page.getPositionCount();
                page = reader.nextPage();
            }

            int[] edgeRun = IntStream.range(0, 40).toArray();
            page.selectPositions(edgeRun, 0, edgeRun.length);
            long edgeFirstRow = firstRow;
            assertThat(blockValues(page.getBlock(0))).containsExactlyElementsOf(
                    IntStream.range(0, 40).mapToLong(position -> edgeFirstRow + position).boxed().toList());
            assertThat(reader.getSelectedPositionsPushdownCount()).isZero();
            assertThat(reader.getSelectedPositionsFallbackCount()).isOne();
            assertThat(reader.getMetrics().getMetrics()).containsEntry(SELECTED_POSITIONS_PUSHDOWNS, new LongCount(0));

            firstRow += 1_024;
            page = reader.nextPage();
            int[] interiorRun = IntStream.range(400, 480).toArray();
            page.selectPositions(interiorRun, 0, interiorRun.length);
            long interiorFirstRow = firstRow;
            assertThat(blockValues(page.getBlock(0))).containsExactlyElementsOf(
                    IntStream.range(400, 480).mapToLong(position -> interiorFirstRow + position).boxed().toList());
            assertThat(reader.getSelectedPositionsPushdownCount()).isOne();
            assertThat(reader.getSelectedPositionsFallbackCount()).isOne();
            assertThat(reader.getMetrics().getMetrics()).containsEntry(SELECTED_POSITIONS_PUSHDOWNS, new LongCount(1));
        }
    }

    @Test
    public void testSelectPositionOutsidePage()
            throws IOException
    {
        List<String> columnNames = ImmutableList.of("column");
        List<Type> types = ImmutableList.of(BIGINT);
        ParquetDataSource dataSource = new TestingParquetDataSource(
                writeParquetFile(
                        ParquetWriterOptions.builder().build(),
                        types,
                        columnNames,
                        generateInputPages(types, 100, 1)),
                ParquetReaderOptions.defaultOptions());
        ParquetMetadata parquetMetadata = MetadataReader.readFooter(dataSource, Optional.empty());
        try (ParquetReader reader = createParquetReader(dataSource, parquetMetadata, newSimpleAggregatedMemoryContext(), types, columnNames)) {
            SourcePage page = reader.nextPage();
            assertThatThrownBy(() -> page.selectPositions(new int[] {page.getPositionCount()}, 0, 1))
                    .isInstanceOf(IndexOutOfBoundsException.class);
        }
    }

    @Test
    public void testSelectedPositionsAreCopied()
            throws IOException
    {
        List<String> columnNames = ImmutableList.of("column");
        List<Type> types = ImmutableList.of(BIGINT);
        ParquetDataSource dataSource = new TestingParquetDataSource(
                writeParquetFile(
                        ParquetWriterOptions.builder().build(),
                        types,
                        columnNames,
                        generateInputPages(types, 100, 1)),
                ParquetReaderOptions.defaultOptions());
        ParquetMetadata parquetMetadata = MetadataReader.readFooter(dataSource, Optional.empty());
        try (ParquetReader reader = createParquetReader(
                dataSource,
                parquetMetadata,
                ParquetReaderOptions.defaultOptions(),
                newSimpleAggregatedMemoryContext(),
                types,
                columnNames,
                TupleDomain.all(),
                true)) {
            long firstRow = 0;
            SourcePage page = reader.nextPage();
            while (page.getPositionCount() < 4) {
                firstRow += page.getPositionCount();
                page = reader.nextPage();
            }

            // No unloaded column can benefit, so the source must remain unchanged.
            int[] offeredPositions = {1, 3};
            int originalPositionCount = page.getPositionCount();
            page.getBlock(0);
            assertThat(page.trySelectPositions(offeredPositions, 0, offeredPositions.length)).isFalse();
            assertThat(page.getPositionCount()).isEqualTo(originalPositionCount);

            // Use an unloaded page for the existing ownership check below.
            firstRow += originalPositionCount;
            page = reader.nextPage();
            while (page.getPositionCount() < 4) {
                firstRow += page.getPositionCount();
                page = reader.nextPage();
            }

            int mandatoryPagePositionCount = page.getPositionCount();
            int[] positions = {1, 3};
            page.selectPositions(positions, 0, positions.length);
            Arrays.fill(positions, 0);

            assertThat(blockValues(page.getBlock(0))).containsExactly(firstRow + 1, firstRow + 3);

            // An accepted optional selection must also retain its own positions.
            firstRow += mandatoryPagePositionCount;
            page = reader.nextPage();
            while (page.getPositionCount() < 4) {
                firstRow += page.getPositionCount();
                page = reader.nextPage();
            }

            int[] offeredSelection = {-1, 1, 3, -1};
            assertThat(page.trySelectPositions(offeredSelection, 1, 2)).isTrue();
            Arrays.fill(offeredSelection, 0);

            assertRetainedSizeAccounting(page);

            assertThat(blockValues(page.getBlock(0))).containsExactly(firstRow + 1, firstRow + 3);
        }
    }

    @Test
    public void testSelectedPositionsUpdateAdaptiveBatchSizeBasedOnInputRows()
            throws IOException
    {
        List<String> columnNames = ImmutableList.of("payload");
        List<Type> types = ImmutableList.of(VARCHAR);
        int rowCount = 3_000;
        BlockBuilder values = VARCHAR.createBlockBuilder(null, rowCount);
        for (int position = 0; position < rowCount; position++) {
            VARCHAR.writeSlice(values, utf8Slice("%08d".formatted(position) + "x".repeat(248)));
        }

        ParquetReaderOptions readerOptions = ParquetReaderOptions.builder()
                .withMaxReadBlockSize(DataSize.ofBytes(200_000))
                .withMaxReadBlockRowCount(rowCount)
                .build();
        ParquetDataSource dataSource = new TestingParquetDataSource(
                writeParquetFile(
                        ParquetWriterOptions.builder()
                                .setMaxPageValueCount(rowCount)
                                .build(),
                        types,
                        columnNames,
                        ImmutableList.of(new Page(values.build()))),
                readerOptions);
        ParquetMetadata parquetMetadata = MetadataReader.readFooter(dataSource, Optional.empty());
        try (ParquetReader reader = createParquetReader(dataSource, parquetMetadata, readerOptions, newSimpleAggregatedMemoryContext(), types, columnNames, TupleDomain.all())) {
            for (int expectedBatchSize : new int[] {1, 2, 4, 8, 16}) {
                SourcePage page = reader.nextPage();
                assertThat(page.getPositionCount()).isEqualTo(expectedBatchSize);
                assertThat(page.getBlock(0).getPositionCount()).isEqualTo(expectedBatchSize);
            }
            for (int expectedBatchSize : new int[] {32, 64, 128}) {
                SourcePage page = reader.nextPage();
                assertThat(page.getPositionCount()).isEqualTo(expectedBatchSize);
                page.selectPositions(new int[] {0}, 0, 1);
                assertThat(page.getBlock(0).getPositionCount()).isEqualTo(1);
            }

            assertThat(reader.nextPage().getPositionCount()).isEqualTo(256);
        }
    }

    @Test
    public void testAdaptiveBatchSizeForArrayColumn()
            throws IOException
    {
        int rowCount = 200;
        int elementsPerRow = 1_000;
        Block arrays = fixedLengthArrays(rowCount, elementsPerRow, sequentialBigints(rowCount * elementsPerRow));
        DataSize maxReadBlockSize = DataSize.ofBytes(100_000);
        assertThat(readLargestPageSizeInBytes(new ArrayType(BIGINT), arrays, rowCount, maxReadBlockSize)).isLessThanOrEqualTo(maxReadBlockSize.toBytes());
    }

    @Test
    public void testAdaptiveBatchSizeForMapColumn()
            throws IOException
    {
        int rowCount = 200;
        int entriesPerRow = 500;
        MapType mapType = new MapType(BIGINT, BIGINT, new TypeOperators());
        Block maps = MapBlock.fromKeyValueBlock(
                Optional.empty(),
                fixedLengthOffsets(rowCount, entriesPerRow),
                sequentialBigints(rowCount * entriesPerRow),
                sequentialBigints(rowCount * entriesPerRow),
                mapType);
        DataSize maxReadBlockSize = DataSize.ofBytes(100_000);
        // the batch size estimate does not count the 8 byte hash table slot per map entry
        assertThat(readLargestPageSizeInBytes(mapType, maps, rowCount, maxReadBlockSize)).isLessThanOrEqualTo(maxReadBlockSize.toBytes() * 3 / 2);
    }

    @Test
    public void testAdaptiveBatchSizeForRowWithArrayColumn()
            throws IOException
    {
        int rowCount = 200;
        int elementsPerRow = 1_000;
        Block rows = RowBlock.fromFieldBlocks(rowCount, new Block[] {
                sequentialBigints(rowCount),
                fixedLengthArrays(rowCount, elementsPerRow, sequentialBigints(rowCount * elementsPerRow)),
        });
        DataSize maxReadBlockSize = DataSize.ofBytes(100_000);
        assertThat(readLargestPageSizeInBytes(rowType(field("id", BIGINT), field("elements", new ArrayType(BIGINT))), rows, rowCount, maxReadBlockSize))
                .isLessThanOrEqualTo(maxReadBlockSize.toBytes());
    }

    @Test
    public void testAdaptiveBatchSizeForNestedArrayColumn()
            throws IOException
    {
        int rowCount = 200;
        int innerArraysPerRow = 10;
        int elementsPerInnerArray = 100;
        int innerArrayCount = rowCount * innerArraysPerRow;
        Block innerArrays = fixedLengthArrays(innerArrayCount, elementsPerInnerArray, sequentialBigints(innerArrayCount * elementsPerInnerArray));
        Block arrays = fixedLengthArrays(rowCount, innerArraysPerRow, innerArrays);
        DataSize maxReadBlockSize = DataSize.ofBytes(100_000);
        assertThat(readLargestPageSizeInBytes(new ArrayType(new ArrayType(BIGINT)), arrays, rowCount, maxReadBlockSize)).isLessThanOrEqualTo(maxReadBlockSize.toBytes());
    }

    private static long readLargestPageSizeInBytes(Type type, Block values, int rowCount, DataSize maxReadBlockSize)
            throws IOException
    {
        List<String> columnNames = ImmutableList.of("values");
        List<Type> types = ImmutableList.of(type);
        ParquetReaderOptions readerOptions = ParquetReaderOptions.builder()
                .withMaxReadBlockSize(maxReadBlockSize)
                .withMaxReadBlockRowCount(rowCount)
                .build();
        ParquetDataSource dataSource = new TestingParquetDataSource(
                writeParquetFile(ParquetWriterOptions.builder().build(), types, columnNames, ImmutableList.of(new Page(values))),
                readerOptions);
        ParquetMetadata parquetMetadata = MetadataReader.readFooter(dataSource, Optional.empty());
        try (ParquetReader reader = createParquetReader(dataSource, parquetMetadata, readerOptions, newSimpleAggregatedMemoryContext(), types, columnNames, TupleDomain.all())) {
            int rowsRead = 0;
            long largestPageSize = 0;
            for (SourcePage page = reader.nextPage(); page != null; page = reader.nextPage()) {
                largestPageSize = max(largestPageSize, page.getBlock(0).getSizeInBytes());
                rowsRead += page.getPositionCount();
            }
            assertThat(rowsRead).isEqualTo(rowCount);
            return largestPageSize;
        }
    }

    private static Block fixedLengthArrays(int arrayCount, int elementsPerArray, Block elements)
    {
        return ArrayBlock.fromElementBlock(arrayCount, Optional.empty(), fixedLengthOffsets(arrayCount, elementsPerArray), elements);
    }

    private static int[] fixedLengthOffsets(int entryCount, int length)
    {
        return IntStream.rangeClosed(0, entryCount)
                .map(entry -> entry * length)
                .toArray();
    }

    private static Block sequentialBigints(int positionCount)
    {
        return new LongArrayBlock(positionCount, Optional.empty(), LongStream.range(0, positionCount).toArray());
    }

    @Test
    public void testSelectPositionsWithColumnIndexRowRanges()
            throws Exception
    {
        File parquetFile = new File(Resources.getResource("lineitem_sorted_by_shipdate/data.parquet").toURI());
        List<String> columnNames = ImmutableList.of("l_shipdate", "l_commitdate");
        List<Type> types = ImmutableList.of(DATE, DATE);
        TupleDomain<String> predicate = TupleDomain.withColumnDomains(
                ImmutableMap.of(
                        "l_shipdate", Domain.multipleValues(DATE, ImmutableList.of(LocalDate.of(1993, 1, 1).toEpochDay(), LocalDate.of(1997, 1, 1).toEpochDay())),
                        "l_commitdate", Domain.create(ValueSet.ofRanges(Range.greaterThan(DATE, LocalDate.of(1995, 1, 1).toEpochDay())), false)));

        try (ParquetReader expectedReader = createFilteredParquetReader(parquetFile, types, columnNames, predicate);
                ParquetReader selectedReader = createFilteredParquetReader(parquetFile, types, columnNames, predicate)) {
            SourcePage expectedPage = expectedReader.nextPage();
            SourcePage selectedPage = selectedReader.nextPage();
            int selectedRowCount = 0;
            while (expectedPage != null) {
                assertThat(selectedPage).isNotNull();
                assertThat(selectedPage.getPositionCount()).isEqualTo(expectedPage.getPositionCount());

                int[] positions = IntStream.range(0, expectedPage.getPositionCount())
                        .filter(position -> position % 5 <= 1)
                        .toArray();
                Block expectedShipDate = expectedPage.getBlock(0).copyPositions(positions, 0, positions.length);
                Block expectedCommitDate = expectedPage.getBlock(1).copyPositions(positions, 0, positions.length);
                selectedPage.selectPositions(positions, 0, positions.length);
                assertThat(dateValues(selectedPage.getBlock(0))).isEqualTo(dateValues(expectedShipDate));
                assertThat(dateValues(selectedPage.getBlock(1))).isEqualTo(dateValues(expectedCommitDate));
                selectedRowCount += positions.length;

                expectedPage = expectedReader.nextPage();
                selectedPage = selectedReader.nextPage();
            }
            assertThat(selectedPage).isNull();
            assertThat(selectedRowCount).isPositive();
        }
    }

    private static ParquetReader createFilteredParquetReader(File parquetFile, List<Type> types, List<String> columnNames, TupleDomain<String> predicate)
            throws IOException
    {
        ParquetDataSource dataSource = new FileParquetDataSource(parquetFile, ParquetReaderOptions.defaultOptions());
        ParquetMetadata parquetMetadata = MetadataReader.readFooter(dataSource, Optional.empty());
        return createParquetReader(
                dataSource,
                parquetMetadata,
                ParquetReaderOptions.defaultOptions(),
                newSimpleAggregatedMemoryContext(),
                types,
                columnNames,
                predicate);
    }

    @Test
    public void testInt64TimestampAdjustedToUtcPredicateAcrossDstTransition(@TempDir Path directory)
            throws IOException
    {
        MessageType schema = Types.buildMessage()
                .required(INT64).as(timestampType(true, MILLIS)).named("ts")
                .named("test");
        int rowCount = 240;
        Path file = directory.resolve("timestamps.parquet");
        // One row per minute across the America/New_York fall-back transition at 2024-11-03T06:00Z
        long startMillis = Instant.parse("2024-11-03T04:00:00Z").toEpochMilli();
        ExampleParquetWriter.Builder builder = ExampleParquetWriter.builder(new LocalOutputFile(file))
                .withType(schema)
                .withWriteMode(OVERWRITE)
                .withDictionaryEncoding(false)
                .withRowGroupRowCountLimit(75)
                .withPageRowCountLimit(10);
        try (ParquetWriter<Group> writer = builder.build()) {
            SimpleGroupFactory factory = new SimpleGroupFactory(schema);
            for (int row = 0; row < rowCount; row++) {
                writer.write(factory.newGroup().append("ts", startMillis + MINUTES.toMillis(row)));
            }
        }

        DateTimeZone timeZone = DateTimeZone.forID("America/New_York");
        List<Object> values = readTimestampValues(file, TIMESTAMP_MILLIS, timeZone, TupleDomain.all());
        assertThat(values).hasSize(rowCount);
        for (Object value : ImmutableSet.copyOf(values)) {
            List<Object> expected = values.stream()
                    .filter(value::equals)
                    .collect(toImmutableList());
            assertThat(readTimestampValues(file, TIMESTAMP_MILLIS, timeZone, TupleDomain.withColumnDomains(ImmutableMap.of("ts", Domain.singleValue(TIMESTAMP_MILLIS, value)))))
                    .filteredOn(value::equals)
                    .isEqualTo(expected);
        }
    }

    @Test
    public void testInt64NanosTimestampRoundsLocalValue(@TempDir Path directory)
            throws IOException
    {
        MessageType schema = Types.buildMessage()
                .required(INT64).as(timestampType(true, NANOS)).named("ts")
                .named("test");
        Path file = directory.resolve("timestamps.parquet");
        // One row per row group, so each row group has singleton statistics
        ExampleParquetWriter.Builder builder = ExampleParquetWriter.builder(new LocalOutputFile(file))
                .withType(schema)
                .withWriteMode(OVERWRITE)
                .withDictionaryEncoding(false)
                .withRowGroupRowCountLimit(1);
        try (ParquetWriter<Group> writer = builder.build()) {
            SimpleGroupFactory factory = new SimpleGroupFactory(schema);
            writer.write(factory.newGroup().append("ts", Long.MIN_VALUE));
            // the last nanosecond before the America/New_York fall-back from UTC-4 to UTC-5
            writer.write(factory.newGroup().append("ts", SECONDS.toNanos(Instant.parse("2024-11-03T06:00:00Z").getEpochSecond()) - 1));
            writer.write(factory.newGroup().append("ts", Long.MAX_VALUE));
        }

        TimestampType type = createTimestampType(8);
        DateTimeZone timeZone = DateTimeZone.forID("America/New_York");
        List<Object> values = readTimestampValues(file, type, timeZone, TupleDomain.all());
        assertThat(values)
                .map(value -> SqlTimestamp.newInstance(8, ((LongTimestamp) value).getEpochMicros(), ((LongTimestamp) value).getPicosOfMicro()).toLocalDateTime())
                .containsExactly(
                        // the ends of the range round past the smallest and largest epoch nanos
                        LocalDateTime.parse("1677-09-20T19:16:41.145224190"),
                        // local 01:59:59.999999999 rounds up to 02:00, where rounding the instant first would carry it past the transition to 01:00
                        LocalDateTime.parse("2024-11-03T02:00:00"),
                        LocalDateTime.parse("2262-04-11T19:47:16.854775810"));
        // the statistics round the same local value, so a filter on the value read finds its row group
        for (Object value : values) {
            assertThat(readTimestampValues(file, type, timeZone, TupleDomain.withColumnDomains(ImmutableMap.of("ts", Domain.singleValue(type, value)))))
                    .containsExactly(value);
        }
    }

    private static List<Object> readTimestampValues(Path file, Type type, DateTimeZone timeZone, TupleDomain<String> predicate)
            throws IOException
    {
        ParquetDataSource dataSource = new FileParquetDataSource(file.toFile(), ParquetReaderOptions.defaultOptions());
        ParquetMetadata parquetMetadata = MetadataReader.readFooter(dataSource, Optional.empty());
        ImmutableList.Builder<Object> values = ImmutableList.builder();
        try (ParquetReader reader = createParquetReader(
                dataSource,
                parquetMetadata,
                ParquetReaderOptions.defaultOptions(),
                newSimpleAggregatedMemoryContext(),
                ImmutableList.of(type),
                ImmutableList.of("ts"),
                predicate,
                false,
                timeZone)) {
            for (SourcePage page = reader.nextPage(); page != null; page = reader.nextPage()) {
                Block block = page.getBlock(0);
                for (int position = 0; position < block.getPositionCount(); position++) {
                    values.add(readNativeValue(type, block, position));
                }
            }
        }
        return values.build();
    }

    @Test
    public void testDecimalPredicateOverIntegerColumn(@TempDir Path directory)
            throws IOException
    {
        MessageType schema = Types.buildMessage()
                .required(INT32).named("value")
                .named("test");
        Path file = directory.resolve("integers.parquet");
        try (ParquetWriter<Group> writer = ExampleParquetWriter.builder(new LocalOutputFile(file))
                .withType(schema)
                .withWriteMode(OVERWRITE)
                .withDictionaryEncoding(false)
                .withPageRowCountLimit(2)
                // the page row count limit is only enforced when the page size is checked, by default after 100 rows
                .withMinRowCountForPageSizeCheck(1)
                .build()) {
            SimpleGroupFactory factory = new SimpleGroupFactory(schema);
            for (int value : ImmutableList.of(1, 2, 3, 4)) {
                writer.write(factory.newGroup().append("value", value));
            }
        }

        // The reader turns the stored 3 into 3.0, which the bounds of the row group allow and those of the first page do not
        DecimalType type = createDecimalType(18, 1);
        TupleDomain<String> predicate = TupleDomain.withColumnDomains(ImmutableMap.of("value", Domain.singleValue(type, 30L)));
        ImmutableList.Builder<Long> values = ImmutableList.builder();
        try (ParquetReader reader = createFilteredParquetReader(file.toFile(), ImmutableList.of(type), ImmutableList.of("value"), predicate)) {
            for (SourcePage page = reader.nextPage(); page != null; page = reader.nextPage()) {
                values.addAll(blockValues(page.getBlock(0)));
            }
            assertThat(values.build()).containsExactly(30L, 40L);
            assertThat(((Count<?>) reader.getMetrics().getMetrics().get(COLUMN_INDEX_ROWS_FILTERED)).getTotal()).isEqualTo(2);
        }
    }

    @Test
    public void testUnsignedIntegerStatisticsAcrossSignBit(@TempDir Path directory)
            throws IOException
    {
        MessageType schema = Types.buildMessage()
                .required(INT32).as(intType(32, false)).named("value")
                .named("test");
        File file = directory.resolve("unsigned.parquet").toFile();
        try (ParquetWriter<Group> writer = ExampleParquetWriter.builder(new LocalOutputFile(file.toPath()))
                .withType(schema)
                .withWriteMode(OVERWRITE)
                .withDictionaryEncoding(false)
                .withPageRowCountLimit(2)
                // the page row count limit is only enforced when the page size is checked, by default after 100 rows
                .withMinRowCountForPageSizeCheck(1)
                .build()) {
            SimpleGroupFactory factory = new SimpleGroupFactory(schema);
            for (long value : ImmutableList.of(1L, 2L, 3000000000L, 4294967295L, 1L, 3000000000L)) {
                writer.write(factory.newGroup().append("value", (int) value));
            }
        }

        // The bounds of the row group and of the third page straddle the sign bit, so they arrive inverted,
        // while the bounds of the second page do not, so that page is still skipped
        ImmutableList.Builder<Long> values = ImmutableList.builder();
        try (ParquetReader reader = createFilteredParquetReader(file, ImmutableList.of(BIGINT), ImmutableList.of("value"), TupleDomain.withColumnDomains(ImmutableMap.of("value", Domain.singleValue(BIGINT, 1L))))) {
            for (SourcePage page = reader.nextPage(); page != null; page = reader.nextPage()) {
                values.addAll(blockValues(page.getBlock(0)));
            }
            assertThat(reader.getMetrics().getMetrics()).containsEntry(COLUMN_INDEX_ROWS_FILTERED, new LongCount(2));
        }
        // 3000000000 is read as -1294967296 (https://github.com/trinodb/trino/issues/31908)
        assertThat(values.build()).containsExactly(1L, 2L, 1L, -1_294_967_296L);
    }

    @Test
    public void testBloomFilterLookupAtAnotherWidth(@TempDir Path directory)
            throws IOException
    {
        File int32File = writeIntegersWithBloomFilter(directory.resolve("int32.parquet"), INT32, ImmutableList.of(1L, 2L, 5L));
        File int64File = writeIntegersWithBloomFilter(directory.resolve("int64.parquet"), INT64, ImmutableList.of(1L, 2L, 5L));

        // The bounds hold 3, so only the bloom filter can prune the row group, which it does for a lookup of the stored integer
        assertThat(readIntegers(int32File, INTEGER, 3L)).isEmpty();
        assertThat(readIntegers(int64File, BIGINT, 3L)).isEmpty();

        // but a lookup at another width cannot find even a stored value
        assertThat(readIntegers(int32File, BIGINT, 1L)).containsExactly(1L, 2L, 5L);
        assertThat(readIntegers(int64File, INTEGER, 1L)).containsExactly(1L, 2L, 5L);
    }

    private static File writeIntegersWithBloomFilter(Path file, PrimitiveTypeName physicalType, List<Long> values)
            throws IOException
    {
        MessageType schema = Types.buildMessage()
                .required(physicalType).named("value")
                .named("test");
        try (ParquetWriter<Group> writer = ExampleParquetWriter.builder(new LocalOutputFile(file))
                .withType(schema)
                .withWriteMode(OVERWRITE)
                // the writer leaves out the bloom filter when every data page is dictionary encoded
                .withDictionaryEncoding(false)
                .withBloomFilterEnabled(true)
                .build()) {
            SimpleGroupFactory factory = new SimpleGroupFactory(schema);
            for (long value : values) {
                Group group = factory.newGroup();
                if (physicalType == INT32) {
                    group.append("value", toIntExact(value));
                }
                else {
                    group.append("value", value);
                }
                writer.write(group);
            }
        }
        return file.toFile();
    }

    private static List<Long> readIntegers(File file, Type type, long predicateValue)
            throws IOException
    {
        ImmutableList.Builder<Long> values = ImmutableList.builder();
        try (ParquetReader reader = createFilteredParquetReader(file, ImmutableList.of(type), ImmutableList.of("value"), TupleDomain.withColumnDomains(ImmutableMap.of("value", Domain.singleValue(type, predicateValue))))) {
            for (SourcePage page = reader.nextPage(); page != null; page = reader.nextPage()) {
                Block block = page.getBlock(0);
                for (int position = 0; position < block.getPositionCount(); position++) {
                    values.add(type.getLong(block, position));
                }
            }
        }
        return values.build();
    }

    private static List<Long> blockValues(Block block)
    {
        ImmutableList.Builder<Long> values = ImmutableList.builder();
        for (int position = 0; position < block.getPositionCount(); position++) {
            values.add(BIGINT.getLong(block, position));
        }
        return values.build();
    }

    private static List<Long> dateValues(Block block)
    {
        ImmutableList.Builder<Long> values = ImmutableList.builder();
        for (int position = 0; position < block.getPositionCount(); position++) {
            values.add(DATE.getLong(block, position));
        }
        return values.build();
    }

    @ParameterizedTest
    @CsvSource({"false, false", "false, true", "true, false", "true, true"})
    public void testJsonAnnotatedBinary(boolean dictionaryEnabled, boolean nullable, @TempDir Path directory)
            throws IOException
    {
        MessageType schema = MessageTypeParser.parseMessageType(
                """
                message schema {
                  optional binary payload (JSON);
                  optional group nested {
                    optional binary payload (JSON);
                  }
                }
                """);
        List<String> jsonValues = Arrays.asList(
                "{\"currency\":\"USD\",\"tags\":[\"red\",\"green\"]}",
                "[1,true,{\"nested\":null}]",
                "\"text\"",
                "42",
                "true",
                "null",
                nullable ? null : "{}");
        List<String> values = IntStream.range(0, 100)
                .mapToObj(position -> jsonValues.get(position % jsonValues.size()))
                .toList();
        Path file = directory.resolve("json.parquet");
        try (ParquetWriter<Group> writer = ExampleParquetWriter.builder(new LocalOutputFile(file))
                .withType(schema)
                .withDictionaryEncoding(dictionaryEnabled)
                .build()) {
            SimpleGroupFactory factory = new SimpleGroupFactory(schema);
            for (String value : values) {
                Group row = factory.newGroup();
                Group nested = row.addGroup("nested");
                if (value != null) {
                    row.append("payload", value);
                    nested.append("payload", value);
                }
                writer.write(row);
            }
        }

        try (ParquetDataSource dataSource = new FileParquetDataSource(file.toFile(), ParquetReaderOptions.defaultOptions())) {
            ParquetMetadata metadata = MetadataReader.readFooter(dataSource, Optional.empty());
            metadata.getBlocks().forEach(block -> block.columns().forEach(column ->
                    assertThat(column.getEncodingStats().hasDictionaryEncodedPages()).isEqualTo(dictionaryEnabled)));
        }
        assertReadValues(file.toFile(), ImmutableList.of("payload"), JSON, values);
        assertReadValues(file.toFile(), ImmutableList.of("nested"), rowType(field("payload", JSON)), values.stream()
                .map(value -> singletonList(value))
                .collect(toImmutableList()));
    }

    @Test
    void testStatisticsWithUnknownColumnOrderAreIgnored()
            throws Exception
    {
        // column_orders in the footers is set to an order that Trino does not know, and the min/max values do not match the data in type-defined order
        TupleDomain<String> predicate = TupleDomain.withColumnDomains(ImmutableMap.of("c", Domain.create(ValueSet.ofRanges(Range.lessThan(INTEGER, 50L)), false)));

        // min/max only in the row group statistics
        assertThat(readRowCount("unknown_column_order/row_group_statistics.parquet", predicate)).isEqualTo(101);
        // min/max only in the page index
        assertThat(readRowCount("unknown_column_order/page_index.parquet", predicate)).isEqualTo(1000);
    }

    private static long readRowCount(String resourceName, TupleDomain<String> predicate)
            throws Exception
    {
        File file = new File(Resources.getResource(resourceName).toURI());
        ParquetMetadata parquetMetadata = MetadataReader.readFooter(new FileParquetDataSource(file, ParquetReaderOptions.defaultOptions()), Optional.empty());
        return readAllPages(file, parquetMetadata, ImmutableList.of(INTEGER), ImmutableList.of("c"), predicate).rows();
    }

    @Test
    void testUnknownColumnOrderOfNestedColumn()
            throws IOException
    {
        // column_orders has one entry per leaf column
        ParquetDataSource dataSource = new TestingParquetDataSource(
                writeParquetFile(
                        ParquetWriterOptions.builder().build(),
                        ImmutableList.of(BIGINT, rowType(field("a", BIGINT), field("b", BIGINT), field("c", DOUBLE), field("d", BIGINT))),
                        ImmutableList.of("columnA", "columnB"),
                        ImmutableList.of(new Page(sequentialBigints(100), createRowBlock(Optional.empty(), 100)))),
                ParquetReaderOptions.defaultOptions());
        FileMetaData footer = MetadataReader.readFooter(dataSource, Optional.empty()).getParquetMetadata();
        ColumnOrder typeDefined = ColumnOrder.TYPE_ORDER(new TypeDefinedOrder());
        ColumnOrder ieee754 = ColumnOrder.IEEE_754_TOTAL_ORDER(new IEEE754TotalOrder());
        // An order that the Thrift definition does not know is read as an empty union
        ColumnOrder unknown = new ColumnOrder();
        // The last leaf column has no entry
        footer.setColumn_orders(ImmutableList.of(typeDefined, typeDefined, unknown, ieee754));

        ParquetMetadata parquetMetadata = new ParquetMetadata(footer, dataSource.getId(), Optional.empty(), Optional.empty());
        assertThat(parquetMetadata.getFileMetaData().getSchema().getColumns())
                .extracting(column -> isMinMaxStatsSupported(column.getPrimitiveType()))
                .containsExactly(true, true, false, true, false);
        assertThat(getOnlyElement(parquetMetadata.getBlocks()).columns())
                .extracting(column -> isMinMaxStatsSupported(column.getPrimitiveType()))
                .containsExactly(true, true, false, true, false);
    }

    @Test
    void testStatisticsWithoutColumnOrdersAreUsed()
            throws Exception
    {
        // The Parquet writer in Trino releases up to 484 does not write column_orders
        File file = new File(Resources.getResource("byte_stream_split_float_and_double.parquet").toURI());
        ParquetMetadata parquetMetadata = MetadataReader.readFooter(new FileParquetDataSource(file, ParquetReaderOptions.defaultOptions()), Optional.empty());
        assertThat(parquetMetadata.getParquetMetadata().isSetColumn_orders()).isFalse();

        // The maximum in the row group statistics is 13.5
        TupleDomain<String> predicate = TupleDomain.withColumnDomains(ImmutableMap.of("columnb", Domain.create(ValueSet.ofRanges(Range.greaterThan(DOUBLE, 14.0)), false)));
        assertThat(readAllPages(file, parquetMetadata, ImmutableList.of(DOUBLE), ImmutableList.of("columnb"), predicate).rows()).isEqualTo(0);
    }

    @Test
    public void testBackwardsCompatibleRepeatedStringField()
            throws Exception
    {
        File parquetFile = new File(Resources.getResource("parquet_repeated_primitives/string/old-repeated-string.parquet").toURI());
        List<List<String>> expectedValues = ImmutableList.of(Arrays.asList("hello", "world"), Arrays.asList("good", "bye"), Arrays.asList("one", "two", "three"));
        assertReadValues(parquetFile, ImmutableList.of("myString"), new ArrayType(VARCHAR), expectedValues);
    }

    @Test
    public void testBackwardsCompatibleRepeatedIntegerField()
            throws Exception
    {
        File parquetFile = new File(Resources.getResource("parquet_repeated_primitives/int/old-repeated-int.parquet").toURI());
        List<List<Integer>> expectedValues = ImmutableList.of(Arrays.asList(1, 2, 3));
        assertReadValues(parquetFile, ImmutableList.of("repeatedInt"), new ArrayType(INTEGER), expectedValues);
    }

    @Test
    public void testBackwardsCompatibleRepeatedPrimitiveFieldDefinedAsPrimitive()
    {
        assertThatThrownBy(() -> {
            File parquetFile = new File(Resources.getResource("parquet_repeated_primitives/int/old-repeated-int.parquet").toURI());
            List<List<Integer>> expectedValues = ImmutableList.of(Arrays.asList(1, 2, 3));
            assertReadValues(parquetFile, ImmutableList.of("repeatedInt"), INTEGER, expectedValues);
        }).hasMessage("Unsupported Trino column type (integer) for Parquet column ([repeatedint] repeated int32 repeatedint)")
                .isInstanceOf(TrinoException.class);
    }

    @Test
    public void testBackwardsCompatibleNestedListField(@TempDir Path directory)
            throws IOException
    {
        // LIST whose middle repeated group is named "array" and holds a LIST group.
        MessageType schema = MessageTypeParser.parseMessageType(
                """
                message schema {
                  optional group nested_list (LIST) {
                    repeated group array {
                      optional group inner_list (LIST) {
                        repeated group array {
                          optional binary element (STRING);
                        }
                      }
                    }
                  }
                }
                """);
        Path file = directory.resolve("nested_list.parquet");
        ExampleParquetWriter.Builder builder = ExampleParquetWriter.builder(new LocalOutputFile(file))
                .withType(schema)
                .withWriteMode(OVERWRITE);
        try (ParquetWriter<Group> writer = builder.build()) {
            SimpleGroupFactory factory = new SimpleGroupFactory(schema);

            // [["a", "b"], ["c"]]
            Group row0 = factory.newGroup();
            Group outer0 = row0.addGroup("nested_list");
            Group inner00 = outer0.addGroup("array").addGroup("inner_list");
            inner00.addGroup("array").append("element", "a");
            inner00.addGroup("array").append("element", "b");
            outer0.addGroup("array").addGroup("inner_list").addGroup("array").append("element", "c");
            writer.write(row0);

            // [null]
            Group row1 = factory.newGroup();
            row1.addGroup("nested_list").addGroup("array");
            writer.write(row1);

            // [[]]
            Group row2 = factory.newGroup();
            row2.addGroup("nested_list").addGroup("array").addGroup("inner_list");
            writer.write(row2);

            // []
            Group row3 = factory.newGroup();
            row3.addGroup("nested_list");
            writer.write(row3);

            // null
            writer.write(factory.newGroup());
        }

        assertReadValues(file.toFile(), ImmutableList.of("nested_list"), new ArrayType(new ArrayType(VARCHAR)), Arrays.asList(
                ImmutableList.of(ImmutableList.of("a", "b"), ImmutableList.of("c")),
                singletonList(null),
                ImmutableList.of(ImmutableList.of()),
                ImmutableList.of(),
                null));
        assertReadValues(file.toFile(), ImmutableList.of("nested_list"), new ArrayType(rowType(field("inner_list", new ArrayType(VARCHAR)))), Arrays.asList(
                ImmutableList.of(ImmutableList.of(ImmutableList.of("a", "b")), ImmutableList.of(ImmutableList.of("c"))),
                ImmutableList.of(singletonList(null)),
                ImmutableList.of(ImmutableList.of(ImmutableList.of())),
                ImmutableList.of(),
                null));
    }

    @Test
    void testReadMetadataWithSplitOffset()
            throws IOException
    {
        // Write a file with 100 rows per row-group
        List<String> columnNames = ImmutableList.of("columna", "columnb");
        List<Type> types = ImmutableList.of(INTEGER, BIGINT);

        ParquetDataSource dataSource = new TestingParquetDataSource(
                writeParquetFile(
                        ParquetWriterOptions.builder()
                                .setMaxBlockSize(DataSize.ofBytes(1000))
                                .build(),
                        types,
                        columnNames,
                        generateInputPages(types, 100, 5)),
                ParquetReaderOptions.defaultOptions());

        // Read both columns, 1 row group
        ParquetMetadata parquetMetadata = MetadataReader.readFooter(dataSource, Optional.empty());
        List<BlockMetadata> columnBlocks = parquetMetadata.getBlocks(0, 800);
        assertThat(columnBlocks.size()).isEqualTo(1);
        assertThat(columnBlocks.getFirst().columns().size()).isEqualTo(2);
        assertThat(columnBlocks.getFirst().rowCount()).isEqualTo(100);

        // Read both columns, half row groups
        parquetMetadata = MetadataReader.readFooter(dataSource, Optional.empty());
        columnBlocks = parquetMetadata.getBlocks(0, 2500);
        assertThat(columnBlocks.stream().allMatch(block -> block.columns().size() == 2)).isTrue();
        assertThat(columnBlocks.stream().mapToLong(BlockMetadata::rowCount).sum()).isEqualTo(300);

        // Read both columns, all row groups
        parquetMetadata = MetadataReader.readFooter(dataSource, Optional.empty());
        columnBlocks = parquetMetadata.getBlocks();
        assertThat(columnBlocks.stream().allMatch(block -> block.columns().size() == 2)).isTrue();
        assertThat(columnBlocks.stream().mapToLong(BlockMetadata::rowCount).sum()).isEqualTo(500);
    }

    @Test
    void testMaxFooterReadSize()
            throws IOException
    {
        // Write a file with 10 rows per row-group
        List<String> columnNames = ImmutableList.of("columna", "columnb");
        List<Type> types = ImmutableList.of(INTEGER, BIGINT);

        ParquetDataSource dataSource = new TestingParquetDataSource(
                writeParquetFile(
                        ParquetWriterOptions.builder()
                                .setMaxBlockSize(DataSize.ofBytes(10))
                                .build(),
                        types,
                        columnNames,
                        generateInputPages(types, 10, 50)),
                ParquetReaderOptions.defaultOptions());

        ParquetReaderOptions readerOptions = ParquetReaderOptions.builder()
                .withMaxFooterReadSize(DataSize.ofBytes(1000))
                .build();

        assertThatThrownBy(() -> MetadataReader.readFooter(dataSource, readerOptions, Optional.empty(), Optional.empty()))
                .hasMessageMatching(".* Parquet footer size .* exceeds maximum allowed size .*");
    }

    @Test
    void testFooterReadSize()
            throws IOException
    {
        List<String> columnNames = ImmutableList.of("columna", "columnb");
        List<Type> types = ImmutableList.of(INTEGER, BIGINT);

        RecordingParquetDataSource dataSource = new RecordingParquetDataSource(
                writeParquetFile(
                        ParquetWriterOptions.builder()
                                .setMaxBlockSize(DataSize.ofBytes(10))
                                .build(),
                        types,
                        columnNames,
                        generateInputPages(types, 10, 50)));

        ParquetReaderOptions readerOptions = ParquetReaderOptions.builder()
                .withFooterReadSize(DataSize.ofBytes(128))
                .build();

        MetadataReader.readFooter(dataSource, readerOptions, Optional.empty(), Optional.empty());

        assertThat(dataSource.getTailReadLengths()).startsWith(128);
    }

    @Test
    void testParseFooterFromSuppliedFooterBytes()
            throws IOException
    {
        List<String> columnNames = ImmutableList.of("columna", "columnb");
        List<Type> types = ImmutableList.of(INTEGER, BIGINT);
        Slice parquetFile = writeParquetFile(
                ParquetWriterOptions.builder()
                        .setMaxBlockSize(DataSize.ofBytes(10))
                        .build(),
                types,
                columnNames,
                generateInputPages(types, 10, 50));

        RecordingParquetDataSource source = new RecordingParquetDataSource(parquetFile);
        Slice footerBytes = MetadataReader.readFooterBytes(source, ParquetReaderOptions.defaultOptions());

        ParquetMetadata metadata = MetadataReader.parseFooter(new ParquetDataSourceId("test"), parquetFile.length(), footerBytes, Optional.empty(), Optional.empty());

        // Binary statistics are decoded lazily and must outlive the supplied bytes.
        footerBytes.clear();
        List<BlockMetadata> blocks = metadata.getBlocks();
        assertThat(blocks.stream().mapToLong(BlockMetadata::rowCount).sum()).isEqualTo(500);
        assertThat(blocks.stream()
                .mapToInt(block -> ((IntStatistics) block.columns().getFirst().getStatistics()).getMax())
                .max()).hasValue(9);
    }

    private void assertReadValues(File file, List<String> columnNames, Type columnType, List<?> expectedValues)
            throws IOException
    {
        ParquetDataSource dataSource = new FileParquetDataSource(
                file,
                ParquetReaderOptions.defaultOptions());
        ParquetMetadata parquetMetadata = MetadataReader.readFooter(dataSource, Optional.empty());
        try (ParquetReader reader = createParquetReader(dataSource, parquetMetadata, newSimpleAggregatedMemoryContext(), ImmutableList.of(columnType), columnNames)) {
            SourcePage page = reader.nextPage();
            Iterator<?> expected = expectedValues.iterator();
            while (page != null) {
                Block block = page.getBlock(0);
                for (int i = 0; i < block.getPositionCount(); i++) {
                    assertThat(columnType.getObjectValue(block, i)).isEqualTo(expected.next());
                }
                page = reader.nextPage();
            }
            assertThat(expected.hasNext())
                    .describedAs("Read fewer values than expected")
                    .isFalse();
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
        public <K> Map<K, ChunkedInputStream> planRead(ListMultimap<K, DiskRange> diskRanges, AggregatedMemoryContext memoryContext, RangeMergeOptions mergeOptions)
        {
            throw new UnsupportedOperationException();
        }

        public List<Integer> getTailReadLengths()
        {
            return tailReadLengths;
        }
    }

    @Test
    public void testPresenceOnlyStructInLargeArrayShrinksBatchSize(@TempDir Path tempDir)
            throws IOException
    {
        int rowCount = 32;
        int elementsPerRow = 512;
        MessageType fileSchema = MessageTypeParser.parseMessageType(
                """
                message test {
                  optional group items (LIST) {
                    repeated group list {
                      optional group element {
                        optional int32 old;
                      }
                    }
                  }
                }
                """);
        Path file = tempDir.resolve("presence_large_array.parquet");
        SimpleGroupFactory factory = new SimpleGroupFactory(fileSchema);
        try (ParquetWriter<Group> writer = ExampleParquetWriter.builder(new LocalOutputFile(file))
                .withType(fileSchema)
                .build()) {
            for (int row = 0; row < rowCount; row++) {
                Group group = factory.newGroup();
                Group items = group.addGroup("items");
                for (int i = 0; i < elementsPerRow; i++) {
                    items.addGroup("list").addGroup("element").append("old", i);
                }
                writer.write(group);
            }
        }

        ParquetReaderOptions options = ParquetReaderOptions.builder()
                .withMaxReadBlockRowCount(rowCount)
                .withMaxReadBlockSize(DataSize.ofBytes(16 * 1024))
                .build();
        ParquetDataSource dataSource = new FileParquetDataSource(file.toFile(), options);
        ParquetMetadata metadata = MetadataReader.readFooter(dataSource, Optional.empty());
        ColumnDescriptor presenceDescriptor = metadata.getFileMetaData().getSchema()
                .getColumnDescription(new String[] {"items", "list", "element", "old"});
        RowType elementType = RowType.from(List.of(RowType.field("x", INTEGER)));
        ArrayType arrayType = new ArrayType(elementType);
        GroupField elementField = new GroupField(
                elementType,
                1,
                3,
                false,
                ImmutableList.of(Optional.empty()),
                Optional.of(new PresenceField(1, presenceDescriptor)));
        GroupField listGroupField = new GroupField(
                arrayType,
                0,
                1,
                false,
                ImmutableList.of(Optional.of(elementField)));
        Map<List<String>, ColumnDescriptor> descriptorsByPath = getDescriptors(metadata.getFileMetaData().getSchema(), metadata.getFileMetaData().getSchema());
        TupleDomainParquetPredicate predicate = buildPredicate(metadata.getFileMetaData().getSchema(), TupleDomain.all(), descriptorsByPath, UTC);
        List<RowGroupInfo> rowGroups = getFilteredRowGroups(
                0,
                dataSource.getEstimatedSize(),
                dataSource,
                metadata,
                ImmutableList.of(TupleDomain.all()),
                ImmutableList.of(predicate),
                descriptorsByPath,
                UTC,
                1000,
                options,
                newSimpleAggregatedMemoryContext());

        try (ParquetReader reader = new ParquetReader(
                Optional.ofNullable(metadata.getFileMetaData().getCreatedBy()),
                ImmutableList.of(new Column("items", listGroupField)),
                false,
                rowGroups,
                dataSource,
                UTC,
                newSimpleAggregatedMemoryContext(),
                options,
                RuntimeException::new,
                ImmutableList.of(),
                Optional.empty(),
                Optional.empty())) {
            int totalRows = 0;
            int maxObservedBatchSize = 0;
            int batchCount = 0;
            SourcePage page;
            while ((page = reader.nextPage()) != null) {
                totalRows += page.getPositionCount();
                maxObservedBatchSize = max(maxObservedBatchSize, page.getPositionCount());
                batchCount++;
                ArrayBlock arrays = (ArrayBlock) page.getBlock(0);
                for (int position = 0; position < page.getPositionCount(); position++) {
                    assertThat(arrays.isNull(position)).isFalse();
                    assertThat(arrays.getArray(position).getPositionCount()).isEqualTo(elementsPerRow);
                }
            }
            assertThat(totalRows).isEqualTo(rowCount);
            // Without presence-level size accounting, batches double up to rowCount (1, 2, 4, 8, 16).
            assertThat(maxObservedBatchSize).isLessThan(16);
            assertThat(batchCount).isGreaterThan(5);
        }
    }

    @Test
    public void testPresenceOnlyStructAcrossRowGroupsWithPredicate(@TempDir Path tempDir)
            throws IOException
    {
        int rowsPerRowGroup = 200;
        int totalRowCount = rowsPerRowGroup * 2;
        int pageRowCount = 50;
        int minId = 100;
        MessageType fileSchema = MessageTypeParser.parseMessageType(
                """
                message test {
                  required int32 id;
                  optional group meta {
                    optional int32 old;
                  }
                }
                """);
        Path file = tempDir.resolve("presence_row_groups.parquet");
        SimpleGroupFactory factory = new SimpleGroupFactory(fileSchema);
        try (ParquetWriter<Group> writer = ExampleParquetWriter.builder(new LocalOutputFile(file))
                .withType(fileSchema)
                .withRowGroupRowCountLimit(rowsPerRowGroup)
                .withPageRowCountLimit(pageRowCount)
                .withDictionaryEncoding(false)
                .build()) {
            for (int row = 0; row < totalRowCount; row++) {
                Group group = factory.newGroup().append("id", row);
                if (row % 3 != 0) {
                    group.addGroup("meta").append("old", row);
                }
                writer.write(group);
            }
        }

        ParquetReaderOptions options = ParquetReaderOptions.builder()
                .withMaxReadBlockRowCount(32)
                .build();
        ParquetDataSource dataSource = new FileParquetDataSource(file.toFile(), options);
        ParquetMetadata metadata = MetadataReader.readFooter(dataSource, Optional.empty());
        assertThat(metadata.getBlocks()).hasSize(2);
        MessageType schema = metadata.getFileMetaData().getSchema();
        ColumnDescriptor idDescriptor = schema.getColumnDescription(new String[] {"id"});
        ColumnDescriptor presenceDescriptor = schema.getColumnDescription(new String[] {"meta", "old"});
        Map<List<String>, ColumnDescriptor> descriptorsByPath = getDescriptors(schema, schema);
        TupleDomain<ColumnDescriptor> domain = TupleDomain.withColumnDomains(ImmutableMap.of(
                idDescriptor, Domain.create(ValueSet.ofRanges(Range.greaterThanOrEqual(INTEGER, (long) minId)), false)));
        TupleDomainParquetPredicate predicate = buildPredicate(schema, domain, descriptorsByPath, UTC);
        List<RowGroupInfo> rowGroups = getFilteredRowGroups(
                0,
                dataSource.getEstimatedSize(),
                dataSource,
                metadata,
                ImmutableList.of(domain),
                ImmutableList.of(predicate),
                descriptorsByPath,
                UTC,
                1000,
                options,
                newSimpleAggregatedMemoryContext());
        assertThat(rowGroups).hasSize(2);

        PrimitiveField idField = new PrimitiveField(INTEGER, true, idDescriptor, 1);
        RowType metaType = RowType.from(List.of(RowType.field("x", INTEGER)));
        GroupField metaField = new GroupField(
                metaType,
                0,
                1,
                false,
                ImmutableList.of(Optional.empty()),
                Optional.of(new PresenceField(2, presenceDescriptor)));

        try (ParquetReader reader = new ParquetReader(
                Optional.ofNullable(metadata.getFileMetaData().getCreatedBy()),
                ImmutableList.of(new Column("id", idField), new Column("meta", metaField)),
                false,
                rowGroups,
                dataSource,
                UTC,
                newSimpleAggregatedMemoryContext(),
                options,
                RuntimeException::new,
                ImmutableList.of(predicate),
                Optional.empty(),
                Optional.empty())) {
            List<Integer> seenIds = new ArrayList<>();
            int batchIndex = 0;
            int loadedBatches = 0;
            int skippedBatches = 0;
            SourcePage page;
            while ((page = reader.nextPage()) != null) {
                Block idBlock = page.getBlock(0);
                // Intentionally skip loading meta on every second batch to exercise skipped batches on the levels-only reader.
                boolean loadMeta = (batchIndex++ % 2 == 0);
                RowBlock metaBlock = loadMeta ? (RowBlock) page.getBlock(1) : null;
                if (loadMeta) {
                    loadedBatches++;
                }
                else {
                    skippedBatches++;
                }
                for (int position = 0; position < page.getPositionCount(); position++) {
                    int id = INTEGER.getInt(idBlock, position);
                    seenIds.add(id);
                    if (loadMeta) {
                        assertThat(metaBlock.isNull(position)).isEqualTo(id % 3 == 0);
                    }
                }
            }
            assertThat(loadedBatches).isGreaterThan(1);
            assertThat(skippedBatches).isGreaterThan(0);
            assertThat(seenIds).containsExactlyElementsOf(IntStream.range(minId, totalRowCount).boxed().toList());
        }
    }
}
