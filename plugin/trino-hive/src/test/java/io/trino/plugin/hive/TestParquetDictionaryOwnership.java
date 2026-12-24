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
package io.trino.plugin.hive;

import io.airlift.units.DataSize;
import io.trino.filesystem.local.LocalFileSystemFactory;
import io.trino.memory.context.LocalMemoryContext;
import io.trino.operator.GroupedTopNRowNumberBuilder;
import io.trino.parquet.ParquetDataSource;
import io.trino.parquet.ParquetReaderOptions;
import io.trino.parquet.PrimitiveField;
import io.trino.parquet.metadata.BlockMetadata;
import io.trino.parquet.reader.ColumnReader;
import io.trino.parquet.reader.FileParquetDataSource;
import io.trino.parquet.reader.MetadataReader;
import io.trino.parquet.reader.ParquetReader;
import io.trino.parquet.reader.flat.DictionaryDecoder;
import io.trino.parquet.reader.flat.FlatColumnReader;
import io.trino.parquet.writer.ParquetWriter;
import io.trino.parquet.writer.ParquetWriterOptions;
import io.trino.plugin.base.metrics.FileFormatDataSourceStats;
import io.trino.plugin.hive.DictionaryOwnershipSupport.Arrival;
import io.trino.plugin.hive.DictionaryOwnershipSupport.CheckedFile;
import io.trino.plugin.hive.DictionaryOwnershipSupport.DictionarySplitRun;
import io.trino.plugin.hive.DictionaryOwnershipSupport.ForwardingWithPageMemory;
import io.trino.plugin.hive.DictionaryOwnershipSupport.PageAccounting;
import io.trino.plugin.hive.StagedHiveScan.Route;
import io.trino.plugin.hive.parquet.ParquetPageSource;
import io.trino.plugin.hive.parquet.ParquetPageSourceFactory;
import io.trino.plugin.hive.parquet.ParquetReaderConfig;
import io.trino.spi.block.Block;
import io.trino.spi.block.VariableWidthBlock;
import io.trino.spi.connector.ConnectorPageSource;
import io.trino.spi.connector.ConnectorPageSource.WithPageMemory;
import io.trino.spi.connector.MemoryContext;
import io.trino.spi.connector.SourcePage;
import io.trino.split.PageSourceProvider;
import org.apache.parquet.format.CompressionCodec;
import org.apache.parquet.hadoop.metadata.CompressionCodecName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.io.OutputStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.ScheduledExecutorService;

import static io.airlift.slice.SizeOf.sizeOf;
import static io.airlift.units.DataSize.Unit.MEGABYTE;
import static io.trino.parquet.ParquetTestUtils.createParquetWriter;
import static io.trino.plugin.hive.DictionaryOwnershipSupport.CALIBRATION_LIMIT;
import static io.trino.plugin.hive.DictionaryOwnershipSupport.COLUMNS;
import static io.trino.plugin.hive.DictionaryOwnershipSupport.DICTIONARY_BYTES;
import static io.trino.plugin.hive.DictionaryOwnershipSupport.NAMES;
import static io.trino.plugin.hive.DictionaryOwnershipSupport.STRIPE_ROWS;
import static io.trino.plugin.hive.DictionaryOwnershipSupport.TYPES;
import static io.trino.plugin.hive.DictionaryOwnershipSupport.WINNERS;
import static io.trino.plugin.hive.DictionaryOwnershipSupport.assertPartialDictionaryCoverage;
import static io.trino.plugin.hive.DictionaryOwnershipSupport.noopControl;
import static io.trino.plugin.hive.DictionaryOwnershipSupport.openPageSource;
import static io.trino.plugin.hive.DictionaryOwnershipSupport.payload;
import static io.trino.plugin.hive.DictionaryOwnershipSupport.roundUp64KiB;
import static io.trino.plugin.hive.DictionaryOwnershipSupport.verifyDictionaryBytes;
import static io.trino.plugin.hive.DictionaryOwnershipSupport.writeWidePages;
import static io.trino.plugin.hive.HiveStorageFormat.PARQUET;
import static io.trino.plugin.hive.StagedHiveScan.Route.BATCH;
import static io.trino.plugin.hive.StagedHiveScan.Route.STOCK;
import static io.trino.plugin.hive.StagedHiveScan.read;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.VarcharType.VARCHAR;
import static java.lang.Math.max;
import static java.util.concurrent.Executors.newSingleThreadScheduledExecutor;
import static org.assertj.core.api.Assertions.assertThat;

/// Read one real Parquet file through the Hive factory with the stock scan and the V2 scan. A control asks the
/// reader the same coverage question but passes no credit to the scan. At a limit that admits exactly the largest
/// bare peak, the credit alone decides whether V2 admits the split. Observe one split without exchanges, and inspect
/// the TopN registry only between calls, when compaction has finished.
final class TestParquetDictionaryOwnership
{
    private static final String DATA_FILE = "data/wide.parquet";
    // A transform wrapper, as Hive builds for a partitioned table, must pass the reader's coverage on
    private static final List<Arm> BARE = List.of(new Arm(STOCK, false), new Arm(BATCH, false), new Arm(BATCH, false, true));
    private static final List<Arm> SUPPRESSED = List.of(new Arm(BATCH, true));

    private record Arm(Route route, boolean suppressed, boolean transformed)
    {
        Arm(Route route, boolean suppressed)
        {
            this(route, suppressed, false);
        }
    }

    private record PageRecord(int firstRow, int rows, boolean loaded, boolean selected, long connector, long unroundedActive, long active, long covered, long topN) {}

    private record Observed(long readBytes, long peak, long peakConnector, int heldAcrossRelease, List<PageRecord> pages) {}

    @Test
    void testDictionaryCoverageDecidesAdmission(@TempDir Path directory)
            throws IOException
    {
        Path path = directory.resolve(DATA_FILE);
        Files.createDirectory(path.getParent());
        writeFile(path);
        verifyEncoding(path);
        var file = CheckedFile.of(directory, DATA_FILE);

        try (var executor = newSingleThreadScheduledExecutor()) {
            Map<Arm, Observed> calibrated = new HashMap<>();
            for (Arm arm : BARE) {
                calibrated.put(arm, new SplitRun(file, executor, arm, CALIBRATION_LIMIT).run());
            }
            for (Arm arm : SUPPRESSED) {
                calibrated.put(arm, new SplitRun(file, executor, arm, CALIBRATION_LIMIT).run());
            }
            long stockReads = calibrated.get(new Arm(STOCK, false)).readBytes();
            // The batch scan never reads the second row group's payload
            assertThat(calibrated.get(new Arm(BATCH, false)).readBytes()).isLessThan(stockReads);
            for (Arm control : SUPPRESSED) {
                Observed bare = calibrated.get(new Arm(control.route(), false));
                Observed suppressed = calibrated.get(control);
                // The control reads and reserves the same, and its scan pays for the dictionary as active memory
                assertThat(suppressed.readBytes()).isEqualTo(bare.readBytes());
                assertThat(suppressed.peakConnector()).isEqualTo(bare.peakConnector());
                assertThat(suppressed.heldAcrossRelease()).isEqualTo(bare.heldAcrossRelease());
                assertThat(suppressed.pages()).isEqualTo(bare.pages().stream()
                        .map(page -> new PageRecord(
                                page.firstRow(),
                                page.rows(),
                                page.loaded(),
                                page.selected(),
                                page.connector(),
                                page.unroundedActive() + page.covered(),
                                roundUp64KiB(page.unroundedActive() + page.covered()),
                                page.covered(),
                                page.topN()))
                        .toList());
                assertThat(bare.pages()).anyMatch(page -> page.covered() > 0);
            }

            long limit = BARE.stream()
                    .mapToLong(arm -> calibrated.get(arm).peak())
                    .max()
                    .orElseThrow();
            for (Arm arm : BARE) {
                assertThat(new SplitRun(file, executor, arm, DataSize.ofBytes(limit)).run()).isEqualTo(calibrated.get(arm));
            }
            for (Arm arm : SUPPRESSED) {
                assertThat(calibrated.get(arm).peak()).isGreaterThan(limit);
                new SplitRun(file, executor, arm, DataSize.ofBytes(limit)).assertRejected();
            }
        }
    }

    private static void writeFile(Path path)
            throws IOException
    {
        // Each row group is written as one chunk, so its single data page passes the writer's first-page encoding check.
        ParquetWriterOptions options = ParquetWriterOptions.builder()
                .setMaxRowGroupRowCount(STRIPE_ROWS)
                .setMaxDictionaryPageSize(DataSize.of(16, MEGABYTE))
                .build();
        try (OutputStream output = Files.newOutputStream(path);
                ParquetWriter writer = createParquetWriter(output, options, TYPES, NAMES, CompressionCodec.UNCOMPRESSED)) {
            writeWidePages(STRIPE_ROWS, writer::write);
        }
    }

    private static void verifyEncoding(Path path)
            throws IOException
    {
        verifyDictionaryBytes();
        try (ParquetDataSource dataSource = new FileParquetDataSource(path.toFile(), ParquetReaderOptions.defaultOptions())) {
            List<BlockMetadata> rowGroups = MetadataReader.readFooter(dataSource, Optional.empty()).getBlocks();
            assertThat(rowGroups).hasSize(2).allSatisfy(rowGroup -> {
                assertThat(rowGroup.rowCount()).isEqualTo(STRIPE_ROWS);
                var payload = rowGroup.columns().get(1);
                assertThat(payload.getPath().toDotString()).isEqualTo("payload");
                assertThat(payload.getCodec()).isEqualTo(CompressionCodecName.UNCOMPRESSED);
                // The reader produces dictionary blocks only when every data page is dictionary encoded
                assertThat(payload.getEncodingStats().hasDictionaryPages()).isTrue();
                assertThat(payload.getEncodingStats().hasNonDictionaryEncodedPages()).isFalse();
            });
        }
    }

    private static final class SplitRun
            extends DictionarySplitRun
    {
        private final CheckedFile file;
        private final Arm arm;
        private final Set<Integer> dictionaryArrays = new HashSet<>();
        private final Set<Integer> dictionaryOffsets = new HashSet<>();
        private final int[] rowGroupDictionaries = new int[2];
        private final List<PageRecord> pages = new ArrayList<>();

        private ParquetPageSource source;
        private ParquetReader reader;
        private boolean sourceClosed;
        private SourcePage currentPage;
        // The page the scan holds, which is the reader's page unless a transform wraps it
        private SourcePage scanPage;
        private int pageRows;
        // Negative until the scan asks for the current page's coverage
        private long covered = -1;
        private GroupedTopNRowNumberBuilder heap;
        private int held;

        SplitRun(CheckedFile file, ScheduledExecutorService executor, Arm arm, DataSize limit)
        {
            super(executor, arm.route(), Arrival.EARLY, limit);
            this.file = file;
            this.arm = arm;
        }

        @Override
        protected boolean enforceActiveBound()
        {
            return !arm.suppressed();
        }

        Observed run()
                throws IOException
        {
            try (var _ = file.check()) {
                return runSplit();
            }
        }

        // The refusal must reach the driver's caller as a failure, never end the scan as if the data had run out
        void assertRejected()
        {
            assertMemoryRejected(this::run, false);
            // The scan asked while the reader still reserved the dictionary that the credit would cover
            assertThat(covered).isPositive();
            assertThat(outputRows).isZero();
        }

        private Observed runSplit()
        {
            try {
                execute(provider(), noopControl(), this::observe, this::beforeOutput);
                long readBytes = assertCompletedRun();
                // Winners were held across the advance to the second row group and across the end of the data
                assertThat(held).isEqualTo(2);
                int winnerBytes = 0;
                for (int key = 0; key < WINNERS; key++) {
                    winnerBytes += payload(key).length();
                }
                // TopN installs each winner once, in storage of its own
                assertThat(copiedValues).isEqualTo(WINNERS);
                assertThat(copiedBytes).isEqualTo(winnerBytes);
                return new Observed(readBytes, peak, peakConnector, held, List.copyOf(pages));
            }
            finally {
                currentPage = null;
                scanPage = null;
                finishDriver(() -> {
                    // The reader released everything on both paths
                    assertThat(sourceClosed).isTrue();
                    assertThat(source.getMemoryUsage()).isZero();
                });
            }
        }

        private static ParquetPageSource open(CheckedFile file, MemoryContext memory)
        {
            var factory = new ParquetPageSourceFactory(new LocalFileSystemFactory(file.directory()), new FileFormatDataSourceStats(), Optional.empty(), new ParquetReaderConfig(), new HiveConfig());
            return (ParquetPageSource) openPageSource(factory, file, PARQUET, memory);
        }

        private PageSourceProvider provider()
        {
            return (_, _, _, _, columns, _, memory) -> {
                assertThat(columns).isEqualTo(COLUMNS);
                ParquetPageSource parquet = open(file, memory);
                source = parquet;
                reader = (ParquetReader) read(parquet, "parquetReader");
                ConnectorPageSource scanned = arm.transformed() ? TransformConnectorPageSource.builder().column(0).column(1).forceTransforms().build(parquet) : parquet;
                return new ForwardingWithPageMemory()
                {
                    private SourcePage previous;

                    @Override
                    protected ConnectorPageSource delegate()
                    {
                        return scanned;
                    }

                    @Override
                    public SourcePage getNextSourcePage()
                    {
                        assertThat(activeBytes()).isZero();
                        assertThat(currentPage).isNull();
                        int rowGroup = rowGroup();
                        long readerBytes = parquet.getMemoryUsage();
                        long dictionaryBytes = rowGroup < 0 ? 0 : payloadMemory().getBytes();
                        long live = heap == null ? 0 : recordHeap(heap, 0, SplitRun.this::verifyDetached);
                        long topN = topNBytes();
                        SourcePage scan = scanned.getNextSourcePage();
                        SourcePage page = scan != null && arm.transformed() ? (SourcePage) read(scan, "sourcePage") : scan;
                        if (previous != null) {
                            // Advancing the reader ends the coverage of the earlier page
                            assertThat(parquet.coveredBytes(memory, previous)).isZero();
                        }
                        previous = page;
                        if (heap != null && (page == null || rowGroup() != rowGroup)) {
                            // The reader released its dictionary while TopN still pays for winners copied from it
                            assertThat(parquet.getMemoryUsage()).isLessThanOrEqualTo(readerBytes - dictionaryBytes);
                            assertThat(recordHeap(heap, 0, SplitRun.this::verifyDetached)).isEqualTo(live);
                            assertThat(topNBytes()).isEqualTo(topN).isGreaterThanOrEqualTo(live);
                            held++;
                        }
                        if (page == null) {
                            return null;
                        }
                        currentPage = page;
                        scanPage = scan;
                        pageRows = page.getPositionCount();
                        covered = -1;
                        return scan;
                    }

                    @Override
                    public long coveredBytes(MemoryContext context, SourcePage page)
                    {
                        assertThat(context).isSameAs(memory);
                        assertThat(page).isSameAs(scanPage);
                        var withPageMemory = (WithPageMemory) scanned;
                        assertThat(withPageMemory.coveredBytes(MemoryContext.NO_LIMIT, page)).isZero();
                        covered = withPageMemory.coveredBytes(context, page);
                        assertThat(covered).isEqualTo(shareable());
                        return arm.suppressed() ? 0 : covered;
                    }

                    @Override
                    public void close()
                            throws IOException
                    {
                        scanned.close();
                        sourceClosed = true;
                        if (previous != null) {
                            assertThat(parquet.coveredBytes(memory, previous)).isZero();
                        }
                    }
                };
            };
        }

        private void observe(GroupedTopNRowNumberBuilder builder)
        {
            heap = builder;
            int rowGroup = rowGroup();
            assertThat(rowGroup).isEqualTo(rows / STRIPE_ROWS);
            // Looking at the populated slots avoids forcing a skipped read via getBlock or getPage.
            Block[] blocks = (Block[]) read(currentPage, "blocks");
            Object selection = read(currentPage, "selectedPositions");
            int[] positions = (int[]) read(selection, "positions");
            int offset = (int) read(selection, "positionsOffset");
            // TopN narrows a batch page with some losing rows, and the reader may accept that selection
            boolean selected = positions != null;
            Block keys = blocks[0];
            assertThat(keys.getPositionCount()).isEqualTo(currentPage.getPositionCount());
            for (int position = 0; position < keys.getPositionCount(); position++) {
                assertThat(BIGINT.getLong(keys, position)).isEqualTo(rows + (selected ? positions[offset + position] : position));
            }
            boolean loaded = blocks[1] != null;
            // The batch scan reads the payload only for pages that hold winners
            assertThat(loaded).isEqualTo(route != BATCH || rows < WINNERS);
            if (loaded) {
                recordDictionary(rowGroup);
                // Verify the entire input once on already loaded blocks, without forcing a lazy read.
                if (route == STOCK && limit.equals(CALIBRATION_LIMIT)) {
                    for (int position = 0; position < pageRows; position++) {
                        assertThat(VARCHAR.getSlice(blocks[1], position).toStringUtf8()).isEqualTo(payload(rows + position));
                    }
                }
            }
            long shareable = shareable();
            // The stock scan never asks. A V2 scan asks after each load and selection.
            assertThat(covered).isEqualTo(route == STOCK ? -1 : shareable);
            long credit = route == STOCK || arm.suppressed() ? 0 : shareable;
            PageAccounting accounting = assertPageAccounting(source.getMemoryUsage(), scanPage, credit, builder);
            int firstRow = rows;
            rows += pageRows;
            recordHeap(builder, pageRows, this::verifyDetached);
            pages.add(new PageRecord(firstRow, pageRows, loaded, selected, accounting.connector(), accounting.unroundedActive(), accounting.active(), max(covered, 0), accounting.topN()));
            currentPage = null;
            scanPage = null;
        }

        // Count the reader's dictionary arrays that the loaded payload references, by identity, apart from the reader's own check.
        private long shareable()
        {
            Block payload = ((Block[]) read(currentPage, "blocks"))[1];
            if (payload == null || !(read(payloadReader(), "dictionaryDecoder") instanceof DictionaryDecoder<?> decoder)) {
                return 0;
            }
            var dictionary = (VariableWidthBlock) decoder.getDictionaryBlock();
            // Decoding copies a byte array dictionary into storage of its own
            assertThat(dictionary.getRawSlice().isCompact()).isTrue();
            assertThat(dictionary.getRawSlice().byteArray()).hasSize(DICTIONARY_BYTES);
            var values = (VariableWidthBlock) payload.getUnderlyingValueBlock();
            long shared = 0;
            if (values.getRawSlice().byteArray() == dictionary.getRawSlice().byteArray()) {
                shared += sizeOf(dictionary.getRawSlice().byteArray());
            }
            if (values.getRawOffsets() == dictionary.getRawOffsets()) {
                shared += sizeOf(dictionary.getRawOffsets());
            }
            if (shared > 0) {
                assertThat(payloadMemory().getBytes()).isGreaterThanOrEqualTo(decoder.getRetainedSizeInBytes());
            }
            return shared;
        }

        private void recordDictionary(int rowGroup)
        {
            var dictionary = (VariableWidthBlock) ((DictionaryDecoder<?>) read(payloadReader(), "dictionaryDecoder")).getDictionaryBlock();
            int data = identity(dictionary.getRawSlice().byteArray());
            if (rowGroupDictionaries[rowGroup] == 0) {
                // Each row group decodes its own dictionary
                assertThat(dictionaryArrays.add(data)).isTrue();
                assertThat(dictionaryOffsets.add(identity(dictionary.getRawOffsets()))).isTrue();
                rowGroupDictionaries[rowGroup] = data;
                if (rowGroup == 0) {
                    checkDetachedCopy(dictionary);
                }
            }
            assertThat(data).isEqualTo(rowGroupDictionaries[rowGroup]);
        }

        // While the dictionary stays reserved, an equally large copy earns no credit, and each shared array earns its own size.
        private void checkDetachedCopy(VariableWidthBlock dictionary)
        {
            FlatColumnReader<?> column = (FlatColumnReader<?>) payloadReader();
            long reserved = payloadMemory().getBytes();
            long shared = sizeOf(dictionary.getRawSlice().byteArray()) + sizeOf(dictionary.getRawOffsets());
            assertThat(column.coveredBytes(dictionary)).isEqualTo(shared);
            assertPartialDictionaryCoverage(dictionary, column::coveredBytes);
            assertThat(payloadMemory().getBytes()).isEqualTo(reserved).isGreaterThanOrEqualTo(shared);
        }

        private void verifyDetached(VariableWidthBlock values)
        {
            // TopN holds its own copies, never the reader's dictionary
            assertThat(dictionaryArrays).as("dictionary retained after row %s", rows).doesNotContain(identity(values.getRawSlice().byteArray()));
            assertThat(dictionaryOffsets).doesNotContain(identity(values.getRawOffsets()));
        }

        private void beforeOutput(GroupedTopNRowNumberBuilder builder)
        {
            // The reader has released everything, and TopN alone pays for the winners
            assertBeforeOutput(builder, () -> assertThat(source.getMemoryUsage()).isZero(), this::verifyDetached);
        }

        private int rowGroup()
        {
            return (int) read(reader, "currentRowGroup");
        }

        private ColumnReader payloadReader()
        {
            var payload = (PrimitiveField) reader.getColumnFields().get(1).field();
            return (ColumnReader) ((Map<?, ?>) read(reader, "columnReaders")).get(payload.getId());
        }

        private LocalMemoryContext payloadMemory()
        {
            return (LocalMemoryContext) read(payloadReader(), "memoryContext");
        }
    }
}
