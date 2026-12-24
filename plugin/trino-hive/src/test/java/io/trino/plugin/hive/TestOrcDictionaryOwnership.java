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

import com.google.common.util.concurrent.ListenableFuture;
import io.airlift.units.DataSize;
import io.trino.execution.SplitRunner.BlockedReason;
import io.trino.execution.v2.DriverControl;
import io.trino.filesystem.local.LocalFileSystemFactory;
import io.trino.memory.context.LocalMemoryContext;
import io.trino.operator.GroupedTopNRowNumberBuilder;
import io.trino.orc.FileOrcDataSource;
import io.trino.orc.OrcReader;
import io.trino.orc.OrcReaderOptions;
import io.trino.orc.OrcRecordReader;
import io.trino.orc.OrcWriter;
import io.trino.orc.OrcWriterOptions;
import io.trino.orc.metadata.CompressionKind;
import io.trino.orc.metadata.OrcMetadataReader;
import io.trino.orc.metadata.StripeInformation;
import io.trino.orc.reader.ColumnReader;
import io.trino.orc.reader.SliceColumnReader;
import io.trino.orc.reader.SliceDictionaryColumnReader;
import io.trino.plugin.base.metrics.FileFormatDataSourceStats;
import io.trino.plugin.hive.DictionaryOwnershipSupport.Arrival;
import io.trino.plugin.hive.DictionaryOwnershipSupport.CheckedFile;
import io.trino.plugin.hive.DictionaryOwnershipSupport.DictionarySplitRun;
import io.trino.plugin.hive.DictionaryOwnershipSupport.ForwardingPageSource;
import io.trino.plugin.hive.StagedHiveScan.Route;
import io.trino.plugin.hive.orc.OrcPageSource;
import io.trino.plugin.hive.orc.OrcPageSourceFactory;
import io.trino.plugin.hive.orc.OrcReaderConfig;
import io.trino.server.PluginClassLoader;
import io.trino.server.PluginManager;
import io.trino.spi.Page;
import io.trino.spi.block.Block;
import io.trino.spi.block.DictionaryBlock;
import io.trino.spi.block.VariableWidthBlock;
import io.trino.spi.classloader.ThreadContextClassLoader;
import io.trino.spi.connector.ConnectorPageSource;
import io.trino.spi.connector.MemoryContext;
import io.trino.spi.connector.SourcePage;
import io.trino.split.PageSourceProvider;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.File;
import java.io.IOException;
import java.net.URL;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.EnumMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ScheduledExecutorService;

import static com.google.common.collect.Iterables.getOnlyElement;
import static io.airlift.concurrent.MoreFutures.getFutureValue;
import static io.airlift.slice.SizeOf.sizeOf;
import static io.airlift.units.DataSize.Unit.MEGABYTE;
import static io.trino.execution.SplitRunner.BlockedReason.MEMORY;
import static io.trino.memory.context.AggregatedMemoryContext.newSimpleAggregatedMemoryContext;
import static io.trino.orc.metadata.ColumnEncoding.ColumnEncodingKind.DICTIONARY_V2;
import static io.trino.orc.metadata.OrcMetadataWriter.TRINO_WRITER_ID;
import static io.trino.orc.metadata.Stream.StreamKind.DICTIONARY_DATA;
import static io.trino.plugin.hive.DictionaryOwnershipSupport.Arrival.EARLY;
import static io.trino.plugin.hive.DictionaryOwnershipSupport.CALIBRATION_LIMIT;
import static io.trino.plugin.hive.DictionaryOwnershipSupport.COLUMNS;
import static io.trino.plugin.hive.DictionaryOwnershipSupport.DICTIONARY_BYTES;
import static io.trino.plugin.hive.DictionaryOwnershipSupport.ENTRIES;
import static io.trino.plugin.hive.DictionaryOwnershipSupport.NAMES;
import static io.trino.plugin.hive.DictionaryOwnershipSupport.REPORT_GRANULARITY;
import static io.trino.plugin.hive.DictionaryOwnershipSupport.ROWS;
import static io.trino.plugin.hive.DictionaryOwnershipSupport.ROW_GROUP_SIZE;
import static io.trino.plugin.hive.DictionaryOwnershipSupport.STRIPE_ROWS;
import static io.trino.plugin.hive.DictionaryOwnershipSupport.TYPES;
import static io.trino.plugin.hive.DictionaryOwnershipSupport.WINNERS;
import static io.trino.plugin.hive.DictionaryOwnershipSupport.assertPartialDictionaryCoverage;
import static io.trino.plugin.hive.DictionaryOwnershipSupport.openPageSource;
import static io.trino.plugin.hive.DictionaryOwnershipSupport.payload;
import static io.trino.plugin.hive.DictionaryOwnershipSupport.roundUp64KiB;
import static io.trino.plugin.hive.DictionaryOwnershipSupport.verifyDictionaryBytes;
import static io.trino.plugin.hive.DictionaryOwnershipSupport.writeWidePages;
import static io.trino.plugin.hive.HiveStorageFormat.ORC;
import static io.trino.plugin.hive.StagedHiveScan.Route.BATCH;
import static io.trino.plugin.hive.StagedHiveScan.Route.STOCK;
import static io.trino.plugin.hive.StagedHiveScan.read;
import static io.trino.plugin.hive.StagedHiveScan.writeOrc;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.VarcharType.VARCHAR;
import static java.lang.Math.ceilDiv;
import static java.lang.Math.toIntExact;
import static java.time.ZoneOffset.UTC;
import static java.util.concurrent.Executors.newSingleThreadScheduledExecutor;
import static org.assertj.core.api.Assertions.assertThat;

/// Observe one ORC split without exchanges. The stock processor and V2 operator use the same
/// page manager. Only inspect its registry after each call, when compaction has finished.
final class TestOrcDictionaryOwnership
{
    private static final String DATA_FILE = "data/wide.orc";

    private enum Backing
    {
        SHARED,
        INDEPENDENT,
    }

    @Test
    void testDictionaryTopN(@TempDir Path directory)
            throws Exception
    {
        Path path = directory.resolve(DATA_FILE);
        Files.createDirectory(path.getParent());
        writeFile(path);
        var file = CheckedFile.of(directory, DATA_FILE);
        verifyEncoding(path);
        // The footer records the writer version, which is UNKNOWN unless the ORC classes come from a built jar
        String version = OrcWriter.class.getPackage().getImplementationVersion();
        assertThat(file.size()).isEqualTo(18_991_654 + (version == null ? "UNKNOWN" : version).length());

        // The page memory check must hold for the reader as a plugin loads it, behind its own class loader.
        try (PluginClassLoader loader = hiveLoader();
                var _ = new ThreadContextClassLoader(loader)) {
            Class<?> source = loader.loadClass(OrcPageSource.class.getName());
            assertThat(source.getClassLoader()).isSameAs(loader);
            assertThat(loader.loadClass(OrcReader.class.getName()).getClassLoader()).isSameAs(loader);
            assertThat(loader.loadClass(ConnectorPageSource.class.getName())).isSameAs(ConnectorPageSource.class);
            assertThat(ConnectorPageSource.class.isAssignableFrom(source)).isTrue();
        }

        try (var executor = newSingleThreadScheduledExecutor()) {
            for (Arrival arrival : Arrival.values()) {
                // Inspect one split synchronously. SQL statistics cannot identify the heap's backing arrays.
                Map<Route, Long> peakConnector = new EnumMap<>(Route.class);
                for (Route route : Route.values()) {
                    peakConnector.put(route, new SplitRun(file, executor, route, arrival, CALIBRATION_LIMIT, Backing.SHARED).run());
                }

                if (arrival == EARLY) {
                    try (var _ = file.check()) {
                        checkPageViews(file);
                    }
                    // The limit at which the scan first failed on this file, whose size is checked above, kept as a regression value
                    DataSize limit = DataSize.ofBytes(23_808_809);
                    for (Route route : Route.values()) {
                        new SplitRun(file, executor, route, arrival, limit, Backing.SHARED).run();
                    }
                    new SplitRun(file, executor, BATCH, arrival, limit, Backing.INDEPENDENT).assertRejected(false);
                    // One byte below the reader's first rounded reservation, its peak in the calibration run.
                    // Leave room for the earlier key read and TopN scratch.
                    new SplitRun(file, executor, BATCH, arrival, DataSize.ofBytes(peakConnector.get(BATCH) - 1), Backing.SHARED).assertRejected(true);
                }
            }
        }
    }

    private static PluginClassLoader hiveLoader()
            throws IOException
    {
        List<URL> urls = new ArrayList<>();
        for (String entry : System.getProperty("surefire.test.class.path", System.getProperty("java.class.path")).split(File.pathSeparator)) {
            urls.add(Path.of(entry).toUri().toURL());
        }
        return PluginManager.createClassLoader("orc-coverage-test", urls);
    }

    private static void writeFile(Path path)
            throws IOException
    {
        // Keep the dictionary stream larger than the tiny stripe threshold. Let the writer choose the encoding.
        var writer = writeOrc(
                path,
                NAMES,
                TYPES,
                CompressionKind.NONE,
                new OrcWriterOptions().withStripeMaxRowCount(STRIPE_ROWS).withRowGroupMaxRowCount(ROW_GROUP_SIZE),
                output -> writeWidePages(ROW_GROUP_SIZE, output::write));
        assertThat(writer.getFileRowCount()).isEqualTo(ROWS);
    }

    private static void verifyEncoding(Path path)
            throws IOException
    {
        OrcReaderOptions options = new OrcReaderOptions();
        try (var source = new FileOrcDataSource(path.toFile(), options)) {
            var reader = OrcReader.createOrcReader(source, options).orElseThrow();
            var footer = reader.getFooter();
            var column = reader.getRootColumn().getNestedColumns().get(1);
            assertThat(column.getColumnName()).isEqualTo("payload");
            assertThat(reader.getCompressionKind()).isEqualTo(CompressionKind.NONE);
            String version = OrcWriter.class.getPackage().getImplementationVersion();
            var metadata = footer.getUserMetadata();
            assertThat(metadata).containsOnlyKeys("trino.writer.version");
            String writerVersion = metadata.get("trino.writer.version").toStringUtf8();
            assertThat(writerVersion).isEqualTo(version == null ? "UNKNOWN" : version);
            assertThat(footer.getWriterId()).contains(TRINO_WRITER_ID);
            assertThat(footer.getNumberOfRows()).isEqualTo(ROWS);
            assertThat(footer.getRowsInRowGroup().orElseThrow()).isEqualTo(ROW_GROUP_SIZE);
            assertThat(footer.getStripes()).extracting(StripeInformation::getOffset).containsExactly(3L, 9_495_495L);
            int dictionaryBytes = verifyDictionaryBytes();
            assertThat(dictionaryBytes).isGreaterThan(toIntExact(options.getTinyStripeThreshold().toBytes()));
            for (var stripe : footer.getStripes()) {
                assertThat(stripe.getNumberOfRows()).isEqualTo(STRIPE_ROWS);
                long offset = stripe.getOffset() + stripe.getIndexLength() + stripe.getDataLength();
                var bytes = source.readFully(offset, toIntExact(stripe.getFooterLength()));
                var stripeFooter = new OrcMetadataReader(options).readStripeFooter(footer.getTypes(), bytes.getInput(), UTC);
                var encoding = stripeFooter.getColumnEncodings().get(column.getColumnId());
                assertThat(encoding.getColumnEncodingKind()).isEqualTo(DICTIONARY_V2);
                assertThat(encoding.getDictionarySize()).isEqualTo(ENTRIES);
                var data = getOnlyElement(stripeFooter.getStreams().stream()
                        .filter(stream -> stream.getColumnId().equals(column.getColumnId()) && stream.getStreamKind() == DICTIONARY_DATA)
                        .toList());
                assertThat(data.getLength()).isEqualTo(dictionaryBytes);
            }
        }
    }

    private static OrcPageSource open(CheckedFile file, MemoryContext memory)
    {
        var factory = new OrcPageSourceFactory(new OrcReaderConfig(), new LocalFileSystemFactory(file.directory()), new FileFormatDataSourceStats(), new HiveConfig());
        return (OrcPageSource) openPageSource(factory, file, ORC, memory);
    }

    // Check stale pages and masks separately, without keeping old pages
    // alive in the ownership census or changing the TopN selection.
    private static void checkPageViews(CheckedFile file)
    {
        var aggregate = newSimpleAggregatedMemoryContext();
        LocalMemoryContext reservation = aggregate.newLocalMemoryContext("reader");
        try {
            MemoryContext memory = reservation::setBytes;
            OrcPageSource source = open(file, memory);
            SourcePage last;
            LocalMemoryContext dictionary;
            try (source) {
                var reader = (OrcRecordReader) read(source, "recordReader");
                var payloadReader = ((ColumnReader[]) read(reader, "columnReaders"))[1];
                dictionary = (LocalMemoryContext) read(read(payloadReader, "dictionaryReader"), "memoryContext");
                SourcePage first = source.getNextSourcePage();
                assertThat(source.coveredBytes(memory, first)).isZero();
                assertThat(BIGINT.getLong(first.getBlock(0), 0)).isZero();
                assertThat(source.coveredBytes(memory, first)).isZero();
                var values = (VariableWidthBlock) first.getBlock(1);
                long shared = sizeOf(values.getRawSlice().byteArray()) + sizeOf(values.getRawOffsets());
                assertThat(source.coveredBytes(memory, first)).isEqualTo(shared);
                assertThat(source.coveredBytes(_ -> {}, first)).isZero();
                SourcePage next = source.getNextSourcePage();
                assertThat(source.coveredBytes(memory, next)).isZero();
                next.selectPositions(new int[] {1}, 0, 1);
                assertThat(source.coveredBytes(memory, next)).isZero();
                assertThat(VARCHAR.getSlice(next.getBlock(1), 0).toStringUtf8()).isEqualTo(payload(2));
                assertThat(source.coveredBytes(memory, next)).isEqualTo(shared);
                assertThat(source.coveredBytes(memory, first)).isZero();
                next.selectPositions(new int[0], 0, 0);
                assertThat(source.coveredBytes(memory, next)).isZero();
                last = source.getNextSourcePage();
                assertThat(last.getBlock(1)).isInstanceOf(DictionaryBlock.class);
                assertThat(source.coveredBytes(memory, last)).isEqualTo(shared);

                // Remasking a stale view must neither add to nor clear the current coverage.
                first.selectPositions(new int[] {0}, 0, 1);
                assertThat(source.coveredBytes(memory, last)).isEqualTo(shared);
                first.selectPositions(new int[0], 0, 0);
                assertThat(source.coveredBytes(memory, last)).isEqualTo(shared);

                last.selectPositions(new int[] {1}, 0, 1);
                assertThat(source.coveredBytes(memory, last)).isEqualTo(shared);
                var selected = (VariableWidthBlock) last.getBlock(1);
                assertThat(selected.getRawSlice().byteArray()).isSameAs(values.getRawSlice().byteArray());
                assertThat(selected.getRawOffsets()).isSameAs(values.getRawOffsets());
                assertThat(VARCHAR.getSlice(selected, 0).toStringUtf8()).isEqualTo(payload(4));
                assertThat(source.coveredBytes(memory, last)).isEqualTo(shared);
                assertThat(dictionary.getBytes()).isGreaterThanOrEqualTo(shared);
                assertThat(reservation.getBytes()).isGreaterThanOrEqualTo(dictionary.getBytes());
            }
            assertThat(source.coveredBytes(memory, last)).isZero();
            assertThat(dictionary.getBytes()).isZero();
            // Early close can leave stripe memory until the split context closes.
            assertThat(aggregate.getBytes()).isEqualTo(ceilDiv(source.getMemoryUsage(), REPORT_GRANULARITY) * REPORT_GRANULARITY);
        }
        finally {
            reservation.close();
            assertThat(aggregate.getBytes()).isZero();
            aggregate.close();
        }
    }

    private static final class SplitRun
            extends DictionarySplitRun
    {
        private final CheckedFile file;
        private final Backing backing;
        private final Set<Integer> pageBlocks = new HashSet<>();
        private final Set<Integer> idArrays = new HashSet<>();
        private final Set<Integer> inputArrays = new HashSet<>();
        private final int[] dictionaryPages = new int[2];
        private final int[] stripePages = new int[2];
        private final Dictionary[] dictionaries = new Dictionary[2];

        private SourcePage currentPage;
        private OrcPageSource currentSource;
        private LocalMemoryContext dictionaryMemory;
        private boolean controlObserved;
        private long covered;
        private int payloadBlocks;
        private int payloadPositions;

        private SplitRun(CheckedFile file, ScheduledExecutorService executor, Route route, Arrival arrival, DataSize limit, Backing backing)
        {
            super(executor, route, arrival, limit);
            this.file = file;
            this.backing = backing;
        }

        @Override
        protected boolean enforceActiveBound()
        {
            return backing == Backing.SHARED;
        }

        private void assertRejected(boolean connector)
        {
            assertMemoryRejected(this::run, connector);
            if (!connector) {
                assertThat(controlObserved).isTrue();
                assertThat(peakConnector).isEqualTo(18_874_368);
                assertThat(covered).isZero();
            }
            assertThat(rows).isZero();
        }

        // The connector's peak reservation
        private long run()
                throws IOException
        {
            try (var _ = file.check()) {
                runSplit();
            }
            return peakConnector;
        }

        private void runSplit()
        {
            try {
                try (var control = new SplitControl()) {
                    execute(provider(), control, this::observe, this::beforeOutput);
                    assertThat(control.pressure).isZero();
                }
                long readBytes = assertCompletedRun();
                assertThat(readBytes).isEqualTo(route == BATCH && arrival == EARLY ? 9_526_289 : 19_007_390);
                assertThat(stripePages[0]).isGreaterThan(1);
                assertThat(stripePages[1]).isGreaterThan(1);
                assertThat(stripePages[0] + stripePages[1]).isEqualTo(19);
                assertThat(peakConnector).isEqualTo(18_874_368);
                assertThat(dictionaryPages[0]).isGreaterThan(1);
                if (route == BATCH && arrival == EARLY) {
                    assertThat(dictionaryPages[1]).isZero();
                    assertThat(dictionaries[1]).isNull();
                    assertThat(payloadPositions).isEqualTo(31);
                    assertThat(payloadBlocks).isEqualTo(5);
                }
                else {
                    assertThat(dictionaryPages[1]).isGreaterThan(1);
                    assertThat(payloadPositions).isEqualTo(ROWS);
                    assertThat(payloadBlocks).isEqualTo(19);
                }
                assertThat(copiedValues).isEqualTo(arrival == EARLY ? 17 : 254);
                assertThat(copiedBytes).isEqualTo(arrival == EARLY ? 78_547 : 1_176_287);
            }
            finally {
                currentSource = null;
                currentPage = null;
                finishDriver(() -> {
                    if (dictionaryMemory != null) {
                        assertThat(dictionaryMemory.getBytes()).isZero();
                    }
                });
            }
        }

        private PageSourceProvider provider()
        {
            return (_, _, _, _, columns, _, memory) -> {
                assertThat(columns).isEqualTo(COLUMNS);
                OrcPageSource source = open(file, memory);
                var reader = (OrcRecordReader) read(source, "recordReader");
                var payloadReader = (SliceColumnReader) ((ColumnReader[]) read(reader, "columnReaders"))[1];
                dictionaryMemory = (LocalMemoryContext) read(read(payloadReader, "dictionaryReader"), "memoryContext");
                return new ForwardingPageSource()
                {
                    @Override
                    protected ConnectorPageSource delegate()
                    {
                        return source;
                    }

                    @Override
                    public SourcePage getNextSourcePage()
                    {
                        assertThat(activeBytes()).isZero();
                        assertThat(currentPage).isNull();
                        SourcePage page = source.getNextSourcePage();
                        if (page == null) {
                            return null;
                        }
                        assertThat(reader.getFilePosition()).isEqualTo(rows);
                        currentSource = source;
                        currentPage = page;
                        if (backing == Backing.INDEPENDENT) {
                            currentPage = independentFirstPage(source, page, memory, payloadReader);
                        }
                        return currentPage;
                    }

                    @Override
                    public long coveredBytes(MemoryContext context, SourcePage page)
                    {
                        assertThat(context).isSameAs(memory);
                        assertThat(page).isSameAs(currentPage);
                        assertThat(source.coveredBytes(MemoryContext.NO_LIMIT, page)).isZero();
                        covered = source.coveredBytes(context, page);
                        if (backing == Backing.INDEPENDENT) {
                            assertThat(connectorBytes()).isEqualTo(18_874_368);
                            assertThat(covered).isZero();
                            controlObserved = true;
                        }
                        return covered;
                    }

                    @Override
                    public void close()
                    {
                        source.close();
                        if (currentPage != null) {
                            assertThat(source.coveredBytes(memory, currentPage)).isZero();
                        }
                    }
                };
            };
        }

        // Keep the reader and its reservation unchanged. Replace just the first
        // singleton region with an equally large, independently backed region.
        private static SourcePage independentFirstPage(OrcPageSource source, SourcePage page, MemoryContext memory, SliceColumnReader reader)
        {
            assertThat(page.getPositionCount()).isOne();
            Block key = page.getBlock(0);
            var original = (VariableWidthBlock) page.getBlock(1);
            long shared = sizeOf(original.getRawSlice().byteArray()) + sizeOf(original.getRawOffsets());
            assertThat(source.coveredBytes(memory, page)).isEqualTo(shared);
            VariableWidthBlock copy = assertPartialDictionaryCoverage(original, reader::coveredBytes);
            SourcePage replacement = SourcePage.create(new Page(key, copy));
            assertThat(source.coveredBytes(memory, replacement)).isZero();
            return replacement;
        }

        private final class SplitControl
                implements DriverControl, AutoCloseable
        {
            private long pressure;

            SplitControl()
            {
                // In the 128 MiB V2 ASC replay, leave room for key reads
                // but force the first dictionary reservation to block. Revocable
                // pressure is separate from the split's user reservation peak.
                if (route != STOCK && arrival == EARLY && limit.equals(CALIBRATION_LIMIT)) {
                    pressure = pool.getFreeBytes() - DataSize.of(17, MEGABYTE).toBytes();
                    assertThat(pool.reserveRevocable(task.getTaskId(), pressure).isDone()).isTrue();
                }
            }

            @Override
            public void checkpoint() {}

            @Override
            public void await(ListenableFuture<?> future, BlockedReason reason)
            {
                if (!future.isDone()) {
                    assertThat(pressure).isPositive();
                    assertThat(reason).isEqualTo(MEMORY);
                    assertThat(future).isSameAs(StagedHiveScan.read(pool, "future"));
                    assertThat(future).isSameAs(StagedHiveScan.operatorMemoryFuture(driver, 0));
                    assertThat(rows).isZero();
                    assertThat(connectorBytes()).isEqualTo(18_874_368);
                    assertThat(dictionaryMemory.getBytes()).isGreaterThanOrEqualTo(covered);
                    assertThat(covered).isEqualTo(9_489_336);
                    assertThat(currentPage.getRetainedSizeInBytes() - covered).isEqualTo(536);
                    long active = activeBytes();
                    assertThat(active).isEqualTo(roundUp64KiB(536));
                    releasePressure();
                    assertThat(StagedHiveScan.operatorMemoryFuture(driver, 0).isDone()).isTrue();
                    assertThat(activeBytes()).isEqualTo(active);
                    assertThat(dictionaryMemory.getBytes()).isGreaterThanOrEqualTo(covered);
                }
                assertThat(future.isDone()).as("Unexpected wait for %s", reason).isTrue();
                getFutureValue(future);
            }

            @Override
            public void close()
            {
                releasePressure();
            }

            private void releasePressure()
            {
                if (pressure != 0) {
                    pool.freeRevocable(task.getTaskId(), pressure);
                    pressure = 0;
                }
            }

            @Override
            public void observe(ListenableFuture<?> future)
            {
                assertThat(future.isDone()).isTrue();
                getFutureValue(future);
            }
        }

        private void observe(GroupedTopNRowNumberBuilder builder)
        {
            int stripe = rows / STRIPE_ROWS;
            int count = currentPage.getPositionCount();
            stripePages[stripe]++;
            // Looking at the populated slots avoids forcing a skipped read via getBlock or getPage.
            Block[] blocks = (Block[]) read(currentPage, "blocks");
            assertThat(blocks[0].getPositionCount()).isEqualTo(count);
            assertThat(BIGINT.getLong(blocks[0], 0)).isEqualTo(rows);
            assertThat(BIGINT.getLong(blocks[0], count - 1)).isEqualTo(rows + count - 1);
            boolean loaded = blocks[1] != null;
            assertThat(loaded).isEqualTo(route != BATCH || arrival != EARLY || rows < WINNERS);
            var reader = (OrcRecordReader) read(currentSource, "recordReader");
            Object column = ((ColumnReader[]) read(reader, "columnReaders"))[1];
            var dictionary = (SliceDictionaryColumnReader) read(column, "currentReader");
            if (loaded) {
                recordDictionary(stripe, blocks[1], dictionary);
                // Verify the entire input once on already loaded blocks, without forcing a lazy read.
                if (route == STOCK && arrival == EARLY && limit.equals(CALIBRATION_LIMIT)) {
                    for (int position = 0; position < count; position++) {
                        int key = rows + position;
                        assertThat(BIGINT.getLong(blocks[0], position)).isEqualTo(key);
                        assertThat(VARCHAR.getSlice(blocks[1], position).toStringUtf8()).isEqualTo(payload(key));
                    }
                }
                payloadBlocks++;
                payloadPositions += count;
            }
            else {
                // startStripe alone does not drop the last opened dictionary.
                assertThat(identity(read(dictionary, "dictionaryData"))).isEqualTo(dictionaries[0].data());
                assertThat(identity(read(dictionary, "dictionaryBlock"))).isEqualTo(dictionaries[0].block());
                assertThat(identity(read(dictionary, "dictionaryOffsetVector"))).isEqualTo(dictionaries[0].offsets());
            }
            assertThat(read(dictionary, "memoryContext")).isSameAs(dictionaryMemory);
            assertThat(dictionaryMemory.getBytes()).isEqualTo(dictionary.getRetainedSizeInBytes());
            long readerBytes = currentSource.getMemoryUsage();
            assertThat(readerBytes).isGreaterThanOrEqualTo(dictionaryMemory.getBytes());
            long overlap = 0;
            if (loaded && route != STOCK) {
                overlap = sizeOf((byte[]) read(dictionary, "dictionaryData")) + sizeOf((int[]) read(dictionary, "dictionaryOffsetVector"));
                assertThat(dictionaryMemory.getBytes()).isGreaterThanOrEqualTo(overlap);
            }
            assertThat(covered).isEqualTo(overlap);
            assertPageAccounting(readerBytes, currentPage, overlap, builder);
            rows += count;
            recordHeap(builder, count, this::verifyDetached);
            currentPage = null;
            currentSource = null;
        }

        private record Dictionary(int block, int data, int offsets) {}

        private void recordDictionary(int stripe, Block block, SliceDictionaryColumnReader reader)
        {
            assertThat(pageBlocks.add(identity(block))).isTrue();
            assertThat(block.getPositionCount()).isEqualTo(currentPage.getPositionCount());
            var values = (VariableWidthBlock) block.getUnderlyingValueBlock();
            var dictionary = (VariableWidthBlock) read(reader, "dictionaryBlock");
            byte[] data = values.getRawSlice().byteArray();
            int[] offsets = values.getRawOffsets();
            assertThat(data).isSameAs(read(reader, "dictionaryData")).hasSize(DICTIONARY_BYTES);
            assertThat(offsets).isSameAs(read(reader, "dictionaryOffsetVector"));
            assertThat(dictionary.getRawSlice().byteArray()).isSameAs(data);
            assertThat(dictionary.getRawOffsets()).isSameAs(offsets);
            assertThat(dictionary.getPositionCount()).isEqualTo(ENTRIES + 1);
            assertThat(dictionary.isNull(ENTRIES)).isTrue();
            // DictionaryBlock.create returns a one-position region for singleton pages.
            if (block.getPositionCount() > 1) {
                assertThat(block).isInstanceOf(DictionaryBlock.class);
                assertThat(idArrays.add(identity(((DictionaryBlock) block).getRawIds()))).isTrue();
                assertThat(values).isSameAs(dictionary);
                dictionaryPages[stripe]++;
            }

            Dictionary seen = new Dictionary(identity(dictionary), identity(data), identity(offsets));
            if (dictionaries[stripe] == null) {
                assertThat(inputArrays.add(seen.data())).isTrue();
                if (stripe > 0) {
                    assertThat(seen.block()).isNotEqualTo(dictionaries[0].block());
                    assertThat(seen.offsets()).isNotEqualTo(dictionaries[0].offsets());
                }
                dictionaries[stripe] = seen;
            }
            assertThat(seen).isEqualTo(dictionaries[stripe]);
        }

        private void verifyDetached(VariableWidthBlock values)
        {
            assertThat(inputArrays).as("stripe retained after row %s", rows).doesNotContain(identity(values.getRawSlice().byteArray()));
            for (Dictionary dictionary : dictionaries) {
                if (dictionary != null) {
                    assertThat(identity(values)).isNotEqualTo(dictionary.block());
                    assertThat(identity(values.getRawOffsets())).isNotEqualTo(dictionary.offsets());
                }
            }
        }

        private void beforeOutput(GroupedTopNRowNumberBuilder builder)
        {
            assertBeforeOutput(builder, () -> assertThat(dictionaryMemory.getBytes()).isZero(), this::verifyDetached);
        }
    }
}
