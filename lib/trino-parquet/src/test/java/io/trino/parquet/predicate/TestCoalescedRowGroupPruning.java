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
package io.trino.parquet.predicate;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableListMultimap;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ImmutableSet;
import com.google.common.util.concurrent.ListenableFuture;
import io.airlift.slice.Slice;
import io.airlift.units.DataSize;
import io.trino.memory.context.AggregatedMemoryContext;
import io.trino.memory.context.MemoryReservationHandler;
import io.trino.parquet.Column;
import io.trino.parquet.DiskRange;
import io.trino.parquet.ParquetPrefetchLimiter;
import io.trino.parquet.ParquetReaderOptions;
import io.trino.parquet.crypto.DecryptionKeyRetriever;
import io.trino.parquet.crypto.FileDecryptionProperties;
import io.trino.parquet.metadata.BlockMetadata;
import io.trino.parquet.metadata.ColumnChunkMetadata;
import io.trino.parquet.metadata.IndexReference;
import io.trino.parquet.metadata.ParquetMetadata;
import io.trino.parquet.predicate.TupleDomainParquetPredicate.GuardedDomain;
import io.trino.parquet.reader.ChunkedInputStream;
import io.trino.parquet.reader.MetadataReader;
import io.trino.parquet.reader.ParquetColumnChunkIterator;
import io.trino.parquet.reader.ParquetReader;
import io.trino.parquet.reader.RowGroupInfo;
import io.trino.parquet.reader.TrackingParquetDataSource;
import io.trino.spi.block.Block;
import io.trino.spi.connector.MemoryContext;
import io.trino.spi.connector.SourcePage;
import io.trino.spi.metrics.Metrics;
import io.trino.spi.predicate.Domain;
import io.trino.spi.predicate.TupleDomain;
import org.apache.hadoop.conf.Configuration;
import org.apache.parquet.column.ColumnDescriptor;
import org.apache.parquet.crypto.ColumnEncryptionProperties;
import org.apache.parquet.crypto.FileEncryptionProperties;
import org.apache.parquet.crypto.ParquetCipher;
import org.apache.parquet.example.data.Group;
import org.apache.parquet.example.data.simple.SimpleGroupFactory;
import org.apache.parquet.format.ColumnMetaData;
import org.apache.parquet.format.Util;
import org.apache.parquet.hadoop.ParquetWriter;
import org.apache.parquet.hadoop.example.ExampleParquetWriter;
import org.apache.parquet.hadoop.metadata.ColumnPath;
import org.apache.parquet.internal.column.columnindex.OffsetIndex;
import org.apache.parquet.io.LocalOutputFile;
import org.apache.parquet.io.MessageColumnIO;
import org.apache.parquet.schema.MessageType;
import org.apache.parquet.schema.MessageTypeParser;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.IOException;
import java.io.InterruptedIOException;
import java.lang.management.ManagementFactory;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Consumer;
import java.util.function.LongConsumer;
import java.util.function.LongPredicate;
import java.util.function.Predicate;

import static com.google.common.util.concurrent.Futures.immediateVoidFuture;
import static io.airlift.slice.Slices.wrappedBuffer;
import static io.airlift.units.DataSize.Unit.KILOBYTE;
import static io.trino.memory.context.AggregatedMemoryContext.newAggregatedMemoryContext;
import static io.trino.memory.context.AggregatedMemoryContext.newRootAggregatedMemoryContext;
import static io.trino.parquet.ParquetTestUtils.rewriteFooter;
import static io.trino.parquet.ParquetTypeUtils.constructField;
import static io.trino.parquet.ParquetTypeUtils.getColumnIO;
import static io.trino.parquet.ParquetTypeUtils.getDescriptors;
import static io.trino.parquet.predicate.PredicateUtils.buildPredicate;
import static io.trino.parquet.predicate.PredicateUtils.getFilteredRowGroups;
import static io.trino.spi.predicate.TupleDomain.withColumnDomains;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.testing.assertions.Assert.assertEqualsIgnoreOrder;
import static java.lang.Math.toIntExact;
import static java.nio.charset.StandardCharsets.UTF_8;
import static java.util.concurrent.TimeUnit.SECONDS;
import static org.apache.parquet.hadoop.ParquetFileWriter.Mode.OVERWRITE;
import static org.assertj.core.api.Assertions.assertThat;
import static org.joda.time.DateTimeZone.UTC;

public class TestCoalescedRowGroupPruning
{
    private static final ParquetReaderOptions NO_FOOTER_PREFETCH = ParquetReaderOptions.builder()
            .withFooterReadSize(DataSize.ofBytes(8))
            .build();
    private static final Domain MATCH_750 = Domain.singleValue(BIGINT, 750L);

    @ParameterizedTest
    @ValueSource(ints = {1, 10, 100})
    public void testColumnIndexesReadTogetherForAllRowGroups(int rowGroups, @TempDir Path tempDir)
            throws IOException
    {
        Set<Integer> matching = rowGroups == 1 ? ImmutableSet.of(0) : ImmutableSet.of(0, rowGroups / 2, rowGroups - 1);
        Slice file = writeColumnIndexFile(tempDir.resolve("ci_" + rowGroups + ".parquet"), rowGroups, 12, 400, matching);

        InspectingParquetDataSource dataSource = new InspectingParquetDataSource(file, NO_FOOTER_PREFETCH);
        ParquetMetadata metadata = readFooter(dataSource, NO_FOOTER_PREFETCH);
        assertThat(metadata.getPrefetchedMetadata()).isEmpty();
        assertThat(metadata.getBlocks()).hasSize(rowGroups);

        FilterRun run = filterByColumns(dataSource, metadata, NO_FOOTER_PREFETCH, ImmutableMap.of("c0", MATCH_750));
        assertThat(rowOffsets(run.rowGroups())).isEqualTo(matching.stream().sorted().map(rowGroup -> rowGroup * 400L).toList());
        assertThat(run.rowGroups()).allMatch(info -> info.columnIndexStore().isPresent());
        assertThat(dataSource.getRangeReads()).hasSize(1);
        assertThat(dataSource.getCurrentActiveBufferBytes()).isZero();

        List<Long> payload = readAllMatchingRows(dataSource, metadata, NO_FOOTER_PREFETCH, run, 750L);
        assertThat(payload).isEqualTo(matching.stream().sorted().map(rowGroup -> rowGroup * 10_000L + 200L).toList());
        assertThat(dataSource.getRangeReads()).hasSizeLessThanOrEqualTo(rowGroups == 1 ? 2 : 2 + matching.size());
        assertThat(dataSource.getCurrentActiveBufferBytes()).isZero();
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    public void testSingleRowGroupPiggybackWithinByteBudget(boolean partialFooter, @TempDir Path tempDir)
            throws IOException
    {
        Slice file = writeColumnIndexFile(tempDir.resolve("piggyback_60cols.parquet"), 1, 60, 400, ImmutableSet.of(0));
        ParquetReaderOptions options = NO_FOOTER_PREFETCH;
        if (partialFooter) {
            ParquetMetadata metadata = readFooter(new InspectingParquetDataSource(file, options), options);
            long start = offsetRange(metadata.getBlocks().getFirst().columns().get(30)).offset();
            options = ParquetReaderOptions.builder().withFooterReadSize(DataSize.ofBytes(file.length() - start)).build();
        }
        InspectingParquetDataSource dataSource = new InspectingParquetDataSource(file, options);
        ParquetMetadata metadata = readFooter(dataSource, options);
        assertThat(metadata.getPrefetchedMetadata().isPresent()).isEqualTo(partialFooter);
        List<RowGroupInfo> filtered = filterByColumns(dataSource, metadata, options, ImmutableMap.of("c0", MATCH_750)).rowGroups();
        assertThat(filtered).hasSize(1);
        assertThat(dataSource.getRangeReads()).hasSize(1);

        // Accessing OffsetIndexes for all 60 columns triggers zero additional reads
        for (int c = 0; c < 60; c++) {
            OffsetIndex offsetIndex = filtered.getFirst().columnIndexStore().orElseThrow().getOffsetIndex(ColumnPath.get("c" + c));
            assertThat(offsetIndex).isNotNull();
            assertThat(offsetIndex.getPageCount()).isGreaterThan(0);
        }
        assertThat(dataSource.getRangeReads()).hasSize(1);
        metadata.getPrefetchedMetadata().ifPresent(tail -> assertThat(dataSource.getRangeReads().getFirst().end()).isEqualTo(tail.offset()));
    }

    @Test
    public void testWideTablePrunedRowGroupsDoNotReadNonFilteredOffsetIndexes(@TempDir Path tempDir)
            throws IOException
    {
        record Case(int rowGroups, int rowsPerGroup, Set<Integer> matching) {}

        ParquetReaderOptions options = ParquetReaderOptions.builder(NO_FOOTER_PREFETCH).withMaxMergeDistance(DataSize.of(16, KILOBYTE)).build();
        int columns = 120;
        for (Case testCase : ImmutableList.of(new Case(1, 2_000, ImmutableSet.of()), new Case(20, 400, ImmutableSet.of(5, 17)))) {
            Slice file = writeColumnIndexFile(tempDir.resolve("wide_" + testCase.rowGroups() + ".parquet"), testCase.rowGroups(), columns, testCase.rowsPerGroup(), testCase.matching());
            InspectingParquetDataSource dataSource = new InspectingParquetDataSource(file, options);
            ParquetMetadata metadata = readFooter(dataSource, options);
            assertThat(metadata.getPrefetchedMetadata()).isEmpty();

            FilterRun run = filterByColumns(dataSource, metadata, options, ImmutableMap.of("c0", MATCH_750));
            assertThat(run.rowGroups()).hasSize(testCase.matching().size());
            assertThat(dataSource.getRangeReads()).hasSize(1);

            List<DiskRange> nonFilteredOffsets = metadata.getBlocks().stream()
                    .flatMap(block -> block.columns().stream())
                    .filter(col -> !col.getPath().equals(ColumnPath.get("c0")))
                    .map(ColumnChunkMetadata::getOffsetIndexReference)
                    .map(ref -> new DiskRange(ref.getOffset(), ref.getLength()))
                    .toList();
            assertNoReadOverlaps(dataSource.getRangeReads(), nonFilteredOffsets, "Non-filtered OffsetIndex must not be read during pruning");

            if (!run.rowGroups().isEmpty()) {
                int before = dataSource.getRangeReads().size();
                for (RowGroupInfo info : run.rowGroups()) {
                    for (int c = 0; c < columns; c++) {
                        assertThat(info.columnIndexStore().orElseThrow().getOffsetIndex(ColumnPath.get("c" + c)).getPageCount()).isGreaterThan(0);
                    }
                }
                List<DiskRange> lazyReads = dataSource.getRangeReads().subList(before, dataSource.getRangeReads().size());
                assertThat(lazyReads).isNotEmpty();
                for (int group = 0; group < testCase.rowGroups(); group++) {
                    if (!testCase.matching().contains(group)) {
                        assertNoReadOverlaps(lazyReads, metadata.getBlocks().get(group).columns().stream().map(TestCoalescedRowGroupPruning::offsetRange).toList(), "Discarded group " + group);
                    }
                }
                assertThat(readAllMatchingRows(dataSource, metadata, options, run, 750L))
                        .containsExactly(5 * 10_000L + 200L, 17 * 10_000L + 200L);
            }
            assertThat(dataSource.getCurrentActiveBufferBytes()).isZero();
        }
    }

    @Test
    public void testLegacyDictionarySizeFromPiggybackedOffsetIndex(@TempDir Path tempDir)
            throws IOException
    {
        Slice file = writeDictionaryFile(tempDir.resolve("legacy_small.parquet"), 1, 1, ImmutableSet.of(0));
        ColumnChunkMetadata column = readFooter(new InspectingParquetDataSource(file, NO_FOOTER_PREFETCH), NO_FOOTER_PREFETCH).getBlocks().getFirst().columns().getFirst();
        DiskRange dictionary = new DiskRange(column.getDictionaryPageOffset(), column.getFirstDataPageOffset() - column.getDictionaryPageOffset());

        InspectingParquetDataSource source = new InspectingParquetDataSource(stripDictionaryPageOffsets(file), NO_FOOTER_PREFETCH);
        ParquetMetadata metadata = readFooter(source, NO_FOOTER_PREFETCH);
        assertThat(metadata.getBlocks().getFirst().columns().getFirst().getDictionaryPageOffset()).isZero();
        assertThat(filterByColumns(source, metadata, NO_FOOTER_PREFETCH, ImmutableMap.of("c0", MATCH_750)).rowGroups()).hasSize(1);
        assertThat(source.getRangeReads()).hasSize(2).contains(dictionary);
    }

    @Test
    public void testLegacyDictionaryOffsetsCoalescedAndNoDoubleOffsetRead(@TempDir Path tempDir)
            throws IOException
    {
        Set<Integer> matching = ImmutableSet.of(4, 15);
        Slice legacyFile = stripDictionaryPageOffsets(writeDictionaryFile(tempDir.resolve("legacy_dict.parquet"), 20, 80, matching));

        InspectingParquetDataSource dataSource = new InspectingParquetDataSource(legacyFile, NO_FOOTER_PREFETCH);
        ParquetMetadata metadata = readFooter(dataSource, NO_FOOTER_PREFETCH);
        List<BlockMetadata> blocks = metadata.getBlocks();
        assertThat(blocks).allMatch(block -> block.columns().getFirst().getDictionaryPageOffset() == 0);

        List<RowGroupInfo> filtered = filterByColumns(dataSource, metadata, NO_FOOTER_PREFETCH, ImmutableMap.of("c0", MATCH_750)).rowGroups();
        assertThat(rowOffsets(filtered)).containsExactly(4 * 400L, 15 * 400L);

        // All 20 c0 OffsetIndexes were fetched in one coalesced read during pruning
        List<DiskRange> offsets = blocks.stream().map(block -> offsetRange(block.columns().getFirst())).toList();
        assertThat(dataSource.getRangeReads())
                .filteredOn(read -> offsets.stream().anyMatch(offset -> overlaps(read, offset)))
                .singleElement().satisfies(read -> assertThat(offsets).allMatch(read::contains));

        // Lazy OffsetIndex load for survivors must not re-read already-cached c0 OffsetIndex for RG 4
        int beforeLazy = dataSource.getRangeReads().size();
        for (RowGroupInfo info : filtered) {
            assertThat(info.columnIndexStore().orElseThrow().getOffsetIndex(ColumnPath.get("c0"))).isNotNull();
            assertThat(info.columnIndexStore().orElseThrow().getOffsetIndex(ColumnPath.get("c79"))).isNotNull();
        }
        List<DiskRange> lazyReads = dataSource.getRangeReads().subList(beforeLazy, dataSource.getRangeReads().size());
        assertThat(lazyReads).isNotEmpty();
        assertNoReadOverlaps(lazyReads, ImmutableList.of(offsetRange(blocks.get(4).columns().getFirst())), "Cached c0 OffsetIndex in RG 4");
        assertThat(dataSource.getCurrentActiveBufferBytes()).isZero();

        // With zero merge distance, NO survivor re-reads its cached c0 OffsetIndex
        ParquetReaderOptions unmerged = ParquetReaderOptions.builder(NO_FOOTER_PREFETCH).withMaxMergeDistance(DataSize.ofBytes(0)).build();
        InspectingParquetDataSource unmergedSource = new InspectingParquetDataSource(legacyFile, unmerged);
        List<RowGroupInfo> unmergedFiltered = filterByColumns(unmergedSource, metadata, unmerged, ImmutableMap.of("c0", MATCH_750)).rowGroups();
        int unmergedBeforeLazy = unmergedSource.getRangeReads().size();
        for (RowGroupInfo info : unmergedFiltered) {
            assertThat(info.columnIndexStore().orElseThrow().getOffsetIndex(ColumnPath.get("c0"))).isNotNull();
            assertThat(info.columnIndexStore().orElseThrow().getOffsetIndex(ColumnPath.get("c79"))).isNotNull();
        }
        List<DiskRange> survivorC0Offsets = matching.stream().map(rowGroup -> offsetRange(blocks.get(rowGroup).columns().getFirst())).toList();
        List<DiskRange> unmergedReads = unmergedSource.getRangeReads().subList(unmergedBeforeLazy, unmergedSource.getRangeReads().size());
        assertThat(unmergedReads).isNotEmpty();
        assertNoReadOverlaps(unmergedReads, survivorC0Offsets, "Cached c0 offset indexes");
        assertThat(unmergedSource.getCurrentActiveBufferBytes()).isZero();
    }

    @Test
    public void testOffsetIndexGrowthWithinBudget(@TempDir Path tempDir)
            throws IOException
    {
        Slice file = writeColumnIndexFile(tempDir.resolve("medium.parquet"), 1, 120, 1100, ImmutableSet.of(0));
        InspectingParquetDataSource source = new InspectingParquetDataSource(file, NO_FOOTER_PREFETCH);
        ParquetMetadata metadata = readFooter(source, NO_FOOTER_PREFETCH);
        FilterRun run = filterByColumns(source, metadata, NO_FOOTER_PREFETCH, ImmutableMap.of("c0", MATCH_750));
        assertThat(run.rowGroups().getFirst().columnIndexStore().orElseThrow().getOffsetIndex(ColumnPath.get("c119"))).isNotNull();
        assertThat(source.getRangeReads()).singleElement().satisfies(range -> assertThat(range.length()).isBetween(16 * 1024L, 64 * 1024L));
    }

    @ParameterizedTest
    @ValueSource(ints = {0, 1})
    public void testEmptyOffsetIndexDisablesPageFiltering(int column, @TempDir Path tempDir)
            throws IOException
    {
        Slice file = writeColumnIndexFile(tempDir.resolve("empty_offset.parquet"), 1, 2, 400, ImmutableSet.of(0));
        InspectingParquetDataSource source = new InspectingParquetDataSource(file, NO_FOOTER_PREFETCH);
        ParquetMetadata metadata = readFooter(source, NO_FOOTER_PREFETCH);
        DiskRange range = offsetRange(metadata.getBlocks().getFirst().columns().get(column));
        Util.writeOffsetIndex(new org.apache.parquet.format.OffsetIndex(ImmutableList.of()), file.slice(toIntExact(range.offset()), toIntExact(range.length())).getOutput());
        FilterRun run = filterByColumns(source, metadata, NO_FOOTER_PREFETCH, ImmutableMap.of("c0", MATCH_750));
        assertThat(readAllMatchingRows(source, metadata, NO_FOOTER_PREFETCH, run, 750L)).containsExactly(200L);
    }

    @Test
    public void testLazyOffsetIndexWaitsWithoutLocks(@TempDir Path tempDir)
            throws IOException
    {
        Slice wideFile = writeColumnIndexFile(tempDir.resolve("lazy_nolock.parquet"), 20, 120, 400, ImmutableSet.of(3, 17));
        AtomicInteger waitCalls = new AtomicInteger();
        AtomicInteger lockedMonitors = new AtomicInteger();
        AggregatedMemoryContext lockCheckingMemory = newAggregatedMemoryContext(new MemoryContext()
        {
            @Override
            public void setBytes(long currentBytes) {}

            @Override
            public void waitForMemory()
            {
                waitCalls.incrementAndGet();
                lockedMonitors.addAndGet(ManagementFactory.getThreadMXBean()
                .getThreadInfo(new long[] {Thread.currentThread().threadId()}, true, false)[0]
                .getLockedMonitors().length);
            }
        });
        InspectingParquetDataSource wideSource = new InspectingParquetDataSource(wideFile, NO_FOOTER_PREFETCH);
        ParquetMetadata wideMeta = readFooter(wideSource, NO_FOOTER_PREFETCH);
        List<RowGroupInfo> filtered = filterByColumns(wideSource, wideMeta, NO_FOOTER_PREFETCH, lockCheckingMemory, ImmutableMap.of("c0", MATCH_750)).rowGroups();
        assertThat(filtered).hasSize(2);
        waitCalls.set(0);
        lockedMonitors.set(0);
        ColumnChunkMetadata chunk = wideMeta.getBlocks().get(3).columns().getFirst();
        ColumnDescriptor descriptor = wideMeta.getFileMetaData().getSchema().getColumns().getFirst();
        try (ChunkedInputStream input = wideSource.planRead(ImmutableListMultimap.of("c0", new DiskRange(chunk.getStartingPos(), chunk.getTotalSize())), lockCheckingMemory).get("c0")) {
            ParquetColumnChunkIterator iterator = new ParquetColumnChunkIterator(
                    wideSource.getId(),
                    Optional.empty(),
                    descriptor,
                    chunk,
                    input,
                    null,
                    () -> filtered.getFirst().columnIndexStore().orElseThrow().getOffsetIndex(chunk.getPath()),
                    400,
                    Optional.empty(),
                    Long.MAX_VALUE);
            OffsetIndex index = iterator.getColumnChunkOffsetIndex();
            assertThat(index).isNotNull();
            assertThat(iterator.getColumnChunkOffsetIndex()).isSameAs(index);
        }
        assertThat(waitCalls).hasPositiveValue();
        assertThat(lockedMonitors).hasValue(0);
        assertThat(lockCheckingMemory.getBytes()).isZero();
    }

    @Test
    public void testBoundedPeakMemoryAcrossManyRowGroups(@TempDir Path tempDir)
            throws IOException
    {
        Slice file = writeColumnIndexFile(tempDir.resolve("bounded_mem.parquet"), 60, 80, 400, ImmutableSet.of(10, 30, 50));
        DataSize maxBuffer = DataSize.of(64, KILOBYTE);
        ParquetReaderOptions options = ParquetReaderOptions.builder(NO_FOOTER_PREFETCH).withMaxBufferSize(maxBuffer).build();
        InspectingParquetDataSource source = new InspectingParquetDataSource(file, options);
        ParquetMetadata metadata = readFooter(source, options);

        List<RowGroupInfo> filtered = filterByColumns(source, metadata, options, ImmutableMap.of("c0", MATCH_750)).rowGroups();
        assertThat(rowOffsets(filtered)).containsExactly(10 * 400L, 30 * 400L, 50 * 400L);
        assertThat(source.getRangeReads()).allMatch(range -> range.length() <= maxBuffer.toBytes());
        assertThat(source.getPeakActiveBufferBytes()).isBetween(1L, maxBuffer.toBytes());
        assertThat(source.getCurrentActiveBufferBytes()).isZero();

        for (RowGroupInfo info : filtered) {
            assertThat(info.columnIndexStore().orElseThrow().getOffsetIndex(ColumnPath.get("c79"))).isNotNull();
        }
        assertThat(source.getPeakActiveBufferBytes()).isBetween(1L, maxBuffer.toBytes());
        assertThat(source.getCurrentActiveBufferBytes()).isZero();
    }

    @Test
    public void testCoalescedBloomFilterPruningRecordedAndLegacyUnsetLength(@TempDir Path tempDir)
            throws IOException
    {
        int rowGroups = 30;
        Set<Integer> matching = ImmutableSet.of(3, 21);
        Slice recordedFile = writeBloomFilterFile(tempDir.resolve("bloom_30.parquet"), rowGroups, 10, matching);

        // Recorded bloom_filter_length (CI + Bloom = 2 reads) and legacy unset length (CI + header + bitset = 3 reads)
        verifyBloomFilterRun(recordedFile, matching, 2);
        verifyBloomFilterRun(stripBloomFilterLengths(recordedFile), matching, 3);

        // useBloomFilter=false skips Bloom reads and keeps all row groups
        ParquetReaderOptions noBloom = ParquetReaderOptions.builder(NO_FOOTER_PREFETCH).withBloomFilter(false).build();
        InspectingParquetDataSource dataSource = new InspectingParquetDataSource(recordedFile, noBloom);
        ParquetMetadata metadata = readFooter(dataSource, noBloom);
        assertThat(filterByColumns(dataSource, metadata, noBloom, ImmutableMap.of("c0", MATCH_750)).rowGroups()).hasSize(rowGroups);
        assertThat(dataSource.getRangeReads()).hasSize(1);
    }

    @Test
    public void testMultiColumnBloomFilterShortCircuiting(@TempDir Path tempDir)
            throws IOException
    {
        Set<Integer> c0Matches = ImmutableSet.of(2, 7);
        Slice file = writeMultiColumnBloomFile(tempDir.resolve("multi_bloom.parquet"), 10, c0Matches, ImmutableSet.of(7));
        ParquetReaderOptions options = ParquetReaderOptions.builder(NO_FOOTER_PREFETCH).withUseColumnIndex(false).build();
        ParquetMetadata metadata = readFooter(new InspectingParquetDataSource(file, options), options);
        assertThat(metadata.getPrefetchedMetadata()).isEmpty();

        // 1) Missing value on all 3 columns: round 1 reads c0 and prunes every RG; c1 and c2 are never read
        Domain missing = Domain.singleValue(BIGINT, 777L);
        InspectingParquetDataSource allPrunedSource = new InspectingParquetDataSource(file, options);
        assertThat(filterByColumns(allPrunedSource, metadata, options, ImmutableMap.of("c0", missing, "c1", missing, "c2", missing)).rowGroups()).isEmpty();
        assertNoReadOverlaps(allPrunedSource.getRangeReads(), bloomRanges(metadata.getBlocks(), ImmutableSet.of("c1", "c2")), "Short-circuited Bloom filters");
        assertThat(allPrunedSource.getCurrentActiveBufferBytes()).isZero();

        // 2) Selective target: only RG 7 survives; c1/c2 are never read for RGs pruned by c0
        InspectingParquetDataSource selectiveSource = new InspectingParquetDataSource(file, options);
        List<RowGroupInfo> surviving = filterByColumns(selectiveSource, metadata, options, ImmutableMap.of("c0", MATCH_750, "c1", MATCH_750, "c2", MATCH_750)).rowGroups();
        assertThat(rowOffsets(surviving)).containsExactly(7 * 400L);
        List<BlockMetadata> c0PrunedBlocks = new ArrayList<>();
        for (int rowGroup = 0; rowGroup < 10; rowGroup++) {
            if (!c0Matches.contains(rowGroup)) {
                c0PrunedBlocks.add(metadata.getBlocks().get(rowGroup));
            }
        }
        assertNoReadOverlaps(selectiveSource.getRangeReads(), bloomRanges(c0PrunedBlocks, ImmutableSet.of("c1", "c2")), "Bloom filters in RGs pruned by c0");
        assertNoReadOverlaps(selectiveSource.getRangeReads(), bloomRanges(ImmutableList.of(metadata.getBlocks().get(2)), ImmutableSet.of("c2")), "Group 2 rejected by c1");
        assertThat(selectiveSource.getCurrentActiveBufferBytes()).isZero();
    }

    @Test
    public void testBloomFiltersAcrossDisjuncts(@TempDir Path tempDir)
            throws IOException
    {
        Slice file = writeMultiColumnBloomFile(tempDir.resolve("disjuncts.parquet"), 3, ImmutableSet.of(1), ImmutableSet.of(1, 2));
        ParquetReaderOptions options = ParquetReaderOptions.builder(NO_FOOTER_PREFETCH).withUseColumnIndex(false).build();
        InspectingParquetDataSource source = new InspectingParquetDataSource(file, options);
        ParquetMetadata metadata = readFooter(source, options);
        MessageType schema = metadata.getFileMetaData().getSchema();
        Map<List<String>, ColumnDescriptor> descriptors = getDescriptors(schema, schema);
        ColumnDescriptor shared = descriptors.get(ImmutableList.of("c2"));
        List<TupleDomain<ColumnDescriptor>> domains = ImmutableList.of(
                withColumnDomains(ImmutableMap.of(shared, MATCH_750, descriptors.get(ImmutableList.of("c0")), MATCH_750)),
                withColumnDomains(ImmutableMap.of(shared, Domain.singleValue(BIGINT, 777L), descriptors.get(ImmutableList.of("c1")), MATCH_750)));
        List<TupleDomainParquetPredicate> predicates = domains.stream().map(domain -> buildPredicate(schema, domain, descriptors, UTC)).toList();
        List<RowGroupInfo> surviving = getFilteredRowGroups(
                0, file.length(), source, metadata, domains, predicates, descriptors, UTC, 1000, options, source.memoryContext());
        assertThat(rowOffsets(surviving)).containsExactly(400L, 800L);

        // c2 rules out group 0. Only the first disjunct remains in group 1 and only the second in group 2.
        List<BlockMetadata> blocks = metadata.getBlocks();
        List<DiskRange> expected = ImmutableList.<DiskRange>builder()
                .addAll(bloomRanges(blocks, ImmutableSet.of("c2")))
                .addAll(bloomRanges(ImmutableList.of(blocks.get(1)), ImmutableSet.of("c0")))
                .addAll(bloomRanges(ImmutableList.of(blocks.getLast()), ImmutableSet.of("c1")))
                .build();
        assertEqualsIgnoreOrder(source.getRangeReads(), expected);
    }

    @Test
    public void testPrefetchedBloomFilterRejectsBeforeCheaperRead(@TempDir Path tempDir)
            throws IOException
    {
        Slice file = writeParquetFile(
                tempDir.resolve("priority.parquet"),
                buildInt64Schema(2),
                1,
                400,
                100,
                builder -> builder.withDictionaryEncoding(false).withBloomFilterEnabled(true)
                        .withBloomFilterNDV("c0", 1000).withBloomFilterNDV("c1", 100_000),
                (_, r, group) -> group.append("c0", r * 3L).append("c1", r * 4L));
        var columns = readFooter(new InspectingParquetDataSource(file, NO_FOOTER_PREFETCH), NO_FOOTER_PREFETCH).getBlocks().getFirst().columns();
        assertThat(columns.getFirst().getBloomFilterLength()).isLessThan(columns.getLast().getBloomFilterLength());
        ParquetReaderOptions options = ParquetReaderOptions.builder().withUseColumnIndex(false)
                .withFooterReadSize(DataSize.ofBytes(file.length() - columns.getLast().getBloomFilterOffset())).build();
        var source = new InspectingParquetDataSource(file, options);
        assertThat(filterByColumns(source, readFooter(source, options), options, ImmutableMap.of("c0", MATCH_750, "c1", MATCH_750)).rowGroups()).isEmpty();
        assertThat(source.getRangeReads()).isEmpty();
    }

    @Test
    public void testGuardedBloomFilterAndUnconditionalDisjunct(@TempDir Path tempDir)
            throws IOException
    {
        MessageType schema = MessageTypeParser.parseMessageType(
                """
                message test {
                  required int64 c0;
                  optional int64 guard;
                }
                """);
        Slice file = writeParquetFile(
                tempDir.resolve("guarded.parquet"),
                schema,
                2,
                400,
                100,
                builder -> builder.withDictionaryEncoding(false).withBloomFilterEnabled("c0", true).withBloomFilterNDV("c0", 1000),
                (rowGroup, r, group) -> {
                    group.append("c0", r * 4L);
                    if (rowGroup == 1) {
                        group.append("guard", 1L);
                    }
                });
        ParquetReaderOptions options = ParquetReaderOptions.builder(NO_FOOTER_PREFETCH).withUseColumnIndex(false).build();
        var source = new InspectingParquetDataSource(file, options);
        ParquetMetadata metadata = readFooter(source, options);
        var descriptors = getDescriptors(schema, schema);
        ColumnDescriptor column = descriptors.get(ImmutableList.of("c0"));
        var guard = new GuardedDomain(column, MATCH_750, ImmutableList.of(descriptors.get(ImmutableList.of("guard"))));
        var guarded = new TupleDomainParquetPredicate(TupleDomain.all(), ImmutableList.of(guard), ImmutableList.of(column), UTC);
        assertThat(rowOffsets(getFilteredRowGroups(
                0,
                file.length(),
                source,
                metadata,
                ImmutableList.of(TupleDomain.all()),
                ImmutableList.of(guarded),
                descriptors,
                UTC,
                1000,
                options,
                source.memoryContext()))).containsExactly(400L);
        assertThat(source.getRangeReads()).containsExactlyElementsOf(bloomRanges(ImmutableList.of(metadata.getBlocks().getFirst()), ImmutableSet.of("c0")));

        var unconditional = new InspectingParquetDataSource(file, options);
        var domains = ImmutableList.of(withColumnDomains(ImmutableMap.of(column, MATCH_750)), TupleDomain.<ColumnDescriptor>all());
        var predicates = domains.stream().map(domain -> buildPredicate(schema, domain, descriptors, UTC)).toList();
        assertThat(rowOffsets(getFilteredRowGroups(
                0,
                file.length(),
                unconditional,
                metadata,
                domains,
                predicates,
                descriptors,
                UTC,
                1000,
                options,
                unconditional.memoryContext()))).containsExactly(0L, 400L);
        assertThat(unconditional.getRangeReads()).isEmpty();
    }

    @Test
    public void testTinyBloomFilterUsesOnlyFooterBytes(@TempDir Path tempDir)
            throws IOException
    {
        // 32-byte Bloom filter + header (< 64 bytes) right before footer must prune with zero extra RPCs
        Slice file = writeParquetFile(
                tempDir.resolve("tiny_bloom.parquet"),
                buildInt64Schema(1),
                1,
                100,
                100,
                builder -> builder.withDictionaryEncoding(false).withBloomFilterEnabled("c0", true).withBloomFilterNDV("c0", 10),
                (_, r, group) -> group.append("c0", switch (r % 4) {
                    case 0 -> 0L;
                    case 1 -> 1L;
                    case 2 -> 2L;
                    default -> 1000L;
                }));
        ParquetReaderOptions options = ParquetReaderOptions.builder()
                .withFooterReadSize(DataSize.ofBytes(file.length()))
                .withUseColumnIndex(false)
                .build();
        InspectingParquetDataSource source = new InspectingParquetDataSource(file, options);
        ParquetMetadata metadata = readFooter(source, options);
        long bytesBeforeFooter = metadata.getPrefetchedMetadata().orElseThrow().offset()
                + metadata.getPrefetchedMetadata().get().data().length()
                - metadata.getBlocks().getFirst().columns().getFirst().getBloomFilterOffset();
        assertThat(bytesBeforeFooter).isLessThan(64);

        assertThat(filterByColumns(source, metadata, options, ImmutableMap.of("c0", Domain.singleValue(BIGINT, 500L))).rowGroups()).isEmpty();
        assertThat(source.getRangeReads()).isEmpty();
    }

    @Test
    public void testOversizedBloomFilterChargesMemory(@TempDir Path tempDir)
            throws IOException
    {
        Slice bloomFile = writeMultiColumnBloomFile(tempDir.resolve("oversized_bf.parquet"), 3, ImmutableSet.of(1), ImmutableSet.of(1));
        ParquetReaderOptions tinyBuffer = ParquetReaderOptions.builder(NO_FOOTER_PREFETCH)
                .withMaxBufferSize(DataSize.of(8, KILOBYTE))
                .withUseColumnIndex(false)
                .build();
        InspectingParquetDataSource bloomSource = new InspectingParquetDataSource(bloomFile, tinyBuffer);
        ParquetMetadata bloomMetadata = readFooter(bloomSource, tinyBuffer);
        int bloomLength = bloomMetadata.getBlocks().getFirst().columns().getFirst().getBloomFilterLength();
        assertThat(bloomLength).isGreaterThan(toIntExact(tinyBuffer.getMaxBufferSize().toBytes()) * 4);

        assertThat(filterByColumns(bloomSource, bloomMetadata, tinyBuffer, ImmutableMap.of("c0", MATCH_750)).rowGroups()).hasSize(1);
        assertThat(bloomSource.getPeakActiveBufferBytes()).isGreaterThanOrEqualTo(bloomLength);
        assertThat(bloomSource.getCurrentActiveBufferBytes()).isZero();
    }

    @Test
    public void testPrefetchedColumnIndexAndBloomFilterPruning(@TempDir Path tempDir)
            throws IOException
    {
        Set<Integer> matching = ImmutableSet.of(2, 9);
        Slice bloomFilterFile = writeBloomFilterFile(tempDir.resolve("prefetch_ci_bf.parquet"), 12, 6, matching);
        ParquetReaderOptions columnIndexOptions = ParquetReaderOptions.builder(NO_FOOTER_PREFETCH)
                .withMaxMergeDistance(DataSize.ofBytes(0))
                .withPrefetchEnabled(true)
                .build();
        ParquetMetadata columnIndexMetadata = readFooter(new InspectingParquetDataSource(bloomFilterFile, columnIndexOptions), columnIndexOptions);
        long columnIndexStart = columnIndexMetadata.getBlocks().getFirst().columns().getFirst().getColumnIndexReference().getOffset();
        IndexReference lastColumnIndex = columnIndexMetadata.getBlocks().getLast().columns().getFirst().getColumnIndexReference();
        long columnIndexEnd = lastColumnIndex.getOffset() + lastColumnIndex.getLength();

        try (var executor = Executors.newVirtualThreadPerTaskExecutor()) {
            CountDownLatch columnIndexBarrier = new CountDownLatch(2);
            try (InspectingParquetDataSource columnIndexSource = new InspectingParquetDataSource(
                    bloomFilterFile, columnIndexOptions, Optional.of(new ParquetPrefetchLimiter(executor, 8)), Optional.of(columnIndexBarrier), pos -> pos >= columnIndexStart && pos < columnIndexEnd, _ -> false)) {
                assertThat(rowOffsets(filterByColumns(columnIndexSource, columnIndexMetadata, columnIndexOptions, ImmutableMap.of("c0", MATCH_750)).rowGroups()))
                        .containsExactly(2 * 400L, 9 * 400L);
                assertThat(columnIndexBarrier.getCount()).isZero();
            }

            Slice multiColumnBloomFile = writeMultiColumnBloomFile(tempDir.resolve("prefetch_bf.parquet"), 10, matching, matching);
            ParquetReaderOptions bloomFilterOptions = ParquetReaderOptions.builder(NO_FOOTER_PREFETCH).withUseColumnIndex(false).withPrefetchEnabled(true).build();
            ParquetMetadata bloomFilterMetadata = readFooter(new InspectingParquetDataSource(multiColumnBloomFile, bloomFilterOptions), bloomFilterOptions);
            CountDownLatch bloomFilterBarrier = new CountDownLatch(2);
            try (InspectingParquetDataSource bloomFilterSource = new InspectingParquetDataSource(
                    multiColumnBloomFile, bloomFilterOptions, Optional.of(new ParquetPrefetchLimiter(executor, 8)), Optional.of(bloomFilterBarrier), _ -> true, _ -> false)) {
                assertThat(rowOffsets(filterByColumns(bloomFilterSource, bloomFilterMetadata, bloomFilterOptions, ImmutableMap.of("c0", MATCH_750)).rowGroups()))
                        .containsExactly(2 * 400L, 9 * 400L);
                assertThat(bloomFilterBarrier.getCount()).isZero();
            }
        }
    }

    @Test
    public void testPrefetchedPageIndexesPopulatedAndPartialOverlap(@TempDir Path tempDir)
            throws IOException
    {
        Slice file = writeBloomFilterFile(tempDir.resolve("prefetched_bloom.parquet"), 20, 6, ImmutableSet.of(0, 19));

        // 1) Full tail prefetch: zero range reads for ColumnIndex and BloomFilter
        ParquetReaderOptions fullOptions = ParquetReaderOptions.builder().withFooterReadSize(DataSize.ofBytes(file.length())).build();
        InspectingParquetDataSource fullSource = new InspectingParquetDataSource(file, fullOptions);
        ParquetMetadata fullMetadata = readFooter(fullSource, fullOptions);
        assertThat(fullMetadata.getPrefetchedMetadata()).isPresent();
        List<RowGroupInfo> surviving = filterByColumns(fullSource, fullMetadata, fullOptions, ImmutableMap.of("c0", MATCH_750)).rowGroups();
        assertThat(rowOffsets(surviving)).containsExactly(0L, 19 * 400L);
        for (RowGroupInfo group : surviving) {
            assertThat(group.columnIndexStore().orElseThrow().getColumnIndex(ColumnPath.get("c0"))).isNotNull();
        }
        assertThat(fullSource.getRangeReads()).isEmpty();

        // 2) Partial tail prefetch: only uncovered first half of ColumnIndexes needs 1 range read
        long middleIndexOffset = fullMetadata.getBlocks().get(10).columns().getFirst().getColumnIndexReference().getOffset();
        ParquetReaderOptions partialOptions = ParquetReaderOptions.builder().withFooterReadSize(DataSize.ofBytes(file.length() - middleIndexOffset)).build();
        InspectingParquetDataSource partialSource = new InspectingParquetDataSource(file, partialOptions);
        ParquetMetadata partialMetadata = readFooter(partialSource, partialOptions);
        assertThat(partialMetadata.getPrefetchedMetadata()).isPresent();
        assertThat(rowOffsets(filterByColumns(partialSource, partialMetadata, partialOptions, ImmutableMap.of("c0", MATCH_750)).rowGroups())).containsExactly(0L, 19 * 400L);
        assertThat(partialSource.getRangeReads()).hasSize(1);
        assertThat(partialSource.getRangeReads().getFirst().offset()).isEqualTo(fullMetadata.getBlocks().getFirst().columns().getFirst().getColumnIndexReference().getOffset());
        assertThat(partialSource.getRangeReads().getFirst().end()).isLessThanOrEqualTo(middleIndexOffset);
    }

    @Test
    public void testCoalescedMultiRowGroupEncryptedPruning(@TempDir Path tempDir)
            throws IOException
    {
        byte[] footerKey = "0123456789abcdef".getBytes(UTF_8);
        byte[] c0Key = "123456789abcdef0".getBytes(UTF_8);
        byte[] c1Key = "23456789abcdef01".getBytes(UTF_8);
        FileDecryptionProperties decryption = FileDecryptionProperties.builder()
                .withKeyRetriever(new DecryptionKeyRetriever()
                {
                    @Override
                    public Optional<byte[]> getColumnKey(ColumnPath path, Optional<byte[]> keyMetadata)
                    {
                        return switch (path.toDotString()) {
                            case "c0" -> Optional.of(c0Key);
                            case "c1" -> Optional.of(c1Key);
                            default -> Optional.empty();
                        };
                    }

                    @Override
                    public Optional<byte[]> getFooterKey(Optional<byte[]> keyMetadata)
                    {
                        return Optional.of(footerKey);
                    }
                })
                .withCheckFooterIntegrity(true)
                .build();
        FileEncryptionProperties encryption = FileEncryptionProperties.builder(footerKey)
                .withAlgorithm(ParquetCipher.AES_GCM_V1)
                .withEncryptedColumns(ImmutableMap.of(
                        ColumnPath.get("c0"), ColumnEncryptionProperties.builder(ColumnPath.get("c0")).withKey(c0Key).build(),
                        ColumnPath.get("c1"), ColumnEncryptionProperties.builder(ColumnPath.get("c1")).withKey(c1Key).build()))
                .build();

        Set<Integer> matching = ImmutableSet.of(2, 8);
        Slice file = writeParquetFile(
                tempDir.resolve("encrypted_bloom.parquet"),
                buildInt64Schema(4),
                10,
                400,
                100,
                builder -> builder.withConf(new Configuration()).withEncryption(encryption).withDictionaryEncoding(false).withBloomFilterEnabled("c0", true).withBloomFilterNDV("c0", 1000),
                (rowGroup, r, group) -> writeBloomRow(rowGroup, r, 4, matching.contains(rowGroup), group));

        InspectingParquetDataSource source = new InspectingParquetDataSource(file, NO_FOOTER_PREFETCH);
        ParquetMetadata metadata = MetadataReader.readFooter(source, NO_FOOTER_PREFETCH, Optional.empty(), Optional.of(decryption));
        FilterRun run = filterByColumns(source, metadata, NO_FOOTER_PREFETCH, ImmutableMap.of("c0", MATCH_750));
        assertThat(rowOffsets(run.rowGroups())).containsExactly(2 * 400L, 8 * 400L);
        assertThat(source.getRangeReads()).hasSize(2);
        // Both ciphertext and plaintext bitsets are live in addition to the coalesced read.
        int filterLength = metadata.getBlocks().getFirst().columns().getFirst().getBloomFilterLength();
        assertThat(source.getPeakActiveBufferBytes()).isGreaterThan(source.getRangeReads().getLast().length() + filterLength);
        assertThat(source.getCurrentActiveBufferBytes()).isZero();
        assertThat(readAllMatchingRows(source, metadata, NO_FOOTER_PREFETCH, run, 750L))
                .containsExactly(2 * 10_000L + 50L, 8 * 10_000L + 50L);
    }

    private static void verifyBloomFilterRun(Slice file, Set<Integer> expectedMatching, int expectedReads)
            throws IOException
    {
        InspectingParquetDataSource source = new InspectingParquetDataSource(file, NO_FOOTER_PREFETCH);
        ParquetMetadata metadata = readFooter(source, NO_FOOTER_PREFETCH);
        assertThat(metadata.getPrefetchedMetadata()).isEmpty();
        FilterRun run = filterByColumns(source, metadata, NO_FOOTER_PREFETCH, ImmutableMap.of("c0", MATCH_750));
        assertThat(rowOffsets(run.rowGroups())).isEqualTo(expectedMatching.stream().sorted().map(rowGroup -> rowGroup * 400L).toList());
        assertThat(source.getRangeReads()).hasSize(expectedReads);
        ColumnChunkMetadata last = metadata.getBlocks().getLast().columns().getFirst();
        if (last.getBloomFilterLength() <= 0) {
            // The first pass already fetched every bitset preceding the last header.
            long firstOffset = metadata.getBlocks().getFirst().columns().getFirst().getBloomFilterOffset();
            assertThat(source.getRangeReads()).filteredOn(read -> read.offset() > firstOffset)
                    .singleElement().satisfies(read -> assertThat(read.offset()).isGreaterThan(last.getBloomFilterOffset()));
        }
        assertThat(source.getCurrentActiveBufferBytes()).isZero();
        assertThat(readAllMatchingRows(source, metadata, NO_FOOTER_PREFETCH, run, 750L))
                .isEqualTo(expectedMatching.stream().sorted().map(rowGroup -> rowGroup * 10_000L + 50L).toList());
    }

    private static List<DiskRange> bloomRanges(List<BlockMetadata> blocks, Set<String> columnNames)
    {
        return blocks.stream()
                .flatMap(block -> block.columns().stream())
                .filter(col -> columnNames.contains(col.getPath().toDotString()))
                .map(col -> new DiskRange(col.getBloomFilterOffset(), col.getBloomFilterLength()))
                .toList();
    }

    private static Slice writeBloomFilterFile(Path path, int rowGroups, int columns, Set<Integer> matching)
            throws IOException
    {
        return writeParquetFile(
                path,
                buildInt64Schema(columns),
                rowGroups,
                400,
                100,
                builder -> builder.withDictionaryEncoding(false).withBloomFilterEnabled("c0", true).withBloomFilterNDV("c0", 1000),
                (rowGroup, r, group) -> writeBloomRow(rowGroup, r, columns, matching.contains(rowGroup), group));
    }

    private static void writeBloomRow(int rowGroup, int r, int columns, boolean match, Group group)
    {
        long key = r % 2 == 0 ? r * 2L : 10_000L - r * 2L;
        if (match && r == 50) {
            key = 750;
        }
        appendInt64Payload(group.append("c0", key), rowGroup, r, columns);
    }

    private static Slice writeMultiColumnBloomFile(Path path, int rowGroups, Set<Integer> c0Matches, Set<Integer> c1AndC2Matches)
            throws IOException
    {
        return writeParquetFile(
                path,
                buildInt64Schema(3),
                rowGroups,
                400,
                100,
                builder -> builder.withDictionaryEncoding(false)
                        .withBloomFilterEnabled("c0", true).withBloomFilterNDV("c0", 100_000)
                        .withBloomFilterEnabled("c1", true).withBloomFilterNDV("c1", 100_000)
                        .withBloomFilterEnabled("c2", true).withBloomFilterNDV("c2", 100_000),
                (rowGroup, r, group) -> {
                    long baseValue = (r % 2 == 0) ? (r * 2L) : (10_000L - r * 2L);
                    long c2Value = baseValue;
                    if (c1AndC2Matches.contains(rowGroup) && r == 50) {
                        c2Value = c0Matches.contains(rowGroup) ? 750 : 777;
                    }
                    group.append("c0", (c0Matches.contains(rowGroup) && r == 50) ? 750L : baseValue)
                            .append("c1", (c1AndC2Matches.contains(rowGroup) && r == 50) ? 750L : baseValue)
                            .append("c2", c2Value);
                });
    }

    private static Slice stripBloomFilterLengths(Slice originalFile)
            throws IOException
    {
        return rewriteFooter(originalFile, ColumnMetaData::unsetBloom_filter_length);
    }

    private static ParquetMetadata readFooter(InspectingParquetDataSource source, ParquetReaderOptions options)
            throws IOException
    {
        return MetadataReader.readFooter(source, options, Optional.empty(), Optional.empty());
    }

    private static FilterRun filterByColumns(
            InspectingParquetDataSource source,
            ParquetMetadata metadata,
            ParquetReaderOptions options,
            Map<String, Domain> domainsByName)
            throws IOException
    {
        return filterByColumns(source, metadata, options, source.memoryContext(), domainsByName);
    }

    private static FilterRun filterByColumns(
            InspectingParquetDataSource source,
            ParquetMetadata metadata,
            ParquetReaderOptions options,
            AggregatedMemoryContext memoryContext,
            Map<String, Domain> domainsByName)
            throws IOException
    {
        MessageType schema = metadata.getFileMetaData().getSchema();
        Map<List<String>, ColumnDescriptor> descriptors = getDescriptors(schema, schema);
        TupleDomain<ColumnDescriptor> tupleDomain = withColumnDomains(domainsByName)
                .transformKeys(name -> descriptors.get(ImmutableList.of(name)));
        TupleDomainParquetPredicate predicate = buildPredicate(schema, tupleDomain, descriptors, UTC);
        List<RowGroupInfo> rowGroups = getFilteredRowGroups(
                0, source.getEstimatedSize(), source, metadata, ImmutableList.of(tupleDomain), ImmutableList.of(predicate), descriptors, UTC, 1000, options, memoryContext);
        return new FilterRun(rowGroups, predicate);
    }

    private static List<Long> rowOffsets(List<RowGroupInfo> rowGroups)
    {
        return rowGroups.stream().map(RowGroupInfo::fileRowOffset).toList();
    }

    private static List<Long> readAllMatchingRows(
            InspectingParquetDataSource source,
            ParquetMetadata metadata,
            ParquetReaderOptions options,
            FilterRun run,
            long targetValue)
            throws IOException
    {
        MessageType schema = metadata.getFileMetaData().getSchema();
        MessageColumnIO columnIO = getColumnIO(schema, schema);
        ImmutableList.Builder<Column> columns = ImmutableList.builder();
        for (int c = 0; c < schema.getFieldCount(); c++) {
            String name = "c" + c;
            columns.add(new Column(name, constructField(source.getId(), BIGINT, columnIO.getChild(name)).orElseThrow()));
        }
        List<Long> matched = new ArrayList<>();
        try (ParquetReader reader = new ParquetReader(
                Optional.ofNullable(metadata.getFileMetaData().getCreatedBy()),
                columns.build(),
                false,
                run.rowGroups(),
                source,
                UTC,
                source.memoryContext(),
                options,
                RuntimeException::new,
                ImmutableList.of(run.predicate()),
                Optional.empty(),
                metadata.getDecryptionContext())) {
            SourcePage page;
            while ((page = reader.nextPage()) != null) {
                Block keyBlock = page.getBlock(0);
                Block payloadBlock = page.getBlock(1);
                for (int i = 0; i < page.getPositionCount(); i++) {
                    if (BIGINT.getLong(keyBlock, i) == targetValue) {
                        matched.add(BIGINT.getLong(payloadBlock, i));
                    }
                }
            }
        }
        return matched;
    }

    private static void assertNoReadOverlaps(List<DiskRange> actualReads, List<DiskRange> forbiddenRanges, String description)
    {
        for (DiskRange forbidden : forbiddenRanges) {
            for (DiskRange read : actualReads) {
                assertThat(overlaps(read, forbidden))
                        .describedAs("%s: read %s overlapped forbidden %s", description, read, forbidden)
                        .isFalse();
            }
        }
    }

    private static DiskRange offsetRange(ColumnChunkMetadata column)
    {
        IndexReference ref = column.getOffsetIndexReference();
        assertThat(ref).isNotNull();
        return new DiskRange(ref.getOffset(), ref.getLength());
    }

    private static boolean overlaps(DiskRange first, DiskRange second)
    {
        return first.offset() < second.end() && second.offset() < first.end();
    }

    private static MessageType buildInt64Schema(int columns)
    {
        StringBuilder sb = new StringBuilder("message test {\n");
        for (int c = 0; c < columns; c++) {
            sb.append("  required int64 c").append(c).append(";\n");
        }
        return MessageTypeParser.parseMessageType(sb.append("}\n").toString());
    }

    private static Slice writeParquetFile(
            Path path,
            MessageType schema,
            int rowGroups,
            int rowsPerGroup,
            int pageRows,
            Consumer<ExampleParquetWriter.Builder> customizer,
            RowPopulator populator)
            throws IOException
    {
        SimpleGroupFactory factory = new SimpleGroupFactory(schema);
        ExampleParquetWriter.Builder builder = ExampleParquetWriter.builder(new LocalOutputFile(path))
                .withType(schema)
                .withWriteMode(OVERWRITE)
                .withRowGroupRowCountLimit(rowsPerGroup)
                .withPageRowCountLimit(pageRows);
        customizer.accept(builder);
        try (ParquetWriter<Group> writer = builder.build()) {
            for (int rowGroup = 0; rowGroup < rowGroups; rowGroup++) {
                for (int r = 0; r < rowsPerGroup; r++) {
                    Group group = factory.newGroup();
                    populator.populate(rowGroup, r, group);
                    writer.write(group);
                }
            }
        }
        return wrappedBuffer(Files.readAllBytes(path));
    }

    private static Slice writeColumnIndexFile(Path path, int rowGroups, int columns, int rowsPerGroup, Set<Integer> matching)
            throws IOException
    {
        return writeParquetFile(path, buildInt64Schema(columns), rowGroups, rowsPerGroup, 100, builder -> builder.withDictionaryEncoding(false), (rowGroup, r, group) -> {
            long key = r < 200 ? r : 1000L + r;
            if (r == 200 && matching.contains(rowGroup)) {
                key = 750;
            }
            appendInt64Payload(group.append("c0", key), rowGroup, r, columns);
        });
    }

    private static Slice writeDictionaryFile(Path path, int rowGroups, int columns, Set<Integer> matching)
            throws IOException
    {
        return writeParquetFile(path, buildInt64Schema(columns), rowGroups, 400, 100, builder -> builder.withDictionaryEncoding(true), (rowGroup, r, group) -> {
            long key = switch (r % 4) {
                case 0 -> 0L;
                case 1 -> 100L;
                case 2 -> 1000L;
                default -> 2000L;
            };
            if (r == 50 && matching.contains(rowGroup)) {
                key = 750;
            }
            appendInt64Payload(group.append("c0", key), rowGroup, r, columns);
        });
    }

    private static void appendInt64Payload(Group group, int rowGroup, int r, int columns)
    {
        for (int c = 1; c < columns; c++) {
            group.append("c" + c, rowGroup * 10_000L + r + (c - 1));
        }
    }

    private static Slice stripDictionaryPageOffsets(Slice originalFile)
            throws IOException
    {
        return rewriteFooter(originalFile, metaData -> {
            if (metaData.isSetDictionary_page_offset()) {
                metaData.setData_page_offset(metaData.getDictionary_page_offset());
                metaData.unsetDictionary_page_offset();
            }
        });
    }

    private static AggregatedMemoryContext exactTrackingMemoryContext(LongConsumer recordBytes, LongConsumer waitForBytes)
    {
        return newRootAggregatedMemoryContext(new MemoryReservationHandler()
        {
            private long bytes;

            @Override
            public ListenableFuture<Void> reserveMemory(String allocationTag, long delta)
            {
                recordBytes.accept(bytes + delta);
                bytes += delta;
                return immediateVoidFuture();
            }

            @Override
            public void waitForMemory()
            {
                waitForBytes.accept(bytes);
            }

            @Override
            public boolean tryReserveMemory(String allocationTag, long delta)
            {
                reserveMemory(allocationTag, delta);
                return true;
            }
        }, 0);
    }

    private record FilterRun(List<RowGroupInfo> rowGroups, TupleDomainParquetPredicate predicate) {}

    @FunctionalInterface
    private interface RowPopulator
    {
        void populate(int rowGroup, int row, Group group);
    }

    private static final class InspectingParquetDataSource
            extends TrackingParquetDataSource
    {
        private final Optional<CountDownLatch> prefetchOverlapBarrier;
        private final LongPredicate barrierPositionFilter;
        private final Predicate<DiskRange> failRead;
        private final AtomicInteger concurrentReads = new AtomicInteger();
        private final AtomicInteger maxConcurrentReads = new AtomicInteger();
        private final AtomicLong peakActiveBufferBytes = new AtomicLong();
        private final AggregatedMemoryContext memoryContext = exactTrackingMemoryContext(bytes -> peakActiveBufferBytes.accumulateAndGet(bytes, Math::max), _ -> {});

        public InspectingParquetDataSource(Slice input, ParquetReaderOptions options)
        {
            this(input, options, Optional.empty());
        }

        public InspectingParquetDataSource(Slice input, ParquetReaderOptions options, DiskRange failure)
        {
            this(input, options, Optional.empty(), Optional.empty(), _ -> false, range -> overlaps(range, failure));
        }

        public InspectingParquetDataSource(Slice input, ParquetReaderOptions options, Optional<ParquetPrefetchLimiter> prefetchLimiter)
        {
            this(input, options, prefetchLimiter, Optional.empty(), _ -> false, _ -> false);
        }

        public InspectingParquetDataSource(
                Slice input,
                ParquetReaderOptions options,
                Optional<ParquetPrefetchLimiter> prefetchLimiter,
                Optional<CountDownLatch> prefetchOverlapBarrier,
                LongPredicate barrierPositionFilter,
                Predicate<DiskRange> failRead)
        {
            super(input, input.length(), options, prefetchLimiter);
            this.prefetchOverlapBarrier = prefetchOverlapBarrier;
            this.barrierPositionFilter = barrierPositionFilter;
            this.failRead = failRead;
        }

        public AggregatedMemoryContext memoryContext()
        {
            return memoryContext;
        }

        public long rangeReadBytes()
        {
            return getRangeReads().stream().mapToLong(DiskRange::length).sum();
        }

        public long getCurrentActiveBufferBytes()
        {
            return memoryContext.getBytes();
        }

        public long getPeakActiveBufferBytes()
        {
            return peakActiveBufferBytes.get();
        }

        public int getMaxConcurrentReads()
        {
            return maxConcurrentReads.get();
        }

        @Override
        protected void readInternal(long position, byte[] buffer, int bufferOffset, int bufferLength)
                throws IOException
        {
            readRange(position, buffer, bufferOffset, bufferLength, false);
        }

        @Override
        protected Metrics readPrefetched(long position, byte[] buffer)
                throws IOException
        {
            readRange(position, buffer, 0, buffer.length, true);
            return Metrics.EMPTY;
        }

        private void readRange(long position, byte[] buffer, int bufferOffset, int bufferLength, boolean prefetched)
                throws IOException
        {
            int inFlight = concurrentReads.incrementAndGet();
            maxConcurrentReads.accumulateAndGet(inFlight, Math::max);
            try {
                if (prefetched && prefetchOverlapBarrier.isPresent() && barrierPositionFilter.test(position)) {
                    CountDownLatch barrier = prefetchOverlapBarrier.get();
                    barrier.countDown();
                    try {
                        if (!barrier.await(30, SECONDS)) {
                            throw new AssertionError("Timed out waiting for concurrent prefetch overlap");
                        }
                    }
                    catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                        throw new InterruptedIOException("Interrupted during simulated prefetch");
                    }
                }
                if (failRead.test(new DiskRange(position, bufferLength))) {
                    throw new IOException("Simulated dropped connection at offset " + position);
                }
                super.readInternal(position, buffer, bufferOffset, bufferLength);
            }
            finally {
                concurrentReads.decrementAndGet();
            }
        }
    }
}
