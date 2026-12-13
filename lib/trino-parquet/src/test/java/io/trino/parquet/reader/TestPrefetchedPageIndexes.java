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
import io.airlift.slice.Slices;
import io.airlift.units.DataSize;
import io.trino.parquet.AbstractParquetDataSource;
import io.trino.parquet.Column;
import io.trino.parquet.DiskRange;
import io.trino.parquet.Field;
import io.trino.parquet.ParquetDataSourceId;
import io.trino.parquet.ParquetReaderOptions;
import io.trino.parquet.PrefetchedSlice;
import io.trino.parquet.cache.MemoryParquetFooterCache;
import io.trino.parquet.cache.ParquetFooterCache;
import io.trino.parquet.cache.ParquetFooterCacheKey;
import io.trino.parquet.metadata.BlockMetadata;
import io.trino.parquet.metadata.ColumnChunkMetadata;
import io.trino.parquet.metadata.ParquetMetadata;
import io.trino.parquet.predicate.TupleDomainParquetPredicate;
import io.trino.parquet.writer.ParquetWriterOptions;
import io.trino.spi.Page;
import io.trino.spi.block.Block;
import io.trino.spi.block.BlockBuilder;
import io.trino.spi.connector.SourcePage;
import io.trino.spi.predicate.Domain;
import io.trino.spi.predicate.TupleDomain;
import io.trino.spi.type.Type;
import org.apache.parquet.column.ColumnDescriptor;
import org.apache.parquet.io.MessageColumnIO;
import org.apache.parquet.schema.MessageType;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;

import static io.trino.memory.context.AggregatedMemoryContext.newSimpleAggregatedMemoryContext;
import static io.trino.parquet.ParquetTestUtils.writeParquetFile;
import static io.trino.parquet.ParquetTypeUtils.constructField;
import static io.trino.parquet.ParquetTypeUtils.getColumnIO;
import static io.trino.parquet.ParquetTypeUtils.getDescriptors;
import static io.trino.parquet.predicate.PredicateUtils.buildPredicate;
import static io.trino.parquet.predicate.PredicateUtils.getFilteredRowGroups;
import static io.trino.spi.type.BigintType.BIGINT;
import static java.lang.Math.min;
import static java.lang.Math.toIntExact;
import static org.assertj.core.api.Assertions.assertThat;
import static org.joda.time.DateTimeZone.UTC;

public class TestPrefetchedPageIndexes
{
    @Test
    public void testPrefetchedSliceBounds()
    {
        Slice data = Slices.wrappedBuffer(new byte[] {10, 20, 30, 40, 50});
        PrefetchedSlice prefetched = new PrefetchedSlice(100, data);

        assertThat(prefetched.slice(100, 5)).hasValue(data);
        assertThat(prefetched.slice(101, 3)).hasValue(data.slice(1, 3));
        assertThat(prefetched.slice(104, 1)).hasValue(data.slice(4, 1));

        assertThat(prefetched.slice(99, 1)).isEmpty();
        assertThat(prefetched.slice(99, 5)).isEmpty();
        assertThat(prefetched.slice(100, 6)).isEmpty();
        assertThat(prefetched.slice(104, 2)).isEmpty();
        assertThat(prefetched.slice(105, 1)).isEmpty();
        assertThat(prefetched.slice(100, 0)).isEmpty();
        assertThat(prefetched.slice(100, -1)).isEmpty();
        assertThat(prefetched.slice(Long.MAX_VALUE, 1)).isEmpty();
        assertThat(prefetched.slice(100, Integer.MAX_VALUE)).isEmpty();
    }

    @Test
    public void testPageIndexesServedFromTailRead()
            throws IOException
    {
        Slice parquetFile = writeSortedParquetFile(true);
        ParquetReaderOptions options = ParquetReaderOptions.defaultOptions();
        TrackingParquetDataSource dataSource = new TrackingParquetDataSource(parquetFile, options);

        ParquetMetadata metadata = MetadataReader.readFooter(dataSource, options, Optional.empty(), Optional.empty());
        assertThat(metadata.getPrefetchedPageIndexes()).isPresent();
        assertThat(dataSource.tailReads).hasSize(1);
        assertThat(dataSource.rangeReads).isEmpty();

        List<Long> values = readFilteredValues(dataSource, metadata, options, 5_000L);
        assertThat(values).containsExactly(5_000L);
        // Only the data page range read should happen; page indexes came from the footer tail read.
        assertThat(dataSource.rangeReads).hasSize(1);
        assertThat(dataSource.rangeReads.getFirst().end())
                .isLessThanOrEqualTo(metadata.getPrefetchedPageIndexes().orElseThrow().offset());
        long chunksSize = metadata.getBlocks().getFirst().columns().stream()
                .mapToLong(ColumnChunkMetadata::getTotalSize)
                .sum();
        assertThat(dataSource.rangeReads.getFirst().length()).isLessThan(chunksSize);
    }

    @Test
    public void testPageIndexesServedFromFooterCache()
            throws IOException
    {
        Slice parquetFile = writeSortedParquetFile(true);
        ParquetReaderOptions options = ParquetReaderOptions.defaultOptions();
        ParquetFooterCacheKey cacheKey = new ParquetFooterCacheKey("file:///sorted.parquet", parquetFile.length());
        RecordingFooterCache cache = new RecordingFooterCache();

        // Cold read populates cache with trimmed [pageIndexes + footer] bytes (not data pages)
        TrackingParquetDataSource missDataSource = new TrackingParquetDataSource(parquetFile, options);
        ParquetMetadata missMetadata = MetadataReader.readFooter(missDataSource, options, Optional.empty(), Optional.empty(), cache, cacheKey);
        assertThat(missDataSource.tailReads).hasSize(1);
        assertThat(missMetadata.getPrefetchedPageIndexes()).isPresent();

        Slice cachedBytes = cache.values.get(cacheKey);
        assertThat(cachedBytes).isNotNull();
        long expectedTailLength = parquetFile.length() - missMetadata.getPrefetchedPageIndexes().orElseThrow().offset();
        assertThat(cachedBytes.length()).isEqualTo(toIntExact(expectedTailLength));
        assertThat(cachedBytes.length()).isLessThan(parquetFile.length());

        // Warm cache hit does zero tail reads and zero index range reads
        TrackingParquetDataSource hitDataSource = new TrackingParquetDataSource(parquetFile, options);
        ParquetMetadata hitMetadata = MetadataReader.readFooter(hitDataSource, options, Optional.empty(), Optional.empty(), cache, cacheKey);
        assertThat(hitDataSource.tailReads).isEmpty();
        assertThat(hitMetadata.getPrefetchedPageIndexes()).isPresent();

        List<Long> values = readFilteredValues(hitDataSource, hitMetadata, options, 5_000L);
        assertThat(values).containsExactly(5_000L);
        // Only the data page read occurs; no readTail and no index readFully
        assertThat(hitDataSource.tailReads).isEmpty();
        assertThat(hitDataSource.rangeReads).hasSize(1);
        assertThat(hitDataSource.rangeReads.getFirst().end())
                .isLessThanOrEqualTo(hitMetadata.getPrefetchedPageIndexes().orElseThrow().offset());
        long chunksSize = hitMetadata.getBlocks().getFirst().columns().stream()
                .mapToLong(ColumnChunkMetadata::getTotalSize)
                .sum();
        assertThat(hitDataSource.rangeReads.getFirst().length()).isLessThan(chunksSize);
    }

    @Test
    public void testFallbackWhenFooterReadTooSmallForPageIndexes()
            throws IOException
    {
        Slice parquetFile = writeSortedParquetFile(true);
        int exactFooterLength = MetadataReader.readFooterBytes(
                new TrackingParquetDataSource(parquetFile, ParquetReaderOptions.defaultOptions()),
                ParquetReaderOptions.defaultOptions()).length();

        // Force footerReadSize to cover only the footer (no page indexes in the tail buffer)
        ParquetReaderOptions options = ParquetReaderOptions.builder()
                .withFooterReadSize(DataSize.ofBytes(exactFooterLength))
                .build();
        TrackingParquetDataSource dataSource = new TrackingParquetDataSource(parquetFile, options);
        ParquetFooterCacheKey cacheKey = new ParquetFooterCacheKey("file:///small-tail.parquet", parquetFile.length());
        RecordingFooterCache cache = new RecordingFooterCache();

        ParquetMetadata metadata = MetadataReader.readFooter(dataSource, options, Optional.empty(), Optional.empty(), cache, cacheKey);
        assertThat(metadata.getPrefetchedPageIndexes()).isEmpty();
        assertThat(cache.values.get(cacheKey).length()).isEqualTo(exactFooterLength);

        List<Long> values = readFilteredValues(dataSource, metadata, options, 5_000L);
        assertThat(values).containsExactly(5_000L);
        // Falls back to reading page indexes + data pages (2 range reads)
        assertThat(dataSource.rangeReads).hasSize(2);
    }

    @Test
    public void testPartialPageIndexOverlapDoesNotCachePartialIndexes()
            throws IOException
    {
        Slice parquetFile = writeSortedParquetFile(true);
        ParquetMetadata fullMetadata = MetadataReader.readFooter(
                new TrackingParquetDataSource(parquetFile, ParquetReaderOptions.defaultOptions()),
                ParquetReaderOptions.defaultOptions(),
                Optional.empty(),
                Optional.empty());
        int exactFooterLength = MetadataReader.readFooterBytes(
                new TrackingParquetDataSource(parquetFile, ParquetReaderOptions.defaultOptions()),
                ParquetReaderOptions.defaultOptions()).length();

        BlockMetadata block = fullMetadata.getBlocks().getFirst();
        ColumnChunkMetadata keyChunk = block.columns().getFirst();
        long earliestColumnIndexOffset = keyChunk.getColumnIndexReference().getOffset();
        long offsetIndexStart = keyChunk.getOffsetIndexReference().getOffset();
        // Verify offset indexes follow column indexes so a tail starting at offsetIndexStart covers only offset indexes
        assertThat(offsetIndexStart).isGreaterThan(earliestColumnIndexOffset);

        int partialTailSize = toIntExact(parquetFile.length() - offsetIndexStart);
        ParquetReaderOptions options = ParquetReaderOptions.builder()
                .withFooterReadSize(DataSize.ofBytes(partialTailSize))
                .build();
        TrackingParquetDataSource dataSource = new TrackingParquetDataSource(parquetFile, options);
        ParquetFooterCacheKey cacheKey = new ParquetFooterCacheKey("file:///partial-tail.parquet", parquetFile.length());
        RecordingFooterCache cache = new RecordingFooterCache();

        ParquetMetadata metadata = MetadataReader.readFooter(dataSource, options, Optional.empty(), Optional.empty(), cache, cacheKey);
        // Cold read still exposes the in-buffer offset indexes
        assertThat(metadata.getPrefetchedPageIndexes()).isPresent();
        assertThat(metadata.getPrefetchedPageIndexes().orElseThrow().offset()).isEqualTo(offsetIndexStart);
        // Cache holds only the bare footer because not all page indexes fit in the tail read
        assertThat(cache.values.get(cacheKey).length()).isEqualTo(exactFooterLength);

        List<Long> values = readFilteredValues(dataSource, metadata, options, 5_000L);
        assertThat(values).containsExactly(5_000L);
        // Missing column index is fetched via planRead, plus the data page read
        assertThat(dataSource.rangeReads).hasSize(2);
        assertThat(dataSource.rangeReads.getFirst().offset()).isEqualTo(earliestColumnIndexOffset);
        assertThat(dataSource.rangeReads.getFirst().end()).isLessThanOrEqualTo(offsetIndexStart);
    }

    @Test
    public void testFileWithoutPageIndexesCachesOnlyFooter()
            throws IOException
    {
        Slice parquetFile = writeSortedParquetFile(false);
        ParquetReaderOptions options = ParquetReaderOptions.defaultOptions();
        int exactFooterLength = MetadataReader.readFooterBytes(
                new TrackingParquetDataSource(parquetFile, options),
                options).length();

        TrackingParquetDataSource dataSource = new TrackingParquetDataSource(parquetFile, options);
        ParquetFooterCacheKey cacheKey = new ParquetFooterCacheKey("file:///no-index.parquet", parquetFile.length());
        RecordingFooterCache cache = new RecordingFooterCache();

        ParquetMetadata metadata = MetadataReader.readFooter(dataSource, options, Optional.empty(), Optional.empty(), cache, cacheKey);
        assertThat(metadata.getPrefetchedPageIndexes()).isEmpty();
        assertThat(cache.values.get(cacheKey).length()).isEqualTo(exactFooterLength);
    }

    @Test
    public void testUseColumnIndexDisabledCachesOnlyFooter()
            throws IOException
    {
        Slice parquetFile = writeSortedParquetFile(true);
        ParquetReaderOptions defaultOptions = ParquetReaderOptions.defaultOptions();
        int exactFooterLength = MetadataReader.readFooterBytes(
                new TrackingParquetDataSource(parquetFile, defaultOptions),
                defaultOptions).length();

        ParquetReaderOptions disabledOptions = ParquetReaderOptions.builder()
                .withUseColumnIndex(false)
                .build();
        TrackingParquetDataSource dataSource = new TrackingParquetDataSource(parquetFile, disabledOptions);
        ParquetFooterCacheKey cacheKey = new ParquetFooterCacheKey("file:///column-index-disabled.parquet", parquetFile.length());
        RecordingFooterCache cache = new RecordingFooterCache();

        ParquetMetadata metadata = MetadataReader.readFooter(dataSource, disabledOptions, Optional.empty(), Optional.empty(), cache, cacheKey);
        assertThat(metadata.getPrefetchedPageIndexes()).isEmpty();
        assertThat(cache.values.get(cacheKey).length()).isEqualTo(exactFooterLength);
    }

    @Test
    public void testWrongEstimatedFileSizeFallsBackToPlanRead()
            throws IOException
    {
        Slice parquetFile = writeSortedParquetFile(true);
        ParquetReaderOptions options = ParquetReaderOptions.defaultOptions();
        int exactFooterLength = MetadataReader.readFooterBytes(
                new TrackingParquetDataSource(parquetFile, options),
                options).length();

        for (long delta : new long[] {-100L, 100L}) {
            long wrongSize = parquetFile.length() + delta;
            TrackingParquetDataSource dataSource = new TrackingParquetDataSource(parquetFile, wrongSize, options);
            ParquetFooterCacheKey cacheKey = new ParquetFooterCacheKey("file:///wrong-size-" + delta + ".parquet", wrongSize);
            RecordingFooterCache cache = new RecordingFooterCache();

            ParquetMetadata metadata = MetadataReader.readFooter(dataSource, options, Optional.empty(), Optional.empty(), cache, cacheKey);
            // Tail offsets do not match metadataIndex, so prefetched page indexes are rejected and only the footer is cached.
            assertThat(metadata.getPrefetchedPageIndexes()).isEmpty();
            assertThat(cache.values.get(cacheKey).length()).isEqualTo(exactFooterLength);

            List<Long> values = readFilteredValues(dataSource, metadata, options, 5_000L);
            assertThat(values).containsExactly(5_000L);
            // Falls back to planRead for indexes + data page read
            assertThat(dataSource.rangeReads).hasSize(2);
        }
    }

    @Test
    public void testLargeChunkOffsetIndexServedFromTailRead()
            throws IOException
    {
        Slice parquetFile = writeSortedParquetFile(true);
        ParquetReaderOptions options = ParquetReaderOptions.builder()
                .withMaxBufferSize(DataSize.ofBytes(2048))
                .withMaxReadBlockRowCount(500)
                .build();
        TrackingParquetDataSource dataSource = new TrackingParquetDataSource(parquetFile, options);

        ParquetMetadata metadata = MetadataReader.readFooter(dataSource, options, Optional.empty(), Optional.empty());
        assertThat(metadata.getPrefetchedPageIndexes()).isPresent();
        long pageIndexStart = metadata.getPrefetchedPageIndexes().orElseThrow().offset();

        MessageType fileSchema = metadata.getFileMetaData().getSchema();
        Map<List<String>, ColumnDescriptor> descriptorsByPath = getDescriptors(fileSchema, fileSchema);
        TupleDomainParquetPredicate predicate = buildPredicate(fileSchema, TupleDomain.all(), descriptorsByPath, UTC);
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
                options);
        // Ensure column chunk exceeds maxBufferSize so ParquetReader uses largeChunkOffsetIndexes
        assertThat(rowGroups.getFirst().prunedBlockMetadata().getColumnChunkMetaData(descriptorsByPath.get(ImmutableList.of("data"))).getTotalSize())
                .isGreaterThan(options.getMaxBufferSize().toBytes());

        MessageColumnIO columnIO = getColumnIO(fileSchema, fileSchema);
        List<Column> columns = ImmutableList.of(
                new Column("key", constructField(BIGINT, columnIO.getChild("key")).orElseThrow()),
                new Column("data", constructField(BIGINT, columnIO.getChild("data")).orElseThrow()));

        long lastDataValue = -1;
        try (ParquetReader reader = new ParquetReader(
                Optional.ofNullable(metadata.getFileMetaData().getCreatedBy()),
                columns,
                false,
                rowGroups,
                dataSource,
                UTC,
                newSimpleAggregatedMemoryContext(),
                options,
                RuntimeException::new,
                ImmutableList.of(predicate),
                Optional.empty(),
                metadata.getDecryptionContext())) {
            SourcePage page = reader.nextPage();
            while (page != null) {
                Block keyBlock = page.getBlock(0);
                // Only materialize `data` when key == 9999 so earlier pages of `data` are skipped via largeChunkOffsetIndexes
                for (int position = 0; position < page.getPositionCount(); position++) {
                    if (BIGINT.getLong(keyBlock, position) == 9_999L) {
                        Block dataBlock = page.getBlock(1);
                        lastDataValue = BIGINT.getLong(dataBlock, position);
                    }
                }
                page = reader.nextPage();
            }
        }
        assertThat(lastDataValue).isEqualTo(9_999L);
        // All range reads must be for data chunks only; largeChunkOffsetIndexes served the offset index from the tail read.
        assertThat(dataSource.rangeReads).isNotEmpty();
        assertThat(dataSource.rangeReads).allSatisfy(range -> assertThat(range.end()).isLessThanOrEqualTo(pageIndexStart));
    }

    @Test
    public void testMultiRowGroupFallbackBatchedIntoSingleRead()
            throws IOException
    {
        // Write 4 row groups where every row group spans keys [0..9999]
        List<Type> types = ImmutableList.of(BIGINT, BIGINT);
        List<String> columnNames = ImmutableList.of("key", "data");
        ImmutableList.Builder<Page> pages = ImmutableList.builder();
        for (int rowGroup = 0; rowGroup < 4; rowGroup++) {
            for (int start = 0; start < 2_000; start += 250) {
                BlockBuilder keyBuilder = BIGINT.createFixedSizeBlockBuilder(250);
                BlockBuilder dataBuilder = BIGINT.createFixedSizeBlockBuilder(250);
                for (int i = 0; i < 250; i++) {
                    long key = (start + i) * 5L;
                    BIGINT.writeLong(keyBuilder, key);
                    BIGINT.writeLong(dataBuilder, rowGroup * 100_000L + key);
                }
                pages.add(new Page(keyBuilder.build(), dataBuilder.build()));
            }
        }
        Slice parquetFile = writeParquetFile(
                ParquetWriterOptions.builder()
                        .setMaxBlockSize(DataSize.ofBytes(16 * 1024))
                        .setMaxPageValueCount(250)
                        .setPageIndexEnabled(true)
                        .build(),
                types,
                columnNames,
                pages.build());

        int exactFooterLength = MetadataReader.readFooterBytes(
                new TrackingParquetDataSource(parquetFile, ParquetReaderOptions.defaultOptions()),
                ParquetReaderOptions.defaultOptions()).length();

        // Force all 4 row groups' page indexes outside the tail read
        ParquetReaderOptions options = ParquetReaderOptions.builder()
                .withFooterReadSize(DataSize.ofBytes(exactFooterLength))
                .build();
        TrackingParquetDataSource dataSource = new TrackingParquetDataSource(parquetFile, options);
        ParquetMetadata metadata = MetadataReader.readFooter(dataSource, options, Optional.empty(), Optional.empty());
        assertThat(metadata.getBlocks().size()).isGreaterThanOrEqualTo(4);
        assertThat(metadata.getPrefetchedPageIndexes()).isEmpty();

        MessageType fileSchema = metadata.getFileMetaData().getSchema();
        Map<List<String>, ColumnDescriptor> descriptorsByPath = getDescriptors(fileSchema, fileSchema);
        ColumnDescriptor keyDescriptor = descriptorsByPath.get(ImmutableList.of("key"));
        TupleDomain<ColumnDescriptor> tupleDomain = TupleDomain.withColumnDomains(ImmutableMap.of(keyDescriptor, Domain.singleValue(BIGINT, 5_000L)));
        TupleDomainParquetPredicate predicate = buildPredicate(fileSchema, tupleDomain, descriptorsByPath, UTC);

        List<RowGroupInfo> rowGroups = getFilteredRowGroups(
                0,
                dataSource.getEstimatedSize(),
                dataSource,
                metadata,
                ImmutableList.of(tupleDomain),
                ImmutableList.of(predicate),
                descriptorsByPath,
                UTC,
                1000,
                options);
        assertThat(rowGroups).hasSameSizeAs(metadata.getBlocks());
        // All candidate row groups' page indexes must be fetched in ONE batched planRead, not one per row group.
        assertThat(dataSource.rangeReads).hasSize(1);
    }

    @Test
    public void testMemoryParquetFooterCacheCompressesFooterAndPageIndexes()
            throws IOException
    {
        // Use a wider multi-column file so footer + page indexes resemble real tables (~10+ kB uncompressed).
        int columnCount = 12;
        List<Type> types = ImmutableList.<Type>builder()
                .addAll(Collections.nCopies(columnCount, BIGINT))
                .build();
        List<String> columnNames = new ArrayList<>(columnCount);
        columnNames.add("key");
        columnNames.add("data");
        for (int i = 2; i < columnCount; i++) {
            columnNames.add("col_" + i);
        }
        ImmutableList.Builder<Page> pages = ImmutableList.builder();
        int batchSize = 500;
        for (int start = 0; start < 10_000; start += batchSize) {
            Block[] blocks = new Block[columnCount];
            for (int c = 0; c < columnCount; c++) {
                BlockBuilder builder = BIGINT.createFixedSizeBlockBuilder(batchSize);
                for (int i = 0; i < batchSize; i++) {
                    BIGINT.writeLong(builder, start + i + c * 100_000L);
                }
                blocks[c] = builder.build();
            }
            pages.add(new Page(blocks));
        }
        Slice parquetFile = writeParquetFile(
                ParquetWriterOptions.builder()
                        .setMaxPageValueCount(500)
                        .setPageIndexEnabled(true)
                        .build(),
                types,
                columnNames,
                pages.build());

        ParquetReaderOptions options = ParquetReaderOptions.defaultOptions();
        ParquetMetadata sample = MetadataReader.readFooter(
                new TrackingParquetDataSource(parquetFile, options),
                options,
                Optional.empty(),
                Optional.empty());
        int uncompressedEntrySize = toIntExact(parquetFile.length() - sample.getPrefetchedPageIndexes().orElseThrow().offset());

        // Guava splits maximumWeight across 4 segments by default, so maxSize = 2 * uncompressedEntrySize gives
        // each segment only 50% of uncompressedEntrySize: an uncompressed entry would be evicted immediately,
        // whereas Zstd compression keeps the entry well under 50% so it stays cached.
        MemoryParquetFooterCache cache = new MemoryParquetFooterCache(DataSize.ofBytes(uncompressedEntrySize * 2L));
        ParquetFooterCacheKey key = new ParquetFooterCacheKey("file:///compressed.parquet", parquetFile.length());
        TrackingParquetDataSource missSource = new TrackingParquetDataSource(parquetFile, options);
        MetadataReader.readFooter(missSource, options, Optional.empty(), Optional.empty(), cache, key);
        assertThat(missSource.tailReads).hasSize(1);

        TrackingParquetDataSource hitSource = new TrackingParquetDataSource(parquetFile, options);
        ParquetMetadata hitMetadata = MetadataReader.readFooter(hitSource, options, Optional.empty(), Optional.empty(), cache, key);
        assertThat(hitSource.tailReads).isEmpty();
        assertThat(hitMetadata.getPrefetchedPageIndexes()).isPresent();
        assertThat(readFilteredValues(hitSource, hitMetadata, options, 5_000L)).containsExactly(5_000L + 100_000L);
        assertThat(hitSource.rangeReads).hasSize(1);
    }

    @Test
    public void testOffsetIndexDecodedLazilyWhenNoPagesSkipped()
            throws IOException
    {
        // Unsorted keys so every page spans [0..9999] and ColumnIndex skips 0 pages.
        List<Type> types = ImmutableList.of(BIGINT, BIGINT);
        List<String> columnNames = ImmutableList.of("key", "data");
        ImmutableList.Builder<Page> pages = ImmutableList.builder();
        int batchSize = 500;
        for (int start = 0; start < 10_000; start += batchSize) {
            BlockBuilder keyBuilder = BIGINT.createFixedSizeBlockBuilder(batchSize);
            BlockBuilder dataBuilder = BIGINT.createFixedSizeBlockBuilder(batchSize);
            for (int i = 0; i < batchSize; i++) {
                long row = start + i;
                BIGINT.writeLong(keyBuilder, (row * 7919) % 10_000);
                BIGINT.writeLong(dataBuilder, row);
            }
            pages.add(new Page(keyBuilder.build(), dataBuilder.build()));
        }
        Slice parquetFile = writeParquetFile(
                ParquetWriterOptions.builder()
                        .setMaxPageValueCount(500)
                        .setPageIndexEnabled(true)
                        .build(),
                types,
                columnNames,
                pages.build());

        ParquetReaderOptions options = ParquetReaderOptions.defaultOptions();
        ParquetMetadata metadata = MetadataReader.readFooter(
                new TrackingParquetDataSource(parquetFile, options),
                options,
                Optional.empty(),
                Optional.empty());
        // Corrupt the `data` column's OffsetIndex bytes in a copy of the file; since 0 pages are skipped,
        // `data`'s OffsetIndex must never be decoded.
        ColumnChunkMetadata dataChunk = metadata.getBlocks().getFirst().columns().get(1);
        Slice corruptedFile = parquetFile.copy();
        corruptedFile.slice(toIntExact(dataChunk.getOffsetIndexReference().getOffset()), dataChunk.getOffsetIndexReference().getLength())
                .fill((byte) 0xFF);

        TrackingParquetDataSource dataSource = new TrackingParquetDataSource(corruptedFile, options);
        ParquetMetadata corruptedMetadata = MetadataReader.readFooter(dataSource, options, Optional.empty(), Optional.empty());
        List<Long> values = readFilteredValues(dataSource, corruptedMetadata, options, 5_000L);
        assertThat(values).hasSize(1);
    }

    private static Slice writeSortedParquetFile(boolean pageIndexEnabled)
            throws IOException
    {
        List<Type> types = ImmutableList.of(BIGINT, BIGINT);
        List<String> columnNames = ImmutableList.of("key", "data");
        ImmutableList.Builder<Page> pages = ImmutableList.builder();
        int totalRows = 10_000;
        int batchSize = 500;
        for (int start = 0; start < totalRows; start += batchSize) {
            BlockBuilder keyBuilder = BIGINT.createFixedSizeBlockBuilder(batchSize);
            BlockBuilder dataBuilder = BIGINT.createFixedSizeBlockBuilder(batchSize);
            for (int i = 0; i < batchSize; i++) {
                long value = start + i;
                BIGINT.writeLong(keyBuilder, value);
                BIGINT.writeLong(dataBuilder, value);
            }
            pages.add(new Page(keyBuilder.build(), dataBuilder.build()));
        }
        return writeParquetFile(
                ParquetWriterOptions.builder()
                        .setMaxPageValueCount(500)
                        .setPageIndexEnabled(pageIndexEnabled)
                        .build(),
                types,
                columnNames,
                pages.build());
    }

    private static List<Long> readFilteredValues(TrackingParquetDataSource dataSource, ParquetMetadata metadata, ParquetReaderOptions options, long targetKey)
            throws IOException
    {
        MessageType fileSchema = metadata.getFileMetaData().getSchema();
        Map<List<String>, ColumnDescriptor> descriptorsByPath = getDescriptors(fileSchema, fileSchema);
        ColumnDescriptor keyDescriptor = descriptorsByPath.get(ImmutableList.of("key"));
        TupleDomain<ColumnDescriptor> tupleDomain = TupleDomain.withColumnDomains(ImmutableMap.of(keyDescriptor, Domain.singleValue(BIGINT, targetKey)));
        TupleDomainParquetPredicate predicate = buildPredicate(fileSchema, tupleDomain, descriptorsByPath, UTC);

        List<RowGroupInfo> rowGroups = getFilteredRowGroups(
                0,
                dataSource.getEstimatedSize(),
                dataSource,
                metadata,
                ImmutableList.of(tupleDomain),
                ImmutableList.of(predicate),
                descriptorsByPath,
                UTC,
                1000,
                options);

        MessageColumnIO columnIO = getColumnIO(fileSchema, fileSchema);
        Field keyField = constructField(BIGINT, columnIO.getChild("key")).orElseThrow();
        Field dataField = constructField(BIGINT, columnIO.getChild("data")).orElseThrow();
        List<Column> columns = ImmutableList.of(new Column("key", keyField), new Column("data", dataField));

        List<Long> matchingData = new ArrayList<>();
        try (ParquetReader reader = new ParquetReader(
                Optional.ofNullable(metadata.getFileMetaData().getCreatedBy()),
                columns,
                false,
                rowGroups,
                dataSource,
                UTC,
                newSimpleAggregatedMemoryContext(),
                options,
                RuntimeException::new,
                ImmutableList.of(predicate),
                Optional.empty(),
                metadata.getDecryptionContext())) {
            SourcePage page = reader.nextPage();
            while (page != null) {
                Block keyBlock = page.getBlock(0);
                Block dataBlock = page.getBlock(1);
                for (int position = 0; position < page.getPositionCount(); position++) {
                    if (BIGINT.getLong(keyBlock, position) == targetKey) {
                        matchingData.add(BIGINT.getLong(dataBlock, position));
                    }
                }
                page = reader.nextPage();
            }
        }
        return matchingData;
    }

    private static class TrackingParquetDataSource
            extends AbstractParquetDataSource
    {
        private final Slice input;
        private final List<Integer> tailReads = new ArrayList<>();
        private final List<DiskRange> rangeReads = new ArrayList<>();

        public TrackingParquetDataSource(Slice input, ParquetReaderOptions options)
        {
            this(input, input.length(), options);
        }

        public TrackingParquetDataSource(Slice input, long estimatedSize, ParquetReaderOptions options)
        {
            super(new ParquetDataSourceId("tracking"), estimatedSize, options);
            this.input = input;
        }

        @Override
        protected Slice readTailInternal(int length)
        {
            int readSize = toIntExact(min(input.length(), length));
            tailReads.add(readSize);
            return input.slice(input.length() - readSize, readSize);
        }

        @Override
        protected void readInternal(long position, byte[] buffer, int bufferOffset, int bufferLength)
        {
            rangeReads.add(new DiskRange(position, bufferLength));
            input.getBytes(toIntExact(position), buffer, bufferOffset, bufferLength);
        }
    }

    private static class RecordingFooterCache
            implements ParquetFooterCache
    {
        private final Map<ParquetFooterCacheKey, Slice> values = new HashMap<>();

        @Override
        public Optional<Slice> get(ParquetFooterCacheKey key)
        {
            return Optional.ofNullable(values.get(key));
        }

        @Override
        public void put(ParquetFooterCacheKey key, Slice footerBytes)
        {
            values.put(key, footerBytes.copy());
        }
    }
}
