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
import io.airlift.slice.DynamicSliceOutput;
import io.airlift.slice.Slice;
import io.airlift.slice.Slices;
import io.airlift.units.DataSize;
import io.trino.parquet.Column;
import io.trino.parquet.Field;
import io.trino.parquet.ParquetReaderOptions;
import io.trino.parquet.PrefetchedSlice;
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
import org.apache.hadoop.fs.Path;
import org.apache.parquet.column.ColumnDescriptor;
import org.apache.parquet.example.data.Group;
import org.apache.parquet.example.data.simple.SimpleGroupFactory;
import org.apache.parquet.format.ColumnChunk;
import org.apache.parquet.format.ColumnMetaData;
import org.apache.parquet.format.FileMetaData;
import org.apache.parquet.format.RowGroup;
import org.apache.parquet.format.Util;
import org.apache.parquet.hadoop.ParquetWriter;
import org.apache.parquet.hadoop.example.ExampleParquetWriter;
import org.apache.parquet.io.MessageColumnIO;
import org.apache.parquet.schema.MessageType;
import org.apache.parquet.schema.MessageTypeParser;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.file.Files;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.stream.LongStream;

import static io.trino.memory.context.AggregatedMemoryContext.newSimpleAggregatedMemoryContext;
import static io.trino.parquet.ParquetTestUtils.writeParquetFile;
import static io.trino.parquet.ParquetTypeUtils.constructField;
import static io.trino.parquet.ParquetTypeUtils.getColumnIO;
import static io.trino.parquet.ParquetTypeUtils.getDescriptors;
import static io.trino.parquet.predicate.PredicateUtils.buildPredicate;
import static io.trino.parquet.predicate.PredicateUtils.getFilteredRowGroups;
import static io.trino.spi.type.BigintType.BIGINT;
import static java.lang.Math.toIntExact;
import static org.apache.parquet.hadoop.ParquetFileWriter.Mode.OVERWRITE;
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
        assertThat(dataSource.getTailReads()).hasSize(1);
        assertThat(dataSource.getRangeReads()).isEmpty();

        List<Long> values = readFilteredValues(dataSource, metadata, options, 5_000L);
        assertThat(values).containsExactly(5_000L);
        // Only the data page range read should happen; page indexes came from the footer tail read.
        assertThat(dataSource.getRangeReads()).hasSize(1);
        assertThat(dataSource.getRangeReads().getFirst().end())
                .isLessThanOrEqualTo(earliestPageIndexOffset(metadata));
        long chunksSize = metadata.getBlocks().getFirst().columns().stream()
                .mapToLong(ColumnChunkMetadata::getTotalSize)
                .sum();
        assertThat(dataSource.getRangeReads().getFirst().length()).isLessThan(chunksSize);
    }

    @Test
    public void testFooterCacheStoresOnlyFooterBytes()
            throws IOException
    {
        Slice parquetFile = writeSortedParquetFile(true);
        ParquetReaderOptions options = ParquetReaderOptions.defaultOptions();
        int exactFooterLength = MetadataReader.readFooterBytes(
                new TrackingParquetDataSource(parquetFile, options),
                options).length();
        ParquetFooterCacheKey cacheKey = new ParquetFooterCacheKey("file:///sorted.parquet", parquetFile.length());
        RecordingFooterCache cache = new RecordingFooterCache();

        // Cold read reuses page indexes from readTail but populates the footer cache with only the bare footer
        TrackingParquetDataSource missDataSource = new TrackingParquetDataSource(parquetFile, options);
        ParquetMetadata missMetadata = MetadataReader.readFooter(missDataSource, options, Optional.empty(), Optional.empty(), cache, cacheKey);
        assertThat(missDataSource.getTailReads()).hasSize(1);
        assertThat(missMetadata.getPrefetchedPageIndexes()).isPresent();
        assertThat(readFilteredValues(missDataSource, missMetadata, options, 5_000L)).containsExactly(5_000L);
        assertThat(missDataSource.getRangeReads()).hasSize(1);
        assertThat(missDataSource.getRangeReads().getFirst().end())
                .isLessThanOrEqualTo(earliestPageIndexOffset(missMetadata));

        Slice cachedBytes = cache.values.get(cacheKey);
        assertThat(cachedBytes).isNotNull();
        assertThat(cachedBytes.length()).isEqualTo(exactFooterLength);

        // Warm cache hit does zero tail reads and falls back to planRead for page indexes
        TrackingParquetDataSource hitDataSource = new TrackingParquetDataSource(parquetFile, options);
        ParquetMetadata hitMetadata = MetadataReader.readFooter(hitDataSource, options, Optional.empty(), Optional.empty(), cache, cacheKey);
        assertThat(hitDataSource.getTailReads()).isEmpty();
        assertThat(hitMetadata.getPrefetchedPageIndexes()).isEmpty();
        assertThat(readFilteredValues(hitDataSource, hitMetadata, options, 5_000L)).containsExactly(5_000L);
        assertThat(hitDataSource.getRangeReads()).hasSize(2);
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

        ParquetMetadata metadata = MetadataReader.readFooter(dataSource, options, Optional.empty(), Optional.empty());
        assertThat(metadata.getPrefetchedPageIndexes()).isEmpty();

        List<Long> values = readFilteredValues(dataSource, metadata, options, 5_000L);
        assertThat(values).containsExactly(5_000L);
        // Falls back to reading page indexes + data pages (2 range reads)
        assertThat(dataSource.getRangeReads()).hasSize(2);
    }

    @Test
    public void testPartialPageIndexOverlap()
            throws IOException
    {
        Slice parquetFile = writeSortedParquetFile(true);
        ParquetMetadata fullMetadata = MetadataReader.readFooter(
                new TrackingParquetDataSource(parquetFile, ParquetReaderOptions.defaultOptions()),
                ParquetReaderOptions.defaultOptions(),
                Optional.empty(),
                Optional.empty());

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

        ParquetMetadata metadata = MetadataReader.readFooter(dataSource, options, Optional.empty(), Optional.empty());
        assertThat(metadata.getPrefetchedPageIndexes()).isPresent();
        assertThat(metadata.getPrefetchedPageIndexes().orElseThrow().offset()).isEqualTo(offsetIndexStart);

        List<Long> values = readFilteredValues(dataSource, metadata, options, 5_000L);
        assertThat(values).containsExactly(5_000L);
        // Missing column index is fetched via planRead, plus the data page read
        assertThat(dataSource.getRangeReads()).hasSize(2);
        assertThat(dataSource.getRangeReads().getFirst().offset()).isEqualTo(earliestColumnIndexOffset);
        assertThat(dataSource.getRangeReads().getFirst().end()).isLessThanOrEqualTo(offsetIndexStart);
    }

    @Test
    public void testFileWithoutPageIndexesHasNoPrefetchedSlice()
            throws IOException
    {
        Slice parquetFile = writeSortedParquetFile(false);
        ParquetReaderOptions options = ParquetReaderOptions.defaultOptions();
        TrackingParquetDataSource dataSource = new TrackingParquetDataSource(parquetFile, options);

        ParquetMetadata metadata = MetadataReader.readFooter(dataSource, options, Optional.empty(), Optional.empty());
        assertThat(metadata.getPrefetchedPageIndexes()).isEmpty();
    }

    @Test
    public void testWrongEstimatedFileSizeFallsBackToPlanRead()
            throws IOException
    {
        Slice parquetFile = writeSortedParquetFile(true);
        ParquetReaderOptions options = ParquetReaderOptions.defaultOptions();

        for (long delta : new long[] {-100L, 100L}) {
            long wrongSize = parquetFile.length() + delta;
            TrackingParquetDataSource dataSource = new TrackingParquetDataSource(parquetFile, wrongSize, options);

            ParquetMetadata metadata = MetadataReader.readFooter(dataSource, options, Optional.empty(), Optional.empty());
            // Tail offsets do not match metadataIndex, so prefetched page indexes are rejected.
            assertThat(metadata.getPrefetchedPageIndexes()).isEmpty();

            List<Long> values = readFilteredValues(dataSource, metadata, options, 5_000L);
            assertThat(values).containsExactly(5_000L);
            // Falls back to planRead for indexes + data page read
            assertThat(dataSource.getRangeReads()).hasSize(2);
        }
    }

    @Test
    public void testPageIndexesServedWhenBloomFiltersFollowPageIndexes(@TempDir java.nio.file.Path tempDir)
            throws IOException
    {
        Slice parquetFile = writeParquetJavaFileWithBloomFilters(tempDir.resolve("bloom-after-indexes.parquet"));
        ParquetReaderOptions options = ParquetReaderOptions.builder()
                .withBloomFilter(false)
                .build();
        TrackingParquetDataSource dataSource = new TrackingParquetDataSource(parquetFile, options);

        ParquetMetadata metadata = MetadataReader.readFooter(dataSource, options, Optional.empty(), Optional.empty());
        BlockMetadata block = metadata.getBlocks().getFirst();
        long maxPageIndexEnd = block.columns().stream()
                .mapToLong(column -> Math.max(
                        column.getColumnIndexReference().getOffset() + column.getColumnIndexReference().getLength(),
                        column.getOffsetIndexReference().getOffset() + column.getOffsetIndexReference().getLength()))
                .max()
                .orElseThrow();
        long maxBloomFilterEnd = block.columns().stream()
                .filter(column -> column.getBloomFilterOffset() >= 0 && column.getBloomFilterLength() > 0)
                .mapToLong(column -> column.getBloomFilterOffset() + column.getBloomFilterLength())
                .max()
                .orElseThrow();
        assertThat(maxBloomFilterEnd).isGreaterThan(maxPageIndexEnd);
        assertThat(metadata.getPrefetchedPageIndexes()).isPresent();

        List<Long> values = readFilteredValues(dataSource, metadata, options, 1_000L);
        assertThat(values).containsExactly(1_000L);
        // Only the data page range read occurs; page indexes were served from the tail read despite trailing Bloom filters.
        assertThat(dataSource.getRangeReads()).hasSize(1);
        assertThat(dataSource.getRangeReads().getFirst().end())
                .isLessThanOrEqualTo(earliestPageIndexOffset(metadata));
    }

    @Test
    public void testBloomFilterWithoutLengthFallsBackToPlanRead(@TempDir java.nio.file.Path tempDir)
            throws IOException
    {
        // Rewrite a parquet-java file to drop bloom_filter_length (as parquet-java 1.12 and 1.13 write),
        // keeping the Bloom filter bytes between the page indexes and the footer.
        Slice originalFile = writeParquetJavaFileWithBloomFilters(tempDir.resolve("bloom-no-length.parquet"));
        int originalFooterLength = originalFile.getInt(originalFile.length() - 8);
        int footerStart = originalFile.length() - 8 - originalFooterLength;
        FileMetaData fileMetaData = Util.readFileMetaData(originalFile.slice(footerStart, originalFooterLength).getInput());

        long bloomFilterBytes = 0;
        for (RowGroup rowGroup : fileMetaData.getRow_groups()) {
            for (ColumnChunk column : rowGroup.getColumns()) {
                ColumnMetaData metaData = column.getMeta_data();
                if (metaData != null && metaData.isSetBloom_filter_offset() && metaData.isSetBloom_filter_length()) {
                    bloomFilterBytes += metaData.getBloom_filter_length();
                    metaData.unsetBloom_filter_length();
                }
            }
        }
        assertThat(bloomFilterBytes).isGreaterThan(0);

        DynamicSliceOutput rewritten = new DynamicSliceOutput(originalFile.length());
        rewritten.writeBytes(originalFile.slice(0, footerStart));
        int newFooterStart = rewritten.size();
        Util.writeFileMetaData(fileMetaData, rewritten);
        int newFooterLength = rewritten.size() - newFooterStart;
        rewritten.writeInt(newFooterLength);
        rewritten.writeBytes(originalFile.slice(originalFile.length() - 4, 4));
        Slice rewrittenFile = rewritten.slice();

        ParquetReaderOptions options = ParquetReaderOptions.builder()
                .withBloomFilter(false)
                .build();
        // When estimatedFileSize is short by the Bloom filter's length, metadataIndex equals the end of page indexes
        // while readTail returns the real tail shifted by bloomFilterBytes. Without a length, we must fall back to planRead.
        long shortEstimatedSize = rewrittenFile.length() - bloomFilterBytes;
        TrackingParquetDataSource dataSource = new TrackingParquetDataSource(rewrittenFile, shortEstimatedSize, options);

        ParquetMetadata metadata = MetadataReader.readFooter(dataSource, options, Optional.empty(), Optional.empty());
        assertThat(metadata.getPrefetchedPageIndexes()).isEmpty();

        List<Long> values = readFilteredValues(dataSource, metadata, options, 1_000L);
        assertThat(values).containsExactly(1_000L);
        // Falls back to planRead for page indexes + data page read
        assertThat(dataSource.getRangeReads()).hasSize(2);
    }

    private static Slice writeParquetJavaFileWithBloomFilters(java.nio.file.Path filePath)
            throws IOException
    {
        // Write with parquet-java, which places Bloom filters after page indexes (before the footer)
        MessageType schema = MessageTypeParser.parseMessageType(
                """
                message test {
                    required int64 key;
                    required int64 data;
                }
                """);
        try (ParquetWriter<Group> writer = ExampleParquetWriter.builder(new Path(filePath.toUri()))
                .withType(schema)
                .withWriteMode(OVERWRITE)
                .withPageSize(1024)
                .withDictionaryEncoding(false)
                .withBloomFilterEnabled("key", true)
                .withBloomFilterNDV("key", 1_000)
                .build()) {
            SimpleGroupFactory factory = new SimpleGroupFactory(schema);
            for (long i = 0; i < 2_000; i++) {
                writer.write(factory.newGroup().append("key", i).append("data", i));
            }
        }
        return Slices.wrappedBuffer(Files.readAllBytes(filePath));
    }

    private static long earliestPageIndexOffset(ParquetMetadata metadata)
            throws IOException
    {
        return metadata.getBlocks().stream()
                .flatMap(block -> block.columns().stream())
                .flatMapToLong(column -> LongStream.of(
                        column.getColumnIndexReference().getOffset(),
                        column.getOffsetIndexReference().getOffset()))
                .min()
                .orElseThrow();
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
        Field keyField = constructField(dataSource.getId(), BIGINT, columnIO.getChild("key")).orElseThrow();
        Field dataField = constructField(dataSource.getId(), BIGINT, columnIO.getChild("data")).orElseThrow();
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
                metadata.getDecryptionContext(),
                OptionalLong.empty())) {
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
