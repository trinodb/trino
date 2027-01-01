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
import com.google.common.collect.ImmutableSet;
import com.google.common.collect.Multimap;
import io.airlift.slice.Slice;
import io.airlift.units.DataSize;
import io.trino.memory.context.AggregatedMemoryContext;
import io.trino.parquet.DiskRange;
import io.trino.parquet.ParquetDataSource;
import io.trino.parquet.ParquetDataSource.RangeMergeOptions;
import io.trino.parquet.ParquetReaderOptions;
import io.trino.parquet.PrefetchedSlice;
import io.trino.parquet.crypto.ColumnDecryptionContext;
import io.trino.parquet.crypto.FileDecryptionContext;
import io.trino.parquet.crypto.ModuleType;
import io.trino.parquet.metadata.BlockMetadata;
import io.trino.parquet.metadata.ColumnChunkMetadata;
import io.trino.parquet.metadata.IndexReference;
import jakarta.annotation.Nullable;
import org.apache.parquet.format.BlockCipher.Decryptor;
import org.apache.parquet.format.Util;
import org.apache.parquet.hadoop.metadata.ColumnPath;
import org.apache.parquet.internal.column.columnindex.ColumnIndex;
import org.apache.parquet.internal.column.columnindex.OffsetIndex;
import org.apache.parquet.internal.filter2.columnindex.ColumnIndexStore;

import java.io.IOException;
import java.io.InputStream;
import java.io.UncheckedIOException;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;

import static io.airlift.units.DataSize.Unit.KILOBYTE;
import static io.airlift.units.DataSize.Unit.MEGABYTE;
import static io.trino.parquet.AbstractParquetDataSource.mergeDiskRanges;
import static io.trino.parquet.ParquetMetadataConverter.fromParquetColumnIndex;
import static io.trino.parquet.ParquetMetadataConverter.fromParquetOffsetIndex;
import static io.trino.parquet.ParquetMetadataConverter.isMinMaxStatsSupported;
import static io.trino.parquet.crypto.AesCipherUtils.createModuleAAD;
import static java.util.Objects.requireNonNull;

/**
 * Internal implementation of {@link ColumnIndexStore}.
 * Similar to org.apache.parquet.hadoop.ColumnIndexStoreImpl which is not accessible
 */
public final class TrinoColumnIndexStore
        implements ColumnIndexStore
{
    // Limit merge distance to 1 MiB even when the reader allows more. Include offset indexes
    // only if the merged reads grow by at most one small gap without adding any requests.
    private static final RangeMergeOptions PAGE_INDEX_MERGE_OPTIONS = new RangeMergeOptions(DataSize.of(1, MEGABYTE), DataSize.of(64, KILOBYTE));

    private final Map<ColumnPath, ColumnIndex> columnIndexes = new HashMap<>();
    private final Map<ColumnPath, OffsetIndex> offsetIndexes = new HashMap<>();
    @Nullable
    private OffsetIndexLoader offsetIndexLoader;
    private boolean missingOffsetIndex;

    private TrinoColumnIndexStore() {}

    /**
     * For readers that only need offset indexes. The reader may still append large chunks to the
     * block until the first offset index is requested.
     */
    public static ColumnIndexStore forOffsetIndexes(ParquetDataSource dataSource, BlockMetadata block, Set<ColumnPath> columnsRead, AggregatedMemoryContext memoryContext)
    {
        TrinoColumnIndexStore store = new TrinoColumnIndexStore();
        store.offsetIndexLoader = new OffsetIndexLoader(() -> {
            IndexReads reads = new IndexReads();
            store.addMissingOffsets(block, columnsRead, Optional.empty(), reads);
            reads.read(dataSource, Optional.empty(), memoryContext);
        });
        return store;
    }

    @Override
    public ColumnIndex getColumnIndex(ColumnPath column)
    {
        // Page filtering must be disabled for the whole row group if even one projected
        // column has an empty offset index. It cannot be mapped to the selected rows.
        if (missingOffsetIndex) {
            return null;
        }
        return columnIndexes.get(column);
    }

    /**
     * The first lookup after pruning loads the remaining offset indexes of all surviving groups.
     */
    @Override
    public OffsetIndex getOffsetIndex(ColumnPath column)
    {
        if (offsetIndexLoader != null) {
            offsetIndexLoader.load();
        }
        return offsetIndexes.get(column);
    }

    public static boolean canUseColumnIndexes(BlockMetadata block, Set<ColumnPath> columnsRead, Set<ColumnPath> columnsFiltered)
    {
        if (columnsFiltered.isEmpty()) {
            return false;
        }
        boolean hasColumnIndex = false;
        Set<ColumnPath> seenPaths = new HashSet<>();
        for (ColumnChunkMetadata column : block.columns()) {
            // Same column name may occur more than once when the file is written by case-sensitive tools
            if (!seenPaths.add(column.getPath())) {
                continue;
            }
            if (columnsRead.contains(column.getPath()) && column.getOffsetIndexReference() == null) {
                // Pruning requires an offset index for every projected column.
                return false;
            }
            if (columnsFiltered.contains(column.getPath()) && column.getColumnIndexReference() != null && isMinMaxStatsSupported(column.getPrimitiveType())) {
                hasColumnIndex = true;
            }
        }
        return hasColumnIndex;
    }

    /**
     * Loads column indexes for multiple row groups with at most one call to {@link ParquetDataSource#planRead}.
     * Indexes wholly inside the prefetched footer tail require no additional reads.
     */
    // TODO Replace the parallel request and result lists with a per-file loader keyed by row group.
    public static List<TrinoColumnIndexStore> loadBatchColumnIndexes(
            ParquetDataSource dataSource,
            List<ColumnIndexRequest> requests,
            Set<ColumnPath> columnsRead,
            ParquetReaderOptions options,
            Optional<FileDecryptionContext> decryptionContext,
            Optional<PrefetchedSlice> prefetchedPageIndexes,
            AggregatedMemoryContext memoryContext)
    {
        ImmutableList.Builder<TrinoColumnIndexStore> stores = ImmutableList.builderWithExpectedSize(requests.size());
        IndexReads columnIndexReads = new IndexReads();
        IndexReads offsetIndexReads = new IndexReads();
        for (ColumnIndexRequest request : requests) {
            TrinoColumnIndexStore store = new TrinoColumnIndexStore();
            stores.add(store);
            Set<ColumnPath> seenPaths = new HashSet<>();
            for (ColumnChunkMetadata column : request.block().columns()) {
                ColumnPath path = column.getPath();
                if (!seenPaths.add(path)) {
                    continue;
                }
                IndexReference columnIndex = column.getColumnIndexReference();
                if (columnIndex != null && request.columnsFiltered().contains(path) && isMinMaxStatsSupported(column.getPrimitiveType())) {
                    columnIndexReads.add(store, column, ModuleType.ColumnIndex, columnIndex, prefetchedPageIndexes);
                }
                if (columnsRead.contains(path) && column.getOffsetIndexReference() != null) {
                    offsetIndexReads.add(store, column, ModuleType.OffsetIndex, column.getOffsetIndexReference(), prefetchedPageIndexes);
                }
            }
        }

        columnIndexReads.includeOffsetsIfCheap(offsetIndexReads, options);
        columnIndexReads.read(dataSource, decryptionContext, memoryContext);
        return stores.build();
    }

    /**
     * Older writers may omit the dictionary page offset or point the first data page at
     * the dictionary. Load the offsets of the first data pages once to size those dictionaries.
     */
    public static void loadOffsetIndexes(
            ParquetDataSource dataSource,
            Multimap<TrinoColumnIndexStore, ColumnChunkMetadata> columns,
            Optional<FileDecryptionContext> decryptionContext,
            Optional<PrefetchedSlice> prefetchedPageIndexes,
            AggregatedMemoryContext memoryContext)
    {
        IndexReads reads = new IndexReads();
        for (var entry : columns.entries()) {
            ColumnChunkMetadata column = entry.getValue();
            reads.add(entry.getKey(), column, ModuleType.OffsetIndex, column.getOffsetIndexReference(), prefetchedPageIndexes);
        }
        reads.read(dataSource, decryptionContext, memoryContext);
    }

    /**
     * Share a single deferred read across the surviving groups. An index that lies entirely
     * in the footer tail retains the whole tail buffer until the deferred read completes.
     */
    public static void deferOffsetIndexes(
            ParquetDataSource dataSource,
            Map<TrinoColumnIndexStore, BlockMetadata> survivingBlocks,
            Set<ColumnPath> columnsRead,
            Optional<FileDecryptionContext> decryptionContext,
            Optional<PrefetchedSlice> prefetchedPageIndexes,
            AggregatedMemoryContext memoryContext)
    {
        IndexReads reads = new IndexReads();
        for (var entry : survivingBlocks.entrySet()) {
            entry.getKey().addMissingOffsets(entry.getValue(), columnsRead, prefetchedPageIndexes, reads);
        }
        if (!reads.isEmpty()) {
            OffsetIndexLoader loader = new OffsetIndexLoader(() -> reads.read(dataSource, decryptionContext, memoryContext));
            for (TrinoColumnIndexStore store : survivingBlocks.keySet()) {
                store.offsetIndexLoader = loader;
            }
        }
    }

    private void addMissingOffsets(BlockMetadata block, Set<ColumnPath> columnsRead, Optional<PrefetchedSlice> prefetchedPageIndexes, IndexReads reads)
    {
        Set<ColumnPath> seenPaths = new HashSet<>();
        for (ColumnChunkMetadata column : block.columns()) {
            ColumnPath path = column.getPath();
            if (seenPaths.add(path) && columnsRead.contains(path) && !offsetIndexes.containsKey(path) && column.getOffsetIndexReference() != null) {
                reads.add(this, column, ModuleType.OffsetIndex, column.getOffsetIndexReference(), prefetchedPageIndexes);
            }
        }
    }

    private static final class IndexReads
    {
        private final List<PlannedIndex> planned = new ArrayList<>();
        private final List<PrefetchedIndex> prefetched = new ArrayList<>();

        public boolean isEmpty()
        {
            return planned.isEmpty() && prefetched.isEmpty();
        }

        public void includeOffsetsIfCheap(IndexReads offsets, ParquetReaderOptions options)
        {
            if (shouldPiggybackOffsetIndexes(planned, offsets.planned, options.getMaxMergeDistance(), options.getMaxBufferSize())) {
                planned.addAll(offsets.planned);
                prefetched.addAll(offsets.prefetched);
            }
        }

        public void add(TrinoColumnIndexStore store, ColumnChunkMetadata column, ModuleType type, IndexReference reference, Optional<PrefetchedSlice> tail)
        {
            Optional<Slice> slice = tail.flatMap(data -> data.slice(reference.getOffset(), reference.getLength()));
            if (slice.isPresent()) {
                prefetched.add(new PrefetchedIndex(store, column, type, slice.get()));
            }
            else {
                planned.add(new PlannedIndex(store, column, type, new DiskRange(reference.getOffset(), reference.getLength())));
            }
        }

        public void read(ParquetDataSource dataSource, Optional<FileDecryptionContext> decryptionContext, AggregatedMemoryContext memoryContext)
        {
            try {
                PruningPrefetcher.readInOrder(dataSource, planned, PlannedIndex::range, memoryContext, PAGE_INDEX_MERGE_OPTIONS, (entry, stream) ->
                        entry.store().readIndex(stream, entry.column(), entry.type(), decryptionContext));
                for (PrefetchedIndex entry : prefetched) {
                    entry.store().readIndex(entry.slice().getInput(), entry.column(), entry.type(), decryptionContext);
                }
            }
            catch (IOException e) {
                throw new UncheckedIOException(e);
            }
        }
    }

    private void readIndex(InputStream input, ColumnChunkMetadata column, ModuleType type, Optional<FileDecryptionContext> decryptionContext)
            throws IOException
    {
        ColumnPath path = column.getPath();
        Optional<ColumnDecryptionContext> context = decryptionContext.flatMap(file -> file.getColumnDecryptionContext(path));
        byte[] aad = context.map(columnContext -> createModuleAAD(columnContext.fileAad(), type, column.getRowGroupOrdinal(), column.getColumnOrdinal(), -1)).orElse(null);
        Decryptor decryptor = context.map(ColumnDecryptionContext::metadataDecryptor).orElse(null);
        try {
            if (type == ModuleType.ColumnIndex) {
                ColumnIndex index = fromParquetColumnIndex(column.getPrimitiveType(), Util.readColumnIndex(input, decryptor, aad));
                if (index != null) {
                    columnIndexes.put(path, index);
                }
            }
            else {
                OffsetIndex index = fromParquetOffsetIndex(Util.readOffsetIndex(input, decryptor, aad));
                if (index == null) {
                    missingOffsetIndex = true;
                }
                else {
                    offsetIndexes.put(path, index);
                }
            }
        }
        catch (IOException | UncheckedIOException e) {
            long offset = type == ModuleType.ColumnIndex ? column.getColumnIndexReference().getOffset() : column.getOffsetIndexReference().getOffset();
            throw new UncheckedIOException("Failed to read %s for column %s at offset %s".formatted(type, path, offset), e instanceof UncheckedIOException failure ? failure.getCause() : (IOException) e);
        }
    }

    // TODO Ask the data source how it would split and merge ranges instead of predicting the read plan here.
    private static boolean shouldPiggybackOffsetIndexes(
            List<PlannedIndex> columnIndexReads,
            List<PlannedIndex> offsetIndexReads,
            DataSize maxMergeDistance,
            DataSize maxBufferSize)
    {
        if (columnIndexReads.isEmpty() || offsetIndexReads.isEmpty()) {
            return false;
        }
        long maxBufferSizeBytes = maxBufferSize.toBytes();
        List<DiskRange> columnRanges = new ArrayList<>(columnIndexReads.size());
        for (PlannedIndex entry : columnIndexReads) {
            if (entry.range().length() > maxBufferSizeBytes) {
                return false;
            }
            columnRanges.add(entry.range());
        }
        List<DiskRange> combined = new ArrayList<>(columnIndexReads.size() + offsetIndexReads.size());
        combined.addAll(columnRanges);
        for (PlannedIndex entry : offsetIndexReads) {
            if (entry.range().length() > maxBufferSizeBytes) {
                return false;
            }
            combined.add(entry.range());
        }
        List<DiskRange> columnMerged = mergeDiskRanges(columnRanges, maxMergeDistance, maxBufferSize, PAGE_INDEX_MERGE_OPTIONS);
        List<DiskRange> combinedMerged = mergeDiskRanges(combined, maxMergeDistance, maxBufferSize, PAGE_INDEX_MERGE_OPTIONS);
        if (combinedMerged.size() > columnMerged.size()) {
            return false;
        }
        long columnBytes = columnMerged.stream().mapToLong(DiskRange::length).sum();
        long combinedBytes = combinedMerged.stream().mapToLong(DiskRange::length).sum();
        return combinedBytes - columnBytes <= PAGE_INDEX_MERGE_OPTIONS.smallGap().toBytes();
    }

    public record ColumnIndexRequest(BlockMetadata block, Set<ColumnPath> columnsFiltered)
    {
        public ColumnIndexRequest
        {
            requireNonNull(block, "block is null");
            columnsFiltered = ImmutableSet.copyOf(requireNonNull(columnsFiltered, "columnsFiltered is null"));
        }
    }

    private record PlannedIndex(TrinoColumnIndexStore store, ColumnChunkMetadata column, ModuleType type, DiskRange range) {}

    private record PrefetchedIndex(TrinoColumnIndexStore store, ColumnChunkMetadata column, ModuleType type, Slice slice) {}

    // A single driver uses all stores. Memoizing the load with Suppliers.memoize would hold
    // its monitor across waitForMemory(). Clear the plan and its footer slices after success.
    private static final class OffsetIndexLoader
    {
        private Runnable load;

        public OffsetIndexLoader(Runnable load)
        {
            this.load = requireNonNull(load, "load is null");
        }

        public void load()
        {
            if (load != null) {
                load.run();
                load = null;
            }
        }
    }
}
