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
import com.google.common.collect.ImmutableListMultimap;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ListMultimap;
import io.airlift.slice.Slice;
import io.trino.parquet.DiskRange;
import io.trino.parquet.ParquetDataSource;
import io.trino.parquet.PrefetchedSlice;
import io.trino.parquet.crypto.ColumnDecryptionContext;
import io.trino.parquet.crypto.FileDecryptionContext;
import io.trino.parquet.crypto.ModuleType;
import io.trino.parquet.metadata.BlockMetadata;
import io.trino.parquet.metadata.ColumnChunkMetadata;
import io.trino.parquet.metadata.IndexReference;
import jakarta.annotation.Nullable;
import org.apache.parquet.format.BlockCipher;
import org.apache.parquet.format.Util;
import org.apache.parquet.hadoop.metadata.ColumnPath;
import org.apache.parquet.internal.column.columnindex.ColumnIndex;
import org.apache.parquet.internal.column.columnindex.OffsetIndex;
import org.apache.parquet.internal.filter2.columnindex.ColumnIndexStore;

import java.io.IOException;
import java.io.InputStream;
import java.io.UncheckedIOException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.function.Supplier;

import static com.google.common.base.Suppliers.memoize;
import static io.trino.memory.context.AggregatedMemoryContext.newSimpleAggregatedMemoryContext;
import static io.trino.parquet.ParquetMetadataConverter.fromParquetColumnIndex;
import static io.trino.parquet.ParquetMetadataConverter.fromParquetOffsetIndex;
import static io.trino.parquet.ParquetMetadataConverter.isMinMaxStatsSupported;
import static io.trino.parquet.crypto.AesCipherUtils.createModuleAAD;
import static java.util.Objects.requireNonNull;

/**
 * Internal implementation of {@link ColumnIndexStore}.
 * Similar to org.apache.parquet.hadoop.ColumnIndexStoreImpl which is not accessible
 */
public class TrinoColumnIndexStore
        implements ColumnIndexStore
{
    private final Supplier<RawIndexes> rawIndexes;
    private final Optional<FileDecryptionContext> decryptionContext;

    /**
     * Creates a column index store which lazily reads column/offset indexes for the columns in paths.
     *
     * @param columnsRead is the set of columns used for projection
     * @param columnsFiltered is the set of columns used for filtering
     */
    public TrinoColumnIndexStore(
            ParquetDataSource dataSource,
            BlockMetadata block,
            Set<ColumnPath> columnsRead,
            Set<ColumnPath> columnsFiltered,
            Optional<FileDecryptionContext> decryptionContext)
    {
        this(dataSource, block, columnsRead, columnsFiltered, decryptionContext, Optional.empty());
    }

    public TrinoColumnIndexStore(
            ParquetDataSource dataSource,
            BlockMetadata block,
            Set<ColumnPath> columnsRead,
            Set<ColumnPath> columnsFiltered,
            Optional<FileDecryptionContext> decryptionContext,
            Optional<PrefetchedSlice> prefetchedPageIndexes)
    {
        requireNonNull(decryptionContext, "decryptionContext is null");
        requireNonNull(prefetchedPageIndexes, "prefetchedPageIndexes is null");
        this.decryptionContext = decryptionContext;
        this.rawIndexes = memoize(() -> loadRawIndexes(dataSource, block, columnsRead, columnsFiltered, prefetchedPageIndexes));
    }

    private TrinoColumnIndexStore(RawIndexes rawIndexes, Optional<FileDecryptionContext> decryptionContext)
    {
        requireNonNull(rawIndexes, "rawIndexes is null");
        this.decryptionContext = requireNonNull(decryptionContext, "decryptionContext is null");
        this.rawIndexes = () -> rawIndexes;
    }

    @Override
    public ColumnIndex getColumnIndex(ColumnPath column)
    {
        LazyColumnIndex entry = rawIndexes.get().columnIndexes().get(column);
        return entry == null ? null : entry.get(decryptionContext);
    }

    @Override
    public OffsetIndex getOffsetIndex(ColumnPath column)
    {
        LazyOffsetIndex entry = rawIndexes.get().offsetIndexes().get(column);
        return entry == null ? null : entry.get(decryptionContext);
    }

    public static Optional<ColumnIndexStore> getColumnIndexStore(
            ParquetDataSource dataSource,
            BlockMetadata block,
            Set<ColumnPath> columnsRead,
            Set<ColumnPath> columnsFiltered,
            Optional<FileDecryptionContext> decryptionContext,
            Optional<PrefetchedSlice> prefetchedPageIndexes)
    {
        if (columnsFiltered.isEmpty() || !isEligibleForColumnIndex(block, columnsRead, columnsFiltered)) {
            return Optional.empty();
        }
        return Optional.of(new TrinoColumnIndexStore(dataSource, block, columnsRead, columnsFiltered, decryptionContext, prefetchedPageIndexes));
    }

    public static List<Optional<ColumnIndexStore>> getColumnIndexStores(
            ParquetDataSource dataSource,
            List<BlockMetadata> blocks,
            Set<ColumnPath> columnsRead,
            Set<ColumnPath> columnsFiltered,
            Optional<FileDecryptionContext> decryptionContext,
            Optional<PrefetchedSlice> prefetchedPageIndexes)
    {
        if (columnsFiltered.isEmpty() || blocks.isEmpty()) {
            return Collections.nCopies(blocks.size(), Optional.empty());
        }

        List<ImmutableMap.Builder<ColumnPath, LazyColumnIndex>> columnIndexBuilders = new ArrayList<>(blocks.size());
        List<ImmutableMap.Builder<ColumnPath, LazyOffsetIndex>> offsetIndexBuilders = new ArrayList<>(blocks.size());
        boolean[] eligible = new boolean[blocks.size()];
        // Plan any uncached column and offset indexes across all candidate row groups together so adjacent byte ranges share a read.
        ImmutableListMultimap.Builder<BatchIndexKey, DiskRange> ranges = ImmutableListMultimap.builder();

        for (int blockIndex = 0; blockIndex < blocks.size(); blockIndex++) {
            BlockMetadata block = blocks.get(blockIndex);
            if (!isEligibleForColumnIndex(block, columnsRead, columnsFiltered)) {
                columnIndexBuilders.add(null);
                offsetIndexBuilders.add(null);
                continue;
            }
            eligible[blockIndex] = true;
            ImmutableMap.Builder<ColumnPath, LazyColumnIndex> columnIndexes = ImmutableMap.builder();
            ImmutableMap.Builder<ColumnPath, LazyOffsetIndex> offsetIndexes = ImmutableMap.builder();
            columnIndexBuilders.add(columnIndexes);
            offsetIndexBuilders.add(offsetIndexes);

            collectBlockIndexes(blockIndex, block, columnsRead, columnsFiltered, prefetchedPageIndexes, columnIndexes, offsetIndexes, ranges);
        }

        fetchMissingIndexes(dataSource, ranges.build(), columnIndexBuilders, offsetIndexBuilders);

        ImmutableList.Builder<Optional<ColumnIndexStore>> result = ImmutableList.builderWithExpectedSize(blocks.size());
        for (int blockIndex = 0; blockIndex < blocks.size(); blockIndex++) {
            if (!eligible[blockIndex]) {
                result.add(Optional.empty());
            }
            else {
                RawIndexes raw = new RawIndexes(
                        columnIndexBuilders.get(blockIndex).buildOrThrow(),
                        offsetIndexBuilders.get(blockIndex).buildOrThrow());
                result.add(Optional.of(new TrinoColumnIndexStore(raw, decryptionContext)));
            }
        }
        return result.build();
    }

    private static boolean isEligibleForColumnIndex(BlockMetadata block, Set<ColumnPath> columnsRead, Set<ColumnPath> columnsFiltered)
    {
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

    private static RawIndexes loadRawIndexes(
            ParquetDataSource dataSource,
            BlockMetadata block,
            Set<ColumnPath> columnsRead,
            Set<ColumnPath> columnsFiltered,
            Optional<PrefetchedSlice> prefetchedPageIndexes)
    {
        ImmutableMap.Builder<ColumnPath, LazyColumnIndex> columnIndexes = ImmutableMap.builder();
        ImmutableMap.Builder<ColumnPath, LazyOffsetIndex> offsetIndexes = ImmutableMap.builder();
        ImmutableListMultimap.Builder<BatchIndexKey, DiskRange> ranges = ImmutableListMultimap.builder();

        collectBlockIndexes(0, block, columnsRead, columnsFiltered, prefetchedPageIndexes, columnIndexes, offsetIndexes, ranges);
        fetchMissingIndexes(dataSource, ranges.build(), ImmutableList.of(columnIndexes), ImmutableList.of(offsetIndexes));
        return new RawIndexes(columnIndexes.buildOrThrow(), offsetIndexes.buildOrThrow());
    }

    private static void collectBlockIndexes(
            int blockIndex,
            BlockMetadata block,
            Set<ColumnPath> columnsRead,
            Set<ColumnPath> columnsFiltered,
            Optional<PrefetchedSlice> prefetchedPageIndexes,
            ImmutableMap.Builder<ColumnPath, LazyColumnIndex> columnIndexes,
            ImmutableMap.Builder<ColumnPath, LazyOffsetIndex> offsetIndexes,
            ImmutableListMultimap.Builder<BatchIndexKey, DiskRange> ranges)
    {
        Set<ColumnPath> seenPaths = new HashSet<>();
        for (ColumnChunkMetadata column : block.columns()) {
            ColumnPath path = column.getPath();
            // Same column name may occur more than once when the file is written by case-sensitive tools
            if (!seenPaths.add(path)) {
                continue;
            }
            IndexReference columnIndex = column.getColumnIndexReference();
            if (columnIndex != null && columnsFiltered.contains(path) && isMinMaxStatsSupported(column.getPrimitiveType())) {
                Optional<Slice> prefetched = prefetchedPageIndexes.flatMap(slice -> slice.slice(columnIndex.getOffset(), columnIndex.getLength()));
                if (prefetched.isPresent()) {
                    columnIndexes.put(path, new LazyColumnIndex(column, prefetched.get().copy()));
                }
                else {
                    ranges.put(
                            new BatchIndexKey(blockIndex, column, ModuleType.ColumnIndex, columnIndex.getLength()),
                            new DiskRange(columnIndex.getOffset(), columnIndex.getLength()));
                }
            }
            IndexReference offsetIndex = column.getOffsetIndexReference();
            if (offsetIndex != null && columnsRead.contains(path)) {
                Optional<Slice> prefetched = prefetchedPageIndexes.flatMap(slice -> slice.slice(offsetIndex.getOffset(), offsetIndex.getLength()));
                if (prefetched.isPresent()) {
                    offsetIndexes.put(path, new LazyOffsetIndex(column, prefetched.get().copy()));
                }
                else {
                    ranges.put(
                            new BatchIndexKey(blockIndex, column, ModuleType.OffsetIndex, offsetIndex.getLength()),
                            new DiskRange(offsetIndex.getOffset(), offsetIndex.getLength()));
                }
            }
        }
    }

    private static void fetchMissingIndexes(
            ParquetDataSource dataSource,
            ListMultimap<BatchIndexKey, DiskRange> missingRanges,
            List<ImmutableMap.Builder<ColumnPath, LazyColumnIndex>> columnIndexBuilders,
            List<ImmutableMap.Builder<ColumnPath, LazyOffsetIndex>> offsetIndexBuilders)
    {
        if (missingRanges.isEmpty()) {
            return;
        }
        Map<BatchIndexKey, ChunkedInputStream> streams = dataSource.planRead(missingRanges, newSimpleAggregatedMemoryContext());
        try {
            for (var entry : streams.entrySet()) {
                BatchIndexKey key = entry.getKey();
                Slice bytes = entry.getValue().getSlice(key.length()).copy();
                ColumnChunkMetadata column = key.column();
                ColumnPath path = column.getPath();
                if (key.type() == ModuleType.ColumnIndex) {
                    columnIndexBuilders.get(key.blockIndex()).put(path, new LazyColumnIndex(column, bytes));
                }
                else {
                    offsetIndexBuilders.get(key.blockIndex()).put(path, new LazyOffsetIndex(column, bytes));
                }
            }
        }
        catch (IOException e) {
            throw new UncheckedIOException(e);
        }
        finally {
            streams.values().forEach(ChunkedInputStream::close);
        }
    }

    private static ColumnIndex readColumnIndex(ColumnChunkMetadata column, InputStream input, Optional<FileDecryptionContext> decryptionContext)
            throws IOException
    {
        ModuleDecryption decryption = moduleDecryption(column, ModuleType.ColumnIndex, decryptionContext);
        return fromParquetColumnIndex(column.getPrimitiveType(), Util.readColumnIndex(input, decryption.decryptor(), decryption.aad()));
    }

    private static OffsetIndex readOffsetIndex(ColumnChunkMetadata column, InputStream input, Optional<FileDecryptionContext> decryptionContext)
            throws IOException
    {
        ModuleDecryption decryption = moduleDecryption(column, ModuleType.OffsetIndex, decryptionContext);
        return fromParquetOffsetIndex(Util.readOffsetIndex(input, decryption.decryptor(), decryption.aad()));
    }

    private static ModuleDecryption moduleDecryption(ColumnChunkMetadata column, ModuleType type, Optional<FileDecryptionContext> decryptionContext)
    {
        Optional<ColumnDecryptionContext> context = decryptionContext.flatMap(file -> file.getColumnDecryptionContext(column.getPath()));
        byte[] aad = context.map(ctx -> createModuleAAD(ctx.fileAad(), type, column.getRowGroupOrdinal(), column.getColumnOrdinal(), -1)).orElse(null);
        BlockCipher.Decryptor decryptor = context.map(ColumnDecryptionContext::metadataDecryptor).orElse(null);
        return new ModuleDecryption(decryptor, aad);
    }

    private static final class LazyColumnIndex
    {
        private final ColumnChunkMetadata column;
        @Nullable
        private Slice data;
        @Nullable
        private ColumnIndex decoded;

        private LazyColumnIndex(ColumnChunkMetadata column, Slice data)
        {
            this.column = column;
            this.data = data;
        }

        private ColumnIndex get(Optional<FileDecryptionContext> decryptionContext)
        {
            if (decoded == null) {
                try {
                    decoded = readColumnIndex(column, requireNonNull(data, "data is null").getInput(), decryptionContext);
                    data = null;
                }
                catch (IOException e) {
                    throw new UncheckedIOException(e);
                }
            }
            return decoded;
        }
    }

    private static final class LazyOffsetIndex
    {
        private final ColumnChunkMetadata column;
        @Nullable
        private Slice data;
        @Nullable
        private OffsetIndex decoded;

        private LazyOffsetIndex(ColumnChunkMetadata column, Slice data)
        {
            this.column = column;
            this.data = data;
        }

        private OffsetIndex get(Optional<FileDecryptionContext> decryptionContext)
        {
            if (decoded == null) {
                try {
                    decoded = readOffsetIndex(column, requireNonNull(data, "data is null").getInput(), decryptionContext);
                    data = null;
                }
                catch (IOException e) {
                    throw new UncheckedIOException(e);
                }
            }
            return decoded;
        }
    }

    private static final class ModuleDecryption
    {
        @Nullable
        private final BlockCipher.Decryptor decryptor;
        @Nullable
        private final byte[] aad;

        private ModuleDecryption(@Nullable BlockCipher.Decryptor decryptor, @Nullable byte[] aad)
        {
            this.decryptor = decryptor;
            this.aad = aad;
        }

        @Nullable
        private BlockCipher.Decryptor decryptor()
        {
            return decryptor;
        }

        @Nullable
        private byte[] aad()
        {
            return aad;
        }
    }

    private record BatchIndexKey(int blockIndex, ColumnChunkMetadata column, ModuleType type, int length) {}

    private record RawIndexes(Map<ColumnPath, LazyColumnIndex> columnIndexes, Map<ColumnPath, LazyOffsetIndex> offsetIndexes) {}
}
