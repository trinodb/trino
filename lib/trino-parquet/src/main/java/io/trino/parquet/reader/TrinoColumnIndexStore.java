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

import com.google.common.collect.ImmutableListMultimap;
import com.google.common.collect.ImmutableMap;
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
import org.apache.parquet.format.BlockCipher;
import org.apache.parquet.format.Util;
import org.apache.parquet.hadoop.metadata.ColumnPath;
import org.apache.parquet.internal.column.columnindex.ColumnIndex;
import org.apache.parquet.internal.column.columnindex.OffsetIndex;
import org.apache.parquet.internal.filter2.columnindex.ColumnIndexStore;

import java.io.IOException;
import java.io.InputStream;
import java.io.UncheckedIOException;
import java.util.HashMap;
import java.util.HashSet;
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
    private final Supplier<Indexes> indexes;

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
            Optional<FileDecryptionContext> decryptionContext,
            Optional<PrefetchedSlice> prefetchedPageIndexes)
    {
        requireNonNull(prefetchedPageIndexes, "prefetchedPageIndexes is null");
        indexes = memoize(() -> loadIndexes(dataSource, block, columnsRead, columnsFiltered, decryptionContext, prefetchedPageIndexes));
    }

    @Override
    public ColumnIndex getColumnIndex(ColumnPath column)
    {
        return indexes.get().columnIndexes().get(column);
    }

    @Override
    public OffsetIndex getOffsetIndex(ColumnPath column)
    {
        return indexes.get().offsetIndexes().get(column);
    }

    public static Optional<ColumnIndexStore> getColumnIndexStore(
            ParquetDataSource dataSource,
            BlockMetadata block,
            Set<ColumnPath> columnsRead,
            Set<ColumnPath> columnsFiltered,
            Optional<FileDecryptionContext> decryptionContext,
            Optional<PrefetchedSlice> prefetchedPageIndexes)
    {
        if (columnsFiltered.isEmpty()) {
            return Optional.empty();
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
                return Optional.empty();
            }
            if (columnsFiltered.contains(column.getPath()) && column.getColumnIndexReference() != null && isMinMaxStatsSupported(column.getPrimitiveType())) {
                hasColumnIndex = true;
            }
        }
        return hasColumnIndex
                ? Optional.of(new TrinoColumnIndexStore(dataSource, block, columnsRead, columnsFiltered, decryptionContext, prefetchedPageIndexes))
                : Optional.empty();
    }

    private static Indexes loadIndexes(
            ParquetDataSource dataSource,
            BlockMetadata block,
            Set<ColumnPath> columnsRead,
            Set<ColumnPath> columnsFiltered,
            Optional<FileDecryptionContext> decryptionContext,
            Optional<PrefetchedSlice> prefetchedPageIndexes)
    {
        Map<IndexKey, InputStream> inputs = new HashMap<>();
        // Plan any column and offset indexes not covered by the prefetched tail together so adjacent byte ranges share a read.
        ImmutableListMultimap.Builder<IndexKey, DiskRange> ranges = ImmutableListMultimap.builder();
        Set<ColumnPath> seenPaths = new HashSet<>();
        for (ColumnChunkMetadata column : block.columns()) {
            ColumnPath path = column.getPath();
            // Same column name may occur more than once when the file is written by case-sensitive tools
            if (!seenPaths.add(path)) {
                continue;
            }
            IndexReference columnIndex = column.getColumnIndexReference();
            if (columnIndex != null && columnsFiltered.contains(path) && isMinMaxStatsSupported(column.getPrimitiveType())) {
                IndexKey key = new IndexKey(column, ModuleType.ColumnIndex);
                Optional<Slice> prefetched = prefetchedPageIndexes.flatMap(slice -> slice.slice(columnIndex.getOffset(), columnIndex.getLength()));
                if (prefetched.isPresent()) {
                    inputs.put(key, prefetched.get().getInput());
                }
                else {
                    ranges.put(key, new DiskRange(columnIndex.getOffset(), columnIndex.getLength()));
                }
            }
            IndexReference offsetIndex = column.getOffsetIndexReference();
            if (offsetIndex != null && columnsRead.contains(path)) {
                IndexKey key = new IndexKey(column, ModuleType.OffsetIndex);
                Optional<Slice> prefetched = prefetchedPageIndexes.flatMap(slice -> slice.slice(offsetIndex.getOffset(), offsetIndex.getLength()));
                if (prefetched.isPresent()) {
                    inputs.put(key, prefetched.get().getInput());
                }
                else {
                    ranges.put(key, new DiskRange(offsetIndex.getOffset(), offsetIndex.getLength()));
                }
            }
        }

        Map<IndexKey, ChunkedInputStream> streams = dataSource.planRead(ranges.build(), newSimpleAggregatedMemoryContext());
        inputs.putAll(streams);
        try {
            ImmutableMap.Builder<ColumnPath, ColumnIndex> columnIndexes = ImmutableMap.builder();
            ImmutableMap.Builder<ColumnPath, OffsetIndex> offsetIndexes = ImmutableMap.builder();
            for (var entry : inputs.entrySet()) {
                IndexKey key = entry.getKey();
                ColumnChunkMetadata column = key.column();
                ColumnPath path = column.getPath();
                Optional<ColumnDecryptionContext> context = decryptionContext.flatMap(file -> file.getColumnDecryptionContext(path));
                byte[] aad = context.map(ctx -> createModuleAAD(ctx.fileAad(), key.type(), column.getRowGroupOrdinal(), column.getColumnOrdinal(), -1)).orElse(null);
                BlockCipher.Decryptor decryptor = context.map(ColumnDecryptionContext::metadataDecryptor).orElse(null);
                if (key.type() == ModuleType.ColumnIndex) {
                    ColumnIndex columnIndex = fromParquetColumnIndex(column.getPrimitiveType(), Util.readColumnIndex(entry.getValue(), decryptor, aad));
                    if (columnIndex != null) {
                        columnIndexes.put(path, columnIndex);
                    }
                }
                else {
                    OffsetIndex offsetIndex = fromParquetOffsetIndex(Util.readOffsetIndex(entry.getValue(), decryptor, aad));
                    if (offsetIndex != null) {
                        offsetIndexes.put(path, offsetIndex);
                    }
                }
            }
            return new Indexes(columnIndexes.buildOrThrow(), offsetIndexes.buildOrThrow());
        }
        catch (IOException e) {
            throw new UncheckedIOException(e);
        }
        finally {
            streams.values().forEach(ChunkedInputStream::close);
        }
    }

    private record IndexKey(ColumnChunkMetadata column, ModuleType type) {}

    private record Indexes(Map<ColumnPath, ColumnIndex> columnIndexes, Map<ColumnPath, OffsetIndex> offsetIndexes) {}
}
