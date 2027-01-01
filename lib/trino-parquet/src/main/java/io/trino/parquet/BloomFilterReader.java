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
package io.trino.parquet;

import com.google.common.io.ByteStreams;
import com.google.common.io.CountingInputStream;
import io.airlift.slice.Slice;
import io.airlift.slice.Slices;
import io.airlift.slice.XxHash64;
import io.airlift.units.DataSize;
import io.trino.memory.context.AggregatedMemoryContext;
import io.trino.memory.context.LocalMemoryContext;
import io.trino.parquet.ParquetDataSource.RangeMergeOptions;
import io.trino.parquet.crypto.AesCipherUtils;
import io.trino.parquet.crypto.ColumnDecryptionContext;
import io.trino.parquet.crypto.FileDecryptionContext;
import io.trino.parquet.crypto.ModuleType;
import io.trino.parquet.metadata.ColumnChunkMetadata;
import io.trino.parquet.reader.PruningPrefetcher;
import org.apache.parquet.column.values.bloomfilter.BlockSplitBloomFilter;
import org.apache.parquet.column.values.bloomfilter.BloomFilter;
import org.apache.parquet.format.BloomFilterHeader;
import org.apache.parquet.format.Util;
import org.apache.parquet.hadoop.metadata.ColumnPath;
import org.apache.parquet.io.ParquetDecodingException;

import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.UncheckedIOException;
import java.util.ArrayList;
import java.util.IdentityHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.function.BiConsumer;
import java.util.function.Function;

import static com.google.common.base.Verify.verify;
import static io.airlift.units.DataSize.Unit.KILOBYTE;
import static io.trino.parquet.crypto.AesCipherUtils.GCM_TAG_LENGTH;
import static io.trino.parquet.crypto.AesCipherUtils.NONCE_LENGTH;
import static io.trino.parquet.crypto.AesCipherUtils.SIZE_LENGTH;
import static io.trino.parquet.crypto.AesCipherUtils.readCiphertextLength;
import static java.lang.Math.addExact;
import static java.lang.Math.max;
import static java.lang.Math.min;
import static java.lang.Math.toIntExact;
import static java.lang.String.format;
import static java.util.Comparator.comparingLong;
import static java.util.Objects.requireNonNull;
import static org.apache.parquet.column.values.bloomfilter.BlockSplitBloomFilter.UPPER_BOUND_BYTES;

public final class BloomFilterReader
{
    // When the file omits the filter length, read enough to parse the variable-length header.
    private static final int MAX_HEADER_LENGTH = BlockSplitBloomFilter.HEADER_SIZE * 4;
    private static final int ENCRYPTED_MODULE_OVERHEAD = SIZE_LENGTH + NONCE_LENGTH + GCM_TAG_LENGTH;
    // parquet-mr's Util.write encrypts a 100-byte TMemoryBuffer (including padding) for Thrift metadata
    private static final int PARQUET_MR_HEADER_BUFFER_SIZE = 100;
    private static final int MAX_ENCRYPTED_HEADER_LENGTH = PARQUET_MR_HEADER_BUFFER_SIZE + ENCRYPTED_MODULE_OVERHEAD;
    private static final int MAX_ENCRYPTED_BLOOM_FILTER_LENGTH = MAX_ENCRYPTED_HEADER_LENGTH + UPPER_BOUND_BYTES + ENCRYPTED_MODULE_OVERHEAD;
    // Bridge gaps up to 32 KiB. Larger gaps must fit both the new payload and the total useful bytes.
    private static final RangeMergeOptions BLOOM_FILTER_MERGE_OPTIONS = new RangeMergeOptions(DataSize.of(128, KILOBYTE), DataSize.of(32, KILOBYTE));

    private final ParquetDataSource dataSource;
    private final Optional<FileDecryptionContext> decryptionContext;
    private final Optional<PrefetchedSlice> prefetchedMetadata;
    private final AggregatedMemoryContext memoryContext;
    private final long maxProbeGap;
    private final long maxBufferSize;
    private final Map<ColumnChunkMetadata, InitialRead> plans = new IdentityHashMap<>();

    public BloomFilterReader(
            ParquetDataSource dataSource,
            Optional<FileDecryptionContext> decryptionContext,
            Optional<PrefetchedSlice> prefetchedMetadata,
            AggregatedMemoryContext memoryContext,
            ParquetReaderOptions options)
    {
        this.dataSource = requireNonNull(dataSource, "dataSource is null");
        this.decryptionContext = requireNonNull(decryptionContext, "decryptionContext is null");
        this.prefetchedMetadata = requireNonNull(prefetchedMetadata, "prefetchedMetadata is null");
        this.memoryContext = requireNonNull(memoryContext, "memoryContext is null");
        maxProbeGap = min(BLOOM_FILTER_MERGE_OPTIONS.smallGap().toBytes(), options.getMaxMergeDistance().toBytes());
        maxBufferSize = options.getMaxBufferSize().toBytes();
    }

    /**
     * Hashes binary values as defined by the Parquet format (XXH64 with seed zero),
     * which is the only hash a supported bloom filter can use. Hashing the slice
     * directly avoids copying it into a byte array.
     */
    public static long hash(Slice value, int offset, int length)
    {
        return XxHash64.hash(value, offset, length);
    }

    public static boolean hasBloomFilter(ColumnChunkMetadata chunk)
    {
        return chunk.getBloomFilterOffset() > 0;
    }

    public InitialRead plan(ColumnChunkMetadata chunk)
    {
        return plans.computeIfAbsent(chunk, column -> {
            Optional<ColumnDecryptionContext> context = decryptionContext.flatMap(file -> file.getColumnDecryptionContext(column.getPath()));
            int length = initialReadLength(column, dataSource.getEstimatedSize(), context);
            return new InitialRead(column, context, length, slicePrefetchedInitial(column, length, context, prefetchedMetadata));
        });
    }

    /**
     * Each column must have a Bloom filter according to {@link #hasBloomFilter}. The callback
     * receives an empty result for unsupported filters. Filters in the footer tail are visited
     * first, then planned reads in file order, then any outstanding bitsets in file order.
     * The bitset memory reservation ends when the callback returns.
     */
    public <K> void readBloomFilters(List<K> keys, Function<K, ColumnChunkMetadata> column, BiConsumer<K, Optional<BloomFilter>> consumer)
    {
        List<HeaderRead<K>> headers = new ArrayList<>();
        List<BitsetRead<K>> bitsets = new ArrayList<>();
        LocalMemoryContext memory = memoryContext.newLocalMemoryContext(BloomFilterReader.class.getSimpleName());
        try {
            boolean unknownLength = false;
            for (K key : keys) {
                InitialRead read = plan(column.apply(key));
                if (read.prefetched().isPresent()) {
                    Slice slice = read.prefetched().get();
                    readFilter(key, read, slice.getInput(), slice.length(), bitsets, memory, consumer);
                }
                else {
                    headers.add(new HeaderRead<>(key, read, new DiskRange(read.chunk().getBloomFilterOffset(), read.length())));
                    unknownLength |= read.chunk().getBloomFilterLength() <= 0;
                }
            }
            if (unknownLength) {
                extendHeaderReads(headers);
            }
            PruningPrefetcher.readInOrder(dataSource, headers, HeaderRead::range, memoryContext, BLOOM_FILTER_MERGE_OPTIONS, (entry, stream) ->
                    readFilter(entry.key(), entry.read(), stream, entry.range().length(), bitsets, memory, consumer));
            PruningPrefetcher.readInOrder(dataSource, bitsets, BitsetRead::range, memoryContext, BLOOM_FILTER_MERGE_OPTIONS, (entry, stream) -> {
                BloomFilter filter = readBitset(stream, entry.read(), entry.header(), toIntExact(entry.range().length()), memory);
                consumer.accept(entry.key(), Optional.of(filter));
                memory.setBytes(0);
            });
        }
        catch (IOException e) {
            throw new UncheckedIOException("Failed to read Bloom filters from " + dataSource.getId(), e);
        }
        finally {
            memory.close();
        }
    }

    // Older writers omit the length. Keep the bitset bytes between nearby header probes
    // instead of discarding them as a gap and requesting them again.
    private <K> void extendHeaderReads(List<HeaderRead<K>> headers)
    {
        headers.sort(comparingLong(entry -> entry.range().offset()));
        for (int i = 0; i + 1 < headers.size(); i++) {
            HeaderRead<K> entry = headers.get(i);
            if (entry.read().chunk().getBloomFilterLength() > 0) {
                continue;
            }
            DiskRange range = entry.range();
            DiskRange next = headers.get(i + 1).range();
            long gap = next.offset() - range.end();
            if (gap > 0 && gap <= maxProbeGap && next.end() - range.offset() <= maxBufferSize) {
                headers.set(i, new HeaderRead<>(entry.key(), entry.read(), new DiskRange(range.offset(), range.length() + gap)));
            }
        }
    }

    private static Optional<Slice> slicePrefetchedInitial(
            ColumnChunkMetadata chunk,
            int readLength,
            Optional<ColumnDecryptionContext> columnContext,
            Optional<PrefetchedSlice> prefetchedMetadata)
    {
        if (prefetchedMetadata.isEmpty()) {
            return Optional.empty();
        }
        long offset = chunk.getBloomFilterOffset();
        PrefetchedSlice prefetched = prefetchedMetadata.get();
        Optional<Slice> full = prefetched.slice(offset, readLength);
        if (full.isPresent()) {
            return full;
        }
        // A small (e.g. 32-byte) Bloom filter right before the footer may have fewer than MAX_HEADER_LENGTH bytes
        // remaining before the footer boundary; use the available tail bytes when they cover the full filter.
        long prefetchedEnd = prefetched.offset() + prefetched.data().length();
        if (offset >= prefetched.offset() && offset < prefetchedEnd) {
            int available = toIntExact(prefetchedEnd - offset);
            int recordedLength = chunk.getBloomFilterLength();
            int minHeaderLength = columnContext.isPresent() ? SIZE_LENGTH : BlockSplitBloomFilter.HEADER_SIZE;
            if (available >= minHeaderLength && (recordedLength <= 0 || available >= recordedLength)) {
                return prefetched.slice(offset, available);
            }
        }
        return Optional.empty();
    }

    private static int initialReadLength(ColumnChunkMetadata chunk, long estimatedSize, Optional<ColumnDecryptionContext> columnContext)
    {
        long offset = chunk.getBloomFilterOffset();
        int recordedLength = chunk.getBloomFilterLength();
        boolean encrypted = columnContext.isPresent();
        int defaultLength = encrypted ? MAX_ENCRYPTED_HEADER_LENGTH : MAX_HEADER_LENGTH;
        int maxLength = encrypted ? MAX_ENCRYPTED_BLOOM_FILTER_LENGTH : MAX_HEADER_LENGTH + UPPER_BOUND_BYTES;
        int readLength = defaultLength;
        if (recordedLength > defaultLength && recordedLength <= maxLength) {
            readLength = recordedLength;
        }
        if (estimatedSize > offset) {
            int minLength = encrypted ? SIZE_LENGTH : MAX_HEADER_LENGTH;
            readLength = toIntExact(min(readLength, max(minLength, estimatedSize - offset)));
        }
        return readLength;
    }

    private <K> void readFilter(
            K key,
            InitialRead read,
            InputStream input,
            long availableLength,
            List<BitsetRead<K>> bitsets,
            LocalMemoryContext bufferMemory,
            BiConsumer<K, Optional<BloomFilter>> consumer)
    {
        ColumnChunkMetadata chunk = read.chunk();
        Optional<ColumnDecryptionContext> columnContext = read.columnContext();
        BloomFilterHeader header;
        long headerLength;
        try {
            if (columnContext.isPresent()) {
                int encryptedHeaderSize = readCiphertextLength(input);
                headerLength = (long) SIZE_LENGTH + encryptedHeaderSize;
                byte[] encryptedHeader;
                if (headerLength <= availableLength) {
                    encryptedHeader = new byte[toIntExact(headerLength)];
                    Slices.wrappedBuffer(encryptedHeader).setInt(0, encryptedHeaderSize);
                    ByteStreams.readFully(input, encryptedHeader, SIZE_LENGTH, encryptedHeaderSize);
                }
                else {
                    encryptedHeader = dataSource.readFully(chunk.getBloomFilterOffset(), addExact(SIZE_LENGTH, encryptedHeaderSize)).getBytes();
                }
                byte[] aad = AesCipherUtils.createModuleAAD(columnContext.get().fileAad(), ModuleType.BloomFilterHeader, chunk.getRowGroupOrdinal(), chunk.getColumnOrdinal(), -1);
                byte[] plainHeader = columnContext.get().metadataDecryptor().decrypt(encryptedHeader, aad);
                header = Util.readBloomFilterHeader(new ByteArrayInputStream(plainHeader));
            }
            else {
                CountingInputStream counting = new CountingInputStream(input);
                header = Util.readBloomFilterHeader(counting);
                headerLength = counting.getCount();
            }
        }
        catch (UncheckedIOException exception) {
            throw new UncheckedIOException("Failed to read Bloom filter header for column %s at offset %s".formatted(chunk.getPath(), chunk.getBloomFilterOffset()), exception.getCause());
        }
        catch (IOException exception) {
            throw new UncheckedIOException("Failed to read Bloom filter header for column %s at offset %s".formatted(chunk.getPath(), chunk.getBloomFilterOffset()), exception);
        }

        if (!bloomFilterSupported(chunk.getPath(), header)) {
            consumer.accept(key, Optional.empty());
            return;
        }
        int bitsetLength = header.getNumBytes();
        if (columnContext.isPresent()) {
            bitsetLength += ENCRYPTED_MODULE_OVERHEAD;
        }
        if (bitsetLength > availableLength - headerLength) {
            long offset = chunk.getBloomFilterOffset() + headerLength;
            int length = bitsetLength;
            Optional<Slice> prefetched = prefetchedMetadata.flatMap(slice -> slice.slice(offset, length));
            if (prefetched.isEmpty()) {
                bitsets.add(new BitsetRead<>(key, read, new DiskRange(offset, length), header));
                return;
            }
            input = prefetched.get().getInput();
        }
        consumer.accept(key, Optional.of(readBitset(input, read, header, bitsetLength, bufferMemory)));
        bufferMemory.setBytes(0);
    }

    private BloomFilter readBitset(InputStream input, InitialRead read, BloomFilterHeader header, int bitsetLength, LocalMemoryContext bufferMemory)
    {
        ColumnChunkMetadata chunk = read.chunk();
        Optional<ColumnDecryptionContext> columnContext = read.columnContext();
        long bytes = bitsetLength;
        if (columnContext.isPresent()) {
            // The encrypted bitset and its plaintext are both live during decryption.
            bytes += header.getNumBytes();
        }
        dataSource.reserveReadMemory(memoryContext, bufferMemory, bytes);
        byte[] bitsetBytes = new byte[bitsetLength];
        try {
            ByteStreams.readFully(input, bitsetBytes, 0, bitsetLength);
            if (columnContext.isPresent()) {
                int expectedBitsetSize = bitsetLength - SIZE_LENGTH;
                int storedBitsetSize = Slices.wrappedBuffer(bitsetBytes).getInt(0);
                if (storedBitsetSize != expectedBitsetSize) {
                    throw new IOException("Wrong length of encrypted bloom filter bitset: expected %s, got %s".formatted(expectedBitsetSize, storedBitsetSize));
                }

                byte[] aad = AesCipherUtils.createModuleAAD(columnContext.get().fileAad(), ModuleType.BloomFilterBitset, chunk.getRowGroupOrdinal(), chunk.getColumnOrdinal(), -1);
                byte[] plain = columnContext.get().metadataDecryptor().decrypt(bitsetBytes, aad);
                verify(plain.length == header.getNumBytes(), "Decrypted bloom filter length mismatch: expected %s, got %s", header.getNumBytes(), plain.length);
                return new BlockSplitBloomFilter(plain);
            }
            return new BlockSplitBloomFilter(bitsetBytes);
        }
        catch (UncheckedIOException exception) {
            throw new UncheckedIOException("Failed to read Bloom filter data for column %s at offset %s".formatted(chunk.getPath(), chunk.getBloomFilterOffset()), exception.getCause());
        }
        catch (IOException exception) {
            throw new UncheckedIOException("Failed to read Bloom filter data for column %s at offset %s".formatted(chunk.getPath(), chunk.getBloomFilterOffset()), exception);
        }
    }

    private static boolean bloomFilterSupported(ColumnPath columnPath, BloomFilterHeader bloomFilterHeader)
    {
        int numBytes = bloomFilterHeader.getNumBytes();
        if (numBytes <= 0 || numBytes > UPPER_BOUND_BYTES) {
            throw new ParquetDecodingException(format("Column: %s has bloom filter number of bytes value of %d, which is out of bound of lower limit: %d and upper limit: %d", columnPath, numBytes, 0, UPPER_BOUND_BYTES));
        }
        return bloomFilterHeader.getHash().isSetXXHASH() && bloomFilterHeader.getAlgorithm().isSetBLOCK() && bloomFilterHeader.getCompression().isSetUNCOMPRESSED();
    }

    public record InitialRead(ColumnChunkMetadata chunk, Optional<ColumnDecryptionContext> columnContext, int length, Optional<Slice> prefetched) {}

    private record HeaderRead<K>(K key, InitialRead read, DiskRange range) {}

    private record BitsetRead<K>(K key, InitialRead read, DiskRange range, BloomFilterHeader header) {}
}
