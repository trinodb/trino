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
package io.trino.parquet.cache;

import com.google.common.cache.Cache;
import io.airlift.compress.v3.zstd.ZstdCompressor;
import io.airlift.compress.v3.zstd.ZstdDecompressor;
import io.airlift.slice.Slice;
import io.airlift.slice.Slices;
import io.airlift.units.DataSize;
import io.trino.cache.EvictableCacheBuilder;

import java.util.Arrays;
import java.util.Optional;
import java.util.concurrent.ExecutionException;

import static com.google.common.base.Verify.verify;
import static java.util.Objects.requireNonNull;

public class MemoryParquetFooterCache
        implements ParquetFooterCache
{
    private static final int MIN_COMPRESSION_SIZE = 64;

    private final Cache<ParquetFooterCacheKey, CachedEntry> cache;
    private final long maxSizeInBytes;

    public MemoryParquetFooterCache(DataSize maxSize)
    {
        requireNonNull(maxSize, "maxSize is null");
        this.maxSizeInBytes = maxSize.toBytes();
        this.cache = EvictableCacheBuilder.newBuilder()
                .maximumWeight(maxSizeInBytes)
                .weigher((ParquetFooterCacheKey _, CachedEntry entry) -> entry.storedSize())
                .build();
    }

    @Override
    public Optional<Slice> get(ParquetFooterCacheKey key)
    {
        CachedEntry entry = cache.getIfPresent(key);
        if (entry == null) {
            return Optional.empty();
        }
        return Optional.of(entry.decompress());
    }

    @Override
    public void put(ParquetFooterCacheKey key, Slice footerBytes)
    {
        if (maxSizeInBytes == 0 || (footerBytes.length() < MIN_COMPRESSION_SIZE && footerBytes.length() > maxSizeInBytes)) {
            return;
        }
        if (cache.getIfPresent(key) != null) {
            return;
        }
        CachedEntry entry = CachedEntry.create(footerBytes);
        if (entry.storedSize() > maxSizeInBytes) {
            return;
        }
        try {
            // Do not replace an existing value.
            cache.get(key, () -> entry);
        }
        catch (ExecutionException e) {
            throw new RuntimeException(e);
        }
    }

    @Override
    public void invalidate(ParquetFooterCacheKey key)
    {
        cache.invalidate(key);
    }

    private static final class CachedEntry
    {
        private final byte[] data;
        private final int uncompressedLength;
        private final boolean compressed;

        private CachedEntry(byte[] data, int uncompressedLength, boolean compressed)
        {
            this.data = data;
            this.uncompressedLength = uncompressedLength;
            this.compressed = compressed;
        }

        private static CachedEntry create(Slice footerBytes)
        {
            int length = footerBytes.length();
            if (length < MIN_COMPRESSION_SIZE) {
                return new CachedEntry(footerBytes.getBytes(), length, false);
            }
            ZstdCompressor compressor = ZstdCompressor.create();
            byte[] compressedBuffer = new byte[compressor.maxCompressedLength(length)];
            int compressedLength = compressor.compress(
                    footerBytes.byteArray(),
                    footerBytes.byteArrayOffset(),
                    length,
                    compressedBuffer,
                    0,
                    compressedBuffer.length);
            if (compressedLength < length) {
                return new CachedEntry(Arrays.copyOf(compressedBuffer, compressedLength), length, true);
            }
            return new CachedEntry(footerBytes.getBytes(), length, false);
        }

        private Slice decompress()
        {
            if (!compressed) {
                return Slices.wrappedBuffer(data);
            }
            byte[] output = new byte[uncompressedLength];
            int actualLength = ZstdDecompressor.create().decompress(data, 0, data.length, output, 0, output.length);
            verify(actualLength == uncompressedLength, "Decompressed footer size mismatch: expected %s, got %s", uncompressedLength, actualLength);
            return Slices.wrappedBuffer(output);
        }

        private int storedSize()
        {
            return data.length;
        }
    }
}
