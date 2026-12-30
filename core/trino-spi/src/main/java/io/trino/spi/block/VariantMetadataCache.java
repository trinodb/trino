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
package io.trino.spi.block;

import com.google.errorprone.annotations.ThreadSafe;
import io.airlift.slice.Slice;
import io.trino.spi.variant.Metadata;
import jakarta.annotation.Nullable;

import static io.airlift.slice.SizeOf.instanceSize;
import static io.airlift.slice.SizeOf.sizeOfObjectArray;
import static io.trino.spi.variant.Metadata.EMPTY_METADATA;
import static io.trino.spi.variant.Metadata.isEmptyMetadata;
import static java.util.Objects.requireNonNull;

/**
 * Lazy per-block cache of parsed {@link Metadata} instances for a fixed {@link VariantBlock}
 * metadata column.
 *
 * <p>Thread safety: {@link Metadata} and {@link CachedMetadata} contain only {@code final} fields
 * and are safe to publish without synchronization because the backing bytes never change after
 * construction, so plain reads and writes of {@link #singleMetadata} and {@link #lastMetadata} are
 * safe under JLS 17.5 (a concurrent miss at worst performs a benign duplicate parse).
 * {@link #dictionaryMetadata} is published via {@code volatile} and populated under
 * {@code synchronized (this)} on misses so hits remain lock-free and each entry is parsed at most once.
 */
@ThreadSafe
public final class VariantMetadataCache
{
    private static final int INSTANCE_SIZE = instanceSize(VariantMetadataCache.class);
    static final int METADATA_ENTRY_SIZE = instanceSize(Metadata.class) + instanceSize(Slice.class);
    static final int CACHED_METADATA_SIZE = instanceSize(CachedMetadata.class);

    // Cap the by-id Metadata[] array at 65,536 entries (~256 KiB with compressed oops) per block
    private static final int MAX_DICTIONARY_CACHE_SIZE = 65_536;

    private final Block metadataBlock;
    private final boolean cacheDictionaryById;
    private final long retainedSizeInBytes;

    @Nullable
    private Metadata singleMetadata;

    @SuppressWarnings("VolatileArrayField")
    @Nullable
    private volatile Metadata[] dictionaryMetadata;

    @Nullable
    private CachedMetadata lastMetadata;

    VariantMetadataCache(Block metadataBlock)
    {
        this.metadataBlock = requireNonNull(metadataBlock, "metadataBlock is null");
        boolean cacheDictionaryById = false;
        long entriesRetainedSize = (long) CACHED_METADATA_SIZE + METADATA_ENTRY_SIZE;
        if (metadataBlock instanceof RunLengthEncodedBlock) {
            entriesRetainedSize = METADATA_ENTRY_SIZE;
        }
        else if (metadataBlock instanceof DictionaryBlock dictionaryBlock) {
            int dictionarySize = dictionaryBlock.getDictionary().getPositionCount();
            // Skip the by-id array when entries are not reused (e.g., 1:1 dictionaries produced by toNotNullSupressedBlock)
            cacheDictionaryById = dictionarySize <= MAX_DICTIONARY_CACHE_SIZE &&
                    (long) dictionarySize * 2 <= metadataBlock.getPositionCount();
            if (cacheDictionaryById) {
                entriesRetainedSize = sizeOfObjectArray(dictionarySize) + (long) dictionarySize * METADATA_ENTRY_SIZE + CACHED_METADATA_SIZE;
            }
        }
        this.cacheDictionaryById = cacheDictionaryById;
        this.retainedSizeInBytes = INSTANCE_SIZE + entriesRetainedSize;
    }

    /**
     * Returns the size of this cache when it is full, whether or not any metadata has been read. A
     * consumer that tracks a block adds this size once and subtracts it when it releases the block, so
     * the size must not change in between. The parsed entries are views of the metadata block, which is
     * counted separately, so the size does not depend on the length of the metadata.
     */
    public long getRetainedSizeInBytes()
    {
        return retainedSizeInBytes;
    }

    Metadata getMetadata(int rawPosition)
    {
        return switch (metadataBlock) {
            case RunLengthEncodedBlock rleBlock -> getFromRleBlock(rleBlock);
            case DictionaryBlock dictionaryBlock -> {
                int dictionaryId = dictionaryBlock.getId(rawPosition);
                VariableWidthBlock dictionary = (VariableWidthBlock) dictionaryBlock.getDictionary();
                yield cacheDictionaryById
                        ? getFromDictionaryById(dictionary, dictionaryId)
                        : getFromVariableWidthBlock(dictionary, dictionaryId);
            }
            case ValueBlock valueBlock -> getFromVariableWidthBlock((VariableWidthBlock) valueBlock, rawPosition);
        };
    }

    private Metadata getFromRleBlock(RunLengthEncodedBlock rleBlock)
    {
        Metadata cached = singleMetadata;
        if (cached == null) {
            VariableWidthBlock valueBlock = (VariableWidthBlock) rleBlock.getValue();
            Slice rawSlice = valueBlock.getRawSlice();
            int offset = valueBlock.getRawSliceOffset(0);
            int length = valueBlock.getSliceLength(0);
            cached = isEmptyMetadata(rawSlice, offset, length)
                    ? EMPTY_METADATA
                    : Metadata.from(rawSlice.slice(offset, length));
            singleMetadata = cached;
        }
        return cached;
    }

    private Metadata getFromDictionaryById(VariableWidthBlock dictionary, int dictionaryId)
    {
        Metadata[] cache = dictionaryMetadata;
        if (cache != null) {
            Metadata cached = cache[dictionaryId];
            if (cached != null) {
                return cached;
            }
        }
        return loadDictionaryEntry(dictionary, dictionaryId);
    }

    private synchronized Metadata loadDictionaryEntry(VariableWidthBlock dictionary, int dictionaryId)
    {
        Metadata[] cache = dictionaryMetadata;
        if (cache == null) {
            cache = new Metadata[dictionary.getPositionCount()];
            dictionaryMetadata = cache;
        }
        Metadata cached = cache[dictionaryId];
        if (cached != null) {
            return cached;
        }

        Slice rawSlice = dictionary.getRawSlice();
        int offset = dictionary.getRawSliceOffset(dictionaryId);
        int length = dictionary.getSliceLength(dictionaryId);
        if (isEmptyMetadata(rawSlice, offset, length)) {
            cache[dictionaryId] = EMPTY_METADATA;
            return EMPTY_METADATA;
        }

        CachedMetadata previous = lastMetadata;
        if (matchesCachedMetadata(previous, rawSlice, offset, length)) {
            cache[dictionaryId] = previous.metadata();
            return previous.metadata();
        }

        Metadata parsed = Metadata.from(rawSlice.slice(offset, length));
        cache[dictionaryId] = parsed;
        lastMetadata = new CachedMetadata(dictionaryId, parsed);
        return parsed;
    }

    private Metadata getFromVariableWidthBlock(VariableWidthBlock valueBlock, int position)
    {
        CachedMetadata cached = lastMetadata;
        if (cached != null && cached.position() == position) {
            return cached.metadata();
        }

        Slice rawSlice = valueBlock.getRawSlice();
        int offset = valueBlock.getRawSliceOffset(position);
        int length = valueBlock.getSliceLength(position);
        if (isEmptyMetadata(rawSlice, offset, length)) {
            return EMPTY_METADATA;
        }

        if (matchesCachedMetadata(cached, rawSlice, offset, length)) {
            return cached.metadata();
        }

        Metadata parsed = Metadata.from(rawSlice.slice(offset, length));
        lastMetadata = new CachedMetadata(position, parsed);
        return parsed;
    }

    private static boolean matchesCachedMetadata(@Nullable CachedMetadata cached, Slice rawSlice, int offset, int length)
    {
        if (cached == null) {
            return false;
        }
        Slice cachedSlice = cached.metadata().toSlice();
        return cachedSlice.length() == length && rawSlice.equals(offset, length, cachedSlice, 0, length);
    }

    private record CachedMetadata(int position, Metadata metadata) {}
}
