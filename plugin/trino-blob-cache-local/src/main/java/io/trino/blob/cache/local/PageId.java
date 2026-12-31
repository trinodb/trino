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
package io.trino.blob.cache.local;

import com.google.common.hash.HashCode;
import com.google.common.hash.HashFunction;
import com.google.common.hash.Hasher;
import com.google.common.hash.Hashing;
import com.google.common.primitives.Longs;
import io.trino.spi.cache.CacheKey;

import java.util.HexFormat;
import java.util.Optional;

import static com.google.common.base.Preconditions.checkArgument;

/**
 * Identity of a page file: a 128 bit hash of everything that determines the content of a blob's
 * pages, and the index of the page within the blob.
 */
record PageId(long blobHigh, long blobLow, long index)
{
    private static final HashFunction HASH = Hashing.sha256();
    private static final HexFormat HEX = HexFormat.of();
    private static final int BLOB_NAME_LENGTH = 32;

    PageId
    {
        checkArgument(index >= 0, "index is negative");
    }

    /**
     * Returns the first page of the blob cached under the given key.
     * <p>
     * The page size and the file format are part of the identity, so pages written with another
     * configuration are never looked up. They stay in the same directories, where they are counted
     * and evicted like any other page. Components are framed by their length and hashed as UTF-16
     * code units, so distinct keys never produce the same input regardless of their characters.
     */
    static PageId firstPage(CacheKey key, HashCode catalogSalt, int pageSize)
    {
        Hasher hasher = HASH.newHasher()
                .putInt(PageFile.FORMAT_VERSION)
                .putInt(pageSize)
                .putBytes(catalogSalt.asBytes())
                .putInt(key.components().size());
        for (String component : key.components()) {
            hasher.putInt(component.length());
            hasher.putUnencodedChars(component);
        }
        byte[] hash = hasher.hash().asBytes();
        return new PageId(
                Longs.fromBytes(hash[0], hash[1], hash[2], hash[3], hash[4], hash[5], hash[6], hash[7]),
                Longs.fromBytes(hash[8], hash[9], hash[10], hash[11], hash[12], hash[13], hash[14], hash[15]),
                0);
    }

    PageId withIndex(long index)
    {
        return new PageId(blobHigh, blobLow, index);
    }

    /**
     * Uniform hash of this page. Pages of the same blob have unrelated hashes, so a large blob
     * spreads over all shards and disks.
     */
    long hash()
    {
        return mix(blobHigh ^ mix(blobLow + index));
    }

    static long mix(long value)
    {
        value = (value ^ (value >>> 30)) * 0xBF58476D1CE4E5B9L;
        value = (value ^ (value >>> 27)) * 0x94D049BB133111EBL;
        return value ^ (value >>> 31);
    }

    String fileName()
    {
        return HEX.toHexDigits(blobHigh) + HEX.toHexDigits(blobLow) + "-" + Long.toHexString(index);
    }

    /**
     * Returns the page stored under the given file name, or empty when the cache did not create it.
     */
    static Optional<PageId> fromFileName(String name)
    {
        if (name.length() <= BLOB_NAME_LENGTH + 1) {
            return Optional.empty();
        }
        try {
            PageId page = new PageId(
                    HexFormat.fromHexDigitsToLong(name, 0, BLOB_NAME_LENGTH / 2),
                    HexFormat.fromHexDigitsToLong(name, BLOB_NAME_LENGTH / 2, BLOB_NAME_LENGTH),
                    HexFormat.fromHexDigitsToLong(name, BLOB_NAME_LENGTH + 1, name.length()));
            if (page.fileName().equals(name)) {
                return Optional.of(page);
            }
            return Optional.empty();
        }
        catch (IllegalArgumentException _) {
            return Optional.empty();
        }
    }
}
