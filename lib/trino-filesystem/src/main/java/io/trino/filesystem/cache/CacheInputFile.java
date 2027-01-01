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
package io.trino.filesystem.cache;

import io.trino.filesystem.Location;
import io.trino.filesystem.TrinoInput;
import io.trino.filesystem.TrinoInputFile;
import io.trino.filesystem.TrinoInputStream;
import io.trino.filesystem.VersionedContent;
import io.trino.spi.cache.Blob;
import io.trino.spi.cache.BlobCache;
import io.trino.spi.cache.CacheKey;

import java.io.IOException;
import java.time.Instant;
import java.util.Optional;
import java.util.OptionalLong;

import static com.google.common.base.MoreObjects.toStringHelper;
import static java.util.Objects.requireNonNull;

public final class CacheInputFile
        implements TrinoInputFile
{
    private final TrinoInputFile delegate;
    private final BlobCache cache;
    private final CacheKeyProvider keyProvider;
    private final boolean lengthDeclared;
    private OptionalLong length;
    private Optional<Instant> lastModified;
    private Optional<CacheKey> cacheKey;

    public CacheInputFile(TrinoInputFile delegate, BlobCache cache, CacheKeyProvider keyProvider, OptionalLong length, Optional<Instant> lastModified)
    {
        this.delegate = requireNonNull(delegate, "delegate is null");
        this.cache = requireNonNull(cache, "cache is null");
        this.keyProvider = requireNonNull(keyProvider, "keyProvider is null");
        this.length = requireNonNull(length, "length is null");
        // Capture this at open time because length() also fills in the length.
        this.lengthDeclared = length.isPresent();
        this.lastModified = requireNonNull(lastModified, "lastModified is null");
    }

    @Override
    public TrinoInput newInput()
            throws IOException
    {
        Optional<Blob> blob = blob();
        if (blob.isPresent()) {
            return new BlobTrinoInput(blob.orElseThrow());
        }
        return delegate.newInput();
    }

    @Override
    public TrinoInputStream newStream()
            throws IOException
    {
        Optional<Blob> blob = blob();
        if (blob.isPresent()) {
            return new BlobTrinoInputStream(blob.orElseThrow());
        }
        return delegate.newStream();
    }

    @Override
    public long length()
            throws IOException
    {
        if (length.isEmpty()) {
            // Answered from the cache: a cached entry knows its size without a remote call,
            // and a caller asking for the length almost always reads the file next, so
            // populating the entry here is not wasted work
            Optional<Blob> blob = blob();
            if (blob.isPresent()) {
                try (Blob cached = blob.orElseThrow()) {
                    length = OptionalLong.of(cached.length());
                }
            }
            else {
                length = OptionalLong.of(delegate.length());
            }
        }
        return length.orElseThrow();
    }

    /**
     * The cached blob of this file, or empty when the file is not cacheable or the cache
     * declines it, in which case the delegate serves the read.
     */
    private Optional<Blob> blob()
            throws IOException
    {
        Optional<CacheKey> key = cacheKey();
        if (key.isEmpty()) {
            return Optional.empty();
        }
        // A declared size costs no request and could propagate a metadata error to later opens.
        return cache.get(key.orElseThrow(), new TrinoInputFileBlobSource(delegate, !lengthDeclared && keyProvider.canRememberLength(delegate)));
    }

    private Optional<CacheKey> cacheKey()
            throws IOException
    {
        if (cacheKey == null) {
            cacheKey = keyProvider.getCacheKey(delegate);
        }
        return cacheKey;
    }

    @Override
    public Instant lastModified()
            throws IOException
    {
        if (lastModified.isEmpty()) {
            lastModified = Optional.of(delegate.lastModified());
        }
        return lastModified.orElseThrow();
    }

    @Override
    public boolean exists()
            throws IOException
    {
        return delegate.exists();
    }

    @Override
    public VersionedContent readIfChanged(Optional<String> knownVersion)
            throws IOException
    {
        // The caller needs the current content, which only storage knows
        return delegate.readIfChanged(knownVersion);
    }

    @Override
    public Location location()
    {
        return delegate.location();
    }

    @Override
    public String toString()
    {
        return toStringHelper(this)
                .add("delegate", delegate)
                .add("length", length)
                .add("lastModified", lastModified)
                .toString();
    }
}
