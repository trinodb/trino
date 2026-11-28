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
import com.google.common.util.concurrent.ExecutionError;
import com.google.common.util.concurrent.UncheckedExecutionException;
import io.airlift.units.DataSize;
import io.trino.cache.EvictableCacheBuilder;
import io.trino.parquet.metadata.ParquetMetadata;

import java.io.IOException;
import java.util.concurrent.ExecutionException;

import static com.google.common.base.Throwables.throwIfInstanceOf;
import static com.google.common.base.Throwables.throwIfUnchecked;
import static java.lang.Math.min;
import static java.util.Objects.requireNonNull;

/**
 * Bounded in-memory cache of parsed Parquet footers, weighed by their
 * estimated retained size. Concurrent readers of the same file wait for
 * a single footer read and parse.
 */
public class MemoryParquetMetadataCache
        implements ParquetMetadataCache
{
    private final Cache<ParquetFooterCacheKey, ParquetMetadata> cache;

    public MemoryParquetMetadataCache(DataSize maxSize)
    {
        requireNonNull(maxSize, "maxSize is null");
        this.cache = EvictableCacheBuilder.newBuilder()
                .maximumWeight(maxSize.toBytes())
                .weigher((ParquetFooterCacheKey key, ParquetMetadata metadata) ->
                        (int) min(Integer.MAX_VALUE, key.location().length() * 2L + metadata.getEstimatedRetainedSizeInBytes()))
                .build();
    }

    @Override
    public ParquetMetadata get(ParquetFooterCacheKey key, ParquetMetadataLoader loader)
            throws IOException
    {
        try {
            return cache.get(key, loader::load);
        }
        catch (ExecutionException | UncheckedExecutionException | ExecutionError e) {
            Throwable cause = e.getCause();
            throwIfInstanceOf(cause, IOException.class);
            throwIfUnchecked(cause);
            throw new RuntimeException(cause);
        }
    }
}
