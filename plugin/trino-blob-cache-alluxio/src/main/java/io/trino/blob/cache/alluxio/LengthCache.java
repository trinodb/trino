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
package io.trino.blob.cache.alluxio;

import com.google.common.annotations.VisibleForTesting;
import com.google.common.base.Ticker;
import com.google.common.cache.Cache;
import com.google.common.util.concurrent.ExecutionError;
import com.google.common.util.concurrent.UncheckedExecutionException;
import io.airlift.units.Duration;
import io.trino.cache.EvictableCacheBuilder;
import io.trino.spi.cache.BlobSource;
import io.trino.spi.cache.CacheKey;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.ConcurrentSkipListSet;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.atomic.AtomicLong;

import static com.google.common.base.Preconditions.checkArgument;
import static com.google.common.base.Preconditions.checkState;
import static com.google.common.base.Throwables.throwIfInstanceOf;
import static com.google.common.base.Throwables.throwIfUnchecked;
import static com.google.common.collect.Comparators.lexicographical;
import static java.util.Comparator.comparing;
import static java.util.Objects.requireNonNull;
import static java.util.concurrent.TimeUnit.MILLISECONDS;

/**
 * Lengths of cache entries whose sources let them be remembered. A source can only learn its
 * length from the remote storage, and a lookup needs it even when every page is cached, so
 * without this every hit on a file opened without a known length would cost a remote metadata
 * request.
 * <p>
 * Lengths expire after the same TTL as the pages, but size eviction of the pages does not drop
 * them. They are dropped on invalidation, because once an overwritten key's stale pages are
 * evicted, a stale length would break reads of the new content.
 */
// TODO: expose the size and hit rate of the lengths over JMX, so operators can tell whether the bound is large enough
final class LengthCache
{
    // An entry is dominated by its key, mostly a location of 100 to 200 characters, which the
    // cache and the index share, and the index may hold as many stale, not-yet-swept keys
    // again, so the bound costs tens of MB of heap at most
    static final long DEFAULT_MAX_SIZE = 50_000;

    // Lexicographic over the components, so the keys starting with a prefix are the run of keys
    // that begins with the prefix itself
    private static final Comparator<CacheKey> KEY_ORDER = comparing(CacheKey::components, lexicographical(Comparator.<String>naturalOrder()));

    private final long maxSize;
    private final Cache<CacheKey, Long> lengths;
    // Every key in lengths, sorted, so an invalidation finds the keys under a prefix without
    // scanning them all. A key is recorded here before its length becomes visible, and the cache
    // does not report evictions, so this may also hold keys the cache no longer has; those are
    // harmless and swept away.
    private final ConcurrentSkipListSet<CacheKey> keyIndex = new ConcurrentSkipListSet<>(KEY_ORDER);
    private final AtomicLong keysRecordedSinceSweep = new AtomicLong();

    LengthCache(long maxSize, Optional<Duration> ttl, Ticker ticker)
    {
        checkArgument(maxSize > 0, "maxSize must be positive");
        requireNonNull(ttl, "ttl is null");
        ttl.ifPresent(duration -> checkArgument(duration.toMillis() > 0, "ttl must be at least one millisecond: %s", duration));
        requireNonNull(ticker, "ticker is null");
        this.maxSize = maxSize;
        EvictableCacheBuilder<Object, Object> builder = EvictableCacheBuilder.newBuilder()
                .maximumSize(maxSize)
                .ticker(ticker);
        ttl.ifPresent(duration -> builder.expireAfterWrite(duration.toMillis(), MILLISECONDS));
        this.lengths = builder.build();
    }

    long length(CacheKey key, BlobSource source)
            throws IOException
    {
        try {
            // Concurrent lookups of an unknown entry share one remote length request
            // TODO: when a load started by another lookup fails, retry with this lookup's own source, so one caller's cancellation or permission error does not fail the others
            return lengths.get(key, () -> {
                // Record the key before its length becomes visible, so an invalidation that
                // cannot find the key here cannot find its length in the cache either
                keyIndex.add(key);
                keysRecordedSinceSweep.incrementAndGet();
                long length = source.length();
                checkState(length >= 0, "Negative length %s of %s", length, source);
                return length;
            });
        }
        catch (ExecutionException | UncheckedExecutionException | ExecutionError e) {
            throwIfInstanceOf(e.getCause(), IOException.class);
            throwIfUnchecked(e.getCause());
            throw new IOException(e.getCause());
        }
        finally {
            // Sweep once as many keys have been recorded as the cache holds, so the index stays
            // under about twice the cache bound at a small cost per recorded key. A failed load
            // records its key too, so this runs whether or not the load succeeded.
            if (keysRecordedSinceSweep.get() >= maxSize && keysRecordedSinceSweep.getAndSet(0) >= maxSize) {
                sweep();
            }
        }
    }

    /**
     * Forgets the lengths of the prefix and of every key under it.
     */
    void invalidate(CacheKey prefix)
    {
        List<CacheKey> matching = new ArrayList<>();
        for (CacheKey key : keyIndex.tailSet(prefix)) {
            if (!key.startsWith(prefix)) {
                break;
            }
            matching.add(key);
        }

        // Forget the keys before invalidating them: a load that starts after the invalidation
        // records its key again, and one that started before it is discarded by the invalidation
        matching.forEach(keyIndex::remove);
        lengths.invalidateAll(matching);
    }

    @VisibleForTesting
    int indexSize()
    {
        return keyIndex.size();
    }

    // Drops the recorded keys the cache no longer holds. The cache holds a key from the start of
    // its load until it is evicted or invalidated, so the check cannot drop a key whose length is
    // loading or visible, except for a load that starts between the check and the removal. Such
    // a key is invalidated, so the cache never keeps a length that an invalidation cannot find.
    private void sweep()
    {
        ConcurrentMap<CacheKey, Long> cached = lengths.asMap();
        for (CacheKey key : keyIndex) {
            if (!cached.containsKey(key)) {
                keyIndex.remove(key);
                if (cached.containsKey(key)) {
                    lengths.invalidate(key);
                }
            }
        }
    }
}
