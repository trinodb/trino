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

import io.airlift.testing.TestingTicker;
import io.airlift.units.Duration;
import io.trino.spi.cache.BlobSource;
import io.trino.spi.cache.CacheKey;
import org.junit.jupiter.api.Test;

import java.io.FileNotFoundException;
import java.io.IOException;
import java.util.Optional;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.atomic.AtomicInteger;

import static com.google.common.util.concurrent.Uninterruptibles.awaitUninterruptibly;
import static java.util.concurrent.TimeUnit.MINUTES;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

public class TestLengthCache
{
    private static final int MAX_SIZE = 2;
    private static final CacheKey KEY = CacheKey.of("catalog", "file");

    @Test
    public void testLengthsExpire()
            throws IOException
    {
        TestingTicker ticker = new TestingTicker();
        LengthCache cache = new LengthCache(MAX_SIZE, Optional.of(new Duration(1, MINUTES)), ticker);
        AtomicInteger requests = new AtomicInteger();
        BlobSource source = source(() -> {
            requests.incrementAndGet();
            return 42;
        });

        assertThat(cache.length(KEY, source)).isEqualTo(42);
        assertThat(cache.length(KEY, source)).isEqualTo(42);
        assertThat(requests).hasValue(1);

        ticker.increment(1, MINUTES);
        assertThat(cache.length(KEY, source)).isEqualTo(42);
        assertThat(requests).hasValue(2);
    }

    @Test
    public void testInvalidationDiscardsLoadInFlight()
            throws Exception
    {
        LengthCache cache = new LengthCache(MAX_SIZE, Optional.empty(), new TestingTicker());
        CountDownLatch loading = new CountDownLatch(1);
        CountDownLatch invalidated = new CountDownLatch(1);
        try (ExecutorService executor = Executors.newSingleThreadExecutor()) {
            Future<Long> load = executor.submit(() -> cache.length(KEY, source(() -> {
                loading.countDown();
                awaitUninterruptibly(invalidated);
                return 42;
            })));
            awaitUninterruptibly(loading);

            // Load enough other keys to sweep the index, which must keep the key still loading
            for (int i = 0; i < MAX_SIZE; i++) {
                assertThat(cache.length(CacheKey.of("catalog", "other" + i), source(() -> 1))).isEqualTo(1);
            }

            cache.invalidate(CacheKey.of("catalog"));
            invalidated.countDown();
            assertThat(load.get()).isEqualTo(42);
        }

        // The length the source reported before the invalidation was not kept
        assertThat(cache.length(KEY, source(() -> 43))).isEqualTo(43);
    }

    @Test
    public void testFailedLoadsNotRemembered()
            throws IOException
    {
        LengthCache cache = new LengthCache(MAX_SIZE, Optional.empty(), new TestingTicker());
        RuntimeException failure = new RuntimeException("test");
        assertThatThrownBy(() -> cache.length(KEY, source(() -> {
            throw failure;
        }))).isSameAs(failure);
        Error error = new Error("test");
        assertThatThrownBy(() -> cache.length(KEY, source(() -> {
            throw error;
        }))).isSameAs(error);
        assertThatThrownBy(() -> cache.length(KEY, source(() -> -1)))
                .isInstanceOf(IllegalStateException.class);
        assertThat(cache.length(KEY, source(() -> 42))).isEqualTo(42);
    }

    @Test
    public void testFailedLoadsDoNotGrowIndex()
            throws IOException
    {
        LengthCache cache = new LengthCache(MAX_SIZE, Optional.empty(), new TestingTicker());
        assertThat(cache.length(KEY, source(() -> 42))).isEqualTo(42);

        // A failed load records its key like any other, and the sweep drops it, so a run of
        // failures cannot grow the index past twice the bound
        for (int i = 0; i < 10 * MAX_SIZE; i++) {
            CacheKey missing = CacheKey.of("catalog", "missing" + i);
            assertThatThrownBy(() -> cache.length(missing, source(() -> {
                throw new FileNotFoundException();
            }))).isInstanceOf(FileNotFoundException.class);
            assertThat(cache.indexSize()).isLessThanOrEqualTo(2 * MAX_SIZE);
        }

        // The sweep kept the remembered length's key, so it can still be invalidated
        cache.invalidate(KEY);
        assertThat(cache.length(KEY, source(() -> 43))).isEqualTo(43);
    }

    private static BlobSource source(LengthSupplier lengthSupplier)
    {
        return new BlobSource()
        {
            @Override
            public long length()
                    throws IOException
            {
                return lengthSupplier.length();
            }

            @Override
            public void readFully(long position, byte[] buffer, int offset, int length)
            {
                throw new UnsupportedOperationException();
            }
        };
    }

    private interface LengthSupplier
    {
        long length()
                throws IOException;
    }
}
