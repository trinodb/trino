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
package io.trino.sql.planner.runtimeconstraint;

import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Future;
import java.util.stream.LongStream;

import static io.airlift.slice.SizeOf.sizeOfLongArray;
import static io.trino.sql.planner.runtimeconstraint.SplitBlockBloomFilter.BLOCK_BYTES;
import static io.trino.sql.planner.runtimeconstraint.SplitBlockBloomFilterBuilder.MAX_SLAB_BYTES;
import static io.trino.sql.planner.runtimeconstraint.SplitBlockBloomFilterBuilder.slabCapacity;
import static it.unimi.dsi.fastutil.HashCommon.murmurHash3;
import static java.util.concurrent.Executors.newFixedThreadPool;
import static java.util.concurrent.TimeUnit.SECONDS;
import static org.assertj.core.api.Assertions.assertThat;

final class TestSplitBlockBloomFilterBuilder
{
    private static final int THREADS = 4;
    private static final int ROWS_PER_THREAD = 20_000;

    @Test
    void testConcurrentInsertsKeepEveryKey()
            throws Exception
    {
        SplitBlockBloomFilterBuilder builder = new SplitBlockBloomFilterBuilder(65_536);
        CyclicBarrier start = new CyclicBarrier(THREADS);
        try (ExecutorService executor = newFixedThreadPool(THREADS)) {
            List<Future<?>> inserts = new ArrayList<>();
            for (int thread = 0; thread < THREADS; thread++) {
                long[] hashes = hashes((long) thread * ROWS_PER_THREAD, (long) (thread + 1) * ROWS_PER_THREAD);
                boolean batched = thread % 2 == 0;
                inserts.add(executor.submit(() -> {
                    start.await(10, SECONDS);
                    if (batched) {
                        builder.insert(hashes, hashes.length);
                    }
                    else {
                        for (long hash : hashes) {
                            builder.insert(new long[] {hash}, 1);
                        }
                    }
                    return null;
                }));
            }
            // waiting for the drivers is the barrier between the inserts and the build
            for (Future<?> insert : inserts) {
                insert.get(10, SECONDS);
            }
        }

        SplitBlockBloomFilter filter = builder.build().orElseThrow();
        assertThat(filter.keyCount()).isEqualTo(THREADS * ROWS_PER_THREAD);
        assertThat(LongStream.of(hashes(0, THREADS * ROWS_PER_THREAD)).allMatch(filter::mightContain)).isTrue();
    }

    @Test
    void testBuildSizesTheSlabByRowCount()
    {
        SplitBlockBloomFilterBuilder empty = new SplitBlockBloomFilterBuilder(65_536);
        assertThat(empty.getRetainedSizeInBytes()).isZero();
        SplitBlockBloomFilter nothing = empty.build().orElseThrow();
        // a build without rows holds no key, so its one empty block rejects every probe row
        assertThat(nothing.slabSizeInBytes()).isEqualTo(BLOCK_BYTES);
        assertThat(nothing.mightContain(42)).isFalse();

        // 1,000 rows at 10 bits per key need 1,250 bytes, rounded up to 2 kB; they fit the buffer of 2,048 hashes, so the
        // builder holds no slab
        SplitBlockBloomFilterBuilder builder = new SplitBlockBloomFilterBuilder(65_536);
        builder.insert(hashes(0, 1000), 1000);
        assertThat(builder.getRetainedSizeInBytes()).isEqualTo(sizeOfLongArray(2048));
        assertThat(builder.build().orElseThrow().slabSizeInBytes()).isEqualTo(2048);
        assertThat(builder.getRetainedSizeInBytes()).isZero();

        // 26 rows need 32.5 bytes, which round up to whole bytes before the power of two
        SplitBlockBloomFilterBuilder small = new SplitBlockBloomFilterBuilder(65_536);
        small.insert(hashes(0, 26), 26);
        assertThat(small.build().orElseThrow().slabSizeInBytes()).isEqualTo(64);
    }

    @Test
    void testAbandonsBelowMinBitsPerKey()
    {
        // one 32-byte block holds 64 keys at 4 bits per key
        SplitBlockBloomFilterBuilder builder = new SplitBlockBloomFilterBuilder(BLOCK_BYTES);
        builder.insert(hashes(0, 64), 64);
        assertThat(builder.isAbandoned()).isFalse();
        builder.insert(new long[] {65}, 1);
        assertThat(builder.isAbandoned()).isTrue();
        assertThat(builder.getRetainedSizeInBytes()).isZero();
        builder.insert(hashes(100, 200), 100);
        assertThat(builder.getRetainedSizeInBytes()).isZero();

        // an abandoned builder builds no filter, so every key passes
        assertThat(builder.build()).isEmpty();
    }

    @Test
    void testInsertsAfterAbandonedBuildDoNothing()
    {
        SplitBlockBloomFilterBuilder builder = new SplitBlockBloomFilterBuilder(4096);
        // a driver that inserts into the slab keeps its inserter after another abandons the filter
        SplitBlockBloomFilterBuilder.Inserter inserter = builder.newInserter();
        builder.abandon();
        assertThat(builder.build()).isEmpty();

        // an insert after the filter was abandoned and built does nothing, whether buffered or through an inserter
        builder.insert(hashes(0, 10), 10);
        inserter.insert(hashes(0, 10), 10);
        inserter.flush();

        assertThat(builder.getRetainedSizeInBytes()).isZero();
    }

    @Test
    void testSlabCapacity()
    {
        assertThat(slabCapacity(16 * 1024 * 1024, 3)).isEqualTo(4 * 1024 * 1024);
        // a slab never exceeds 8 MB, so its encoded form stays under 16 MB
        assertThat(slabCapacity(16 * 1024 * 1024, 1)).isEqualTo(MAX_SLAB_BYTES);
        assertThat(slabCapacity(100_000, 3)).isEqualTo(32_768);
        // and is at least one block
        assertThat(slabCapacity(100, 8)).isEqualTo(BLOCK_BYTES);
    }

    private static long[] hashes(long from, long to)
    {
        return LongStream.range(from, to).map(value -> murmurHash3(value * 31 + 7)).toArray();
    }
}
