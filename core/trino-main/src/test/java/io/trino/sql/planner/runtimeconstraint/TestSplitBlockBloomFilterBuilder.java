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

import com.google.common.collect.ImmutableList;
import io.trino.spi.type.Type;
import io.trino.sql.planner.runtimeconstraint.PartitionedBloomPayload.Partition;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Future;
import java.util.stream.LongStream;

import static io.airlift.slice.SizeOf.sizeOfLongArray;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.sql.planner.runtimeconstraint.SplitBlockBloomFilterBuilder.slabCapacity;
import static it.unimi.dsi.fastutil.HashCommon.murmurHash3;
import static java.util.concurrent.Executors.newFixedThreadPool;
import static java.util.concurrent.TimeUnit.SECONDS;
import static org.assertj.core.api.Assertions.assertThat;

final class TestSplitBlockBloomFilterBuilder
{
    private static final List<Type> KEY_TYPES = ImmutableList.of(BIGINT);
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
                        LongStream.of(hashes).forEach(builder::insert);
                    }
                    return null;
                }));
            }
            // waiting for the drivers is the barrier between the inserts and the build
            for (Future<?> insert : inserts) {
                insert.get(10, SECONDS);
            }
        }

        PartitionedBloomPayload payload = builder.build(0, 1, KEY_TYPES);
        assertThat(payload.partitions().getFirst().keyCount()).isEqualTo(THREADS * ROWS_PER_THREAD);
        assertThat(LongStream.of(hashes(0, THREADS * ROWS_PER_THREAD)).allMatch(hash -> payload.mightContain(0, hash))).isTrue();
    }

    @Test
    void testBuildSizesTheSlabByRowCount()
    {
        SplitBlockBloomFilterBuilder empty = new SplitBlockBloomFilterBuilder(65_536);
        assertThat(empty.getRetainedSizeInBytes()).isZero();
        PartitionedBloomPayload nothing = empty.build(0, 1, KEY_TYPES);
        // a build without rows holds no key, so its one empty block rejects every probe row
        assertThat(nothing.partitions()).extracting(Partition::slabSizeInBytes).containsExactly(32L);
        assertThat(nothing.mightContain(0, 42)).isFalse();

        // 1,000 rows at 10 bits per key need 1,250 bytes, rounded up to 2 kB
        SplitBlockBloomFilterBuilder builder = new SplitBlockBloomFilterBuilder(65_536);
        builder.insert(hashes(0, 1000), 1000);
        assertThat(builder.getRetainedSizeInBytes()).isEqualTo(sizeOfLongArray(65_536 / Long.BYTES));
        assertThat(builder.build(0, 1, KEY_TYPES).partitions()).extracting(Partition::slabSizeInBytes).containsExactly(2048L);
        assertThat(builder.getRetainedSizeInBytes()).isZero();
    }

    @Test
    void testAbandonsBelowMinBitsPerKey()
    {
        // one 32-byte block holds 64 keys at 4 bits per key
        SplitBlockBloomFilterBuilder builder = new SplitBlockBloomFilterBuilder(32);
        builder.insert(hashes(0, 64), 64);
        assertThat(builder.isAbandoned()).isFalse();
        builder.insert(65);
        assertThat(builder.isAbandoned()).isTrue();
        assertThat(builder.getRetainedSizeInBytes()).isZero();
        builder.insert(hashes(100, 200), 100);
        assertThat(builder.getRetainedSizeInBytes()).isZero();

        PartitionedBloomPayload payload = builder.build(1, 2, KEY_TYPES);
        assertThat(payload.partitions()).containsExactly(Partition.passAll(1));
    }

    @Test
    void testInsertsAfterAbandonedBuildDoNothing()
    {
        SplitBlockBloomFilterBuilder builder = new SplitBlockBloomFilterBuilder(4096);
        builder.abandon();
        PartitionedBloomPayload payload = builder.build(0, 1, KEY_TYPES);

        // a driver that started a page before the filter was abandoned and built still inserts it
        builder.insert(1);
        builder.insert(hashes(0, 10), 10);

        assertThat(payload.partitions()).containsExactly(Partition.passAll(0));
        assertThat(builder.getRetainedSizeInBytes()).isZero();
    }

    @Test
    void testSlabCapacity()
    {
        assertThat(slabCapacity(16 * 1024 * 1024, 3)).isEqualTo(4 * 1024 * 1024);
        // a slab never exceeds 8 MB, which still fits the contribution fetch once encoded
        assertThat(slabCapacity(16 * 1024 * 1024, 1)).isEqualTo(8 * 1024 * 1024);
        assertThat(slabCapacity(100_000, 3)).isEqualTo(32_768);
        // and is at least one block
        assertThat(slabCapacity(100, 8)).isEqualTo(32);
    }

    private static long[] hashes(long from, long to)
    {
        return LongStream.range(from, to).map(value -> murmurHash3(value * 31 + 7)).toArray();
    }
}
