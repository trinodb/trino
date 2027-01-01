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
import io.trino.operator.InterpretedHashGenerator;
import io.trino.operator.NullSafeHashCompiler;
import io.trino.spi.Page;
import io.trino.spi.block.LongArrayBlock;
import io.trino.spi.type.TypeOperators;
import org.junit.jupiter.api.Test;
import org.openjdk.jmh.annotations.Benchmark;
import org.openjdk.jmh.annotations.BenchmarkMode;
import org.openjdk.jmh.annotations.Fork;
import org.openjdk.jmh.annotations.Measurement;
import org.openjdk.jmh.annotations.Mode;
import org.openjdk.jmh.annotations.OutputTimeUnit;
import org.openjdk.jmh.annotations.Param;
import org.openjdk.jmh.annotations.Scope;
import org.openjdk.jmh.annotations.Setup;
import org.openjdk.jmh.annotations.State;
import org.openjdk.jmh.annotations.TearDown;
import org.openjdk.jmh.annotations.Warmup;

import java.util.Optional;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.LongStream;

import static io.airlift.concurrent.Threads.daemonThreadsNamed;
import static io.trino.jmh.Benchmarks.benchmark;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.sql.planner.runtimeconstraint.SplitBlockBloomFilter.MIN_BITS_PER_KEY;
import static java.lang.Math.min;
import static java.util.concurrent.Executors.newFixedThreadPool;
import static java.util.concurrent.TimeUnit.MICROSECONDS;
import static java.util.concurrent.TimeUnit.SECONDS;
import static org.assertj.core.api.Assertions.assertThat;

/// One join task's Bloom filter build: `drivers` threads each insert their share of the task's build rows in pages of
/// 435 rows, as [io.trino.operator.BloomFilterBuildSource] does, and the last driver to finish builds the filter.
/// A build has half the rows at which the slab abandons the filter, at most 1,500,000, so it outgrows the builder's
/// buffer and fills the slab: 131,072 rows for a 128 KiB slab, and 1,500,000 for the larger ones. The score per build
/// divided by that count is the time per row.
@State(Scope.Thread)
@OutputTimeUnit(MICROSECONDS)
@Fork(1)
@Warmup(iterations = 5, time = 1, timeUnit = SECONDS)
@Measurement(iterations = 5, time = 1, timeUnit = SECONDS)
@BenchmarkMode(Mode.AverageTime)
public class BenchmarkSplitBlockBloomFilterBuilder
{
    private static final int PAGE_ROWS = 435;
    private static final int MAX_ROWS_PER_BUILD = 1_500_000;
    private static final NullSafeHashCompiler HASH_COMPILER = new NullSafeHashCompiler(new TypeOperators());

    @Benchmark
    public Optional<SplitBlockBloomFilter> build(BuildState state)
            throws InterruptedException
    {
        return state.build();
    }

    @Test
    public void verifyBuild()
            throws InterruptedException
    {
        for (Keys keys : Keys.values()) {
            BuildState state = new BuildState();
            state.drivers = 8;
            state.slabKiB = 128;
            state.keys = keys;
            state.setup();
            try {
                SplitBlockBloomFilter filter = build(state).orElseThrow();
                assertThat(filter.keyCount()).isEqualTo(state.hashes.length);
                assertThat(LongStream.of(state.hashes).allMatch(filter::mightContain)).isTrue();
            }
            finally {
                state.tearDown();
            }
        }
    }

    public enum Keys
    {
        DISTINCT,
        // each key 100 times, spread across the drivers
        ONE_PERCENT,
        // 16 distinct keys, as a many-to-many join on a key of few values
        SIXTEEN;

        private long key(int row, int rows)
        {
            return switch (this) {
                case DISTINCT -> row;
                case ONE_PERCENT -> row % (rows / 100);
                case SIXTEEN -> row % 16;
            };
        }
    }

    @State(Scope.Thread)
    public static class BuildState
    {
        @Param({"1", "8", "32"})
        private int drivers = 8;

        @Param({"128", "2048", "8192"})
        private int slabKiB = 2048;

        @Param({"DISTINCT", "ONE_PERCENT", "SIXTEEN"})
        private Keys keys = Keys.DISTINCT;

        // the raw hash of each build row, as the build collector computes it
        private long[] hashes;
        private ExecutorService pool;

        @Setup
        public void setup()
        {
            int slabBytes = slabKiB * 1024;
            int rows = (int) min(MAX_ROWS_PER_BUILD, (long) slabBytes * Byte.SIZE / MIN_BITS_PER_KEY / 2);
            long[] keyValues = new long[rows];
            for (int row = 0; row < rows; row++) {
                keyValues[row] = keys.key(row, rows);
            }
            hashes = new long[rows];
            InterpretedHashGenerator hashGenerator = InterpretedHashGenerator.createChannelsHashGenerator(ImmutableList.of(BIGINT), new int[] {0}, HASH_COMPILER);
            hashGenerator.hash(new Page(new LongArrayBlock(rows, Optional.empty(), keyValues)), 0, rows, hashes);
            pool = newFixedThreadPool(drivers, daemonThreadsNamed("bloom-build-driver-%s"));
        }

        @TearDown
        public void tearDown()
        {
            pool.shutdownNow();
        }

        private Optional<SplitBlockBloomFilter> build()
                throws InterruptedException
        {
            SplitBlockBloomFilterBuilder builder = new SplitBlockBloomFilterBuilder(slabKiB * 1024);
            AtomicInteger remaining = new AtomicInteger(drivers);
            CountDownLatch done = new CountDownLatch(drivers);
            AtomicReference<Optional<SplitBlockBloomFilter>> filter = new AtomicReference<>();
            AtomicReference<Throwable> failure = new AtomicReference<>();
            for (int driver = 0; driver < drivers; driver++) {
                int from = (int) ((long) hashes.length * driver / drivers);
                int to = (int) ((long) hashes.length * (driver + 1) / drivers);
                pool.execute(() -> {
                    try {
                        insert(builder, from, to);
                        // the decrement orders every driver's inserts before the build, as the build source's lock does
                        if (remaining.decrementAndGet() == 0) {
                            filter.set(builder.build());
                        }
                    }
                    catch (Throwable throwable) {
                        failure.compareAndSet(null, throwable);
                    }
                    finally {
                        done.countDown();
                    }
                });
            }
            done.await();
            if (failure.get() != null) {
                throw new RuntimeException(failure.get());
            }
            return filter.get();
        }

        // one driver's pages: into the builder's buffer while it takes them, and then through the driver's inserter
        private void insert(SplitBlockBloomFilterBuilder builder, int from, int to)
        {
            long[] page = new long[PAGE_ROWS];
            SplitBlockBloomFilterBuilder.Inserter inserter = null;
            for (int start = from; start < to; start += PAGE_ROWS) {
                int count = min(PAGE_ROWS, to - start);
                System.arraycopy(hashes, start, page, 0, count);
                if (inserter == null) {
                    if (builder.tryBuffer(page, count)) {
                        continue;
                    }
                    inserter = builder.newInserter();
                }
                inserter.insert(page, count);
            }
            if (inserter != null) {
                inserter.flush();
            }
        }
    }

    static void main()
            throws Exception
    {
        benchmark(BenchmarkSplitBlockBloomFilterBuilder.class)
                .withOptions(optionsBuilder -> optionsBuilder.jvmArgs("-Xmx4g"))
                .run();
    }
}
