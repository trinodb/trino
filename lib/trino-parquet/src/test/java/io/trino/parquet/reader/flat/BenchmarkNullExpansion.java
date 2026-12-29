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
package io.trino.parquet.reader.flat;

import org.openjdk.jmh.annotations.Benchmark;
import org.openjdk.jmh.annotations.BenchmarkMode;
import org.openjdk.jmh.annotations.Fork;
import org.openjdk.jmh.annotations.Measurement;
import org.openjdk.jmh.annotations.Mode;
import org.openjdk.jmh.annotations.OperationsPerInvocation;
import org.openjdk.jmh.annotations.OutputTimeUnit;
import org.openjdk.jmh.annotations.Param;
import org.openjdk.jmh.annotations.Scope;
import org.openjdk.jmh.annotations.Setup;
import org.openjdk.jmh.annotations.State;
import org.openjdk.jmh.annotations.Warmup;

import java.util.Random;
import java.util.concurrent.TimeUnit;

import static io.trino.jmh.Benchmarks.benchmark;
import static io.trino.parquet.reader.flat.ByteColumnAdapter.BYTE_ADAPTER;
import static io.trino.parquet.reader.flat.Fixed12ColumnAdapter.FIXED12_ADAPTER;
import static io.trino.parquet.reader.flat.Int128ColumnAdapter.INT128_ADAPTER;
import static io.trino.parquet.reader.flat.IntColumnAdapter.INT_ADAPTER;
import static io.trino.parquet.reader.flat.LongColumnAdapter.LONG_ADAPTER;
import static io.trino.parquet.reader.flat.ShortColumnAdapter.SHORT_ADAPTER;
import static io.trino.spi.block.Bitmap.set;
import static io.trino.spi.block.Bitmap.wordsForBits;

/// Measures the time per position to expand packed non-null values to their positions.
///
/// A server reads columns of many types and null patterns with the same code, so the JIT cannot tell which adapter that
/// code calls, and code compiled for the first types stays in use for later ones. With `mixedTypes`, the setup reproduces
/// that. It runs INT and LONG with every null pattern through the measured call, then every type that shares the loop of
/// [FixedWidthColumnAdapter] with every null pattern. Without `mixedTypes`, the JVM has only seen the measured type and
/// null pattern.
@State(Scope.Thread)
@OutputTimeUnit(TimeUnit.NANOSECONDS)
@BenchmarkMode(Mode.AverageTime)
@Warmup(iterations = 10, time = 500, timeUnit = TimeUnit.MILLISECONDS)
@Measurement(iterations = 10, time = 500, timeUnit = TimeUnit.MILLISECONDS)
@Fork(3)
public class BenchmarkNullExpansion
{
    private static final int POSITION_COUNT = 4096;
    // Enough batches that the CPU cannot learn where the nulls are
    private static final int BATCH_COUNT = 64;

    @Param
    public ColumnType columnType;

    @Param
    public NullPattern nullPattern;

    @Param({"true", "false"})
    public boolean mixedTypes;

    private long[][] validity;
    private int[] nonNullCounts;
    private final Object[] sources = new Object[BATCH_COUNT];
    private Object destination;
    // Not a constant, which the JIT would use to resolve the calls of the adapter
    private ColumnAdapter<Object> adapter;

    @Setup
    public void setup()
    {
        if (mixedTypes) {
            // The first types compile the shared code with every null pattern before it sees another type
            warmUp(INT_ADAPTER, LONG_ADAPTER);
            warmUp(BYTE_ADAPTER, SHORT_ADAPTER, INT_ADAPTER, LONG_ADAPTER, INT128_ADAPTER, FIXED12_ADAPTER);
        }

        createValidity(nullPattern);
        setAdapter(columnType.adapter);
    }

    private void warmUp(ColumnAdapter<?>... adapters)
    {
        for (int round = 0; round < 50; round++) {
            for (NullPattern nullPattern : NullPattern.values()) {
                createValidity(nullPattern);
                for (ColumnAdapter<?> adapter : adapters) {
                    setAdapter(adapter);
                    expand();
                }
            }
        }
    }

    private void createValidity(NullPattern nullPattern)
    {
        validity = new long[BATCH_COUNT][wordsForBits(POSITION_COUNT)];
        nonNullCounts = new int[BATCH_COUNT];
        Random random = new Random(9182734L);
        for (int batch = 0; batch < BATCH_COUNT; batch++) {
            boolean valid = false;
            for (int position = 0; position < POSITION_COUNT; position++) {
                if (position % nullPattern.runLength == 0) {
                    valid = random.nextInt(100) >= nullPattern.nullPercent;
                }
                if (valid) {
                    set(validity[batch], 0, position);
                    nonNullCounts[batch]++;
                }
            }
        }
    }

    @SuppressWarnings("unchecked")
    private void setAdapter(ColumnAdapter<?> adapter)
    {
        this.adapter = (ColumnAdapter<Object>) adapter;
        destination = adapter.createBuffer(POSITION_COUNT);
        for (int batch = 0; batch < BATCH_COUNT; batch++) {
            sources[batch] = this.adapter.createTemporaryBuffer(0, nonNullCounts[batch], destination);
        }
    }

    @Benchmark
    @OperationsPerInvocation(BATCH_COUNT * POSITION_COUNT)
    public Object expand()
    {
        for (int batch = 0; batch < BATCH_COUNT; batch++) {
            adapter.unpackNullValues(sources[batch], destination, validity[batch], 0, nonNullCounts[batch], POSITION_COUNT);
        }
        return destination;
    }

    public enum ColumnType
    {
        INT(INT_ADAPTER),
        LONG(LONG_ADAPTER),
        INT128(INT128_ADAPTER);

        private final ColumnAdapter<?> adapter;

        ColumnType(ColumnAdapter<?> adapter)
        {
            this.adapter = adapter;
        }
    }

    public enum NullPattern
    {
        ONE_PERCENT(1, 1),
        TEN_PERCENT(10, 1),
        FIFTY_PERCENT(50, 1),
        NINETY_PERCENT(90, 1),
        RUNS(50, 16);

        private final int nullPercent;
        // Number of adjacent positions that are all null or all non-null
        private final int runLength;

        NullPattern(int nullPercent, int runLength)
        {
            this.nullPercent = nullPercent;
            this.runLength = runLength;
        }
    }

    static void main()
            throws Exception
    {
        benchmark(BenchmarkNullExpansion.class).run();
    }
}
