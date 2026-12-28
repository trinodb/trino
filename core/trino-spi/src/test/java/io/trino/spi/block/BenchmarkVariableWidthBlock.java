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

import io.airlift.slice.Slice;
import io.airlift.slice.XxHash64;
import io.trino.spi.block.BenchmarkVariableWidthBlockBuilder.ValueLengths;
import io.trino.spi.type.TypeOperators;
import org.junit.jupiter.api.Test;
import org.openjdk.jmh.annotations.Benchmark;
import org.openjdk.jmh.annotations.BenchmarkMode;
import org.openjdk.jmh.annotations.Fork;
import org.openjdk.jmh.annotations.Measurement;
import org.openjdk.jmh.annotations.OutputTimeUnit;
import org.openjdk.jmh.annotations.Param;
import org.openjdk.jmh.annotations.Setup;
import org.openjdk.jmh.annotations.State;
import org.openjdk.jmh.annotations.Warmup;

import java.lang.invoke.MethodHandle;
import java.util.Optional;
import java.util.Random;

import static io.trino.jmh.Benchmarks.benchmark;
import static io.trino.spi.function.InvocationConvention.InvocationArgumentConvention.VALUE_BLOCK_POSITION_NOT_NULL;
import static io.trino.spi.function.InvocationConvention.InvocationReturnConvention.FAIL_ON_NULL;
import static io.trino.spi.function.InvocationConvention.simpleConvention;
import static io.trino.spi.type.VarcharType.VARCHAR;
import static java.util.concurrent.TimeUnit.MICROSECONDS;
import static java.util.concurrent.TimeUnit.MILLISECONDS;
import static org.assertj.core.api.Assertions.assertThat;
import static org.openjdk.jmh.annotations.Mode.AverageTime;
import static org.openjdk.jmh.annotations.Scope.Thread;

/// Copies a share of the positions of a [VariableWidthBlock], and compares, tests for equality and hashes the
/// values of a block with the operators of `varchar`, as a sort and a join do.
@OutputTimeUnit(MICROSECONDS)
@Fork(3)
@Warmup(iterations = 5, time = 500, timeUnit = MILLISECONDS)
@Measurement(iterations = 10, time = 500, timeUnit = MILLISECONDS)
@BenchmarkMode(AverageTime)
public class BenchmarkVariableWidthBlock
{
    private static final int POSITIONS = 8192;
    // The orders of positions that are read in turn, a power of two. With the same positions in every call a
    // processor learns the branches that depend on them.
    private static final int ORDERS = 64;

    private static final TypeOperators TYPE_OPERATORS = new TypeOperators();
    private static final MethodHandle COMPARE = TYPE_OPERATORS.getComparisonUnorderedLastOperator(VARCHAR, simpleConvention(FAIL_ON_NULL, VALUE_BLOCK_POSITION_NOT_NULL, VALUE_BLOCK_POSITION_NOT_NULL));
    private static final MethodHandle EQUAL = TYPE_OPERATORS.getEqualOperator(VARCHAR, simpleConvention(FAIL_ON_NULL, VALUE_BLOCK_POSITION_NOT_NULL, VALUE_BLOCK_POSITION_NOT_NULL));
    private static final MethodHandle HASH = TYPE_OPERATORS.getXxHash64Operator(VARCHAR, simpleConvention(FAIL_ON_NULL, VALUE_BLOCK_POSITION_NOT_NULL));

    @Benchmark
    public VariableWidthBlock copyPositions(BenchmarkVariableWidthBlockBuilder.BenchmarkData data)
    {
        int[] positions = data.nextSelection();
        return data.block().copyPositions(positions, 0, positions.length);
    }

    /// Compares the values at pairs of positions that have nothing to do with each other, as a sort does.
    @Benchmark
    public int compare(ValuesData data)
            throws Throwable
    {
        return compare(data.block, data.nextOrder(), data.nextOrder());
    }

    private static int compare(ValueBlock block, int[] leftPositions, int[] rightPositions)
            throws Throwable
    {
        int result = 0;
        for (int i = 0; i < POSITIONS; i++) {
            if ((long) COMPARE.invokeExact(block, leftPositions[i], block, rightPositions[i]) < 0) {
                result++;
            }
        }
        return result;
    }

    /// Tests values for equality with the same values of another block, as a join does for the rows whose hashes
    /// match.
    @Benchmark
    public int equal(ValuesData data)
            throws Throwable
    {
        return equal(data.block, data.copy, data.nextOrder());
    }

    private static int equal(ValueBlock block, ValueBlock copy, int[] positions)
            throws Throwable
    {
        int result = 0;
        for (int i = 0; i < POSITIONS; i++) {
            if ((boolean) EQUAL.invokeExact(block, positions[i], copy, positions[i])) {
                result++;
            }
        }
        return result;
    }

    /// Hashes the values of a block, as a join or an aggregation does.
    @Benchmark
    public long hash(ValuesData data)
            throws Throwable
    {
        return hash(data.block, data.nextOrder());
    }

    private static long hash(ValueBlock block, int[] positions)
            throws Throwable
    {
        long result = 0;
        for (int i = 0; i < POSITIONS; i++) {
            result += (long) HASH.invokeExact(block, positions[i]);
        }
        return result;
    }

    @State(Thread)
    public static class ValuesData
    {
        @Param
        private ValueLengths valueLengths = ValueLengths.MIXED_0_TO_64;

        // Every value starts with up to the first sharedPrefix bytes set to the same byte, as the values of a column
        // of paths or of keys with a prefix do. Values that share their first bytes cannot be told apart by them.
        @Param({"0", "8", "48"})
        private int sharedPrefix;

        private VariableWidthBlock block;
        private VariableWidthBlock copy;
        private int[][] orders;
        private int nextOrder;

        public ValuesData() {}

        public ValuesData(ValueLengths valueLengths, int sharedPrefix)
        {
            this.valueLengths = valueLengths;
            this.sharedPrefix = sharedPrefix;
        }

        @Setup
        public void setup()
        {
            Random random = new Random(4253);
            VariableWidthBlockBuilder builder = new VariableWidthBlockBuilder(null, POSITIONS, 0);
            for (Slice value : valueLengths.generate(random, POSITIONS, 0)) {
                byte[] bytes = value.getBytes();
                for (int i = 0; i < Math.min(sharedPrefix, bytes.length); i++) {
                    bytes[i] = 'p';
                }
                builder.writeEntry(bytes, 0, bytes.length);
            }
            block = builder.buildValueBlock();
            // the same values in arrays of their own
            copy = new VariableWidthBlock(POSITIONS, block.getRawSlice().copy(), block.getRawOffsets().clone(), Optional.empty());

            orders = new int[ORDERS][];
            for (int i = 0; i < ORDERS; i++) {
                orders[i] = random.ints(POSITIONS, 0, POSITIONS).toArray();
            }
        }

        int[] nextOrder()
        {
            nextOrder = (nextOrder + 1) & (ORDERS - 1);
            return orders[nextOrder];
        }
    }

    @Test
    public void testBenchmark()
            throws Throwable
    {
        BenchmarkVariableWidthBlockBuilder.BenchmarkData selectionData = new BenchmarkVariableWidthBlockBuilder.BenchmarkData(ValueLengths.MIXED_0_TO_64, 10, 50);
        selectionData.setup();
        assertThat(copyPositions(selectionData).getPositionCount()).isEqualTo(POSITIONS / 2);

        for (ValueLengths valueLengths : ValueLengths.values()) {
            for (int sharedPrefix : new int[] {0, 8, 48}) {
                ValuesData data = new ValuesData(valueLengths, sharedPrefix);
                data.setup();
                assertThat(data.copy.getRawSlice().byteArray()).isNotSameAs(data.block.getRawSlice().byteArray());
                assertThat(equal(data)).isEqualTo(POSITIONS);
                assertThat(compare(data)).isBetween(0, POSITIONS);
                hash(data);

                int[] leftPositions = data.orders[0];
                int[] rightPositions = data.orders[1];
                int expectedLower = 0;
                for (int i = 0; i < POSITIONS; i++) {
                    if (data.block.getSlice(leftPositions[i]).compareTo(data.block.getSlice(rightPositions[i])) < 0) {
                        expectedLower++;
                    }
                }
                assertThat(compare(data.block, leftPositions, rightPositions)).isEqualTo(expectedLower);

                long expectedHashes = 0;
                for (int position : leftPositions) {
                    expectedHashes += XxHash64.hash(data.block.getSlice(position));
                }
                assertThat(hash(data.block, leftPositions)).isEqualTo(expectedHashes);
            }
        }
    }

    static void main()
            throws Exception
    {
        benchmark(BenchmarkVariableWidthBlock.class).run();
    }
}
