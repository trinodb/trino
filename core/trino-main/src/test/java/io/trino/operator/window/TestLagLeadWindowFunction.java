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
package io.trino.operator.window;

import com.google.common.collect.ImmutableList;
import io.airlift.slice.Slice;
import io.trino.spi.block.Block;
import io.trino.spi.block.BlockBuilder;
import io.trino.spi.function.ValueWindowFunction;
import io.trino.spi.function.WindowIndex;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Random;

import static io.trino.spi.type.BigintType.BIGINT;
import static java.lang.Math.min;
import static org.assertj.core.api.Assertions.assertThat;

public class TestLagLeadWindowFunction
{
    @Test
    public void testFuzz()
    {
        Random random = new Random(42);
        double[] nullDensities = {0.0, 0.5, 0.9, 0.99, 1.0};
        int[] sizes = {1, 2, 5, 17, 200, 1000};

        for (boolean isLag : new boolean[] {true, false}) {
            String name = isLag ? "lag" : "lead";
            for (boolean ignoreNulls : new boolean[] {true, false}) {
                for (boolean withDefault : new boolean[] {true, false}) {
                    List<Integer> channels = withDefault ? ImmutableList.of(0, 1, 2) : ImmutableList.of(0, 1);
                    ValueWindowFunction function = createFunction(isLag, channels, ignoreNulls);

                    for (double nullDensity : nullDensities) {
                        for (int size : sizes) {
                            for (int pattern = 0; pattern < 5; pattern++) {
                                Long[] values = new Long[size];
                                long[] offsets = new long[size];
                                Long[] defaults = new Long[size];
                                for (int i = 0; i < size; i++) {
                                    values[i] = (random.nextDouble() < nullDensity) ? null : (long) (i * 10 + 1);
                                    defaults[i] = (random.nextDouble() < 0.2) ? null : (long) (-1000 - i);
                                    offsets[i] = generateOffset(random, pattern, i, size);
                                }

                                ArrayWindowIndex index = new ArrayWindowIndex(values, offsets, defaults);
                                function.reset(index);

                                BlockBuilder output = BIGINT.createFixedSizeBlockBuilder(size);
                                for (int pos = 0; pos < size; pos++) {
                                    function.processRow(output, 0, size - 1, 0, size - 1, 0, -1, -1);
                                }
                                Block actualBlock = output.build();

                                for (int pos = 0; pos < size; pos++) {
                                    Long expected = bruteForce(isLag, values, offsets[pos], defaults, withDefault, ignoreNulls, pos);
                                    assertThat(BIGINT.getObjectValue(actualBlock, pos))
                                            .describedAs(
                                                    "%s ignoreNulls=%s withDefault=%s nullDensity=%s size=%s pattern=%s row=%s",
                                                    name,
                                                    ignoreNulls,
                                                    withDefault,
                                                    nullDensity,
                                                    size,
                                                    pattern,
                                                    pos)
                                            .isEqualTo(expected);
                                }
                            }
                        }
                    }
                }
            }
        }
    }

    @Test
    public void testIgnoreNullsVaryingOffsetLinearComplexity()
    {
        int size = 100_000;
        Random random = new Random(123);

        for (boolean isLag : new boolean[] {true, false}) {
            // Scenario 1: Varying offsets (1..1000) on dense and 90% sparse partitions
            for (double nullDensity : new double[] {0.1, 0.9}) {
                Long[] values = new Long[size];
                long[] offsets = new long[size];
                for (int i = 0; i < size; i++) {
                    values[i] = (random.nextDouble() < nullDensity) ? null : (long) i;
                    offsets[i] = 1 + (i % 1000);
                }
                assertLinearIsNullCalls(isLag, "varying 1..1000 nullDensity=" + nullDensity, values, offsets, size, 2L * size);
            }

            // Scenario 2: Oscillating 1 and 10,000
            Long[] oscillatingValues = new Long[size];
            long[] oscillatingOffsets = new long[size];
            for (int i = 0; i < size; i++) {
                oscillatingValues[i] = (i % 5 == 0) ? (long) i : null;
                oscillatingOffsets[i] = (i % 2 == 0) ? 1 : 10_000;
            }
            assertLinearIsNullCalls(isLag, "oscillating 1 and 10000", oscillatingValues, oscillatingOffsets, size, 2L * size);

            // Scenario 3: Alternating 1 and 2 on a dense partition (exercises lead index compaction)
            Long[] denseValues = new Long[size];
            long[] alternatingOffsets = new long[size];
            for (int i = 0; i < size; i++) {
                denseValues[i] = (long) i;
                alternatingOffsets[i] = (i % 2 == 0) ? 1 : 2;
            }
            assertLinearIsNullCalls(isLag, "alternating 1 and 2", denseValues, alternatingOffsets, size, 2L * size);

            // Scenario 4: Constant offset for first half, varying for second half.
            // Before the switch the cursor reads each row up to twice; after the switch the index reads the prefix once and the remainder once.
            long[] halfConstantOffsets = new long[size];
            for (int i = 0; i < size; i++) {
                halfConstantOffsets[i] = (i < size / 2) ? 5 : (1 + (i % 500));
            }
            assertLinearIsNullCalls(isLag, "half constant then varying", oscillatingValues, halfConstantOffsets, size, 3L * size);

            // Scenario 5: Constant offset control stays linear
            long[] constantOffsets = new long[size];
            for (int i = 0; i < size; i++) {
                constantOffsets[i] = 5;
            }
            assertLinearIsNullCalls(isLag, "constant offset", oscillatingValues, constantOffsets, size, 2L * size);
        }
    }

    private static void assertLinearIsNullCalls(boolean isLag, String scenario, Long[] values, long[] offsets, int size, long maxValueIsNullCalls)
    {
        String name = isLag ? "lag" : "lead";
        ArrayWindowIndex index = new ArrayWindowIndex(values, offsets, null);
        ValueWindowFunction function = createFunction(isLag, ImmutableList.of(0, 1), true);
        function.reset(index);

        BlockBuilder output = BIGINT.createFixedSizeBlockBuilder(size);
        for (int i = 0; i < size; i++) {
            function.processRow(output, 0, size - 1, 0, size - 1, 0, -1, -1);
        }

        assertThat(index.valueIsNullCalls())
                .describedAs("valueIsNullCalls for %s (%s)", name, scenario)
                .isLessThanOrEqualTo(maxValueIsNullCalls);
    }

    private static ValueWindowFunction createFunction(boolean isLag, List<Integer> channels, boolean ignoreNulls)
    {
        return isLag ? new LagFunction(channels, ignoreNulls) : new LeadFunction(channels, ignoreNulls);
    }

    private static long generateOffset(Random random, int pattern, int pos, int size)
    {
        return switch (pattern) {
            case 0 -> {
                int r = random.nextInt(100);
                if (r < 5) {
                    yield 0;
                }
                if (r < 8) {
                    yield Long.MAX_VALUE;
                }
                if (r < 11) {
                    yield Integer.MAX_VALUE;
                }
                yield random.nextInt(size + 5);
            }
            case 1 -> (pos < size / 2) ? 3 : random.nextInt(size + 2);
            case 2 -> (pos % 2 == 0) ? 1 : min(size, 50);
            case 3 -> (pos % 2 == 0) ? 1 : 2;
            default -> 4;
        };
    }

    private static Long bruteForce(boolean isLag, Long[] values, long offset, Long[] defaults, boolean withDefault, boolean ignoreNulls, int currentPosition)
    {
        int step = isLag ? -1 : 1;
        if (!ignoreNulls || offset == 0) {
            long target = currentPosition + step * offset;
            if (target >= 0 && target < values.length) {
                return values[(int) target];
            }
            return withDefault ? defaults[currentPosition] : null;
        }

        long remaining = offset;
        for (int pos = currentPosition + step; pos >= 0 && pos < values.length; pos += step) {
            if (values[pos] != null) {
                remaining--;
                if (remaining == 0) {
                    return values[pos];
                }
            }
        }
        return withDefault ? defaults[currentPosition] : null;
    }

    private static final class ArrayWindowIndex
            implements WindowIndex
    {
        private final Long[] values;
        private final long[] offsets;
        private final Long[] defaults;
        private long valueIsNullCalls;

        private ArrayWindowIndex(Long[] values, long[] offsets, Long[] defaults)
        {
            this.values = values;
            this.offsets = offsets;
            this.defaults = defaults;
        }

        public long valueIsNullCalls()
        {
            return valueIsNullCalls;
        }

        @Override
        public int size()
        {
            return values.length;
        }

        @Override
        public boolean isNull(int channel, int position)
        {
            if (channel == 0) {
                valueIsNullCalls++;
                return values[position] == null;
            }
            if (channel == 1) {
                return false;
            }
            return defaults[position] == null;
        }

        @Override
        public long getLong(int channel, int position)
        {
            if (channel == 1) {
                return offsets[position];
            }
            throw new UnsupportedOperationException();
        }

        @Override
        public void appendTo(int channel, int position, BlockBuilder output)
        {
            Long value = (channel == 0) ? values[position] : defaults[position];
            if (value == null) {
                output.appendNull();
            }
            else {
                BIGINT.writeLong(output, value);
            }
        }

        @Override
        public boolean getBoolean(int channel, int position)
        {
            throw new UnsupportedOperationException();
        }

        @Override
        public double getDouble(int channel, int position)
        {
            throw new UnsupportedOperationException();
        }

        @Override
        public Slice getSlice(int channel, int position)
        {
            throw new UnsupportedOperationException();
        }

        @Override
        public Block getSingleValueBlock(int channel, int position)
        {
            throw new UnsupportedOperationException();
        }

        @Override
        public Object getObject(int channel, int position)
        {
            throw new UnsupportedOperationException();
        }
    }
}
