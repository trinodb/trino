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
import io.airlift.slice.Slices;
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

import java.util.Random;

import static io.trino.jmh.Benchmarks.benchmark;
import static java.util.concurrent.TimeUnit.MICROSECONDS;
import static java.util.concurrent.TimeUnit.MILLISECONDS;
import static org.assertj.core.api.Assertions.assertThat;
import static org.openjdk.jmh.annotations.Mode.AverageTime;
import static org.openjdk.jmh.annotations.Scope.Thread;

/// Appends a share of the positions of a [VariableWidthBlock] that holds values of the given lengths to a builder,
/// as the partitioned output does for every partition, or the values at the ids of a dictionary.
@OutputTimeUnit(MICROSECONDS)
@Fork(3)
@Warmup(iterations = 5, time = 500, timeUnit = MILLISECONDS)
@Measurement(iterations = 10, time = 500, timeUnit = MILLISECONDS)
@BenchmarkMode(AverageTime)
public class BenchmarkVariableWidthBlockBuilder
{
    private static final int POSITIONS = 8192;
    // The selections of positions that are appended in turn, a power of two. With the same positions in every
    // call a processor learns the branches that depend on them, which no caller of a builder lets it do.
    private static final int SELECTIONS = 64;
    private static final int DICTIONARY_IDS = 1024;
    private static final int[] CHUNK_COUNTS = {1, 2, 4, 8, 12, 16};

    @Benchmark
    public VariableWidthBlock appendPositions(BenchmarkData data)
    {
        return appendPositions(data, data.nextSelection());
    }

    private static VariableWidthBlock appendPositions(BenchmarkData data, int[] selectedPositions)
    {
        VariableWidthBlockBuilder builder = new VariableWidthBlockBuilder(null, selectedPositions.length, data.expectedBytes);
        builder.appendPositions(data.block, selectedPositions, 0, selectedPositions.length);
        return builder.buildValueBlock();
    }

    /// Appends positions of a block after the loops for every number of chunks have run, as they have in a server.
    /// The other benchmarks run one of these loops in a JVM, where the JIT compiler can inline more of it than it
    /// does once all of them are in use.
    @Benchmark
    public VariableWidthBlock appendPositionsAfterEveryChunkCount(EveryChunkCountData data)
    {
        return appendPositions(data.measured, data.measured.nextSelection());
    }

    /// Appends the values at the ids of a dictionary, which are in no order and repeat. The partitioned output does
    /// that for the blocks of a dictionary that it does not keep as one.
    @Benchmark
    public VariableWidthBlock appendDictionaryIds(DictionaryData data)
    {
        return appendDictionaryIds(data, data.nextIds());
    }

    private static VariableWidthBlock appendDictionaryIds(DictionaryData data, int[] ids)
    {
        VariableWidthBlockBuilder builder = new VariableWidthBlockBuilder(null, ids.length, data.expectedBytes);
        builder.appendPositions(data.dictionary, ids, 0, ids.length);
        return builder.buildValueBlock();
    }

    public enum ValueLengths
    {
        SHORT_0_TO_12(0, 12, false),
        MEDIUM_13_TO_32(13, 32, false),
        MIXED_0_TO_64(0, 64, false),
        LONG_100_TO_200(100, 200, false),
        WIDE_0_TO_400(0, 400, false),
        // one value in 20 is ten times as long as it would otherwise be
        SHORT_0_TO_12_SOME_LONG(0, 12, true);

        private final int minLength;
        private final int maxLength;
        private final boolean someLong;

        ValueLengths(int minLength, int maxLength, boolean someLong)
        {
            this.minLength = minLength;
            this.maxLength = maxLength;
            this.someLong = someLong;
        }

        /// Returns values where a null position is a null element.
        Slice[] generate(Random random, int count, int nullPercent)
        {
            return generateValues(random, count, nullPercent, minLength, maxLength, someLong);
        }
    }

    private static Slice[] generateValues(Random random, int count, int nullPercent, int minLength, int maxLength, boolean someLong)
    {
        Slice[] values = new Slice[count];
        for (int i = 0; i < count; i++) {
            if (random.nextInt(100) < nullPercent) {
                continue;
            }
            int length = minLength + random.nextInt(maxLength - minLength + 1);
            if (someLong && random.nextInt(20) == 0) {
                length *= 10;
            }
            byte[] bytes = new byte[length];
            for (int j = 0; j < bytes.length; j++) {
                bytes[j] = (byte) ('a' + random.nextInt(26));
            }
            values[i] = Slices.wrappedBuffer(bytes);
        }
        return values;
    }

    @State(Thread)
    public static class BenchmarkData
    {
        @Param
        private ValueLengths valueLengths = ValueLengths.MIXED_0_TO_64;

        @Param({"0", "10"})
        private int nullPercent;

        // the share of the positions of the block that a call appends: 100 appends all of them, which are adjacent
        @Param("50")
        private int selectedPercent = 50;

        private Slice[] values;
        private VariableWidthBlock block;
        private int expectedBytes;
        private int[][] selections;
        private int selectionIndex;

        public BenchmarkData() {}

        public BenchmarkData(ValueLengths valueLengths, int nullPercent, int selectedPercent)
        {
            this.valueLengths = valueLengths;
            this.nullPercent = nullPercent;
            this.selectedPercent = selectedPercent;
        }

        @Setup
        public void setup()
        {
            Random random = new Random(831);
            setup(random, valueLengths.generate(random, POSITIONS, nullPercent));
        }

        void setup(Random random, Slice[] values)
        {
            this.values = values;
            long totalBytes = 0;
            for (Slice value : values) {
                if (value != null) {
                    totalBytes += value.length();
                }
            }
            expectedBytes = (int) (totalBytes * selectedPercent / 100);

            VariableWidthBlockBuilder builder = new VariableWidthBlockBuilder(null, POSITIONS, (int) totalBytes);
            for (Slice value : values) {
                if (value == null) {
                    builder.appendNull();
                }
                else {
                    builder.writeEntry(value);
                }
            }
            block = builder.buildValueBlock();

            // positions in increasing order, like the positions a filter or a partitioner selects
            int selectedPositions = POSITIONS * selectedPercent / 100;
            selections = new int[SELECTIONS][selectedPositions];
            for (int[] selection : selections) {
                int selected = 0;
                for (int position = 0; selected < selectedPositions; position++) {
                    int remainingPositions = POSITIONS - position;
                    if (random.nextInt(remainingPositions) < selectedPositions - selected) {
                        selection[selected] = position;
                        selected++;
                    }
                }
            }
        }

        VariableWidthBlock block()
        {
            return block;
        }

        int[] nextSelection()
        {
            selectionIndex = (selectionIndex + 1) & (SELECTIONS - 1);
            return selections[selectionIndex];
        }
    }

    @State(Thread)
    public static class EveryChunkCountData
    {
        // the number of chunks that are copied for every value of the block that is measured
        @Param({"1", "2", "4", "8", "12", "16"})
        private int chunks = 16;

        private BenchmarkData[] data;
        private BenchmarkData measured;

        public EveryChunkCountData() {}

        public EveryChunkCountData(int chunks)
        {
            this.chunks = chunks;
        }

        @Setup
        public void setup()
        {
            setupData();
            // every loop in turn, until the JIT compiler has compiled the code with all of them in use
            for (int round = 0; round < 100; round++) {
                for (BenchmarkData blockData : data) {
                    for (int call = 0; call < 200; call++) {
                        appendPositions(blockData, blockData.nextSelection());
                    }
                }
            }
        }

        void setupData()
        {
            Random random = new Random(563);
            data = new BenchmarkData[CHUNK_COUNTS.length];
            for (int i = 0; i < CHUNK_COUNTS.length; i++) {
                // values that take all of their chunks, or all but 12 bytes of them
                int maxLength = 16 * CHUNK_COUNTS[i];
                data[i] = new BenchmarkData();
                data[i].setup(random, generateValues(random, POSITIONS, 0, maxLength - 12, maxLength, false));
                if (CHUNK_COUNTS[i] == chunks) {
                    measured = data[i];
                }
            }
        }
    }

    @State(Thread)
    public static class DictionaryData
    {
        @Param
        private ValueLengths valueLengths = ValueLengths.SHORT_0_TO_12;

        @Param({"64", "1000"})
        private int dictionarySize = 64;

        private Slice[] values;
        private VariableWidthBlock dictionary;
        private int expectedBytes;
        private int[][] ids;
        private int idsIndex;

        public DictionaryData() {}

        public DictionaryData(ValueLengths valueLengths, int dictionarySize)
        {
            this.valueLengths = valueLengths;
            this.dictionarySize = dictionarySize;
        }

        @Setup
        public void setup()
        {
            Random random = new Random(977);
            values = valueLengths.generate(random, dictionarySize, 0);
            long totalBytes = 0;
            VariableWidthBlockBuilder builder = new VariableWidthBlockBuilder(null, dictionarySize, 0);
            for (Slice value : values) {
                builder.writeEntry(value);
                totalBytes += value.length();
            }
            dictionary = builder.buildValueBlock();
            expectedBytes = (int) (totalBytes * DICTIONARY_IDS / dictionarySize);

            ids = new int[SELECTIONS][];
            for (int i = 0; i < SELECTIONS; i++) {
                ids[i] = random.ints(DICTIONARY_IDS, 0, dictionarySize).toArray();
            }
        }

        int[] nextIds()
        {
            idsIndex = (idsIndex + 1) & (SELECTIONS - 1);
            return ids[idsIndex];
        }
    }

    @Test
    public void testAppendPositions()
    {
        for (ValueLengths valueLengths : ValueLengths.values()) {
            for (int nullPercent : new int[] {0, 10}) {
                for (int selectedPercent : new int[] {10, 50, 100}) {
                    BenchmarkData data = new BenchmarkData(valueLengths, nullPercent, selectedPercent);
                    data.setup();
                    assertThat(data.selections[1]).hasSize(POSITIONS * selectedPercent / 100);
                    assertAppended(appendPositions(data), data.values, data.selections[1]);
                    assertAppended(appendPositions(data), data.values, data.selections[2]);
                }
            }
        }

        // every call takes the selection after the one of the call before, and the first one after the last
        BenchmarkData data = new BenchmarkData();
        data.setup();
        for (int call = 1; call <= SELECTIONS + 1; call++) {
            assertThat(data.nextSelection()).isSameAs(data.selections[call % SELECTIONS]);
        }
    }

    @Test
    public void testAppendPositionsAfterEveryChunkCount()
    {
        // the data of the benchmark without its warm-up, which takes many seconds
        for (int chunks : CHUNK_COUNTS) {
            EveryChunkCountData data = new EveryChunkCountData(chunks);
            data.setupData();
            VariableWidthBlock appended = appendPositionsAfterEveryChunkCount(data);
            assertAppended(appended, data.measured.values, data.measured.selections[1]);
            for (int position = 0; position < appended.getPositionCount(); position++) {
                assertThat(appended.getSliceLength(position)).isBetween(16 * chunks - 12, 16 * chunks);
            }
        }
    }

    @Test
    public void testAppendDictionaryIds()
    {
        for (ValueLengths valueLengths : ValueLengths.values()) {
            for (int dictionarySize : new int[] {64, 1000}) {
                DictionaryData data = new DictionaryData(valueLengths, dictionarySize);
                data.setup();
                assertThat(data.ids[1]).hasSize(DICTIONARY_IDS);
                assertAppended(appendDictionaryIds(data), data.values, data.ids[1]);
                assertAppended(appendDictionaryIds(data), data.values, data.ids[2]);
            }
        }

        DictionaryData data = new DictionaryData();
        data.setup();
        for (int call = 1; call <= SELECTIONS + 1; call++) {
            assertThat(data.nextIds()).isSameAs(data.ids[call % SELECTIONS]);
        }
    }

    private static void assertAppended(VariableWidthBlock appended, Slice[] values, int[] positions)
    {
        assertThat(appended.getPositionCount()).isEqualTo(positions.length);
        for (int i = 0; i < positions.length; i++) {
            Slice expected = values[positions[i]];
            assertThat(appended.isNull(i)).isEqualTo(expected == null);
            if (expected != null) {
                assertThat(appended.getSlice(i)).isEqualTo(expected);
            }
        }
    }

    static void main()
            throws Exception
    {
        benchmark(BenchmarkVariableWidthBlockBuilder.class)
                // the forks of JMH need the module that values are copied in chunks with
                .withOptions(optionsBuilder -> optionsBuilder.jvmArgsAppend("--add-modules=jdk.incubator.vector"))
                .run();
    }
}
