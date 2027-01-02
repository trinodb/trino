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

import io.airlift.slice.DynamicSliceOutput;
import io.airlift.slice.Slice;
import it.unimi.dsi.fastutil.ints.IntArrays;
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
import org.openjdk.jmh.annotations.Warmup;

import java.util.List;
import java.util.Optional;
import java.util.Random;
import java.util.concurrent.TimeUnit;
import java.util.stream.IntStream;
import java.util.stream.LongStream;

import static io.trino.jmh.Benchmarks.benchmark;
import static io.trino.spi.type.VarcharType.VARCHAR;

@Fork(2)
@Warmup(iterations = 5, time = 1)
@Measurement(iterations = 5, time = 1)
@OutputTimeUnit(TimeUnit.MICROSECONDS)
@BenchmarkMode(Mode.AverageTime)
public class BenchmarkDictionaryBlockEncoding
{
    private static final int POSITIONS = 8192;

    @Benchmark
    public Block readBlock(Data data)
    {
        return data.blockEncodingSerde.readBlock(data.serializedBlock.getInput());
    }

    @State(Scope.Thread)
    public static class Data
    {
        // the entry sizes are added up only for 4096 entries, smaller dictionaries use the average
        @Param({"16", "256", "4096"})
        public int dictionarySize;

        @Param({"BIGINT", "VARCHAR"})
        public String typeName;

        private final BlockEncodingSerde blockEncodingSerde = new TestingBlockEncodingSerde();
        private Slice serializedBlock;

        @Setup
        public void setup()
        {
            int[] ids = IntStream.range(0, POSITIONS).map(position -> position % dictionarySize).toArray();
            IntArrays.shuffle(ids, new Random(42));

            DynamicSliceOutput output = new DynamicSliceOutput(1024);
            blockEncodingSerde.writeBlock(output, DictionaryBlock.create(POSITIONS, createDictionary(), ids));
            serializedBlock = output.slice();
        }

        private Block createDictionary()
        {
            return switch (typeName) {
                case "BIGINT" -> new LongArrayBlock(dictionarySize, Optional.empty(), LongStream.range(0, dictionarySize).toArray());
                case "VARCHAR" -> {
                    BlockBuilder builder = VARCHAR.createBlockBuilder(null, dictionarySize);
                    for (int i = 0; i < dictionarySize; i++) {
                        VARCHAR.writeString(builder, "value-%04d".formatted(i));
                    }
                    yield builder.build();
                }
                default -> throw new IllegalArgumentException("Unsupported type: " + typeName);
            };
        }
    }

    @Test
    public void test()
    {
        for (String typeName : List.of("BIGINT", "VARCHAR")) {
            Data data = new Data();
            data.dictionarySize = 4096;
            data.typeName = typeName;
            data.setup();
            readBlock(data);
        }
    }

    static {
        // pollute profile
        new BenchmarkDictionaryBlockEncoding().test();
    }

    static void main()
            throws Exception
    {
        benchmark(BenchmarkDictionaryBlockEncoding.class).run();
    }
}
