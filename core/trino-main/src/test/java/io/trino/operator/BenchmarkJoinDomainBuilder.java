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
package io.trino.operator;

import io.airlift.units.DataSize;
import io.trino.spi.block.BlockBuilder;
import io.trino.spi.predicate.Domain;
import io.trino.spi.type.LongTimestamp;
import io.trino.spi.type.Type;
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
import org.openjdk.jmh.annotations.Warmup;
import org.openjdk.jmh.runner.RunnerException;

import java.util.Random;
import java.util.concurrent.TimeUnit;

import static io.airlift.slice.Slices.utf8Slice;
import static io.trino.jmh.Benchmarks.benchmark;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.DoubleType.DOUBLE;
import static io.trino.spi.type.TimestampType.TIMESTAMP_PICOS;
import static io.trino.spi.type.VarcharType.VARCHAR;
import static org.assertj.core.api.Assertions.assertThat;

@State(Scope.Thread)
@OutputTimeUnit(TimeUnit.MICROSECONDS)
@Fork(2)
@Warmup(iterations = 10, time = 500, timeUnit = TimeUnit.MILLISECONDS)
@Measurement(iterations = 10, time = 500, timeUnit = TimeUnit.MILLISECONDS)
@BenchmarkMode(Mode.AverageTime)
public class BenchmarkJoinDomainBuilder
{
    @Param({"bigint", "varchar", "double", "timestamp(12)"})
    private String typeName = "bigint";

    @Param({"1000", "50000"})
    private int distinctValues = 1000;

    private JoinDomainBuilder joinDomainBuilder;

    @Setup
    public void setup()
    {
        Type type = switch (typeName) {
            case "bigint" -> BIGINT;
            case "varchar" -> VARCHAR;
            case "double" -> DOUBLE;
            case "timestamp(12)" -> TIMESTAMP_PICOS;
            default -> throw new IllegalArgumentException(typeName);
        };
        joinDomainBuilder = new JoinDomainBuilder(JoinDomainBuilder.Operators.create(type, new TypeOperators()), distinctValues, DataSize.ofBytes(Long.MAX_VALUE), false, () -> {});

        Random random = new Random(42);
        BlockBuilder blockBuilder = type.createBlockBuilder(null, distinctValues);
        for (int i = 0; i < distinctValues; i++) {
            long value = random.nextLong();
            switch (typeName) {
                case "bigint" -> BIGINT.writeLong(blockBuilder, value);
                case "varchar" -> VARCHAR.writeSlice(blockBuilder, utf8Slice("value-" + value));
                case "double" -> DOUBLE.writeDouble(blockBuilder, value);
                case "timestamp(12)" -> TIMESTAMP_PICOS.writeObject(blockBuilder, new LongTimestamp(value, random.nextInt(1_000_000)));
                default -> throw new IllegalArgumentException(typeName);
            }
        }
        joinDomainBuilder.add(blockBuilder.build());
    }

    @Benchmark
    public Domain build()
    {
        return joinDomainBuilder.build();
    }

    @Test
    public void testBenchmark()
    {
        for (String typeName : new String[] {"bigint", "varchar", "double", "timestamp(12)"}) {
            BenchmarkJoinDomainBuilder benchmark = new BenchmarkJoinDomainBuilder();
            benchmark.typeName = typeName;
            benchmark.setup();
            assertThat(benchmark.build().getValues().getDiscreteSet()).hasSize(benchmark.distinctValues);
        }
    }

    static void main()
            throws RunnerException
    {
        benchmark(BenchmarkJoinDomainBuilder.class).run();
    }
}
