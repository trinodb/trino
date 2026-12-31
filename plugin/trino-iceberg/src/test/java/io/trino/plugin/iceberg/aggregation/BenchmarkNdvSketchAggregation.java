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
package io.trino.plugin.iceberg.aggregation;

import io.trino.spi.block.Block;
import io.trino.spi.block.BlockBuilder;
import io.trino.spi.block.VariableWidthBlock;
import io.trino.spi.block.VariableWidthBlockBuilder;
import org.apache.datasketches.hll.HllSketch;
import org.apache.datasketches.theta.CompactThetaSketch;
import org.apache.datasketches.theta.UpdatableThetaSketch;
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

import java.util.Arrays;
import java.util.Random;
import java.util.concurrent.TimeUnit;

import static com.google.common.base.Preconditions.checkState;
import static io.airlift.slice.Slices.utf8Slice;
import static io.trino.jmh.Benchmarks.benchmark;
import static io.trino.spi.type.VarbinaryType.VARBINARY;
import static io.trino.spi.type.VarcharType.VARCHAR;

/**
 * Measures updating and serializing a single NDV sketch, without partial merges or Puffin writes.
 */
@State(Scope.Thread)
@OutputTimeUnit(TimeUnit.MICROSECONDS)
@Fork(2)
@Warmup(iterations = 5, time = 1, timeUnit = TimeUnit.SECONDS)
@Measurement(iterations = 5, time = 1, timeUnit = TimeUnit.SECONDS)
@BenchmarkMode(Mode.AverageTime)
public class BenchmarkNdvSketchAggregation
{
    private static final int POSITIONS = 100_000;

    @Param({"10000", "1000000"})
    private int valueRange;

    private long[] bigints;
    private VariableWidthBlock varchars;

    @Setup
    public void setup()
    {
        Random random = new Random(42);
        bigints = new long[POSITIONS];
        VariableWidthBlockBuilder varcharBuilder = VARCHAR.createBlockBuilder(null, POSITIONS);
        for (int i = 0; i < POSITIONS; i++) {
            int value = random.nextInt(valueRange);
            bigints[i] = value;
            VARCHAR.writeSlice(varcharBuilder, utf8Slice("value-%026d".formatted(value)));
        }
        varchars = varcharBuilder.buildValueBlock();

        long distinctValues = Arrays.stream(bigints).distinct().count();
        verifyEstimate(DataSketchStateSerializer.deserialize(thetaBigint(), 0).getEstimate(), distinctValues);
        verifyEstimate(DataSketchStateSerializer.deserialize(thetaVarchar(), 0).getEstimate(), distinctValues);
        verifyEstimate(HllSketch.heapify(VARBINARY.getSlice(hllBigint(), 0).getBytes()).getEstimate(), distinctValues);
        verifyEstimate(HllSketch.heapify(VARBINARY.getSlice(hllVarchar(), 0).getBytes()).getEstimate(), distinctValues);
    }

    private static void verifyEstimate(double estimate, double distinctValues)
    {
        checkState(Math.abs(estimate - distinctValues) <= distinctValues * 0.05, "Estimate %s is far from %s distinct values", estimate, distinctValues);
    }

    @Benchmark
    public Block thetaBigint()
    {
        DataSketchState state = new TestingDataSketchState();
        for (long value : bigints) {
            IcebergThetaSketchForStats.inputBigint(state, value);
        }
        BlockBuilder out = VARBINARY.createBlockBuilder(null, 1);
        IcebergThetaSketchForStats.output(state, out);
        return out.build();
    }

    @Benchmark
    public Block hllBigint()
    {
        HllSketchState state = new TestingHllSketchState();
        for (long value : bigints) {
            IcebergHllSketchForStats.inputBigint(state, value);
        }
        BlockBuilder out = VARBINARY.createBlockBuilder(null, 1);
        IcebergHllSketchForStats.output(state, out);
        return out.build();
    }

    @Benchmark
    public Block thetaVarchar()
    {
        DataSketchState state = new TestingDataSketchState();
        for (int position = 0; position < POSITIONS; position++) {
            IcebergThetaSketchForStats.inputVarchar(state, varchars, position);
        }
        BlockBuilder out = VARBINARY.createBlockBuilder(null, 1);
        IcebergThetaSketchForStats.output(state, out);
        return out.build();
    }

    @Benchmark
    public Block hllVarchar()
    {
        HllSketchState state = new TestingHllSketchState();
        for (int position = 0; position < POSITIONS; position++) {
            IcebergHllSketchForStats.inputVarchar(state, varchars, position);
        }
        BlockBuilder out = VARBINARY.createBlockBuilder(null, 1);
        IcebergHllSketchForStats.output(state, out);
        return out.build();
    }

    private static class TestingDataSketchState
            implements DataSketchState
    {
        private UpdatableThetaSketch updateSketch;
        private CompactThetaSketch compactSketch;

        @Override
        public UpdatableThetaSketch getUpdateSketch()
        {
            return updateSketch;
        }

        @Override
        public void setUpdateSketch(UpdatableThetaSketch value)
        {
            updateSketch = value;
        }

        @Override
        public CompactThetaSketch getCompactSketch()
        {
            return compactSketch;
        }

        @Override
        public void setCompactSketch(CompactThetaSketch value)
        {
            compactSketch = value;
        }

        @Override
        public long getEstimatedSize()
        {
            return 0;
        }
    }

    private static class TestingHllSketchState
            implements HllSketchState
    {
        private HllSketch sketch;

        @Override
        public HllSketch getSketch()
        {
            return sketch;
        }

        @Override
        public void setSketch(HllSketch value)
        {
            sketch = value;
        }

        @Override
        public long getEstimatedSize()
        {
            return 0;
        }
    }

    static void main()
            throws RunnerException
    {
        benchmark(BenchmarkNdvSketchAggregation.class).run();
    }
}
