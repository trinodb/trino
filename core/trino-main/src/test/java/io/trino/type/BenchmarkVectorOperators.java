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
package io.trino.type;

import io.trino.spi.block.Block;
import io.trino.spi.block.BlockBuilder;
import io.trino.spi.block.ValueBlock;
import io.trino.spi.type.ArrayType;
import io.trino.spi.type.Type;
import io.trino.spi.type.TypeOperators;
import io.trino.spi.type.VectorType;
import org.junit.jupiter.api.Test;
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

import java.lang.invoke.MethodHandle;
import java.util.Random;

import static io.trino.jmh.Benchmarks.benchmark;
import static io.trino.spi.function.InvocationConvention.InvocationArgumentConvention.FLAT;
import static io.trino.spi.function.InvocationConvention.InvocationArgumentConvention.VALUE_BLOCK_POSITION_NOT_NULL;
import static io.trino.spi.function.InvocationConvention.InvocationReturnConvention.FAIL_ON_NULL;
import static io.trino.spi.function.InvocationConvention.InvocationReturnConvention.FLAT_RETURN;
import static io.trino.spi.function.InvocationConvention.InvocationReturnConvention.NULLABLE_RETURN;
import static io.trino.spi.function.InvocationConvention.simpleConvention;
import static io.trino.spi.type.RealType.REAL;
import static java.lang.Float.floatToRawIntBits;
import static java.lang.invoke.MethodType.methodType;
import static java.util.concurrent.TimeUnit.NANOSECONDS;
import static org.assertj.core.api.Assertions.assertThat;

/// Compares `vector(n, real)` with `array(real)` holding the same coordinates.
@State(Scope.Thread)
@OutputTimeUnit(NANOSECONDS)
@Fork(1)
@Warmup(iterations = 5, time = 1)
@Measurement(iterations = 5, time = 1)
@BenchmarkMode(Mode.AverageTime)
public class BenchmarkVectorOperators
{
    private static final int POSITIONS = 1024;
    private static final TypeOperators TYPE_OPERATORS = new TypeOperators();

    @Param({"vector", "array"})
    private String type;

    @Param({"16", "128", "1024"})
    private int dimension;

    private ValueBlock left;
    private ValueBlock right;
    private MethodHandle hash;
    private MethodHandle equal;

    private int flatFixedSize;
    private byte[] fixed;
    private byte[] variable;
    private int[] variableOffsets;
    private MethodHandle writeFlat;
    private MethodHandle flatHash;
    private MethodHandle flatBlockEqual;

    @Setup
    public void setup()
            throws Throwable
    {
        Type valueType = type.equals("vector") ? new VectorType(dimension, REAL) : new ArrayType(REAL);
        Random random = new Random(42);
        BlockBuilder leftBuilder = valueType.createBlockBuilder(null, POSITIONS);
        BlockBuilder rightBuilder = valueType.createBlockBuilder(null, POSITIONS);
        for (int i = 0; i < POSITIONS; i++) {
            Block coordinates = randomCoordinates(random);
            write(valueType, leftBuilder, coordinates);
            // half equal, half differ in the last coordinate
            write(valueType, rightBuilder, random.nextBoolean() ? coordinates : withLastChanged(coordinates));
        }
        left = leftBuilder.buildValueBlock();
        right = rightBuilder.buildValueBlock();

        hash = TYPE_OPERATORS.getHashCodeOperator(valueType, simpleConvention(FAIL_ON_NULL, VALUE_BLOCK_POSITION_NOT_NULL));
        equal = TYPE_OPERATORS.getEqualOperator(valueType, simpleConvention(NULLABLE_RETURN, VALUE_BLOCK_POSITION_NOT_NULL, VALUE_BLOCK_POSITION_NOT_NULL));

        // flat form, as stored in hash tables for GROUP BY, DISTINCT and joins
        flatFixedSize = valueType.getFlatFixedSize();
        fixed = new byte[flatFixedSize * POSITIONS];
        variableOffsets = new int[POSITIONS];
        int variableSize = 0;
        for (int i = 0; i < POSITIONS; i++) {
            variableOffsets[i] = variableSize;
            variableSize += valueType.getFlatVariableWidthSize(left, i);
        }
        variable = new byte[variableSize];
        writeFlat = TYPE_OPERATORS.getReadValueOperator(valueType, simpleConvention(FLAT_RETURN, VALUE_BLOCK_POSITION_NOT_NULL))
                .asType(methodType(void.class, ValueBlock.class, int.class, byte[].class, int.class, byte[].class, int.class));
        flatHash = TYPE_OPERATORS.getHashCodeOperator(valueType, simpleConvention(FAIL_ON_NULL, FLAT));
        flatBlockEqual = TYPE_OPERATORS.getEqualOperator(valueType, simpleConvention(NULLABLE_RETURN, FLAT, VALUE_BLOCK_POSITION_NOT_NULL))
                .asType(methodType(Boolean.class, byte[].class, int.class, byte[].class, int.class, ValueBlock.class, int.class));
        for (int i = 0; i < POSITIONS; i++) {
            writeFlat.invokeExact(left, i, fixed, i * flatFixedSize, variable, variableOffsets[i]);
        }
    }

    @Benchmark
    @OperationsPerInvocation(POSITIONS)
    public long hash()
            throws Throwable
    {
        long result = 0;
        for (int i = 0; i < POSITIONS; i++) {
            result += (long) hash.invoke(left, i);
        }
        return result;
    }

    @Benchmark
    @OperationsPerInvocation(POSITIONS)
    public int equal()
            throws Throwable
    {
        int result = 0;
        for (int i = 0; i < POSITIONS; i++) {
            if ((Boolean) equal.invoke(left, i, right, i)) {
                result++;
            }
        }
        return result;
    }

    @Benchmark
    @OperationsPerInvocation(POSITIONS)
    public byte[] writeFlat()
            throws Throwable
    {
        for (int i = 0; i < POSITIONS; i++) {
            writeFlat.invokeExact(left, i, fixed, i * flatFixedSize, variable, variableOffsets[i]);
        }
        return fixed;
    }

    @Benchmark
    @OperationsPerInvocation(POSITIONS)
    public long flatHash()
            throws Throwable
    {
        long result = 0;
        for (int i = 0; i < POSITIONS; i++) {
            result += (long) flatHash.invokeExact(fixed, i * flatFixedSize, variable, variableOffsets[i]);
        }
        return result;
    }

    @Benchmark
    @OperationsPerInvocation(POSITIONS)
    public int flatBlockEqual()
            throws Throwable
    {
        int result = 0;
        for (int i = 0; i < POSITIONS; i++) {
            if ((Boolean) flatBlockEqual.invokeExact(fixed, i * flatFixedSize, variable, variableOffsets[i], right, i)) {
                result++;
            }
        }
        return result;
    }

    private Block randomCoordinates(Random random)
    {
        BlockBuilder builder = REAL.createBlockBuilder(null, dimension);
        for (int i = 0; i < dimension; i++) {
            REAL.writeInt(builder, floatToRawIntBits(random.nextFloat()));
        }
        return builder.build();
    }

    private Block withLastChanged(Block coordinates)
    {
        BlockBuilder builder = REAL.createBlockBuilder(null, dimension);
        for (int i = 0; i < dimension - 1; i++) {
            REAL.writeFloat(builder, REAL.getFloat(coordinates, i));
        }
        REAL.writeFloat(builder, REAL.getFloat(coordinates, dimension - 1) + 1);
        return builder.build();
    }

    private static void write(Type valueType, BlockBuilder builder, Block coordinates)
    {
        if (valueType instanceof VectorType vectorType) {
            vectorType.writeSlice(builder, vectorType.pack(coordinates));
        }
        else {
            valueType.writeObject(builder, coordinates);
        }
    }

    @Test
    public void verify()
            throws Throwable
    {
        BenchmarkVectorOperators vector = new BenchmarkVectorOperators();
        vector.type = "vector";
        vector.dimension = 128;
        vector.setup();

        BenchmarkVectorOperators array = new BenchmarkVectorOperators();
        array.type = "array";
        array.dimension = 128;
        array.setup();

        assertThat(vector.equal()).isEqualTo(array.equal());
        assertThat(vector.flatBlockEqual()).isEqualTo(vector.equal());
        assertThat(array.flatBlockEqual()).isEqualTo(array.equal());
        assertThat(vector.left.getRetainedSizeInBytes()).isLessThanOrEqualTo(array.left.getRetainedSizeInBytes());
    }

    static void main()
            throws Exception
    {
        benchmark(BenchmarkVectorOperators.class).run();
    }
}
