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
package io.trino.likematcher;

import org.openjdk.jmh.annotations.Benchmark;
import org.openjdk.jmh.annotations.BenchmarkMode;
import org.openjdk.jmh.annotations.Fork;
import org.openjdk.jmh.annotations.Measurement;
import org.openjdk.jmh.annotations.OperationsPerInvocation;
import org.openjdk.jmh.annotations.OutputTimeUnit;
import org.openjdk.jmh.annotations.Param;
import org.openjdk.jmh.annotations.Scope;
import org.openjdk.jmh.annotations.Setup;
import org.openjdk.jmh.annotations.State;
import org.openjdk.jmh.annotations.Warmup;

import java.util.Random;

import static io.trino.jmh.Benchmarks.benchmark;
import static java.nio.charset.StandardCharsets.UTF_8;
import static java.util.concurrent.TimeUnit.MILLISECONDS;
import static java.util.concurrent.TimeUnit.NANOSECONDS;
import static org.openjdk.jmh.annotations.Mode.AverageTime;

/**
 * Compares the vectorized substring search with the scalar FJS search it replaces, on URL-like values
 * where the literal is rare, as in {@code url LIKE '%google%'}.
 */
@State(Scope.Thread)
@OutputTimeUnit(NANOSECONDS)
@BenchmarkMode(AverageTime)
@Fork(2)
@Warmup(iterations = 5, time = 500, timeUnit = MILLISECONDS)
@Measurement(iterations = 10, time = 500, timeUnit = MILLISECONDS)
public class BenchmarkVectorizedSubstringSearch
{
    private static final int VALUE_COUNT = 1024;
    private static final String ALPHABET = "abcdefghijklmnopqrstuvwxyz0123456789/.-_?=&";

    @Param({"16", "64", "256"})
    private int valueLength;

    @Param({"google", "a"})
    private String literal;

    private byte[] input;
    private int[] offsets;
    private byte[] pattern;
    private int[] bmsShifts;
    private int[] kmpShifts;

    @Setup
    public void setup()
    {
        Random random = new Random(42);
        pattern = literal.getBytes(UTF_8);
        input = new byte[VALUE_COUNT * valueLength];
        offsets = new int[VALUE_COUNT];
        for (int value = 0; value < VALUE_COUNT; value++) {
            offsets[value] = value * valueLength;
            for (int i = 0; i < valueLength; i++) {
                input[offsets[value] + i] = (byte) ALPHABET.charAt(random.nextInt(ALPHABET.length()));
            }
            // one value in eight contains the literal
            if (value % 8 == 0 && pattern.length <= valueLength) {
                System.arraycopy(pattern, 0, input, offsets[value] + random.nextInt(valueLength - pattern.length + 1), pattern.length);
            }
        }
        bmsShifts = FjsMatcher.Fjs.computeBmsShifts(pattern);
        kmpShifts = FjsMatcher.Fjs.computeKmpShifts(pattern);
    }

    @Benchmark
    @OperationsPerInvocation(VALUE_COUNT)
    public int vectorized()
    {
        int found = 0;
        for (int offset : offsets) {
            found += VectorizedSubstringSearch.find(input, offset, valueLength, pattern) >= 0 ? 1 : 0;
        }
        return found;
    }

    @Benchmark
    @OperationsPerInvocation(VALUE_COUNT)
    public int scalar()
    {
        int found = 0;
        for (int offset : offsets) {
            found += FjsMatcher.Fjs.find(input, offset, valueLength, pattern, bmsShifts, kmpShifts) >= 0 ? 1 : 0;
        }
        return found;
    }

    static void main()
            throws Exception
    {
        benchmark(BenchmarkVectorizedSubstringSearch.class).run();
    }
}
