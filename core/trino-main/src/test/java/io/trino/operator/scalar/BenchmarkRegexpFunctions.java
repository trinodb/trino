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
package io.trino.operator.scalar;

import io.airlift.slice.DynamicSliceOutput;
import io.airlift.slice.Slice;
import io.airlift.slice.SliceOutput;
import io.airlift.slice.Slices;
import io.trino.type.JoniRegexp;
import io.trino.type.Re2JRegexp;
import io.trino.type.RegulatorRegexp;
import org.openjdk.jmh.annotations.Benchmark;
import org.openjdk.jmh.annotations.BenchmarkMode;
import org.openjdk.jmh.annotations.Fork;
import org.openjdk.jmh.annotations.Measurement;
import org.openjdk.jmh.annotations.OutputTimeUnit;
import org.openjdk.jmh.annotations.Param;
import org.openjdk.jmh.annotations.Setup;
import org.openjdk.jmh.annotations.State;
import org.openjdk.jmh.annotations.Warmup;
import org.openjdk.jmh.runner.RunnerException;

import java.util.Random;
import java.util.stream.IntStream;

import static com.google.common.base.Preconditions.checkState;
import static io.trino.jmh.Benchmarks.benchmark;
import static io.trino.operator.scalar.JoniRegexpCasts.joniRegexp;
import static io.trino.operator.scalar.RegulatorRegexpCasts.regulatorRegexp;
import static java.util.concurrent.TimeUnit.NANOSECONDS;
import static org.openjdk.jmh.annotations.Mode.AverageTime;
import static org.openjdk.jmh.annotations.Scope.Thread;

@State(Thread)
@OutputTimeUnit(NANOSECONDS)
@BenchmarkMode(AverageTime)
@Fork(1)
@Warmup(iterations = 10)
@Measurement(iterations = 10)
public class BenchmarkRegexpFunctions
{
    private static final long RANDOM_SEED = 42;

    @Benchmark
    public boolean benchmarkLikeJoni(DotStarAroundData data)
    {
        return JoniRegexpFunctions.regexpLike(data.getSource(), data.getJoniPattern());
    }

    @Benchmark
    public boolean benchmarkLikeRe2J(DotStarAroundData data)
    {
        return Re2JRegexpFunctions.regexpLike(data.getSource(), data.getRe2JPattern());
    }

    @Benchmark
    public boolean benchmarkLikeRegulator(DotStarAroundData data)
    {
        return RegulatorRegexpFunctions.regexpLike(data.getSource(), data.getRegulatorPattern());
    }

    @Benchmark
    public Slice benchmarkReplaceJoni(DotStarAroundData data)
    {
        return JoniRegexpFunctions.regexpReplace(data.getSource(), data.getJoniPattern(), Slices.EMPTY_SLICE);
    }

    @Benchmark
    public Slice benchmarkReplaceRegulator(DotStarAroundData data)
    {
        return RegulatorRegexpFunctions.regexpReplace(data.getSource(), data.getRegulatorPattern(), Slices.EMPTY_SLICE);
    }

    @Benchmark
    public Slice benchmarkReplaceRefererJoni(RefererData data)
    {
        return JoniRegexpFunctions.regexpReplace(data.source, data.joniPattern, data.replacement);
    }

    @Benchmark
    public Slice benchmarkReplaceRefererRegulator(RefererData data)
    {
        return RegulatorRegexpFunctions.regexpReplace(data.source, data.regulatorPattern, data.replacement);
    }

    @Benchmark
    public long benchmarkCountJoni(DotStarAroundData data)
    {
        return JoniRegexpFunctions.regexpCount(data.getSource(), data.getJoniPattern());
    }

    @Benchmark
    public long benchmarkCountRegulator(DotStarAroundData data)
    {
        return RegulatorRegexpFunctions.regexpCount(data.getSource(), data.getRegulatorPattern());
    }

    @Benchmark
    public Slice benchmarkExtractJoni(DotStarAroundData data)
    {
        return JoniRegexpFunctions.regexpExtract(data.getSource(), data.getJoniPattern());
    }

    @Benchmark
    public Slice benchmarkExtractRegulator(DotStarAroundData data)
    {
        return RegulatorRegexpFunctions.regexpExtract(data.getSource(), data.getRegulatorPattern());
    }

    // ClickBench Q29 extracts the host with a capture replacement.
    @State(Thread)
    public static class RefererData
    {
        @Param({"https://www.example.com/products?id=42", "http://example.org/", "https://example.net"})
        private String referer;

        private Slice source;
        private Slice replacement;
        private JoniRegexp joniPattern;
        private RegulatorRegexp regulatorPattern;

        @Setup
        public void setup()
        {
            source = Slices.utf8Slice(referer);
            replacement = Slices.utf8Slice("$1");
            Slice pattern = Slices.utf8Slice("^https?://(?:www\\.)?([^/]+)/.*$");
            joniPattern = joniRegexp(pattern);
            regulatorPattern = regulatorRegexp(pattern);
        }
    }

    @State(Thread)
    public static class DotStarAroundData
    {
        @Param({".*x.*", ".*(x|y).*", "longdotstar", "phone", "literal"})
        private String patternString;

        @Param({"1024", "32768"})
        private int sourceLength;

        private JoniRegexp joniPattern;
        private Re2JRegexp re2JPattern;
        private RegulatorRegexp regulatorPattern;
        private Slice source;

        @Setup
        public void setup()
        {
            SliceOutput sliceOutput = new DynamicSliceOutput(sourceLength);
            Random random = new Random(RANDOM_SEED);
            Slice pattern;
            switch (patternString) {
                case ".*x.*" -> {
                    pattern = Slices.utf8Slice(".*x.*");
                    IntStream.generate(() -> 97).limit(sourceLength).forEach(sliceOutput::appendByte);
                }
                case ".*(x|y).*" -> {
                    pattern = Slices.utf8Slice(".*(x|y).*");
                    IntStream.generate(() -> 97).limit(sourceLength).forEach(sliceOutput::appendByte);
                }
                case "longdotstar" -> {
                    pattern = Slices.utf8Slice(".*coolfunctionname.*");
                    random.ints(97, 123).limit(sourceLength).forEach(sliceOutput::appendByte);
                }
                case "phone" -> {
                    pattern = Slices.utf8Slice("\\d{3}/\\d{3}/\\d{4}");
                    // 47: '/', 48-57: '0'-'9'
                    random.ints(47, 58).limit(sourceLength).forEach(sliceOutput::appendByte);
                }
                case "literal" -> {
                    pattern = Slices.utf8Slice("literal");
                    // 97-122: 'a'-'z'
                    random.ints(97, 123).limit(sourceLength).forEach(sliceOutput::appendByte);
                }
                default -> throw new IllegalArgumentException("pattern: " + patternString + " not supported");
            }

            joniPattern = joniRegexp(pattern);
            re2JPattern = re2JRegexp(pattern);
            regulatorPattern = regulatorRegexp(pattern);
            source = sliceOutput.slice();
            checkState(source.length() == sourceLength, "source.length=%s, sourceLength=%s", source.length(), sourceLength);
        }

        public Slice getSource()
        {
            return source;
        }

        public JoniRegexp getJoniPattern()
        {
            return joniPattern;
        }

        public Re2JRegexp getRe2JPattern()
        {
            return re2JPattern;
        }

        public RegulatorRegexp getRegulatorPattern()
        {
            return regulatorPattern;
        }
    }

    private static Re2JRegexp re2JRegexp(Slice pattern)
    {
        return new Re2JRegexp(Integer.MAX_VALUE, 5, pattern);
    }

    static void main()
            throws RunnerException
    {
        benchmark(BenchmarkRegexpFunctions.class).run();
    }
}
