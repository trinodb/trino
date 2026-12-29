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
package io.trino.sql.gen;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import io.trino.metadata.TestingFunctionResolution;
import io.trino.operator.project.SelectedPositions;
import io.trino.simd.SimdSupport;
import io.trino.spi.block.BlockBuilder;
import io.trino.spi.connector.SourcePage;
import io.trino.sql.gen.columnar.ColumnarFilterCompiler;
import io.trino.sql.gen.columnar.FilterEvaluator;
import io.trino.sql.ir.Constant;
import io.trino.sql.ir.Expression;
import io.trino.sql.ir.Reference;
import io.trino.sql.planner.Symbol;
import io.trino.type.CharVarcharCoercion;
import io.trino.type.LikePattern;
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

import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Random;
import java.util.concurrent.TimeUnit;

import static io.airlift.slice.Slices.utf8Slice;
import static io.trino.SessionTestUtils.TEST_SESSION;
import static io.trino.SystemSessionProperties.getCharVarcharCoercion;
import static io.trino.jmh.Benchmarks.benchmark;
import static io.trino.spi.type.VarcharType.VARCHAR;
import static io.trino.sql.analyzer.TypeDescriptorProvider.fromTypes;
import static io.trino.sql.ir.IrExpressions.call;
import static io.trino.testing.TestingConnectorSession.SESSION;
import static io.trino.type.LikeFunctions.LIKE_FUNCTION_NAME;
import static io.trino.type.LikePatternType.LIKE_PATTERN;

/**
 * {@code LIKE '%literal%'} over a range of varchar values, with the columnar filter that runs the LIKE matcher for each value
 * and, when vectorized, with the filter that searches the bytes of the whole range.
 */
@State(Scope.Thread)
@OutputTimeUnit(TimeUnit.MILLISECONDS)
@Fork(1)
@Warmup(iterations = 5, time = 1)
@Measurement(iterations = 5, time = 1)
@BenchmarkMode(Mode.AverageTime)
public class BenchmarkVarcharContains
{
    private static final CharVarcharCoercion CHAR_VARCHAR_COERCION = getCharVarcharCoercion(TEST_SESSION);
    private static final TestingFunctionResolution FUNCTION_RESOLUTION = new TestingFunctionResolution();
    private static final ColumnarFilterCompiler COMPILER = FUNCTION_RESOLUTION.getColumnarFilterCompiler();
    private static final String COLUMN = "$col_0";
    private static final int POSITIONS_PER_PAGE = 8192;
    private static final int PAGES = 32;
    // Letters, digits and URL punctuation, without the one byte literal
    private static final String LATIN_TEXT = "etaoinshrdlucmfwypvbgkqjz./-0123456789 ";
    private static final String CYRILLIC_TEXT = "оеаинтсрвлкмдпуяыьгзбчйхжшюцщэфъё ";

    public enum Literal
    {
        DOT_GOOGLE(".google.", LATIN_TEXT),
        GOOGLE("google", LATIN_TEXT),
        ONE_BYTE("x", LATIN_TEXT),
        LONG("/catalog/electronics/smartphones", LATIN_TEXT),
        CYRILLIC("погода", CYRILLIC_TEXT);

        private final String value;
        private final String text;

        Literal(String value, String text)
        {
            this.value = value;
            this.text = text;
        }
    }

    @Param
    Literal literal = Literal.DOT_GOOGLE;

    // The fraction of the values that contain the literal
    @Param({"0.001", "0.1"})
    double matchRate = 0.001;

    // Characters per value
    @Param({"16", "100"})
    int valueLength = 100;

    @Param({"false", "true"})
    boolean vectorized = true;

    private List<SourcePage> pages;
    private FilterEvaluator evaluator;

    @Setup
    public void setup()
    {
        Random random = new Random(42);
        ImmutableList.Builder<SourcePage> pagesBuilder = ImmutableList.builderWithExpectedSize(PAGES);
        for (int page = 0; page < PAGES; page++) {
            BlockBuilder builder = VARCHAR.createBlockBuilder(null, POSITIONS_PER_PAGE);
            for (int position = 0; position < POSITIONS_PER_PAGE; position++) {
                VARCHAR.writeSlice(builder, utf8Slice(randomValue(random)));
            }
            pagesBuilder.add(SourcePage.create(builder.build()));
        }
        pages = pagesBuilder.build();

        Reference reference = new Reference(VARCHAR, COLUMN);
        Constant pattern = new Constant(LIKE_PATTERN, LikePattern.compile("%" + literal.value + "%", Optional.empty()));
        Expression filter = call(FUNCTION_RESOLUTION.resolveFunction(LIKE_FUNCTION_NAME, fromTypes(VARCHAR, LIKE_PATTERN)), reference, pattern);
        Map<Symbol, Integer> layout = ImmutableMap.of(new Symbol(VARCHAR, COLUMN), 0);
        ColumnarFilterCompiler compiler = vectorized ? COMPILER.withVectorizedFilters(SimdSupport.ALL) : COMPILER;
        evaluator = FilterEvaluator.createColumnarFilterEvaluator(CHAR_VARCHAR_COERCION, filter, layout, compiler, true, false).orElseThrow().get();
    }

    private String randomValue(Random random)
    {
        StringBuilder value = new StringBuilder(valueLength);
        for (int i = 0; i < valueLength; i++) {
            value.append(literal.text.charAt(random.nextInt(literal.text.length())));
        }
        if (literal.value.length() <= valueLength && random.nextDouble() < matchRate) {
            int start = random.nextInt(valueLength - literal.value.length() + 1);
            value.replace(start, start + literal.value.length(), literal.value);
        }
        return value.toString();
    }

    @Benchmark
    public long filter()
    {
        long selected = 0;
        for (SourcePage page : pages) {
            selected += evaluator.evaluate(SESSION, SelectedPositions.positionsRange(0, page.getPositionCount()), page).selectedPositions().size();
        }
        return selected;
    }

    static void main()
            throws RunnerException
    {
        benchmark(BenchmarkVarcharContains.class)
                .withOptions(optionsBuilder -> optionsBuilder.jvmArgsAppend("-Xmx4g", "-Xms4g", "--add-modules=jdk.incubator.vector"))
                .run();
    }
}
