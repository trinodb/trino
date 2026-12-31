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
import com.google.common.collect.ImmutableSet;
import io.airlift.slice.Slice;
import io.airlift.slice.Slices;
import io.trino.jmh.Benchmarks;
import io.trino.memory.context.LocalMemoryContext;
import io.trino.metadata.FunctionManager;
import io.trino.metadata.Metadata;
import io.trino.metadata.TestingFunctionResolution;
import io.trino.operator.WorkProcessor;
import io.trino.operator.project.PageProcessor;
import io.trino.operator.project.PageProcessorMetrics;
import io.trino.spi.Page;
import io.trino.spi.PageBuilder;
import io.trino.spi.connector.DynamicFilter;
import io.trino.spi.connector.SourcePage;
import io.trino.spi.type.StandardTypes;
import io.trino.spi.type.Type;
import io.trino.spi.type.TypeManager;
import io.trino.sql.gen.columnar.ColumnarFilterCompiler;
import io.trino.sql.ir.Constant;
import io.trino.sql.ir.Expression;
import io.trino.sql.ir.In;
import io.trino.sql.ir.Reference;
import io.trino.sql.planner.Symbol;
import org.junit.jupiter.api.Test;
import org.openjdk.jmh.annotations.Benchmark;
import org.openjdk.jmh.annotations.BenchmarkMode;
import org.openjdk.jmh.annotations.Fork;
import org.openjdk.jmh.annotations.Measurement;
import org.openjdk.jmh.annotations.OutputTimeUnit;
import org.openjdk.jmh.annotations.Param;
import org.openjdk.jmh.annotations.Scope;
import org.openjdk.jmh.annotations.Setup;
import org.openjdk.jmh.annotations.State;
import org.openjdk.jmh.annotations.Warmup;
import org.openjdk.jmh.runner.RunnerException;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalInt;
import java.util.Random;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import java.util.stream.IntStream;

import static com.google.common.collect.ImmutableList.toImmutableList;
import static io.trino.SessionTestUtils.TEST_SESSION;
import static io.trino.SystemSessionProperties.getCharVarcharCoercion;
import static io.trino.memory.context.AggregatedMemoryContext.newSimpleAggregatedMemoryContext;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.DoubleType.DOUBLE;
import static io.trino.spi.type.TypeUtils.writeNativeValue;
import static io.trino.spi.type.VarcharType.VARCHAR;
import static org.assertj.core.api.Assertions.assertThat;
import static org.openjdk.jmh.annotations.Mode.AverageTime;

@State(Scope.Thread)
@OutputTimeUnit(TimeUnit.MICROSECONDS)
@Fork(2)
@Warmup(iterations = 6, time = 500, timeUnit = TimeUnit.MILLISECONDS)
@Measurement(iterations = 6, time = 500, timeUnit = TimeUnit.MILLISECONDS)
@BenchmarkMode(AverageTime)
public class BenchmarkInListGenerator
{
    private static final int PAGE_COUNT = 20;
    private static final int POSITIONS_PER_PAGE = 8192;

    @State(Scope.Thread)
    public static class BenchmarkData
    {
        @Param({"1", "5", "10", "25", "50", "75", "100", "150", "200", "250", "300", "350", "400", "450", "500", "750", "1000", "10000"})
        private int inListCount = 1;

        @Param({StandardTypes.BIGINT, StandardTypes.DOUBLE, StandardTypes.VARCHAR})
        private String type = StandardTypes.BIGINT;

        @Param({"0.0", "0.05", "0.50", "1.0"})
        private double hitRate;

        @Param({"true", "false"})
        public boolean columnarEvaluationEnabled;

        private List<Page> inputPages;
        private PageProcessor processor;

        @Setup
        public void setup()
        {
            Random random = new Random(0);

            Type trinoType = switch (type) {
                case StandardTypes.BIGINT -> BIGINT;
                case StandardTypes.DOUBLE -> DOUBLE;
                case StandardTypes.VARCHAR -> VARCHAR;
                default -> throw new IllegalStateException("Unexpected type: " + type);
            };

            List<Object> inList = new ArrayList<>();
            List<Expression> valueList = new ArrayList<>();
            switch (type) {
                case StandardTypes.BIGINT -> {
                    for (int i = 1; i <= inListCount; i++) {
                        int value = random.nextInt();
                        inList.add((long) value);
                        valueList.add(new Constant(BIGINT, (long) value));
                    }
                }
                case StandardTypes.DOUBLE -> {
                    for (int i = 1; i <= inListCount; i++) {
                        double value = random.nextDouble();
                        inList.add(value);
                        valueList.add(new Constant(DOUBLE, value));
                    }
                }
                case StandardTypes.VARCHAR -> {
                    for (int i = 1; i <= inListCount; i++) {
                        Slice value = Slices.utf8Slice(Long.toString(random.nextLong()));
                        inList.add(value);
                        valueList.add(new Constant(VARCHAR, value));
                    }
                }
                default -> throw new IllegalStateException();
            }

            String colName = "$col_0";
            Reference colRef = new Reference(trinoType, colName);
            Expression project = colRef;

            // distinct pages keep the branch predictor from learning the hit pattern
            Set<Object> inListValues = ImmutableSet.copyOf(inList);
            inputPages = IntStream.range(0, PAGE_COUNT)
                    .mapToObj(_ -> createPage(trinoType, inList, inListValues, random))
                    .collect(toImmutableList());

            Expression filter = new In(colRef, valueList);
            Map<Symbol, Integer> layout = ImmutableMap.of(new Symbol(trinoType, colName), 0);

            TestingFunctionResolution functions = new TestingFunctionResolution();
            FunctionManager functionManager = functions.getPlannerContext().getFunctionManager();
            Metadata metadata = functions.getMetadata();
            TypeManager typeManager = functions.getPlannerContext().getTypeManager();
            processor = new ExpressionCompiler(
                    new PageFunctionCompiler(functionManager, metadata, typeManager, 0),
                    new ColumnarFilterCompiler(functions.getPlannerContext(), 0))
                    .compilePageProcessor(
                            getCharVarcharCoercion(TEST_SESSION),
                            columnarEvaluationEnabled,
                            true,
                            true,
                            false,
                            Optional.of(filter),
                            Optional.empty(),
                            ImmutableList.of(project),
                            layout,
                            Optional.empty(),
                            OptionalInt.empty())
                    .apply(DynamicFilter.EMPTY);
        }

        private Page createPage(Type trinoType, List<Object> inList, Set<Object> inListValues, Random random)
        {
            PageBuilder pageBuilder = new PageBuilder(ImmutableList.of(trinoType));
            for (int i = 0; i < POSITIONS_PER_PAGE; i++) {
                pageBuilder.declarePosition();
                Object value;
                if (random.nextDouble() < hitRate) {
                    value = inList.get(random.nextInt(inList.size()));
                }
                else {
                    value = missValue(inListValues, random);
                }
                writeNativeValue(trinoType, pageBuilder.getBlockBuilder(0), value);
            }
            return pageBuilder.build();
        }

        // misses are values absent from the in list, and BIGINT misses stay within int range
        private Object missValue(Set<Object> inListValues, Random random)
        {
            return switch (type) {
                case StandardTypes.BIGINT -> bigintMissValue(inListValues, random);
                case StandardTypes.DOUBLE -> 1.0 + random.nextDouble();
                case StandardTypes.VARCHAR -> Slices.utf8Slice("miss" + random.nextLong());
                default -> throw new IllegalStateException("Unexpected type: " + type);
            };
        }

        private static long bigintMissValue(Set<Object> inListValues, Random random)
        {
            while (true) {
                long value = random.nextInt();
                if (!inListValues.contains(value)) {
                    return value;
                }
            }
        }
    }

    @Benchmark
    public long benchmark(BenchmarkData data)
    {
        LocalMemoryContext context = newSimpleAggregatedMemoryContext().newLocalMemoryContext(PageProcessor.class.getSimpleName());
        long outputRows = 0;
        for (Page inputPage : data.inputPages) {
            WorkProcessor<Page> workProcessor = data.processor.createWorkProcessor(
                    null,
                    context,
                    new PageProcessorMetrics(),
                    SourcePage.create(inputPage));
            while (workProcessor.process() && !workProcessor.isFinished()) {
                outputRows += workProcessor.getResult().getPositionCount();
            }
        }
        return outputRows;
    }

    @Test
    public void testBenchmarkInListGenerator()
    {
        for (boolean columnarEvaluationEnabled : ImmutableList.of(true, false)) {
            for (String type : ImmutableList.of(StandardTypes.BIGINT, StandardTypes.DOUBLE, StandardTypes.VARCHAR)) {
                for (int inListCount : ImmutableList.of(1, 25)) {
                    for (double hitRate : ImmutableList.of(0.0, 1.0)) {
                        BenchmarkData benchmarkData = new BenchmarkData();
                        benchmarkData.columnarEvaluationEnabled = columnarEvaluationEnabled;
                        benchmarkData.type = type;
                        benchmarkData.hitRate = hitRate;
                        benchmarkData.inListCount = inListCount;
                        benchmarkData.setup();
                        long expectedRows = (long) (hitRate * PAGE_COUNT * POSITIONS_PER_PAGE);
                        assertThat(benchmark(benchmarkData))
                                .as("type %s, in list size %s, hit rate %s, columnar %s", type, inListCount, hitRate, columnarEvaluationEnabled)
                                .isEqualTo(expectedRows);
                    }
                }
            }
        }
    }

    static void main()
            throws RunnerException
    {
        Benchmarks.benchmark(BenchmarkInListGenerator.class).run();
    }
}
