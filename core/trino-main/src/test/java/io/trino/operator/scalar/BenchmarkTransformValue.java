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

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import io.airlift.slice.Slices;
import io.trino.jmh.Benchmarks;
import io.trino.metadata.ResolvedFunction;
import io.trino.metadata.TestingFunctionResolution;
import io.trino.operator.project.PageProcessor;
import io.trino.spi.Page;
import io.trino.spi.block.Block;
import io.trino.spi.block.MapBlockBuilder;
import io.trino.spi.connector.SourcePage;
import io.trino.spi.type.FunctionType;
import io.trino.spi.type.MapType;
import io.trino.spi.type.Type;
import io.trino.sql.gen.ExpressionCompiler;
import io.trino.sql.ir.Constant;
import io.trino.sql.ir.Expression;
import io.trino.sql.ir.Lambda;
import io.trino.sql.ir.Reference;
import io.trino.sql.planner.Symbol;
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
import org.openjdk.jmh.runner.options.WarmupMode;

import java.util.List;
import java.util.Optional;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.TimeUnit;

import static io.trino.SessionTestUtils.TEST_SESSION;
import static io.trino.memory.context.AggregatedMemoryContext.newSimpleAggregatedMemoryContext;
import static io.trino.spi.function.OperatorType.LESS_THAN;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.BooleanType.BOOLEAN;
import static io.trino.spi.type.DoubleType.DOUBLE;
import static io.trino.spi.type.TypeUtils.writeNativeValue;
import static io.trino.spi.type.VarcharType.VARCHAR;
import static io.trino.sql.analyzer.TypeDescriptorProvider.fromTypes;
import static io.trino.sql.ir.IrExpressions.call;
import static io.trino.testing.TestingConnectorSession.SESSION;
import static io.trino.util.StructuralTestUtil.mapType;

@SuppressWarnings("MethodMayBeStatic")
@State(Scope.Thread)
@OutputTimeUnit(TimeUnit.NANOSECONDS)
@Fork(2)
@Warmup(iterations = 10, time = 500, timeUnit = TimeUnit.MILLISECONDS)
@Measurement(iterations = 10, time = 500, timeUnit = TimeUnit.MILLISECONDS)
@BenchmarkMode(Mode.AverageTime)
public class BenchmarkTransformValue
{
    private static final int POSITIONS = 100_000;
    private static final int NUM_TYPES = 3;

    @Benchmark
    @OperationsPerInvocation(POSITIONS * NUM_TYPES)
    public List<Optional<Page>> benchmark(BenchmarkData data)
    {
        return ImmutableList.copyOf(
                data.getPageProcessor().process(
                        SESSION,
                        newSimpleAggregatedMemoryContext().newLocalMemoryContext(PageProcessor.class.getSimpleName()),
                        SourcePage.create(data.getPage())));
    }

    @SuppressWarnings("FieldMayBeFinal")
    @State(Scope.Thread)
    public static class BenchmarkData
    {
        @Param({"BIGINT", "DOUBLE", "VARCHAR"})
        private String type = "VARCHAR";

        private String name = "transform_values";
        private Page page;
        private PageProcessor pageProcessor;

        @Setup
        public void setup()
        {
            TestingFunctionResolution functionResolution = new TestingFunctionResolution();
            ExpressionCompiler compiler = functionResolution.getExpressionCompiler();
            ImmutableList.Builder<Expression> projectionsBuilder = ImmutableList.builder();
            Type elementType;
            Object compareValue;
            switch (type) {
                case "BIGINT" -> {
                    elementType = BIGINT;
                    compareValue = 0L;
                }
                case "DOUBLE" -> {
                    elementType = DOUBLE;
                    compareValue = 0.0d;
                }
                case "VARCHAR" -> {
                    elementType = VARCHAR;
                    compareValue = Slices.utf8Slice("0");
                }
                default -> throw new UnsupportedOperationException();
            }
            MapType mapType = mapType(elementType, elementType);
            ResolvedFunction resolvedFunction = functionResolution.resolveFunction(
                    name,
                    fromTypes(mapType, new FunctionType(ImmutableList.of(elementType, elementType), BOOLEAN)));
            ResolvedFunction lessThan = functionResolution.resolveOperator(LESS_THAN, ImmutableList.of(elementType, elementType));
            projectionsBuilder.add(call(
                    resolvedFunction,
                    new Reference(mapType, "$col_0"),
                    new Lambda(
                            ImmutableList.of(new Symbol(elementType, "x"), new Symbol(elementType, "y")),
                            call(lessThan,
                                    new Constant(elementType, compareValue),
                                    new Reference(elementType, "y")))));
            Block block = createChannel(POSITIONS, mapType, elementType);

            List<Expression> projections = projectionsBuilder.build();
            pageProcessor = compiler.compilePageProcessor(TEST_SESSION, Optional.empty(), projections, ImmutableMap.of(new Symbol(mapType, "$col_0"), 0)).get();
            page = new Page(block);
        }

        private static Block createChannel(int positionCount, MapType mapType, Type elementType)
        {
            MapBlockBuilder mapBlockBuilder = mapType.createBlockBuilder(null, 1);
            mapBlockBuilder.buildEntry((keyBuilder, valueBuilder) -> {
                Object key;
                Object value;
                for (int position = 0; position < positionCount; position++) {
                    if (elementType.equals(BIGINT)) {
                        key = (long) position;
                        value = ThreadLocalRandom.current().nextLong();
                    }
                    else if (elementType.equals(DOUBLE)) {
                        key = (double) position;
                        value = ThreadLocalRandom.current().nextDouble();
                    }
                    else if (elementType.equals(VARCHAR)) {
                        key = Slices.utf8Slice(Integer.toString(position));
                        value = Slices.utf8Slice(Double.toString(ThreadLocalRandom.current().nextDouble()));
                    }
                    else {
                        throw new UnsupportedOperationException();
                    }
                    // Use position as the key to avoid collision
                    writeNativeValue(elementType, keyBuilder, key);
                    writeNativeValue(elementType, valueBuilder, value);
                }
            });
            return mapBlockBuilder.build();
        }

        public PageProcessor getPageProcessor()
        {
            return pageProcessor;
        }

        public Page getPage()
        {
            return page;
        }
    }

    static void main()
            throws Exception
    {
        // assure the benchmarks are valid before running
        BenchmarkData data = new BenchmarkData();
        data.setup();
        new BenchmarkTransformValue().benchmark(data);

        Benchmarks.benchmark(BenchmarkTransformValue.class, WarmupMode.BULK).run();
    }
}
