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

import io.trino.operator.project.PageProjection;
import io.trino.operator.project.SelectedPositions;
import io.trino.spi.block.Block;
import io.trino.spi.connector.SourcePage;
import io.trino.sql.gen.BenchmarkTiledProjection.BenchmarkExpression;
import io.trino.sql.ir.Expression;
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
import org.openjdk.jmh.annotations.TearDown;
import org.openjdk.jmh.annotations.Warmup;
import org.openjdk.jmh.infra.Blackhole;
import org.openjdk.jmh.runner.RunnerException;

import java.util.Arrays;
import java.util.List;
import java.util.concurrent.TimeUnit;

import static com.google.common.collect.ImmutableList.toImmutableList;
import static io.trino.jmh.Benchmarks.benchmark;
import static io.trino.sql.gen.BenchmarkTiledProjection.createCompiler;
import static io.trino.testing.TestingConnectorSession.SESSION;

/// Measures the first pages of an expression that was not compiled before, including its compilation.
@State(Scope.Thread)
@BenchmarkMode(Mode.SingleShotTime)
@OutputTimeUnit(TimeUnit.MICROSECONDS)
@Fork(20)
@Warmup(iterations = 0)
@Measurement(iterations = 1)
public class BenchmarkTiledProjectionColdStart
{
    private static final int WARMUP_PAGES = 20;

    @Param
    BenchmarkExpression expression;

    @Param({"false", "true"})
    boolean vectorized;

    @Param({"1", "10", "100", "1000"})
    int pageCount;

    /// Whether the JVM has compiled and evaluated other expressions, as a worker that has run queries. Otherwise, one variant
    /// pays for loading the class generator, and the other for the compilation of the tile kernels.
    /// Class caches are off, so a warm worker still generates the class of a function.
    @Param({"true", "false"})
    boolean warmWorker;

    private int warmupRounds = 100;
    private PageFunctionCompiler compiler;
    private Expression projectedExpression;
    private SourcePage page;
    private SelectedPositions selectedPositions;
    private PageProjection projection;
    private Block lastResult;

    @Setup
    public void setup()
    {
        compiler = createCompiler();
        projectedExpression = expression.create();
        page = SourcePage.create(expression.createPage(expression.coldStartNullRate(), false));
        selectedPositions = SelectedPositions.positionsRange(0, page.getPositionCount());
        if (warmWorker) {
            warmUp();
        }
    }

    /// Both variants evaluate the same pages, and never the measured expression. All expressions take part, as the shared code of
    /// a worker does not run a single kernel or type.
    private void warmUp()
    {
        List<SourcePage> pages = Arrays.stream(BenchmarkExpression.values())
                .map(other -> SourcePage.create(other.createPage(other.coldStartNullRate(), false)))
                .collect(toImmutableList());
        for (int round = 0; round < warmupRounds; round++) {
            for (BenchmarkExpression other : BenchmarkExpression.values()) {
                for (boolean vectorized : new boolean[] {false, true}) {
                    PageProjection otherProjection = other.compile(compiler, other.createOther(), vectorized);
                    for (int index = 0; index < WARMUP_PAGES; index++) {
                        lastResult = otherProjection.project(SESSION, pages.get(other.ordinal()), selectedPositions);
                    }
                }
            }
        }
    }

    @Benchmark
    public void projectFirstPages(Blackhole blackhole)
    {
        projection = expression.compile(compiler, projectedExpression, vectorized);
        for (int index = 0; index < pageCount; index++) {
            lastResult = projection.project(SESSION, page, selectedPositions);
            blackhole.consume(lastResult);
        }
    }

    @TearDown
    public void verify()
    {
        expression.verify(projection, projectedExpression, vectorized, page, selectedPositions);
    }

    @Test
    void testBenchmark()
    {
        Blackhole blackhole = new Blackhole("Today's password is swordfish. I understand instantiating Blackholes directly is dangerous.");
        vectorized = true;
        pageCount = 1;
        warmupRounds = 1;
        for (BenchmarkExpression expression : BenchmarkExpression.values()) {
            this.expression = expression;
            // The warm-up evaluates every expression, so it only runs once
            warmWorker = expression.ordinal() == 0;
            setup();
            projectFirstPages(blackhole);
            verify();
        }
    }

    static void main()
            throws RunnerException
    {
        benchmark(BenchmarkTiledProjectionColdStart.class).run();
    }
}
