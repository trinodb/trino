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
import io.trino.operator.project.PageFilter;
import io.trino.operator.project.PageProjection;
import io.trino.operator.project.SelectedPositions;
import io.trino.spi.Page;
import io.trino.spi.block.Block;
import io.trino.spi.block.BlockBuilder;
import io.trino.spi.block.RowBlock;
import io.trino.spi.connector.SourcePage;
import io.trino.spi.type.RowType;
import io.trino.sql.ir.Constant;
import io.trino.sql.ir.Expression;
import io.trino.sql.ir.FieldReference;
import io.trino.sql.ir.IsNull;
import io.trino.sql.ir.Reference;
import io.trino.sql.planner.Symbol;
import org.openjdk.jmh.annotations.Benchmark;
import org.openjdk.jmh.annotations.BenchmarkMode;
import org.openjdk.jmh.annotations.Fork;
import org.openjdk.jmh.annotations.Measurement;
import org.openjdk.jmh.annotations.Mode;
import org.openjdk.jmh.annotations.OutputTimeUnit;
import org.openjdk.jmh.annotations.Scope;
import org.openjdk.jmh.annotations.Setup;
import org.openjdk.jmh.annotations.State;
import org.openjdk.jmh.annotations.Warmup;
import org.openjdk.jmh.profile.GCProfiler;
import org.openjdk.jmh.runner.RunnerException;

import java.util.Map;
import java.util.Optional;
import java.util.concurrent.TimeUnit;

import static io.airlift.slice.Slices.utf8Slice;
import static io.trino.jmh.Benchmarks.benchmark;
import static io.trino.spi.function.OperatorType.ADD;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.VarcharType.VARCHAR;
import static io.trino.sql.ir.ComparisonOperator.EQUAL;
import static io.trino.sql.ir.ComparisonOperator.GREATER_THAN;
import static io.trino.sql.ir.IrExpressions.call;
import static io.trino.sql.ir.TestingIr.comparison;
import static io.trino.testing.TestingConnectorSession.SESSION;
import static io.trino.type.CharVarcharCoercion.SQL_STANDARD;

@State(Scope.Thread)
@BenchmarkMode(Mode.AverageTime)
@OutputTimeUnit(TimeUnit.MICROSECONDS)
@Fork(2)
@Warmup(iterations = 5, time = 1)
@Measurement(iterations = 5, time = 1)
public class BenchmarkFieldReference
{
    private static final int POSITIONS = 1024;

    private PageFilter depth1VarcharFilter;
    private PageFilter depth3VarcharFilter;
    private PageFilter depth3BigintFilter;
    private PageFilter depth3IsNullFilter;
    private PageProjection depth3BigintAddProjection;

    private SourcePage depth1Input;
    private SourcePage depth3Input;

    @Setup
    public void setup()
    {
        TestingFunctionResolution resolution = new TestingFunctionResolution();
        PageFunctionCompiler compiler = resolution.getPageFunctionCompiler();

        RowType level1Type = RowType.anonymous(ImmutableList.of(VARCHAR, BIGINT));
        RowType level2Type = RowType.anonymous(ImmutableList.of(level1Type));
        RowType level3Type = RowType.anonymous(ImmutableList.of(level2Type));

        Map<Symbol, Integer> depth1Layout = ImmutableMap.of(new Symbol(level1Type, "r"), 0);
        Map<Symbol, Integer> depth3Layout = ImmutableMap.of(new Symbol(level3Type, "r"), 0);

        FieldReference depth1String = new FieldReference(new Reference(level1Type, "r"), 0);
        FieldReference depth3Row = new FieldReference(new FieldReference(new Reference(level3Type, "r"), 0), 0);
        FieldReference depth3String = new FieldReference(depth3Row, 0);
        FieldReference depth3Number = new FieldReference(depth3Row, 1);

        depth1VarcharFilter = compiler.compileFilter(
                comparison(EQUAL, depth1String, new Constant(VARCHAR, utf8Slice("target"))),
                depth1Layout,
                SQL_STANDARD,
                Optional.empty()).get();
        depth3VarcharFilter = compiler.compileFilter(
                comparison(EQUAL, depth3String, new Constant(VARCHAR, utf8Slice("target"))),
                depth3Layout,
                SQL_STANDARD,
                Optional.empty()).get();
        depth3BigintFilter = compiler.compileFilter(
                comparison(GREATER_THAN, depth3Number, new Constant(BIGINT, 500L)),
                depth3Layout,
                SQL_STANDARD,
                Optional.empty()).get();
        depth3IsNullFilter = compiler.compileFilter(
                new IsNull(depth3String),
                depth3Layout,
                SQL_STANDARD,
                Optional.empty()).get();
        Expression depth3Add = call(
                resolution.resolveOperator(ADD, ImmutableList.of(BIGINT, BIGINT)),
                depth3Number,
                new Constant(BIGINT, 1L));
        depth3BigintAddProjection = compiler.compileProjection(depth3Add, depth3Layout, SQL_STANDARD, Optional.empty()).get();

        BlockBuilder stringBuilder = VARCHAR.createBlockBuilder(null, POSITIONS);
        BlockBuilder numberBuilder = BIGINT.createFixedSizeBlockBuilder(POSITIONS);
        for (int i = 0; i < POSITIONS; i++) {
            if (i % 16 == 0) {
                stringBuilder.appendNull();
                numberBuilder.appendNull();
            }
            else {
                VARCHAR.writeSlice(stringBuilder, utf8Slice(i % 10 == 0 ? "target" : "value_" + i));
                BIGINT.writeLong(numberBuilder, i);
            }
        }
        RowBlock level1Block = RowBlock.fromFieldBlocks(POSITIONS, new Block[] {stringBuilder.build(), numberBuilder.build()});
        RowBlock level2Block = RowBlock.fromFieldBlocks(POSITIONS, new Block[] {level1Block});
        RowBlock level3Block = RowBlock.fromFieldBlocks(POSITIONS, new Block[] {level2Block});

        depth1Input = depth1VarcharFilter.getInputChannels().getInputChannels(SourcePage.create(new Page(level1Block)));
        depth3Input = depth3VarcharFilter.getInputChannels().getInputChannels(SourcePage.create(new Page(level3Block)));
    }

    @Benchmark
    public SelectedPositions filterDepth1Varchar()
    {
        return depth1VarcharFilter.filter(SESSION, depth1Input);
    }

    @Benchmark
    public SelectedPositions filterDepth3Varchar()
    {
        return depth3VarcharFilter.filter(SESSION, depth3Input);
    }

    @Benchmark
    public SelectedPositions filterDepth3Bigint()
    {
        return depth3BigintFilter.filter(SESSION, depth3Input);
    }

    @Benchmark
    public SelectedPositions filterDepth3IsNull()
    {
        return depth3IsNullFilter.filter(SESSION, depth3Input);
    }

    @Benchmark
    public Block projectDepth3BigintAdd()
    {
        return depth3BigintAddProjection.project(SESSION, depth3Input, SelectedPositions.positionsRange(0, POSITIONS));
    }

    static void main()
            throws RunnerException
    {
        benchmark(BenchmarkFieldReference.class)
                .withOptions(options -> options.addProfiler(GCProfiler.class))
                .run();
    }
}
