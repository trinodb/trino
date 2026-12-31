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
import io.airlift.slice.Slice;
import io.trino.metadata.TestingFunctionResolution;
import io.trino.operator.project.PageFilter;
import io.trino.operator.project.SelectedPositions;
import io.trino.simd.SimdSupport;
import io.trino.spi.Page;
import io.trino.spi.block.Block;
import io.trino.spi.block.BlockBuilder;
import io.trino.spi.block.DictionaryBlock;
import io.trino.spi.block.ShreddedVariantNode;
import io.trino.spi.block.ShreddedVariantNode.ObjectNode;
import io.trino.spi.block.ShreddedVariantNode.PrimitiveNode;
import io.trino.spi.block.VariantBlock;
import io.trino.spi.block.VariantBlockBuilder;
import io.trino.spi.block.VariantShreddingSchema.ObjectSchema;
import io.trino.spi.block.VariantShreddingSchema.PrimitiveSchema;
import io.trino.spi.connector.SourcePage;
import io.trino.spi.type.Type;
import io.trino.spi.variant.Variant;
import io.trino.sql.gen.columnar.ColumnarFilterCompiler;
import io.trino.sql.gen.columnar.FilterEvaluator;
import io.trino.sql.gen.columnar.PageFilterEvaluator;
import io.trino.sql.ir.Cast;
import io.trino.sql.ir.Constant;
import io.trino.sql.ir.Expression;
import io.trino.sql.ir.IsNull;
import io.trino.sql.ir.Reference;
import io.trino.sql.planner.Symbol;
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

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Random;
import java.util.concurrent.TimeUnit;
import java.util.function.BiFunction;
import java.util.function.Supplier;

import static io.airlift.slice.Slices.utf8Slice;
import static io.trino.block.ShreddedVariantTesting.shred;
import static io.trino.jmh.Benchmarks.benchmark;
import static io.trino.operator.project.SelectedPositions.positionsRange;
import static io.trino.spi.function.OperatorType.SUBSCRIPT;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.IntegerType.INTEGER;
import static io.trino.spi.type.VarcharType.VARCHAR;
import static io.trino.spi.type.VariantType.VARIANT;
import static io.trino.sql.gen.columnar.FilterEvaluator.createColumnarFilterEvaluator;
import static io.trino.sql.ir.ComparisonOperator.EQUAL;
import static io.trino.sql.ir.ComparisonOperator.LESS_THAN;
import static io.trino.sql.ir.IrExpressions.call;
import static io.trino.sql.ir.IrExpressions.not;
import static io.trino.sql.ir.TestingIr.between;
import static io.trino.sql.ir.TestingIr.comparison;
import static io.trino.testing.TestingConnectorSession.SESSION;
import static io.trino.type.CharVarcharCoercion.SQL_STANDARD;

@State(Scope.Thread)
@BenchmarkMode(Mode.AverageTime)
@OutputTimeUnit(TimeUnit.MICROSECONDS)
@Fork(2)
@Warmup(iterations = 5, time = 1)
@Measurement(iterations = 5, time = 1)
public class BenchmarkShreddedVariantFilter
{
    private static final int POSITIONS = 8192;
    private static final List<String> STATUSES = ImmutableList.of("ok", "slow", "failed", "cancelled");
    private static final TestingFunctionResolution FUNCTIONS = new TestingFunctionResolution();
    private static final Map<Symbol, Integer> LAYOUT = ImmutableMap.of(
            new Symbol(VARIANT, "v"), 0,
            new Symbol(VARCHAR, "status"), 1,
            new Symbol(BIGINT, "latency"), 2,
            new Symbol(INTEGER, "latency"), 2,
            new Symbol(BIGINT, "b"), 3,
            new Symbol(VARCHAR, "err"), 4);

    public enum Filter
    {
        // CAST(v['status'] AS VARCHAR) = 'ok', where the shredded column is a dictionary
        STATUS,
        // CAST(v['latency'] AS BIGINT) BETWEEN 100 AND 500
        LATENCY_RANGE,
        // CAST(v['latency'] AS INTEGER) < 500, where the shredded column is an INTEGER. This is a vectorized filter.
        LATENCY_LIMIT,
        // CAST(v['a']['b'] AS BIGINT) = 42
        NESTED_EQUAL,
        // v['err'] IS NOT NULL
        ERROR_PRESENT,
    }

    public enum Input
    {
        UNSHREDDED(1, 0),
        SHREDDED(1, 0),
        // These do not affect ERROR_PRESENT, because every root is a shredded object
        SHREDDED_1_PERCENT_UNTYPED(1, 0.01),
        SHREDDED_20_PERCENT_UNTYPED(1, 0.2),
        // The pages alternate between two schemas, which shred the numbers to different types. This only affects the filters
        // that cast a number.
        ALTERNATING_SCHEMAS(2, 0),
        // The same filter on ordinary columns, which is the target for the shredded inputs
        NATIVE_COLUMNS(1, 0);

        private final int schemaCount;
        private final double untypedFraction;

        Input(int schemaCount, double untypedFraction)
        {
            this.schemaCount = schemaCount;
            this.untypedFraction = untypedFraction;
        }
    }

    @Param
    public Filter filter;

    @Param
    public Input input;

    private FilterEvaluator filterEvaluator;
    private List<Page> pages;
    private int nextPage;

    @Setup
    public void setup()
    {
        Expression expression = createExpression();
        ColumnarFilterCompiler columnarFilterCompiler = FUNCTIONS.getColumnarFilterCompiler().withVectorizedFilters(SimdSupport.AUTO_DETECTED);
        BiFunction<Expression, Map<Symbol, Integer>, Supplier<PageFilter>> pageFilterCompiler = (rowWiseFilter, layout) ->
                FUNCTIONS.getPageFunctionCompiler().compileFilter(rowWiseFilter, layout, SQL_STANDARD, Optional.empty());
        filterEvaluator = createColumnarFilterEvaluator(SQL_STANDARD, true, Optional.of(expression), LAYOUT, columnarFilterCompiler, pageFilterCompiler, true)
                .map(Supplier::get)
                .orElseGet(() -> new PageFilterEvaluator(pageFilterCompiler.apply(expression, LAYOUT).get()));

        Random random = new Random(42);
        ImmutableList.Builder<Page> pages = ImmutableList.builder();
        for (int schemaIndex = 0; schemaIndex < input.schemaCount; schemaIndex++) {
            Type integerType = filter == Filter.LATENCY_LIMIT ? INTEGER : BIGINT;
            if (schemaIndex == 1) {
                integerType = otherIntegerType(integerType);
            }
            pages.add(createPage(random, integerType));
        }
        this.pages = pages.build();
    }

    @Benchmark
    public SelectedPositions filter()
    {
        Page page = pages.get(nextPage);
        nextPage = (nextPage + 1) % pages.size();
        return filterEvaluator.evaluate(SESSION, positionsRange(0, POSITIONS), SourcePage.create(page)).selectedPositions();
    }

    private Expression createExpression()
    {
        return switch (filter) {
            case STATUS -> comparison(EQUAL, field(VARCHAR, "status"), new Constant(VARCHAR, utf8Slice("ok")));
            case LATENCY_RANGE -> between(field(BIGINT, "latency"), new Constant(BIGINT, 100L), new Constant(BIGINT, 500L));
            case LATENCY_LIMIT -> comparison(LESS_THAN, field(INTEGER, "latency"), new Constant(INTEGER, 500L));
            case NESTED_EQUAL -> comparison(EQUAL, field(BIGINT, "a", "b"), new Constant(BIGINT, 42L));
            case ERROR_PRESENT -> {
                Expression error = input == Input.NATIVE_COLUMNS ? new Reference(VARCHAR, "err") : field(VARIANT, "err");
                yield not(FUNCTIONS.getMetadata(), SQL_STANDARD, new IsNull(error));
            }
        };
    }

    private Expression field(Type type, String... names)
    {
        if (input == Input.NATIVE_COLUMNS) {
            return new Reference(type, names[names.length - 1]);
        }
        Expression field = new Reference(VARIANT, "v");
        for (String name : names) {
            field = call(FUNCTIONS.resolveOperator(SUBSCRIPT, ImmutableList.of(VARIANT, VARCHAR)), field, new Constant(VARCHAR, utf8Slice(name)));
        }
        if (type == VARIANT) {
            return field;
        }
        return new Cast(field, type);
    }

    private Page createPage(Random random, Type integerType)
    {
        PrimitiveSchema integerSchema = new PrimitiveSchema(integerType, true);
        // The fields are ordered by name
        ObjectSchema schema = new ObjectSchema(
                ImmutableList.of(
                        new ObjectSchema.Field(utf8Slice("a"), new ObjectSchema(ImmutableList.of(new ObjectSchema.Field(utf8Slice("b"), integerSchema)), true)),
                        new ObjectSchema.Field(utf8Slice("err"), new PrimitiveSchema(VARCHAR, true)),
                        new ObjectSchema.Field(utf8Slice("latency"), integerSchema),
                        new ObjectSchema.Field(utf8Slice("status"), new PrimitiveSchema(VARCHAR, true))),
                true);

        List<Variant> values = new ArrayList<>();
        int[] statusIds = new int[POSITIONS];
        for (int position = 0; position < POSITIONS; position++) {
            // The fields of an untyped row do not have the type of the schema, but can be cast to the same type
            boolean untyped = random.nextDouble() < input.untypedFraction;
            Type valueType = untyped ? otherIntegerType(integerType) : integerType;
            statusIds[position] = untyped ? STATUSES.size() : random.nextInt(STATUSES.size());
            ImmutableMap.Builder<Slice, Variant> fields = ImmutableMap.<Slice, Variant>builder()
                    .put(utf8Slice("a"), Variant.ofObject(ImmutableMap.of(utf8Slice("b"), createInteger(random.nextInt(100), valueType))))
                    .put(utf8Slice("latency"), createInteger(random.nextInt(1000), valueType))
                    .put(utf8Slice("status"), untyped ? Variant.ofLong(position) : Variant.ofString(STATUSES.get(statusIds[position])));
            if (random.nextInt(100) == 0) {
                fields.put(utf8Slice("err"), Variant.ofString("timeout"));
            }
            values.add(Variant.ofObject(fields.buildOrThrow()));
        }
        if (input == Input.UNSHREDDED) {
            VariantBlockBuilder builder = new VariantBlockBuilder(null, POSITIONS);
            values.forEach(builder::writeEntry);
            return new Page(builder.build());
        }

        VariantBlock flat = shred(values, schema, true);
        ObjectNode root = (ObjectNode) flat.getShreddedRoot();
        ObjectNode a = (ObjectNode) root.getFieldNode(0);
        ShreddedVariantNode error = root.getFieldNode(1);
        ShreddedVariantNode latency = root.getFieldNode(2);
        BlockBuilder dictionary = VARCHAR.createBlockBuilder(null, STATUSES.size() + 1);
        STATUSES.forEach(status -> VARCHAR.writeString(dictionary, status));
        // The typed value of the untyped rows
        dictionary.appendNull();
        Block statuses = DictionaryBlock.create(POSITIONS, dictionary.build(), statusIds);
        // Every row is an object, which the Parquet reader recognizes
        VariantBlock shredded = VariantBlock.createShredded(
                POSITIONS,
                flat.getShreddedMetadata(),
                schema,
                new ObjectNode(
                        POSITIONS,
                        Optional.ofNullable(root.getUntypedValues()),
                        Optional.empty(),
                        new ShreddedVariantNode[] {
                                new ObjectNode(POSITIONS, Optional.ofNullable(a.getUntypedValues()), Optional.empty(), new ShreddedVariantNode[] {a.getFieldNode(0)}),
                                error,
                                latency,
                                new PrimitiveNode(Optional.ofNullable(root.getFieldNode(3).getUntypedValues()), statuses),
                        }),
                Optional.empty());
        return new Page(
                shredded,
                statuses,
                ((PrimitiveNode) latency).getTypedValues(),
                ((PrimitiveNode) a.getFieldNode(0)).getTypedValues(),
                ((PrimitiveNode) error).getTypedValues());
    }

    private static Type otherIntegerType(Type integerType)
    {
        return integerType == INTEGER ? BIGINT : INTEGER;
    }

    private static Variant createInteger(int value, Type integerType)
    {
        return integerType == INTEGER ? Variant.ofInt(value) : Variant.ofLong(value);
    }

    static void main()
            throws RunnerException
    {
        benchmark(BenchmarkShreddedVariantFilter.class).run();
    }
}
