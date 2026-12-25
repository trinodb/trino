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
import io.trino.operator.project.PageProjection;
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
import io.trino.sql.ir.Cast;
import io.trino.sql.ir.Constant;
import io.trino.sql.ir.Expression;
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
import java.util.Optional;
import java.util.Random;
import java.util.concurrent.TimeUnit;

import static io.airlift.slice.Slices.utf8Slice;
import static io.trino.block.ShreddedVariantTesting.shred;
import static io.trino.jmh.Benchmarks.benchmark;
import static io.trino.operator.project.SelectedPositions.positionsRange;
import static io.trino.spi.function.OperatorType.ADD;
import static io.trino.spi.function.OperatorType.MULTIPLY;
import static io.trino.spi.function.OperatorType.SUBSCRIPT;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.DoubleType.DOUBLE;
import static io.trino.spi.type.IntegerType.INTEGER;
import static io.trino.spi.type.RealType.REAL;
import static io.trino.spi.type.VarcharType.VARCHAR;
import static io.trino.spi.type.VariantType.VARIANT;
import static io.trino.sql.ir.IrExpressions.call;
import static io.trino.testing.TestingConnectorSession.SESSION;
import static io.trino.type.CharVarcharCoercion.SQL_STANDARD;

@State(Scope.Thread)
@BenchmarkMode(Mode.AverageTime)
@OutputTimeUnit(TimeUnit.MICROSECONDS)
@Fork(2)
@Warmup(iterations = 5, time = 1)
@Measurement(iterations = 5, time = 1)
public class BenchmarkShreddedVariantProjection
{
    private static final int POSITIONS = 1024;
    private static final List<String> STATUSES = ImmutableList.of("open", "shipped", "returned", "cancelled");
    private static final TestingFunctionResolution FUNCTIONS = new TestingFunctionResolution();

    public enum Projection
    {
        // CAST(v['status'] AS VARCHAR), where the shredded column is a dictionary
        STATUS,
        // CAST(v['a']['b'] AS BIGINT) + 1
        NESTED_ADD,
        // CAST(v['price'] AS DOUBLE) * CAST(v['qty'] AS BIGINT)
        MULTIPLY_FIELDS,
        // v['a']
        VARIANT_FIELD,
    }

    public enum Input
    {
        UNSHREDDED(1, 0),
        SHREDDED(1, 0),
        // These do not affect VARIANT_FIELD, because every root is a shredded object
        SHREDDED_1_PERCENT_UNTYPED(1, 0.01),
        SHREDDED_20_PERCENT_UNTYPED(1, 0.2),
        // The pages alternate between two schemas, which shred the numbers to different types. This only affects the
        // expressions that cast a number.
        ALTERNATING_SCHEMAS(2, 0),
        // The same expression on ordinary columns, which is the target for the shredded inputs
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
    public Projection projection;

    @Param
    public Input input;

    private PageProjection pageProjection;
    private List<SourcePage> pages;
    private int nextPage;

    @Setup
    public void setup()
    {
        Random random = new Random(42);
        pageProjection = FUNCTIONS.getPageFunctionCompiler()
                .compileProjection(
                        createExpression(),
                        ImmutableMap.<Symbol, Integer>builder()
                                .put(new Symbol(VARIANT, "v"), 0)
                                .put(new Symbol(VARCHAR, "status"), 1)
                                .put(new Symbol(BIGINT, "b"), 2)
                                .put(new Symbol(DOUBLE, "price"), 3)
                                .put(new Symbol(BIGINT, "qty"), 4)
                                .put(new Symbol(VARIANT, "a"), 5)
                                .buildOrThrow(),
                        SQL_STANDARD,
                        Optional.empty())
                .get();
        ImmutableList.Builder<SourcePage> pages = ImmutableList.builder();
        for (int schemaIndex = 0; schemaIndex < input.schemaCount; schemaIndex++) {
            pages.add(pageProjection.getInputChannels().getInputChannels(SourcePage.create(createPage(random, schemaIndex == 1))));
        }
        this.pages = pages.build();
    }

    @Benchmark
    public Block project()
    {
        SourcePage page = pages.get(nextPage);
        nextPage = (nextPage + 1) % pages.size();
        return pageProjection.project(SESSION, page, positionsRange(0, POSITIONS));
    }

    private Expression createExpression()
    {
        return switch (projection) {
            case STATUS -> field(VARCHAR, "status");
            case NESTED_ADD -> call(FUNCTIONS.resolveOperator(ADD, ImmutableList.of(BIGINT, BIGINT)), field(BIGINT, "a", "b"), new Constant(BIGINT, 1L));
            case MULTIPLY_FIELDS -> call(FUNCTIONS.resolveOperator(MULTIPLY, ImmutableList.of(DOUBLE, DOUBLE)), field(DOUBLE, "price"), new Cast(field(BIGINT, "qty"), DOUBLE));
            case VARIANT_FIELD -> field(VARIANT, "a");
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

    private Page createPage(Random random, boolean narrow)
    {
        // The fields are ordered by name
        ObjectSchema schema = new ObjectSchema(
                ImmutableList.of(
                        new ObjectSchema.Field(utf8Slice("a"), new ObjectSchema(ImmutableList.of(new ObjectSchema.Field(utf8Slice("b"), new PrimitiveSchema(narrow ? INTEGER : BIGINT, true))), true)),
                        new ObjectSchema.Field(utf8Slice("price"), new PrimitiveSchema(narrow ? REAL : DOUBLE, true)),
                        new ObjectSchema.Field(utf8Slice("qty"), new PrimitiveSchema(narrow ? INTEGER : BIGINT, true)),
                        new ObjectSchema.Field(utf8Slice("status"), new PrimitiveSchema(VARCHAR, true))),
                true);

        List<Variant> values = new ArrayList<>();
        int[] statusIds = new int[POSITIONS];
        for (int position = 0; position < POSITIONS; position++) {
            // The fields of an untyped row do not have the type of the schema, but can be cast to the same type
            boolean untyped = random.nextDouble() < input.untypedFraction;
            statusIds[position] = untyped ? STATUSES.size() : random.nextInt(STATUSES.size());
            values.add(Variant.ofObject(ImmutableMap.of(
                    utf8Slice("a"), Variant.ofObject(ImmutableMap.of(utf8Slice("b"), createInteger(random, narrow ^ untyped))),
                    utf8Slice("price"), (narrow ^ untyped) ? Variant.ofFloat(random.nextFloat()) : Variant.ofDouble(random.nextDouble()),
                    utf8Slice("qty"), createInteger(random, narrow ^ untyped),
                    utf8Slice("status"), untyped ? Variant.ofLong(position) : Variant.ofString(STATUSES.get(statusIds[position])))));
        }
        if (input == Input.UNSHREDDED) {
            VariantBlockBuilder builder = new VariantBlockBuilder(null, POSITIONS);
            values.forEach(builder::writeEntry);
            return new Page(builder.build());
        }

        VariantBlock flat = shred(values, schema, true);
        ObjectNode root = (ObjectNode) flat.getShreddedRoot();
        ObjectNode a = (ObjectNode) root.getFieldNode(0);
        ShreddedVariantNode price = root.getFieldNode(1);
        ShreddedVariantNode qty = root.getFieldNode(2);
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
                                price,
                                qty,
                                new PrimitiveNode(Optional.ofNullable(root.getFieldNode(3).getUntypedValues()), statuses),
                        }),
                Optional.empty());
        return new Page(
                shredded,
                statuses,
                ((PrimitiveNode) a.getFieldNode(0)).getTypedValues(),
                ((PrimitiveNode) price).getTypedValues(),
                ((PrimitiveNode) qty).getTypedValues(),
                shredded.getShreddedObjectFieldBlock(0));
    }

    private static Variant createInteger(Random random, boolean narrow)
    {
        int value = random.nextInt(1_000_000);
        return narrow ? Variant.ofInt(value) : Variant.ofLong(value);
    }

    static void main()
            throws RunnerException
    {
        benchmark(BenchmarkShreddedVariantProjection.class).run();
    }
}
