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
package io.trino.sql.gen.columnar;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import io.airlift.slice.Slice;
import io.trino.metadata.InternalFunctionBundle;
import io.trino.metadata.TestingFunctionResolution;
import io.trino.operator.TestingSourcePage;
import io.trino.operator.project.PageProjection;
import io.trino.operator.project.SelectedPositions;
import io.trino.simd.SimdSupport;
import io.trino.spi.Page;
import io.trino.spi.block.Block;
import io.trino.spi.block.RunLengthEncodedBlock;
import io.trino.spi.block.ShreddedVariantNode;
import io.trino.spi.block.ShreddedVariantNode.ObjectNode;
import io.trino.spi.block.ShreddedVariantNode.PrimitiveNode;
import io.trino.spi.block.VariantBlock;
import io.trino.spi.block.VariantShreddingSchema;
import io.trino.spi.block.VariantShreddingSchema.ObjectSchema;
import io.trino.spi.block.VariantShreddingSchema.PrimitiveSchema;
import io.trino.spi.connector.SourcePage;
import io.trino.spi.function.ScalarFunction;
import io.trino.spi.function.SqlType;
import io.trino.spi.type.StandardTypes;
import io.trino.spi.variant.Variant;
import io.trino.sql.gen.variant.VariantExpressionTesting.FailingSourcePage;
import io.trino.sql.gen.variant.VariantExpressionTesting.Path;
import io.trino.sql.gen.variant.VariantExpressionTesting.TestingColumn;
import io.trino.sql.ir.Cast;
import io.trino.sql.ir.Constant;
import io.trino.sql.ir.Expression;
import io.trino.sql.ir.In;
import io.trino.sql.ir.IsNull;
import io.trino.sql.ir.Logical;
import io.trino.sql.ir.Reference;
import io.trino.sql.planner.Symbol;
import org.junit.jupiter.api.Test;

import java.math.BigDecimal;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Random;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Supplier;
import java.util.stream.IntStream;

import static com.google.common.collect.ImmutableList.toImmutableList;
import static io.airlift.slice.Slices.utf8Slice;
import static io.trino.block.BlockAssertions.createLongSequenceBlock;
import static io.trino.block.BlockAssertions.createLongsBlock;
import static io.trino.block.BlockAssertions.createStringDictionaryBlock;
import static io.trino.block.ShreddedVariantTesting.assertNotConverted;
import static io.trino.block.ShreddedVariantTesting.randomShreddingSchema;
import static io.trino.block.ShreddedVariantTesting.shred;
import static io.trino.operator.project.SelectedPositions.positionsRange;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.BooleanType.BOOLEAN;
import static io.trino.spi.type.DoubleType.DOUBLE;
import static io.trino.spi.type.IntegerType.INTEGER;
import static io.trino.spi.type.TypeUtils.readNativeValue;
import static io.trino.spi.type.VarbinaryType.VARBINARY;
import static io.trino.spi.type.VarcharType.VARCHAR;
import static io.trino.spi.type.VariantType.VARIANT;
import static io.trino.spi.variant.Metadata.EMPTY_METADATA_SLICE;
import static io.trino.sql.analyzer.TypeDescriptorProvider.fromTypes;
import static io.trino.sql.gen.columnar.FilterEvaluator.createColumnarFilterEvaluator;
import static io.trino.sql.gen.variant.VariantExpressionTesting.columnsWithOneSeven;
import static io.trino.sql.gen.variant.VariantExpressionTesting.describeFailure;
import static io.trino.sql.gen.variant.VariantExpressionTesting.field;
import static io.trino.sql.gen.variant.VariantExpressionTesting.randomColumn;
import static io.trino.sql.gen.variant.VariantExpressionTesting.randomObjectSchema;
import static io.trino.sql.gen.variant.VariantExpressionTesting.randomPath;
import static io.trino.sql.gen.variant.VariantExpressionTesting.toList;
import static io.trino.sql.ir.ComparisonOperator.EQUAL;
import static io.trino.sql.ir.ComparisonOperator.GREATER_THAN_OR_EQUAL;
import static io.trino.sql.ir.ComparisonOperator.LESS_THAN;
import static io.trino.sql.ir.ComparisonOperator.LESS_THAN_OR_EQUAL;
import static io.trino.sql.ir.IrExpressions.call;
import static io.trino.sql.ir.IrExpressions.ifExpression;
import static io.trino.sql.ir.IrUtils.and;
import static io.trino.sql.ir.IrUtils.or;
import static io.trino.sql.ir.TestingIr.between;
import static io.trino.sql.ir.TestingIr.comparison;
import static io.trino.testing.TestingConnectorSession.SESSION;
import static io.trino.type.CharVarcharCoercion.SQL_STANDARD;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

final class TestShreddedVariantFilterEvaluator
{
    private static final TestingFunctionResolution FUNCTIONS = new TestingFunctionResolution(InternalFunctionBundle.builder()
            .scalar(IsSevenFunction.class)
            .build());
    private static final Reference V = new Reference(VARIANT, "v");
    private static final Reference W = new Reference(VARIANT, "w");
    private static final Reference N = new Reference(BIGINT, "n");
    private static final Map<Symbol, Integer> LAYOUT = ImmutableMap.of(Symbol.from(V), 0, Symbol.from(W), 1, Symbol.from(N), 2);

    @Test
    void testShreddedMatchesUnshredded()
    {
        for (int seed = 0; seed < 1000; seed++) {
            try {
                assertShreddedMatchesUnshredded(new Random(seed));
            }
            catch (Throwable e) {
                throw new AssertionError("Failed for seed " + seed, e);
            }
        }
    }

    private static void assertShreddedMatchesUnshredded(Random random)
    {
        VariantShreddingSchema schemaV = randomObjectSchema(random);
        VariantShreddingSchema schemaW = randomObjectSchema(random);
        List<TestingPage> pages = new ArrayList<>();
        for (int pageNumber = 0; pageNumber < 4; pageNumber++) {
            int positionCount = random.nextInt(1, 150);
            TestingColumn v = randomColumn(random, pageNumber > 0 && random.nextInt(4) == 0 ? randomShreddingSchema(random, 2) : schemaV, positionCount);
            TestingColumn w = randomColumn(random, pageNumber > 0 && random.nextInt(4) == 0 ? randomShreddingSchema(random, 2) : schemaW, positionCount);
            Block n = createLongsBlock(random.longs(positionCount, -5, 5).boxed().toList());
            pages.add(new TestingPage(new Page(v.shredded(), w.shredded(), n), new Page(v.unshredded(), w.unshredded(), n)));
        }
        Expression filter = randomFilter(random, schemaV, schemaW, pages.getFirst().unshredded(), 2);

        boolean vectorized = random.nextBoolean();
        boolean filterReorderingEnabled = random.nextBoolean();
        FilterEvaluator evaluator = compile(filter, vectorized, filterReorderingEnabled);
        FilterEvaluator expectedEvaluator = compile(filter, vectorized, filterReorderingEnabled);
        FilterEvaluator rowWiseEvaluator = new PageFilterEvaluator(FUNCTIONS.getPageFunctionCompiler().compileFilter(filter, LAYOUT, SQL_STANDARD, Optional.empty()).get());

        // The evaluators keep state between pages, and each page can come from another file
        for (TestingPage page : pages) {
            int positionCount = page.shredded().getPositionCount();
            int[] allPositions = IntStream.range(0, positionCount).toArray();
            // Many filters fail for some row, so also filter only the rows that do not
            int[] validPositions = IntStream.of(allPositions)
                    .filter(position -> evaluate(rowWiseEvaluator, page.unshredded(), positionsRange(position, 1)).failure().isEmpty())
                    .toArray();
            double rate = random.nextDouble();
            int offset = random.nextInt(positionCount);
            for (SelectedPositions positions : ImmutableList.of(
                    positionsRange(0, positionCount),
                    positionsRange(offset, random.nextInt(positionCount - offset) + 1),
                    toList(validPositions),
                    toList(IntStream.of(validPositions).filter(_ -> random.nextDouble() < rate).toArray()),
                    toList(IntStream.of(allPositions).filter(_ -> random.nextInt(10) == 0).toArray()))) {
                Outcome expected = evaluate(expectedEvaluator, page.unshredded(), positions);
                assertThat(evaluate(evaluator, page.shredded(), positions)).describedAs("%s", filter).isEqualTo(expected);

                // Evaluating one term at a time can fail for another row, but not select another one
                Outcome rowWise = evaluate(rowWiseEvaluator, page.unshredded(), positions);
                if (rowWise.failure().isEmpty()) {
                    assertThat(expected).isEqualTo(rowWise);
                }
            }
        }
    }

    private record TestingPage(Page shredded, Page unshredded) {}

    private static Expression randomFilter(Random random, VariantShreddingSchema schemaV, VariantShreddingSchema schemaW, Page page, int maxDepth)
    {
        if (maxDepth > 0 && random.nextInt(3) != 0) {
            List<Expression> terms = IntStream.range(0, random.nextInt(2, 5))
                    .mapToObj(_ -> randomFilter(random, schemaV, schemaW, page, maxDepth - 1))
                    .collect(toImmutableList());
            Logical logical = new Logical(random.nextBoolean() ? Logical.Operator.AND : Logical.Operator.OR, terms);
            return random.nextInt(4) == 0 ? not(logical) : logical;
        }

        Path path = random.nextInt(4) == 0 ? randomPath(random, W, schemaW) : randomPath(random, V, schemaV);
        Cast cast = new Cast(path.expression(), path.castType());
        Expression term = switch (random.nextInt(10)) {
            case 0 -> comparison(LESS_THAN, N, new Constant(BIGINT, (long) random.nextInt(-5, 5)));
            case 1 -> new IsNull(path.expression());
            case 2 -> call(FUNCTIONS.resolveFunction("variant_is_null", fromTypes(VARIANT)), path.expression());
            case 3 -> {
                Constant constant = randomConstant(random, path.expression(), page);
                yield random.nextBoolean() ? comparison(EQUAL, path.expression(), constant) : comparison(EQUAL, constant, path.expression());
            }
            case 4 -> new In(cast, ImmutableList.of(randomConstant(random, cast, page), randomConstant(random, cast, page)));
            case 5, 6, 7 -> {
                if (!cast.type().isOrderable()) {
                    yield new IsNull(cast);
                }
                Constant low = randomConstant(random, cast, page);
                Constant high = randomConstant(random, cast, page);
                yield switch (random.nextInt(4)) {
                    case 0 -> between(cast, low, high);
                    case 1 -> comparison(LESS_THAN, cast, high);
                    case 2 -> and(comparison(GREATER_THAN_OR_EQUAL, cast, low), comparison(LESS_THAN, N, new Constant(BIGINT, 3L)), comparison(LESS_THAN_OR_EQUAL, cast, high));
                    default -> and(comparison(LESS_THAN, cast, high), randomFilter(random, schemaV, schemaW, page, 0), comparison(GREATER_THAN_OR_EQUAL, cast, low));
                };
            }
            default -> comparison(EQUAL, cast, randomConstant(random, cast, page));
        };
        return random.nextInt(4) == 0 ? not(term) : term;
    }

    /// Returns a value of the expression for some row of the page.
    private static Constant randomConstant(Random random, Expression expression, Page page)
    {
        PageProjection projection = FUNCTIONS.getPageFunctionCompiler().compileProjection(expression, LAYOUT, SQL_STANDARD, Optional.empty(), false).get();
        for (int attempt = 0; attempt < 20; attempt++) {
            try {
                SourcePage input = projection.getInputChannels().getInputChannels(SourcePage.create(page));
                Block result = projection.project(SESSION, input, positionsRange(random.nextInt(page.getPositionCount()), 1));
                if (!result.isNull(0)) {
                    return new Constant(expression.type(), readNativeValue(expression.type(), result, 0));
                }
            }
            catch (RuntimeException _) {
                // The expression fails for this row
            }
        }
        return new Constant(expression.type(), null);
    }

    private static Expression not(Expression expression)
    {
        return call(FUNCTIONS.resolveFunction("$not", fromTypes(BOOLEAN)), expression);
    }

    @Test
    void testFiltersShreddedColumns()
    {
        ObjectSchema schema = new ObjectSchema(
                ImmutableList.of(
                        new ObjectSchema.Field(utf8Slice("a"), new PrimitiveSchema(BIGINT, true)),
                        new ObjectSchema.Field(utf8Slice("b"), new PrimitiveSchema(VARCHAR, true)),
                        new ObjectSchema.Field(utf8Slice("c"), new PrimitiveSchema(INTEGER, true))),
                true);
        VariantBlock shredded = shred(
                IntStream.range(0, 100)
                        .mapToObj(position -> Variant.ofObject(ImmutableMap.of(
                                utf8Slice("a"), Variant.ofLong(position),
                                utf8Slice("b"), Variant.ofString("value"),
                                utf8Slice("c"), Variant.ofInt(position))))
                        .collect(toImmutableList()),
                schema,
                true);
        ObjectNode root = (ObjectNode) shredded.getShreddedRoot();
        VariantBlock block = VariantBlock.createShredded(
                100,
                shredded.getShreddedMetadata(),
                schema,
                new ObjectNode(100, null, null, new ShreddedVariantNode[] {root.getFieldNode(0), new PrimitiveNode(null, createStringDictionaryBlock(0, 100, 10)), root.getFieldNode(2)}),
                Optional.empty());
        Block n = createLongSequenceBlock(0, 100);
        Page page = new Page(block, block, n);

        // Both bounds of a range are one filter
        Expression a = new Cast(field(V, "a"), BIGINT);
        Constant low = new Constant(BIGINT, 10L);
        Constant high = new Constant(BIGINT, 12L);
        assertColumnar(between(a, low, high), page, 1, 10, 11, 12);
        assertColumnar(and(comparison(LESS_THAN_OR_EQUAL, a, high), comparison(GREATER_THAN_OR_EQUAL, a, low)), page, 1, 10, 11, 12);
        assertColumnar(and(comparison(LESS_THAN_OR_EQUAL, a, high), comparison(LESS_THAN, N, high), comparison(GREATER_THAN_OR_EQUAL, a, low)), page, 1, 10, 11);

        // A column with a narrower integer type is filtered without widening it, unless a constant does not fit
        Expression c = new Cast(field(V, "c"), BIGINT);
        assertColumnar(between(c, low, high), page, 1, 10, 11, 12);
        assertColumnar(and(comparison(GREATER_THAN_OR_EQUAL, c, low), comparison(LESS_THAN, c, high)), page, 1, 10, 11);
        assertColumnar(new In(c, ImmutableList.of(low, high)), page, 1, 10, 12);
        assertThat(evaluate(compile(between(c, new Constant(BIGINT, 98L), new Constant(BIGINT, 1L << 40)), false, true), page, positionsRange(0, 100)).positions()).containsExactly(98, 99);

        // A cast of a column to a narrower type still fails
        Expression narrowed = ifExpression(comparison(EQUAL, a, low), comparison(EQUAL, new Cast(N, INTEGER), new Constant(INTEGER, 10L)));
        assertThat(evaluate(compile(narrowed, false, true), page, positionsRange(0, 100)).positions()).containsExactly(10);
        Page outOfRange = new Page(block, block, RunLengthEncodedBlock.create(BIGINT, 1L << 40, 100));
        assertThat(evaluate(compile(narrowed, false, true), outOfRange, positionsRange(0, 100)).failure()).isPresent();

        assertColumnar(comparison(EQUAL, field(V, "c"), new Constant(VARIANT, Variant.ofLong(10))), page, 1, 10);
        assertColumnar(and(not(new IsNull(field(V, "c"))), comparison(EQUAL, N, low)), page, 1, 10);

        // Equal constants with different types are not interchangeable, because only an integer can be compared with the BIGINT column
        Expression equalToInteger = comparison(EQUAL, field(V, "a"), new Constant(VARIANT, Variant.ofInt(10)));
        Expression equalToDecimal = comparison(EQUAL, field(V, "a"), new Constant(VARIANT, Variant.ofDecimal(new BigDecimal("10.0"))));
        assertColumnar(or(equalToInteger, equalToDecimal), page, 2, 10);
        assertColumnar(or(equalToDecimal, equalToInteger), page, 2, 10);

        // A variant without a value is a Variant null, which is not equal to the constant, rather than a SQL null
        VariantBlock integers = VariantBlock.createShredded(
                2,
                RunLengthEncodedBlock.create(VARBINARY, EMPTY_METADATA_SLICE, 2),
                new PrimitiveSchema(BIGINT, true),
                new PrimitiveNode(null, createLongsBlock(1L, null)),
                Optional.empty());
        Expression integer = new Cast(V, BIGINT);
        Expression notOne = and(
                not(comparison(EQUAL, V, new Constant(VARIANT, Variant.ofLong(1)))),
                or(new IsNull(integer), comparison(LESS_THAN, integer, high)));
        assertThat(evaluate(compile(notOne, false, true), new Page(integers, integers, createLongSequenceBlock(0, 2)), positionsRange(0, 2)).positions()).containsExactly(1);

        // Row-wise terms are normally evaluated together, but that would only load the first variant for all rows
        assertColumnar(and(comparison(EQUAL, a, N), comparison(EQUAL, new Cast(field(W, "a"), BIGINT), N), comparison(EQUAL, N, low)), page, 2, 10);

        // The fields of a non-deterministic term are not used, so it is kept apart
        Expression random = comparison(LESS_THAN, call(FUNCTIONS.resolveFunction("random", ImmutableList.of())), new Constant(DOUBLE, 2.0));
        assertColumnar(and(comparison(EQUAL, a, N), random, comparison(EQUAL, N, low)), page, 1, 10);

        // A dictionary is filtered once for each entry
        Expression isSeven = call(FUNCTIONS.resolveFunction("is_seven", fromTypes(VARCHAR)), new Cast(field(V, "b"), VARCHAR));
        IsSevenFunction.CALLS.set(0);
        assertThat(evaluate(compile(isSeven, false, true), page, positionsRange(0, 100)).positions()).containsExactly(7, 17, 27, 37, 47, 57, 67, 77, 87, 97);
        assertThat(IsSevenFunction.CALLS).hasValue(10);

        // A variant is only loaded for the rows that the earlier terms select
        TestingSourcePage sourcePage = new TestingSourcePage(100, block, block, n);
        Expression filter = and(comparison(LESS_THAN, a, new Constant(BIGINT, 0L)), comparison(EQUAL, new Cast(field(W, "a"), BIGINT), low));
        assertThat(compile(filter, false, true).evaluate(SESSION, positionsRange(0, 100), sourcePage).selectedPositions().isEmpty()).isTrue();
        assertThat(sourcePage.wasLoaded(0)).isTrue();
        assertThat(sourcePage.wasLoaded(1)).isFalse();

        assertNotConverted(block);
    }

    @Test
    void testLoadFailure()
    {
        // Only the row with 7 needs the other column
        Expression filter = new IsNull(ifExpression(comparison(EQUAL, new Cast(field(V, "a"), BIGINT), new Constant(BIGINT, 7L)), N));
        for (Block v : columnsWithOneSeven()) {
            FilterEvaluator evaluator = compile(filter, false, true);
            FailingSourcePage page = new FailingSourcePage(2, 10, v, null, createLongSequenceBlock(0, 10));
            assertThatThrownBy(() -> evaluator.evaluate(SESSION, positionsRange(0, 10), page))
                    .hasMessage("Failed to load column");
            // The original filter is not evaluated after the failure
            assertThat(page.loads()).isEqualTo(1);
        }
    }

    /// @param columnarFilterCount the number of filters that are created for the shredded columns of the page
    private static void assertColumnar(Expression filter, Page page, int columnarFilterCount, Integer... selectedPositions)
    {
        List<Expression> rowWiseFilters = new ArrayList<>();
        ColumnarFilterCompiler compiler = FUNCTIONS.getColumnarFilterCompiler(100);
        FilterEvaluator evaluator = createColumnarFilterEvaluator(
                SQL_STANDARD,
                true,
                Optional.of(filter),
                LAYOUT,
                compiler,
                (expression, layout) -> {
                    rowWiseFilters.add(expression);
                    return FUNCTIONS.getPageFunctionCompiler().compileFilter(expression, layout, SQL_STANDARD, Optional.empty());
                },
                true).orElseThrow().get();
        rowWiseFilters.clear();
        long compiled = compiler.getFilterCache().getRequestCount();
        assertThat(evaluate(evaluator, page, positionsRange(0, page.getPositionCount())).positions()).containsExactly(selectedPositions);
        assertThat(compiler.getFilterCache().getRequestCount()).isEqualTo(compiled + columnarFilterCount);
        assertThat(rowWiseFilters).isEmpty();
    }

    @ScalarFunction("is_seven")
    public static final class IsSevenFunction
    {
        private static final AtomicInteger CALLS = new AtomicInteger();

        private IsSevenFunction() {}

        @SqlType(StandardTypes.BOOLEAN)
        public static boolean isSeven(@SqlType(StandardTypes.VARCHAR) Slice value)
        {
            CALLS.incrementAndGet();
            return value.toStringUtf8().equals("7");
        }
    }

    private static FilterEvaluator compile(Expression filter, boolean vectorized, boolean filterReorderingEnabled)
    {
        ColumnarFilterCompiler compiler = FUNCTIONS.getColumnarFilterCompiler();
        return createColumnarFilterEvaluator(
                SQL_STANDARD,
                true,
                Optional.of(filter),
                LAYOUT,
                vectorized ? compiler.withVectorizedFilters(SimdSupport.ALL) : compiler,
                (expression, layout) -> FUNCTIONS.getPageFunctionCompiler().compileFilter(expression, layout, SQL_STANDARD, Optional.empty()),
                filterReorderingEnabled)
                .map(Supplier::get)
                .orElseGet(() -> new PageFilterEvaluator(FUNCTIONS.getPageFunctionCompiler().compileFilter(filter, LAYOUT, SQL_STANDARD, Optional.empty()).get()));
    }

    /// The selected positions of an evaluation, or the error it failed with.
    private record Outcome(List<Integer> positions, Optional<String> failure) {}

    private static Outcome evaluate(FilterEvaluator evaluator, Page page, SelectedPositions activePositions)
    {
        try {
            SelectedPositions selected = evaluator.evaluate(SESSION, activePositions, SourcePage.create(page)).selectedPositions();
            return new Outcome(IntStream.range(0, selected.size()).map(selected::position).boxed().collect(toImmutableList()), Optional.empty());
        }
        catch (RuntimeException e) {
            return new Outcome(ImmutableList.of(), Optional.of(describeFailure(e)));
        }
    }
}
