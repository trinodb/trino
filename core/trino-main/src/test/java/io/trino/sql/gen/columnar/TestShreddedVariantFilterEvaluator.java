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

import com.google.common.collect.HashMultimap;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.SetMultimap;
import com.google.common.primitives.Ints;
import io.airlift.slice.Slice;
import io.trino.metadata.InternalFunctionBundle;
import io.trino.metadata.TestingFunctionResolution;
import io.trino.operator.TestingSourcePage;
import io.trino.operator.project.PageFilter;
import io.trino.operator.project.PageProjection;
import io.trino.operator.project.SelectedPositions;
import io.trino.simd.SimdSupport;
import io.trino.spi.Page;
import io.trino.spi.block.Block;
import io.trino.spi.block.DictionaryBlock;
import io.trino.spi.block.RunLengthEncodedBlock;
import io.trino.spi.block.ShreddedVariantNode;
import io.trino.spi.block.ShreddedVariantNode.ObjectNode;
import io.trino.spi.block.ShreddedVariantNode.PrimitiveNode;
import io.trino.spi.block.VariantBlock;
import io.trino.spi.block.VariantShreddingSchema;
import io.trino.spi.block.VariantShreddingSchema.ObjectSchema;
import io.trino.spi.block.VariantShreddingSchema.PrimitiveSchema;
import io.trino.spi.block.VariantShreddingSchema.UntypedSchema;
import io.trino.spi.connector.SourcePage;
import io.trino.spi.function.ScalarFunction;
import io.trino.spi.function.SqlType;
import io.trino.spi.type.StandardTypes;
import io.trino.spi.variant.Variant;
import io.trino.sql.gen.PageFunctionCompiler;
import io.trino.sql.gen.variant.VariantExpressionTesting.FailingSourcePage;
import io.trino.sql.gen.variant.VariantExpressionTesting.Path;
import io.trino.sql.gen.variant.VariantExpressionTesting.TestingColumn;
import io.trino.sql.ir.Bind;
import io.trino.sql.ir.Call;
import io.trino.sql.ir.Cast;
import io.trino.sql.ir.Constant;
import io.trino.sql.ir.Expression;
import io.trino.sql.ir.In;
import io.trino.sql.ir.IrExpressions;
import io.trino.sql.ir.IsNull;
import io.trino.sql.ir.Lambda;
import io.trino.sql.ir.Logical;
import io.trino.sql.ir.Match;
import io.trino.sql.ir.MatchClause;
import io.trino.sql.ir.Reference;
import io.trino.sql.planner.Symbol;
import io.trino.testing.services.junit.SequentialMethods;
import org.junit.jupiter.api.Test;

import java.math.BigDecimal;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Random;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.BiFunction;
import java.util.function.Consumer;
import java.util.function.Function;
import java.util.function.IntFunction;
import java.util.function.Supplier;
import java.util.stream.IntStream;
import java.util.stream.LongStream;
import java.util.stream.Stream;

import static com.google.common.collect.ImmutableList.toImmutableList;
import static io.airlift.slice.Slices.utf8Slice;
import static io.trino.block.BlockAssertions.createLongSequenceBlock;
import static io.trino.block.BlockAssertions.createLongsBlock;
import static io.trino.block.BlockAssertions.createStringDictionaryBlock;
import static io.trino.block.ShreddedVariantTesting.assertNotConvertedAndConvert;
import static io.trino.block.ShreddedVariantTesting.randomShreddingSchema;
import static io.trino.block.ShreddedVariantTesting.shred;
import static io.trino.operator.project.SelectedPositions.positionsRange;
import static io.trino.spi.function.OperatorType.DIVIDE;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.DoubleType.DOUBLE;
import static io.trino.spi.type.IntegerType.INTEGER;
import static io.trino.spi.type.TypeUtils.readNativeValue;
import static io.trino.spi.type.VarbinaryType.VARBINARY;
import static io.trino.spi.type.VarcharType.VARCHAR;
import static io.trino.spi.type.VariantType.VARIANT;
import static io.trino.spi.variant.Metadata.EMPTY_METADATA_SLICE;
import static io.trino.sql.analyzer.TypeDescriptorProvider.fromTypes;
import static io.trino.sql.gen.columnar.FilterEvaluator.createColumnarFilterEvaluator;
import static io.trino.sql.gen.columnar.FilterEvaluator.isNotExpression;
import static io.trino.sql.gen.columnar.SameColumnRange.fuseTerms;
import static io.trino.sql.gen.variant.VariantExpressionTesting.columnsWithOneSeven;
import static io.trino.sql.gen.variant.VariantExpressionTesting.createIntegersBlock;
import static io.trino.sql.gen.variant.VariantExpressionTesting.describeFailure;
import static io.trino.sql.gen.variant.VariantExpressionTesting.field;
import static io.trino.sql.gen.variant.VariantExpressionTesting.randomColumn;
import static io.trino.sql.gen.variant.VariantExpressionTesting.randomPath;
import static io.trino.sql.gen.variant.VariantExpressionTesting.randomSchemaMostlyObject;
import static io.trino.sql.gen.variant.VariantExpressionTesting.toList;
import static io.trino.sql.gen.variant.VariantExpressionTesting.unshredded;
import static io.trino.sql.gen.variant.VariantPaths.extractVariantPaths;
import static io.trino.sql.ir.Booleans.FALSE;
import static io.trino.sql.ir.Booleans.TRUE;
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

@SequentialMethods // several tests count the calls of the same function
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
        Compilers compilers = new Compilers(FUNCTIONS.getColumnarFilterCompiler(1000), FUNCTIONS.getPageFunctionCompiler(1000));
        for (int seed = 0; seed < 1000; seed++) {
            try {
                assertShreddedMatchesUnshredded(compilers, new Random(seed));
            }
            catch (Throwable e) {
                throw new AssertionError("Failed for seed " + seed, e);
            }
        }
    }

    private static void assertShreddedMatchesUnshredded(Compilers compilers, Random random)
    {
        VariantShreddingSchema schemaV = randomSchemaMostlyObject(random);
        VariantShreddingSchema schemaW = randomSchemaMostlyObject(random);
        List<TestingPage> pages = new ArrayList<>();
        for (int pageNumber = 0; pageNumber < 4; pageNumber++) {
            int positionCount = random.nextInt(1, 150);
            TestingColumn v = randomColumn(random, pageNumber > 0 && random.nextInt(4) == 0 ? randomShreddingSchema(random, 2) : schemaV, positionCount);
            TestingColumn w = randomColumn(random, pageNumber > 0 && random.nextInt(4) == 0 ? randomShreddingSchema(random, 2) : schemaW, positionCount);
            Block n = createLongsBlock(random.longs(positionCount, -5, 5).boxed().toList());
            pages.add(new TestingPage(new Page(v.shredded(), w.shredded(), n), new Page(v.unshredded(), w.unshredded(), n)));
        }
        Expression filter = randomFilter(compilers.pageFunctionCompiler(), random, schemaV, schemaW, pages.getFirst().unshredded(), 2);

        boolean vectorized = random.nextBoolean();
        boolean filterReorderingEnabled = random.nextBoolean();
        Supplier<FilterEvaluator> evaluators = compile(compilers, filter, vectorized, filterReorderingEnabled);
        FilterEvaluator evaluator = evaluators.get();
        FilterEvaluator expectedEvaluator = evaluators.get();
        Function<Expression, FilterEvaluator> rowWiseCompiler = expression -> new PageFilterEvaluator(compilers.pageFunctionCompiler().compileFilter(expression, LAYOUT, SQL_STANDARD, Optional.empty()).get());
        FilterEvaluator rowWiseEvaluator = rowWiseCompiler.apply(filter);
        Map<Expression, FilterEvaluator> termEvaluators = new HashMap<>();

        // The evaluators keep state between pages, and each page can come from another file
        for (TestingPage page : pages) {
            int positionCount = page.shredded().getPositionCount();
            int[] allPositions = IntStream.range(0, positionCount).toArray();
            // As for ordinary columns, a term of an AND does not have to be evaluated for a row where an earlier term is NULL, or where a
            // later range bound that is evaluated together with an earlier one is not TRUE, so its error may not be reported. Only for
            // the rows with such a skipped error, the filter can either fail like the original filter, or have the outcome of
            // evaluating one term at a time. For all other rows, shredding must not change the outcome.
            List<Outcome> rowWiseOutcomes = IntStream.of(allPositions)
                    .mapToObj(position -> evaluate(rowWiseEvaluator, page.unshredded(), positionsRange(position, 1)))
                    .collect(toImmutableList());
            SetMultimap<Integer, String> skippedFailures = HashMultimap.create();
            List<Outcome> termOutcomes = IntStream.of(allPositions)
                    .mapToObj(position -> {
                        if (rowWiseOutcomes.get(position).failure().isEmpty()) {
                            return rowWiseOutcomes.get(position);
                        }
                        return evaluateTerms(term -> termEvaluators.computeIfAbsent(term, rowWiseCompiler), filter, page.unshredded(), position, failure -> skippedFailures.put(position, failure));
                    })
                    .collect(toImmutableList());
            // Many filters fail for some row, so also filter only the rows that do not
            int[] validPositions = IntStream.of(allPositions)
                    .filter(position -> rowWiseOutcomes.get(position).failure().isEmpty())
                    .toArray();
            double rate = random.nextDouble();
            int offset = random.nextInt(positionCount);
            for (SelectedPositions positions : ImmutableList.of(
                    positionsRange(0, positionCount),
                    positionsRange(offset, random.nextInt(positionCount - offset) + 1),
                    toList(validPositions),
                    // At most one row fails, so its error is not hidden by that of another row
                    toList(IntStream.concat(IntStream.of(validPositions), IntStream.of(random.nextInt(positionCount))).sorted().distinct().toArray()),
                    toList(IntStream.of(validPositions).filter(_ -> random.nextDouble() < rate).toArray()),
                    toList(IntStream.of(allPositions).filter(_ -> random.nextInt(10) == 0).toArray()))) {
                Outcome expected = evaluate(expectedEvaluator, page.unshredded(), positions);
                Outcome actual = evaluate(evaluator, page.shredded(), positions);
                List<Integer> rows = IntStream.range(0, positions.size()).map(positions::position).boxed().collect(toImmutableList());
                if (rows.stream().noneMatch(skippedFailures::containsKey)) {
                    assertThat(actual).describedAs("%s", filter).isEqualTo(expected);
                }
                else if (actual.failure().isPresent()) {
                    assertThat(rows.stream().flatMap(row -> Stream.concat(skippedFailures.get(row).stream(), termOutcomes.get(row).failure().stream())))
                            .describedAs("%s", filter)
                            .contains(actual.failure().orElseThrow());
                }
                else {
                    assertThat(rows).describedAs("%s", filter).allMatch(row -> termOutcomes.get(row).failure().isEmpty());
                    assertThat(actual.positions()).describedAs("%s", filter).isEqualTo(rows.stream().filter(row -> !termOutcomes.get(row).positions().isEmpty()).toList());
                }

                // Evaluating one term at a time can fail for another row, but not select another one
                Outcome rowWise = evaluate(rowWiseEvaluator, page.unshredded(), positions);
                if (rowWise.failure().isEmpty()) {
                    assertThat(expected).isEqualTo(rowWise);
                }
            }
        }
    }

    /// Returns the outcome for a row when a term of an AND is only evaluated if the earlier ones are TRUE, and a term of an OR if they
    /// are not.
    ///
    /// @param skippedFailures receives the errors of the terms that an AND does not evaluate
    private static Outcome evaluateTerms(Function<Expression, FilterEvaluator> compiler, Expression filter, Page page, int position, Consumer<String> skippedFailures)
    {
        if (filter instanceof Call call && isNotExpression(call) && call.arguments().getFirst() instanceof Logical(Logical.Operator operator, List<Expression> terms)) {
            Expression pushedDown = new Logical(operator.flip(), terms.stream().map(TestShreddedVariantFilterEvaluator::not).collect(toImmutableList()));
            return evaluateTerms(compiler, pushedDown, page, position, skippedFailures);
        }
        if (!(filter instanceof Logical(Logical.Operator operator, List<Expression> terms))) {
            return evaluate(compiler.apply(filter), page, positionsRange(position, 1));
        }
        boolean isAnd = operator == Logical.Operator.AND;
        Outcome result = null;
        // The second bound of a range is evaluated with the first one, and so before the terms between them
        for (Expression term : isAnd ? fuseTerms(terms) : terms) {
            Outcome outcome = evaluateTerms(compiler, term, page, position, skippedFailures);
            if (result == null || result.positions().isEmpty() != isAnd) {
                result = outcome;
                if (result.failure().isPresent() || (!isAnd && !result.positions().isEmpty())) {
                    break;
                }
            }
            else if (outcome.failure().isPresent()) {
                // An earlier term of the AND is NULL or FALSE. The original filter only evaluates this term after a NULL, but the
                // outcome does not tell them apart, so the error is also accepted after a FALSE.
                skippedFailures.accept(outcome.failure().orElseThrow());
                break;
            }
        }
        return result;
    }

    private record TestingPage(Page shredded, Page unshredded) {}

    private static Expression randomFilter(PageFunctionCompiler compiler, Random random, VariantShreddingSchema schemaV, VariantShreddingSchema schemaW, Page page, int maxDepth)
    {
        if (maxDepth > 0 && random.nextInt(3) != 0) {
            List<Expression> terms = IntStream.range(0, random.nextInt(2, 5))
                    .mapToObj(_ -> randomFilter(compiler, random, schemaV, schemaW, page, maxDepth - 1))
                    .collect(toImmutableList());
            Logical logical = new Logical(random.nextBoolean() ? Logical.Operator.AND : Logical.Operator.OR, terms);
            return random.nextInt(4) == 0 ? not(logical) : logical;
        }

        Path path = random.nextInt(4) == 0 ? randomPath(random, W, schemaW) : randomPath(random, V, schemaV);
        Cast cast = new Cast(path.expression(), path.castType());
        Expression term = switch (random.nextInt(11)) {
            case 0 -> comparison(LESS_THAN, N, new Constant(BIGINT, (long) random.nextInt(-5, 5)));
            case 1 -> new IsNull(path.expression());
            case 2 -> call(FUNCTIONS.resolveFunction("variant_is_null", fromTypes(VARIANT)), path.expression());
            case 3 -> {
                Constant constant = randomConstant(compiler, random, path.expression(), page);
                yield random.nextBoolean() ? comparison(EQUAL, path.expression(), constant) : comparison(EQUAL, constant, path.expression());
            }
            case 4 -> new In(cast, ImmutableList.of(randomConstant(compiler, random, cast, page), randomConstant(compiler, random, cast, page)));
            case 5, 6, 7 -> {
                if (!cast.type().isOrderable()) {
                    yield new IsNull(cast);
                }
                Constant low = randomConstant(compiler, random, cast, page);
                Constant high = randomConstant(compiler, random, cast, page);
                yield switch (random.nextInt(4)) {
                    case 0 -> between(cast, low, high);
                    case 1 -> comparison(LESS_THAN, cast, high);
                    case 2 -> and(comparison(GREATER_THAN_OR_EQUAL, cast, low), comparison(LESS_THAN, N, new Constant(BIGINT, 3L)), comparison(LESS_THAN_OR_EQUAL, cast, high));
                    default -> and(comparison(LESS_THAN, cast, high), randomFilter(compiler, random, schemaV, schemaW, page, 0), comparison(GREATER_THAN_OR_EQUAL, cast, low));
                };
            }
            case 8 -> cast.type().isOrderable() ? comparison(LESS_THAN, cast, new Cast(randomPath(random, V, schemaV).expression(), cast.type())) : new IsNull(cast);
            default -> comparison(EQUAL, cast, randomConstant(compiler, random, cast, page));
        };
        return random.nextInt(4) == 0 ? not(term) : term;
    }

    /// Returns a value of the expression for some row of the page.
    private static Constant randomConstant(PageFunctionCompiler compiler, Random random, Expression expression, Page page)
    {
        PageProjection projection = compiler.compileProjection(expression, LAYOUT, SQL_STANDARD, Optional.empty(), false).get();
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
        if (expression instanceof Call call && isNotExpression(call)) {
            return call.arguments().getFirst();
        }
        return IrExpressions.not(FUNCTIONS.getMetadata(), SQL_STANDARD, expression);
    }

    @Test
    void testRange()
    {
        VariantBlock block = createFieldsBlock();
        Page page = new Page(block, block, createLongSequenceBlock(0, 100));
        Expression a = new Cast(field(V, "a"), BIGINT);
        Constant low = new Constant(BIGINT, 10L);
        Constant high = new Constant(BIGINT, 12L);

        // Both bounds of a range are one filter
        assertColumnar(between(a, low, high), page, 1, 10, 11, 12);
        assertColumnar(and(comparison(LESS_THAN_OR_EQUAL, a, high), comparison(GREATER_THAN_OR_EQUAL, a, low)), page, 1, 10, 11, 12);
        assertColumnar(and(comparison(LESS_THAN_OR_EQUAL, a, high), comparison(LESS_THAN, N, high), comparison(GREATER_THAN_OR_EQUAL, a, low)), page, 1, 10, 11);
        assertNotConvertedAndConvert(block);
    }

    @Test
    void testNarrowerInteger()
    {
        VariantBlock block = createFieldsBlock();
        Page page = new Page(block, block, RunLengthEncodedBlock.create(BIGINT, 12L, 100));
        Expression c = new Cast(field(V, "c"), BIGINT);
        Constant low = new Constant(BIGINT, 10L);
        Constant high = new Constant(BIGINT, 12L);
        Constant tooLarge = new Constant(BIGINT, 1L << 40);

        // The column is filtered without widening it, unless a value it is compared with may not fit
        assertColumnar(between(c, low, high), page, 1, 10, 11, 12);
        assertColumnar(and(comparison(GREATER_THAN_OR_EQUAL, c, low), comparison(LESS_THAN, c, high)), page, 1, 10, 11);
        assertColumnar(new In(c, ImmutableList.of(low, high)), page, 1, 10, 12);
        assertThat(evaluate(between(c, new Constant(BIGINT, 98L), tooLarge), page).positions()).containsExactly(98, 99);
        assertThat(evaluate(new In(c, ImmutableList.of(low, tooLarge)), page).positions()).containsExactly(10);
        assertThat(evaluate(new In(c, ImmutableList.of(low, new Constant(BIGINT, null))), page).positions()).containsExactly(10);
        assertThat(evaluate(new In(c, ImmutableList.of(low, N)), page).positions()).containsExactly(10, 12);
        assertNotConvertedAndConvert(block);
    }

    @Test
    void testNarrowingCastOfField()
    {
        Expression a = new Cast(field(V, "a"), INTEGER);
        Constant low = new Constant(INTEGER, 10L);
        Constant high = new Constant(INTEGER, 12L);
        long tooLarge = 1L << 40;

        // No row has the last entry of the dictionary, so it does not have to fit
        Block dictionary = createLongsBlock(LongStream.rangeClosed(0, 100).map(value -> value == 100 ? tooLarge : value).boxed().toList());
        for (Block typedValues : ImmutableList.of(createLongSequenceBlock(0, 100), DictionaryBlock.create(100, dictionary, IntStream.range(0, 100).toArray()))) {
            VariantBlock block = createIntegersBlock(typedValues);
            Page page = new Page(block);
            assertColumnar(comparison(EQUAL, a, low), page, 1, 10);
            assertColumnar(comparison(EQUAL, low, a), page, 1, 10);
            assertColumnar(between(a, low, high), page, 1, 10, 11, 12);
            assertColumnar(new In(a, ImmutableList.of(low, high)), page, 1, 10, 12);
            assertColumnar(or(comparison(EQUAL, a, low), comparison(EQUAL, a, high)), page, 2, 10, 12);
            assertNotConvertedAndConvert(block);
        }

        // The rows with a value that does not fit fail as without shredding, unless an earlier term removes them
        Expression isTen = comparison(EQUAL, a, low);
        Expression isSmallAndTen = and(comparison(LESS_THAN, new Cast(field(V, "a"), BIGINT), new Constant(BIGINT, 11L)), isTen);
        Page unshredded = new Page(unshredded(ImmutableList.of(Variant.ofObject(ImmutableMap.of(utf8Slice("a"), Variant.ofLong(tooLarge))))));
        String failure = evaluate(isTen, unshredded).failure().orElseThrow();
        assertThat(failure).startsWith("NUMERIC_VALUE_OUT_OF_RANGE");
        Block oneTooLarge = createLongsBlock(tooLarge, 2L, 3L, 4L, 5L, 6L, 7L, 8L, 9L, 10L);
        for (Block typedValues : ImmutableList.of(oneTooLarge, DictionaryBlock.create(10, oneTooLarge, new int[] {8, 7, 6, 5, 4, 3, 2, 1, 0, 9}))) {
            Page page = new Page(createIntegersBlock(typedValues));
            assertThat(evaluate(isTen, page).failure()).hasValue(failure);
            assertThat(evaluate(isSmallAndTen, page).positions()).containsExactly(9);
        }

        // From the first large page where most values do not fit, the evaluator reads the field as a variant
        Page mostTooLarge = new Page(createIntegersBlock(createLongsBlock(LongStream.range(0, 1024).map(position -> position == 1 ? 10 : tooLarge).boxed().toList())));
        assertThat(evaluate(isTen, mostTooLarge).failure()).hasValue(failure);
        FilterEvaluator evaluator = compile(isSmallAndTen, false, true);
        assertThat(evaluate(evaluator, mostTooLarge, positionsRange(0, 1024)).positions()).containsExactly(1);
        assertThat(evaluate(evaluator, new Page(createIntegersBlock(oneTooLarge)), positionsRange(0, 10)).positions()).containsExactly(9);
        Page run = new Page(createIntegersBlock(RunLengthEncodedBlock.create(BIGINT, tooLarge, 1024)));
        assertThat(evaluate(isTen, run).failure()).hasValue(failure);
        assertThat(evaluate(isSmallAndTen, run)).isEqualTo(new Outcome(ImmutableList.of(), Optional.empty()));
    }

    @Test
    void testNarrowingCast()
    {
        // A cast of a column to a narrower type still fails
        VariantBlock block = createFieldsBlock();
        Expression isTen = comparison(EQUAL, new Cast(field(V, "a"), BIGINT), new Constant(BIGINT, 10L));
        Expression narrowed = ifExpression(isTen, comparison(EQUAL, new Cast(N, INTEGER), new Constant(INTEGER, 10L)));
        assertThat(evaluate(narrowed, new Page(block, block, createLongSequenceBlock(0, 100))).positions()).containsExactly(10);
        assertThat(evaluate(narrowed, new Page(block, block, RunLengthEncodedBlock.create(BIGINT, 1L << 40, 100))).failure().orElseThrow()).startsWith("NUMERIC_VALUE_OUT_OF_RANGE");

        // So does a cast of a field that is read with its own type
        Expression nested = new Cast(new Cast(field(V, "a"), BIGINT), INTEGER);
        Page tooLarge = new Page(createIntegersBlock(createLongsBlock(1L, 10L, 1L << 40)));
        for (Expression filter : ImmutableList.of(
                comparison(EQUAL, nested, new Constant(INTEGER, 10L)),
                new In(nested, ImmutableList.of(new Constant(INTEGER, 10L))),
                between(nested, new Constant(INTEGER, 10L), new Constant(INTEGER, 12L)))) {
            assertThat(evaluate(filter, tooLarge).failure().orElseThrow()).startsWith("NUMERIC_VALUE_OUT_OF_RANGE");
        }
    }

    @Test
    void testVariantEquality()
    {
        VariantBlock block = createFieldsBlock();
        Page page = new Page(block, block, createLongSequenceBlock(0, 100));
        assertColumnar(comparison(EQUAL, field(V, "c"), new Constant(VARIANT, Variant.ofLong(10))), page, 1, 10);
        assertColumnar(and(not(new IsNull(field(V, "c"))), comparison(EQUAL, N, new Constant(BIGINT, 10L))), page, 1, 10);

        // Equal constants with different types are not interchangeable, because only an integer can be compared with the BIGINT column
        Expression equalToInteger = comparison(EQUAL, field(V, "a"), new Constant(VARIANT, Variant.ofInt(10)));
        Expression equalToDecimal = comparison(EQUAL, field(V, "a"), new Constant(VARIANT, Variant.ofDecimal(new BigDecimal("10.0"))));
        assertColumnar(or(equalToInteger, equalToDecimal), page, 2, 10);
        assertColumnar(or(equalToDecimal, equalToInteger), page, 2, 10);
        assertNotConvertedAndConvert(block);

        // A variant without a value is a Variant null, which is not equal to the constant, rather than a SQL null
        VariantBlock integers = VariantBlock.createShredded(
                2,
                RunLengthEncodedBlock.create(VARBINARY, EMPTY_METADATA_SLICE, 2),
                new PrimitiveSchema(BIGINT, true),
                new PrimitiveNode(Optional.empty(), createLongsBlock(1L, null)),
                Optional.empty());
        Expression integer = new Cast(V, BIGINT);
        Expression notOne = and(
                not(comparison(EQUAL, V, new Constant(VARIANT, Variant.ofLong(1)))),
                or(new IsNull(integer), comparison(LESS_THAN, integer, new Constant(BIGINT, 12L))));
        assertThat(evaluate(notOne, new Page(integers, integers, createLongSequenceBlock(0, 2))).positions()).containsExactly(1);

        // The typed column is null for a field that is a Variant null, which is not a SQL null either
        VariantBlock nulls = VariantBlock.createShredded(
                2,
                RunLengthEncodedBlock.create(VARBINARY, EMPTY_METADATA_SLICE, 2),
                objectSchema(new PrimitiveSchema(BIGINT, true)),
                new ObjectNode(2, Optional.empty(), Optional.empty(), new ShreddedVariantNode[] {
                        new PrimitiveNode(Optional.of(RunLengthEncodedBlock.create(VARBINARY, Variant.NULL_VALUE.data(), 2)), createLongsBlock(null, null)),
                }),
                Optional.empty());
        assertThat(evaluate(not(comparison(EQUAL, field(V, "a"), new Constant(VARIANT, Variant.ofLong(1)))), new Page(nulls)).positions()).containsExactly(0, 1);
    }

    @Test
    void testTermsKeptApart()
    {
        VariantBlock block = createFieldsBlock();
        Page page = new Page(block, block, createLongSequenceBlock(0, 100));
        Expression a = new Cast(field(V, "a"), BIGINT);
        Expression isTen = comparison(EQUAL, N, new Constant(BIGINT, 10L));

        // Row-wise terms are normally evaluated together, but that would only load the first variant for all rows
        assertColumnar(and(comparison(EQUAL, a, N), comparison(EQUAL, new Cast(field(W, "a"), BIGINT), N), isTen), page, 2, 10);

        // The fields of a non-deterministic term are not used, so it is kept apart
        Expression random = comparison(LESS_THAN, call(FUNCTIONS.resolveFunction("random", ImmutableList.of())), new Constant(DOUBLE, 2.0));
        assertColumnar(and(comparison(EQUAL, a, N), random, isTen), page, 1, 10);
        assertNotConvertedAndConvert(block);
    }

    @Test
    void testTermOrder()
    {
        // The first term is true for most rows, and the second one, which may fail, is false for most rows
        int positionCount = 10_000;
        Slice a = utf8Slice("a");
        Slice b = utf8Slice("b");
        Variant six = Variant.ofString("6");
        Variant seven = Variant.ofString("7");
        Page page = new Page(shred(
                IntStream.range(0, positionCount)
                        .mapToObj(position -> Variant.ofObject(switch (position) {
                            case 0 -> ImmutableMap.of(a, Variant.ofLong(1), b, seven);
                            case 1 -> ImmutableMap.of(a, Variant.ofLong(2), b, seven);
                            case 2 -> ImmutableMap.of(b, seven);
                            case 3 -> ImmutableMap.of(a, Variant.ofLong(2), b, six);
                            case 4 -> ImmutableMap.of(b, six);
                            default -> ImmutableMap.of(a, Variant.ofLong(1), b, six);
                        }))
                        .collect(toImmutableList()),
                objectSchema(new PrimitiveSchema(BIGINT, true), new PrimitiveSchema(VARCHAR, true)),
                true));
        Expression isOne = comparison(EQUAL, new Cast(field(V, "a"), BIGINT), new Constant(BIGINT, 1L));
        Expression isSeven = call(FUNCTIONS.resolveFunction("is_seven", fromTypes(VARCHAR)), new Cast(field(V, "b"), VARCHAR));
        assertColumnar(and(isOne, isSeven), page, 2, 0);

        // An AND only evaluates the second term for the rows where the first one is TRUE. The negated AND is an OR of the negated terms,
        // which also evaluates it for the rows where the first one is NULL.
        assertSecondTermCalls(and(isOne, isSeven), page, positionCount - 4, 0);
        assertSecondTermCalls(not(and(isOne, isSeven)), page, positionCount - 2, IntStream.range(0, positionCount).filter(row -> row != 0 && row != 2).toArray());
    }

    private static void assertSecondTermCalls(Expression filter, Page page, int expectedCalls, int... selectedPositions)
    {
        // Terms that can not fail would be reordered by their cost after the first page
        FilterEvaluator evaluator = compile(filter, false, true);
        for (int i = 0; i < 3; i++) {
            IsSevenFunction.CALLS.set(0);
            assertThat(evaluate(evaluator, page, positionsRange(0, page.getPositionCount())).positions()).isEqualTo(Ints.asList(selectedPositions));
            assertThat(IsSevenFunction.CALLS).describedAs("%s", filter).hasValue(expectedCalls);
        }
    }

    @Test
    void testDictionary()
    {
        // A dictionary is filtered once for each entry
        VariantBlock block = createFieldsBlock();
        Expression isSeven = call(FUNCTIONS.resolveFunction("is_seven", fromTypes(VARCHAR)), new Cast(field(V, "b"), VARCHAR));
        IsSevenFunction.CALLS.set(0);
        assertThat(evaluate(isSeven, new Page(block)).positions()).containsExactly(7, 17, 27, 37, 47, 57, 67, 77, 87, 97);
        assertThat(IsSevenFunction.CALLS).hasValue(10);
        assertNotConvertedAndConvert(block);
    }

    @Test
    void testLazyLoading()
    {
        // A variant is only loaded for the rows that the earlier terms select
        VariantBlock block = createFieldsBlock();
        TestingSourcePage page = new TestingSourcePage(100, block, block, null);
        Expression filter = and(
                comparison(LESS_THAN, new Cast(field(V, "a"), BIGINT), new Constant(BIGINT, 0L)),
                comparison(EQUAL, new Cast(field(W, "a"), BIGINT), new Constant(BIGINT, 10L)));
        assertThat(compile(filter, false, true).evaluate(SESSION, positionsRange(0, 100), page).selectedPositions().isEmpty()).isTrue();
        assertThat(page.wasLoaded(0)).isTrue();
        assertThat(page.wasLoaded(1)).isFalse();
        assertNotConvertedAndConvert(block);
    }

    /// Returns 100 rows where `a` and `c` are the position, as BIGINT and INTEGER, and `b` is the last digit of the position in a
    /// dictionary.
    private static VariantBlock createFieldsBlock()
    {
        ObjectSchema schema = objectSchema(new PrimitiveSchema(BIGINT, true), new PrimitiveSchema(VARCHAR, true), new PrimitiveSchema(INTEGER, true));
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
        return VariantBlock.createShredded(
                100,
                shredded.getShreddedMetadata(),
                schema,
                new ObjectNode(100, Optional.empty(), Optional.empty(), new ShreddedVariantNode[] {root.getFieldNode(0), new PrimitiveNode(Optional.empty(), createStringDictionaryBlock(0, 100, 10)), root.getFieldNode(2)}),
                Optional.empty());
    }

    /// Returns a schema with the fields `a`, `b` and `c`, or fewer.
    private static ObjectSchema objectSchema(VariantShreddingSchema... fieldSchemas)
    {
        List<String> names = ImmutableList.of("a", "b", "c");
        return new ObjectSchema(
                IntStream.range(0, fieldSchemas.length)
                        .mapToObj(i -> new ObjectSchema.Field(utf8Slice(names.get(i)), fieldSchemas[i]))
                        .collect(toImmutableList()),
                true);
    }

    @Test
    void testMixedPage()
    {
        ObjectSchema schema = objectSchema(new PrimitiveSchema(BIGINT, true));
        Expression filter = comparison(
                EQUAL,
                call(FUNCTIONS.resolveOperator(DIVIDE, ImmutableList.of(BIGINT, BIGINT)), new Constant(BIGINT, 10L), new Cast(field(V, "a"), BIGINT)),
                new Constant(BIGINT, 5L));

        // The INTEGER values are not in the shredded column
        assertThat(evaluate(filter, shreddedPage(schema, position -> switch (position) {
            case 1, 4 -> Variant.ofLong(2);
            case 2 -> Variant.ofInt(2);
            case 3 -> Variant.ofInt(1);
            default -> Variant.ofLong(1);
        })).positions()).containsExactly(1, 2, 4);

        // The object in row 2 can not be cast. The shredded rows are evaluated first, and fail with a division by zero in row 5.
        Page failingPage = shreddedPage(schema, position -> switch (position) {
            case 2 -> Variant.EMPTY_OBJECT;
            case 5 -> Variant.ofLong(0);
            default -> Variant.ofLong(1);
        });
        FilterEvaluator evaluator = compile(filter, false, true);
        assertThat(evaluate(evaluator, failingPage, positionsRange(3, 7)).failure().orElseThrow()).startsWith("DIVISION_BY_ZERO");
        assertThat(evaluate(evaluator, failingPage, positionsRange(0, 10)).failure().orElseThrow()).startsWith("INVALID_CAST_ARGUMENT");
    }

    /// Returns ten rows of objects with the field `a`.
    private static Page shreddedPage(ObjectSchema schema, IntFunction<Variant> values)
    {
        return new Page(shred(
                IntStream.range(0, 10)
                        .mapToObj(position -> Variant.ofObject(ImmutableMap.of(utf8Slice("a"), values.apply(position))))
                        .collect(toImmutableList()),
                schema,
                true));
    }

    @Test
    void testFailingTerm()
    {
        // The second term fails for an object. It is only evaluated if the first one does not decide the result, and as for ordinary
        // columns, a NULL decides that an AND does not select the row.
        Expression isOne = comparison(EQUAL, new Cast(field(V, "a"), BIGINT), new Constant(BIGINT, 1L));
        Expression failingCast = new Cast(field(V, "b"), VARCHAR);
        Constant x = new Constant(VARCHAR, utf8Slice("x"));
        // CASE 'x' WHEN CAST(v['b'] AS varchar) THEN true ELSE false END, which captures the cast
        Symbol captured = new Symbol(VARCHAR, "captured");
        Symbol operand = new Symbol(VARCHAR, "operand");
        Lambda condition = new Lambda(ImmutableList.of(captured, operand), comparison(EQUAL, operand.toSymbolReference(), captured.toSymbolReference()));
        Expression capturingCase = new Match(x, ImmutableList.of(new MatchClause(new Bind(ImmutableList.of(failingCast), condition), TRUE)), FALSE);

        ObjectSchema schema = objectSchema(new PrimitiveSchema(BIGINT, true), UntypedSchema.INSTANCE);
        Page isTrue = new Page(shred(ImmutableList.of(Variant.ofObject(ImmutableMap.of(utf8Slice("a"), Variant.ofLong(1), utf8Slice("b"), Variant.EMPTY_OBJECT))), schema, true));
        Variant onlyB = Variant.ofObject(ImmutableMap.of(utf8Slice("b"), Variant.EMPTY_OBJECT));
        Page isNull = new Page(shred(ImmutableList.of(onlyB), schema, true));
        Page aboveRange = new Page(shred(ImmutableList.of(Variant.ofObject(ImmutableMap.of(utf8Slice("a"), Variant.ofLong(100), utf8Slice("b"), Variant.EMPTY_OBJECT))), schema, true));
        Expression a = new Cast(field(V, "a"), BIGINT);
        for (Expression failing : ImmutableList.of(comparison(EQUAL, failingCast, x), capturingCase)) {
            assertThat(evaluate(and(isOne, failing), isTrue).failure().orElseThrow()).startsWith("INVALID_CAST_ARGUMENT");
            assertThat(evaluate(or(isOne, failing), isTrue).positions()).containsExactly(0);
            assertThat(evaluate(and(isOne, failing), isNull)).isEqualTo(new Outcome(ImmutableList.of(), Optional.empty()));
            assertThat(evaluate(or(isOne, failing), isNull).failure().orElseThrow()).startsWith("INVALID_CAST_ARGUMENT");
            // A negated OR is an AND of the negated terms
            assertThat(evaluate(not(or(isOne, failing)), isNull)).isEqualTo(new Outcome(ImmutableList.of(), Optional.empty()));
            // A NULL does not decide an AND that is not used as a filter
            assertThat(evaluate(new IsNull(and(isOne, failing)), isNull).failure().orElseThrow()).startsWith("INVALID_CAST_ARGUMENT");
            // Without shredding, the filter is evaluated row by row
            assertThat(evaluate(and(isOne, failing), new Page(unshredded(ImmutableList.of(onlyB)))).failure().orElseThrow()).startsWith("INVALID_CAST_ARGUMENT");

            // The second bound of a range is evaluated with the first one, and so before the term between them
            Expression range = and(comparison(GREATER_THAN_OR_EQUAL, a, new Constant(BIGINT, 5L)), failing, comparison(LESS_THAN_OR_EQUAL, a, new Constant(BIGINT, 9L)));
            assertThat(evaluate(range, aboveRange)).isEqualTo(new Outcome(ImmutableList.of(), Optional.empty()));
        }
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

    @Test
    void testInterruptionSkipsFallback()
    {
        // The columnar filter does not check for the interruption, but the original filter does, and would replace the error
        FilterEvaluator evaluator = compile(call(FUNCTIONS.resolveFunction("luhn_check", fromTypes(VARCHAR)), new Cast(field(V, "a"), VARCHAR)), false, true);
        Page page = shreddedPage(objectSchema(new PrimitiveSchema(VARCHAR, true)), _ -> Variant.ofString("x"));
        try {
            Thread.currentThread().interrupt();
            assertThat(evaluate(evaluator, page, positionsRange(0, 10)).failure().orElseThrow()).startsWith("INVALID_FUNCTION_ARGUMENT");
            assertThat(Thread.currentThread().isInterrupted()).isTrue();
        }
        finally {
            Thread.interrupted();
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
        // A filter that reads a variant is not compiled as written, because every row is shredded
        assertThat(rowWiseFilters).noneMatch(expression -> extractVariantPaths(expression, LAYOUT).isPresent());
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

    private record Compilers(ColumnarFilterCompiler columnarFilterCompiler, PageFunctionCompiler pageFunctionCompiler) {}

    private static FilterEvaluator compile(Expression filter, boolean vectorized, boolean filterReorderingEnabled)
    {
        return compile(new Compilers(FUNCTIONS.getColumnarFilterCompiler(), FUNCTIONS.getPageFunctionCompiler()), filter, vectorized, filterReorderingEnabled).get();
    }

    private static Supplier<FilterEvaluator> compile(Compilers compilers, Expression filter, boolean vectorized, boolean filterReorderingEnabled)
    {
        ColumnarFilterCompiler compiler = compilers.columnarFilterCompiler();
        BiFunction<Expression, Map<Symbol, Integer>, Supplier<PageFilter>> pageFilterCompiler = (expression, layout) -> compilers.pageFunctionCompiler().compileFilter(expression, layout, SQL_STANDARD, Optional.empty());
        return createColumnarFilterEvaluator(
                SQL_STANDARD,
                true,
                Optional.of(filter),
                LAYOUT,
                vectorized ? compiler.withVectorizedFilters(SimdSupport.ALL) : compiler,
                pageFilterCompiler,
                filterReorderingEnabled)
                .orElseGet(() -> {
                    Supplier<PageFilter> pageFilter = pageFilterCompiler.apply(filter, LAYOUT);
                    return () -> new PageFilterEvaluator(pageFilter.get());
                });
    }

    private static Outcome evaluate(Expression filter, Page page)
    {
        return evaluate(compile(filter, false, true), page, positionsRange(0, page.getPositionCount()));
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
