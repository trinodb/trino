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
package io.trino.sql.gen.variant;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import io.trino.metadata.TestingFunctionResolution;
import io.trino.operator.TestingSourcePage;
import io.trino.operator.project.InputChannels;
import io.trino.operator.project.PageFilter;
import io.trino.operator.project.PageProcessor;
import io.trino.operator.project.PageProjection;
import io.trino.operator.project.SelectedPositions;
import io.trino.spi.Page;
import io.trino.spi.TrinoException;
import io.trino.spi.block.Block;
import io.trino.spi.block.DictionaryBlock;
import io.trino.spi.block.LongArrayBlock;
import io.trino.spi.block.RunLengthEncodedBlock;
import io.trino.spi.block.ShreddedVariantNode.ObjectNode;
import io.trino.spi.block.ShreddedVariantNode.PrimitiveNode;
import io.trino.spi.block.VariantBlock;
import io.trino.spi.block.VariantShreddingSchema;
import io.trino.spi.block.VariantShreddingSchema.ObjectSchema;
import io.trino.spi.block.VariantShreddingSchema.PrimitiveSchema;
import io.trino.spi.connector.ConnectorSession;
import io.trino.spi.connector.SourcePage;
import io.trino.spi.type.BigintType;
import io.trino.spi.type.DecimalType;
import io.trino.spi.type.FixedWidthType;
import io.trino.spi.type.IntegerType;
import io.trino.spi.type.SmallintType;
import io.trino.spi.type.Type;
import io.trino.spi.variant.Variant;
import io.trino.sql.gen.PageFunctionCompiler;
import io.trino.sql.gen.columnar.PageFilterEvaluator;
import io.trino.sql.gen.variant.VariantExpressionTesting.FailingSourcePage;
import io.trino.sql.gen.variant.VariantExpressionTesting.Path;
import io.trino.sql.gen.variant.VariantExpressionTesting.TestingColumn;
import io.trino.sql.ir.Call;
import io.trino.sql.ir.Cast;
import io.trino.sql.ir.Coalesce;
import io.trino.sql.ir.Constant;
import io.trino.sql.ir.Expression;
import io.trino.sql.ir.IsNull;
import io.trino.sql.ir.Lambda;
import io.trino.sql.ir.Let;
import io.trino.sql.ir.Reference;
import io.trino.sql.planner.Symbol;
import org.junit.jupiter.api.Test;

import java.math.BigDecimal;
import java.math.BigInteger;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalInt;
import java.util.Random;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Consumer;
import java.util.function.Supplier;
import java.util.stream.IntStream;
import java.util.stream.LongStream;

import static com.google.common.collect.ImmutableList.toImmutableList;
import static io.airlift.slice.Slices.utf8Slice;
import static io.trino.block.BlockAssertions.createLongSequenceBlock;
import static io.trino.block.BlockAssertions.createLongsBlock;
import static io.trino.block.BlockAssertions.createStringDictionaryBlock;
import static io.trino.block.ShreddedVariantTesting.PRIMITIVE_TYPES;
import static io.trino.block.ShreddedVariantTesting.assertNotConvertedAndConvert;
import static io.trino.block.ShreddedVariantTesting.randomShreddingSchema;
import static io.trino.block.ShreddedVariantTesting.randomVariant;
import static io.trino.block.ShreddedVariantTesting.shred;
import static io.trino.memory.context.AggregatedMemoryContext.newSimpleAggregatedMemoryContext;
import static io.trino.operator.project.SelectedPositions.positionsRange;
import static io.trino.spi.StandardErrorCode.COMPILER_ERROR;
import static io.trino.spi.StandardErrorCode.GENERIC_INTERNAL_ERROR;
import static io.trino.spi.StandardErrorCode.QUERY_EXCEEDED_COMPILER_LIMIT;
import static io.trino.spi.function.OperatorType.ADD;
import static io.trino.spi.function.OperatorType.DIVIDE;
import static io.trino.spi.function.OperatorType.EQUAL;
import static io.trino.spi.function.OperatorType.SUBSCRIPT;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.BooleanType.BOOLEAN;
import static io.trino.spi.type.DateType.DATE;
import static io.trino.spi.type.DecimalType.createDecimalType;
import static io.trino.spi.type.DoubleType.DOUBLE;
import static io.trino.spi.type.IntegerType.INTEGER;
import static io.trino.spi.type.RealType.REAL;
import static io.trino.spi.type.SmallintType.SMALLINT;
import static io.trino.spi.type.TimestampType.TIMESTAMP_MICROS;
import static io.trino.spi.type.TinyintType.TINYINT;
import static io.trino.spi.type.UuidType.UUID;
import static io.trino.spi.type.VarcharType.VARCHAR;
import static io.trino.spi.type.VariantType.VARIANT;
import static io.trino.sql.analyzer.TypeDescriptorProvider.fromTypes;
import static io.trino.sql.gen.variant.ShreddedVariantConversions.isExactCast;
import static io.trino.sql.gen.variant.ShreddedVariantConversions.isNarrowingIntegerCast;
import static io.trino.sql.gen.variant.ShreddedVariantConversions.toShreddedConstant;
import static io.trino.sql.gen.variant.VariantExpressionTesting.CAST_TYPES;
import static io.trino.sql.gen.variant.VariantExpressionTesting.columnsWithOneSeven;
import static io.trino.sql.gen.variant.VariantExpressionTesting.copyViaExchange;
import static io.trino.sql.gen.variant.VariantExpressionTesting.createIntegersBlock;
import static io.trino.sql.gen.variant.VariantExpressionTesting.describeFailure;
import static io.trino.sql.gen.variant.VariantExpressionTesting.field;
import static io.trino.sql.gen.variant.VariantExpressionTesting.randomColumn;
import static io.trino.sql.gen.variant.VariantExpressionTesting.randomPath;
import static io.trino.sql.gen.variant.VariantExpressionTesting.randomSchemaMostlyObject;
import static io.trino.sql.gen.variant.VariantExpressionTesting.toList;
import static io.trino.sql.gen.variant.VariantExpressionTesting.unshredded;
import static io.trino.sql.gen.variant.VariantPaths.extractVariantPaths;
import static io.trino.sql.ir.IrExpressions.call;
import static io.trino.sql.ir.IrExpressions.ifExpression;
import static io.trino.testing.TestingConnectorSession.SESSION;
import static io.trino.type.CharVarcharCoercion.SQL_STANDARD;
import static io.trino.type.JsonType.JSON;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

final class TestShreddedVariantPageProjection
{
    private static final TestingFunctionResolution FUNCTIONS = new TestingFunctionResolution();
    private static final Reference V = new Reference(VARIANT, "v");
    private static final Reference W = new Reference(VARIANT, "w");
    private static final Reference N = new Reference(BIGINT, "n");
    private static final Map<Symbol, Integer> LAYOUT = ImmutableMap.of(Symbol.from(V), 0, Symbol.from(W), 1, Symbol.from(N), 2);

    @Test
    void testShreddedMatchesUnshredded()
    {
        PageFunctionCompiler compiler = FUNCTIONS.getPageFunctionCompiler(1000);
        for (int seed = 0; seed < 1000; seed++) {
            try {
                assertShreddedMatchesUnshredded(compiler, new Random(seed));
            }
            catch (Throwable e) {
                throw new AssertionError("Failed for seed " + seed, e);
            }
        }
    }

    private static void assertShreddedMatchesUnshredded(PageFunctionCompiler compiler, Random random)
    {
        VariantShreddingSchema schemaV = randomSchemaMostlyObject(random);
        VariantShreddingSchema schemaW = randomSchemaMostlyObject(random);
        Expression expression = randomExpression(random, schemaV, schemaW);

        PageProjection expectedProjection = compiler.compileProjection(expression, LAYOUT, SQL_STANDARD, Optional.empty(), false).get();
        Supplier<PageProjection> projections = compiler.compileProjection(expression, LAYOUT, SQL_STANDARD, Optional.empty(), true, random.nextBoolean());
        PageProjection projection = projections.get();
        TestingPageFilter filter = new TestingPageFilter();
        PageProcessor pageProcessor = new PageProcessor(Optional.of(new PageFilterEvaluator(filter)), Optional.empty(), ImmutableList.of(projections.get()), OptionalInt.of(random.nextInt(1, 100)));

        // The projections keep state between pages, and each page can come from another file
        for (int pageNumber = 0; pageNumber < 4; pageNumber++) {
            int positionCount = random.nextInt(1, 150);
            TestingColumn v = randomColumn(random, random.nextInt(4) == 0 ? randomShreddingSchema(random, 2) : schemaV, positionCount);
            TestingColumn w = randomColumn(random, random.nextInt(4) == 0 ? randomShreddingSchema(random, 2) : schemaW, positionCount);
            Block n = createLongsBlock(random.longs(positionCount, -100, 100).boxed().toList());
            Page page = new Page(v.shredded(), w.shredded(), n);
            Page unshreddedPage = new Page(v.unshredded(), w.unshredded(), n);

            int[] allPositions = IntStream.range(0, positionCount).toArray();
            // Most expressions fail for some row, so also select only the rows that do not
            int[] validPositions = IntStream.of(allPositions)
                    .filter(position -> project(expectedProjection, expression.type(), unshreddedPage, positionsRange(position, 1)).failure().isEmpty())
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
                Outcome expected = project(expectedProjection, expression.type(), unshreddedPage, positions);
                assertThat(project(projection, expression.type(), page, positions)).isEqualTo(expected);

                filter.setPositions(positions);
                assertThat(process(pageProcessor, expression.type(), page)).isEqualTo(expected);
            }
        }
    }

    private static Expression randomExpression(Random random, VariantShreddingSchema schemaV, VariantShreddingSchema schemaW)
    {
        Path first = randomPath(random, V, schemaV);
        Path second = random.nextBoolean() ? randomPath(random, V, schemaV) : randomPath(random, W, schemaW);
        Type type = first.castType();
        Expression firstCast = new Cast(first.expression(), type);
        Expression secondCast = new Cast(second.expression(), type);
        // The second name hides the column
        Reference bound = new Reference(VARIANT, random.nextBoolean() ? "x" : "v");
        return switch (random.nextInt(10)) {
            case 0 -> first.expression();
            case 1 -> new IsNull(first.expression());
            case 2 -> call(FUNCTIONS.resolveFunction("variant_is_null", fromTypes(VARIANT)), first.expression());
            case 3 -> new Coalesce(firstCast, secondCast);
            case 4 -> ifExpression(new IsNull(second.expression()), firstCast);
            case 5 -> new IsNull(new Coalesce(second.expression(), first.expression()));
            case 6 -> call(FUNCTIONS.resolveOperator(ADD, ImmutableList.of(BIGINT, BIGINT)), new Cast(first.expression(), BIGINT), N);
            case 7 -> new Let(Symbol.from(bound), first.expression(), new Coalesce(new Cast(bound, type), secondCast));
            case 8 -> type == JSON ? firstCast : call(FUNCTIONS.resolveOperator(EQUAL, ImmutableList.of(type, type)), firstCast, secondCast);
            default -> firstCast;
        };
    }

    @Test
    void testColumnCastsAndComparisons()
    {
        Random random = new Random(1);
        List<Variant> untypedConstants = ImmutableList.of(Variant.NULL_VALUE, Variant.EMPTY_OBJECT, Variant.EMPTY_ARRAY);
        List<Variant> constants = ImmutableList.<Variant>builder()
                .addAll(PRIMITIVE_TYPES.stream()
                        .flatMap(type -> boundaryValues(type).stream())
                        .iterator())
                .add(Variant.ofDouble(0.0))
                // The first integers that do not fit in a narrower type, and the last ones that do
                .addAll(LongStream.of(Byte.MAX_VALUE, Short.MAX_VALUE, Integer.MAX_VALUE)
                        .flatMap(max -> LongStream.of(max, max + 1, -max - 1, -max - 2))
                        .mapToObj(Variant::ofLong)
                        .iterator())
                .build();
        Set<Type> comparedTypes = new HashSet<>();
        for (Type shreddedType : PRIMITIVE_TYPES) {
            PrimitiveSchema fieldSchema = new PrimitiveSchema(shreddedType, true);
            List<Variant> fieldValues = new ArrayList<>(boundaryValues(shreddedType));
            for (int i = 0; i < 1000; i++) {
                fieldValues.add(randomVariant(random, fieldSchema));
            }
            List<Variant> values = fieldValues.stream()
                    .map(value -> Variant.ofObject(ImmutableMap.of(utf8Slice("a"), value)))
                    .collect(toImmutableList());
            VariantBlock shredded = shred(values, new ObjectSchema(ImmutableList.of(new ObjectSchema.Field(utf8Slice("a"), fieldSchema)), true), true);
            // The other values would be evaluated as written
            Block typedValues = ((PrimitiveNode) ((ObjectNode) shredded.getShreddedRoot()).getFieldNode(0)).getTypedValues();
            SelectedPositions positions = toList(IntStream.range(0, values.size()).filter(position -> !typedValues.isNull(position)).toArray());
            assertThat(positions.size()).isGreaterThan(boundaryValues(shreddedType).size());

            for (Type castType : CAST_TYPES) {
                boolean narrowing = isNarrowingIntegerCast(shreddedType, castType);
                if (!isExactCast(shreddedType, castType) && !narrowing) {
                    continue;
                }
                Expression expression = new Cast(field(V, "a"), castType);
                PageProjection original = compile(expression, false);
                Page unshreddedPage = new Page(unshredded(values));
                SelectedPositions castPositions = positions;
                if (narrowing) {
                    // The values that do not fit are evaluated as written
                    castPositions = toList(IntStream.range(0, positions.size())
                            .map(positions::position)
                            .filter(position -> project(original, castType, unshreddedPage, positionsRange(position, 1)).failure().isEmpty())
                            .toArray());
                    assertThat(castPositions.size()).isBetween(100, positions.size() - 100);
                }
                Outcome expected = project(original, castType, unshreddedPage, castPositions);
                assertThat(expected.failure()).isEmpty();
                assertThat(project(compileShreddedOnly(expression), castType, new Page(shredded), castPositions))
                        .describedAs("%s to %s", shreddedType, castType)
                        .isEqualTo(expected);
            }

            for (Variant constant : untypedConstants) {
                assertThat(toShreddedConstant(constant, shreddedType)).isEmpty();
            }
            for (Variant constant : constants) {
                if (toShreddedConstant(constant, shreddedType).isEmpty()) {
                    continue;
                }
                comparedTypes.add(shreddedType);
                List<Expression> arguments = ImmutableList.of(field(V, "a"), new Constant(VARIANT, constant));
                Expression expression = new Call(FUNCTIONS.resolveOperator(EQUAL, ImmutableList.of(VARIANT, VARIANT)), random.nextBoolean() ? arguments : arguments.reversed());
                Outcome expected = project(compile(expression, false), BOOLEAN, new Page(unshredded(values)), positions);
                assertThat(expected.failure()).isEmpty();
                assertThat(project(compileShreddedOnly(expression), BOOLEAN, new Page(shredded), positions))
                        .describedAs("%s = %s", shreddedType, constant.toObject())
                        .isEqualTo(expected);
            }
            assertNotConvertedAndConvert(shredded);
        }
        assertThat(comparedTypes).containsExactlyInAnyOrder(BOOLEAN, TINYINT, SMALLINT, INTEGER, BIGINT, DOUBLE, DATE, TIMESTAMP_MICROS, VARCHAR, UUID);
    }

    /// Returns a projection that fails if it needs the original expression.
    private static PageProjection compileShreddedOnly(Expression expression)
    {
        return compileShredded(
                expression,
                () -> {
                    throw new AssertionError("The original expression was needed");
                },
                _ -> {});
    }

    /// @param columnTypes accepts the types of the columns that the paths are read from, whenever the expression is compiled for them
    private static PageProjection compileShredded(Expression expression, Supplier<PageProjection> originalProjection, Consumer<List<Optional<Type>>> columnTypes)
    {
        VariantPaths paths = extractVariantPaths(expression, LAYOUT).orElseThrow();
        ShreddedVariantPlans<PageProjection> plans = new ShreddedVariantPlans<>(paths, types -> {
            columnTypes.accept(types);
            return FUNCTIONS.getPageFunctionCompiler().compileProjection(
                    paths.rewrite(types, FUNCTIONS.getMetadata(), FUNCTIONS.getPlannerContext().getTypeManager(), SQL_STANDARD),
                    paths.rewrittenLayout(types),
                    SQL_STANDARD,
                    Optional.empty());
        });
        return new ShreddedVariantPageProjection(expression, originalProjection, plans);
    }

    @Test
    void testFindsValueThatDoesNotFit()
    {
        for (Type shreddedType : PRIMITIVE_TYPES) {
            for (Type castType : PRIMITIVE_TYPES) {
                if (!isNarrowingIntegerCast(shreddedType, castType)) {
                    continue;
                }
                // This compares the column without the cast, so it only fails if the reader finds the value
                Expression expression = call(FUNCTIONS.resolveOperator(EQUAL, ImmutableList.of(castType, castType)), new Cast(field(V, "a"), castType), new Constant(castType, 1L));
                PageProjection original = compile(expression, false);
                PageProjection projection = compile(expression, true);
                long firstTooLarge = 1L << (((FixedWidthType) castType).getFixedSize() * Byte.SIZE - 1);
                for (long tooWide : new long[] {firstTooLarge, -firstTooLarge - 1}) {
                    List<Variant> values = IntStream.range(0, 300)
                            .mapToObj(position -> Variant.ofObject(ImmutableMap.of(utf8Slice("a"), integer(shreddedType, position == 250 ? tooWide : position % 100))))
                            .collect(toImmutableList());
                    // Row 150 of the page has the value, and the columns of the page start at an offset
                    Page page = new Page(shred(values, objectSchema("a", shreddedType, "b", VARCHAR), true).getRegion(100, 200));
                    Page unshreddedPage = new Page(unshredded(values).getRegion(100, 200));
                    for (SelectedPositions positions : ImmutableList.of(
                            positionsRange(70, 130),
                            toList(IntStream.range(0, 100).map(index -> index * 2).toArray()))) {
                        Outcome expected = project(original, BOOLEAN, unshreddedPage, positions);
                        assertThat(expected.failure()).isPresent();
                        assertThat(project(projection, BOOLEAN, page, positions))
                                .describedAs("%s to %s", shreddedType, castType)
                                .isEqualTo(expected);
                    }
                }
            }
        }
    }

    private static Variant integer(Type type, long value)
    {
        return switch (type) {
            case SmallintType _ -> Variant.ofShort((short) value);
            case IntegerType _ -> Variant.ofInt((int) value);
            case BigintType _ -> Variant.ofLong(value);
            default -> throw new IllegalArgumentException("Unexpected type: " + type);
        };
    }

    @Test
    void testStopsReadingNarrowingCasts()
    {
        Expression expression = ifExpression(new Cast(field(V, "b"), BOOLEAN), new Cast(field(V, "a"), INTEGER));
        List<Optional<Type>> columns = ImmutableList.of(Optional.of(BOOLEAN), Optional.of(BIGINT));
        // Only the field of the cast is read as a variant
        List<Optional<Type>> castAsVariant = ImmutableList.of(Optional.of(BOOLEAN), Optional.of(VARIANT));

        // A value that does not fit the cast, and one that is not in the column
        for (Variant uncovered : ImmutableList.of(Variant.ofLong(1L << 40), Variant.ofString("x"))) {
            // The first 129 rows have the value
            List<Variant> values = IntStream.range(0, 2049)
                    .mapToObj(position -> Variant.ofObject(ImmutableMap.of(
                            utf8Slice("a"), position < 129 ? uncovered : Variant.ofLong(position),
                            utf8Slice("b"), Variant.ofBoolean(position >= 129))))
                    .collect(toImmutableList());
            Block shredded = shred(values, objectSchema("a", BIGINT, "b", BOOLEAN), true);
            Block unshredded = unshredded(values);

            // Rows without the value do not hide it in later rows
            SelectedPositions covered = positionsRange(1025, 1024);
            for (int start : new int[] {0, 1}) {
                // The same 1024 rows at once, and in batches that start with a single row
                List<SelectedPositions> growing = IntStream.range(0, 10)
                        .mapToObj(exponent -> positionsRange(start + (1 << exponent), 1 << exponent))
                        .collect(toImmutableList());
                for (List<SelectedPositions> batches : ImmutableList.of(
                        ImmutableList.of(covered, positionsRange(start, 1024)),
                        ImmutableList.<SelectedPositions>builder().add(covered, positionsRange(start, 1)).addAll(growing).build())) {
                    List<List<Optional<Type>>> expected = start == 0 ? ImmutableList.of(columns, castAsVariant) : ImmutableList.of(columns);
                    assertThat(readColumns(expression, shredded, unshredded, batches))
                            .describedAs("%s of 1024 rows with %s, in %s batches", 129 - start, uncovered.toObject(), batches.size())
                            .isEqualTo(expected);
                }
            }

            // Every row of a run counts
            assertThat(readColumns(
                    expression,
                    RunLengthEncodedBlock.create(shredded.getSingleValueBlock(0), 1024),
                    RunLengthEncodedBlock.create(unshredded.getSingleValueBlock(0), 1024),
                    ImmutableList.of(positionsRange(0, 1024))))
                    .containsExactly(columns, castAsVariant);
        }
    }

    /// Evaluates the batches in order, and returns the types of the columns they were read from, each time these changed.
    private static List<List<Optional<Type>>> readColumns(Expression expression, Block shredded, Block unshredded, List<SelectedPositions> batches)
    {
        List<List<Optional<Type>>> columnTypes = new ArrayList<>();
        PageProjection original = compile(expression, false);
        PageProjection projection = compileShredded(expression, () -> compile(expression, false), columnTypes::add);
        for (SelectedPositions positions : batches) {
            assertThat(project(projection, expression.type(), new Page(shredded), positions))
                    .isEqualTo(project(original, expression.type(), new Page(unshredded), positions));
        }
        return columnTypes;
    }

    @Test
    void testInexactCasts()
    {
        assertThat(isExactCast(INTEGER, REAL)).isFalse();
        assertThat(isExactCast(BIGINT, DOUBLE)).isFalse();
        assertThat(isExactCast(BIGINT, INTEGER)).isFalse();
        // The scale leaves one digit less before the decimal point
        assertThat(isExactCast(createDecimalType(9, 2), createDecimalType(10, 4))).isFalse();
    }

    @Test
    void testExpressionsWithoutPaths()
    {
        Reference k = new Reference(VARCHAR, "k");
        Map<Symbol, Integer> layout = ImmutableMap.of(Symbol.from(V), 0, Symbol.from(k), 1);
        Expression path = new Cast(field(V, "a"), DOUBLE);
        assertThat(extractVariantPaths(path, layout)).isPresent();
        for (Expression expression : ImmutableList.of(
                call(FUNCTIONS.resolveOperator(ADD, ImmutableList.of(DOUBLE, DOUBLE)), path, call(FUNCTIONS.resolveFunction("random", ImmutableList.of()))),
                // The parameter hides the column
                new Lambda(ImmutableList.of(Symbol.from(V)), path),
                call(FUNCTIONS.resolveOperator(SUBSCRIPT, ImmutableList.of(VARIANT, BIGINT)), V, new Constant(BIGINT, 1L)),
                call(FUNCTIONS.resolveOperator(SUBSCRIPT, ImmutableList.of(VARIANT, VARCHAR)), V, k),
                call(FUNCTIONS.resolveOperator(SUBSCRIPT, ImmutableList.of(VARIANT, VARCHAR)), V, new Constant(VARCHAR, null)))) {
            assertThat(extractVariantPaths(expression, layout))
                    .describedAs(expression.toString())
                    .isEmpty();
        }
    }

    private static List<Variant> boundaryValues(Type type)
    {
        if (type instanceof DecimalType decimalType) {
            BigDecimal max = new BigDecimal(BigInteger.TEN.pow(decimalType.getPrecision()).subtract(BigInteger.ONE), decimalType.getScale());
            return ImmutableList.of(Variant.ofDecimal(max), Variant.ofDecimal(max.negate()));
        }
        return switch (type.getDisplayName()) {
            case "boolean" -> ImmutableList.of(Variant.ofBoolean(true), Variant.ofBoolean(false));
            case "tinyint" -> ImmutableList.of(Variant.ofByte(Byte.MIN_VALUE), Variant.ofByte(Byte.MAX_VALUE));
            case "smallint" -> ImmutableList.of(Variant.ofShort(Short.MIN_VALUE), Variant.ofShort(Short.MAX_VALUE));
            case "integer" -> ImmutableList.of(Variant.ofInt(Integer.MIN_VALUE), Variant.ofInt(Integer.MAX_VALUE));
            case "bigint" -> ImmutableList.of(Variant.ofLong(Long.MIN_VALUE), Variant.ofLong(Long.MAX_VALUE));
            case "real" -> ImmutableList.of(Variant.ofFloat(-0.0f), Variant.ofFloat(Float.MIN_VALUE), Variant.ofFloat(Float.MAX_VALUE), Variant.ofFloat(Float.NEGATIVE_INFINITY), Variant.ofFloat(Float.NaN));
            case "double" -> ImmutableList.of(Variant.ofDouble(-0.0), Variant.ofDouble(Double.MIN_VALUE), Variant.ofDouble(Double.MAX_VALUE), Variant.ofDouble(Double.NEGATIVE_INFINITY), Variant.ofDouble(Double.NaN));
            case "date" -> ImmutableList.of(Variant.ofDate(Integer.MIN_VALUE), Variant.ofDate(-1), Variant.ofDate(Integer.MAX_VALUE));
            case "timestamp(6)" -> ImmutableList.of(Variant.ofTimestampMicrosNtz(-1), Variant.ofTimestampMicrosNtz(1));
            case "timestamp(9)" -> ImmutableList.of(Variant.ofTimestampNanosNtz(Long.MIN_VALUE), Variant.ofTimestampNanosNtz(-1), Variant.ofTimestampNanosNtz(Long.MAX_VALUE));
            case "timestamp(6) with time zone" -> ImmutableList.of(Variant.ofTimestampMicrosUtc(-1), Variant.ofTimestampMicrosUtc(1));
            case "timestamp(9) with time zone" -> ImmutableList.of(Variant.ofTimestampNanosUtc(Long.MIN_VALUE), Variant.ofTimestampNanosUtc(-1), Variant.ofTimestampNanosUtc(Long.MAX_VALUE));
            case "uuid" -> ImmutableList.of(Variant.ofUuid(new UUID(0, 0)), Variant.ofUuid(new UUID(-1, -1)));
            // A string of 64 or more bytes has another encoding
            case "varchar" -> ImmutableList.of(Variant.ofString(""), Variant.ofString("x".repeat(64)));
            default -> ImmutableList.of();
        };
    }

    @Test
    void testReadsShreddedColumns()
    {
        ObjectSchema schema = objectSchema("a", BIGINT, "b", VARCHAR);
        List<Variant> values = IntStream.range(0, 100)
                .mapToObj(position -> Variant.ofObject(ImmutableMap.of(
                        utf8Slice("a"), position == 7 ? Variant.NULL_VALUE : Variant.ofLong(position),
                        utf8Slice("b"), Variant.ofString("value"))))
                .collect(toImmutableList());
        VariantBlock shredded = shred(values, schema, true);
        ObjectNode root = (ObjectNode) shredded.getShreddedRoot();
        Block a = ((PrimitiveNode) root.getFieldNode(0)).getTypedValues();
        Block b = createStringDictionaryBlock(0, 100, 2);
        VariantBlock block = VariantBlock.createShredded(
                100,
                shredded.getShreddedMetadata(),
                schema,
                new ObjectNode(100, Optional.empty(), Optional.empty(), new PrimitiveNode[] {(PrimitiveNode) root.getFieldNode(0), new PrimitiveNode(Optional.empty(), b)}),
                Optional.empty());

        assertThat(projectAll(compile(new Cast(field(V, "a"), BIGINT), true), block)).isSameAs(a);
        assertThat(projectAll(compile(new Cast(field(V, "b"), VARCHAR), true), block)).isSameAs(b);
        assertThat(((PrimitiveNode) ((VariantBlock) projectAll(compile(field(V, "a"), true), block)).getShreddedRoot()).getTypedValues()).isSameAs(a);
        // Evaluated once for each value of the dictionary
        PageProjection reverse = compile(call(FUNCTIONS.resolveFunction("reverse", fromTypes(VARCHAR)), new Cast(field(V, "b"), VARCHAR)), true);
        Block reversedDictionary = ((DictionaryBlock) projectAll(reverse, block)).getDictionary();
        assertThat(reversedDictionary.getPositionCount()).isEqualTo(2);
        // Values are not evaluated again after a page of a file that has another column type
        projectAll(reverse, shred(values, objectSchema("a", BIGINT, "b", BIGINT), true));
        assertThat(((DictionaryBlock) projectAll(reverse, block)).getDictionary()).isSameAs(reversedDictionary);
        assertNotConvertedAndConvert(block);

        // The value under a null does not have to fit the type of the cast
        Expression narrowed = new Cast(field(V, "a"), INTEGER);
        Block integers = new LongArrayBlock(10, Optional.of(new long[] {0b11_1111_1101}), new long[] {0, 1L << 40, 2, 3, 4, 5, 6, 7, 8, 9});
        assertThat(toValues(INTEGER, projectAll(compileShreddedOnly(narrowed), createIntegersBlock(integers)))).containsExactly(0, null, 2, 3, 4, 5, 6, 7, 8, 9);
    }

    private static ObjectSchema objectSchema(String firstName, Type firstType, String secondName, Type secondType)
    {
        return new ObjectSchema(
                ImmutableList.of(
                        new ObjectSchema.Field(utf8Slice(firstName), new PrimitiveSchema(firstType, true)),
                        new ObjectSchema.Field(utf8Slice(secondName), new PrimitiveSchema(secondType, true))),
                true);
    }

    @Test
    void testCompilesOncePerColumnType()
    {
        PageFunctionCompiler compiler = FUNCTIONS.getPageFunctionCompiler(100);
        Expression expression = call(FUNCTIONS.resolveOperator(ADD, ImmutableList.of(BIGINT, BIGINT)), new Cast(field(V, "b"), BIGINT), new Constant(BIGINT, 1L));
        Supplier<PageProjection> projections = compiler.compileProjection(expression, LAYOUT, SQL_STANDARD, Optional.empty());
        List<Variant> values = ImmutableList.of(Variant.ofObject(ImmutableMap.of(utf8Slice("b"), Variant.ofLong(1))));
        VariantBlock block = shred(values, objectSchema("a", VARCHAR, "b", BIGINT), true);
        VariantBlock otherBlock = shred(values, objectSchema("b", BIGINT, "c", VARCHAR), true);

        PageProjection projection = projections.get();
        assertThat(compiler.getProjectionCache().getRequestCount()).isEqualTo(0);
        assertThat(BIGINT.getLong(projectAll(projection, block), 0)).isEqualTo(2);
        assertThat(compiler.getProjectionCache().getRequestCount()).isEqualTo(1);

        // Neither an equal schema, another schema with the same column type, nor another driver compiles the expression again
        assertThat(BIGINT.getLong(projectAll(projection, copyViaExchange(block)), 0)).isEqualTo(2);
        assertThat(BIGINT.getLong(projectAll(projection, otherBlock), 0)).isEqualTo(2);
        assertThat(BIGINT.getLong(projectAll(projections.get(), otherBlock), 0)).isEqualTo(2);
        assertThat(compiler.getProjectionCache().getRequestCount()).isEqualTo(1);
        assertNotConvertedAndConvert(block);
        assertNotConvertedAndConvert(otherBlock);

        // The original expression is compiled when a page first needs it, once for all drivers
        Block unshreddedBlock = unshredded(values);
        assertThat(BIGINT.getLong(projectAll(projection, unshreddedBlock), 0)).isEqualTo(2);
        assertThat(BIGINT.getLong(projectAll(projections.get(), unshreddedBlock), 0)).isEqualTo(2);
        assertThat(compiler.getProjectionCache().getRequestCount()).isEqualTo(2);
    }

    @Test
    void testCompilerFailure()
    {
        Expression expression = new Cast(field(V, "a"), BIGINT);
        VariantPaths paths = extractVariantPaths(expression, LAYOUT).orElseThrow();
        AtomicInteger compiled = new AtomicInteger();
        ShreddedVariantPlans<PageProjection> plans = new ShreddedVariantPlans<>(paths, _ -> {
            compiled.incrementAndGet();
            throw new TrinoException(QUERY_EXCEEDED_COMPILER_LIMIT, "Expression is too complex");
        });
        VariantBlock block = shred(ImmutableList.of(Variant.ofObject(ImmutableMap.of(utf8Slice("a"), Variant.ofLong(1)))), objectSchema("a", BIGINT, "b", VARCHAR), true);

        // The original expression is evaluated instead, and other drivers do not try again
        for (int driver = 0; driver < 2; driver++) {
            PageProjection projection = new ShreddedVariantPageProjection(expression, () -> compile(expression, false), plans);
            for (int page = 0; page < 2; page++) {
                assertThat(BIGINT.getLong(projectAll(projection, block), 0)).isEqualTo(1);
            }
        }
        assertThat(compiled).hasValue(1);

        // Any other failure fails the query, and is not remembered
        for (TrinoException failure : ImmutableList.of(
                new TrinoException(COMPILER_ERROR, new InterruptedException()),
                new TrinoException(GENERIC_INTERNAL_ERROR, "Broken"))) {
            compiled.set(0);
            ShreddedVariantPlans<PageProjection> failingPlans = new ShreddedVariantPlans<>(paths, _ -> {
                compiled.incrementAndGet();
                throw failure;
            });
            for (int driver = 0; driver < 2; driver++) {
                PageProjection projection = new ShreddedVariantPageProjection(expression, () -> compile(expression, false), failingPlans);
                assertThatThrownBy(() -> projectAll(projection, block)).isSameAs(failure);
            }
            assertThat(compiled).hasValue(2);
        }

        // A failure to compile the original expression for a part of the rows is not followed by another attempt
        compiled.set(0);
        TrinoException failure = new TrinoException(COMPILER_ERROR, "Broken");
        PageProjection projection = compileShredded(
                expression,
                () -> {
                    compiled.incrementAndGet();
                    throw failure;
                },
                _ -> {});
        assertThatThrownBy(() -> projectAll(projection, columnsWithOneSeven().getLast())).isSameAs(failure);
        assertThat(compiled).hasValue(1);
    }

    @Test
    void testFirstFailureOfMixedPage()
    {
        // The object in row 2 is not in the shredded column, and can not be cast. The shredded rows are evaluated first, and fail
        // with a division by zero in row 5.
        List<Variant> values = IntStream.range(0, 10)
                .mapToObj(position -> Variant.ofObject(ImmutableMap.of(utf8Slice("a"), switch (position) {
                    case 2 -> Variant.EMPTY_OBJECT;
                    case 5 -> Variant.ofLong(0);
                    default -> Variant.ofLong(1);
                })))
                .collect(toImmutableList());
        Expression expression = call(FUNCTIONS.resolveOperator(DIVIDE, ImmutableList.of(BIGINT, BIGINT)), new Constant(BIGINT, 10L), new Cast(field(V, "a"), BIGINT));
        Page page = new Page(shred(values, objectSchema("a", BIGINT, "b", VARCHAR), true));
        PageProjection projection = compile(expression, true);
        assertThat(project(projection, BIGINT, page, positionsRange(3, 7)).failure().orElseThrow()).contains("Division by zero");
        assertThat(project(projection, BIGINT, page, positionsRange(0, 10)).failure().orElseThrow()).contains("cast to BIGINT");
    }

    @Test
    void testDoesNotLoadConditionalVariant()
    {
        PageProjection projection = compile(new Coalesce(N, new Cast(field(V, "a"), BIGINT)), true);
        Block n = createLongsBlock(1, 2, 3);
        TestingSourcePage page = new TestingSourcePage(3, null, null, n);
        Block result = projection.project(SESSION, projection.getInputChannels().getInputChannels(page), positionsRange(0, 3));
        assertThat(BIGINT.getLong(result, 2)).isEqualTo(3);
        assertThat(page.wasLoaded(0)).isFalse();

        // The first variant is always loaded, so it is read from the shredded column
        projection = compile(new Coalesce(new Cast(field(V, "a"), BIGINT), new Cast(field(W, "a"), BIGINT)), true);
        VariantBlock v = shred(ImmutableList.of(Variant.ofObject(ImmutableMap.of(utf8Slice("a"), Variant.ofLong(5)))), objectSchema("a", BIGINT, "b", VARCHAR), true);
        page = new TestingSourcePage(1, v, null, null);
        result = projection.project(SESSION, projection.getInputChannels().getInputChannels(page), positionsRange(0, 1));
        assertThat(BIGINT.getLong(result, 0)).isEqualTo(5);
        assertThat(page.wasLoaded(1)).isFalse();
        assertNotConvertedAndConvert(v);
    }

    @Test
    void testLoadFailure()
    {
        // Only the row with 7 needs the other column
        Expression isSeven = call(FUNCTIONS.resolveOperator(EQUAL, ImmutableList.of(BIGINT, BIGINT)), new Cast(field(V, "a"), BIGINT), new Constant(BIGINT, 7L));
        Expression expression = ifExpression(isSeven, N);
        for (Block v : columnsWithOneSeven()) {
            PageProjection projection = compile(expression, true);
            FailingSourcePage page = new FailingSourcePage(2, 10, v, null, createLongSequenceBlock(0, 10));
            assertThatThrownBy(() -> projection.project(SESSION, projection.getInputChannels().getInputChannels(page), positionsRange(0, 10)))
                    .hasMessage("Failed to load column");
            // The original expression is not evaluated after the failure
            assertThat(page.loads()).isEqualTo(1);
        }
    }

    @Test
    void testInterruptionSkipsFallback()
    {
        PageProjection projection = compileShreddedOnly(call(FUNCTIONS.resolveOperator(DIVIDE, ImmutableList.of(BIGINT, BIGINT)), new Constant(BIGINT, 10L), new Cast(field(V, "a"), BIGINT)));
        VariantBlock block = createIntegersBlock(createLongsBlock(1L, 2L));
        try {
            Thread.currentThread().interrupt();
            assertThatThrownBy(() -> projectAll(projection, block))
                    .hasMessage("Page processing was interrupted");
            assertThat(Thread.currentThread().isInterrupted()).isTrue();
        }
        finally {
            Thread.interrupted();
        }
    }

    private static PageProjection compile(Expression expression, boolean columnarProjectionEnabled)
    {
        return FUNCTIONS.getPageFunctionCompiler().compileProjection(expression, LAYOUT, SQL_STANDARD, Optional.empty(), columnarProjectionEnabled).get();
    }

    private static Block projectAll(PageProjection projection, Block block)
    {
        SourcePage input = projection.getInputChannels().getInputChannels(SourcePage.create(block));
        return projection.project(SESSION, input, positionsRange(0, block.getPositionCount()));
    }

    /// The values of an evaluation, or the error it failed with.
    private record Outcome(List<Object> values, Optional<String> failure) {}

    private static Outcome project(PageProjection projection, Type type, Page page, SelectedPositions positions)
    {
        try {
            SourcePage input = projection.getInputChannels().getInputChannels(SourcePage.create(page));
            Block result = projection.project(SESSION, input, positions);
            assertThat(result.getPositionCount()).isEqualTo(positions.size());
            return new Outcome(toValues(type, result), Optional.empty());
        }
        catch (RuntimeException e) {
            return new Outcome(ImmutableList.of(), Optional.of(describeFailure(e)));
        }
    }

    private static Outcome process(PageProcessor processor, Type type, Page page)
    {
        try {
            List<Object> values = new ArrayList<>();
            processor.process(SESSION, newSimpleAggregatedMemoryContext().newLocalMemoryContext("test"), SourcePage.create(page))
                    .forEachRemaining(output -> output.ifPresent(outputPage -> values.addAll(toValues(type, outputPage.getBlock(0)))));
            return new Outcome(values, Optional.empty());
        }
        catch (RuntimeException e) {
            return new Outcome(ImmutableList.of(), Optional.of(describeFailure(e)));
        }
    }

    private static List<Object> toValues(Type type, Block block)
    {
        List<Object> values = new ArrayList<>();
        for (int position = 0; position < block.getPositionCount(); position++) {
            Object value = type.getObjectValue(block, position);
            // Variant equality ignores differences such as the width of integers, and NaN is not equal to itself. The object of a
            // Variant null is null, so the list tells it from a SQL null.
            values.add(value instanceof Variant variant ? Collections.singletonList(variant.toObject()) : value);
        }
        return values;
    }

    private static final class TestingPageFilter
            implements PageFilter
    {
        private SelectedPositions positions;

        public void setPositions(SelectedPositions positions)
        {
            this.positions = positions;
        }

        @Override
        public boolean isDeterministic()
        {
            return true;
        }

        @Override
        public InputChannels getInputChannels()
        {
            return new InputChannels();
        }

        @Override
        public SelectedPositions filter(ConnectorSession session, SourcePage page, SelectedPositions activePositions)
        {
            return positions;
        }
    }
}
