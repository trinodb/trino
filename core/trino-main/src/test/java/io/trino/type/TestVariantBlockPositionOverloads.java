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
package io.trino.type;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import io.airlift.slice.Slice;
import io.airlift.slice.Slices;
import io.trino.json.Json;
import io.trino.metadata.FunctionManager;
import io.trino.metadata.SqlScalarFunction;
import io.trino.metadata.TestingFunctionResolution;
import io.trino.operator.scalar.annotations.ScalarFromAnnotationsParser;
import io.trino.spi.TrinoException;
import io.trino.spi.block.Block;
import io.trino.spi.block.RunLengthEncodedBlock;
import io.trino.spi.block.ShreddedVariantNode.PrimitiveNode;
import io.trino.spi.block.ValueBlock;
import io.trino.spi.block.VariableWidthBlockBuilder;
import io.trino.spi.block.VariantBlock;
import io.trino.spi.block.VariantBlockBuilder;
import io.trino.spi.block.VariantShreddingSchema;
import io.trino.spi.block.VariantShreddingSchema.PrimitiveSchema;
import io.trino.spi.function.InvocationConvention.InvocationArgumentConvention;
import io.trino.spi.function.InvocationConvention.InvocationReturnConvention;
import io.trino.spi.function.OperatorType;
import io.trino.spi.type.LongTimestamp;
import io.trino.spi.type.LongTimestampWithTimeZone;
import io.trino.spi.type.Type;
import io.trino.spi.type.TypeTemplate;
import io.trino.spi.type.UuidType;
import io.trino.spi.variant.Header;
import io.trino.spi.variant.Metadata;
import io.trino.spi.variant.Variant;
import org.junit.jupiter.api.Test;

import java.lang.invoke.MethodHandle;
import java.time.LocalDate;
import java.util.Arrays;
import java.util.List;
import java.util.Optional;
import java.util.Random;
import java.util.Set;
import java.util.UUID;
import java.util.stream.Stream;

import static io.airlift.slice.Slices.utf8Slice;
import static io.trino.block.ShreddedVariantTesting.FIELD_NAMES;
import static io.trino.block.ShreddedVariantTesting.PRIMITIVE_TYPES;
import static io.trino.block.ShreddedVariantTesting.assertNotConvertedAndConvert;
import static io.trino.block.ShreddedVariantTesting.randomShreddingSchema;
import static io.trino.block.ShreddedVariantTesting.randomVariant;
import static io.trino.block.ShreddedVariantTesting.shred;
import static io.trino.metadata.OperatorNameUtil.mangleOperatorName;
import static io.trino.operator.AnnotationEngineAssertions.assertHasNativeChoice;
import static io.trino.spi.StandardErrorCode.INVALID_CAST_ARGUMENT;
import static io.trino.spi.StandardErrorCode.INVALID_FUNCTION_ARGUMENT;
import static io.trino.spi.function.InvocationConvention.InvocationArgumentConvention.NEVER_NULL;
import static io.trino.spi.function.InvocationConvention.InvocationArgumentConvention.VALUE_BLOCK_POSITION_NOT_NULL;
import static io.trino.spi.function.InvocationConvention.InvocationReturnConvention.FAIL_ON_NULL;
import static io.trino.spi.function.InvocationConvention.InvocationReturnConvention.NULLABLE_RETURN;
import static io.trino.spi.function.InvocationConvention.simpleConvention;
import static io.trino.spi.function.OperatorType.CAST;
import static io.trino.spi.function.OperatorType.SUBSCRIPT;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.BooleanType.BOOLEAN;
import static io.trino.spi.type.DateType.DATE;
import static io.trino.spi.type.DoubleType.DOUBLE;
import static io.trino.spi.type.IntegerType.INTEGER;
import static io.trino.spi.type.RealType.REAL;
import static io.trino.spi.type.SmallintType.SMALLINT;
import static io.trino.spi.type.TimeType.TIME_MICROS;
import static io.trino.spi.type.TimestampType.TIMESTAMP_MICROS;
import static io.trino.spi.type.TimestampType.TIMESTAMP_NANOS;
import static io.trino.spi.type.TimestampWithTimeZoneType.TIMESTAMP_TZ_MICROS;
import static io.trino.spi.type.TimestampWithTimeZoneType.TIMESTAMP_TZ_MILLIS;
import static io.trino.spi.type.TinyintType.TINYINT;
import static io.trino.spi.type.TypeTemplates.fromTypeDescriptor;
import static io.trino.spi.type.VarbinaryType.VARBINARY;
import static io.trino.spi.type.VarcharType.VARCHAR;
import static io.trino.spi.type.VariantType.VARIANT;
import static io.trino.spi.variant.Metadata.EMPTY_METADATA_SLICE;
import static io.trino.sql.analyzer.TypeDescriptorProvider.fromTypes;
import static io.trino.sql.analyzer.TypeDescriptorTranslator.parseTypeTemplate;
import static io.trino.testing.assertions.TrinoExceptionAssert.assertTrinoExceptionThrownBy;
import static io.trino.type.JsonType.JSON;
import static io.trino.type.TestVariantType.createTruncatedShortStringBlock;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

final class TestVariantBlockPositionOverloads
{
    private static final TestingFunctionResolution RESOLUTION = new TestingFunctionResolution();
    private static final FunctionManager FUNCTION_MANAGER = RESOLUTION.getPlannerContext().getFunctionManager();
    private static final List<MethodHandle> UNARY_FUNCTIONS = Stream.concat(
                    Stream.of(resolveFunction("variant_is_null", List.of(VARIANT), FAIL_ON_NULL, VALUE_BLOCK_POSITION_NOT_NULL)),
                    Stream.of(BOOLEAN, TINYINT, SMALLINT, INTEGER, BIGINT, REAL, DOUBLE, VARCHAR, VARBINARY, DATE, UuidType.UUID, JSON, TIME_MICROS, TIMESTAMP_MICROS, TIMESTAMP_NANOS, TIMESTAMP_TZ_MILLIS, TIMESTAMP_TZ_MICROS)
                            .map(type -> resolveCast(VARIANT, type, VALUE_BLOCK_POSITION_NOT_NULL)))
            .toList();
    private static final MethodHandle ARRAY_SUBSCRIPT = resolveOperator(SUBSCRIPT, List.of(VARIANT, BIGINT), FAIL_ON_NULL, VALUE_BLOCK_POSITION_NOT_NULL, NEVER_NULL);
    private static final MethodHandle OBJECT_SUBSCRIPT = resolveOperator(SUBSCRIPT, List.of(VARIANT, VARCHAR), NULLABLE_RETURN, VALUE_BLOCK_POSITION_NOT_NULL, NEVER_NULL);

    @Test
    void testNativeBlockPositionChoicesRegistered()
    {
        TypeTemplate variantTemplate = fromTypeDescriptor(VARIANT.getTypeDescriptor());
        TypeTemplate bigintTemplate = fromTypeDescriptor(BIGINT.getTypeDescriptor());
        TypeTemplate varcharTemplate = fromTypeDescriptor(VARCHAR.getTypeDescriptor());

        List<SqlScalarFunction> variantFunctions = ScalarFromAnnotationsParser.parseFunctionDefinitions(VariantFunctions.class);
        assertHasNativeChoice(
                variantFunctions,
                "variant_is_null",
                Optional.of(fromTypeDescriptor(BOOLEAN.getTypeDescriptor())),
                List.of(variantTemplate),
                List.of(VALUE_BLOCK_POSITION_NOT_NULL));

        List<SqlScalarFunction> variantOperators = ScalarFromAnnotationsParser.parseFunctionDefinitions(VariantOperators.class);
        assertHasNativeChoice(variantOperators, mangleOperatorName(SUBSCRIPT), Optional.of(variantTemplate), List.of(variantTemplate, bigintTemplate), List.of(VALUE_BLOCK_POSITION_NOT_NULL, NEVER_NULL));
        assertHasNativeChoice(variantOperators, mangleOperatorName(SUBSCRIPT), Optional.of(variantTemplate), List.of(variantTemplate, varcharTemplate), List.of(VALUE_BLOCK_POSITION_NOT_NULL, NEVER_NULL));
        for (Type targetType : List.of(BOOLEAN, TINYINT, SMALLINT, INTEGER, BIGINT, REAL, DOUBLE, VARCHAR, VARBINARY, DATE, UuidType.UUID, JSON)) {
            assertHasNativeChoice(
                    variantOperators,
                    mangleOperatorName(CAST),
                    Optional.of(fromTypeDescriptor(targetType.getTypeDescriptor())),
                    List.of(variantTemplate),
                    List.of(VALUE_BLOCK_POSITION_NOT_NULL));
        }

        assertHasNativeChoice(
                ScalarFromAnnotationsParser.parseFunctionDefinition(VariantOperators.VariantToTimeCast.class),
                mangleOperatorName(CAST),
                Optional.of(parseTypeTemplate("time(p)", Set.of(), Set.of("p"))),
                List.of(variantTemplate),
                List.of(VALUE_BLOCK_POSITION_NOT_NULL));
        assertHasNativeChoice(
                ScalarFromAnnotationsParser.parseFunctionDefinition(VariantOperators.VariantToTimestampCast.class),
                mangleOperatorName(CAST),
                Optional.of(parseTypeTemplate("timestamp(p)", Set.of(), Set.of("p"))),
                List.of(variantTemplate),
                List.of(VALUE_BLOCK_POSITION_NOT_NULL));
        assertHasNativeChoice(
                ScalarFromAnnotationsParser.parseFunctionDefinition(VariantOperators.VariantToTimestampWithTimeZoneCasts.class),
                mangleOperatorName(CAST),
                Optional.of(parseTypeTemplate("timestamp(p) with time zone", Set.of(), Set.of("p"))),
                List.of(variantTemplate),
                List.of(VALUE_BLOCK_POSITION_NOT_NULL));
    }

    @Test
    void testVariantBlockPositionOverloadsOnRegionsMatchPlainOverloads()
            throws Throwable
    {
        Variant nestedObject = Variant.ofObject(ImmutableMap.of(utf8Slice("inner"), Variant.ofString("value")));
        Variant nestedArray = Variant.ofArray(ImmutableList.of(Variant.ofInt(100), Variant.ofString("nested")));
        Variant object = Variant.ofObject(ImmutableMap.of(
                utf8Slice("number"), Variant.ofLong(42),
                utf8Slice("nestedObject"), nestedObject,
                utf8Slice("nestedArray"), nestedArray));
        Variant emptyObject = Variant.ofObject(ImmutableMap.of());
        Variant array = Variant.ofArray(ImmutableList.of(Variant.ofInt(10), nestedObject, nestedArray));
        UUID deterministicUuid = UUID.fromString("123e4567-e89b-12d3-a456-426614174000");

        int nullPos = 0;
        int booleanPos = 1;
        int tinyintPos = 2;
        int smallintPos = 3;
        int integerPos = 4;
        int bigintPos = 5;
        int realPos = 6;
        int doublePos = 7;
        int varcharPos = 8;
        int varbinaryPos = 9;
        int datePos = 10;
        int uuidPos = 11;
        int objectPos = 12;
        int emptyObjectPos = 13;
        int arrayPos = 14;
        int timePos = 15;
        int timestampPos = 16;
        int timestampTzPos = 17;

        List<Variant> entries = ImmutableList.of(
                Variant.ofString("leading skipped row"), // skipped by region offset
                Variant.NULL_VALUE,
                Variant.ofBoolean(true),
                Variant.ofByte((byte) 7),
                Variant.ofShort((short) 300),
                Variant.ofInt(100_000),
                Variant.ofLong(10_000_000_000L),
                Variant.ofFloat(1.5f),
                Variant.ofDouble(2.5),
                Variant.ofString("abc"),
                Variant.ofBinary(utf8Slice("bin")),
                Variant.ofDate(LocalDate.of(2025, 1, 2)),
                Variant.ofUuid(deterministicUuid),
                object,
                emptyObject,
                array,
                Variant.ofTimeMicrosNtz(123_456L),
                Variant.ofTimestampMicrosNtz(1_000_000L),
                Variant.ofTimestampMicrosUtc(2_000_000L));

        VariantBlockBuilder builder = new VariantBlockBuilder(null, entries.size());
        entries.forEach(builder::writeEntry);
        VariantBlock fullBlock = builder.buildValueBlock();
        VariantBlock region = fullBlock.getRegion(1, entries.size() - 1);

        MethodHandle isNullBlock = resolveFunction("variant_is_null", List.of(VARIANT), FAIL_ON_NULL, VALUE_BLOCK_POSITION_NOT_NULL);
        MethodHandle isNullPlain = resolveFunction("variant_is_null", List.of(VARIANT), FAIL_ON_NULL, NEVER_NULL);
        for (int position = 0; position < region.getPositionCount(); position++) {
            assertThat((boolean) isNullBlock.invokeExact((ValueBlock) region, position))
                    .isEqualTo((boolean) isNullPlain.invokeExact(region.getVariant(position)));
        }

        MethodHandle arraySubscriptBlock = resolveOperator(SUBSCRIPT, List.of(VARIANT, BIGINT), FAIL_ON_NULL, VALUE_BLOCK_POSITION_NOT_NULL, NEVER_NULL);
        MethodHandle arraySubscriptPlain = resolveOperator(SUBSCRIPT, List.of(VARIANT, BIGINT), FAIL_ON_NULL, NEVER_NULL, NEVER_NULL);
        assertThat((Variant) arraySubscriptBlock.invokeExact((ValueBlock) region, arrayPos, 1L))
                .isEqualTo((Variant) arraySubscriptPlain.invokeExact(array, 1L));
        assertThat((Variant) arraySubscriptBlock.invokeExact((ValueBlock) region, arrayPos, 2L))
                .isEqualTo(nestedObject);
        assertThat((Variant) arraySubscriptBlock.invokeExact((ValueBlock) region, arrayPos, 3L))
                .isEqualTo(nestedArray);
        assertTrinoExceptionThrownBy(() -> {
            Variant _ = (Variant) arraySubscriptBlock.invokeExact((ValueBlock) region, objectPos, 1L);
        }).hasErrorCode(INVALID_FUNCTION_ARGUMENT)
                .hasMessage("VARIANT value is object, not an array");

        MethodHandle objectSubscriptBlock = resolveOperator(SUBSCRIPT, List.of(VARIANT, VARCHAR), NULLABLE_RETURN, VALUE_BLOCK_POSITION_NOT_NULL, NEVER_NULL);
        MethodHandle objectSubscriptPlain = resolveOperator(SUBSCRIPT, List.of(VARIANT, VARCHAR), NULLABLE_RETURN, NEVER_NULL, NEVER_NULL);
        for (String field : List.of("number", "nestedObject", "nestedArray", "missing")) {
            Slice fieldName = utf8Slice(field);
            assertThat((Variant) objectSubscriptBlock.invokeExact((ValueBlock) region, objectPos, fieldName))
                    .isEqualTo((Variant) objectSubscriptPlain.invokeExact(object, fieldName));
        }
        assertThat((Variant) objectSubscriptBlock.invokeExact((ValueBlock) region, emptyObjectPos, utf8Slice("any"))).isNull();
        assertTrinoExceptionThrownBy(() -> {
            Variant _ = (Variant) objectSubscriptBlock.invokeExact((ValueBlock) region, arrayPos, utf8Slice("number"));
        }).hasErrorCode(INVALID_FUNCTION_ARGUMENT)
                .hasMessage("VARIANT value is array, not an object");

        // Empty-object subscript must return null without populating the metadata cache
        VariantBlockBuilder coldEmptyObjectBuilder = new VariantBlockBuilder(null, 1);
        coldEmptyObjectBuilder.writeEntry(Variant.from(Metadata.of(List.of(utf8Slice("unused"))), emptyObject.data()));
        VariantBlock coldEmptyObjectBlock = coldEmptyObjectBuilder.buildValueBlock();
        long coldRetainedSize = coldEmptyObjectBlock.getRetainedSizeInBytes();
        assertThat((Variant) objectSubscriptBlock.invokeExact((ValueBlock) coldEmptyObjectBlock, 0, utf8Slice("unused"))).isNull();
        assertThat(coldEmptyObjectBlock.getRetainedSizeInBytes()).isEqualTo(coldRetainedSize);

        assertCastMatchesPlain(region, nullPos, BOOLEAN);
        assertCastMatchesPlain(region, booleanPos, BOOLEAN);
        assertCastMatchesPlain(region, tinyintPos, TINYINT);
        assertCastMatchesPlain(region, smallintPos, SMALLINT);
        assertCastMatchesPlain(region, integerPos, INTEGER);
        assertCastMatchesPlain(region, bigintPos, BIGINT);
        assertCastMatchesPlain(region, realPos, REAL);
        assertCastMatchesPlain(region, doublePos, DOUBLE);
        assertCastMatchesPlain(region, varcharPos, VARCHAR);
        assertCastMatchesPlain(region, varbinaryPos, VARBINARY);
        assertCastMatchesPlain(region, datePos, DATE);
        assertCastMatchesPlain(region, uuidPos, UuidType.UUID);
        assertCastMatchesPlain(region, objectPos, JSON);
        assertCastMatchesPlain(region, varcharPos, JSON);
        assertCastMatchesPlain(region, timePos, TIME_MICROS);
        assertCastMatchesPlain(region, timestampPos, TIMESTAMP_MICROS);
        assertCastMatchesPlain(region, timestampPos, TIMESTAMP_NANOS);
        assertCastMatchesPlain(region, timestampTzPos, TIMESTAMP_TZ_MILLIS);
        assertCastMatchesPlain(region, timestampTzPos, TIMESTAMP_TZ_MICROS);
    }

    @Test
    void testShreddedVariantMatchesUnshredded()
            throws Throwable
    {
        for (int seed = 0; seed < 20; seed++) {
            Random random = new Random(seed);
            VariantShreddingSchema schema = randomShreddingSchema(random, 2);
            List<Variant> values = Stream.generate(() -> randomVariant(random, schema)).limit(20).toList();
            assertSameOutcomes("seed " + seed, shredRegion(values, schema, random.nextInt(4) != 0), values);
        }

        for (Type type : PRIMITIVE_TYPES) {
            Random random = new Random(0);
            PrimitiveSchema schema = new PrimitiveSchema(type, true);
            List<Variant> values = Stream.generate(() -> randomVariant(random, schema)).limit(20).toList();
            assertSameOutcomes("type " + type, shredRegion(values, schema, true), values);

            // A row without a typed or an untyped value is a Variant null
            for (Optional<Block> untypedValues : List.of(Optional.<Block>empty(), Optional.of(RunLengthEncodedBlock.create(VARBINARY, null, 1)))) {
                VariantBlock missingValue = VariantBlock.createShredded(
                        1,
                        RunLengthEncodedBlock.create(VARBINARY, EMPTY_METADATA_SLICE, 1),
                        schema,
                        new PrimitiveNode(untypedValues, RunLengthEncodedBlock.create(type, null, 1)),
                        Optional.empty());
                assertSameOutcomes("missing value of type " + type, missingValue, List.of(Variant.NULL_VALUE));
            }
        }
    }

    /// Returns a region that starts after the first row of the shredded columns
    private static VariantBlock shredRegion(List<Variant> values, VariantShreddingSchema schema, boolean completeMetadata)
    {
        List<Variant> rows = ImmutableList.<Variant>builder().add(values.getLast()).addAll(values).build();
        return shred(rows, schema, completeMetadata).getRegion(1, values.size());
    }

    private static void assertSameOutcomes(String description, VariantBlock shredded, List<Variant> values)
            throws Throwable
    {
        VariantBlockBuilder builder = new VariantBlockBuilder(null, values.size());
        values.forEach(builder::writeEntry);
        VariantBlock unshredded = builder.buildValueBlock();

        for (int position = 0; position < values.size(); position++) {
            for (MethodHandle function : UNARY_FUNCTIONS) {
                assertSameOutcome(description, function, shredded, unshredded, position);
            }
            for (long index = 0; index <= 4; index++) {
                assertSameOutcome(description, ARRAY_SUBSCRIPT, shredded, unshredded, position, index);
            }
            for (Slice name : FIELD_NAMES) {
                assertSameOutcome(description, OBJECT_SUBSCRIPT, shredded, unshredded, position, name);
            }
            assertSameOutcome(description, OBJECT_SUBSCRIPT, shredded, unshredded, position, utf8Slice("missing"));
        }
        // A new region of the same columns has the same size, unless the functions made a copy of the columns for this one
        assertThat(shredded.getRetainedSizeInBytes()).isEqualTo(shredded.getRegion(0, values.size() - 1).getRetainedSizeInBytes());
        assertNotConvertedAndConvert(shredded);
    }

    private static void assertSameOutcome(String description, MethodHandle function, VariantBlock shredded, VariantBlock unshredded, int position, Object... arguments)
            throws Throwable
    {
        assertThat(invokeForOutcome(function, shredded, position, arguments))
                .as("%s, function %s, position %s, value %s, arguments %s", description, function, position, unshredded.getVariant(position), Arrays.toString(arguments))
                .isEqualTo(invokeForOutcome(function, unshredded, position, arguments));
    }

    /// Returns the result of the function, or the error code and message if it fails
    private static Object invokeForOutcome(MethodHandle function, VariantBlock block, int position, Object... arguments)
            throws Throwable
    {
        try {
            Object result = function.invokeWithArguments(ImmutableList.builder().add(block, position).add(arguments).build());
            // Variant equality ignores differences such as the width of integers, and NaN is not equal to itself
            return result instanceof Variant variant ? Optional.ofNullable(variant.toObject()) : result;
        }
        catch (TrinoException e) {
            return e.getErrorCode() + ": " + e.getMessage();
        }
        catch (IllegalArgumentException e) {
            // A variant can hold timestamps that are out of range for the target type
            return e.toString();
        }
    }

    @Test
    void testMalformedVariantCannotReadPastRowBound()
            throws Throwable
    {
        VariantBlock truncatedStringBlock = createTruncatedShortStringBlock();

        MethodHandle castToVarchar = resolveCast(VARIANT, VARCHAR, VALUE_BLOCK_POSITION_NOT_NULL);
        MethodHandle castToBoolean = resolveCast(VARIANT, BOOLEAN, VALUE_BLOCK_POSITION_NOT_NULL);
        MethodHandle castToJson = resolveCast(VARIANT, JSON, VALUE_BLOCK_POSITION_NOT_NULL);
        MethodHandle isNull = resolveFunction("variant_is_null", List.of(VARIANT), FAIL_ON_NULL, VALUE_BLOCK_POSITION_NOT_NULL);
        MethodHandle arraySubscript = resolveOperator(SUBSCRIPT, List.of(VARIANT, BIGINT), FAIL_ON_NULL, VALUE_BLOCK_POSITION_NOT_NULL, NEVER_NULL);
        MethodHandle objectSubscript = resolveOperator(SUBSCRIPT, List.of(VARIANT, VARCHAR), NULLABLE_RETURN, VALUE_BLOCK_POSITION_NOT_NULL, NEVER_NULL);
        MethodHandle arraySubscriptPlain = resolveOperator(SUBSCRIPT, List.of(VARIANT, BIGINT), FAIL_ON_NULL, NEVER_NULL, NEVER_NULL);

        assertThatThrownBy(() -> {
            Slice _ = (Slice) castToVarchar.invokeExact((ValueBlock) truncatedStringBlock, 0);
        }).isInstanceOf(IllegalArgumentException.class);
        // Primitive castToJson also checks valueSize before decoding
        assertThatThrownBy(() -> {
            Json _ = (Json) castToJson.invokeExact((ValueBlock) truncatedStringBlock, 0);
        }).isInstanceOf(IllegalArgumentException.class);
        assertThat((Slice) castToVarchar.invokeExact((ValueBlock) truncatedStringBlock, 1)).isEqualTo(utf8Slice("xy"));

        VariantBlock block = createMalformedRows();

        int emptyRow = 0;
        int truncatedArrayRow = 1;
        int truncatedObjectRow = 2;
        int truncatedDateRow = 3;
        int overrunArrayRow = 4;
        int truncatedCountArrayRow = 5;
        int truncatedEmptyObjectRow = 6;
        int arrayMidOffsetPastRowIndex = 7;
        int objectTruncatedValuesRow = 8;
        int emptyElementArrayRow = 10;

        // Empty row rejected across reads, variant_is_null, subscripts, and casts
        assertThatThrownBy(() -> block.getVariant(emptyRow)).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> {
            boolean _ = (boolean) isNull.invokeExact((ValueBlock) block, emptyRow);
        }).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> {
            Variant _ = (Variant) arraySubscript.invokeExact((ValueBlock) block, emptyRow, 1L);
        }).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> {
            Variant _ = (Variant) objectSubscript.invokeExact((ValueBlock) block, emptyRow, utf8Slice("a"));
        }).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> {
            Json _ = (Json) castToJson.invokeExact((ValueBlock) block, emptyRow);
        }).isInstanceOf(IllegalArgumentException.class);

        // Truncated containers fail bounds check in matching subscripts and JSON cast
        assertThatThrownBy(() -> {
            Variant _ = (Variant) arraySubscript.invokeExact((ValueBlock) block, truncatedArrayRow, 1L);
        }).isInstanceOf(IllegalArgumentException.class);
        Variant truncatedArrayValue = block.getVariant(truncatedArrayRow);
        assertThatThrownBy(() -> {
            Variant _ = (Variant) arraySubscriptPlain.invokeExact(truncatedArrayValue, 1L);
        }).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> {
            Variant _ = (Variant) objectSubscript.invokeExact((ValueBlock) block, truncatedObjectRow, utf8Slice("a"));
        }).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> {
            Json _ = (Json) castToJson.invokeExact((ValueBlock) block, truncatedArrayRow);
        }).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> {
            Json _ = (Json) castToJson.invokeExact((ValueBlock) block, truncatedObjectRow);
        }).isInstanceOf(IllegalArgumentException.class);

        // Array index validation runs before full-container valueSize, matching plain dereference
        assertTrinoExceptionThrownBy(() -> {
            Variant _ = (Variant) arraySubscript.invokeExact((ValueBlock) block, truncatedCountArrayRow, 5L);
        }).hasErrorCode(INVALID_FUNCTION_ARGUMENT)
                .hasMessage("VARIANT array subscript must be less than or equal to array length: 5 > 1");
        assertThatThrownBy(() -> {
            Variant _ = (Variant) arraySubscript.invokeExact((ValueBlock) block, truncatedCountArrayRow, 1L);
        }).isInstanceOf(IllegalArgumentException.class);

        // Empty object with a truncated trailing offset fails, matching plain dereference
        assertThatThrownBy(() -> {
            Variant _ = (Variant) objectSubscript.invokeExact((ValueBlock) block, truncatedEmptyObjectRow, utf8Slice("a"));
        }).isInstanceOf(IllegalArgumentException.class);
        MethodHandle objectSubscriptPlain = resolveOperator(SUBSCRIPT, List.of(VARIANT, VARCHAR), NULLABLE_RETURN, NEVER_NULL, NEVER_NULL);
        Variant truncatedEmptyObjectValue = block.getVariant(truncatedEmptyObjectRow);
        assertThatThrownBy(() -> {
            Variant _ = (Variant) objectSubscriptPlain.invokeExact(truncatedEmptyObjectValue, utf8Slice("a"));
        }).isInstanceOf(IllegalArgumentException.class);

        // Non-empty object with real metadata rejects truncated values even when looking up a missing field
        assertThatThrownBy(() -> {
            Variant _ = (Variant) objectSubscript.invokeExact((ValueBlock) block, objectTruncatedValuesRow, utf8Slice("b"));
        }).isInstanceOf(IllegalArgumentException.class);

        // Array whose totalValuesSize fits the row still rejects an intermediate elementEnd past row end
        assertThatThrownBy(() -> {
            Variant _ = (Variant) arraySubscript.invokeExact((ValueBlock) block, arrayMidOffsetPastRowIndex, 1L);
        }).isInstanceOf(IllegalArgumentException.class);

        // Array element with an empty slot fails in the block and plain subscripts
        assertThatThrownBy(() -> {
            Variant _ = (Variant) arraySubscript.invokeExact((ValueBlock) block, emptyElementArrayRow, 1L);
        }).isInstanceOf(IllegalArgumentException.class);
        Variant emptyElementArrayValue = block.getVariant(emptyElementArrayRow);
        assertThatThrownBy(() -> {
            Variant _ = (Variant) arraySubscriptPlain.invokeExact(emptyElementArrayValue, 1L);
        }).isInstanceOf(IllegalArgumentException.class);

        // Wrong container type or unsupported cast type rejects by type before bounds, matching plain overloads
        assertTrinoExceptionThrownBy(() -> {
            Variant _ = (Variant) arraySubscript.invokeExact((ValueBlock) block, truncatedObjectRow, 1L);
        }).hasErrorCode(INVALID_FUNCTION_ARGUMENT)
                .hasMessage("VARIANT value is object, not an array");
        assertTrinoExceptionThrownBy(() -> {
            Variant _ = (Variant) objectSubscript.invokeExact((ValueBlock) block, truncatedArrayRow, utf8Slice("a"));
        }).hasErrorCode(INVALID_FUNCTION_ARGUMENT)
                .hasMessage("VARIANT value is array, not an object");
        assertTrinoExceptionThrownBy(() -> {
            Boolean _ = (Boolean) castToBoolean.invokeExact((ValueBlock) block, truncatedArrayRow);
        }).hasErrorCode(INVALID_CAST_ARGUMENT);
        assertTrinoExceptionThrownBy(() -> {
            Boolean _ = (Boolean) castToBoolean.invokeExact((ValueBlock) block, truncatedDateRow);
        }).hasErrorCode(INVALID_CAST_ARGUMENT);

        // Array subscript bounds the returned element to its slot, so an element overrunning its slot fails on cast
        Variant overrunElement = (Variant) arraySubscript.invokeExact((ValueBlock) block, overrunArrayRow, 1L);
        MethodHandle castToVarcharPlain = resolveCast(VARIANT, VARCHAR, NEVER_NULL);
        assertThatThrownBy(() -> {
            Slice _ = (Slice) castToVarcharPlain.invokeExact(overrunElement);
        }).isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void testShreddedMalformedVariantFailsLikeUnshredded()
            throws Throwable
    {
        MethodHandle castToVarchar = resolveCast(VARIANT, VARCHAR, VALUE_BLOCK_POSITION_NOT_NULL);
        MethodHandle castToBoolean = resolveCast(VARIANT, BOOLEAN, VALUE_BLOCK_POSITION_NOT_NULL);
        MethodHandle castToJson = resolveCast(VARIANT, JSON, VALUE_BLOCK_POSITION_NOT_NULL);
        MethodHandle isNull = resolveFunction("variant_is_null", List.of(VARIANT), FAIL_ON_NULL, VALUE_BLOCK_POSITION_NOT_NULL);

        // No row is an integer, so all of them are stored in binary form
        VariantBlock unshredded = createMalformedRows();
        int positionCount = unshredded.getPositionCount();
        VariantBlock shredded = VariantBlock.createShredded(
                positionCount,
                unshredded.getMetadata(),
                new PrimitiveSchema(INTEGER, true),
                new PrimitiveNode(Optional.of(unshredded.getValues()), RunLengthEncodedBlock.create(INTEGER, null, positionCount)),
                Optional.empty());
        for (int position = 0; position < positionCount; position++) {
            for (MethodHandle function : List.of(castToVarchar, castToBoolean, castToJson, isNull)) {
                assertSameOutcomeOrMalformed(function, shredded, unshredded, position);
            }
            for (long index : new long[] {0, 1, 5}) {
                assertSameOutcomeOrMalformed(ARRAY_SUBSCRIPT, shredded, unshredded, position, index);
            }
            for (String name : List.of("a", "b")) {
                assertSameOutcomeOrMalformed(OBJECT_SUBSCRIPT, shredded, unshredded, position, utf8Slice(name));
            }
        }
    }

    private static VariantBlock createMalformedRows()
    {
        // Truncated containers, empty row, and truncated unsupported-type casts
        Slice truncatedArray = Slices.wrappedBuffer(Header.arrayHeader(1, false));
        Slice truncatedObject = Slices.wrappedBuffer(Header.objectHeader(1, 1, false));
        Slice truncatedDate = Slices.wrappedBuffer(Header.primitiveHeader(Header.PrimitiveType.DATE));
        Slice truncatedCountArray = Slices.wrappedBuffer(Header.arrayHeader(1, false), (byte) 1);
        Slice truncatedEmptyObject = Slices.wrappedBuffer(Header.objectHeader(1, 1, false), (byte) 0);
        Slice validSibling = Variant.ofString("sibling_row_bytes").data();

        // Array with 2 elements where element 0 claims a 6-byte short string inside a 4-byte slot
        Slice elementOverrunningSlot = Slices.wrappedBuffer(
                Header.arrayHeader(1, false),
                (byte) 2,
                (byte) 0,
                (byte) 4,
                (byte) 7,
                Header.shortStringHeader(6),
                (byte) 'a',
                (byte) 'b',
                (byte) 'c',
                Header.shortStringHeader(2),
                (byte) 'x',
                (byte) 'y');

        // Array whose totalValuesSize (2) fits the row, so valueSize passes, while middle offset (50) exceeds row end
        Slice arrayMidOffsetPastRow = Slices.wrappedBuffer(
                Header.arrayHeader(1, false),
                (byte) 2,
                (byte) 0,
                (byte) 50,
                (byte) 2,
                Header.shortStringHeader(0),
                Header.shortStringHeader(0));

        // Non-empty object with real metadata whose totalValuesSize (10) exceeds the row payload (1 byte)
        Slice singleFieldMetadata = Metadata.of(List.of(utf8Slice("a"))).toSlice();
        Slice objectTruncatedValues = Slices.wrappedBuffer(
                Header.objectHeader(1, 1, false),
                (byte) 1,
                (byte) 0,
                (byte) 0,
                (byte) 10,
                Header.shortStringHeader(0));

        // Array ["x", "y"] whose elements are intact, while totalValuesSize (100) exceeds the row payload
        Slice arrayTotalPastRow = Slices.wrappedBuffer(
                Header.arrayHeader(1, false),
                (byte) 2,
                (byte) 0,
                (byte) 2,
                (byte) 100,
                Header.shortStringHeader(1),
                (byte) 'x',
                Header.shortStringHeader(1),
                (byte) 'y');

        // Array with offsets [0, 0, 1], so element 0 has an empty slot
        Slice emptyElementArray = Slices.wrappedBuffer(
                Header.arrayHeader(1, false),
                (byte) 2,
                (byte) 0,
                (byte) 0,
                (byte) 1,
                Header.primitiveHeader(Header.PrimitiveType.NULL));

        List<Slice> malformedRows = List.of(
                Slices.EMPTY_SLICE,
                truncatedArray,
                truncatedObject,
                truncatedDate,
                elementOverrunningSlot,
                truncatedCountArray,
                truncatedEmptyObject,
                arrayMidOffsetPastRow,
                objectTruncatedValues,
                arrayTotalPastRow,
                emptyElementArray,
                validSibling);
        List<Slice> metadataRows = List.of(
                EMPTY_METADATA_SLICE,
                EMPTY_METADATA_SLICE,
                EMPTY_METADATA_SLICE,
                EMPTY_METADATA_SLICE,
                EMPTY_METADATA_SLICE,
                EMPTY_METADATA_SLICE,
                EMPTY_METADATA_SLICE,
                EMPTY_METADATA_SLICE,
                singleFieldMetadata,
                EMPTY_METADATA_SLICE,
                EMPTY_METADATA_SLICE,
                EMPTY_METADATA_SLICE);
        VariableWidthBlockBuilder metadataBuilder = new VariableWidthBlockBuilder(null, malformedRows.size(), 64);
        VariableWidthBlockBuilder valuesBuilder = new VariableWidthBlockBuilder(null, malformedRows.size(), 128);
        for (int i = 0; i < malformedRows.size(); i++) {
            metadataBuilder.writeEntry(metadataRows.get(i));
            valuesBuilder.writeEntry(malformedRows.get(i));
        }
        return VariantBlock.create(malformedRows.size(), metadataBuilder.buildValueBlock(), valuesBuilder.buildValueBlock(), Optional.empty());
    }

    private static void assertSameOutcomeOrMalformed(MethodHandle function, VariantBlock shredded, VariantBlock unshredded, int position, Object... arguments)
            throws Throwable
    {
        try {
            invoke(function, unshredded, position, arguments);
        }
        catch (IllegalArgumentException | IndexOutOfBoundsException e) {
            // The messages carry offsets, which differ between the shredded and unshredded layouts, so only the exception type is compared
            assertThatThrownBy(() -> invoke(function, shredded, position, arguments))
                    .as("function %s, position %s, arguments %s", function, position, Arrays.toString(arguments))
                    .isInstanceOf(e.getClass());
            return;
        }
        catch (TrinoException _) {
            // Compared with its error code and message below
        }
        assertThat(invokeForOutcome(function, shredded, position, arguments))
                .as("function %s, position %s, arguments %s", function, position, Arrays.toString(arguments))
                .isEqualTo(invokeForOutcome(function, unshredded, position, arguments));
    }

    private static Object invoke(MethodHandle function, VariantBlock block, int position, Object... arguments)
            throws Throwable
    {
        return function.invokeWithArguments(ImmutableList.builder().add(block, position).add(arguments).build());
    }

    private static void assertCastMatchesPlain(VariantBlock block, int position, Type targetType)
            throws Throwable
    {
        MethodHandle blockHandle = resolveCast(VARIANT, targetType, VALUE_BLOCK_POSITION_NOT_NULL);
        MethodHandle plainHandle = resolveCast(VARIANT, targetType, NEVER_NULL);
        Variant value = block.getVariant(position);

        if (targetType == BOOLEAN) {
            assertThat((Boolean) blockHandle.invokeExact((ValueBlock) block, position)).isEqualTo((Boolean) plainHandle.invokeExact(value));
        }
        else if (targetType == DOUBLE) {
            assertThat((Double) blockHandle.invokeExact((ValueBlock) block, position)).isEqualTo((Double) plainHandle.invokeExact(value));
        }
        else if (targetType == VARCHAR || targetType == VARBINARY || targetType == UuidType.UUID) {
            assertThat((Slice) blockHandle.invokeExact((ValueBlock) block, position)).isEqualTo((Slice) plainHandle.invokeExact(value));
        }
        else if (targetType == JSON) {
            assertThat((Json) blockHandle.invokeExact((ValueBlock) block, position)).isEqualTo((Json) plainHandle.invokeExact(value));
        }
        else if (targetType == TIMESTAMP_NANOS) {
            assertThat((LongTimestamp) blockHandle.invokeExact((ValueBlock) block, position)).isEqualTo((LongTimestamp) plainHandle.invokeExact(value));
        }
        else if (targetType == TIMESTAMP_TZ_MICROS) {
            assertThat((LongTimestampWithTimeZone) blockHandle.invokeExact((ValueBlock) block, position)).isEqualTo((LongTimestampWithTimeZone) plainHandle.invokeExact(value));
        }
        else {
            assertThat((Long) blockHandle.invokeExact((ValueBlock) block, position)).isEqualTo((Long) plainHandle.invokeExact(value));
        }
    }

    private static MethodHandle resolveFunction(String name, List<Type> types, InvocationReturnConvention returnConvention, InvocationArgumentConvention... argumentConventions)
    {
        return FUNCTION_MANAGER.getScalarFunctionImplementation(RESOLUTION.resolveFunction(name, fromTypes(types)), simpleConvention(returnConvention, argumentConventions)).getMethodHandle();
    }

    private static MethodHandle resolveOperator(OperatorType operatorType, List<Type> types, InvocationReturnConvention returnConvention, InvocationArgumentConvention... argumentConventions)
    {
        return FUNCTION_MANAGER.getScalarFunctionImplementation(RESOLUTION.resolveOperator(operatorType, types), simpleConvention(returnConvention, argumentConventions)).getMethodHandle();
    }

    private static MethodHandle resolveCast(Type fromType, Type toType, InvocationArgumentConvention argumentConvention)
    {
        return FUNCTION_MANAGER.getScalarFunctionImplementation(RESOLUTION.getCoercion(fromType, toType), simpleConvention(NULLABLE_RETURN, argumentConvention)).getMethodHandle();
    }
}
