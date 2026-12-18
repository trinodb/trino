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
import io.trino.operator.scalar.ParametricScalar;
import io.trino.operator.scalar.annotations.ParametricScalarImplementation;
import io.trino.operator.scalar.annotations.ScalarFromAnnotationsParser;
import io.trino.spi.block.ValueBlock;
import io.trino.spi.block.VariableWidthBlockBuilder;
import io.trino.spi.block.VariantBlock;
import io.trino.spi.block.VariantBlockBuilder;
import io.trino.spi.function.InvocationConvention.InvocationArgumentConvention;
import io.trino.spi.function.InvocationConvention.InvocationReturnConvention;
import io.trino.spi.function.OperatorType;
import io.trino.spi.type.LongTimestamp;
import io.trino.spi.type.LongTimestampWithTimeZone;
import io.trino.spi.type.Type;
import io.trino.spi.type.TypeTemplate;
import io.trino.spi.type.UuidType;
import io.trino.spi.variant.Header;
import io.trino.spi.variant.Variant;
import org.junit.jupiter.api.Test;

import java.lang.invoke.MethodHandle;
import java.time.LocalDate;
import java.util.List;
import java.util.Optional;
import java.util.UUID;

import static io.airlift.slice.Slices.utf8Slice;
import static io.trino.metadata.OperatorNameUtil.mangleOperatorName;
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
import static io.trino.spi.type.VarbinaryType.VARBINARY;
import static io.trino.spi.type.VarcharType.VARCHAR;
import static io.trino.spi.type.VariantType.VARIANT;
import static io.trino.spi.variant.Metadata.EMPTY_METADATA_SLICE;
import static io.trino.sql.analyzer.TypeDescriptorProvider.fromTypes;
import static io.trino.testing.assertions.TrinoExceptionAssert.assertTrinoExceptionThrownBy;
import static io.trino.type.JsonType.JSON;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

final class TestVariantBlockPositionOverloads
{
    private static final TestingFunctionResolution RESOLUTION = new TestingFunctionResolution();
    private static final FunctionManager FUNCTION_MANAGER = RESOLUTION.getPlannerContext().getFunctionManager();

    @Test
    void testNativeBlockPositionChoicesRegistered()
    {
        List<SqlScalarFunction> variantFunctions = ScalarFromAnnotationsParser.parseFunctionDefinitions(VariantFunctions.class);
        assertHasNativeChoice(variantFunctions, "variant_is_null", "boolean", List.of("variant"), List.of(VALUE_BLOCK_POSITION_NOT_NULL));

        List<SqlScalarFunction> variantOperators = ScalarFromAnnotationsParser.parseFunctionDefinitions(VariantOperators.class);
        assertHasNativeChoice(variantOperators, mangleOperatorName(SUBSCRIPT), "variant", List.of("variant", "bigint"), List.of(VALUE_BLOCK_POSITION_NOT_NULL, NEVER_NULL));
        assertHasNativeChoice(variantOperators, mangleOperatorName(SUBSCRIPT), "variant", List.of("variant", "varchar(2147483647)"), List.of(VALUE_BLOCK_POSITION_NOT_NULL, NEVER_NULL));
        for (String targetType : List.of("boolean", "tinyint", "smallint", "integer", "bigint", "real", "double", "varchar(2147483647)", "varbinary", "date", "uuid", "json")) {
            assertHasNativeChoice(variantOperators, mangleOperatorName(CAST), targetType, List.of("variant"), List.of(VALUE_BLOCK_POSITION_NOT_NULL));
        }

        assertHasNativeChoice(
                ScalarFromAnnotationsParser.parseFunctionDefinition(VariantOperators.VariantToTimeCast.class),
                mangleOperatorName(CAST),
                "time(p)",
                List.of("variant"),
                List.of(VALUE_BLOCK_POSITION_NOT_NULL));
        assertHasNativeChoice(
                ScalarFromAnnotationsParser.parseFunctionDefinition(VariantOperators.VariantToTimestampCast.class),
                mangleOperatorName(CAST),
                "timestamp(p)",
                List.of("variant"),
                List.of(VALUE_BLOCK_POSITION_NOT_NULL));
        assertHasNativeChoice(
                ScalarFromAnnotationsParser.parseFunctionDefinition(VariantOperators.VariantToTimestampWithTimeZoneCasts.class),
                mangleOperatorName(CAST),
                "$timestamp_tz(p)",
                List.of("variant"),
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
        Variant array = Variant.ofArray(ImmutableList.of(Variant.ofInt(10), nestedObject, nestedArray));
        UUID deterministicUuid = UUID.fromString("123e4567-e89b-12d3-a456-426614174000");

        List<Variant> entries = ImmutableList.of(
                Variant.ofString("leading skipped row"), // 0 (skipped by region offset)
                Variant.NULL_VALUE,                      // 1 -> region 0
                Variant.ofBoolean(true),                 // 2 -> region 1
                Variant.ofByte((byte) 7),                // 3 -> region 2
                Variant.ofShort((short) 300),            // 4 -> region 3
                Variant.ofInt(100_000),                  // 5 -> region 4
                Variant.ofLong(10_000_000_000L),         // 6 -> region 5
                Variant.ofFloat(1.5f),                   // 7 -> region 6
                Variant.ofDouble(2.5),                   // 8 -> region 7
                Variant.ofString("abc"),                 // 9 -> region 8
                Variant.ofBinary(utf8Slice("bin")),      // 10 -> region 9
                Variant.ofDate(LocalDate.of(2025, 1, 2)), // 11 -> region 10
                Variant.ofUuid(deterministicUuid),       // 12 -> region 11
                object,                                  // 13 -> region 12
                array,                                   // 14 -> region 13
                Variant.ofTimeMicrosNtz(123_456L),       // 15 -> region 14
                Variant.ofTimestampMicrosNtz(1_000_000L), // 16 -> region 15
                Variant.ofTimestampMicrosUtc(2_000_000L)); // 17 -> region 16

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
        assertThat((Variant) arraySubscriptBlock.invokeExact((ValueBlock) region, 13, 1L))
                .isEqualTo((Variant) arraySubscriptPlain.invokeExact(array, 1L));
        assertThat((Variant) arraySubscriptBlock.invokeExact((ValueBlock) region, 13, 2L))
                .isEqualTo(nestedObject);
        assertThat((Variant) arraySubscriptBlock.invokeExact((ValueBlock) region, 13, 3L))
                .isEqualTo(nestedArray);
        assertTrinoExceptionThrownBy(() -> {
            Variant _ = (Variant) arraySubscriptBlock.invokeExact((ValueBlock) region, 12, 1L);
        }).hasErrorCode(INVALID_FUNCTION_ARGUMENT)
                .hasMessage("VARIANT value is object, not an array");

        MethodHandle objectSubscriptBlock = resolveOperator(SUBSCRIPT, List.of(VARIANT, VARCHAR), NULLABLE_RETURN, VALUE_BLOCK_POSITION_NOT_NULL, NEVER_NULL);
        MethodHandle objectSubscriptPlain = resolveOperator(SUBSCRIPT, List.of(VARIANT, VARCHAR), NULLABLE_RETURN, NEVER_NULL, NEVER_NULL);
        for (String field : List.of("number", "nestedObject", "nestedArray", "missing")) {
            Slice fieldName = utf8Slice(field);
            assertThat((Variant) objectSubscriptBlock.invokeExact((ValueBlock) region, 12, fieldName))
                    .isEqualTo((Variant) objectSubscriptPlain.invokeExact(object, fieldName));
        }
        assertTrinoExceptionThrownBy(() -> {
            Variant _ = (Variant) objectSubscriptBlock.invokeExact((ValueBlock) region, 13, utf8Slice("number"));
        }).hasErrorCode(INVALID_FUNCTION_ARGUMENT)
                .hasMessage("VARIANT value is array, not an object");

        assertCastMatchesPlain(region, 0, BOOLEAN);
        assertCastMatchesPlain(region, 1, BOOLEAN);
        assertCastMatchesPlain(region, 2, TINYINT);
        assertCastMatchesPlain(region, 3, SMALLINT);
        assertCastMatchesPlain(region, 4, INTEGER);
        assertCastMatchesPlain(region, 5, BIGINT);
        assertCastMatchesPlain(region, 6, REAL);
        assertCastMatchesPlain(region, 7, DOUBLE);
        assertCastMatchesPlain(region, 8, VARCHAR);
        assertCastMatchesPlain(region, 9, VARBINARY);
        assertCastMatchesPlain(region, 10, DATE);
        assertCastMatchesPlain(region, 11, UuidType.UUID);
        assertCastMatchesPlain(region, 12, JSON);
        assertCastMatchesPlain(region, 8, JSON);
        assertCastMatchesPlain(region, 14, TIME_MICROS);
        assertCastMatchesPlain(region, 15, TIMESTAMP_MICROS);
        assertCastMatchesPlain(region, 15, TIMESTAMP_NANOS);
        assertCastMatchesPlain(region, 16, TIMESTAMP_TZ_MILLIS);
        assertCastMatchesPlain(region, 16, TIMESTAMP_TZ_MICROS);
    }

    @Test
    void testMalformedVariantCannotReadPastRowBound()
            throws Throwable
    {
        // Row 0 claims a 6-byte short string with only 3 payload bytes ("abc"), followed by row 1 ("xy")
        Slice truncatedShortString = Slices.wrappedBuffer(Header.shortStringHeader(6), (byte) 'a', (byte) 'b', (byte) 'c');
        Slice validNextRow = Variant.ofString("xy").data();

        VariableWidthBlockBuilder metadataBuilder = new VariableWidthBlockBuilder(null, 2, 16);
        metadataBuilder.writeEntry(EMPTY_METADATA_SLICE);
        metadataBuilder.writeEntry(EMPTY_METADATA_SLICE);

        VariableWidthBlockBuilder valuesBuilder = new VariableWidthBlockBuilder(null, 2, 16);
        valuesBuilder.writeEntry(truncatedShortString);
        valuesBuilder.writeEntry(validNextRow);
        VariantBlock block = VariantBlock.create(2, metadataBuilder.buildValueBlock(), valuesBuilder.buildValueBlock(), Optional.empty());

        MethodHandle castToVarchar = resolveCast(VARIANT, VARCHAR, VALUE_BLOCK_POSITION_NOT_NULL);
        assertThatThrownBy(() -> {
            Slice _ = (Slice) castToVarchar.invokeExact((ValueBlock) block, 0);
        }).isInstanceOf(IndexOutOfBoundsException.class);
        assertThat((Slice) castToVarchar.invokeExact((ValueBlock) block, 1)).isEqualTo(utf8Slice("xy"));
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

    private static void assertHasNativeChoice(
            List<SqlScalarFunction> functions,
            String name,
            String returnType,
            List<String> argumentTypes,
            List<InvocationArgumentConvention> expectedConventions)
    {
        List<ParametricScalarImplementation> implementations = functions.stream()
                .map(ParametricScalar.class::cast)
                .filter(scalar -> scalar.getFunctionMetadata().getCanonicalName().equals(name))
                .filter(scalar -> scalar.getFunctionMetadata().getSignature().getReturnType().render().equals(returnType))
                .filter(scalar -> scalar.getFunctionMetadata().getSignature().getArgumentTypes().stream().map(TypeTemplate::render).toList().equals(argumentTypes))
                .flatMap(scalar -> ImmutableList.<ParametricScalarImplementation>builder()
                        .addAll(scalar.getImplementations().getExactImplementations().values())
                        .addAll(scalar.getImplementations().getSpecializedImplementations())
                        .addAll(scalar.getImplementations().getGenericImplementations())
                        .build().stream())
                .toList();
        assertThat(implementations)
                .as("Expected implementation for %s(%s) -> %s", name, argumentTypes, returnType)
                .isNotEmpty();
        assertThat(implementations)
                .as("Expected native choice %s for all implementations of %s(%s) -> %s", expectedConventions, name, argumentTypes, returnType)
                .allMatch(implementation -> implementation.getChoices().stream()
                        .anyMatch(choice -> choice.getArgumentConventions().equals(expectedConventions)));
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
