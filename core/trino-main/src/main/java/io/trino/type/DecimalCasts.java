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
import com.google.common.primitives.Shorts;
import com.google.common.primitives.SignedBytes;
import io.airlift.slice.Slice;
import io.trino.annotation.UsedByGeneratedCode;
import io.trino.json.Json;
import io.trino.json.JsonItemBuilder;
import io.trino.json.JsonItems;
import io.trino.metadata.PolymorphicScalarFunctionBuilder;
import io.trino.metadata.SqlScalarFunction;
import io.trino.operator.scalar.preimage.FloatingPointRoundingCastPreimage;
import io.trino.operator.scalar.preimage.OrderPreservingCastPreimage;
import io.trino.spi.TrinoException;
import io.trino.spi.function.BoundSignature;
import io.trino.spi.function.DomainPreimage;
import io.trino.spi.function.DomainProjection;
import io.trino.spi.function.Signature;
import io.trino.spi.type.DecimalConversions;
import io.trino.spi.type.DecimalType;
import io.trino.spi.type.Decimals;
import io.trino.spi.type.Int128;
import io.trino.spi.type.TrinoNumber;
import io.trino.spi.type.TypeDescriptor;
import io.trino.spi.type.TypeTemplate;
import io.trino.spi.type.VarcharType;
import io.trino.spi.variant.Variant;
import io.trino.util.JsonCastException;
import io.trino.util.variant.VariantUtil;

import java.math.BigDecimal;
import java.util.function.Predicate;

import static com.google.common.collect.Iterables.getOnlyElement;
import static io.airlift.slice.Slices.utf8Slice;
import static io.trino.plugin.base.util.NumberParser.NOT_SHORT_DECIMAL;
import static io.trino.plugin.base.util.NumberParser.longPowerOfTen;
import static io.trino.plugin.base.util.NumberParser.parseShortDecimal;
import static io.trino.spi.StandardErrorCode.INVALID_CAST_ARGUMENT;
import static io.trino.spi.StandardErrorCode.NUMERIC_VALUE_OUT_OF_RANGE;
import static io.trino.spi.function.InvocationConvention.InvocationReturnConvention.FAIL_ON_NULL;
import static io.trino.spi.function.InvocationConvention.InvocationReturnConvention.NULLABLE_RETURN;
import static io.trino.spi.function.OperatorType.CAST;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.BooleanType.BOOLEAN;
import static io.trino.spi.type.Decimals.longTenToNth;
import static io.trino.spi.type.Decimals.overflows;
import static io.trino.spi.type.DoubleType.DOUBLE;
import static io.trino.spi.type.Int128.ZERO;
import static io.trino.spi.type.Int128Math.multiply;
import static io.trino.spi.type.Int128Math.powerOfTen;
import static io.trino.spi.type.Int128Math.rescale;
import static io.trino.spi.type.IntegerType.INTEGER;
import static io.trino.spi.type.NumberType.NUMBER;
import static io.trino.spi.type.RealType.REAL;
import static io.trino.spi.type.SmallintType.SMALLINT;
import static io.trino.spi.type.TinyintType.TINYINT;
import static io.trino.spi.type.TypeTemplates.fromTypeDescriptor;
import static io.trino.spi.type.TypeTemplates.numericVariable;
import static io.trino.spi.type.TypeTemplates.type;
import static io.trino.spi.type.VarcharType.UNBOUNDED_LENGTH;
import static io.trino.spi.type.VariantType.VARIANT;
import static io.trino.type.JsonType.JSON;
import static io.trino.util.JsonUtil.itemAsLongDecimal;
import static io.trino.util.JsonUtil.itemAsShortDecimal;
import static java.lang.Float.intBitsToFloat;
import static java.lang.Math.multiplyExact;
import static java.lang.Math.toIntExact;
import static java.lang.String.format;
import static java.lang.runtime.ExactConversionsSupport.isLongToByteExact;
import static java.lang.runtime.ExactConversionsSupport.isLongToIntExact;
import static java.lang.runtime.ExactConversionsSupport.isLongToShortExact;
import static java.math.RoundingMode.HALF_UP;
import static java.nio.charset.StandardCharsets.UTF_8;

public final class DecimalCasts
{
    private static final Predicate<BoundSignature> NEVER_FAILS = _ -> true;
    private static final Predicate<BoundSignature> MAY_FAIL = _ -> false;

    private static Predicate<BoundSignature> whenTargetCoversIntegerDigits(int requiredIntegerDigits)
    {
        return boundSignature -> {
            DecimalType target = (DecimalType) boundSignature.getReturnType();
            return target.getPrecision() - target.getScale() >= requiredIntegerDigits;
        };
    }

    private static Predicate<BoundSignature> whenSourceIntegerDigitsAtMost(int maxIntegerDigits)
    {
        return boundSignature -> {
            DecimalType source = (DecimalType) getOnlyElement(boundSignature.getArgumentTypes());
            return source.getPrecision() - source.getScale() <= maxIntegerDigits;
        };
    }

    public static final SqlScalarFunction DECIMAL_TO_BOOLEAN_CAST = castFunctionFromDecimalTo(BOOLEAN.getTypeDescriptor(), NEVER_FAILS, "shortDecimalToBoolean", "longDecimalToBoolean");
    public static final SqlScalarFunction BOOLEAN_TO_DECIMAL_CAST = castFunctionToDecimalFrom(BOOLEAN.getTypeDescriptor(), whenTargetCoversIntegerDigits(1), "booleanToShortDecimal", "booleanToLongDecimal");
    public static final SqlScalarFunction DECIMAL_TO_BIGINT_CAST = castFunctionFromDecimalTo(BIGINT.getTypeDescriptor(), whenSourceIntegerDigitsAtMost(18), "shortDecimalToBigint", "longDecimalToBigint");
    public static final SqlScalarFunction BIGINT_TO_DECIMAL_CAST = castFunctionToDecimalFrom(BIGINT.getTypeDescriptor(), whenTargetCoversIntegerDigits(19), "bigintToShortDecimal", "bigintToLongDecimal");
    public static final SqlScalarFunction INTEGER_TO_DECIMAL_CAST = castFunctionToDecimalFrom(INTEGER.getTypeDescriptor(), whenTargetCoversIntegerDigits(10), "integerToShortDecimal", "integerToLongDecimal");
    public static final SqlScalarFunction DECIMAL_TO_INTEGER_CAST = castFunctionFromDecimalTo(INTEGER.getTypeDescriptor(), whenSourceIntegerDigitsAtMost(9), "shortDecimalToInteger", "longDecimalToInteger");
    public static final SqlScalarFunction SMALLINT_TO_DECIMAL_CAST = castFunctionToDecimalFrom(SMALLINT.getTypeDescriptor(), whenTargetCoversIntegerDigits(5), "smallintToShortDecimal", "smallintToLongDecimal");
    public static final SqlScalarFunction DECIMAL_TO_SMALLINT_CAST = castFunctionFromDecimalTo(SMALLINT.getTypeDescriptor(), whenSourceIntegerDigitsAtMost(4), "shortDecimalToSmallint", "longDecimalToSmallint");
    public static final SqlScalarFunction TINYINT_TO_DECIMAL_CAST = castFunctionToDecimalFrom(TINYINT.getTypeDescriptor(), whenTargetCoversIntegerDigits(3), "tinyintToShortDecimal", "tinyintToLongDecimal");
    public static final SqlScalarFunction DECIMAL_TO_TINYINT_CAST = castFunctionFromDecimalTo(TINYINT.getTypeDescriptor(), whenSourceIntegerDigitsAtMost(2), "shortDecimalToTinyint", "longDecimalToTinyint");
    public static final SqlScalarFunction DECIMAL_TO_DOUBLE_CAST = castFunctionFromDecimalTo(DOUBLE.getTypeDescriptor(), NEVER_FAILS, new FloatingPointRoundingCastPreimage(), "shortDecimalToDouble", "longDecimalToDouble");
    public static final SqlScalarFunction DOUBLE_TO_DECIMAL_CAST = castFunctionToDecimalFrom(DOUBLE.getTypeDescriptor(), MAY_FAIL, "doubleToShortDecimal", "doubleToLongDecimal");
    public static final SqlScalarFunction DECIMAL_TO_REAL_CAST = castFunctionFromDecimalTo(REAL.getTypeDescriptor(), NEVER_FAILS, new FloatingPointRoundingCastPreimage(), "shortDecimalToReal", "longDecimalToReal");
    public static final SqlScalarFunction REAL_TO_DECIMAL_CAST = castFunctionToDecimalFrom(REAL.getTypeDescriptor(), MAY_FAIL, "realToShortDecimal", "realToLongDecimal");
    public static final SqlScalarFunction DECIMAL_TO_NUMBER_CAST = castFunctionFromDecimalTo(NUMBER.getTypeDescriptor(), NEVER_FAILS, "shortDecimalToNumber", "longDecimalToNumber");
    public static final SqlScalarFunction NUMBER_TO_DECIMAL_CAST = castFunctionToDecimalFrom(NUMBER.getTypeDescriptor(), MAY_FAIL, "numberToShortDecimal", "numberToLongDecimal");
    public static final SqlScalarFunction VARCHAR_TO_DECIMAL_CAST = castFunctionToDecimalFrom(type("varchar", numericVariable("x")), MAY_FAIL, "varcharToShortDecimal", "varcharToLongDecimal");
    // Despite decimalToJson having a catch inside that suggests that function can fail, IOException comes from the Jackson writing to an OutputStream
    // that never happens for SliceOutput.
    public static final SqlScalarFunction DECIMAL_TO_JSON_CAST = castFunctionFromDecimalTo(JSON.getTypeDescriptor(), NEVER_FAILS, "shortDecimalToJson", "longDecimalToJson");
    public static final SqlScalarFunction JSON_TO_DECIMAL_CAST = castFunctionToDecimalFromBuilder(fromTypeDescriptor(JSON.getTypeDescriptor()), true, MAY_FAIL, "jsonToShortDecimal", "jsonToLongDecimal");
    public static final SqlScalarFunction DECIMAL_TO_VARIANT_CAST = castFunctionFromDecimalTo(VARIANT.getTypeDescriptor(), NEVER_FAILS, "shortDecimalToVariant", "longDecimalToVariant");
    public static final SqlScalarFunction VARIANT_TO_DECIMAL_CAST = castFunctionToDecimalFromBuilder(fromTypeDescriptor(VARIANT.getTypeDescriptor()), true, MAY_FAIL, "variantToShortDecimal", "variantToLongDecimal");

    private static SqlScalarFunction castFunctionFromDecimalTo(TypeDescriptor to, Predicate<BoundSignature> neverFails, String... methodNames)
    {
        return castFunctionFromDecimalTo(to, neverFails, new OrderPreservingCastPreimage(), methodNames);
    }

    private static SqlScalarFunction castFunctionFromDecimalTo(TypeDescriptor to, Predicate<BoundSignature> neverFails, DomainPreimage domainPreimage, String... methodNames)
    {
        Signature signature = Signature.builder()
                .argumentType(type("decimal", numericVariable("precision"), numericVariable("scale")))
                .returnType(to)
                .build();
        return new PolymorphicScalarFunctionBuilder(CAST, DecimalCasts.class)
                .signature(signature)
                .deterministic(true)
                .neverFails(neverFails)
                .domainProjection(new DomainProjection(domainPreimage))
                .choice(choice -> choice
                        .implementation(methodsGroup -> methodsGroup
                                .methods(methodNames)
                                .withExtraParameters(context -> {
                                    long precision = context.getLiteral("precision");
                                    long scale = context.getLiteral("scale");
                                    Object tenToScale;
                                    if (((DecimalType) context.getParameterTypes().get(0)).isShort()) {
                                        tenToScale = longTenToNth(DecimalConversions.intScale(scale));
                                    }
                                    else {
                                        tenToScale = powerOfTen(DecimalConversions.intScale(scale));
                                    }
                                    return ImmutableList.of(precision, scale, tenToScale);
                                })))
                .build();
    }

    private static SqlScalarFunction castFunctionToDecimalFrom(TypeDescriptor from, Predicate<BoundSignature> neverFails, String... methodNames)
    {
        return castFunctionToDecimalFromBuilder(fromTypeDescriptor(from), false, neverFails, methodNames);
    }

    private static SqlScalarFunction castFunctionToDecimalFrom(TypeTemplate from, Predicate<BoundSignature> neverFails, String... methodNames)
    {
        return castFunctionToDecimalFromBuilder(from, false, neverFails, methodNames);
    }

    private static SqlScalarFunction castFunctionToDecimalFromBuilder(TypeTemplate from, boolean nullableResult, Predicate<BoundSignature> neverFails, String... methodNames)
    {
        Signature signature = Signature.builder()
                .argumentType(from)
                .returnType(type("decimal", numericVariable("precision"), numericVariable("scale")))
                .build();
        PolymorphicScalarFunctionBuilder builder = new PolymorphicScalarFunctionBuilder(CAST, DecimalCasts.class)
                .signature(signature)
                .nullableResult(nullableResult)
                .deterministic(true)
                .neverFails(neverFails)
                .choice(choice -> choice
                        .returnConvention(nullableResult ? NULLABLE_RETURN : FAIL_ON_NULL)
                        .implementation(methodsGroup -> methodsGroup
                                .methods(methodNames)
                                .withExtraParameters(context -> {
                                    DecimalType resultType = (DecimalType) context.getReturnType();
                                    Object tenToScale;
                                    if (resultType.isShort()) {
                                        tenToScale = longTenToNth(resultType.getScale());
                                    }
                                    else {
                                        tenToScale = powerOfTen(resultType.getScale());
                                    }
                                    return ImmutableList.of(resultType.getPrecision(), resultType.getScale(), tenToScale);
                                })));
        if (!nullableResult) {
            builder.domainProjection(new DomainProjection(new OrderPreservingCastPreimage()));
        }
        return builder.build();
    }

    public static final SqlScalarFunction DECIMAL_TO_VARCHAR_CAST = new PolymorphicScalarFunctionBuilder(CAST, DecimalCasts.class)
            .signature(Signature.builder()
                    .argumentType(type("decimal", numericVariable("precision"), numericVariable("scale")))
                    .returnType(type("varchar", numericVariable("x")))
                    .build())
            .deterministic(true)
            .choice(choice -> choice
                    .implementation(methodsGroup -> methodsGroup
                            .methods("shortDecimalToVarchar", "longDecimalToVarchar")
                            .withExtraParameters(context -> {
                                long scale = context.getLiteral("scale");
                                VarcharType resultType = (VarcharType) context.getReturnType();
                                long length;
                                if (resultType.isUnbounded()) {
                                    length = UNBOUNDED_LENGTH;
                                }
                                else {
                                    length = resultType.getBoundedLength();
                                }
                                return ImmutableList.of(scale, length);
                            })))
            .build();

    private DecimalCasts() {}

    @UsedByGeneratedCode
    public static boolean shortDecimalToBoolean(long decimal, long precision, long scale, long tenToScale)
    {
        return decimal != 0;
    }

    @UsedByGeneratedCode
    public static boolean longDecimalToBoolean(Int128 decimal, long precision, long scale, Int128 tenToScale)
    {
        return !decimal.isZero();
    }

    @UsedByGeneratedCode
    public static long booleanToShortDecimal(boolean value, long precision, long scale, long tenToScale)
    {
        if (value && precision == scale) {
            throw new TrinoException(NUMERIC_VALUE_OUT_OF_RANGE, format("Cannot cast BOOLEAN '%s' to DECIMAL(%s, %s)", value, precision, scale));
        }
        return value ? tenToScale : 0;
    }

    @UsedByGeneratedCode
    public static Int128 booleanToLongDecimal(boolean value, long precision, long scale, Int128 tenToScale)
    {
        if (value && precision == scale) {
            throw new TrinoException(NUMERIC_VALUE_OUT_OF_RANGE, format("Cannot cast BOOLEAN '%s' to DECIMAL(%s, %s)", value, precision, scale));
        }
        return value ? tenToScale : ZERO;
    }

    @UsedByGeneratedCode
    public static long shortDecimalToBigint(long decimal, long precision, long scale, long tenToScale)
    {
        // this rounds the decimal value to the nearest integral value
        if (decimal >= 0) {
            return (decimal + tenToScale / 2) / tenToScale;
        }
        return -((-decimal + tenToScale / 2) / tenToScale);
    }

    @UsedByGeneratedCode
    public static long longDecimalToBigint(Int128 decimal, long precision, long scale, Int128 tenToScale)
    {
        try {
            return rescale(decimal, DecimalConversions.intScale(-scale)).toLongExact();
        }
        catch (ArithmeticException e) {
            throw new TrinoException(NUMERIC_VALUE_OUT_OF_RANGE, format("Cannot cast '%s' to BIGINT", Decimals.toString(decimal, DecimalConversions.intScale(scale))));
        }
    }

    @UsedByGeneratedCode
    public static long bigintToShortDecimal(long value, long precision, long scale, long tenToScale)
    {
        try {
            long decimal = multiplyExact(value, tenToScale);
            if (overflows(decimal, DecimalConversions.intScale(precision))) {
                throw new TrinoException(NUMERIC_VALUE_OUT_OF_RANGE, format("Cannot cast BIGINT '%s' to DECIMAL(%s, %s)", value, precision, scale));
            }
            return decimal;
        }
        catch (ArithmeticException e) {
            throw new TrinoException(NUMERIC_VALUE_OUT_OF_RANGE, format("Cannot cast BIGINT '%s' to DECIMAL(%s, %s)", value, precision, scale));
        }
    }

    @UsedByGeneratedCode
    public static Int128 bigintToLongDecimal(long value, long precision, long scale, Int128 tenToScale)
    {
        try {
            Int128 result = multiply(tenToScale, value);
            if (overflows(result, (int) precision)) {
                throw new TrinoException(NUMERIC_VALUE_OUT_OF_RANGE, format("Cannot cast BIGINT '%s' to DECIMAL(%s, %s)", value, precision, scale));
            }
            return result;
        }
        catch (ArithmeticException e) {
            throw new TrinoException(NUMERIC_VALUE_OUT_OF_RANGE, format("Cannot cast BIGINT '%s' to DECIMAL(%s, %s)", value, precision, scale));
        }
    }

    @UsedByGeneratedCode
    public static long shortDecimalToInteger(long decimal, long precision, long scale, long tenToScale)
    {
        // this rounds the decimal value to the nearest integral value
        long longResult = (decimal + tenToScale / 2) / tenToScale;
        if (decimal < 0) {
            longResult = -((-decimal + tenToScale / 2) / tenToScale);
        }

        if (!isLongToIntExact(longResult)) {
            throw new TrinoException(NUMERIC_VALUE_OUT_OF_RANGE, format("Cannot cast '%s' to INTEGER", longResult));
        }
        return (int) longResult;
    }

    @UsedByGeneratedCode
    public static long longDecimalToInteger(Int128 decimal, long precision, long scale, Int128 tenToScale)
    {
        try {
            return toIntExact(rescale(decimal, DecimalConversions.intScale(-scale)).toLongExact());
        }
        catch (ArithmeticException e) {
            throw new TrinoException(NUMERIC_VALUE_OUT_OF_RANGE, format("Cannot cast '%s' to INTEGER", Decimals.toString(decimal, DecimalConversions.intScale(scale))));
        }
    }

    @UsedByGeneratedCode
    public static long integerToShortDecimal(long value, long precision, long scale, long tenToScale)
    {
        try {
            long decimal = multiplyExact(value, tenToScale);
            if (overflows(decimal, DecimalConversions.intScale(precision))) {
                throw new TrinoException(NUMERIC_VALUE_OUT_OF_RANGE, format("Cannot cast INTEGER '%s' to DECIMAL(%s, %s)", value, precision, scale));
            }
            return decimal;
        }
        catch (ArithmeticException e) {
            throw new TrinoException(NUMERIC_VALUE_OUT_OF_RANGE, format("Cannot cast INTEGER '%s' to DECIMAL(%s, %s)", value, precision, scale));
        }
    }

    @UsedByGeneratedCode
    public static Int128 integerToLongDecimal(long value, long precision, long scale, Int128 tenToScale)
    {
        try {
            Int128 result = multiply(tenToScale, value);
            if (overflows(result, (int) precision)) {
                throw new TrinoException(NUMERIC_VALUE_OUT_OF_RANGE, format("Cannot cast INTEGER '%s' to DECIMAL(%s, %s)", value, precision, scale));
            }
            return result;
        }
        catch (ArithmeticException e) {
            throw new TrinoException(NUMERIC_VALUE_OUT_OF_RANGE, format("Cannot cast INTEGER '%s' to DECIMAL(%s, %s)", value, precision, scale));
        }
    }

    @UsedByGeneratedCode
    public static long shortDecimalToSmallint(long decimal, long precision, long scale, long tenToScale)
    {
        // this rounds the decimal value to the nearest integral value
        long longResult = (decimal + tenToScale / 2) / tenToScale;
        if (decimal < 0) {
            longResult = -((-decimal + tenToScale / 2) / tenToScale);
        }

        if (!isLongToShortExact(longResult)) {
            throw new TrinoException(NUMERIC_VALUE_OUT_OF_RANGE, format("Cannot cast '%s' to SMALLINT", longResult));
        }
        return (short) longResult;
    }

    @UsedByGeneratedCode
    public static long longDecimalToSmallint(Int128 decimal, long precision, long scale, Int128 tenToScale)
    {
        try {
            Int128 rescaled = rescale(decimal, DecimalConversions.intScale(-scale));
            return Shorts.checkedCast(rescaled.toLongExact());
        }
        catch (ArithmeticException | IllegalArgumentException e) {
            throw new TrinoException(NUMERIC_VALUE_OUT_OF_RANGE, format("Cannot cast '%s' to SMALLINT", Decimals.toString(decimal, DecimalConversions.intScale(scale))));
        }
    }

    @UsedByGeneratedCode
    public static long smallintToShortDecimal(long value, long precision, long scale, long tenToScale)
    {
        try {
            long decimal = multiplyExact(value, tenToScale);
            if (overflows(decimal, DecimalConversions.intScale(precision))) {
                throw new TrinoException(NUMERIC_VALUE_OUT_OF_RANGE, format("Cannot cast SMALLINT '%s' to DECIMAL(%s, %s)", value, precision, scale));
            }
            return decimal;
        }
        catch (ArithmeticException e) {
            throw new TrinoException(NUMERIC_VALUE_OUT_OF_RANGE, format("Cannot cast SMALLINT '%s' to DECIMAL(%s, %s)", value, precision, scale));
        }
    }

    @UsedByGeneratedCode
    public static Int128 smallintToLongDecimal(long value, long precision, long scale, Int128 tenToScale)
    {
        try {
            Int128 result = multiply(tenToScale, value);
            if (overflows(result, (int) precision)) {
                throw new TrinoException(NUMERIC_VALUE_OUT_OF_RANGE, format("Cannot cast SMALLINT '%s' to DECIMAL(%s, %s)", value, precision, scale));
            }
            return result;
        }
        catch (ArithmeticException e) {
            throw new TrinoException(NUMERIC_VALUE_OUT_OF_RANGE, format("Cannot cast SMALLINT '%s' to DECIMAL(%s, %s)", value, precision, scale));
        }
    }

    @UsedByGeneratedCode
    public static long shortDecimalToTinyint(long decimal, long precision, long scale, long tenToScale)
    {
        // this rounds the decimal value to the nearest integral value
        long longResult = (decimal + tenToScale / 2) / tenToScale;
        if (decimal < 0) {
            longResult = -((-decimal + tenToScale / 2) / tenToScale);
        }

        if (!isLongToByteExact(longResult)) {
            throw new TrinoException(NUMERIC_VALUE_OUT_OF_RANGE, format("Cannot cast '%s' to TINYINT", longResult));
        }
        return (byte) longResult;
    }

    @UsedByGeneratedCode
    public static long longDecimalToTinyint(Int128 decimal, long precision, long scale, Int128 tenToScale)
    {
        try {
            return SignedBytes.checkedCast(rescale(decimal, DecimalConversions.intScale(-scale)).toLongExact());
        }
        catch (ArithmeticException | IllegalArgumentException e) {
            throw new TrinoException(NUMERIC_VALUE_OUT_OF_RANGE, format("Cannot cast '%s' to TINYINT", Decimals.toString(decimal, DecimalConversions.intScale(scale))));
        }
    }

    @UsedByGeneratedCode
    public static long tinyintToShortDecimal(long value, long precision, long scale, long tenToScale)
    {
        try {
            long decimal = multiplyExact(value, tenToScale);
            if (overflows(decimal, DecimalConversions.intScale(precision))) {
                throw new TrinoException(NUMERIC_VALUE_OUT_OF_RANGE, format("Cannot cast TINYINT '%s' to DECIMAL(%s, %s)", value, precision, scale));
            }
            return decimal;
        }
        catch (ArithmeticException e) {
            throw new TrinoException(NUMERIC_VALUE_OUT_OF_RANGE, format("Cannot cast TINYINT '%s' to DECIMAL(%s, %s)", value, precision, scale));
        }
    }

    @UsedByGeneratedCode
    public static Int128 tinyintToLongDecimal(long value, long precision, long scale, Int128 tenToScale)
    {
        try {
            Int128 result = multiply(tenToScale, value);
            if (overflows(result, (int) precision)) {
                throw new TrinoException(NUMERIC_VALUE_OUT_OF_RANGE, format("Cannot cast TINYINT '%s' to DECIMAL(%s, %s)", value, precision, scale));
            }
            return result;
        }
        catch (ArithmeticException e) {
            throw new TrinoException(NUMERIC_VALUE_OUT_OF_RANGE, format("Cannot cast TINYINT '%s' to DECIMAL(%s, %s)", value, precision, scale));
        }
    }

    @UsedByGeneratedCode
    public static double shortDecimalToDouble(long decimal, long precision, long scale, long tenToScale)
    {
        return DecimalConversions.shortDecimalToDouble(decimal, tenToScale);
    }

    @UsedByGeneratedCode
    public static double longDecimalToDouble(Int128 decimal, long precision, long scale, Int128 tenToScale)
    {
        return DecimalConversions.longDecimalToDouble(decimal, scale);
    }

    @UsedByGeneratedCode
    public static long shortDecimalToReal(long decimal, long precision, long scale, long tenToScale)
    {
        return DecimalConversions.shortDecimalToReal(decimal, tenToScale);
    }

    @UsedByGeneratedCode
    public static long longDecimalToReal(Int128 decimal, long precision, long scale, Int128 tenToScale)
    {
        return DecimalConversions.longDecimalToReal(decimal, scale);
    }

    @UsedByGeneratedCode
    public static long doubleToShortDecimal(double value, long precision, long scale, long tenToScale)
    {
        return DecimalConversions.doubleToShortDecimal(value, precision, scale);
    }

    @UsedByGeneratedCode
    public static Int128 doubleToLongDecimal(double value, long precision, long scale, Int128 tenToScale)
    {
        return DecimalConversions.doubleToLongDecimal(value, precision, scale);
    }

    @UsedByGeneratedCode
    public static long realToShortDecimal(long value, long precision, long scale, long tenToScale)
    {
        float floatValue = intBitsToFloat((int) value);
        return DecimalConversions.realToShortDecimal(floatValue, precision, scale);
    }

    @UsedByGeneratedCode
    public static Int128 realToLongDecimal(long value, long precision, long scale, Int128 tenToScale)
    {
        float floatValue = intBitsToFloat((int) value);
        return DecimalConversions.realToLongDecimal(floatValue, precision, scale);
    }

    @UsedByGeneratedCode
    public static TrinoNumber shortDecimalToNumber(long decimal, long precision, long scale, long tenToScale)
    {
        return TrinoNumber.from(BigDecimal.valueOf(decimal, DecimalConversions.intScale(scale)));
    }

    @UsedByGeneratedCode
    public static TrinoNumber longDecimalToNumber(Int128 decimal, long precision, long scale, Int128 tenToScale)
    {
        return TrinoNumber.from(new BigDecimal(decimal.toBigInteger(), DecimalConversions.intScale(scale)));
    }

    @UsedByGeneratedCode
    public static long numberToShortDecimal(TrinoNumber value, long precision, long scale, long tenToScale)
    {
        BigDecimal bigDecimal = switch (value.toBigDecimal()) {
            case TrinoNumber.NotANumber _ -> throw new TrinoException(INVALID_CAST_ARGUMENT, format("Cannot cast NUMBER '%s' to DECIMAL(%s, %s)", value, precision, scale));
            case TrinoNumber.Infinity _ -> throw new TrinoException(NUMERIC_VALUE_OUT_OF_RANGE, format("Cannot cast NUMBER '%s' to DECIMAL(%s, %s)", value, precision, scale));
            case TrinoNumber.BigDecimalValue(BigDecimal v) -> v;
        };
        BigDecimal result;
        try {
            result = bigDecimal.setScale(DecimalConversions.intScale(scale), HALF_UP);
        }
        catch (ArithmeticException e) {
            throw new TrinoException(NUMERIC_VALUE_OUT_OF_RANGE, format("Cannot cast NUMBER '%s' to DECIMAL(%s, %s)", bigDecimal, precision, scale));
        }

        if (overflows(result, precision)) {
            throw new TrinoException(NUMERIC_VALUE_OUT_OF_RANGE, format("Cannot cast NUMBER '%s' to DECIMAL(%s, %s)", bigDecimal, precision, scale));
        }

        return result.unscaledValue().longValue();
    }

    @UsedByGeneratedCode
    public static Int128 numberToLongDecimal(TrinoNumber value, long precision, long scale, Int128 tenToScale)
    {
        BigDecimal bigDecimal = switch (value.toBigDecimal()) {
            case TrinoNumber.NotANumber _ -> throw new TrinoException(INVALID_CAST_ARGUMENT, format("Cannot cast NUMBER '%s' to DECIMAL(%s, %s)", value, precision, scale));
            case TrinoNumber.Infinity _ -> throw new TrinoException(NUMERIC_VALUE_OUT_OF_RANGE, format("Cannot cast NUMBER '%s' to DECIMAL(%s, %s)", value, precision, scale));
            case TrinoNumber.BigDecimalValue(BigDecimal v) -> v;
        };
        BigDecimal result;
        try {
            result = bigDecimal.setScale(DecimalConversions.intScale(scale), HALF_UP);
        }
        catch (ArithmeticException e) {
            throw new TrinoException(NUMERIC_VALUE_OUT_OF_RANGE, format("Cannot cast NUMBER '%s' to DECIMAL(%s, %s)", bigDecimal, precision, scale));
        }

        if (overflows(result, precision)) {
            throw new TrinoException(NUMERIC_VALUE_OUT_OF_RANGE, format("Cannot cast NUMBER '%s' to DECIMAL(%s, %s)", bigDecimal, precision, scale));
        }

        return Int128.valueOf(result.unscaledValue());
    }

    @UsedByGeneratedCode
    public static Slice shortDecimalToVarchar(long decimal, long scale, long varcharLength)
    {
        String stringValue = Decimals.toString(decimal, DecimalConversions.intScale(scale));
        // String is all-ASCII, so String.length() here returns actual code points count
        if (stringValue.length() <= varcharLength) {
            return utf8Slice(stringValue);
        }

        throw new TrinoException(INVALID_CAST_ARGUMENT, format("Value %s cannot be represented as varchar(%s)", stringValue, varcharLength));
    }

    @UsedByGeneratedCode
    public static Slice longDecimalToVarchar(Int128 decimal, long scale, long varcharLength)
    {
        String stringValue = Decimals.toString(decimal, DecimalConversions.intScale(scale));
        // String is all-ASCII, so String.length() here returns actual code points count
        if (stringValue.length() <= varcharLength) {
            return utf8Slice(stringValue);
        }

        throw new TrinoException(INVALID_CAST_ARGUMENT, format("Value %s cannot be represented as varchar(%s)", stringValue, varcharLength));
    }

    @UsedByGeneratedCode
    public static long varcharToShortDecimal(Slice value, long precision, long scale, long tenToScale)
    {
        int intScale = DecimalConversions.intScale(scale);

        long unscaled = parseShortDecimal(value, 0, value.length(), intScale);
        if (unscaled != NOT_SHORT_DECIMAL) {
            // a short decimal has a precision of at most 18, so the bound always fits in a long
            long bound = longPowerOfTen((int) precision);
            if (unscaled <= -bound || unscaled >= bound) {
                throw new TrinoException(INVALID_CAST_ARGUMENT, format("Cannot cast VARCHAR '%s' to DECIMAL(%s, %s). Value too large.", value.toStringUtf8(), precision, scale));
            }
            return unscaled;
        }

        BigDecimal result;
        String stringValue = value.toString(UTF_8);
        try {
            result = roundToScale(new BigDecimal(stringValue), intScale);
        }
        catch (NumberFormatException e) {
            throw new TrinoException(INVALID_CAST_ARGUMENT, format("Cannot cast VARCHAR '%s' to DECIMAL(%s, %s). Value is not a number.", stringValue, precision, scale));
        }
        catch (ArithmeticException e) {
            throw new TrinoException(INVALID_CAST_ARGUMENT, format("Cannot cast VARCHAR '%s' to DECIMAL(%s, %s). Value too large.", stringValue, precision, scale));
        }

        if (overflows(result, precision)) {
            throw new TrinoException(INVALID_CAST_ARGUMENT, format("Cannot cast VARCHAR '%s' to DECIMAL(%s, %s). Value too large.", stringValue, precision, scale));
        }

        return result.unscaledValue().longValue();
    }

    @UsedByGeneratedCode
    public static Int128 varcharToLongDecimal(Slice value, long precision, long scale, Int128 tenToScale)
    {
        BigDecimal result;
        String stringValue = value.toString(UTF_8);
        try {
            result = roundToScale(new BigDecimal(stringValue), DecimalConversions.intScale(scale));
        }
        catch (NumberFormatException e) {
            throw new TrinoException(INVALID_CAST_ARGUMENT, format("Cannot cast VARCHAR '%s' to DECIMAL(%s, %s). Value is not a number.", stringValue, precision, scale));
        }
        catch (ArithmeticException e) {
            throw new TrinoException(INVALID_CAST_ARGUMENT, format("Cannot cast VARCHAR '%s' to DECIMAL(%s, %s). Value too large.", stringValue, precision, scale));
        }

        if (overflows(result, precision)) {
            throw new TrinoException(INVALID_CAST_ARGUMENT, format("Cannot cast VARCHAR '%s' to DECIMAL(%s, %s). Value too large.", stringValue, precision, scale));
        }

        return Int128.valueOf(result.unscaledValue());
    }

    @UsedByGeneratedCode
    public static Json shortDecimalToJson(long decimal, long precision, long scale, long tenToScale)
    {
        return JsonItemBuilder.encodeShortDecimal((int) precision, DecimalConversions.intScale(scale), decimal);
    }

    @UsedByGeneratedCode
    public static Json longDecimalToJson(Int128 decimal, long precision, long scale, Int128 tenToScale)
    {
        return JsonItemBuilder.encodeLongDecimal((int) precision, DecimalConversions.intScale(scale), decimal);
    }

    @UsedByGeneratedCode
    public static Int128 jsonToLongDecimal(Json jsonValue, long precision, long scale, Int128 tenToScale)
    {
        try {
            return itemAsLongDecimal(jsonValue, intPrecision(precision), DecimalConversions.intScale(scale));
        }
        catch (NumberFormatException | JsonCastException e) {
            throw new TrinoException(INVALID_CAST_ARGUMENT, format("Cannot cast '%s' to DECIMAL(%s,%s)", JsonItems.toText(jsonValue).toStringUtf8(), precision, scale), e);
        }
    }

    @UsedByGeneratedCode
    public static Long jsonToShortDecimal(Json jsonValue, long precision, long scale, long tenToScale)
    {
        try {
            return itemAsShortDecimal(jsonValue, intPrecision(precision), DecimalConversions.intScale(scale));
        }
        catch (NumberFormatException | JsonCastException e) {
            throw new TrinoException(INVALID_CAST_ARGUMENT, format("Cannot cast '%s' to DECIMAL(%s,%s)", JsonItems.toText(jsonValue).toStringUtf8(), precision, scale), e);
        }
    }

    @UsedByGeneratedCode
    public static Variant shortDecimalToVariant(long decimal, long precision, long scale, long tenToScale)
    {
        return Variant.ofDecimal(BigDecimal.valueOf(decimal, DecimalConversions.intScale(scale)));
    }

    @UsedByGeneratedCode
    public static Variant longDecimalToVariant(Int128 decimal, long precision, long scale, Int128 tenToScale)
    {
        return Variant.ofDecimal(new BigDecimal(decimal.toBigInteger(), DecimalConversions.intScale(scale)));
    }

    @UsedByGeneratedCode
    public static Int128 variantToLongDecimal(Variant variant, long precision, long scale, Int128 tenToScale)
    {
        return VariantUtil.asLongDecimal(variant, intPrecision(precision), DecimalConversions.intScale(scale));
    }

    @UsedByGeneratedCode
    public static Long variantToShortDecimal(Variant variant, long precision, long scale, long tenToScale)
    {
        return VariantUtil.asShortDecimal(variant, intPrecision(precision), DecimalConversions.intScale(scale));
    }

    /// Rounds half-up to the given scale. Unlike [BigDecimal#setScale], decides values with an extreme
    /// exponent by magnitude, without computing a huge power of ten: tiny ones round to zero, and ones
    /// too large for any decimal type are rejected.
    ///
    /// @throws ArithmeticException if the value is too large for any decimal type
    public static BigDecimal roundToScale(BigDecimal value, int scale)
    {
        // For a non-zero value, 10^(magnitude - 1) <= abs(value) < 10^magnitude
        long magnitude = (long) value.precision() - value.scale();
        if (magnitude < -scale) {
            return BigDecimal.valueOf(0, scale);
        }
        if (value.signum() != 0 && magnitude > Decimals.MAX_PRECISION) {
            throw new ArithmeticException("Value too large");
        }
        return value.setScale(scale, HALF_UP);
    }

    @SuppressWarnings("NumericCastThatLosesPrecision")
    private static int intPrecision(long precision)
    {
        return (int) precision;
    }
}
