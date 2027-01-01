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
package io.trino.operator.scalar;

import com.google.common.math.DoubleMath;
import com.google.common.math.LongMath;
import io.airlift.slice.Slice;
import io.trino.metadata.SqlScalarFunction;
import io.trino.spi.TrinoException;
import io.trino.spi.block.Block;
import io.trino.spi.block.SqlMap;
import io.trino.spi.function.Constraint;
import io.trino.spi.function.Convention;
import io.trino.spi.function.Description;
import io.trino.spi.function.LiteralParameter;
import io.trino.spi.function.LiteralParameters;
import io.trino.spi.function.OperatorDependency;
import io.trino.spi.function.ScalarFunction;
import io.trino.spi.function.SqlNullable;
import io.trino.spi.function.SqlType;
import io.trino.spi.type.Decimals;
import io.trino.spi.type.Int128;
import io.trino.spi.type.StandardTypes;
import io.trino.spi.type.TrinoNumber;
import io.trino.spi.type.TrinoNumber.BigDecimalValue;
import io.trino.spi.type.TrinoNumber.Infinity;
import io.trino.spi.type.TrinoNumber.NotANumber;
import io.trino.type.BigintOperators;
import io.trino.type.BlockTypeOperators.BlockPositionHashCode;
import io.trino.type.BlockTypeOperators.BlockPositionIsIdentical;
import io.trino.type.IntegerOperators;
import io.trino.type.NumberOperators;
import io.trino.type.SmallintOperators;
import io.trino.type.TinyintOperators;
import org.apache.commons.math3.distribution.BetaDistribution;
import org.apache.commons.math3.distribution.TDistribution;
import org.apache.commons.math3.exception.MathIllegalArgumentException;
import org.apache.commons.math3.exception.MathIllegalStateException;
import org.apache.commons.math3.special.Beta;
import org.apache.commons.math3.special.Erf;

import java.math.BigDecimal;
import java.math.BigInteger;
import java.math.RoundingMode;
import java.util.concurrent.ThreadLocalRandom;

import static io.airlift.slice.Slices.utf8Slice;
import static io.trino.operator.scalar.ArrayVectorFunctions.vectorScale;
import static io.trino.spi.StandardErrorCode.INVALID_FUNCTION_ARGUMENT;
import static io.trino.spi.StandardErrorCode.NUMERIC_VALUE_OUT_OF_RANGE;
import static io.trino.spi.function.InvocationConvention.InvocationArgumentConvention.BLOCK_POSITION;
import static io.trino.spi.function.InvocationConvention.InvocationArgumentConvention.BLOCK_POSITION_NOT_NULL;
import static io.trino.spi.function.InvocationConvention.InvocationReturnConvention.FAIL_ON_NULL;
import static io.trino.spi.function.InvocationConvention.InvocationReturnConvention.NULLABLE_RETURN;
import static io.trino.spi.function.OperatorType.HASH_CODE;
import static io.trino.spi.function.OperatorType.IDENTICAL;
import static io.trino.spi.type.Decimals.longTenToNth;
import static io.trino.spi.type.Decimals.overflows;
import static io.trino.spi.type.DoubleType.DOUBLE;
import static io.trino.spi.type.Int128Math.add;
import static io.trino.spi.type.Int128Math.negate;
import static io.trino.spi.type.Int128Math.rescale;
import static io.trino.spi.type.Int128Math.rescaleTruncate;
import static io.trino.spi.type.Int128Math.subtract;
import static io.trino.type.DecimalOperators.moduloScalarFunction;
import static io.trino.type.NumberOperators.toTrinoNumber;
import static io.trino.util.Failures.checkCondition;
import static java.lang.Character.MAX_RADIX;
import static java.lang.Character.MIN_RADIX;
import static java.lang.Float.floatToRawIntBits;
import static java.lang.Float.intBitsToFloat;
import static java.lang.Math.toIntExact;
import static java.lang.String.format;
import static java.lang.runtime.ExactConversionsSupport.isLongToByteExact;
import static java.lang.runtime.ExactConversionsSupport.isLongToIntExact;
import static java.lang.runtime.ExactConversionsSupport.isLongToShortExact;

public final class MathFunctions
{
    public static final SqlScalarFunction DECIMAL_MOD_FUNCTION = moduloScalarFunction();

    // The computed beta cdf is wrong when both parameters are below about 1e-154
    private static final double MIN_BETA_PARAMETER = 1e-150;
    // The error of the computed beta cdf grows with the larger parameter, and reaches about 0.0002 at this limit
    private static final double MAX_BETA_PARAMETER = 1e12;
    // Safeguard only, parameters within the limits need fewer than 100,000 iterations
    private static final int MAX_BETA_CDF_ITERATIONS = 1_000_000;
    // Small enough for the relative accuracy of the solver to decide, as the result can be close to 0
    private static final double INVERSE_BETA_CDF_ABSOLUTE_ACCURACY = 1e-300;

    private static final Int128[] DECIMAL_HALF_UNSCALED_FOR_SCALE;
    private static final Int128[] DECIMAL_ALMOST_HALF_UNSCALED_FOR_SCALE;

    static {
        DECIMAL_HALF_UNSCALED_FOR_SCALE = new Int128[Decimals.MAX_PRECISION + 1];
        DECIMAL_ALMOST_HALF_UNSCALED_FOR_SCALE = new Int128[Decimals.MAX_PRECISION + 1];
        DECIMAL_HALF_UNSCALED_FOR_SCALE[0] = Int128.ZERO;
        DECIMAL_ALMOST_HALF_UNSCALED_FOR_SCALE[0] = Int128.ZERO;
        for (int scale = 1; scale <= Decimals.MAX_PRECISION; ++scale) {
            DECIMAL_HALF_UNSCALED_FOR_SCALE[scale] = Int128.valueOf(
                    BigInteger.TEN
                            .pow(scale)
                            .divide(BigInteger.valueOf(2)));
            DECIMAL_ALMOST_HALF_UNSCALED_FOR_SCALE[scale] = Int128.valueOf(
                    BigInteger.TEN
                            .pow(scale)
                            .divide(BigInteger.valueOf(2))
                            .subtract(BigInteger.ONE));
        }
    }

    private MathFunctions() {}

    @Description("Absolute value")
    @ScalarFunction("abs")
    @SqlType(StandardTypes.TINYINT)
    public static long absTinyint(@SqlType(StandardTypes.TINYINT) long num)
    {
        checkCondition(num != Byte.MIN_VALUE, NUMERIC_VALUE_OUT_OF_RANGE, "Value -128 is out of range for abs(tinyint)");
        return Math.abs(num);
    }

    @Description("Absolute value")
    @ScalarFunction("abs")
    @SqlType(StandardTypes.SMALLINT)
    public static long absSmallint(@SqlType(StandardTypes.SMALLINT) long num)
    {
        checkCondition(num != Short.MIN_VALUE, NUMERIC_VALUE_OUT_OF_RANGE, "Value -32768 is out of range for abs(smallint)");
        return Math.abs(num);
    }

    @Description("Absolute value")
    @ScalarFunction("abs")
    @SqlType(StandardTypes.INTEGER)
    public static long absInteger(@SqlType(StandardTypes.INTEGER) long num)
    {
        checkCondition(num != Integer.MIN_VALUE, NUMERIC_VALUE_OUT_OF_RANGE, "Value -2147483648 is out of range for abs(integer)");
        return Math.abs(num);
    }

    @Description("Absolute value")
    @ScalarFunction
    @SqlType(StandardTypes.BIGINT)
    public static long abs(@SqlType(StandardTypes.BIGINT) long num)
    {
        checkCondition(num != Long.MIN_VALUE, NUMERIC_VALUE_OUT_OF_RANGE, "Value -9223372036854775808 is out of range for abs(bigint)");
        return Math.abs(num);
    }

    @Description("Absolute value")
    @ScalarFunction(neverFails = true)
    @SqlType(StandardTypes.DOUBLE)
    public static double abs(@SqlType(StandardTypes.DOUBLE) double num)
    {
        return Math.abs(num);
    }

    @Description("Absolute value")
    @ScalarFunction(value = "abs", neverFails = true)
    @SqlType(StandardTypes.NUMBER)
    public static TrinoNumber abs(@SqlType(StandardTypes.NUMBER) TrinoNumber num)
    {
        return switch (num.toBigDecimal()) {
            case NotANumber() -> num;
            case Infinity(boolean _) -> TrinoNumber.from(new Infinity(false));
            case BigDecimalValue(BigDecimal value) -> TrinoNumber.from(value.abs());
        };
    }

    @ScalarFunction(value = "abs", neverFails = true)
    @Description("Absolute value")
    public static final class Abs
    {
        private Abs() {}

        @LiteralParameters({"p", "s"})
        @SqlType("decimal(p, s)")
        public static long absShort(@SqlType("decimal(p, s)") long arg)
        {
            return arg > 0 ? arg : -arg;
        }

        @LiteralParameters({"p", "s"})
        @SqlType("decimal(p, s)")
        public static Int128 absLong(@SqlType("decimal(p, s)") Int128 value)
        {
            if (value.isNegative()) {
                return negate(value);
            }
            return value;
        }
    }

    @Description("Absolute value")
    @ScalarFunction(value = "abs", neverFails = true)
    @SqlType(StandardTypes.REAL)
    public static long absReal(@SqlType(StandardTypes.REAL) long num)
    {
        return floatToRawIntBits(Math.abs(intBitsToFloat((int) num)));
    }

    @Description("Arc cosine")
    @ScalarFunction(neverFails = true)
    @SqlType(StandardTypes.DOUBLE)
    public static double acos(@SqlType(StandardTypes.DOUBLE) double num)
    {
        return Math.acos(num);
    }

    @Description("Arc sine")
    @ScalarFunction(neverFails = true)
    @SqlType(StandardTypes.DOUBLE)
    public static double asin(@SqlType(StandardTypes.DOUBLE) double num)
    {
        return Math.asin(num);
    }

    @Description("Arc tangent")
    @ScalarFunction(neverFails = true)
    @SqlType(StandardTypes.DOUBLE)
    public static double atan(@SqlType(StandardTypes.DOUBLE) double num)
    {
        return Math.atan(num);
    }

    @Description("Arc tangent of given fraction")
    @ScalarFunction(neverFails = true)
    @SqlType(StandardTypes.DOUBLE)
    public static double atan2(@SqlType(StandardTypes.DOUBLE) double num1, @SqlType(StandardTypes.DOUBLE) double num2)
    {
        return Math.atan2(num1, num2);
    }

    @Description("Cube root")
    @ScalarFunction(neverFails = true)
    @SqlType(StandardTypes.DOUBLE)
    public static double cbrt(@SqlType(StandardTypes.DOUBLE) double num)
    {
        return Math.cbrt(num);
    }

    @Description("Round up to nearest integer")
    @ScalarFunction(value = "ceiling", alias = "ceil", neverFails = true)
    @SqlType(StandardTypes.TINYINT)
    public static long ceilingTinyint(@SqlType(StandardTypes.TINYINT) long num)
    {
        return num;
    }

    @Description("Round up to nearest integer")
    @ScalarFunction(value = "ceiling", alias = "ceil", neverFails = true)
    @SqlType(StandardTypes.SMALLINT)
    public static long ceilingSmallint(@SqlType(StandardTypes.SMALLINT) long num)
    {
        return num;
    }

    @Description("Round up to nearest integer")
    @ScalarFunction(value = "ceiling", alias = "ceil", neverFails = true)
    @SqlType(StandardTypes.INTEGER)
    public static long ceilingInteger(@SqlType(StandardTypes.INTEGER) long num)
    {
        return num;
    }

    @Description("Round up to nearest integer")
    @ScalarFunction(alias = "ceil", neverFails = true)
    @SqlType(StandardTypes.BIGINT)
    public static long ceiling(@SqlType(StandardTypes.BIGINT) long num)
    {
        return num;
    }

    @Description("Round up to nearest integer")
    @ScalarFunction(alias = "ceil", neverFails = true)
    @SqlType(StandardTypes.DOUBLE)
    public static double ceiling(@SqlType(StandardTypes.DOUBLE) double num)
    {
        return Math.ceil(num);
    }

    @Description("Round up to nearest integer")
    @ScalarFunction(value = "ceiling", alias = "ceil", neverFails = true)
    @SqlType(StandardTypes.REAL)
    public static long ceilingReal(@SqlType(StandardTypes.REAL) long num)
    {
        return floatToRawIntBits((float) ceiling(intBitsToFloat((int) num)));
    }

    @Description("Round up to nearest integer")
    @ScalarFunction(alias = "ceil", neverFails = true)
    @SqlType(StandardTypes.NUMBER)
    public static TrinoNumber ceiling(@SqlType(StandardTypes.NUMBER) TrinoNumber num)
    {
        return switch (num.toBigDecimal()) {
            case NotANumber(), Infinity(_) -> num;
            case BigDecimalValue(BigDecimal value) -> TrinoNumber.from(value.setScale(0, RoundingMode.CEILING));
        };
    }

    @ScalarFunction(value = "ceiling", alias = "ceil", neverFails = true)
    @Description("Round up to nearest integer")
    public static final class Ceiling
    {
        private Ceiling() {}

        @LiteralParameters({"p", "s", "rp"})
        @SqlType("decimal(rp,0)")
        @Constraint(variable = "rp", expression = "p - s + min(s, 1)")
        public static long ceilingShort(@LiteralParameter("s") int numScale, @SqlType("decimal(p, s)") long num)
        {
            long rescaleFactor = Decimals.longTenToNth(numScale);
            long increment = (num % rescaleFactor > 0) ? 1 : 0;
            return num / rescaleFactor + increment;
        }

        @LiteralParameters({"p", "s", "rp"})
        @SqlType("decimal(rp,0)")
        @Constraint(variable = "rp", expression = "p - s + min(s, 1)")
        public static Int128 ceilingLong(@LiteralParameter("s") int numScale, @SqlType("decimal(p, s)") Int128 num)
        {
            if (num.isZero()) {
                return num;
            }

            Int128 other;
            if (num.isNegative()) {
                other = DECIMAL_HALF_UNSCALED_FOR_SCALE[numScale];
            }
            else {
                other = DECIMAL_ALMOST_HALF_UNSCALED_FOR_SCALE[numScale];
            }

            long[] tmp = new long[2];
            add(num.getHigh(), num.getLow(), other.getHigh(), other.getLow(), tmp, 0);
            rescale(tmp[0], tmp[1], -numScale, tmp, 0);
            return Int128.valueOf(tmp);
        }

        @LiteralParameters({"p", "s", "rp"})
        @SqlType("decimal(rp,0)")
        @Constraint(variable = "rp", expression = "p - s + min(s, 1)")
        public static long ceilingLongShort(@LiteralParameter("s") int numScale, @SqlType("decimal(p, s)") Int128 num)
        {
            return ceilingLong(numScale, num).toLongExact();
        }
    }

    @Description("Round to integer by dropping digits after decimal point")
    @ScalarFunction(neverFails = true)
    @SqlType(StandardTypes.DOUBLE)
    public static double truncate(@SqlType(StandardTypes.DOUBLE) double num)
    {
        return Math.signum(num) * Math.floor(Math.abs(num));
    }

    @Description("Round to integer by dropping digits after decimal point")
    @ScalarFunction(neverFails = true)
    @SqlType(StandardTypes.REAL)
    public static long truncate(@SqlType(StandardTypes.REAL) long num)
    {
        float numInFloat = intBitsToFloat((int) num);
        return floatToRawIntBits((float) (Math.signum(numInFloat) * Math.floor(Math.abs(numInFloat))));
    }

    @Description("Round to integer by dropping digits after decimal point")
    @ScalarFunction(neverFails = true)
    @SqlType(StandardTypes.NUMBER)
    public static TrinoNumber truncate(@SqlType(StandardTypes.NUMBER) TrinoNumber num)
    {
        return switch (num.toBigDecimal()) {
            case NotANumber(), Infinity(boolean _) -> num;
            case BigDecimalValue(BigDecimal value) -> TrinoNumber.from(value.setScale(0, RoundingMode.DOWN));
        };
    }

    @Description("Cosine")
    @ScalarFunction(neverFails = true)
    @SqlType(StandardTypes.DOUBLE)
    public static double cos(@SqlType(StandardTypes.DOUBLE) double num)
    {
        return Math.cos(num);
    }

    @Description("Hyperbolic cosine")
    @ScalarFunction(neverFails = true)
    @SqlType(StandardTypes.DOUBLE)
    public static double cosh(@SqlType(StandardTypes.DOUBLE) double num)
    {
        return Math.cosh(num);
    }

    @Description("Converts an angle in radians to degrees")
    @ScalarFunction(neverFails = true)
    @SqlType(StandardTypes.DOUBLE)
    public static double degrees(@SqlType(StandardTypes.DOUBLE) double radians)
    {
        return Math.toDegrees(radians);
    }

    @Description("Euler's number")
    @ScalarFunction(neverFails = true)
    @SqlType(StandardTypes.DOUBLE)
    public static double e()
    {
        return Math.E;
    }

    @Description("Euler's number raised to the given power")
    @ScalarFunction(neverFails = true)
    @SqlType(StandardTypes.DOUBLE)
    public static double exp(@SqlType(StandardTypes.DOUBLE) double num)
    {
        return Math.exp(num);
    }

    @Description("Round down to nearest integer")
    @ScalarFunction(value = "floor", neverFails = true)
    @SqlType(StandardTypes.TINYINT)
    public static long floorTinyint(@SqlType(StandardTypes.TINYINT) long num)
    {
        return num;
    }

    @Description("Round down to nearest integer")
    @ScalarFunction(value = "floor", neverFails = true)
    @SqlType(StandardTypes.SMALLINT)
    public static long floorSmallint(@SqlType(StandardTypes.SMALLINT) long num)
    {
        return num;
    }

    @Description("Round down to nearest integer")
    @ScalarFunction(value = "floor", neverFails = true)
    @SqlType(StandardTypes.INTEGER)
    public static long floorInteger(@SqlType(StandardTypes.INTEGER) long num)
    {
        return num;
    }

    @Description("Round down to nearest integer")
    @ScalarFunction(neverFails = true)
    @SqlType(StandardTypes.BIGINT)
    public static long floor(@SqlType(StandardTypes.BIGINT) long num)
    {
        return num;
    }

    @Description("Round down to nearest integer")
    @ScalarFunction(neverFails = true)
    @SqlType(StandardTypes.DOUBLE)
    public static double floor(@SqlType(StandardTypes.DOUBLE) double num)
    {
        return Math.floor(num);
    }

    @Description("Round down to nearest integer")
    @ScalarFunction(neverFails = true)
    @SqlType(StandardTypes.NUMBER)
    public static TrinoNumber floor(@SqlType(StandardTypes.NUMBER) TrinoNumber num)
    {
        return switch (num.toBigDecimal()) {
            case NotANumber(), Infinity(boolean _) -> num;
            case BigDecimalValue(BigDecimal value) -> TrinoNumber.from(value.setScale(0, RoundingMode.FLOOR));
        };
    }

    @ScalarFunction(value = "floor", neverFails = true)
    @Description("Round down to nearest integer")
    public static final class Floor
    {
        private Floor() {}

        @LiteralParameters({"p", "s", "rp"})
        @SqlType("decimal(rp,0)")
        @Constraint(variable = "rp", expression = "p - s + min(s, 1)")
        public static long floorShort(@LiteralParameter("s") int numScale, @SqlType("decimal(p, s)") long num)
        {
            long rescaleFactor = Decimals.longTenToNth(numScale);
            long increment = (num % rescaleFactor) < 0 ? -1 : 0;
            return num / rescaleFactor + increment;
        }

        @LiteralParameters({"p", "s", "rp"})
        @SqlType("decimal(rp,0)")
        @Constraint(variable = "rp", expression = "p - s + min(s, 1)")
        public static Int128 floorLong(@LiteralParameter("s") int numScale, @SqlType("decimal(p, s)") Int128 num)
        {
            if (num.isZero()) {
                return num;
            }

            Int128 other;
            if (num.isNegative()) {
                other = DECIMAL_ALMOST_HALF_UNSCALED_FOR_SCALE[numScale];
            }
            else {
                other = DECIMAL_HALF_UNSCALED_FOR_SCALE[numScale];
            }

            long[] result = new long[2];
            subtract(num.getHigh(), num.getLow(), other.getHigh(), other.getLow(), result, 0);
            rescale(result[0], result[1], -numScale, result, 0);
            return Int128.valueOf(result);
        }

        @LiteralParameters({"p", "s", "rp"})
        @SqlType("decimal(rp,0)")
        @Constraint(variable = "rp", expression = "p - s + min(s, 1)")
        public static long floorLongShort(@LiteralParameter("s") int numScale, @SqlType("decimal(p, s)") Int128 num)
        {
            return floorLong(numScale, num).toLongExact();
        }
    }

    @Description("Round down to nearest integer")
    @ScalarFunction(value = "floor", neverFails = true)
    @SqlType(StandardTypes.REAL)
    public static long floorReal(@SqlType(StandardTypes.REAL) long num)
    {
        return floatToRawIntBits((float) floor(intBitsToFloat((int) num)));
    }

    @Description("Natural logarithm")
    @ScalarFunction(neverFails = true)
    @SqlType(StandardTypes.DOUBLE)
    public static double ln(@SqlType(StandardTypes.DOUBLE) double num)
    {
        return Math.log(num);
    }

    @Description("Logarithm to given base")
    @ScalarFunction(neverFails = true)
    @SqlType(StandardTypes.DOUBLE)
    public static double log(@SqlType(StandardTypes.DOUBLE) double base, @SqlType(StandardTypes.DOUBLE) double number)
    {
        return Math.log(number) / Math.log(base);
    }

    @Description("Logarithm to base 2")
    @ScalarFunction(neverFails = true)
    @SqlType(StandardTypes.DOUBLE)
    public static double log2(@SqlType(StandardTypes.DOUBLE) double num)
    {
        return Math.log(num) / Math.log(2);
    }

    @Description("Logarithm to base 10")
    @ScalarFunction(neverFails = true)
    @SqlType(StandardTypes.DOUBLE)
    public static double log10(@SqlType(StandardTypes.DOUBLE) double num)
    {
        return Math.log10(num);
    }

    @Description("Remainder of given quotient")
    @ScalarFunction("mod")
    @SqlType(StandardTypes.TINYINT)
    public static long modTinyint(@SqlType(StandardTypes.TINYINT) long num1, @SqlType(StandardTypes.TINYINT) long num2)
    {
        return TinyintOperators.modulo(num1, num2);
    }

    @Description("Remainder of given quotient")
    @ScalarFunction("mod")
    @SqlType(StandardTypes.SMALLINT)
    public static long modSmallint(@SqlType(StandardTypes.SMALLINT) long num1, @SqlType(StandardTypes.SMALLINT) long num2)
    {
        return SmallintOperators.modulo(num1, num2);
    }

    @Description("Remainder of given quotient")
    @ScalarFunction("mod")
    @SqlType(StandardTypes.INTEGER)
    public static long modInteger(@SqlType(StandardTypes.INTEGER) long num1, @SqlType(StandardTypes.INTEGER) long num2)
    {
        return IntegerOperators.modulo(num1, num2);
    }

    @Description("Remainder of given quotient")
    @ScalarFunction
    @SqlType(StandardTypes.BIGINT)
    public static long mod(@SqlType(StandardTypes.BIGINT) long num1, @SqlType(StandardTypes.BIGINT) long num2)
    {
        return BigintOperators.modulo(num1, num2);
    }

    @Description("Remainder of given quotient")
    @ScalarFunction(neverFails = true)
    @SqlType(StandardTypes.DOUBLE)
    public static double mod(@SqlType(StandardTypes.DOUBLE) double num1, @SqlType(StandardTypes.DOUBLE) double num2)
    {
        return num1 % num2;
    }

    @Description("Remainder of given quotient")
    @ScalarFunction(value = "mod", neverFails = true)
    @SqlType(StandardTypes.REAL)
    public static long modReal(@SqlType(StandardTypes.REAL) long num1, @SqlType(StandardTypes.REAL) long num2)
    {
        return floatToRawIntBits(intBitsToFloat((int) num1) % intBitsToFloat((int) num2));
    }

    @Description("Remainder of given quotient")
    @ScalarFunction
    @SqlType(StandardTypes.NUMBER)
    public static TrinoNumber mod(@SqlType(StandardTypes.NUMBER) TrinoNumber num1, @SqlType(StandardTypes.NUMBER) TrinoNumber num2)
    {
        return NumberOperators.modulo(num1, num2);
    }

    @Description("The constant Pi")
    @ScalarFunction(neverFails = true)
    @SqlType(StandardTypes.DOUBLE)
    public static double pi()
    {
        return Math.PI;
    }

    @Description("Value raised to the power of exponent")
    @ScalarFunction(alias = "pow", neverFails = true)
    @SqlType(StandardTypes.DOUBLE)
    public static double power(@SqlType(StandardTypes.DOUBLE) double num, @SqlType(StandardTypes.DOUBLE) double exponent)
    {
        return Math.pow(num, exponent);
    }

    @Description("Converts an angle in degrees to radians")
    @ScalarFunction(neverFails = true)
    @SqlType(StandardTypes.DOUBLE)
    public static double radians(@SqlType(StandardTypes.DOUBLE) double degrees)
    {
        return Math.toRadians(degrees);
    }

    @Description("A pseudo-random value")
    @ScalarFunction(alias = "rand", deterministic = false, neverFails = true)
    @SqlType(StandardTypes.DOUBLE)
    public static double random()
    {
        return ThreadLocalRandom.current().nextDouble();
    }

    @Description("A pseudo-random number between 0 and value (exclusive)")
    @ScalarFunction(value = "random", alias = "rand", deterministic = false)
    @SqlType(StandardTypes.TINYINT)
    public static long randomTinyint(@SqlType(StandardTypes.TINYINT) long value)
    {
        checkCondition(value > 0, INVALID_FUNCTION_ARGUMENT, "bound must be positive");
        return ThreadLocalRandom.current().nextInt((int) value);
    }

    @Description("A pseudo-random number between 0 and value (exclusive)")
    @ScalarFunction(value = "random", alias = "rand", deterministic = false)
    @SqlType(StandardTypes.SMALLINT)
    public static long randomSmallint(@SqlType(StandardTypes.SMALLINT) long value)
    {
        checkCondition(value > 0, INVALID_FUNCTION_ARGUMENT, "bound must be positive");
        return ThreadLocalRandom.current().nextInt((int) value);
    }

    @Description("A pseudo-random number between 0 and value (exclusive)")
    @ScalarFunction(value = "random", alias = "rand", deterministic = false)
    @SqlType(StandardTypes.INTEGER)
    public static long randomInteger(@SqlType(StandardTypes.INTEGER) long value)
    {
        checkCondition(value > 0, INVALID_FUNCTION_ARGUMENT, "bound must be positive");
        return ThreadLocalRandom.current().nextInt((int) value);
    }

    @Description("A pseudo-random number between 0 and value (exclusive)")
    @ScalarFunction(alias = "rand", deterministic = false)
    @SqlType(StandardTypes.BIGINT)
    public static long random(@SqlType(StandardTypes.BIGINT) long value)
    {
        checkCondition(value > 0, INVALID_FUNCTION_ARGUMENT, "bound must be positive");
        return ThreadLocalRandom.current().nextLong(value);
    }

    @Description("A pseudo-random number between start and stop (exclusive)")
    @ScalarFunction(value = "random", alias = "rand", deterministic = false)
    @SqlType(StandardTypes.TINYINT)
    public static long randomTinyint(@SqlType(StandardTypes.TINYINT) long start, @SqlType(StandardTypes.TINYINT) long stop)
    {
        checkCondition(start < stop, INVALID_FUNCTION_ARGUMENT, "start value must be less than stop value");
        return ThreadLocalRandom.current().nextLong(start, stop);
    }

    @Description("A pseudo-random number between start and stop (exclusive)")
    @ScalarFunction(value = "random", alias = "rand", deterministic = false)
    @SqlType(StandardTypes.SMALLINT)
    public static long randomSmallint(@SqlType(StandardTypes.SMALLINT) long start, @SqlType(StandardTypes.SMALLINT) long stop)
    {
        checkCondition(start < stop, INVALID_FUNCTION_ARGUMENT, "start value must be less than stop value");
        return ThreadLocalRandom.current().nextInt((int) start, (int) stop);
    }

    @Description("A pseudo-random number between start and stop (exclusive)")
    @ScalarFunction(value = "random", alias = "rand", deterministic = false)
    @SqlType(StandardTypes.INTEGER)
    public static long randomInteger(@SqlType(StandardTypes.INTEGER) long start, @SqlType(StandardTypes.INTEGER) long stop)
    {
        checkCondition(start < stop, INVALID_FUNCTION_ARGUMENT, "start value must be less than stop value");
        return ThreadLocalRandom.current().nextInt((int) start, (int) stop);
    }

    @Description("A pseudo-random number between start and stop (exclusive)")
    @ScalarFunction(value = "random", alias = "rand", deterministic = false)
    @SqlType(StandardTypes.BIGINT)
    public static long random(@SqlType(StandardTypes.BIGINT) long start, @SqlType(StandardTypes.BIGINT) long stop)
    {
        checkCondition(start < stop, INVALID_FUNCTION_ARGUMENT, "start value must be less than stop value");
        return ThreadLocalRandom.current().nextLong(start, stop);
    }

    @Description("Inverse of normal cdf given a mean, std, and probability")
    @ScalarFunction
    @SqlType(StandardTypes.DOUBLE)
    public static double inverseNormalCdf(@SqlType(StandardTypes.DOUBLE) double mean, @SqlType(StandardTypes.DOUBLE) double sd, @SqlType(StandardTypes.DOUBLE) double p)
    {
        checkCondition(p > 0 && p < 1, INVALID_FUNCTION_ARGUMENT, "p must be 0 > p > 1");
        checkCondition(sd > 0, INVALID_FUNCTION_ARGUMENT, "sd must be > 0");

        return mean + sd * 1.4142135623730951 * Erf.erfInv(2 * p - 1);
    }

    @Description("Normal cdf given a mean, standard deviation, and value")
    @ScalarFunction
    @SqlType(StandardTypes.DOUBLE)
    public static double normalCdf(
            @SqlType(StandardTypes.DOUBLE) double mean,
            @SqlType(StandardTypes.DOUBLE) double standardDeviation,
            @SqlType(StandardTypes.DOUBLE) double value)
    {
        checkCondition(standardDeviation > 0, INVALID_FUNCTION_ARGUMENT, "standardDeviation must be > 0");
        return 0.5 * (1 + Erf.erf((value - mean) / (standardDeviation * Math.sqrt(2))));
    }

    @Description("Inverse of Beta cdf given a, b parameters and probability")
    @ScalarFunction
    @SqlType(StandardTypes.DOUBLE)
    public static double inverseBetaCdf(
            @SqlType(StandardTypes.DOUBLE) double a,
            @SqlType(StandardTypes.DOUBLE) double b,
            @SqlType(StandardTypes.DOUBLE) double p)
    {
        checkCondition(p >= 0 && p <= 1, INVALID_FUNCTION_ARGUMENT, "p must be 0 >= p >= 1");
        checkCondition(a > 0 && b > 0, INVALID_FUNCTION_ARGUMENT, "a, b must be > 0");
        try {
            return betaDistribution(a, b).inverseCumulativeProbability(p);
        }
        catch (MathIllegalStateException | MathIllegalArgumentException e) {
            throw new TrinoException(INVALID_FUNCTION_ARGUMENT, "Cannot compute inverse_beta_cdf for a=%s, b=%s, p=%s".formatted(a, b, p), e);
        }
    }

    @Description("Beta cdf given the a, b parameters and value")
    @ScalarFunction
    @SqlType(StandardTypes.DOUBLE)
    public static double betaCdf(
            @SqlType(StandardTypes.DOUBLE) double a,
            @SqlType(StandardTypes.DOUBLE) double b,
            @SqlType(StandardTypes.DOUBLE) double value)
    {
        checkCondition(value >= 0 && value <= 1, INVALID_FUNCTION_ARGUMENT, "value must be 0 >= v >= 1");
        checkCondition(a > 0 && b > 0, INVALID_FUNCTION_ARGUMENT, "a, b must be > 0");
        try {
            // Rounding errors can put the result slightly outside of [0, 1]
            return Math.clamp(betaDistribution(a, b).cumulativeProbability(value), 0.0, 1.0);
        }
        catch (MathIllegalStateException | MathIllegalArgumentException e) {
            throw new TrinoException(INVALID_FUNCTION_ARGUMENT, "Cannot compute beta_cdf for a=%s, b=%s, value=%s".formatted(a, b, value), e);
        }
    }

    private static BetaDistribution betaDistribution(double a, double b)
    {
        return new BetaDistribution(null, a, b, INVERSE_BETA_CDF_ABSOLUTE_ACCURACY)
        {
            // Called also by the solver of inverseCumulativeProbability, so the parameter check and the iteration limit apply to both functions
            @Override
            public double cumulativeProbability(double x)
            {
                if (x <= 0 || x >= 1) {
                    return super.cumulativeProbability(x);
                }
                checkCondition(
                        Math.min(a, b) >= MIN_BETA_PARAMETER && Math.max(a, b) <= MAX_BETA_PARAMETER,
                        INVALID_FUNCTION_ARGUMENT,
                        "a, b must be between %s and %s",
                        MIN_BETA_PARAMETER,
                        MAX_BETA_PARAMETER);
                return Beta.regularizedBeta(x, a, b, MAX_BETA_CDF_ITERATIONS);
            }
        };
    }

    @Description("Student's t-distribution cumulative density function given the x and degrees of freedom")
    @ScalarFunction
    @SqlType(StandardTypes.DOUBLE)
    public static double tCdf(
            @SqlType(StandardTypes.DOUBLE) double x,
            @SqlType(StandardTypes.DOUBLE) double degreesOfFreedom)
    {
        if (degreesOfFreedom < 1) {
            throw new TrinoException(INVALID_FUNCTION_ARGUMENT, "degrees of freedom must be greater than or equal to 1");
        }
        return new TDistribution(degreesOfFreedom).cumulativeProbability(x);
    }

    @Description("Student's t-distribution given the x and degrees of freedom")
    @ScalarFunction
    @SqlType(StandardTypes.DOUBLE)
    public static double tPdf(
            @SqlType(StandardTypes.DOUBLE) double x,
            @SqlType(StandardTypes.DOUBLE) double degreesOfFreedom)
    {
        if (degreesOfFreedom < 1) {
            throw new TrinoException(INVALID_FUNCTION_ARGUMENT, "degrees of freedom must be greater than or equal to 1");
        }
        return new TDistribution(degreesOfFreedom).density(x);
    }

    @Description("Round to nearest integer")
    @ScalarFunction(value = "round", neverFails = true)
    @SqlType(StandardTypes.TINYINT)
    public static long roundTinyint(@SqlType(StandardTypes.TINYINT) long num)
    {
        return num;
    }

    @Description("Round to nearest integer")
    @ScalarFunction(value = "round", neverFails = true)
    @SqlType(StandardTypes.SMALLINT)
    public static long roundSmallint(@SqlType(StandardTypes.SMALLINT) long num)
    {
        return num;
    }

    @Description("Round to nearest integer")
    @ScalarFunction(value = "round", neverFails = true)
    @SqlType(StandardTypes.INTEGER)
    public static long roundInteger(@SqlType(StandardTypes.INTEGER) long num)
    {
        return num;
    }

    @Description("Round to nearest integer")
    @ScalarFunction(neverFails = true)
    @SqlType(StandardTypes.BIGINT)
    public static long round(@SqlType(StandardTypes.BIGINT) long num)
    {
        return num;
    }

    @Description("Round to nearest integer")
    @ScalarFunction("round")
    @SqlType(StandardTypes.TINYINT)
    public static long roundTinyint(@SqlType(StandardTypes.TINYINT) long num, @SqlType(StandardTypes.INTEGER) long decimals)
    {
        long rounded = roundLong(num, decimals);
        if (!isLongToByteExact(rounded)) {
            throw new TrinoException(NUMERIC_VALUE_OUT_OF_RANGE, "Out of range for tinyint: " + rounded);
        }
        return (byte) rounded;
    }

    @Description("Round to nearest integer")
    @ScalarFunction("round")
    @SqlType(StandardTypes.SMALLINT)
    public static long roundSmallint(@SqlType(StandardTypes.SMALLINT) long num, @SqlType(StandardTypes.INTEGER) long decimals)
    {
        long rounded = roundLong(num, decimals);
        if (!isLongToShortExact(rounded)) {
            throw new TrinoException(NUMERIC_VALUE_OUT_OF_RANGE, "Out of range for smallint: " + rounded);
        }
        return (short) rounded;
    }

    @Description("Round to nearest integer")
    @ScalarFunction("round")
    @SqlType(StandardTypes.INTEGER)
    public static long roundInteger(@SqlType(StandardTypes.INTEGER) long num, @SqlType(StandardTypes.INTEGER) long decimals)
    {
        long rounded = roundLong(num, decimals);
        if (!isLongToIntExact(rounded)) {
            throw new TrinoException(NUMERIC_VALUE_OUT_OF_RANGE, "Out of range for integer: " + rounded);
        }
        return (int) rounded;
    }

    @Description("Round to nearest integer")
    @ScalarFunction
    @SqlType(StandardTypes.BIGINT)
    public static long round(@SqlType(StandardTypes.BIGINT) long num, @SqlType(StandardTypes.INTEGER) long decimals)
    {
        return roundLong(num, decimals);
    }

    private static long roundLong(long num, long decimals)
    {
        if (decimals >= 0) {
            return num;
        }

        try {
            long factor = Math.powExact(10L, toIntExact(-decimals));
            return Math.multiplyExact(LongMath.divide(num, factor, RoundingMode.HALF_UP), factor);
        }
        catch (ArithmeticException e) {
            throw new TrinoException(NUMERIC_VALUE_OUT_OF_RANGE, "numerical overflow: " + num, e);
        }
    }

    @Description("Round to nearest integer")
    @ScalarFunction(neverFails = true)
    @SqlType(StandardTypes.DOUBLE)
    public static double round(@SqlType(StandardTypes.DOUBLE) double num)
    {
        return round(num, 0);
    }

    @Description("Round to given number of decimal places")
    @ScalarFunction(value = "round", neverFails = true)
    @SqlType(StandardTypes.REAL)
    public static long roundReal(@SqlType(StandardTypes.REAL) long num)
    {
        return roundReal(num, 0);
    }

    @Description("Round to given number of decimal places")
    @ScalarFunction(neverFails = true)
    @SqlType(StandardTypes.DOUBLE)
    public static double round(@SqlType(StandardTypes.DOUBLE) double num, @SqlType(StandardTypes.INTEGER) long decimals)
    {
        if (Double.isNaN(num) || Double.isInfinite(num)) {
            return num;
        }

        double factor = Math.pow(10, decimals);
        int sign = (num < 0) ? -1 : 1;
        if (factor == 0) {
            // decimals so negative that 10^decimals underflows to 0; the rounding place value
            // is larger than any finite magnitude, so any finite num rounds to 0. The sign is
            // preserved (yielding -0.0 for negative num), consistent with the general path below.
            return sign * 0.0;
        }

        double rescaled = sign * num * factor;
        long rescaledRound = Math.round(rescaled);
        if (rescaledRound != Long.MAX_VALUE) {
            return sign * (rescaledRound / factor);
        }
        if (Double.isInfinite(rescaled)) {
            // num has max 17 precisions, so to make round actually do something, decimals must be smaller than 17.
            // then factor must be smaller than 10^17
            // then in order for rescaled to be greater than Double.MAX_VALUE, num must be greater than 1.8E291 with many trailing zeros
            // in which case, rounding is no op anyway
            return num;
        }
        return sign * DoubleMath.roundToBigInteger(rescaled, RoundingMode.HALF_UP).doubleValue() / factor;
    }

    @Description("Round to given number of decimal places")
    @ScalarFunction(value = "round", neverFails = true)
    @SqlType(StandardTypes.REAL)
    public static long roundReal(@SqlType(StandardTypes.REAL) long num, @SqlType(StandardTypes.INTEGER) long decimals)
    {
        float numInFloat = intBitsToFloat((int) num);
        if (Float.isNaN(numInFloat) || Float.isInfinite(numInFloat)) {
            return num;
        }

        double factor = Math.pow(10, decimals);
        int sign = (numInFloat < 0) ? -1 : 1;
        if (factor == 0) {
            // decimals so negative that 10^decimals underflows to 0; the rounding place value
            // is larger than any finite magnitude, so any finite num rounds to 0. The sign is
            // preserved (yielding -0.0 for negative num), consistent with the general path below.
            return floatToRawIntBits(sign * 0.0f);
        }

        double result;
        double rescaled = sign * numInFloat * factor;
        long rescaledRound = Math.round(rescaled);
        if (rescaledRound != Long.MAX_VALUE) {
            result = sign * (rescaledRound / factor);
        }
        else if (Double.isInfinite(rescaled)) {
            // numInFloat is max at 3.4028235e+38f, to make rescale greater than Double.MAX_VALUE, decimals must be greater than 270
            // but numInFloat has max 8 precision, so rounding is no op
            return num;
        }
        else {
            result = sign * (DoubleMath.roundToBigInteger(rescaled, RoundingMode.HALF_UP).doubleValue() / factor);
        }
        @SuppressWarnings("NumericCastThatLosesPrecision")
        float resultAsFloat = (float) result;
        return floatToRawIntBits(resultAsFloat);
    }

    @Description("Round to nearest integer")
    @ScalarFunction(neverFails = true)
    @SqlType(StandardTypes.NUMBER)
    public static TrinoNumber round(@SqlType(StandardTypes.NUMBER) TrinoNumber num)
    {
        return round(num, 0);
    }

    @Description("Round to given number of decimal places")
    @ScalarFunction
    @SqlType(StandardTypes.NUMBER)
    public static TrinoNumber round(@SqlType(StandardTypes.NUMBER) TrinoNumber num, @SqlType(StandardTypes.INTEGER) long decimals)
    {
        return switch (num.toBigDecimal()) {
            case NotANumber(), Infinity(_) -> num;
            case BigDecimalValue(BigDecimal value) -> {
                // Avoid computing a huge power of ten when the result is the input or zero
                if (decimals >= value.scale()) {
                    yield num;
                }
                if (value.precision() - value.scale() < -decimals) {
                    yield TrinoNumber.ZERO;
                }
                yield toTrinoNumber(value.setScale(toIntExact(decimals), RoundingMode.HALF_UP));
            }
        };
    }

    @ScalarFunction(value = "round", neverFails = true)
    @Description("Round to nearest integer")
    public static final class Round
    {
        private Round() {}

        @LiteralParameters({"p", "s", "rp", "rs"})
        @SqlType("decimal(rp, rs)")
        @Constraint(variable = "rp", expression = "min(38, p - s + min(1, s))")
        @Constraint(variable = "rs", expression = "0")
        public static long roundShort(@LiteralParameter("s") int numScale, @SqlType("decimal(p, s)") long num)
        {
            if (num == 0) {
                return 0;
            }
            if (numScale == 0) {
                return num;
            }
            if (num < 0) {
                return -roundShort(numScale, -num);
            }

            long rescaleFactor = Decimals.longTenToNth(numScale);
            long remainder = num % rescaleFactor;
            long remainderBoundary = rescaleFactor / 2;
            int roundUp = remainder >= remainderBoundary ? 1 : 0;
            return num / rescaleFactor + roundUp;
        }

        @LiteralParameters({"p", "s", "rp", "rs"})
        @SqlType("decimal(rp, rs)")
        @Constraint(variable = "rp", expression = "min(38, p - s + min(1, s))")
        @Constraint(variable = "rs", expression = "0")
        public static Int128 roundLongLong(@LiteralParameter("s") int numScale, @SqlType("decimal(p, s)") Int128 num)
        {
            if (numScale == 0) {
                return num;
            }
            return rescale(num, -numScale);
        }

        @LiteralParameters({"p", "s", "rp", "rs"})
        @SqlType("decimal(rp, rs)")
        @Constraint(variable = "rp", expression = "min(38, p - s + min(1, s))")
        @Constraint(variable = "rs", expression = "0")
        public static long roundLongShort(@LiteralParameter("s") int numScale, @SqlType("decimal(p, s)") Int128 num)
        {
            Int128 decimal = rescale(num, -numScale);
            return decimal.toLongExact();
        }
    }

    @ScalarFunction("round")
    @Description("Round to given number of decimal places")
    public static final class RoundN
    {
        private RoundN() {}

        @LiteralParameters({"p", "s", "rp"})
        @SqlType("decimal(rp, s)")
        @Constraint(variable = "rp", expression = "min(38, p + 1)")
        public static long roundNShort(
                @LiteralParameter("p") long numPrecision,
                @LiteralParameter("s") long numScale,
                @SqlType("decimal(p, s)") long num,
                @SqlType(StandardTypes.INTEGER) long decimals)
        {
            if (num == 0 || numPrecision - numScale + decimals < 0) {
                return 0;
            }
            if (decimals >= numScale) {
                return num;
            }
            if (num < 0) {
                return -roundNShort(numPrecision, numScale, -num, decimals);
            }

            long rescaleFactor = longTenToNth((int) (numScale - decimals));
            long remainder = num % rescaleFactor;
            int roundUp = (remainder >= rescaleFactor / 2) ? 1 : 0;
            return (num / rescaleFactor + roundUp) * rescaleFactor;
        }

        @LiteralParameters({"p", "s", "rp"})
        @SqlType("decimal(rp, s)")
        @Constraint(variable = "rp", expression = "min(38, p + 1)")
        public static Int128 roundNLong(
                @LiteralParameter("p") int numPrecision,
                @LiteralParameter("s") int numScale,
                @LiteralParameter("rp") int resultPrecision,
                @SqlType("decimal(p, s)") Int128 num,
                @SqlType(StandardTypes.INTEGER) long decimals)
        {
            if (numPrecision - numScale + decimals < 0) {
                return Int128.ZERO;
            }
            if (decimals >= numScale) {
                return num;
            }
            int rescaleFactor = numScale - (int) decimals;
            try {
                Int128 result = rescale(rescale(num, -rescaleFactor), rescaleFactor);

                if (overflows(result, resultPrecision)) {
                    throw new TrinoException(NUMERIC_VALUE_OUT_OF_RANGE, "decimal overflow: " + num);
                }

                return result;
            }
            catch (ArithmeticException e) {
                throw new TrinoException(NUMERIC_VALUE_OUT_OF_RANGE, "decimal overflow: " + num, e);
            }
        }

        @LiteralParameters({"p", "s", "rp"})
        @SqlType("decimal(rp, s)")
        @Constraint(variable = "rp", expression = "min(38, p + 1)")
        public static Int128 roundNShortLong(
                @LiteralParameter("p") int numPrecision,
                @LiteralParameter("s") int numScale,
                @LiteralParameter("rp") int resultPrecision,
                @SqlType("decimal(p, s)") long num,
                @SqlType(StandardTypes.INTEGER) long decimals)
        {
            return roundNLong(numPrecision, numScale, resultPrecision, Int128.valueOf(num), decimals);
        }
    }

    @ScalarFunction(value = "truncate", neverFails = true)
    @Description("Round to integer by dropping digits after decimal point")
    public static final class Truncate
    {
        private Truncate() {}

        @LiteralParameters({"p", "s", "rp"})
        @SqlType("decimal(rp,0)")
        @Constraint(variable = "rp", expression = "max(1, p - s)")
        public static long truncateShort(@LiteralParameter("s") int numScale, @SqlType("decimal(p, s)") long num)
        {
            if (num == 0) {
                return 0;
            }
            if (numScale == 0) {
                return num;
            }

            long rescaleFactor = Decimals.longTenToNth(numScale);
            return num / rescaleFactor;
        }

        @LiteralParameters({"p", "s", "rp"})
        @SqlType("decimal(rp,0)")
        @Constraint(variable = "rp", expression = "max(1, p - s)")
        public static Int128 truncateLong(@LiteralParameter("s") int numScale, @SqlType("decimal(p, s)") Int128 num)
        {
            if (numScale == 0) {
                return num;
            }
            return rescaleTruncate(num, -numScale);
        }

        @LiteralParameters({"p", "s", "rp"})
        @SqlType("decimal(rp,0)")
        @Constraint(variable = "rp", expression = "max(1, p - s)")
        public static long truncateLongShort(@LiteralParameter("s") int numScale, @SqlType("decimal(p, s)") Int128 num)
        {
            Int128 decimal = rescaleTruncate(num, -numScale);
            return decimal.toLongExact();
        }
    }

    @ScalarFunction(value = "truncate", neverFails = true)
    @Description("Round to integer by dropping given number of digits after decimal point")
    public static final class TruncateN
    {
        private TruncateN() {}

        @LiteralParameters({"p", "s"})
        @SqlType("decimal(p, s)")
        public static long truncateShort(
                @LiteralParameter("p") long numPrecision,
                @LiteralParameter("s") long numScale,
                @SqlType("decimal(p, s)") long num,
                @SqlType(StandardTypes.INTEGER) long roundScale)
        {
            if (num == 0 || numPrecision - numScale + roundScale <= 0) {
                return 0;
            }
            if (roundScale >= numScale) {
                return num;
            }

            long rescaleFactor = longTenToNth((int) (numScale - roundScale));
            long remainder = num % rescaleFactor;
            return num - remainder;
        }

        @LiteralParameters({"p", "s"})
        @SqlType("decimal(p, s)")
        public static Int128 truncateLong(
                @LiteralParameter("p") long numPrecision,
                @LiteralParameter("s") long numScale,
                @SqlType("decimal(p, s)") Int128 num,
                @SqlType(StandardTypes.INTEGER) long roundScale)
        {
            if (numPrecision - numScale + roundScale <= 0) {
                return Int128.ZERO;
            }
            if (roundScale >= numScale) {
                return num;
            }
            int rescaleFactor = (int) (numScale - roundScale);
            return rescaleTruncate(rescaleTruncate(num, -rescaleFactor), rescaleFactor);
        }
    }

    @Description("Signum")
    @ScalarFunction(value = "sign", neverFails = true)
    public static final class Sign
    {
        private Sign() {}

        @LiteralParameters({"p", "s"})
        @SqlType("decimal(1,0)")
        public static long signDecimalShort(@SqlType("decimal(p, s)") long num)
        {
            return Long.signum(num);
        }

        @LiteralParameters({"p", "s"})
        @SqlType("decimal(1,0)")
        public static long signDecimalLong(@SqlType("decimal(p, s)") Int128 num)
        {
            int result = Long.signum(num.getHigh());

            if (result != 0) {
                return result;
            }

            return num.getLow() == 0 ? 0 : 1;
        }
    }

    @ScalarFunction(neverFails = true)
    @SqlType(StandardTypes.BIGINT)
    public static long sign(@SqlType(StandardTypes.BIGINT) long num)
    {
        return Long.signum(num);
    }

    @Description("Signum")
    @ScalarFunction(value = "sign", neverFails = true)
    @SqlType(StandardTypes.INTEGER)
    public static long signInteger(@SqlType(StandardTypes.INTEGER) long num)
    {
        return Long.signum(num);
    }

    @Description("Signum")
    @ScalarFunction(value = "sign", neverFails = true)
    @SqlType(StandardTypes.SMALLINT)
    public static long signSmallint(@SqlType(StandardTypes.SMALLINT) long num)
    {
        return Long.signum(num);
    }

    @Description("Signum")
    @ScalarFunction(value = "sign", neverFails = true)
    @SqlType(StandardTypes.TINYINT)
    public static long signTinyint(@SqlType(StandardTypes.TINYINT) long num)
    {
        return Long.signum(num);
    }

    @Description("Signum")
    @ScalarFunction(neverFails = true)
    @SqlType(StandardTypes.DOUBLE)
    public static double sign(@SqlType(StandardTypes.DOUBLE) double num)
    {
        return Math.signum(num);
    }

    @Description("Signum")
    @ScalarFunction(value = "sign", neverFails = true)
    @SqlType(StandardTypes.REAL)
    public static long signReal(@SqlType(StandardTypes.REAL) long num)
    {
        return floatToRawIntBits(Math.signum(intBitsToFloat((int) num)));
    }

    @Description("Signum")
    @ScalarFunction(neverFails = true)
    @SqlType(StandardTypes.NUMBER)
    public static TrinoNumber sign(@SqlType(StandardTypes.NUMBER) TrinoNumber num)
    {
        return switch (num.toBigDecimal()) {
            case NotANumber() -> num;
            case Infinity(boolean negative) -> TrinoNumber.from(negative ? BigDecimal.ONE.negate() : BigDecimal.ONE);
            case BigDecimalValue(BigDecimal value) -> TrinoNumber.from(BigDecimal.valueOf(value.signum()));
        };
    }

    @Description("Sine")
    @ScalarFunction(neverFails = true)
    @SqlType(StandardTypes.DOUBLE)
    public static double sin(@SqlType(StandardTypes.DOUBLE) double num)
    {
        return Math.sin(num);
    }

    @Description("Hyperbolic sine")
    @ScalarFunction(neverFails = true)
    @SqlType(StandardTypes.DOUBLE)
    public static double sinh(@SqlType(StandardTypes.DOUBLE) double num)
    {
        return Math.sinh(num);
    }

    @Description("Square root")
    @ScalarFunction(neverFails = true)
    @SqlType(StandardTypes.DOUBLE)
    public static double sqrt(@SqlType(StandardTypes.DOUBLE) double num)
    {
        return Math.sqrt(num);
    }

    @Description("Tangent")
    @ScalarFunction(neverFails = true)
    @SqlType(StandardTypes.DOUBLE)
    public static double tan(@SqlType(StandardTypes.DOUBLE) double num)
    {
        return Math.tan(num);
    }

    @Description("Hyperbolic tangent")
    @ScalarFunction(neverFails = true)
    @SqlType(StandardTypes.DOUBLE)
    public static double tanh(@SqlType(StandardTypes.DOUBLE) double num)
    {
        return Math.tanh(num);
    }

    @ScalarFunction(value = "is_nan", neverFails = true, hidden = true)
    @SqlType(StandardTypes.BOOLEAN)
    public static boolean isNaN(@SqlType(StandardTypes.BIGINT) long num)
    {
        return false;
    }

    @Description("Test if value is not-a-number")
    @ScalarFunction(value = "is_nan", neverFails = true)
    @SqlType(StandardTypes.BOOLEAN)
    public static boolean isNaN(@SqlType(StandardTypes.DOUBLE) double num)
    {
        return Double.isNaN(num);
    }

    @Description("Test if value is not-a-number")
    @ScalarFunction(value = "is_nan", neverFails = true)
    @SqlType(StandardTypes.BOOLEAN)
    public static boolean isNaNReal(@SqlType(StandardTypes.REAL) long value)
    {
        float floatValue = intBitsToFloat(toIntExact(value));
        return Float.isNaN(floatValue);
    }

    @ScalarFunction(value = "is_nan", neverFails = true, hidden = true)
    public static final class IsNan
    {
        private IsNan() {}

        @LiteralParameters({"p", "s"})
        @SqlType(StandardTypes.BOOLEAN)
        public static boolean isNaNShortDecimal(@SqlType("decimal(p, s)") long num)
        {
            return false;
        }

        @LiteralParameters({"p", "s"})
        @SqlType(StandardTypes.BOOLEAN)
        public static boolean isNaNLongDecimal(@SqlType("decimal(p, s)") Int128 num)
        {
            return false;
        }
    }

    @Description("Test if value is not-a-number")
    @ScalarFunction(value = "is_nan", neverFails = true)
    @SqlType(StandardTypes.BOOLEAN)
    public static boolean isNaN(@SqlType(StandardTypes.NUMBER) TrinoNumber num)
    {
        return switch (num.toBigDecimal()) {
            case NotANumber() -> true;
            case Infinity(boolean _) -> false;
            case BigDecimalValue(BigDecimal _) -> false;
        };
    }

    @ScalarFunction(value = "is_finite", neverFails = true, hidden = true)
    @SqlType(StandardTypes.BOOLEAN)
    public static boolean isFiniteBigint(@SqlType(StandardTypes.BIGINT) long num)
    {
        return true;
    }

    @Description("Test if value is finite")
    @ScalarFunction(neverFails = true)
    @SqlType(StandardTypes.BOOLEAN)
    public static boolean isFinite(@SqlType(StandardTypes.REAL) long num)
    {
        return Float.isFinite(intBitsToFloat((int) num));
    }

    @Description("Test if value is finite")
    @ScalarFunction(neverFails = true)
    @SqlType(StandardTypes.BOOLEAN)
    public static boolean isFinite(@SqlType(StandardTypes.DOUBLE) double num)
    {
        return Double.isFinite(num);
    }

    @ScalarFunction(value = "is_finite", neverFails = true, hidden = true)
    public static final class IsFinite
    {
        private IsFinite() {}

        @LiteralParameters({"p", "s"})
        @SqlType(StandardTypes.BOOLEAN)
        public static boolean isFiniteShortDecimal(@SqlType("decimal(p, s)") long num)
        {
            return true;
        }

        @LiteralParameters({"p", "s"})
        @SqlType(StandardTypes.BOOLEAN)
        public static boolean isFiniteLongDecimal(@SqlType("decimal(p, s)") Int128 num)
        {
            return true;
        }
    }

    @Description("Test if value is finite")
    @ScalarFunction(neverFails = true)
    @SqlType(StandardTypes.BOOLEAN)
    public static boolean isFinite(@SqlType(StandardTypes.NUMBER) TrinoNumber num)
    {
        return switch (num.toBigDecimal()) {
            case NotANumber() -> false;
            case Infinity(boolean _) -> false;
            case BigDecimalValue(BigDecimal _) -> true;
        };
    }

    @ScalarFunction(neverFails = true, hidden = true)
    @SqlType(StandardTypes.BOOLEAN)
    public static boolean isInfinite(@SqlType(StandardTypes.BIGINT) long num)
    {
        return false;
    }

    @Description("Test if value is infinite")
    @ScalarFunction(neverFails = true)
    @SqlType(StandardTypes.BOOLEAN)
    public static boolean isInfinite(@SqlType(StandardTypes.DOUBLE) double num)
    {
        return Double.isInfinite(num);
    }

    @ScalarFunction(value = "is_infinite", neverFails = true, hidden = true)
    public static final class IsInfinite
    {
        private IsInfinite() {}

        @LiteralParameters({"p", "s"})
        @SqlType(StandardTypes.BOOLEAN)
        public static boolean isInfiniteShortDecimal(@SqlType("decimal(p, s)") long num)
        {
            return false;
        }

        @LiteralParameters({"p", "s"})
        @SqlType(StandardTypes.BOOLEAN)
        public static boolean isInfiniteLongDecimal(@SqlType("decimal(p, s)") Int128 num)
        {
            return false;
        }
    }

    @Description("Test if value is infinite")
    @ScalarFunction(neverFails = true)
    @SqlType(StandardTypes.BOOLEAN)
    public static boolean isInfinite(@SqlType(StandardTypes.NUMBER) TrinoNumber num)
    {
        return switch (num.toBigDecimal()) {
            case NotANumber() -> false;
            case Infinity(boolean _) -> true;
            case BigDecimalValue(BigDecimal _) -> false;
        };
    }

    @Description("Constant representing not-a-number")
    @ScalarFunction(value = "nan", neverFails = true)
    @SqlType(StandardTypes.DOUBLE)
    public static double nan()
    {
        return Double.NaN;
    }

    @Description("Infinity")
    @ScalarFunction(neverFails = true)
    @SqlType(StandardTypes.DOUBLE)
    public static double infinity()
    {
        return Double.POSITIVE_INFINITY;
    }

    @Description("Convert a number to a string in the given base")
    @ScalarFunction
    @SqlType("varchar(64)")
    public static Slice toBase(@SqlType(StandardTypes.BIGINT) long value, @SqlType(StandardTypes.BIGINT) long radix)
    {
        checkRadix(radix);
        return utf8Slice(Long.toString(value, (int) radix));
    }

    @Description("Convert a string in the given base to a number")
    @ScalarFunction
    @LiteralParameters("x")
    @SqlType(StandardTypes.BIGINT)
    public static long fromBase(@SqlType("varchar(x)") Slice value, @SqlType(StandardTypes.BIGINT) long radix)
    {
        checkRadix(radix);
        try {
            return Long.parseLong(value.toStringUtf8(), (int) radix);
        }
        catch (NumberFormatException e) {
            throw new TrinoException(INVALID_FUNCTION_ARGUMENT, format("Not a valid base-%d number: %s", radix, value.toStringUtf8()), e);
        }
    }

    private static void checkRadix(long radix)
    {
        checkCondition(radix >= MIN_RADIX && radix <= MAX_RADIX,
                INVALID_FUNCTION_ARGUMENT,
                "Radix must be between %d and %d",
                MIN_RADIX,
                MAX_RADIX);
    }

    @Description("The bucket number of a value given a lower and upper bound and the number of buckets")
    @ScalarFunction("width_bucket")
    @SqlType(StandardTypes.BIGINT)
    public static long widthBucket(@SqlType(StandardTypes.DOUBLE) double operand, @SqlType(StandardTypes.DOUBLE) double bound1, @SqlType(StandardTypes.DOUBLE) double bound2, @SqlType(StandardTypes.BIGINT) long bucketCount)
    {
        checkCondition(bucketCount > 0, INVALID_FUNCTION_ARGUMENT, "bucketCount must be greater than 0");
        checkCondition(!isNaN(operand), INVALID_FUNCTION_ARGUMENT, "operand must not be NaN");
        checkCondition(isFinite(bound1), INVALID_FUNCTION_ARGUMENT, "first bound must be finite");
        checkCondition(isFinite(bound2), INVALID_FUNCTION_ARGUMENT, "second bound must be finite");
        checkCondition(bound1 != bound2, INVALID_FUNCTION_ARGUMENT, "bounds cannot equal each other");

        long result;

        double lower = Math.min(bound1, bound2);
        double upper = Math.max(bound1, bound2);

        if (operand < lower) {
            result = bound1 < bound2 ? 0 : incrementBucketCount(bucketCount, operand);
        }
        else if (operand >= upper) {
            result = bound1 < bound2 ? incrementBucketCount(bucketCount, operand) : 0;
        }
        else {
            double range = upper - lower;
            if (!isFinite(range)) {
                double fraction = (operand * 0.5 - lower * 0.5) / (upper * 0.5 - lower * 0.5);
                result = Math.min((long) ((double) bucketCount * fraction + 1), bucketCount);
            }
            else {
                result = (long) ((double) bucketCount * (operand - lower) / range + 1);
            }
            if (bound1 > bound2) {
                result = (bucketCount - result) + 1;
            }
        }

        return result;
    }

    private static long incrementBucketCount(long bucketCount, double operand)
    {
        try {
            return Math.addExact(bucketCount, 1);
        }
        catch (ArithmeticException e) {
            throw new TrinoException(NUMERIC_VALUE_OUT_OF_RANGE, format("Bucket for value %s is out of range", operand));
        }
    }

    @Description("The bucket number of a value given an array of bins")
    @ScalarFunction("width_bucket")
    @SqlType(StandardTypes.BIGINT)
    public static long widthBucket(@SqlType(StandardTypes.DOUBLE) double operand, @SqlType("array(double)") Block bins)
    {
        int numberOfBins = bins.getPositionCount();

        checkCondition(numberOfBins > 0, INVALID_FUNCTION_ARGUMENT, "Bins cannot be an empty array");
        checkCondition(!isNaN(operand), INVALID_FUNCTION_ARGUMENT, "Operand cannot be NaN");

        int lower = 0;
        int upper = numberOfBins;

        int index;
        double bin;

        while (lower < upper) {
            checkCondition(!bins.isNull(lower) && !bins.isNull(upper - 1), INVALID_FUNCTION_ARGUMENT, "Bin value cannot be NULL");
            if (DOUBLE.getDouble(bins, lower) > DOUBLE.getDouble(bins, upper - 1)) {
                throw new TrinoException(INVALID_FUNCTION_ARGUMENT, "Bin values are not sorted in ascending order");
            }

            index = (lower + upper) / 2;
            checkCondition(!bins.isNull(index), INVALID_FUNCTION_ARGUMENT, "Bin value cannot be NULL");
            bin = DOUBLE.getDouble(bins, index);

            if (!isFinite(bin)) {
                throw new TrinoException(INVALID_FUNCTION_ARGUMENT, "Bin value must be finite, got " + bin);
            }

            if (operand < bin) {
                upper = index;
            }
            else {
                lower = index + 1;
            }
        }

        return lower;
    }

    @Description("Cosine similarity between the given sparse vectors")
    @ScalarFunction(neverFails = true)
    @SqlNullable
    @SqlType(StandardTypes.DOUBLE)
    public static Double cosineSimilarity(
            @OperatorDependency(
                    operator = IDENTICAL,
                    argumentTypes = {"varchar", "varchar"},
                    convention = @Convention(arguments = {BLOCK_POSITION, BLOCK_POSITION}, result = NULLABLE_RETURN))
            BlockPositionIsIdentical varcharIdentical,
            @OperatorDependency(
                    operator = HASH_CODE,
                    argumentTypes = "varchar",
                    convention = @Convention(arguments = BLOCK_POSITION_NOT_NULL, result = FAIL_ON_NULL))
            BlockPositionHashCode varcharHashCode,
            @SqlType("map(varchar,double)") SqlMap leftMap,
            @SqlType("map(varchar,double)") SqlMap rightMap)
    {
        double leftScale = 1.0;
        double rightScale = 1.0;
        Double normLeftMap = mapL2Norm(leftMap, leftScale);
        Double normRightMap = mapL2Norm(rightMap, rightScale);

        if (normLeftMap == null || normRightMap == null) {
            return null;
        }

        if (!isNormInSafeRange(normLeftMap) || !isNormInSafeRange(normRightMap)) {
            leftScale = vectorScale(leftMap.getRawValueBlock(), leftMap.getRawOffset(), leftMap.getSize());
            rightScale = vectorScale(rightMap.getRawValueBlock(), rightMap.getRawOffset(), rightMap.getSize());
            normLeftMap = mapL2Norm(leftMap, leftScale);
            normRightMap = mapL2Norm(rightMap, rightScale);
        }

        double dotProduct = mapDotProduct(varcharIdentical, varcharHashCode, leftMap, leftScale, rightMap, rightScale);

        return dotProduct / (normLeftMap * normRightMap);
    }

    @Description("Calculates the cosine distance between the give sparse vectors")
    @ScalarFunction(neverFails = true)
    @SqlNullable
    @SqlType(StandardTypes.DOUBLE)
    public static Double cosineDistance(
            @OperatorDependency(
                    operator = IDENTICAL,
                    argumentTypes = {"varchar", "varchar"},
                    convention = @Convention(arguments = {BLOCK_POSITION, BLOCK_POSITION}, result = NULLABLE_RETURN))
            BlockPositionIsIdentical varcharIdentical,
            @OperatorDependency(
                    operator = HASH_CODE,
                    argumentTypes = "varchar",
                    convention = @Convention(arguments = BLOCK_POSITION_NOT_NULL, result = FAIL_ON_NULL))
            BlockPositionHashCode varcharHashCode,
            @SqlType("map(varchar,double)") SqlMap leftMap,
            @SqlType("map(varchar,double)") SqlMap rightMap)
    {
        Double cosineSimilarity = cosineSimilarity(varcharIdentical, varcharHashCode, leftMap, rightMap);
        if (cosineSimilarity == null) {
            return null;
        }

        return 1.0 - cosineSimilarity;
    }

    /// Whether the squares summed up in the norm, and the products of two such vectors, neither overflow nor lose precision to underflow
    private static boolean isNormInSafeRange(double norm)
    {
        return norm >= 0x1p-511 && norm <= 0x1p511;
    }

    private static double mapDotProduct(
            BlockPositionIsIdentical varcharIdentical,
            BlockPositionHashCode varcharHashCode,
            SqlMap leftMap,
            double leftScale,
            SqlMap rightMap,
            double rightScale)
    {
        int leftRawOffset = leftMap.getRawOffset();
        Block leftRawKeyBlock = leftMap.getRawKeyBlock();
        Block leftRawValueBlock = leftMap.getRawValueBlock();
        int rightRawOffset = rightMap.getRawOffset();
        Block rightRawKeyBlock = rightMap.getRawKeyBlock();
        Block rightRawValueBlock = rightMap.getRawValueBlock();

        BlockSet rightMapKeys = new BlockSet(varcharIdentical, varcharHashCode, rightMap.getSize());

        for (int i = 0; i < rightMap.getSize(); i++) {
            rightMapKeys.add(rightRawKeyBlock, rightRawOffset + i);
        }

        double result = 0.0;

        for (int leftIndex = 0; leftIndex < leftMap.getSize(); leftIndex++) {
            int rightIndex = rightMapKeys.positionOf(leftRawKeyBlock, leftRawOffset + leftIndex);

            if (rightIndex != -1) {
                result += (DOUBLE.getDouble(leftRawValueBlock, leftRawOffset + leftIndex) * leftScale) *
                        (DOUBLE.getDouble(rightRawValueBlock, rightRawOffset + rightIndex) * rightScale);
            }
        }

        return result;
    }

    private static Double mapL2Norm(SqlMap map, double scale)
    {
        int rawOffset = map.getRawOffset();
        Block rawValueBlock = map.getRawValueBlock();

        double norm = 0.0;

        for (int i = 0; i < map.getSize(); i++) {
            if (rawValueBlock.isNull(rawOffset + i)) {
                return null;
            }
            double value = DOUBLE.getDouble(rawValueBlock, rawOffset + i) * scale;
            norm += value * value;
        }

        return Math.sqrt(norm);
    }
}
