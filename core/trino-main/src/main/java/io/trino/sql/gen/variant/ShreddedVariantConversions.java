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

import io.trino.spi.type.BigintType;
import io.trino.spi.type.DecimalType;
import io.trino.spi.type.DoubleType;
import io.trino.spi.type.IntegerType;
import io.trino.spi.type.RealType;
import io.trino.spi.type.SmallintType;
import io.trino.spi.type.TinyintType;
import io.trino.spi.type.Type;
import io.trino.spi.variant.Variant;
import io.trino.sql.ir.Constant;
import io.trino.sql.ir.Expression;

import java.util.Optional;

import static io.trino.spi.type.BooleanType.BOOLEAN;
import static io.trino.spi.type.DateType.DATE;
import static io.trino.spi.type.DoubleType.DOUBLE;
import static io.trino.spi.type.TimestampType.TIMESTAMP_MICROS;
import static io.trino.spi.type.UuidType.UUID;
import static io.trino.spi.type.VarcharType.VARCHAR;
import static io.trino.util.variant.VariantUtil.asBigint;

/// The casts and constants of `VARIANT` that can be converted to the type of a shredded column.
final class ShreddedVariantConversions
{
    private ShreddedVariantConversions() {}

    /// Returns whether casting the shredded values to the target type gives the same result as casting the variants that hold
    /// them.
    ///
    /// This only includes conversions that preserve every value. Conversions that can round, truncate or fail, and conversions
    /// to text, follow rules of `VARIANT` that can differ from the rules of the shredded type. A cast to a narrower integer type
    /// is exact for the values that fit, see [#isNarrowingIntegerCast].
    ///
    /// The shredded values must be valid for their type. A file can break this, for example with a decimal that has too many
    /// digits, which is not detected here just as it is not for an ordinary column.
    static boolean isExactCast(Type shreddedType, Type targetType)
    {
        if (shreddedType.equals(targetType)) {
            return true;
        }
        return switch (shreddedType) {
            case TinyintType _ -> targetType instanceof SmallintType || targetType instanceof IntegerType || targetType instanceof BigintType || targetType instanceof RealType || targetType instanceof DoubleType;
            case SmallintType _ -> targetType instanceof IntegerType || targetType instanceof BigintType || targetType instanceof RealType || targetType instanceof DoubleType;
            case IntegerType _ -> targetType instanceof BigintType || targetType instanceof DoubleType;
            case RealType _ -> targetType instanceof DoubleType;
            case DecimalType source -> targetType instanceof DecimalType target &&
                    target.getScale() >= source.getScale() &&
                    target.getPrecision() - target.getScale() >= source.getPrecision() - source.getScale();
            default -> false;
        };
    }

    /// Returns whether this is a cast to a narrower integer type. It gives the same result as casting the variants for the values
    /// that fit the target type, and fails for values that do not.
    static boolean isNarrowingIntegerCast(Type shreddedType, Type targetType)
    {
        return isIntegerType(shreddedType) && isIntegerType(targetType) && !isExactCast(shreddedType, targetType);
    }

    /// Returns the constant that a shredded value is equal to exactly when the variant that holds it is equal to the given
    /// variant, or empty if there is no such constant.
    static Optional<Constant> toShreddedConstant(Variant value, Type shreddedType)
    {
        Optional<Constant> constant = switch (value.basicType()) {
            case SHORT_STRING -> Optional.of(new Constant(VARCHAR, value.getString()));
            case PRIMITIVE -> switch (value.primitiveType()) {
                case STRING -> Optional.of(new Constant(VARCHAR, value.getString()));
                case BOOLEAN_TRUE, BOOLEAN_FALSE -> Optional.of(new Constant(BOOLEAN, value.getBoolean()));
                // Integers of different widths are equal if they have the same value
                case INT8, INT16, INT32, INT64 -> Optional.of(asBigint(value))
                        .filter(integer -> isInRange(integer, shreddedType))
                        .map(integer -> new Constant(shreddedType, integer));
                case DOUBLE -> Optional.of(new Constant(DOUBLE, value.getDouble()));
                case DATE -> Optional.of(new Constant(DATE, (long) value.getDate()));
                case TIMESTAMP_NTZ_MICROS -> Optional.of(new Constant(TIMESTAMP_MICROS, value.getTimestampMicros()));
                case UUID -> Optional.of(new Constant(UUID, value.getUuidSlice()));
                default -> Optional.empty();
            };
            case OBJECT, ARRAY -> Optional.empty();
        };
        return constant.filter(typedConstant -> typedConstant.type().equals(shreddedType));
    }

    /// Returns the integer constant as a constant of another integer type, or empty if that type can not hold it.
    static Optional<Constant> convertInteger(Expression expression, Type targetType)
    {
        if (expression instanceof Constant(Type type, Long value) && isIntegerType(type) && isInRange(value, targetType)) {
            return Optional.of(new Constant(targetType, value));
        }
        return Optional.empty();
    }

    static boolean isIntegerType(Type type)
    {
        return type instanceof TinyintType || type instanceof SmallintType || type instanceof IntegerType || type instanceof BigintType;
    }

    /// Returns whether the type is an integer type that can hold the value.
    private static boolean isInRange(long value, Type type)
    {
        return switch (type) {
            case TinyintType _ -> value == (byte) value;
            case SmallintType _ -> value == (short) value;
            case IntegerType _ -> value == (int) value;
            case BigintType _ -> true;
            default -> false;
        };
    }
}
