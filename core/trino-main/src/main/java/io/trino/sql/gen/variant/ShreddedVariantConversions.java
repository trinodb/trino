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

/// The casts from `VARIANT` that can be converted to a cast from the type of a shredded column.
final class ShreddedVariantConversions
{
    private ShreddedVariantConversions() {}

    /// Returns whether casting the shredded values to the target type gives the same result as casting the variants that hold
    /// them.
    ///
    /// This only includes conversions that preserve every value. Conversions that can round, truncate or fail, and conversions
    /// to text, follow rules of `VARIANT` that can differ from the rules of the shredded type.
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
}
