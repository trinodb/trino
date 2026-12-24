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

import io.trino.spi.type.ArrayType;
import io.trino.spi.type.CharType;
import io.trino.spi.type.DecimalType;
import io.trino.spi.type.MapType;
import io.trino.spi.type.RowType;
import io.trino.spi.type.TimeType;
import io.trino.spi.type.TimeWithTimeZoneType;
import io.trino.spi.type.TimestampType;
import io.trino.spi.type.TimestampWithTimeZoneType;
import io.trino.spi.type.Type;
import io.trino.spi.type.VarcharType;

import java.util.Set;

import static com.google.common.base.Preconditions.checkArgument;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.DoubleType.DOUBLE;
import static io.trino.spi.type.IntegerType.INTEGER;
import static io.trino.spi.type.RealType.REAL;
import static io.trino.spi.type.SmallintType.SMALLINT;
import static io.trino.spi.type.TinyintType.TINYINT;

/// Identifies implicit coercions that can fail. Implicit coercions widen their input, but some
/// cannot represent every input value, for example:
///
/// - `DATE` to `TIMESTAMP(p)` overflows the microseconds of the timestamp beyond roughly
///   292,000 years from the epoch.
/// - `DATE` or `TIMESTAMP(p)` to `TIMESTAMP(p) WITH TIME ZONE` overflows the milliseconds that every
///   precision of a timestamp with time zone holds, beyond roughly 71,000 years from the epoch.
/// - A decimal coercion to the common type of a wide decimal has fewer integer digits than its
///   source, because decimals have at most 38 digits.
/// - A map coercion rebuilds the map, and a key coercion that is not injective, such as
///   `BIGINT` to `DOUBLE`, can produce duplicate keys.
/// - A string coercion to a regular expression or pattern fails on a malformed one.
///
/// The check fails closed: a coercion is treated as infallible only when it is one of the
/// coercions listed here as proven to succeed on every input. An optimization that removes or
/// moves a coercion must account for the failures of the others: a failure that decides the
/// result of a query must be raised.
public final class CoercionFailures
{
    private static final Set<Type> EXACT_NUMERIC_TYPES = Set.of(TINYINT, SMALLINT, INTEGER, BIGINT);

    private CoercionFailures() {}

    /// Returns false only if the implicit coercion from `source` to `target` is proven to succeed on
    /// every non-null input. The caller must have established that `source` can be coerced to `target`.
    public static boolean mayFail(Type source, Type target)
    {
        return !neverFails(source, target);
    }

    private static boolean neverFails(Type source, Type target)
    {
        if (source.equals(target)) {
            return true;
        }
        if (source instanceof ArrayType sourceArray && target instanceof ArrayType targetArray) {
            return neverFails(sourceArray.getElementType(), targetArray.getElementType());
        }
        if (source instanceof RowType sourceRow && target instanceof RowType targetRow) {
            checkArgument(sourceRow.getFields().size() == targetRow.getFields().size(), "Row types have different numbers of fields: %s, %s", source, target);
            for (int field = 0; field < sourceRow.getFields().size(); field++) {
                if (!neverFails(sourceRow.getFields().get(field).getType(), targetRow.getFields().get(field).getType())) {
                    return false;
                }
            }
            return true;
        }
        // A map coercion can produce duplicate keys, and no other structural coercion is proven
        if (source instanceof MapType || source instanceof ArrayType || source instanceof RowType) {
            return false;
        }
        // Widening an exact integer, or converting it to a floating point type, keeps every value in range
        if (EXACT_NUMERIC_TYPES.contains(source) && EXACT_NUMERIC_TYPES.contains(target)) {
            return integerDigits(target) >= integerDigits(source);
        }
        if (EXACT_NUMERIC_TYPES.contains(source) && (target.equals(REAL) || target.equals(DOUBLE))) {
            return true;
        }
        if (source.equals(REAL) && target.equals(DOUBLE)) {
            return true;
        }
        if (source instanceof DecimalType sourceDecimal && target instanceof DecimalType targetDecimal) {
            return integerDigits(targetDecimal) >= integerDigits(sourceDecimal) && targetDecimal.getScale() >= sourceDecimal.getScale();
        }
        if (EXACT_NUMERIC_TYPES.contains(source) && target instanceof DecimalType targetDecimal) {
            return integerDigits(targetDecimal) >= integerDigits(source);
        }
        if (source instanceof DecimalType && (target.equals(REAL) || target.equals(DOUBLE))) {
            return true;
        }
        if (source instanceof VarcharType && target instanceof VarcharType) {
            return true;
        }
        if (source instanceof CharType && (target instanceof CharType || target instanceof VarcharType)) {
            return true;
        }
        // Increasing the precision of a time keeps the value, and time zones apply to the time of day only
        if (source instanceof TimeType sourceTime && target instanceof TimeType targetTime) {
            return targetTime.getPrecision() >= sourceTime.getPrecision();
        }
        if (source instanceof TimeType && target instanceof TimeWithTimeZoneType) {
            return true;
        }
        if (source instanceof TimeWithTimeZoneType sourceTime && target instanceof TimeWithTimeZoneType targetTime) {
            return targetTime.getPrecision() >= sourceTime.getPrecision();
        }
        // Increasing the precision of a timestamp keeps its value, which every precision can represent
        if (source instanceof TimestampType sourceTimestamp && target instanceof TimestampType targetTimestamp) {
            return targetTimestamp.getPrecision() >= sourceTimestamp.getPrecision();
        }
        if (source instanceof TimestampWithTimeZoneType sourceTimestamp && target instanceof TimestampWithTimeZoneType targetTimestamp) {
            return targetTimestamp.getPrecision() >= sourceTimestamp.getPrecision();
        }
        return false;
    }

    private static int integerDigits(DecimalType type)
    {
        return type.getPrecision() - type.getScale();
    }

    private static int integerDigits(Type exactNumeric)
    {
        if (exactNumeric.equals(TINYINT)) {
            return 3;
        }
        if (exactNumeric.equals(SMALLINT)) {
            return 5;
        }
        if (exactNumeric.equals(INTEGER)) {
            return 10;
        }
        return 19;
    }
}
