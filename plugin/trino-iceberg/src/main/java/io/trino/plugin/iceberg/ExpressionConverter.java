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
package io.trino.plugin.iceberg;

import com.google.common.base.VerifyException;
import com.google.common.math.LongMath;
import io.airlift.slice.Slice;
import io.trino.spi.predicate.Domain;
import io.trino.spi.predicate.FloatingPointValueSet;
import io.trino.spi.predicate.Range;
import io.trino.spi.predicate.TupleDomain;
import io.trino.spi.type.ArrayType;
import io.trino.spi.type.DecimalType;
import io.trino.spi.type.Int128;
import io.trino.spi.type.LongTimestamp;
import io.trino.spi.type.LongTimestampWithTimeZone;
import io.trino.spi.type.MapType;
import io.trino.spi.type.RowType;
import io.trino.spi.type.Type;
import io.trino.spi.type.VarbinaryType;
import io.trino.spi.type.VarcharType;
import org.apache.iceberg.Schema;
import org.apache.iceberg.expressions.Expression;
import org.apache.iceberg.expressions.Expressions;
import org.apache.iceberg.types.Types.FixedType;

import java.math.BigDecimal;
import java.nio.ByteBuffer;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.Map.Entry;
import java.util.OptionalInt;
import java.util.Queue;
import java.util.function.BiFunction;

import static com.google.common.base.Preconditions.checkArgument;
import static com.google.common.base.Verify.verify;
import static io.airlift.slice.Slices.wrappedBuffer;
import static io.trino.plugin.hive.util.HiveUtil.isStructuralType;
import static io.trino.plugin.iceberg.GeoSpatialUtils.isGeospatialType;
import static io.trino.plugin.iceberg.util.Timestamps.compareTimestampNanosToRange;
import static io.trino.plugin.iceberg.util.Timestamps.compareTimestampTzNanosToRange;
import static io.trino.plugin.iceberg.util.Timestamps.timestampToNanos;
import static io.trino.plugin.iceberg.util.Timestamps.timestampTzToMicros;
import static io.trino.plugin.iceberg.util.Timestamps.timestampTzToNanos;
import static io.trino.spi.predicate.FloatingPointValueSet.orderedRanges;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.BooleanType.BOOLEAN;
import static io.trino.spi.type.DateType.DATE;
import static io.trino.spi.type.DoubleType.DOUBLE;
import static io.trino.spi.type.IntegerType.INTEGER;
import static io.trino.spi.type.RealType.REAL;
import static io.trino.spi.type.TimeType.TIME_MICROS;
import static io.trino.spi.type.TimestampType.TIMESTAMP_MICROS;
import static io.trino.spi.type.TimestampType.TIMESTAMP_NANOS;
import static io.trino.spi.type.TimestampWithTimeZoneType.TIMESTAMP_TZ_MICROS;
import static io.trino.spi.type.TimestampWithTimeZoneType.TIMESTAMP_TZ_NANOS;
import static io.trino.spi.type.Timestamps.PICOSECONDS_PER_MICROSECOND;
import static io.trino.spi.type.UuidType.UUID;
import static io.trino.spi.type.UuidType.trinoUuidToJavaUuid;
import static io.trino.spi.type.VariantType.VARIANT;
import static java.lang.Float.intBitsToFloat;
import static java.lang.Math.toIntExact;
import static java.lang.String.format;
import static java.math.RoundingMode.UNNECESSARY;
import static java.util.Objects.requireNonNull;
import static org.apache.iceberg.expressions.Expressions.alwaysFalse;
import static org.apache.iceberg.expressions.Expressions.alwaysTrue;
import static org.apache.iceberg.expressions.Expressions.greaterThan;
import static org.apache.iceberg.expressions.Expressions.greaterThanOrEqual;
import static org.apache.iceberg.expressions.Expressions.in;
import static org.apache.iceberg.expressions.Expressions.isNaN;
import static org.apache.iceberg.expressions.Expressions.isNull;
import static org.apache.iceberg.expressions.Expressions.lessThan;
import static org.apache.iceberg.expressions.Expressions.lessThanOrEqual;
import static org.apache.iceberg.expressions.Expressions.not;

public final class ExpressionConverter
{
    private ExpressionConverter() {}

    public static boolean isConvertibleToIcebergExpression(Domain domain)
    {
        if (isStructuralType(domain.getType())) {
            // structural types cannot be used to filter a table scan in Iceberg library.
            return false;
        }

        if (domain.getType() == VARIANT) {
            // Iceberg does not support filtering on VARIANT type, but simple checks always work
            return domain.isOnlyNull() || domain.getValues().isAll();
        }

        // Geometry and Geography types are not supported for predicate pushdown in Iceberg
        if (isGeospatialType(domain.getType())) {
            return false;
        }

        if (domain.getType() == UUID) {
            // Iceberg orders UUID values differently than Trino (perhaps due to https://bugs.openjdk.org/browse/JDK-7025832), so allow only IS NULL / IS NOT NULL checks
            return domain.isOnlyNull() || domain.getValues().isAll();
        }

        return true;
    }

    public static Expression toIcebergExpression(TupleDomain<IcebergColumnHandle> tupleDomain, Schema schema)
    {
        if (tupleDomain.isAll()) {
            return alwaysTrue();
        }
        if (tupleDomain.isNone()) {
            return alwaysFalse();
        }
        Map<IcebergColumnHandle, Domain> domainMap = tupleDomain.getDomains().get();
        List<Expression> conjuncts = new ArrayList<>();
        for (Entry<IcebergColumnHandle, Domain> entry : domainMap.entrySet()) {
            IcebergColumnHandle columnHandle = entry.getKey();
            checkArgument(!columnHandle.isMetadataColumn(), "Constraint on an unexpected column %s", columnHandle);
            Domain domain = entry.getValue();
            checkArgument(isConvertibleToIcebergExpression(domain), "Unexpected not convertible domain on column %s: %s", columnHandle, domain);
            OptionalInt fixedLength = schema.findType(columnHandle.getId()) instanceof FixedType fixedType ? OptionalInt.of(fixedType.length()) : OptionalInt.empty();
            conjuncts.add(toIcebergExpression(columnHandle.getQualifiedName(), columnHandle.getType(), domain, fixedLength));
        }
        return and(conjuncts);
    }

    private static Expression toIcebergExpression(String columnName, Type type, Domain domain, OptionalInt fixedLength)
    {
        if (domain.isAll()) {
            return alwaysTrue();
        }
        if (domain.getValues().isNone()) {
            return domain.isNullAllowed() ? isNull(columnName) : alwaysFalse();
        }

        if (domain.getValues().isAll()) {
            return domain.isNullAllowed() ? alwaysTrue() : not(isNull(columnName));
        }

        if (type instanceof ArrayType || type instanceof MapType || type instanceof RowType) {
            // Fail fast. Ignoring expression could lead to data loss in case of deletions.
            throw new UnsupportedOperationException("Unsupported type for expression: " + type);
        }

        if (type.isOrderable()) {
            List<Object> icebergValues = new ArrayList<>();
            List<Expression> rangeExpressions = new ArrayList<>();
            for (Range range : orderedRanges(domain.getValues())) {
                if (range.isSingleValue()) {
                    // skip out-of-range values and values of a different length than a fixed column (they are implicitly false)
                    if (range(type, range.getSingleValue()) == ValueInRange.IN_RANGE && hasLength(range.getSingleValue(), fixedLength)) {
                        Object value = convertTrinoValueToIceberg(type, range.getSingleValue());
                        icebergValues.add(normalizeFloatingPointZero(value, false));
                        Object negativeZero = normalizeFloatingPointZero(value, true);
                        if (!negativeZero.equals(icebergValues.getLast())) {
                            icebergValues.add(negativeZero);
                        }
                    }
                }
                else {
                    rangeExpressions.add(toIcebergExpression(columnName, range, fixedLength));
                }
            }
            Expression ranges = or(rangeExpressions);
            Expression values = icebergValues.isEmpty() ? alwaysFalse() : in(columnName, icebergValues);
            Expression nullExpression = domain.isNullAllowed() ? isNull(columnName) : alwaysFalse();
            Expression nonNull = or(values, ranges);
            if (domain.getValues() instanceof FloatingPointValueSet floatingPoint) {
                if (floatingPoint.isAllOrderedValues()) {
                    nonNull = alwaysTrue();
                }
                nonNull = floatingPoint.isNaNAllowed()
                        ? or(isNaN(columnName), nonNull)
                        : and(List.of(not(isNaN(columnName)), nonNull));
            }
            if (domain.getValues() instanceof FloatingPointValueSet || !rangeExpressions.isEmpty()) {
                // Iceberg orders null first, so range and negated predicates may match null; null membership is handled separately.
                nonNull = and(List.of(not(isNull(columnName)), nonNull));
            }
            return or(nullExpression, nonNull);
        }

        throw new VerifyException(format("Unsupported type %s with domain values %s", type, domain));
    }

    private static Expression toIcebergExpression(String columnName, Range range, OptionalInt fixedLength)
    {
        Type type = range.getType();

        List<Expression> conjuncts = new ArrayList<>(2);
        if (!range.isLowUnbounded()) {
            conjuncts.add(switch (range(type, range.getLowBoundedValue())) {
                case ABOVE_RANGE -> alwaysFalse();
                case BELOW_RANGE -> alwaysTrue();
                case IN_RANGE -> {
                    Bound low = fixedBound(range.getLowBoundedValue(), range.isLowInclusive(), true, fixedLength);
                    Object icebergLow = normalizeFloatingPointZero(convertTrinoValueToIceberg(type, low.value()), low.inclusive());
                    if (low.inclusive()) {
                        yield greaterThanOrEqual(columnName, icebergLow);
                    }
                    else {
                        yield greaterThan(columnName, icebergLow);
                    }
                }
            });
        }

        if (!range.isHighUnbounded()) {
            conjuncts.add(switch (range(type, range.getHighBoundedValue())) {
                case ABOVE_RANGE -> alwaysTrue();
                case BELOW_RANGE -> alwaysFalse();
                case IN_RANGE -> {
                    Bound high = fixedBound(range.getHighBoundedValue(), range.isHighInclusive(), false, fixedLength);
                    Object icebergHigh = normalizeFloatingPointZero(convertTrinoValueToIceberg(type, high.value()), !high.inclusive());
                    if (high.inclusive()) {
                        yield lessThanOrEqual(columnName, icebergHigh);
                    }
                    else {
                        yield lessThan(columnName, icebergHigh);
                    }
                }
            });
        }

        return and(conjuncts);
    }

    private record Bound(Object value, boolean inclusive) {}

    // Trino reads a fixed column as varbinary, so a bound can have a different length than the column, and Iceberg rejects such a bound.
    // The replacement is the first column value after a shorter bound, or the last column value before a longer bound.
    private static Bound fixedBound(Object value, boolean inclusive, boolean low, OptionalInt fixedLength)
    {
        if (hasLength(value, fixedLength)) {
            return new Bound(value, inclusive);
        }
        Slice bound = (Slice) value;
        int length = fixedLength.orElseThrow();
        // a padded shorter bound is inclusive as a low bound, a truncated longer bound is inclusive as a high bound
        boolean shorter = bound.length() < length;
        return new Bound(wrappedBuffer(Arrays.copyOf(bound.getBytes(), length)), low == shorter);
    }

    private static boolean hasLength(Object value, OptionalInt fixedLength)
    {
        return fixedLength.isEmpty() || ((Slice) value).length() == fixedLength.orElseThrow();
    }

    // Trino equates signed zeros, while Iceberg orders -0.0 before +0.0.
    private static Object normalizeFloatingPointZero(Object value, boolean negative)
    {
        if (value instanceof Double number && number == 0.0) {
            return negative ? -0.0 : 0.0;
        }
        if (value instanceof Float number && number == 0.0f) {
            return negative ? -0.0f : 0.0f;
        }
        return value;
    }

    private static Expression and(List<Expression> expressions)
    {
        if (expressions.isEmpty()) {
            return alwaysTrue();
        }
        return combine(expressions, Expressions::and);
    }

    private static Expression or(Expression left, Expression right)
    {
        return Expressions.or(left, right);
    }

    private static Expression or(List<Expression> expressions)
    {
        if (expressions.isEmpty()) {
            return alwaysFalse();
        }
        return combine(expressions, Expressions::or);
    }

    private static Expression combine(List<Expression> expressions, BiFunction<Expression, Expression, Expression> combiner)
    {
        // Build balanced tree that preserves the evaluation order of the input expressions.
        //
        // The tree is built bottom up by combining pairs of elements into binary expressions.
        //
        // Example:
        //
        // Initial state:
        //  a b c d e
        //
        // First iteration:
        //
        //  /\    /\   e
        // a  b  c  d
        //
        // Second iteration:
        //
        //    / \    e
        //  /\   /\
        // a  b c  d
        //
        //
        // Last iteration:
        //
        //      / \
        //    / \  e
        //  /\   /\
        // a  b c  d

        Queue<Expression> queue = new ArrayDeque<>(expressions);
        while (queue.size() > 1) {
            Queue<Expression> buffer = new ArrayDeque<>();

            // combine pairs of elements
            while (queue.size() >= 2) {
                buffer.add(combiner.apply(queue.remove(), queue.remove()));
            }

            // if there's and odd number of elements, just append the last one
            if (!queue.isEmpty()) {
                buffer.add(queue.remove());
            }

            // continue processing the pairs that were just built
            queue = buffer;
        }

        return queue.remove();
    }

    private enum ValueInRange
    {
        BELOW_RANGE,
        IN_RANGE,
        ABOVE_RANGE,
    }

    private static ValueInRange range(Type type, Object value)
    {
        if (type.equals(TIMESTAMP_NANOS)) {
            return switch (compareTimestampNanosToRange((LongTimestamp) value)) {
                case -1 -> ValueInRange.BELOW_RANGE;
                case 1 -> ValueInRange.ABOVE_RANGE;
                default -> ValueInRange.IN_RANGE;
            };
        }
        if (type.equals(TIMESTAMP_TZ_NANOS)) {
            return switch (compareTimestampTzNanosToRange((LongTimestampWithTimeZone) value)) {
                case -1 -> ValueInRange.BELOW_RANGE;
                case 1 -> ValueInRange.ABOVE_RANGE;
                default -> ValueInRange.IN_RANGE;
            };
        }
        // all other types are in range
        return ValueInRange.IN_RANGE;
    }

    /**
     * Convert value from Trino representation to Iceberg representation for use in expressions.
     * For nano timestamps, the value must be verified to be in range before calling this method.
     */
    private static Object convertTrinoValueToIceberg(Type type, Object trinoNativeValue)
    {
        requireNonNull(trinoNativeValue, "trinoNativeValue is null");
        // this method should not be used for values outside supported range
        verify(range(type, trinoNativeValue) == ValueInRange.IN_RANGE);

        if (type == BOOLEAN) {
            //noinspection RedundantCast
            return (boolean) trinoNativeValue;
        }

        if (type == INTEGER) {
            return toIntExact((long) trinoNativeValue);
        }

        if (type == BIGINT) {
            //noinspection RedundantCast
            return (long) trinoNativeValue;
        }

        if (type == REAL) {
            return intBitsToFloat(toIntExact((long) trinoNativeValue));
        }

        if (type == DOUBLE) {
            //noinspection RedundantCast
            return (double) trinoNativeValue;
        }

        if (type instanceof DecimalType decimalType) {
            if (decimalType.isShort()) {
                return BigDecimal.valueOf((long) trinoNativeValue).movePointLeft(decimalType.getScale());
            }
            return new BigDecimal(((Int128) trinoNativeValue).toBigInteger(), decimalType.getScale());
        }

        if (type == DATE) {
            return toIntExact((long) trinoNativeValue);
        }

        if (type.equals(TIME_MICROS)) {
            return LongMath.divide((long) trinoNativeValue, PICOSECONDS_PER_MICROSECOND, UNNECESSARY);
        }

        if (type.equals(TIMESTAMP_MICROS)) {
            //noinspection RedundantCast
            return (long) trinoNativeValue;
        }

        if (type.equals(TIMESTAMP_TZ_MICROS)) {
            return timestampTzToMicros((LongTimestampWithTimeZone) trinoNativeValue);
        }

        // The value has been verified to be in range
        if (type.equals(TIMESTAMP_NANOS)) {
            return Expressions.nanos(timestampToNanos((LongTimestamp) trinoNativeValue));
        }
        if (type.equals(TIMESTAMP_TZ_NANOS)) {
            return Expressions.nanos(timestampTzToNanos((LongTimestampWithTimeZone) trinoNativeValue));
        }

        if (type instanceof VarcharType) {
            return ((Slice) trinoNativeValue).toStringUtf8();
        }

        if (type instanceof VarbinaryType) {
            return ByteBuffer.wrap(((Slice) trinoNativeValue).getBytes());
        }

        if (type == UUID) {
            return trinoUuidToJavaUuid(((Slice) trinoNativeValue));
        }

        throw new UnsupportedOperationException("Unsupported type: " + type);
    }
}
