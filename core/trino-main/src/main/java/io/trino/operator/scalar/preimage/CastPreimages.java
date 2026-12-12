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
package io.trino.operator.scalar.preimage;

import io.trino.spi.TrinoException;
import io.trino.spi.function.DomainPreimage.Context;
import io.trino.spi.function.PreimageResult;
import io.trino.spi.predicate.Domain;
import io.trino.spi.predicate.FloatingPointValueSet;
import io.trino.spi.predicate.Range;
import io.trino.spi.predicate.SortedRangeSet;
import io.trino.spi.predicate.ValueSet;
import io.trino.spi.type.DecimalType;
import io.trino.spi.type.Int128;
import io.trino.spi.type.TimeWithTimeZoneType;
import io.trino.spi.type.TimestampType;
import io.trino.spi.type.TimestampWithTimeZoneType;
import io.trino.spi.type.Type;

import java.math.BigInteger;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.Optional;
import java.util.function.Function;
import java.util.function.LongFunction;
import java.util.function.Supplier;

import static io.trino.spi.StandardErrorCode.INVALID_CAST_ARGUMENT;
import static io.trino.spi.StandardErrorCode.NUMERIC_VALUE_OUT_OF_RANGE;
import static io.trino.spi.function.PreimageResult.Exactness.EXACT;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.DateType.DATE;
import static io.trino.spi.type.DoubleType.DOUBLE;
import static io.trino.spi.type.IntegerType.INTEGER;
import static io.trino.spi.type.RealType.REAL;
import static io.trino.spi.type.SmallintType.SMALLINT;
import static io.trino.spi.type.TinyintType.TINYINT;
import static io.trino.spi.type.TypeUtils.typeHasNaN;

/// Shared range accumulation, cast admission, and round-trip boundary conversion.
final class CastPreimages
{
    static final List<Type> INTEGRAL_TYPES = List.of(TINYINT, SMALLINT, INTEGER, BIGINT);

    private CastPreimages() {}

    static Optional<PreimageResult> compute(Supplier<Optional<PreimageResult>> computation)
    {
        try {
            return computation.get();
        }
        catch (TrinoException e) {
            if (!conversionFailure(e)) {
                throw e;
            }
            return Optional.empty();
        }
    }

    @FunctionalInterface
    interface Boundary
    {
        Optional<RangeProjection> project(Object value, boolean lower, boolean inclusive);

        default Optional<RangeProjection> projectPoint(Object value)
        {
            return Optional.empty();
        }
    }

    /// An exact ordered preimage, possibly empty. An absent projection instead means unsupported.
    record RangeProjection(Optional<Range> range)
    {
        static RangeProjection of(Range range)
        {
            return new RangeProjection(Optional.of(range));
        }

        static RangeProjection none()
        {
            return new RangeProjection(Optional.empty());
        }
    }

    static Optional<PreimageResult> orderedRanges(Domain resultDomain, Type source, Boundary boundary)
    {
        List<Range> inputRanges = new ArrayList<>();
        ValueSet resultValues = resultDomain.getValues();
        if (resultValues instanceof FloatingPointValueSet floatingPoint) {
            resultValues = floatingPoint.getOrderedValues();
        }
        for (Range range : resultValues.getRanges().getOrderedRanges()) {
            if (range.isSingleValue()) {
                Optional<RangeProjection> point = boundary.projectPoint(range.getSingleValue());
                if (point.isPresent()) {
                    point.get().range().ifPresent(inputRanges::add);
                    continue;
                }
            }
            Optional<RangeProjection> low = range.isLowUnbounded() ? Optional.of(RangeProjection.of(Range.all(source))) : boundary.project(range.getLowBoundedValue(), true, range.isLowInclusive());
            Optional<RangeProjection> high = range.isHighUnbounded() ? Optional.of(RangeProjection.of(Range.all(source))) : boundary.project(range.getHighBoundedValue(), false, range.isHighInclusive());
            if (low.isEmpty() || high.isEmpty()) {
                return Optional.empty();
            }
            low.get().range().flatMap(lower -> high.get().range().flatMap(lower::intersect)).ifPresent(inputRanges::add);
        }
        ValueSet input;
        if (typeHasNaN(source)) {
            boolean nanAllowed = typeHasNaN(resultDomain.getType()) && resultDomain.includesNullableValue(FloatingPointValueSet.nanValue(resultDomain.getType()));
            input = new FloatingPointValueSet(SortedRangeSet.copyOf(source, inputRanges), nanAllowed);
        }
        else {
            input = ValueSet.copyOfRanges(source, inputRanges);
        }
        return Optional.of(new PreimageResult(Domain.create(input, resultDomain.isNullAllowed()), EXACT));
    }

    static Optional<PreimageResult> equality(Domain result, Type source, Function<Object, Optional<ValueSet>> point)
    {
        ValueSet values = result.getValues();
        boolean complement = false;
        if (!values.isDiscreteSet() && !values.isNone()) {
            values = values.complement();
            complement = true;
        }
        if (!values.isDiscreteSet() && !values.isNone()) {
            return Optional.empty();
        }
        List<Range> inputRanges = new ArrayList<>();
        for (Object value : values.isNone() ? List.of() : values.getDiscreteSet()) {
            Optional<ValueSet> mapped = point.apply(value);
            if (mapped.isEmpty()) {
                return Optional.empty();
            }
            inputRanges.addAll(mapped.get().getRanges().getOrderedRanges());
        }
        ValueSet input = ValueSet.copyOfRanges(source, inputRanges);
        return Optional.of(new PreimageResult(Domain.create(complement ? input.complement() : input, result.isNullAllowed()), EXACT));
    }

    /// Projects a set of integral results through a monotone function that maps each result
    /// `n` in `[minimum, maximum]` to the inputs in `[startOf(n), startOf(n + 1))`. Results at
    /// either end of that range also include every input beyond the corresponding bucket.
    static List<Range> bucketRanges(ValueSet results, Type input, long minimum, long maximum, LongFunction<Object> startOf)
    {
        ValueSet clipped = results.intersect(ValueSet.ofRanges(Range.range(results.getType(), minimum, true, maximum, true)));
        List<Range> ranges = new ArrayList<>();
        for (Range range : clipped.getRanges().getOrderedRanges()) {
            long first = (long) range.getLowBoundedValue() + (range.isLowInclusive() ? 0 : 1);
            long last = (long) range.getHighBoundedValue() - (range.isHighInclusive() ? 0 : 1);
            if (first > last) {
                continue;
            }
            ValueSet values = ValueSet.all(input);
            if (first != minimum) {
                values = values.intersect(ValueSet.ofRanges(Range.greaterThanOrEqual(input, startOf.apply(first))));
            }
            if (last != maximum) {
                values = values.intersect(ValueSet.ofRanges(Range.lessThan(input, startOf.apply(last + 1))));
            }
            ranges.addAll(values.getRanges().getOrderedRanges());
        }
        return ranges;
    }

    static boolean conversionFailure(TrinoException e)
    {
        return e.getErrorCode().equals(INVALID_CAST_ARGUMENT.toErrorCode()) || e.getErrorCode().equals(NUMERIC_VALUE_OUT_OF_RANGE.toErrorCode());
    }

    static boolean eligible(Context context, Type source, Type target)
    {
        if (INTEGRAL_TYPES.contains(source) && (INTEGRAL_TYPES.contains(target) || target instanceof DecimalType)) {
            return true;
        }
        if (source instanceof DecimalType sourceDecimal && target instanceof DecimalType targetDecimal) {
            // Increasing scale preserves every successful source value even if reduced
            // integer precision makes the cast fail for other values.
            return targetDecimal.getScale() >= sourceDecimal.getScale();
        }
        if (target instanceof TimeWithTimeZoneType) {
            return false;
        }
        if (target instanceof TimestampWithTimeZoneType && !(source.equals(DATE) || source instanceof TimestampType)) {
            return false;
        }
        if (source instanceof DecimalType decimal && ((target.equals(DOUBLE) && decimal.getPrecision() > 15) || (target.equals(REAL) && decimal.getPrecision() > 7))) {
            return false;
        }
        return context.functions().canCoerce(source, target);
    }

    static boolean injectiveAt(Context context, Type source, Type target, Object value)
    {
        if (IntegralToFloatingPointCastPreimage.supports(source, target)) {
            return IntegralToFloatingPointCastPreimage.injectiveAt(source, target, value);
        }
        if (target instanceof TimestampWithTimeZoneType timestamp) {
            return TimestampWithTimeZoneCastPreimage.injectiveAt(context, timestamp, value);
        }
        return true;
    }

    static Optional<RangeProjection> roundTripBound(Type source, Optional<Type.Range> sourceRange, Function<Object, Object> forward, Function<Object, Object> reverse, Comparator<Object> comparison, Object value, boolean lower, boolean inclusive)
    {
        if (sourceRange.isPresent()) {
            Type.Range range = sourceRange.orElseThrow();
            try {
                Object minimum = forward.apply(range.getMin());
                Object maximum = forward.apply(range.getMax());
                if (comparison.compare(value, minimum) < 0 || (comparison.compare(value, minimum) == 0 && inclusive == lower)) {
                    return Optional.of(lower ? RangeProjection.of(Range.all(source)) : RangeProjection.none());
                }
                if (comparison.compare(value, maximum) > 0 || (comparison.compare(value, maximum) == 0 && inclusive != lower)) {
                    return Optional.of(lower ? RangeProjection.none() : RangeProjection.of(Range.all(source)));
                }
            }
            catch (TrinoException e) {
                if (!conversionFailure(e)) {
                    throw e;
                }
            }
        }
        Object input;
        try {
            input = reverse.apply(value);
        }
        catch (TrinoException e) {
            if (!conversionFailure(e)) {
                throw e;
            }
            return Optional.empty();
        }
        return Optional.of(roundTripBound(source, input, comparison.compare(forward.apply(input), value), lower, inclusive));
    }

    static RangeProjection roundTripBound(Type source, Object input, int roundTrip, boolean lower, boolean inclusive)
    {
        boolean include = roundTrip == 0 ? inclusive : (lower ? roundTrip > 0 : roundTrip < 0);
        return RangeProjection.of(lower
                ? (include ? Range.greaterThanOrEqual(source, input) : Range.greaterThan(source, input))
                : (include ? Range.lessThanOrEqual(source, input) : Range.lessThan(source, input)));
    }

    /// Returns the exact inclusive `[min, max]` range of non-null `source` values on which
    /// a non-rounding integral or decimal cast to `target` succeeds, or empty if unknown.
    static Optional<Type.Range> succeedingBounds(Type source, Type target)
    {
        int sourceRank = INTEGRAL_TYPES.indexOf(source);
        if (sourceRank >= 0) {
            int targetRank = INTEGRAL_TYPES.indexOf(target);
            if (targetRank >= 0) {
                return sourceRank <= targetRank ? source.getRange() : target.getRange();
            }
            if (target instanceof DecimalType targetDecimal) {
                return Optional.of(decimalSucceedingBounds(source, 0, targetDecimal));
            }
        }
        if (source instanceof DecimalType sourceDecimal && target instanceof DecimalType targetDecimal && targetDecimal.getScale() >= sourceDecimal.getScale()) {
            return Optional.of(decimalSucceedingBounds(source, sourceDecimal.getScale(), targetDecimal));
        }
        return Optional.empty();
    }

    static Optional<ValueSet> succeedingValueSet(Type source, Type target)
    {
        return succeedingBounds(source, target).map(bounds -> {
            Type.Range fullBounds = source.getRange().orElseThrow();
            boolean lowUnbounded = bounds.getMin().equals(fullBounds.getMin());
            boolean highUnbounded = bounds.getMax().equals(fullBounds.getMax());
            if (lowUnbounded && highUnbounded) {
                return ValueSet.all(source);
            }
            if (lowUnbounded) {
                return ValueSet.ofRanges(Range.lessThanOrEqual(source, bounds.getMax()));
            }
            if (highUnbounded) {
                return ValueSet.ofRanges(Range.greaterThanOrEqual(source, bounds.getMin()));
            }
            return ValueSet.ofRanges(Range.range(source, bounds.getMin(), true, bounds.getMax(), true));
        });
    }

    private static Type.Range decimalSucceedingBounds(Type source, int sourceScale, DecimalType targetDecimal)
    {
        int succeedingDigits = targetDecimal.getPrecision() - targetDecimal.getScale() + sourceScale;
        BigInteger maxUnscaled = BigInteger.TEN.pow(succeedingDigits).subtract(BigInteger.ONE);
        Type.Range sourceBounds = source.getRange().orElseThrow();
        BigInteger sourceMin = toUnscaled(source, sourceBounds.getMin());
        BigInteger sourceMax = toUnscaled(source, sourceBounds.getMax());
        BigInteger minSucceeding = sourceMin.max(maxUnscaled.negate());
        BigInteger maxSucceeding = sourceMax.min(maxUnscaled);
        return new Type.Range(fromUnscaled(source, minSucceeding), fromUnscaled(source, maxSucceeding));
    }

    private static BigInteger toUnscaled(Type type, Object value)
    {
        if (type instanceof DecimalType decimal && !decimal.isShort()) {
            return ((Int128) value).toBigInteger();
        }
        return BigInteger.valueOf((long) value);
    }

    private static Object fromUnscaled(Type type, BigInteger value)
    {
        if (type instanceof DecimalType decimal && !decimal.isShort()) {
            return Int128.valueOf(value);
        }
        return value.longValueExact();
    }
}
