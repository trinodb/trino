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
import io.trino.spi.type.LongTimestamp;
import io.trino.spi.type.TimeWithTimeZoneType;
import io.trino.spi.type.TimestampType;
import io.trino.spi.type.TimestampWithTimeZoneType;
import io.trino.spi.type.Type;
import io.trino.type.CoercionFailures;

import java.math.BigInteger;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.Optional;
import java.util.function.Function;
import java.util.function.LongFunction;
import java.util.function.LongPredicate;
import java.util.function.Supplier;

import static com.google.common.base.Verify.verify;
import static io.trino.spi.StandardErrorCode.INVALID_CAST_ARGUMENT;
import static io.trino.spi.StandardErrorCode.NUMERIC_VALUE_OUT_OF_RANGE;
import static io.trino.spi.function.PreimageResult.Exactness.EXACT;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.DateType.DATE;
import static io.trino.spi.type.DoubleType.DOUBLE;
import static io.trino.spi.type.IntegerType.INTEGER;
import static io.trino.spi.type.RealType.REAL;
import static io.trino.spi.type.SmallintType.SMALLINT;
import static io.trino.spi.type.Timestamps.MICROSECONDS_PER_DAY;
import static io.trino.spi.type.Timestamps.PICOSECONDS_PER_MICROSECOND;
import static io.trino.spi.type.TinyintType.TINYINT;
import static io.trino.spi.type.TypeUtils.typeHasNaN;
import static io.trino.type.DateTimes.scaleFactor;
import static java.lang.Math.toIntExact;
import static java.math.BigInteger.ONE;
import static java.math.BigInteger.TEN;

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

    /// The input range for one boundary, possibly empty. An absent projection instead means unsupported.
    /// [#orderedRanges] labels the result exact, so a caller whose ranges are supersets relabels it.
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

    /// Returns the defined inputs of a function that never fails: every value of the selected input.
    static Optional<ValueSet> allInputs(Context context)
    {
        return Optional.of(ValueSet.all(context.signature().getArgumentTypes().get(context.inputArgument())));
    }

    /// Returns the inputs on which an [eligible][#eligible] order-preserving cast is defined.
    static Optional<ValueSet> definedInputs(Type source, Type target)
    {
        if (target instanceof DecimalType decimal) {
            if (source instanceof DecimalType sourceDecimal) {
                return Optional.of(decimalDefinedInputs(source, sourceDecimal.getScale(), decimal));
            }
            if (INTEGRAL_TYPES.contains(source)) {
                return Optional.of(decimalDefinedInputs(source, 0, decimal));
            }
        }
        if (source.equals(DATE) && target instanceof TimestampType) {
            // The cast multiplies by the microseconds of a day and fails when the product overflows
            return Optional.of(interval(DATE, Long.MIN_VALUE / MICROSECONDS_PER_DAY, Long.MAX_VALUE / MICROSECONDS_PER_DAY));
        }
        if (CoercionFailures.mayFail(source, target)) {
            return Optional.empty();
        }
        return Optional.of(ValueSet.all(source));
    }

    /// Returns the values of `source` that fit the integer digits of `target` after scaling.
    /// The cast to `target` fails exactly on the other values, because it does not round.
    private static ValueSet decimalDefinedInputs(Type source, int sourceScale, DecimalType target)
    {
        verify(target.getScale() >= sourceScale, "cast must not reduce the scale");
        BigInteger maximum = TEN.pow(target.getPrecision() - target.getScale() + sourceScale).subtract(ONE);
        Type.Range bounds = source.getRange().orElseThrow();
        if (toUnscaled(bounds.getMax()).compareTo(maximum) <= 0 && toUnscaled(bounds.getMin()).compareTo(maximum.negate()) >= 0) {
            return ValueSet.all(source);
        }
        return ValueSet.ofRanges(Range.range(source, fromUnscaled(source, maximum.negate()), true, fromUnscaled(source, maximum), true));
    }

    private static BigInteger toUnscaled(Object value)
    {
        if (value instanceof Int128 unscaled) {
            return unscaled.toBigInteger();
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

    private static ValueSet interval(Type type, long minimum, long maximum)
    {
        Type.Range bounds = type.getRange().orElseThrow();
        long low = Math.max(minimum, (long) bounds.getMin());
        long high = Math.min(maximum, (long) bounds.getMax());
        if (low == (long) bounds.getMin() && high == (long) bounds.getMax()) {
            return ValueSet.all(type);
        }
        return ValueSet.ofRanges(Range.range(type, low, true, high, true));
    }

    /// The values of an ordered type that a bisection searches, by a `long` position from `minimum` to `maximum`.
    /// `lower` and `upper` convert a position to the smallest and largest value of the type at that position.
    /// Every value they return is representable in the type, so a bound found by the search is a valid value.
    record OrderedValues(Type type, long minimum, long maximum, LongFunction<Object> lower, LongFunction<Object> upper) {}

    /// The values of a date or timestamp type, by their position in the type's own unit
    static OrderedValues representableValues(Type type)
    {
        Type.Range bounds = type.getRange().orElseThrow();
        if (type instanceof TimestampType timestamp && !timestamp.isShort()) {
            // A long timestamp is ordered by microsecond. The picoseconds of the largest value within one are the
            // largest multiple of the precision's step, such as 900000 for TIMESTAMP(7).
            int maxPicosOfMicro = toIntExact(PICOSECONDS_PER_MICROSECOND - scaleFactor(timestamp.getPrecision(), 12));
            return new OrderedValues(
                    type,
                    ((LongTimestamp) bounds.getMin()).getEpochMicros(),
                    ((LongTimestamp) bounds.getMax()).getEpochMicros(),
                    micros -> new LongTimestamp(micros, 0),
                    micros -> new LongTimestamp(micros, maxPicosOfMicro));
        }
        if (type instanceof TimestampType timestamp) {
            // A short timestamp holds microseconds, but only multiples of the precision's step are values, such as
            // whole milliseconds for TIMESTAMP(3)
            long step = scaleFactor(timestamp.getPrecision(), 6);
            return new OrderedValues(
                    type,
                    Math.floorDiv((long) bounds.getMin(), step),
                    Math.floorDiv((long) bounds.getMax(), step),
                    position -> position * step,
                    position -> position * step);
        }
        return new OrderedValues(type, (long) bounds.getMin(), (long) bounds.getMax(), position -> position, position -> position);
    }

    /// Finds the inputs on which a function is defined by evaluating it, for a function whose defined inputs form
    /// one interval of `values` that contains position 0. A result outside the range of `resultType` fails when it
    /// is written, so it counts as a failure. An empty result means that the function fails at position 0.
    static Optional<ValueSet> definedInterval(OrderedValues values, Type resultType, Function<Object, Object> function)
    {
        Type type = values.type();
        LongPredicate defined = position -> isDefined(function, resultType, values.lower().apply(position))
                && (values.upper().apply(position).equals(values.lower().apply(position)) || isDefined(function, resultType, values.upper().apply(position)));
        if (!defined.test(0)) {
            return Optional.empty();
        }
        long low = defined.test(values.minimum()) ? values.minimum() : firstDefined(values.minimum(), 0, defined);
        long high = defined.test(values.maximum()) ? values.maximum() : lastDefined(0, values.maximum(), defined);
        if (low == values.minimum() && high == values.maximum()) {
            return Optional.of(ValueSet.all(type));
        }
        Range range;
        if (low == values.minimum()) {
            range = Range.lessThanOrEqual(type, values.upper().apply(high));
        }
        else if (high == values.maximum()) {
            range = Range.greaterThanOrEqual(type, values.lower().apply(low));
        }
        else {
            range = Range.range(type, values.lower().apply(low), true, values.upper().apply(high), true);
        }
        return Optional.of(ValueSet.ofRanges(range));
    }

    private static boolean isDefined(Function<Object, Object> function, Type resultType, Object value)
    {
        try {
            Object result = function.apply(value);
            if (result instanceof Long number && resultType.getRange().orElse(null) instanceof Type.Range bounds && bounds.getMin() instanceof Long minimum) {
                return number >= minimum && number <= (long) bounds.getMax();
            }
            return true;
        }
        catch (TrinoException e) {
            // Any other error, such as a cancellation or an internal error, is not a property of the input
            if (!conversionFailure(e)) {
                throw e;
            }
            return false;
        }
        catch (ArithmeticException _) {
            return false;
        }
        catch (IllegalArgumentException e) {
            // Encoding a timestamp with time zone checks that its milliseconds are in range
            if (e.getMessage() == null || !e.getMessage().startsWith("Millis overflow:")) {
                throw e;
            }
            return false;
        }
    }

    // The difference between two longs can exceed Long.MAX_VALUE, but never 2^64 - 1, so unsigned arithmetic is exact
    private static long firstDefined(long undefined, long defined, LongPredicate test)
    {
        while (Long.compareUnsigned(defined - undefined, 1) > 0) {
            long middle = undefined + ((defined - undefined) >>> 1);
            if (test.test(middle)) {
                defined = middle;
            }
            else {
                undefined = middle;
            }
        }
        return defined;
    }

    private static long lastDefined(long defined, long undefined, LongPredicate test)
    {
        while (Long.compareUnsigned(undefined - defined, 1) > 0) {
            long middle = defined + ((undefined - defined) >>> 1);
            if (test.test(middle)) {
                defined = middle;
            }
            else {
                undefined = middle;
            }
        }
        return defined;
    }

    /// Whether a cast from `source` to `target` widens one integral type to another, which cannot fail
    static boolean isWideningIntegralCast(Type source, Type target)
    {
        int sourceRank = INTEGRAL_TYPES.indexOf(source);
        return sourceRank >= 0 && sourceRank < INTEGRAL_TYPES.indexOf(target);
    }

    static boolean conversionFailure(TrinoException e)
    {
        return e.getErrorCode().equals(INVALID_CAST_ARGUMENT.toErrorCode()) || e.getErrorCode().equals(NUMERIC_VALUE_OUT_OF_RANGE.toErrorCode());
    }

    static boolean eligible(Context context, Type source, Type target)
    {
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
}
