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

import io.airlift.slice.Slice;
import io.airlift.slice.Slices;
import io.trino.operator.scalar.preimage.CastPreimages.Boundary;
import io.trino.operator.scalar.preimage.CastPreimages.RangeProjection;
import io.trino.spi.function.DomainPreimage;
import io.trino.spi.function.DomainPreimage.Context;
import io.trino.spi.function.PreimageResult;
import io.trino.spi.predicate.Domain;
import io.trino.spi.predicate.Range;
import io.trino.spi.predicate.ValueSet;
import io.trino.spi.type.CharType;
import io.trino.spi.type.Type;
import io.trino.spi.type.VarcharType;

import java.util.Arrays;
import java.util.Optional;

import static io.airlift.slice.SliceUtf8.countCodePoints;
import static io.trino.operator.scalar.preimage.CharacterPreimages.prefixBeforeCharacterBelowSpace;
import static io.trino.spi.function.PreimageResult.Exactness.CONSERVATIVE;
import static io.trino.spi.function.PreimageResult.Exactness.EXACT;
import static io.trino.spi.type.Varchars.truncateToLength;

public final class VarcharToCharPreimage
        implements DomainPreimage
{
    @Override
    public Optional<PreimageResult> preimage(Context context, Domain resultDomain)
    {
        return CastPreimages.compute(() -> project(context, resultDomain));
    }

    private static Optional<PreimageResult> project(Context context, Domain resultDomain)
    {
        Type source = context.signature().getArgumentTypes().getFirst();
        Type target = resultDomain.getType();
        if (source instanceof VarcharType varcharType && target instanceof CharType charType) {
            Optional<PreimageResult> exact = Optional.empty();
            if (!varcharType.isUnbounded() && varcharType.getBoundedLength() <= charType.getLength()) {
                exact = CastPreimages.equality(resultDomain, source, value -> {
                    int length = countCodePoints((Slice) value);
                    if (length < varcharType.getBoundedLength()) {
                        return Optional.empty();
                    }
                    return Optional.of(length == varcharType.getBoundedLength() ? ValueSet.of(source, value) : ValueSet.none(source));
                });
            }
            if (exact.isPresent() || context.requiredExactness() == EXACT) {
                return exact;
            }
            return ordering(resultDomain, varcharType, charType);
        }
        return Optional.empty();
    }

    /// Bounds the strings that the cast maps into the ranges. The cast truncates to the char
    /// length and trims trailing spaces, and char comparison pads with spaces, so the result is
    /// a superset. Bounds compare bytes and count code points the way the cast does, so they
    /// also hold for invalid UTF-8.
    private static Optional<PreimageResult> ordering(Domain resultDomain, VarcharType source, CharType charType)
    {
        if (resultDomain.getValues().isNone()) {
            return Optional.of(new PreimageResult(Domain.create(ValueSet.none(source), resultDomain.isNullAllowed()), EXACT));
        }
        PreimageResult ranges = CastPreimages.orderedRanges(resultDomain, source, new Boundary()
        {
            @Override
            public Optional<RangeProjection> project(Object value, boolean lower, boolean inclusive)
            {
                if (lower) {
                    return Optional.of(RangeProjection.of(lowerBound(source, (Slice) value, inclusive)));
                }
                return Optional.of(RangeProjection.of(upperBound(source, charType, (Slice) value, countCodePoints((Slice) value), inclusive)));
            }

            @Override
            public Optional<RangeProjection> projectPoint(Object value)
            {
                Slice slice = (Slice) value;
                int length = countCodePoints(slice);
                if (!source.isUnbounded() && length > source.getBoundedLength()) {
                    // No string of the source type is long enough to cast to the value
                    return Optional.of(RangeProjection.none());
                }
                // Every string mapped to the value starts with it
                return Optional.of(new RangeProjection(Range.greaterThanOrEqual(source, slice).intersect(upperBound(source, charType, slice, length, true))));
            }
        }).orElseThrow();
        if (ranges.inputDomain().getValues().isAll()) {
            return Optional.empty();
        }
        return Optional.of(new PreimageResult(ranges.inputDomain(), CONSERVATIVE));
    }

    /// Bounds the strings mapped to a char value above the given one. A string is at least the
    /// value up to its first character below the space, without trailing spaces.
    private static Range lowerBound(VarcharType source, Slice value, boolean inclusive)
    {
        Slice bound = prefixBeforeCharacterBelowSpace(value);
        boolean boundInclusive = inclusive;
        if (bound.length() < value.length()) {
            // Padding sorts the shorter bound above the value, so the bound itself qualifies
            boundInclusive = true;
        }
        if (!source.isUnbounded() && countCodePoints(bound) > source.getBoundedLength()) {
            // The truncated bound sorts below the value as a char, so only strings above it qualify
            bound = truncateToLength(bound, source.getBoundedLength());
            boundInclusive = false;
        }
        if (bound.length() == 0) {
            return Range.all(source);
        }
        if (boundInclusive) {
            return Range.greaterThanOrEqual(source, bound);
        }
        return Range.greaterThan(source, bound);
    }

    /// Bounds the strings mapped to a char value below the given one, which has the given number of code points
    private static Range upperBound(VarcharType source, CharType charType, Slice value, int length, boolean inclusive)
    {
        if (!source.isUnbounded() && source.getBoundedLength() <= length) {
            // No string is truncated or extends the value with a character below the space
            return belowBound(source, value, length, inclusive);
        }
        if (length < charType.getLength()) {
            // The bound is the value padded with spaces to one short of the char length, then '!', the first
            // character above the space. Past the value, a string mapped at or below it has spaces, then a
            // character below the space or the part the cast cuts off.
            byte[] bound = new byte[value.length() + charType.getLength() - length];
            value.getBytes(0, bound, 0, value.length());
            Arrays.fill(bound, value.length(), bound.length - 1, (byte) ' ');
            bound[bound.length - 1] = '!';
            return belowBound(source, Slices.wrappedBuffer(bound), charType.getLength(), false);
        }
        // A truncated string starts with the value or sorts below it within the value's length
        return belowIncrementedPrefix(source, value);
    }

    /// Bounds the strings of the source type below the bound, or at it when inclusive. The bound has the given
    /// number of code points.
    private static Range belowBound(VarcharType source, Slice bound, int length, boolean inclusive)
    {
        if (source.isUnbounded() || length <= source.getBoundedLength()) {
            if (inclusive) {
                return Range.lessThanOrEqual(source, bound);
            }
            return Range.lessThan(source, bound);
        }
        // A string of the source type below the longer bound is at or below the bound cut to the source length, or
        // continues the cut bound with stray continuation bytes, which sort below a non-ASCII next character
        Slice truncated = truncateToLength(bound, source.getBoundedLength());
        if (bound.getUnsignedByte(truncated.length()) < 0x80) {
            return Range.lessThanOrEqual(source, truncated);
        }
        return belowIncrementedPrefix(source, truncated);
    }

    /// Bounds the strings that start with the value or sort below it
    private static Range belowIncrementedPrefix(VarcharType source, Slice value)
    {
        for (int position = value.length() - 1; position >= 0; position--) {
            int current = value.getUnsignedByte(position);
            // An ASCII byte is never part of a multi-byte character
            if (current < 0x7F) {
                Slice bound = value.copy(0, position + 1);
                bound.setByte(position, current + 1);
                return Range.lessThan(source, bound);
            }
        }
        return Range.all(source);
    }

    @Override
    public Optional<ValueSet> definedInputs(Context context)
    {
        if (context.signature().getArgumentTypes().getFirst() instanceof VarcharType && context.signature().getReturnType() instanceof CharType) {
            // A cast to a shorter char truncates instead of failing
            return CastPreimages.allInputs(context);
        }
        return Optional.empty();
    }
}
