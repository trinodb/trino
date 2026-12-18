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
import io.trino.FullConnectorSession;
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

import java.util.List;
import java.util.Optional;
import java.util.function.Function;

import static io.airlift.slice.SliceUtf8.countCodePoints;
import static io.airlift.slice.SliceUtf8.offsetOfCodePoint;
import static io.trino.operator.scalar.preimage.CharacterPreimages.prefixBeforeCharacterBelowSpace;
import static io.trino.spi.function.PreimageResult.Exactness.CONSERVATIVE;
import static io.trino.spi.function.PreimageResult.Exactness.EXACT;
import static io.trino.spi.type.Chars.trimTrailingSpaces;
import static io.trino.type.CharVarcharCoercion.LEGACY;

public final class CharToVarcharPreimage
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
        if (source instanceof CharType charType && target instanceof VarcharType varcharType) {
            if (!varcharType.isUnbounded() && varcharType.getBoundedLength() < charType.getLength()) {
                return Optional.empty();
            }
            if (((FullConnectorSession) context.session()).getCharVarcharCoercion() == LEGACY) {
                return CharacterPreimages.legacyChar(context, resultDomain, charType);
            }
            @SuppressWarnings("ArgumentSelectionDefectChecker") // Reverse the ordinary cast to calculate an input boundary.
            Optional<Function<Object, Object>> reverse = context.functions().coercion(target, source);
            if (reverse.isEmpty()) {
                return Optional.empty();
            }
            Optional<PreimageResult> equality = CastPreimages.equality(resultDomain, source, value -> {
                Optional<Object> input = castInput(context, reverse.get(), value);
                if (input.isEmpty()) {
                    return Optional.of(ValueSet.none(source));
                }
                return Optional.of(ValueSet.of(source, input.get()));
            });
            if (equality.isPresent() || context.requiredExactness() == EXACT) {
                return equality;
            }
            return ordering(context, reverse.get(), resultDomain, charType);
        }
        return Optional.empty();
    }

    /// Returns the char value whose varchar form is the given value, if any
    private static Optional<Object> castInput(Context context, Function<Object, Object> reverse, Object value)
    {
        Object input = reverse.apply(value);
        if (value.equals(context.functions().invoke(List.of(input)))) {
            return Optional.of(input);
        }
        return Optional.empty();
    }

    /// Bounds the char values whose varchar form satisfies the ordering ranges. Char
    /// comparison pads with spaces while varchar comparison does not, so the cast is not
    /// order-preserving and the result is a superset.
    private static Optional<PreimageResult> ordering(Context context, Function<Object, Object> reverse, Domain resultDomain, CharType charType)
    {
        PreimageResult ranges = CastPreimages.orderedRanges(resultDomain, charType, new Boundary()
        {
            @Override
            public Optional<RangeProjection> project(Object value, boolean lower, boolean inclusive)
            {
                return Optional.of(bound(context, reverse, charType, (Slice) value, lower, inclusive));
            }

            @Override
            public Optional<RangeProjection> projectPoint(Object value)
            {
                Optional<Object> input = castInput(context, reverse, value);
                if (input.isEmpty()) {
                    return Optional.of(RangeProjection.none());
                }
                return Optional.of(RangeProjection.of(Range.equal(charType, input.get())));
            }
        }).orElseThrow();
        if (ranges.inputDomain().getValues().isAll()) {
            return Optional.empty();
        }
        return Optional.of(new PreimageResult(ranges.inputDomain(), CONSERVATIVE));
    }

    /// Bounds the char values whose varchar form compares to the constant as one side of a range, or returns all
    /// values when no bound applies
    private static RangeProjection bound(Context context, Function<Object, Object> reverse, CharType charType, Slice constant, boolean lower, boolean inclusive)
    {
        // The bound is the char value the constant is rounded down to, up to its first character below the space
        Slice bound = prefixBeforeCharacterBelowSpace((Slice) reverse.apply(constant));
        if (!lower) {
            int truncatedLength = offsetOfCodePoint(constant, charType.getLength());
            if (truncatedLength >= 0 && constant.getUnsignedByte(truncatedLength) >= 0x80) {
                // Invalid UTF-8 can extend the bound with a byte below the one cut off, so the range ends above the bound
                return belowIncrementedAscii(charType, bound);
            }
            // Within the char length, the constant continues the bound with spaces and at most one character below
            // the space, so a char value above the bound in the padded char order casts to a varchar above it
            return CastPreimages.roundTripBound(charType, bound, varcharForm(context, bound).compareTo(constant), lower, inclusive);
        }
        int length = countCodePoints(bound);
        if (length == charType.getLength()) {
            // No char value extends the bound
            return CastPreimages.roundTripBound(charType, bound, varcharForm(context, bound).compareTo(constant), lower, inclusive);
        }
        // A value extending the bound with a character below the space sorts below the bound as a char, yet can cast
        // to a varchar above the constant. Every such value is above the bound with its last character decremented,
        // which in turn is above every value below the bound.
        if (bound.length() == 0) {
            return RangeProjection.of(Range.all(charType));
        }
        int lastByte = bound.getUnsignedByte(bound.length() - 1);
        if (lastByte <= '!' || lastByte > 0x7F) {
            // Only a single ASCII byte above '!' is decremented. Otherwise every such value is above the bound
            // without its last character, since that character is above the space.
            if (length <= 1) {
                return RangeProjection.of(Range.all(charType));
            }
            int lastCharacter = offsetOfCodePoint(bound, length - 1);
            if (bound.getUnsignedByte(lastCharacter) <= ' ') {
                // A space followed by stray continuation bytes is not a character above the space
                return RangeProjection.of(Range.all(charType));
            }
            return RangeProjection.of(Range.greaterThan(charType, trimTrailingSpaces(bound.slice(0, lastCharacter))));
        }
        Slice lowered = Slices.wrappedBuffer(bound.getBytes());
        lowered.setByte(lowered.length() - 1, lastByte - 1);
        return RangeProjection.of(Range.greaterThan(charType, lowered));
    }

    /// Returns the char values below the bound cut after its last byte below 0x7F with that byte incremented, or all
    /// values when the bound has no such byte
    private static RangeProjection belowIncrementedAscii(CharType charType, Slice bound)
    {
        for (int position = bound.length() - 1; position >= 0; position--) {
            int value = bound.getUnsignedByte(position);
            if (value < 0x7F) {
                Slice limit = Slices.wrappedBuffer(bound.getBytes(0, position + 1));
                limit.setByte(position, value + 1);
                return RangeProjection.of(Range.lessThan(charType, limit));
            }
        }
        return RangeProjection.of(Range.all(charType));
    }

    private static Slice varcharForm(Context context, Slice value)
    {
        return (Slice) context.functions().invoke(List.of(value));
    }

    @Override
    public Optional<ValueSet> definedInputs(Context context)
    {
        if (context.signature().getArgumentTypes().getFirst() instanceof CharType && context.signature().getReturnType() instanceof VarcharType) {
            // A cast to a shorter varchar truncates instead of failing
            return CastPreimages.allInputs(context);
        }
        return Optional.empty();
    }
}
