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

import io.airlift.slice.ByteSet;
import io.airlift.slice.InvalidUtf8Exception;
import io.airlift.slice.Slice;
import io.airlift.slice.Slices;
import io.trino.spi.function.DomainPreimage.Context;
import io.trino.spi.function.PreimageResult;
import io.trino.spi.predicate.Domain;
import io.trino.spi.predicate.Range;
import io.trino.spi.predicate.ValueSet;
import io.trino.spi.type.CharType;
import it.unimi.dsi.fastutil.ints.IntList;

import java.util.ArrayList;
import java.util.List;
import java.util.Optional;

import static com.google.common.base.Verify.verify;
import static io.airlift.slice.SliceUtf8.countCodePoints;
import static io.airlift.slice.SliceUtf8.offsetOfCodePoint;
import static io.trino.operator.scalar.CharacterStringCasts.codePointsToSliceUtf8;
import static io.trino.operator.scalar.CharacterStringCasts.toCodePoints;
import static io.trino.operator.scalar.CharacterStringCasts.trimTrailing;
import static io.trino.spi.function.PreimageResult.Exactness.EXACT;
import static io.trino.spi.type.Chars.trimTrailingSpaces;

/// Domain boundaries for casts between CHAR and VARCHAR.
final class CharacterPreimages
{
    private static final ByteSet BYTES_BELOW_SPACE = ByteSet.range(0, ' ' - 1);

    private CharacterPreimages() {}

    public static Optional<PreimageResult> legacyChar(Context context, Domain result, CharType source)
    {
        try {
            List<Range> ranges = new ArrayList<>();
            for (Range range : result.getValues().getRanges().getOrderedRanges()) {
                if (range.isSingleValue() && countCodePoints((Slice) range.getSingleValue()) > source.getLength()) {
                    // Every cast output has at most the char length in code points
                    continue;
                }
                ValueSet low = ValueSet.all(source);
                if (!range.isLowUnbounded()) {
                    Slice value = (Slice) range.getLowBoundedValue();
                    if (truncatesBeforeByteAboveAscii(source.getLength(), value)) {
                        return Optional.empty();
                    }
                    low = bound(context, source, value, true, range.isLowInclusive());
                }
                ValueSet high = ValueSet.all(source);
                if (!range.isHighUnbounded()) {
                    Slice value = (Slice) range.getHighBoundedValue();
                    if (truncatesBeforeByteAboveAscii(source.getLength(), value)) {
                        return Optional.empty();
                    }
                    high = bound(context, source, value, false, range.isHighInclusive());
                }
                ranges.addAll(low.intersect(high).getRanges().getOrderedRanges());
            }
            return Optional.of(new PreimageResult(Domain.create(ValueSet.copyOfRanges(source, ranges), result.isNullAllowed()), EXACT));
        }
        catch (InvalidUtf8Exception _) {
            return Optional.empty();
        }
    }

    private static ValueSet bound(Context context, CharType source, Slice value, boolean lower, boolean inclusive)
    {
        Slice input = floor(source.getLength(), value);
        Slice output = (Slice) context.functions().invoke(List.of(input));
        int roundTrip = output.compareTo(value);
        if (roundTrip > 0) {
            // The boundary lies below the smallest source value.
            return lower ? ValueSet.all(source) : ValueSet.none(source);
        }
        boolean include = roundTrip == 0 ? inclusive : !lower;
        return ValueSet.ofRanges(lower
                ? (include ? Range.greaterThanOrEqual(source, input) : Range.greaterThan(source, input))
                : (include ? Range.lessThanOrEqual(source, input) : Range.lessThan(source, input)));
    }

    /// Invalid UTF-8 can extend the truncated value with a byte below the one cut off, so the
    /// truncation does not bound the value exactly.
    private static boolean truncatesBeforeByteAboveAscii(int length, Slice value)
    {
        int truncatedLength = offsetOfCodePoint(value, length);
        return truncatedLength >= 0 && value.getUnsignedByte(truncatedLength) >= 0x80;
    }

    /// Returns the value up to its first character below the space, without trailing spaces. Char
    /// comparison pads with spaces, so such a character makes a value sort before its own prefix as
    /// a char and after it as a varchar.
    static Slice prefixBeforeCharacterBelowSpace(Slice value)
    {
        int position = value.indexOfAnyByte(BYTES_BELOW_SPACE);
        if (position >= 0) {
            return trimTrailingSpaces(value.slice(0, position));
        }
        return value;
    }

    // TODO (https://github.com/trinodb/trino/issues/32765) Bounds assume valid UTF-8 in the column and the constant
    private static Slice floor(int length, Slice slice)
    {
        IntList codePoints = toCodePoints(slice);

        // if Varchar(x) value length (including spaces) is greater than the CHAR length, we can just truncate it
        if (codePoints.size() >= length) {
            // char(length) slice representation doesn't contain trailing spaces
            codePoints.size(Math.min(length, codePoints.size()));
            trimTrailing(codePoints, ' ');
            return codePointsToSliceUtf8(codePoints);
        }

        // A shorter VARCHAR sorts before its padded CHAR representation. Decrement
        // the last nonzero code point and fill the remaining positions with the maximum.
        trimTrailing(codePoints, '\0');

        if (codePoints.isEmpty()) {
            // A shorter all-zero VARCHAR lies below every padded CHAR value.
            return Slices.allocate(length);
        }

        int lastCodePoint = codePoints.getInt(codePoints.size() - 1) - 1;
        // Skip the surrogate code points, which are not valid Unicode scalar values.
        if (lastCodePoint == Character.MAX_SURROGATE) {
            lastCodePoint = Character.MIN_SURROGATE - 1;
        }
        codePoints.set(codePoints.size() - 1, lastCodePoint);
        int toAdd = length - codePoints.size();
        for (int i = 0; i < toAdd; i++) {
            codePoints.add(Character.MAX_CODE_POINT);
        }

        verify(codePoints.getInt(codePoints.size() - 1) != ' '); // no trailing spaces to trim

        return codePointsToSliceUtf8(codePoints);
    }
}
