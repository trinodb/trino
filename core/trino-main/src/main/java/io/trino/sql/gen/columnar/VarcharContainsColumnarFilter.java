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
package io.trino.sql.gen.columnar;

import com.google.common.annotations.VisibleForTesting;
import io.airlift.slice.Slice;
import io.trino.spi.block.VariableWidthBlock;
import io.trino.spi.connector.ConnectorSession;
import io.trino.spi.connector.SourcePage;
import io.trino.spi.type.VarcharType;
import io.trino.sql.ir.Call;
import io.trino.sql.ir.Constant;
import io.trino.sql.ir.Expression;
import io.trino.sql.ir.Reference;
import io.trino.type.LikePattern;
import jdk.incubator.vector.ByteVector;
import jdk.incubator.vector.VectorSpecies;

import java.util.Arrays;
import java.util.Optional;
import java.util.function.Supplier;

import static com.google.common.base.Preconditions.checkArgument;
import static io.trino.likematcher.LikeMatcher.containedLiteral;
import static io.trino.metadata.GlobalFunctionCatalog.isBuiltinFunctionName;
import static io.trino.sql.gen.columnar.ColumnarFilterUtils.bit;
import static io.trino.sql.gen.columnar.FilterEvaluator.isNotExpression;
import static io.trino.type.LikeFunctions.LIKE_FUNCTION_NAME;
import static java.lang.Long.numberOfTrailingZeros;
import static java.util.Objects.requireNonNull;
import static jdk.incubator.vector.VectorOperators.EQ;

/**
 * Selects the varchar values that contain a literal, which is what {@code LIKE '%literal%'} selects, or with
 * {@code NOT LIKE} the non-null values that do not contain it.
 * <p>
 * A range of positions is searched as one run of bytes, because the values of consecutive positions are
 * adjacent in the block. A match that starts in one value and ends in the next is not a match for either.
 * A list of positions, a range of values that are on average shorter than the literal, and a range where comparing
 * the literal with the bytes that pass the anchor comparison costs more than a few comparisons per byte searched,
 * are filtered with the LIKE matcher of each value.
 * <p>
 * The values are compared as bytes, like the LIKE matchers do. For valid UTF-8 that is the same as comparing
 * characters, because the encoding of a character never starts inside the encoding of another.
 */
final class VarcharContainsColumnarFilter
        extends VectorizedColumnarFilter
{
    // At most 64 lanes, so that the mask of a comparison fits in a long
    private static final VectorSpecies<Byte> SPECIES = ByteVector.SPECIES_PREFERRED.length() <= Long.SIZE ? ByteVector.SPECIES_PREFERRED : ByteVector.SPECIES_512;
    // Returned by the search when comparing candidates has cost more than its budget
    private static final int OVER_BUDGET = -2;
    // The bytes that one search may compare with the literal for each byte it has searched, in addition to one literal
    private static final int COMPARED_BYTES_PER_SEARCHED_BYTE = 4;

    private final byte[] literal;
    // The offsets in the literal of the two bytes the search compares first, see anchorOffsets
    private final int firstAnchor;
    private final int secondAnchor;
    private final boolean negated;

    private VarcharContainsColumnarFilter(byte[] literal, boolean negated, ColumnarFilter fallbackFilter)
    {
        super(fallbackFilter);
        this.literal = requireNonNull(literal, "literal is null");
        checkArgument(literal.length > 0, "literal is empty");
        int[] anchors = anchorOffsets(literal);
        this.firstAnchor = anchors[0];
        this.secondAnchor = anchors[1];
        this.negated = negated;
    }

    /**
     * Returns the filter for {@code LIKE '%literal%'} or {@code NOT LIKE '%literal%'} over a varchar column.
     */
    static Optional<Supplier<ColumnarFilter>> createVarcharContainsFilter(Expression filter, Supplier<ColumnarFilter> fallbackFilter)
    {
        boolean negated = filter instanceof Call call && isNotExpression(call);
        Expression like = negated ? ((Call) filter).arguments().getFirst() : filter;
        if (like instanceof Call call
                && isBuiltinFunctionName(call.function().name())
                && call.function().name().functionName().equals(LIKE_FUNCTION_NAME)
                && call.arguments().size() == 2
                && call.arguments().get(0) instanceof Reference reference
                && reference.type() instanceof VarcharType
                && call.arguments().get(1) instanceof Constant(_, LikePattern pattern)) {
            return containedLiteral(pattern.getPattern(), pattern.getEscape())
                    .map(literal -> () -> new VarcharContainsColumnarFilter(literal, negated, fallbackFilter.get()));
        }
        return Optional.empty();
    }

    @Override
    public int filterPositionsRange(ConnectorSession session, int[] outputPositions, int offset, int size, SourcePage page)
    {
        if (size == 0) {
            return 0;
        }
        VariableWidthBlock block = (VariableWidthBlock) page.getBlock(0);
        int[] offsets = block.getRawOffsets();
        int rawOffset = block.getRawArrayBase();
        // When the values are on average shorter than the literal, most of them cannot contain it, and the LIKE matcher
        // rejects those by their length alone, while the search would read all of their bytes
        if (offsets[rawOffset + offset + size] - offsets[rawOffset + offset] < (long) size * literal.length) {
            return fallbackFilter().filterPositionsRange(session, outputPositions, offset, size, page);
        }
        Slice slice = block.getRawSlice();
        int outputCount = filterRange(outputPositions, offset, size, slice.byteArray(), slice.byteArrayOffset(), offsets, rawOffset, block.getRawValueIsValid(), literal, firstAnchor, secondAnchor, negated);
        if (outputCount == OVER_BUDGET) {
            // Text that repeats most of the literal passes the anchor comparison at most positions, and without
            // the budget the search would compare the whole literal at each of them
            return fallbackFilter().filterPositionsRange(session, outputPositions, offset, size, page);
        }
        return outputCount;
    }

    private static int filterRange(int[] outputPositions, int offset, int size, byte[] bytes, int bytesOffset, int[] offsets, int rawOffset, long[] validity, byte[] literal, int firstAnchor, int secondAnchor, boolean negated)
    {
        int outputCount = 0;
        int end = offset + size;
        int searchEnd = bytesOffset + offsets[rawOffset + end];
        int position = offset;
        while (position < end) {
            int match = indexOf(bytes, bytesOffset + offsets[rawOffset + position], searchEnd, literal, firstAnchor, secondAnchor);
            if (match == OVER_BUDGET) {
                return OVER_BUDGET;
            }
            if (match < 0) {
                break;
            }
            // The value that holds the first byte of the match. Empty values hold no byte.
            int matchPosition = position;
            while (bytesOffset + offsets[rawOffset + matchPosition + 1] <= match) {
                matchPosition++;
            }
            // Every value before matchPosition has no match, because a match in it would have been found first.
            // When this match runs into the next value, so does every later match that starts in this value.
            if (!negated) {
                if (match + literal.length <= bytesOffset + offsets[rawOffset + matchPosition + 1] && isValid(validity, rawOffset + matchPosition)) {
                    outputPositions[outputCount++] = matchPosition;
                }
            }
            else {
                outputCount = selectValid(outputPositions, outputCount, position, matchPosition, validity, rawOffset);
                if (match + literal.length > bytesOffset + offsets[rawOffset + matchPosition + 1]) {
                    outputCount = selectValid(outputPositions, outputCount, matchPosition, matchPosition + 1, validity, rawOffset);
                }
            }
            position = matchPosition + 1;
        }
        if (negated) {
            outputCount = selectValid(outputPositions, outputCount, position, end, validity, rawOffset);
        }
        return outputCount;
    }

    private static int selectValid(int[] outputPositions, int outputCount, int start, int end, long[] validity, int rawOffset)
    {
        for (int position = start; position < end; position++) {
            outputPositions[outputCount] = position;
            outputCount += validity == null ? 1 : bit(validity, rawOffset + position);
        }
        return outputCount;
    }

    private static boolean isValid(long[] validity, int rawPosition)
    {
        return validity == null || bit(validity, rawPosition) == 1;
    }

    /**
     * Returns the offsets of the two bytes of the literal that are least likely to occur in text, so that few positions pass
     * the comparison with both. The second byte differs from the first where the literal allows it, and is the farthest one
     * from the first among equally rare bytes.
     */
    @VisibleForTesting
    static int[] anchorOffsets(byte[] literal)
    {
        int first = 0;
        for (int index = 1; index < literal.length; index++) {
            if (commonness(literal[index]) < commonness(literal[first])) {
                first = index;
            }
        }
        int second = -1;
        for (int index = 0; index < literal.length; index++) {
            if (index == first) {
                continue;
            }
            if (second < 0 || isBetterSecondAnchor(literal, first, index, second)) {
                second = index;
            }
        }
        return new int[] {first, second < 0 ? first : second};
    }

    private static boolean isBetterSecondAnchor(byte[] literal, int first, int candidate, int current)
    {
        boolean candidateDiffers = literal[candidate] != literal[first];
        boolean currentDiffers = literal[current] != literal[first];
        if (candidateDiffers != currentDiffers) {
            return candidateDiffers;
        }
        int candidateCommonness = commonness(literal[candidate]);
        int currentCommonness = commonness(literal[current]);
        if (candidateCommonness != currentCommonness) {
            return candidateCommonness < currentCommonness;
        }
        return Math.abs(candidate - first) > Math.abs(current - first);
    }

    // A rough rank of how often a byte occurs in text and URLs, from rare to common. A worse guess only costs more
    // comparisons of the whole literal, never a wrong result.
    private static int commonness(byte value)
    {
        int unsigned = value & 0xFF;
        if (unsigned >= 0x80) {
            // A script shares few lead bytes, so in text of one script each of them starts nearly every character,
            // while its continuation bytes spread over many values
            if (unsigned >= 0xC2 && unsigned <= 0xF4) {
                return 8;
            }
            if (unsigned <= 0xBF) {
                return 6;
            }
            return 3;
        }
        if (unsigned == ' ' || "etaoinsr./".indexOf(unsigned) >= 0) {
            return 9;
        }
        if ("hldcum".indexOf(unsigned) >= 0) {
            return 8;
        }
        if (unsigned >= 'a' && unsigned <= 'z') {
            return 7;
        }
        if ((unsigned >= '0' && unsigned <= '9') || ":-_=&?%".indexOf(unsigned) >= 0) {
            return 5;
        }
        if (unsigned >= 'A' && unsigned <= 'Z') {
            return 4;
        }
        if (unsigned >= 0x20) {
            return 2;
        }
        return 1;
    }

    /**
     * Returns the index of the first occurrence of the literal that lies within {@code [from, to)}, or -1 if there is none.
     * Each step compares a vector of candidate starts with the two anchor bytes of the literal at their offsets, and compares
     * the whole literal only for the candidates that pass both.
     * <p>
     * Returns {@link #OVER_BUDGET} once the candidates that are not a match have compared more bytes than the budget of the
     * bytes searched so far. Each search starts after the start of the previous match, and a range is searched only when its
     * values average at least the length of the literal, so all the searches of a range compare a number of bytes linear in
     * the size of the range.
     */
    private static int indexOf(byte[] bytes, int from, int to, byte[] literal, int firstAnchor, int secondAnchor)
    {
        int length = literal.length;
        int lastStart = to - length;
        if (lastStart < from) {
            return -1;
        }
        byte first = literal[firstAnchor];
        byte second = literal[secondAnchor];
        long compared = 0;
        int start = from;
        // Both loads stay within [from, to), because an anchor offset is at most length - 1 and start + length - 1 + SPECIES.length() <= to
        for (; start <= lastStart - SPECIES.length() + 1; start += SPECIES.length()) {
            long candidates = ByteVector.fromArray(SPECIES, bytes, start + firstAnchor).compare(EQ, first)
                    .and(ByteVector.fromArray(SPECIES, bytes, start + secondAnchor).compare(EQ, second))
                    .toLong();
            while (candidates != 0) {
                int candidate = start + numberOfTrailingZeros(candidates);
                int mismatch = Arrays.mismatch(bytes, candidate, candidate + length, literal, 0, length);
                if (mismatch < 0) {
                    return candidate;
                }
                compared += mismatch + 1;
                if (compared > budget(from, candidate, length)) {
                    return OVER_BUDGET;
                }
                candidates &= candidates - 1;
            }
        }
        for (; start <= lastStart; start++) {
            if (bytes[start + firstAnchor] == first && bytes[start + secondAnchor] == second) {
                int mismatch = Arrays.mismatch(bytes, start, start + length, literal, 0, length);
                if (mismatch < 0) {
                    return start;
                }
                compared += mismatch + 1;
                if (compared > budget(from, start, length)) {
                    return OVER_BUDGET;
                }
            }
        }
        return -1;
    }

    private static long budget(int from, int candidate, int length)
    {
        return (long) COMPARED_BYTES_PER_SEARCHED_BYTE * (candidate - from) + length;
    }
}
