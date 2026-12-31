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

import jdk.incubator.vector.IntVector;
import jdk.incubator.vector.LongVector;
import jdk.incubator.vector.VectorMask;
import jdk.incubator.vector.VectorShuffle;
import jdk.incubator.vector.VectorSpecies;

import static io.trino.sql.gen.columnar.ColumnarFilterUtils.bit;
import static java.lang.Double.longBitsToDouble;
import static jdk.incubator.vector.VectorOperators.LSHL;
import static jdk.incubator.vector.VectorOperators.LT;
import static jdk.incubator.vector.VectorOperators.NE;

/**
 * Loops that filter a range of raw values and write the positions of the matches, using the Vector API.
 * <p>
 * Each step compares one vector of rows, moves the positions of the matches to the front of a vector, and stores the whole vector
 * after the positions already written. The next step overwrites the part that holds no match. The work is therefore the same however many
 * rows match. The store never goes past {@code size}, because there are never more matches than rows read.
 * <p>
 * The operator of a vector comparison must be a compile-time constant for the JIT to generate vector code, so every comparison
 * has its own methods. They are shared by all queries because the JIT needs tens of milliseconds to compile one.
 * <p>
 * The mask of non-null rows is computed from the validity bits instead of with {@code VectorMask.fromLong}, because C2 of JDK 27 can
 * crash on SVE when it compiles a loop with that call, since <a href="https://bugs.openjdk.org/browse/JDK-8356760">JDK-8356760</a>
 * and <a href="https://bugs.openjdk.org/browse/JDK-8367292">JDK-8367292</a>. The computation is repeated in each loop because C2 can
 * leave a helper that returns a vector out of line.
 */
final class VectorizedComparisons
{
    private static final VectorSpecies<Integer> INT_SPECIES = IntVector.SPECIES_PREFERRED;
    private static final VectorSpecies<Long> LONG_SPECIES = LongVector.SPECIES_PREFERRED;
    private static final IntVector LANE_INDEXES = IntVector.zero(INT_SPECIES).addIndex(1);
    private static final IntVector LANE_BITS = IntVector.broadcast(INT_SPECIES, 1).lanewise(LSHL, LANE_INDEXES);

    private static final long EVEN_INT_LANES = 0xFFFF_FFFFL;
    private static final long ODD_INT_LANES = ~EVEN_INT_LANES;
    // Moves the even int lanes to the first half of the vector and the odd int lanes to the second half
    private static final VectorShuffle<Integer> EVEN_THEN_ODD_LANES = VectorShuffle.fromOp(
            INT_SPECIES,
            lane -> lane < LONG_SPECIES.length() ? lane * 2 : (lane - LONG_SPECIES.length()) * 2 + 1);

    private VectorizedComparisons() {}

    static int filterLessThan(int[] outputPositions, int offset, int size, int[] values, int rawOffset, int constant)
    {
        int outputCount = 0;
        int position = offset;
        int end = offset + size;
        for (int vectorEnd = offset + INT_SPECIES.loopBound(size); position < vectorEnd; position += INT_SPECIES.length()) {
            VectorMask<Integer> matches = IntVector.fromArray(INT_SPECIES, values, rawOffset + position).compare(LT, constant);
            LANE_INDEXES.add(position).compress(matches).intoArray(outputPositions, outputCount);
            outputCount += matches.trueCount();
        }
        for (; position < end; position++) {
            outputPositions[outputCount] = position;
            outputCount += values[rawOffset + position] < constant ? 1 : 0;
        }
        return outputCount;
    }

    static int filterLessThanNullable(int[] outputPositions, int offset, int size, int[] values, long[] validity, int rawOffset, int constant)
    {
        int outputCount = 0;
        int position = offset;
        int end = offset + size;
        for (int vectorEnd = offset + INT_SPECIES.loopBound(size); position < vectorEnd; position += INT_SPECIES.length()) {
            VectorMask<Integer> valid = IntVector.broadcast(INT_SPECIES, validityBits(validity, rawOffset + position)).and(LANE_BITS).compare(NE, 0);
            VectorMask<Integer> matches = IntVector.fromArray(INT_SPECIES, values, rawOffset + position).compare(LT, constant).and(valid);
            LANE_INDEXES.add(position).compress(matches).intoArray(outputPositions, outputCount);
            outputCount += matches.trueCount();
        }
        for (; position < end; position++) {
            outputPositions[outputCount] = position;
            outputCount += (values[rawOffset + position] < constant ? 1 : 0) & bit(validity, rawOffset + position);
        }
        return outputCount;
    }

    static int filterNotEqual(int[] outputPositions, int offset, int size, int[] values, int rawOffset, int constant)
    {
        int outputCount = 0;
        int position = offset;
        int end = offset + size;
        for (int vectorEnd = offset + INT_SPECIES.loopBound(size); position < vectorEnd; position += INT_SPECIES.length()) {
            VectorMask<Integer> matches = IntVector.fromArray(INT_SPECIES, values, rawOffset + position).compare(NE, constant);
            LANE_INDEXES.add(position).compress(matches).intoArray(outputPositions, outputCount);
            outputCount += matches.trueCount();
        }
        for (; position < end; position++) {
            outputPositions[outputCount] = position;
            outputCount += values[rawOffset + position] != constant ? 1 : 0;
        }
        return outputCount;
    }

    static int filterNotEqualNullable(int[] outputPositions, int offset, int size, int[] values, long[] validity, int rawOffset, int constant)
    {
        int outputCount = 0;
        int position = offset;
        int end = offset + size;
        for (int vectorEnd = offset + INT_SPECIES.loopBound(size); position < vectorEnd; position += INT_SPECIES.length()) {
            VectorMask<Integer> valid = IntVector.broadcast(INT_SPECIES, validityBits(validity, rawOffset + position)).and(LANE_BITS).compare(NE, 0);
            VectorMask<Integer> matches = IntVector.fromArray(INT_SPECIES, values, rawOffset + position).compare(NE, constant).and(valid);
            LANE_INDEXES.add(position).compress(matches).intoArray(outputPositions, outputCount);
            outputCount += matches.trueCount();
        }
        for (; position < end; position++) {
            outputPositions[outputCount] = position;
            outputCount += (values[rawOffset + position] != constant ? 1 : 0) & bit(validity, rawOffset + position);
        }
        return outputCount;
    }

    // Selects the values that have bytes. The value at a position ends at the offset where the next one starts.

    static int filterNotEmpty(int[] outputPositions, int offset, int size, int[] offsets, int rawOffset)
    {
        int outputCount = 0;
        int position = offset;
        int end = offset + size;
        for (int vectorEnd = offset + INT_SPECIES.loopBound(size); position < vectorEnd; position += INT_SPECIES.length()) {
            IntVector valueEnds = IntVector.fromArray(INT_SPECIES, offsets, rawOffset + position + 1);
            VectorMask<Integer> matches = IntVector.fromArray(INT_SPECIES, offsets, rawOffset + position).compare(NE, valueEnds);
            LANE_INDEXES.add(position).compress(matches).intoArray(outputPositions, outputCount);
            outputCount += matches.trueCount();
        }
        for (; position < end; position++) {
            outputPositions[outputCount] = position;
            outputCount += offsets[rawOffset + position] != offsets[rawOffset + position + 1] ? 1 : 0;
        }
        return outputCount;
    }

    static int filterNotEmptyNullable(int[] outputPositions, int offset, int size, int[] offsets, long[] validity, int rawOffset)
    {
        int outputCount = 0;
        int position = offset;
        int end = offset + size;
        for (int vectorEnd = offset + INT_SPECIES.loopBound(size); position < vectorEnd; position += INT_SPECIES.length()) {
            VectorMask<Integer> valid = IntVector.broadcast(INT_SPECIES, validityBits(validity, rawOffset + position)).and(LANE_BITS).compare(NE, 0);
            IntVector valueEnds = IntVector.fromArray(INT_SPECIES, offsets, rawOffset + position + 1);
            VectorMask<Integer> matches = IntVector.fromArray(INT_SPECIES, offsets, rawOffset + position).compare(NE, valueEnds).and(valid);
            LANE_INDEXES.add(position).compress(matches).intoArray(outputPositions, outputCount);
            outputCount += matches.trueCount();
        }
        for (; position < end; position++) {
            outputPositions[outputCount] = position;
            outputCount += (offsets[rawOffset + position] != offsets[rawOffset + position + 1] ? 1 : 0) & bit(validity, rawOffset + position);
        }
        return outputCount;
    }

    // The values are the bits of doubles. Two vectors of doubles are compared for each vector of positions. The matches of the first
    // go to the even int lanes and those of the second to the odd ones, and the lanes are then put in row order.

    static int filterDoubleLessThan(int[] outputPositions, int offset, int size, long[] values, int rawOffset, double constant)
    {
        int outputCount = 0;
        int position = offset;
        int end = offset + size;
        for (int vectorEnd = offset + INT_SPECIES.loopBound(size); position < vectorEnd; position += INT_SPECIES.length()) {
            VectorMask<Long> firstMatches = LongVector.fromArray(LONG_SPECIES, values, rawOffset + position).reinterpretAsDoubles().compare(LT, constant).cast(LONG_SPECIES);
            VectorMask<Long> secondMatches = LongVector.fromArray(LONG_SPECIES, values, rawOffset + position + LONG_SPECIES.length()).reinterpretAsDoubles().compare(LT, constant).cast(LONG_SPECIES);
            VectorMask<Integer> matches = LongVector.zero(LONG_SPECIES).blend(EVEN_INT_LANES, firstMatches)
                    .or(LongVector.zero(LONG_SPECIES).blend(ODD_INT_LANES, secondMatches))
                    .reinterpretAsInts()
                    .rearrange(EVEN_THEN_ODD_LANES)
                    .compare(NE, 0);
            LANE_INDEXES.add(position).compress(matches).intoArray(outputPositions, outputCount);
            outputCount += matches.trueCount();
        }
        for (; position < end; position++) {
            outputPositions[outputCount] = position;
            outputCount += longBitsToDouble(values[rawOffset + position]) < constant ? 1 : 0;
        }
        return outputCount;
    }

    static int filterDoubleLessThanNullable(int[] outputPositions, int offset, int size, long[] values, long[] validity, int rawOffset, double constant)
    {
        int outputCount = 0;
        int position = offset;
        int end = offset + size;
        for (int vectorEnd = offset + INT_SPECIES.loopBound(size); position < vectorEnd; position += INT_SPECIES.length()) {
            VectorMask<Long> firstMatches = LongVector.fromArray(LONG_SPECIES, values, rawOffset + position).reinterpretAsDoubles().compare(LT, constant).cast(LONG_SPECIES);
            VectorMask<Long> secondMatches = LongVector.fromArray(LONG_SPECIES, values, rawOffset + position + LONG_SPECIES.length()).reinterpretAsDoubles().compare(LT, constant).cast(LONG_SPECIES);
            IntVector validBits = IntVector.broadcast(INT_SPECIES, validityBits(validity, rawOffset + position)).and(LANE_BITS);
            VectorMask<Integer> matches = LongVector.zero(LONG_SPECIES).blend(EVEN_INT_LANES, firstMatches)
                    .or(LongVector.zero(LONG_SPECIES).blend(ODD_INT_LANES, secondMatches))
                    .reinterpretAsInts()
                    .rearrange(EVEN_THEN_ODD_LANES)
                    .and(validBits)
                    .compare(NE, 0);
            LANE_INDEXES.add(position).compress(matches).intoArray(outputPositions, outputCount);
            outputCount += matches.trueCount();
        }
        for (; position < end; position++) {
            outputPositions[outputCount] = position;
            outputCount += (longBitsToDouble(values[rawOffset + position]) < constant ? 1 : 0) & bit(validity, rawOffset + position);
        }
        return outputCount;
    }

    // The validity of the vector of rows that starts at the index, in the lowest bits. Higher bits are not cleared.
    // An int is enough, as no hardware has vectors of more than 32 ints.
    // The two words are the same one unless the rows cross a word, and then the shift moves the second word above the bits of the first.
    private static int validityBits(long[] validity, int index)
    {
        return (int) ((validity[index >>> 6] >>> index) | (validity[(index + INT_SPECIES.length() - 1) >>> 6] << -index));
    }
}
