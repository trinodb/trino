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
package io.trino.spi.block;

import jdk.incubator.vector.ByteVector;
import jdk.incubator.vector.IntVector;
import jdk.incubator.vector.LongVector;
import jdk.incubator.vector.ShortVector;
import jdk.incubator.vector.VectorShuffle;
import jdk.incubator.vector.VectorSpecies;

import static jdk.incubator.vector.VectorOperators.LSHL;

/// Constants for building the fixed-width block encodings' null masks without `VectorMask.fromLong`. Lane `i` of a
/// mask is set when bit `i` of the validity word is set, as with `fromLong`.
///
/// C2 in JDK 26 and later can crash compiling `fromLong` when it builds the mask with `VectorLoadMask`. On AArch64, C2
/// does not intrinsify `fromLong` without SVE2 bit permute, and with it these masks are about as fast. So
/// [#USE_FROM_LONG] keeps `fromLong` only outside AArch64, with JDK 25 or 512-bit preferred vectors. The encodings
/// repeat the mask expression at each call site because C2 can leave a helper out of line in a cold loop.
///
/// Once every JDK that Trino supports fixes the dead `VectorLongToMask` input in C2, only AArch64 needs these masks.
final class ValidityMasks
{
    static final boolean USE_FROM_LONG = !"aarch64".equals(System.getProperty("os.arch"))
            && (Runtime.version().feature() < 26 || LongVector.SPECIES_PREFERRED.vectorBitSize() >= 512);

    // Species of the vector that holds the validity word in every long lane
    static final VectorSpecies<Long> VALIDITY_WORD_SPECIES = LongVector.SPECIES_PREFERRED;

    private ValidityMasks() {}

    // For lane i, the *_LANE_WORD_ELEMENT shuffle selects the element of the validity word, viewed as lanes of the
    // holder's type, that contains bit i, and *_LANE_BITS holds that bit's place within the element,
    // 1 << (i % lane width). LSHL reduces the shift count modulo the lane width. Long lanes need no shuffle, since
    // each one holds the whole word.
    // Separate holders build each lane type's constants on first use, so the byte constants, which cannot be built at
    // 128 or more byte lanes, cannot break the other encodings.
    static final class ByteLanes
    {
        private static final VectorSpecies<Byte> BYTE_SPECIES = ByteVector.SPECIES_PREFERRED;

        static final VectorShuffle<Byte> BYTE_LANE_WORD_ELEMENT = VectorShuffle.fromOp(BYTE_SPECIES, lane -> lane / Byte.SIZE);

        static final ByteVector BYTE_LANE_BITS = ByteVector.broadcast(BYTE_SPECIES, (byte) 1).lanewise(LSHL, ByteVector.zero(BYTE_SPECIES).addIndex(1));

        private ByteLanes() {}
    }

    static final class ShortLanes
    {
        private static final VectorSpecies<Short> SHORT_SPECIES = ShortVector.SPECIES_PREFERRED;

        static final VectorShuffle<Short> SHORT_LANE_WORD_ELEMENT = VectorShuffle.fromOp(SHORT_SPECIES, lane -> lane / Short.SIZE);

        static final ShortVector SHORT_LANE_BITS = ShortVector.broadcast(SHORT_SPECIES, (short) 1).lanewise(LSHL, ShortVector.zero(SHORT_SPECIES).addIndex(1));

        private ShortLanes() {}
    }

    static final class IntLanes
    {
        private static final VectorSpecies<Integer> INT_SPECIES = IntVector.SPECIES_PREFERRED;

        static final VectorShuffle<Integer> INT_LANE_WORD_ELEMENT = VectorShuffle.fromOp(INT_SPECIES, lane -> lane / Integer.SIZE);

        static final IntVector INT_LANE_BITS = IntVector.broadcast(INT_SPECIES, 1).lanewise(LSHL, IntVector.zero(INT_SPECIES).addIndex(1));

        private IntLanes() {}
    }

    static final class LongLanes
    {
        private static final VectorSpecies<Long> LONG_SPECIES = LongVector.SPECIES_PREFERRED;

        static final LongVector LONG_LANE_BITS = LongVector.broadcast(LONG_SPECIES, 1).lanewise(LSHL, LongVector.zero(LONG_SPECIES).addIndex(1));

        private LongLanes() {}
    }
}
