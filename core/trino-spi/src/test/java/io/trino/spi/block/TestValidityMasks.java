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

import com.google.common.collect.ImmutableList;
import jdk.incubator.vector.ByteVector;
import jdk.incubator.vector.IntVector;
import jdk.incubator.vector.LongVector;
import jdk.incubator.vector.ShortVector;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Random;

import static io.trino.spi.block.Bitmap.lowBitsMask;
import static io.trino.spi.block.ValidityMasks.ByteLanes.BYTE_LANE_BITS;
import static io.trino.spi.block.ValidityMasks.ByteLanes.BYTE_LANE_WORD_ELEMENT;
import static io.trino.spi.block.ValidityMasks.IntLanes.INT_LANE_BITS;
import static io.trino.spi.block.ValidityMasks.IntLanes.INT_LANE_WORD_ELEMENT;
import static io.trino.spi.block.ValidityMasks.LongLanes.LONG_LANE_BITS;
import static io.trino.spi.block.ValidityMasks.ShortLanes.SHORT_LANE_BITS;
import static io.trino.spi.block.ValidityMasks.ShortLanes.SHORT_LANE_WORD_ELEMENT;
import static io.trino.spi.block.ValidityMasks.VALIDITY_WORD_SPECIES;
import static jdk.incubator.vector.VectorOperators.NE;
import static org.assertj.core.api.Assertions.assertThat;

final class TestValidityMasks
{
    // This test checks copies of the expressions the encodings use to build masks without fromLong, at the host's
    // vector width. CI's x86 test jobs run JDK 25, where the encodings use fromLong, so on x86 this is the only check
    // of these expressions.
    @Test
    void testMasksSetLanesOfValidBits()
    {
        for (long validBits : validityWords()) {
            LongVector word = LongVector.broadcast(VALIDITY_WORD_SPECIES, validBits);
            assertThat(word.reinterpretAsBytes().rearrange(BYTE_LANE_WORD_ELEMENT).and(BYTE_LANE_BITS).compare(NE, 0).toArray())
                    .describedAs("byte mask of validity word 0x%016x", validBits)
                    .isEqualTo(validLanes(validBits, ByteVector.SPECIES_PREFERRED.length()));
            assertThat(word.reinterpretAsShorts().rearrange(SHORT_LANE_WORD_ELEMENT).and(SHORT_LANE_BITS).compare(NE, 0).toArray())
                    .describedAs("short mask of validity word 0x%016x", validBits)
                    .isEqualTo(validLanes(validBits, ShortVector.SPECIES_PREFERRED.length()));
            assertThat(word.reinterpretAsInts().rearrange(INT_LANE_WORD_ELEMENT).and(INT_LANE_BITS).compare(NE, 0).toArray())
                    .describedAs("int mask of validity word 0x%016x", validBits)
                    .isEqualTo(validLanes(validBits, IntVector.SPECIES_PREFERRED.length()));
            assertThat(word.and(LONG_LANE_BITS).compare(NE, 0).toArray())
                    .describedAs("long mask of validity word 0x%016x", validBits)
                    .isEqualTo(validLanes(validBits, LongVector.SPECIES_PREFERRED.length()));
        }
    }

    private static boolean[] validLanes(long validBits, int laneCount)
    {
        boolean[] lanes = new boolean[laneCount];
        for (int lane = 0; lane < laneCount; lane++) {
            lanes[lane] = (validBits & (1L << lane)) != 0;
        }
        return lanes;
    }

    private static List<Long> validityWords()
    {
        ImmutableList.Builder<Long> words = ImmutableList.builder();
        words.add(0x5555_5555_5555_5555L);
        words.add(0xAAAA_AAAA_AAAA_AAAAL);
        for (int bit = 0; bit < Long.SIZE; bit++) {
            words.add(1L << bit);
            words.add(~(1L << bit));
            words.add(lowBitsMask(bit));
            words.add(~lowBitsMask(bit));
        }
        Random random = new Random(42);
        for (int i = 0; i < 1000; i++) {
            words.add(random.nextLong());
        }
        return words.build();
    }
}
