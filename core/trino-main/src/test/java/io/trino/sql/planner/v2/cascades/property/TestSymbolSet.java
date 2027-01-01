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
package io.trino.sql.planner.v2.cascades.property;

import org.junit.jupiter.api.Test;

import java.util.BitSet;
import java.util.NoSuchElementException;
import java.util.Random;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

final class TestSymbolSet
{
    @Test
    void testEmpty()
    {
        assertThat(SymbolSet.empty().isEmpty()).isTrue();
        assertThat(SymbolSet.empty().next(0)).isEqualTo(-1);
        assertThat(SymbolSet.of(70).subtract(SymbolSet.of(70))).isEqualTo(SymbolSet.empty());
        assertThatThrownBy(() -> SymbolSet.empty().first()).isInstanceOf(NoSuchElementException.class);
    }

    @Test
    void testBehavesLikeBitSet()
    {
        Random random = new Random(42);
        for (int iteration = 0; iteration < 2_000; iteration++) {
            // cover sets that fit in one word, sets that do not, and pairs of different length
            BitSet left = randomBits(random, 1 + random.nextInt(200));
            BitSet right = randomBits(random, 1 + random.nextInt(200));
            SymbolSet leftSet = toSymbolSet(left);
            SymbolSet rightSet = toSymbolSet(right);

            BitSet union = (BitSet) left.clone();
            union.or(right);
            assertSame(leftSet.union(rightSet), union);

            BitSet intersection = (BitSet) left.clone();
            intersection.and(right);
            assertSame(leftSet.intersect(rightSet), intersection);
            assertThat(leftSet.intersects(rightSet)).isEqualTo(!intersection.isEmpty());

            BitSet difference = (BitSet) left.clone();
            difference.andNot(right);
            assertSame(leftSet.subtract(rightSet), difference);
            assertThat(rightSet.containsAll(leftSet)).isEqualTo(difference.isEmpty());
        }
    }

    private static void assertSame(SymbolSet actual, BitSet expected)
    {
        assertThat(actual.stream().toArray()).containsExactly(expected.stream().toArray());
        assertThat(actual.size()).isEqualTo(expected.cardinality());
        assertThat(actual.isEmpty()).isEqualTo(expected.isEmpty());
        for (int symbol = 0; symbol < 260; symbol++) {
            assertThat(actual.contains(symbol)).isEqualTo(expected.get(symbol));
        }
        // an equal set must be equal no matter which operations produced it
        assertThat(actual).isEqualTo(toSymbolSet(expected));
        assertThat(actual.hashCode()).isEqualTo(toSymbolSet(expected).hashCode());
    }

    private static BitSet randomBits(Random random, int limit)
    {
        BitSet bits = new BitSet();
        for (int i = 0; i < random.nextInt(12); i++) {
            bits.set(random.nextInt(limit));
        }
        return bits;
    }

    private static SymbolSet toSymbolSet(BitSet bits)
    {
        return SymbolSet.copyOf(bits.stream());
    }
}
