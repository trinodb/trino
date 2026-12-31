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
package io.trino.util;

import com.google.common.collect.ImmutableSet;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.IntStream;

import static com.google.common.collect.ImmutableList.toImmutableList;
import static io.trino.util.LookupSet.LINEAR_SCAN_THRESHOLD;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

public class TestLookupSet
{
    @Test
    public void testMembership()
    {
        for (int size : new int[] {0, 1, LINEAR_SCAN_THRESHOLD, LINEAR_SCAN_THRESHOLD + 1, 64}) {
            List<Integer> input = new ArrayList<>();
            for (int i = 0; i < size; i++) {
                input.add(i / 2);
            }
            ImmutableSet<Integer> expected = ImmutableSet.copyOf(input);
            LookupSet<Integer> lookup = LookupSet.copyOf(input);
            input.clear();
            for (int i = 0; i <= size; i++) {
                assertThat(lookup.contains(i)).as("size=%s, value=%s", size, i).isEqualTo(expected.contains(i));
            }
            assertThat(lookup.contains(null)).as("size=%s", size).isFalse();
        }
    }

    @Test
    public void testHashingThreshold()
    {
        AtomicInteger hashCalls = new AtomicInteger();
        List<Key> keys = IntStream.rangeClosed(0, LINEAR_SCAN_THRESHOLD)
                .mapToObj(value -> new Key(value, hashCalls))
                .collect(toImmutableList());

        LookupSet<Key> small = LookupSet.copyOf(keys.subList(0, LINEAR_SCAN_THRESHOLD));
        assertThat(small.contains(keys.getFirst())).isTrue();
        assertThat(small.contains(keys.getLast())).isFalse();
        assertThat(hashCalls.get()).isZero();

        LookupSet<Key> large = LookupSet.copyOf(keys);
        assertThat(large.contains(keys.getLast())).isTrue();
        assertThat(hashCalls.get()).isPositive();

        ImmutableSet<Key> existing = ImmutableSet.copyOf(keys.subList(0, LINEAR_SCAN_THRESHOLD));
        hashCalls.set(0);
        LookupSet<Key> fromSet = LookupSet.copyOf(existing);
        assertThat(hashCalls.get()).isZero();
        assertThat(fromSet.contains(keys.getFirst())).isTrue();
        assertThat(hashCalls.get()).isPositive();
    }

    @Test
    public void testRejectsNullElements()
    {
        List<String> elements = new ArrayList<>();
        elements.add(null);
        assertThatThrownBy(() -> LookupSet.copyOf(elements))
                .isInstanceOf(NullPointerException.class);
    }

    private record Key(int value, AtomicInteger hashCalls)
    {
        @Override
        public boolean equals(Object object)
        {
            return object instanceof Key other && value == other.value;
        }

        @Override
        public int hashCode()
        {
            hashCalls.incrementAndGet();
            return Integer.hashCode(value);
        }
    }
}
