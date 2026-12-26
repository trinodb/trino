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
package io.trino.operator;

import io.trino.spi.type.Type;
import org.junit.jupiter.api.Test;

import static io.trino.block.BlockAssertions.createLongsBlock;
import static io.trino.block.BlockAssertions.createTypedLongsBlock;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.IntegerType.INTEGER;
import static io.trino.spi.type.SmallintType.SMALLINT;
import static io.trino.spi.type.TinyintType.TINYINT;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

public class TestKeyRange
{
    @Test
    public void testSize()
    {
        assertThat(KeyRange.empty().isEmpty()).isTrue();
        assertThat(KeyRange.empty().size()).isZero();
        assertThat(KeyRange.empty().isLargerThan(0)).isFalse();

        KeyRange largest = new KeyRange(Integer.MIN_VALUE, -2);
        assertThat(largest.isEmpty()).isFalse();
        assertThat(largest.size()).isEqualTo(Integer.MAX_VALUE);
        assertThat(largest.isLargerThan(Integer.MAX_VALUE - 1)).isTrue();
        assertThat(largest.isLargerThan(Integer.MAX_VALUE)).isFalse();

        // the number of keys fits neither in an int nor, for some of these, in a long
        for (KeyRange range : new KeyRange[] {
                new KeyRange(Integer.MIN_VALUE, -1),
                new KeyRange(0, Long.MAX_VALUE),
                new KeyRange(-1, Long.MAX_VALUE),
                new KeyRange(Long.MIN_VALUE, Long.MAX_VALUE - 1),
                new KeyRange(Long.MIN_VALUE, Long.MAX_VALUE),
        }) {
            assertThat(range.isLargerThan(Integer.MAX_VALUE)).isTrue();
            assertThatThrownBy(range::size)
                    .isInstanceOf(IllegalStateException.class)
                    .hasMessage("range has more keys than the largest int");
        }

        assertThatThrownBy(() -> largest.isLargerThan(-1))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("size is negative");
        // there is one empty range
        assertThatThrownBy(() -> new KeyRange(1, 0))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("first is larger than last");
    }

    @Test
    public void testOfKeys()
    {
        assertThat(KeyRange.ofKeys(createLongsBlock(null, null), 0)).isEqualTo(KeyRange.empty());
        assertThat(KeyRange.ofKeys(createLongsBlock(100L, null, 7L, -3L, null, 5L), 1)).isEqualTo(new KeyRange(-3, 7));
        assertThat(KeyRange.ofKeys(createLongsBlock(Long.MAX_VALUE, Long.MIN_VALUE), 0)).isEqualTo(new KeyRange(Long.MIN_VALUE, Long.MAX_VALUE));
    }

    @Test
    public void testExpand()
    {
        // half of the unused keys on each side when the range was empty, or has outgrown the previous one on both sides
        KeyRange range = new KeyRange(0, 9);
        KeyRange longs = new KeyRange(Long.MIN_VALUE, Long.MAX_VALUE);
        assertThat(range.expand(21, KeyRange.empty(), longs)).isEqualTo(new KeyRange(-5, 15));
        assertThat(range.expand(21, new KeyRange(3, 5), longs)).isEqualTo(new KeyRange(-5, 15));
        // otherwise a quarter on the side that it has not outgrown
        assertThat(range.expand(22, new KeyRange(1, 9), longs)).isEqualTo(new KeyRange(-9, 12));
        assertThat(range.expand(22, new KeyRange(0, 8), longs)).isEqualTo(new KeyRange(-3, 18));
        // or on the one with fewer keys to spare
        assertThat(range.expand(22, new KeyRange(-5, 10), longs)).isEqualTo(new KeyRange(-9, 12));
        assertThat(range.expand(22, new KeyRange(-1, 14), longs)).isEqualTo(new KeyRange(-3, 18));
        assertThat(range.expand(22, range, longs)).isEqualTo(new KeyRange(-3, 18));
        assertThat(new KeyRange(Long.MAX_VALUE - 19, Long.MAX_VALUE - 10).expand(22, longs, longs))
                .isEqualTo(new KeyRange(Long.MAX_VALUE - 28, Long.MAX_VALUE - 7));

        assertThat(range.expand(10, KeyRange.empty(), longs)).isEqualTo(range);
        assertThatThrownBy(() -> range.expand(9, KeyRange.empty(), longs))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("newSize is smaller than the range");
        assertThatThrownBy(() -> KeyRange.empty().expand(10, KeyRange.empty(), longs))
                .isInstanceOf(IllegalStateException.class)
                .hasMessage("range is empty");

        assertExpandStopsAtEndOfType(BIGINT, Long.MIN_VALUE, Long.MAX_VALUE);
        assertExpandStopsAtEndOfType(INTEGER, Integer.MIN_VALUE, Integer.MAX_VALUE);
        assertExpandStopsAtEndOfType(SMALLINT, Short.MIN_VALUE, Short.MAX_VALUE);
        assertExpandStopsAtEndOfType(TINYINT, Byte.MIN_VALUE, Byte.MAX_VALUE);
        KeyRange bytes = new KeyRange(Byte.MIN_VALUE, Byte.MAX_VALUE);
        assertThat(new KeyRange(-100, 100).expand(1_000, KeyRange.empty(), bytes)).isEqualTo(bytes);
    }

    private static void assertExpandStopsAtEndOfType(Type type, long minValue, long maxValue)
    {
        // the other side gets the keys that do not exist
        KeyRange possibleKeys = IntegerKeys.possibleKeys(createTypedLongsBlock(type, 0L));
        assertThat(new KeyRange(minValue + 1, minValue + 1).expand(16, KeyRange.empty(), possibleKeys)).isEqualTo(new KeyRange(minValue, minValue + 15));
        assertThat(new KeyRange(maxValue - 1, maxValue - 1).expand(16, KeyRange.empty(), possibleKeys)).isEqualTo(new KeyRange(maxValue - 15, maxValue));
    }
}
