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
package io.trino.spi.predicate;

import io.trino.spi.type.Type;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.Random;
import java.util.stream.IntStream;
import java.util.stream.Stream;

import static io.airlift.slice.Slices.utf8Slice;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.DoubleType.DOUBLE;
import static io.trino.spi.type.RealType.REAL;
import static io.trino.spi.type.VarcharType.VARCHAR;
import static java.lang.Float.floatToRawIntBits;
import static org.assertj.core.api.Assertions.assertThat;

final class TestRangeSetOperations
{
    @Test
    void testSkewedContainmentBoundaries()
    {
        for (Type type : List.of(BIGINT, VARCHAR, DOUBLE)) {
            ValueSet large = ValueSet.copyOfRanges(type, IntStream.range(0, 1000)
                    .mapToObj(index -> Range.range(type, value(type, index * 4), index % 2 == 0, value(type, index * 4 + 2), index % 3 == 0))
                    .toList());
            for (int index : List.of(0, 1, 500, 999, 1000)) {
                for (int offset = -1; offset <= 3; offset++) {
                    Object low = value(type, index * 4 + offset);
                    Object high = value(type, index * 4 + offset + 1);
                    for (ValueSet candidate : List.of(
                            ValueSet.of(type, low),
                            ValueSet.ofRanges(Range.range(type, low, false, high, false)),
                            ValueSet.ofRanges(Range.range(type, low, true, high, true)),
                            ValueSet.ofRanges(Range.lessThan(type, low)),
                            ValueSet.ofRanges(Range.greaterThan(type, low)))) {
                        assertThat(large.contains(candidate)).as("large (%s) contains %s", type, candidate)
                                .isEqualTo(large.intersect(candidate).equals(candidate));
                    }
                }
            }
            ValueSet several = ValueSet.copyOfRanges(type, List.of(
                    Range.equal(type, value(type, 0)),
                    Range.range(type, value(type, 2000), false, value(type, 2002), false),
                    Range.equal(type, value(type, 3997))));
            assertThat(large.contains(several)).isTrue();
            ValueSet severalPastEnd = several.union(ValueSet.of(type, value(type, 4000)));
            assertThat(large.contains(severalPastEnd)).isFalse();
            ValueSet clustered = ValueSet.copyOfRanges(type, IntStream.range(0, 10)
                    .mapToObj(index -> Range.equal(type, value(type, index * 4 + 1)))
                    .toList());
            assertThat(large.contains(clustered)).isTrue();
            assertThat(large.contains(clustered.union(ValueSet.of(type, value(type, 43))))).isFalse();
        }
    }

    @Test
    void testRandomizedSkewedContainment()
    {
        Random random = new Random(260618);
        for (Type type : List.of(BIGINT, VARCHAR, DOUBLE, REAL)) {
            ValueSet large = ValueSet.copyOfRanges(type, IntStream.range(0, 1000)
                    .mapToObj(index -> Range.range(type, value(type, index * 4), true, value(type, index * 4 + 2), true))
                    .toList());
            for (int iteration = 0; iteration < 100; iteration++) {
                List<Range> ranges = new ArrayList<>();
                for (int index = random.nextInt(100); index < 1000 && ranges.size() < 19; index += 1 + random.nextInt(4)) {
                    ranges.add(Range.equal(type, value(type, index * 4 + random.nextInt(4))));
                }
                ValueSet candidate = ValueSet.copyOfRanges(type, ranges);
                assertThat(large.contains(candidate)).as("large (%s) contains %s", type, candidate)
                        .isEqualTo(large.intersect(candidate).equals(candidate));
                assertThat(large.contains(large.intersect(candidate))).as("large (%s) contains its intersection with %s", type, candidate)
                        .isTrue();
            }
        }
    }

    @Test
    void testRandomizedOperations()
    {
        Random random = new Random(260618);
        for (Type type : List.of(BIGINT, VARCHAR, DOUBLE, REAL)) {
            for (int iteration = 0; iteration < 200; iteration++) {
                List<ValueSet> sets = new ArrayList<>();
                List<Range> allRanges = new ArrayList<>();
                int setCount = 3 + random.nextInt(8);
                for (int setIndex = 0; setIndex < setCount; setIndex++) {
                    List<Range> ranges = new ArrayList<>();
                    int rangeCount = random.nextInt(12);
                    for (int rangeIndex = 0; rangeIndex < rangeCount; rangeIndex++) {
                        int low = random.nextInt(40);
                        int high = low + 1 + random.nextInt(8);
                        Range range = switch (random.nextInt(12)) {
                            case 0 -> Range.lessThan(type, value(type, high));
                            case 1 -> Range.greaterThan(type, value(type, low));
                            case 2 -> Range.equal(type, value(type, low));
                            default -> Range.range(type, value(type, low), random.nextBoolean(), value(type, high), random.nextBoolean());
                        };
                        ranges.add(range);
                    }
                    sets.add(ValueSet.copyOfRanges(type, ranges));
                    allRanges.addAll(ranges);
                }
                ValueSet actual = sets.getFirst().union(sets.subList(1, sets.size()));
                assertThat(actual).as("type=%s iteration=%s union %s", type, iteration, sets)
                        .isEqualTo(ValueSet.copyOfRanges(type, allRanges));
            }
        }
    }

    @Test
    void testDiscreteSetsAndRangeUnion()
    {
        ValueSet range = ValueSet.ofRanges(Range.range(BIGINT, 10L, true, 30L, false));
        for (int discreteSetCount = 1; discreteSetCount <= 5; discreteSetCount++) {
            List<ValueSet> sets = new ArrayList<>();
            List<Range> expected = new ArrayList<>(range.getRanges().getOrderedRanges());
            for (int setIndex = 0; setIndex < discreteSetCount; setIndex++) {
                long offset = setIndex;
                List<Long> values = IntStream.range(0, 10).mapToObj(index -> 5L * index + offset).toList();
                sets.add(ValueSet.copyOf(BIGINT, values));
                values.forEach(value -> expected.add(Range.equal(BIGINT, value)));
            }
            ValueSet expectedUnion = ValueSet.copyOfRanges(BIGINT, expected);
            assertThat(range.union(sets)).isEqualTo(expectedUnion);
            assertThat(sets.getFirst().union(Stream.concat(sets.stream().skip(1), Stream.of(range)).toList())).isEqualTo(expectedUnion);
        }
    }

    private static Object value(Type type, int value)
    {
        if (type.equals(BIGINT)) {
            return (long) value;
        }
        if (type.equals(VARCHAR)) {
            return utf8Slice("%05d".formatted(value + 1000));
        }
        return floatingValue(type, value);
    }

    private static Object floatingValue(Type type, double value)
    {
        if (type.equals(DOUBLE)) {
            return value;
        }
        return (long) floatToRawIntBits((float) value);
    }
}
