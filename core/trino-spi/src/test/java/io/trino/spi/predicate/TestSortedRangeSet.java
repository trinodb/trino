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

import com.google.common.collect.ImmutableList;
import io.airlift.json.JsonMapperProvider;
import io.airlift.slice.Slice;
import io.airlift.slice.Slices;
import io.trino.spi.block.Block;
import io.trino.spi.block.BlockBuilder;
import io.trino.spi.block.DictionaryBlock;
import io.trino.spi.block.RunLengthEncodedBlock;
import io.trino.spi.block.TestingBlockEncodingSerde;
import io.trino.spi.block.TestingBlockJsonSerde;
import io.trino.spi.type.ArrayType;
import io.trino.spi.type.TestingTypeDeserializer;
import io.trino.spi.type.TestingTypeManager;
import io.trino.spi.type.Type;
import org.assertj.core.api.AssertProvider;
import org.junit.jupiter.api.Test;
import tools.jackson.databind.json.JsonMapper;
import tools.jackson.databind.node.ObjectNode;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Random;
import java.util.SortedSet;
import java.util.TreeSet;
import java.util.stream.IntStream;
import java.util.stream.LongStream;
import java.util.stream.Stream;

import static io.airlift.slice.Slices.utf8Slice;
import static io.trino.spi.predicate.SortedRangeSet.DiscreteSetMarker.DISCRETE;
import static io.trino.spi.predicate.SortedRangeSet.DiscreteSetMarker.UNKNOWN;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.BooleanType.BOOLEAN;
import static io.trino.spi.type.DateType.DATE;
import static io.trino.spi.type.DecimalType.createDecimalType;
import static io.trino.spi.type.DoubleType.DOUBLE;
import static io.trino.spi.type.IntegerType.INTEGER;
import static io.trino.spi.type.RealType.REAL;
import static io.trino.spi.type.SmallintType.SMALLINT;
import static io.trino.spi.type.TimeType.TIME_MILLIS;
import static io.trino.spi.type.TimeType.TIME_PICOS;
import static io.trino.spi.type.TimeType.TIME_SECONDS;
import static io.trino.spi.type.TimestampType.TIMESTAMP_MICROS;
import static io.trino.spi.type.TimestampType.TIMESTAMP_MILLIS;
import static io.trino.spi.type.TimestampType.TIMESTAMP_SECONDS;
import static io.trino.spi.type.Timestamps.MICROSECONDS_PER_MILLISECOND;
import static io.trino.spi.type.Timestamps.MICROSECONDS_PER_SECOND;
import static io.trino.spi.type.Timestamps.PICOSECONDS_PER_MILLISECOND;
import static io.trino.spi.type.Timestamps.PICOSECONDS_PER_SECOND;
import static io.trino.spi.type.TinyintType.TINYINT;
import static io.trino.spi.type.VarcharType.VARCHAR;
import static io.trino.spi.type.VarcharType.createVarcharType;
import static java.lang.Float.floatToRawIntBits;
import static java.lang.Math.max;
import static java.lang.Math.min;
import static java.lang.String.format;
import static java.util.Objects.requireNonNull;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

public class TestSortedRangeSet
{
    @Test
    public void testEmptySet()
    {
        SortedRangeSet rangeSet = SortedRangeSet.none(BIGINT);
        assertThat(rangeSet.getType()).isEqualTo(BIGINT);
        assertThat(rangeSet.isNone()).isTrue();
        assertThat(rangeSet.isAll()).isFalse();
        assertThat(rangeSet.isSingleValue()).isFalse();
        assertThat(rangeSet.isDiscreteSet()).isFalse();
        assertThat(rangeSet.getOrderedRanges().isEmpty()).isTrue();
        assertThat(rangeSet.getRangeCount()).isEqualTo(0);
        assertThat(rangeSet.complement()).isEqualTo(SortedRangeSet.all(BIGINT));
        assertThat(rangeSet.containsValue(0L)).isFalse();
        assertThat(rangeSet.toString()).isEqualTo("SortedRangeSet[type=bigint, ranges=0, {}]");
    }

    @Test
    public void testEntireSet()
    {
        SortedRangeSet rangeSet = SortedRangeSet.all(BIGINT);
        assertThat(rangeSet.getType()).isEqualTo(BIGINT);
        assertThat(rangeSet.isNone()).isFalse();
        assertThat(rangeSet.isAll()).isTrue();
        assertThat(rangeSet.isSingleValue()).isFalse();
        assertThat(rangeSet.isDiscreteSet()).isFalse();
        assertThat(rangeSet.getRangeCount()).isEqualTo(1);
        assertThat(rangeSet.complement()).isEqualTo(SortedRangeSet.none(BIGINT));
        assertThat(rangeSet.containsValue(0L)).isTrue();
        assertThat(rangeSet.toString()).isEqualTo("SortedRangeSet[type=bigint, ranges=1, {(<min>,<max>)}]");
    }

    @Test
    public void testSingleValue()
    {
        SortedRangeSet rangeSet = SortedRangeSet.of(BIGINT, 10L);

        SortedRangeSet complement = SortedRangeSet.of(Range.greaterThan(BIGINT, 10L), Range.lessThan(BIGINT, 10L));

        assertThat(rangeSet.getType()).isEqualTo(BIGINT);
        assertThat(rangeSet.isNone()).isFalse();
        assertThat(rangeSet.isAll()).isFalse();
        assertThat(rangeSet.isSingleValue()).isTrue();
        assertThat(rangeSet.isDiscreteSet()).isTrue();
        assertThat(rangeSet.getOrderedRanges()).isEqualTo(ImmutableList.of(Range.equal(BIGINT, 10L)));
        assertThat(rangeSet.getRangeCount()).isEqualTo(1);
        assertThat(rangeSet.complement()).isEqualTo(complement);
        assertThat(rangeSet.containsValue(10L)).isTrue();
        assertThat(rangeSet.containsValue(9L)).isFalse();
        assertThat(rangeSet.toString()).isEqualTo("SortedRangeSet[type=bigint, ranges=1, {[10]}]");

        assertThat(SortedRangeSet.of(Range.equal(VARCHAR, utf8Slice("LARGE PLATED NICKEL"))).toString()).isEqualTo("SortedRangeSet[type=varchar, ranges=1, {[LARGE PLATED NICKEL]}]");
    }

    @Test
    public void testBoundedSet()
    {
        SortedRangeSet rangeSet = SortedRangeSet.of(
                Range.equal(BIGINT, 10L),
                Range.equal(BIGINT, 0L),
                Range.range(BIGINT, 9L, true, 11L, false),
                Range.equal(BIGINT, 0L),
                Range.range(BIGINT, 2L, true, 4L, true),
                Range.range(BIGINT, 4L, false, 5L, true));

        List<Range> normalizedResult = ImmutableList.of(
                Range.equal(BIGINT, 0L),
                Range.range(BIGINT, 2L, true, 5L, true),
                Range.range(BIGINT, 9L, true, 11L, false));

        SortedRangeSet complement = SortedRangeSet.of(
                Range.lessThan(BIGINT, 0L),
                Range.range(BIGINT, 0L, false, 2L, false),
                Range.range(BIGINT, 5L, false, 9L, false),
                Range.greaterThanOrEqual(BIGINT, 11L));

        assertThat(rangeSet.getType()).isEqualTo(BIGINT);
        assertThat(rangeSet.isNone()).isFalse();
        assertThat(rangeSet.isAll()).isFalse();
        assertThat(rangeSet.isSingleValue()).isFalse();
        assertThat(rangeSet.isDiscreteSet()).isFalse();
        assertThat(rangeSet.getOrderedRanges()).isEqualTo(normalizedResult);
        assertThat(rangeSet).isEqualTo(SortedRangeSet.copyOf(BIGINT, normalizedResult));
        assertThat(rangeSet.getRangeCount()).isEqualTo(3);
        assertThat(rangeSet.complement()).isEqualTo(complement);
        assertThat(rangeSet.containsValue(0L)).isTrue();
        assertThat(rangeSet.containsValue(1L)).isFalse();
        assertThat(rangeSet.containsValue(7L)).isFalse();
        assertThat(rangeSet.containsValue(9L)).isTrue();
        assertThat(rangeSet.toString()).isEqualTo("SortedRangeSet[type=bigint, ranges=3, {[0], [2,5], [9,11)}]");
        assertThat(rangeSet.toString(2)).isEqualTo("SortedRangeSet[type=bigint, ranges=3, {[0], ..., [9,11)}]");
        assertThat(rangeSet.toString(1)).isEqualTo("SortedRangeSet[type=bigint, ranges=3, {[0], ...}]");
    }

    @Test
    public void testUnboundedSet()
    {
        SortedRangeSet rangeSet = SortedRangeSet.of(
                Range.greaterThan(BIGINT, 10L),
                Range.lessThanOrEqual(BIGINT, 0L),
                Range.range(BIGINT, 2L, true, 4L, false),
                Range.range(BIGINT, 4L, true, 6L, false),
                Range.range(BIGINT, 1L, false, 2L, false),
                Range.range(BIGINT, 9L, false, 11L, false));

        List<Range> normalizedResult = ImmutableList.of(
                Range.lessThanOrEqual(BIGINT, 0L),
                Range.range(BIGINT, 1L, false, 6L, false),
                Range.greaterThan(BIGINT, 9L));

        SortedRangeSet complement = SortedRangeSet.of(
                Range.range(BIGINT, 0L, false, 1L, true),
                Range.range(BIGINT, 6L, true, 9L, true));

        assertThat(rangeSet.getType()).isEqualTo(BIGINT);
        assertThat(rangeSet.isNone()).isFalse();
        assertThat(rangeSet.isAll()).isFalse();
        assertThat(rangeSet.isSingleValue()).isFalse();
        assertThat(rangeSet.isDiscreteSet()).isFalse();
        assertThat(rangeSet.getOrderedRanges()).isEqualTo(normalizedResult);
        assertThat(rangeSet).isEqualTo(SortedRangeSet.copyOf(BIGINT, normalizedResult));
        assertThat(rangeSet.getRangeCount()).isEqualTo(3);
        assertThat(rangeSet.complement()).isEqualTo(complement);
        assertThat(rangeSet.containsValue(0L)).isTrue();
        assertThat(rangeSet.containsValue(4L)).isTrue();
        assertThat(rangeSet.containsValue(7L)).isFalse();
        assertThat(rangeSet.toString()).isEqualTo("SortedRangeSet[type=bigint, ranges=3, {(<min>,0], (1,6), (9,<max>)}]");
    }

    @Test
    public void testCreateWithRanges()
    {
        // two low-unbounded, first shorter
        assertThat(SortedRangeSet.of(Range.lessThan(BIGINT, 5L), Range.lessThan(BIGINT, 10L)).getOrderedRanges())
                .containsExactly(Range.lessThan(BIGINT, 10L));
        assertThat(SortedRangeSet.of(Range.lessThan(BIGINT, 10L), Range.lessThanOrEqual(BIGINT, 10L)).getOrderedRanges())
                .containsExactly(Range.lessThanOrEqual(BIGINT, 10L));

        // two low-unbounded, second shorter
        assertThat(SortedRangeSet.of(Range.lessThan(BIGINT, 10L), Range.lessThan(BIGINT, 5L)).getOrderedRanges())
                .containsExactly(Range.lessThan(BIGINT, 10L));
        assertThat(SortedRangeSet.of(Range.lessThanOrEqual(BIGINT, 10L), Range.lessThan(BIGINT, 10L)).getOrderedRanges())
                .containsExactly(Range.lessThanOrEqual(BIGINT, 10L));

        // two high-unbounded, first shorter
        assertThat(SortedRangeSet.of(Range.greaterThan(BIGINT, 10L), Range.greaterThan(BIGINT, 5L)).getOrderedRanges())
                .containsExactly(Range.greaterThan(BIGINT, 5L));
        assertThat(SortedRangeSet.of(Range.greaterThan(BIGINT, 10L), Range.greaterThanOrEqual(BIGINT, 10L)).getOrderedRanges())
                .containsExactly(Range.greaterThanOrEqual(BIGINT, 10L));

        // two high-unbounded, second shorter
        assertThat(SortedRangeSet.of(Range.greaterThan(BIGINT, 5L), Range.greaterThan(BIGINT, 10L)).getOrderedRanges())
                .containsExactly(Range.greaterThan(BIGINT, 5L));
        assertThat(SortedRangeSet.of(Range.greaterThanOrEqual(BIGINT, 10L), Range.greaterThan(BIGINT, 10L)).getOrderedRanges())
                .containsExactly(Range.greaterThanOrEqual(BIGINT, 10L));
    }

    @Test
    public void testGetSingleValue()
    {
        assertThat(SortedRangeSet.of(BIGINT, 0L).getSingleValue()).isEqualTo(0L);
        assertThatThrownBy(() -> SortedRangeSet.all(BIGINT).getSingleValue())
                .isInstanceOf(IllegalStateException.class)
                .hasMessage("SortedRangeSet does not have just a single value");
    }

    @Test
    public void testSpan()
    {
        assertThatThrownBy(() -> SortedRangeSet.none(BIGINT).getSpan())
                .isInstanceOf(IllegalStateException.class)
                .hasMessage("Cannot get span if no ranges exist");

        assertThat(SortedRangeSet.all(BIGINT).getSpan()).isEqualTo(Range.all(BIGINT));
        assertThat(SortedRangeSet.of(BIGINT, 0L).getSpan()).isEqualTo(Range.equal(BIGINT, 0L));
        assertThat(SortedRangeSet.of(Range.equal(BIGINT, 0L), Range.equal(BIGINT, 1L)).getSpan()).isEqualTo(Range.range(BIGINT, 0L, true, 1L, true));
        assertThat(SortedRangeSet.of(Range.equal(BIGINT, 0L), Range.greaterThan(BIGINT, 1L)).getSpan()).isEqualTo(Range.greaterThanOrEqual(BIGINT, 0L));
        assertThat(SortedRangeSet.of(Range.lessThan(BIGINT, 0L), Range.greaterThan(BIGINT, 1L)).getSpan()).isEqualTo(Range.all(BIGINT));
    }

    @Test
    public void testOverlaps()
    {
        assertOverlaps(SortedRangeSet.all(BIGINT), SortedRangeSet.all(BIGINT));
        assertDoesNotOverlap(SortedRangeSet.all(BIGINT), SortedRangeSet.none(BIGINT));
        assertOverlaps(SortedRangeSet.all(BIGINT), SortedRangeSet.of(BIGINT, 0L));
        assertOverlaps(SortedRangeSet.all(BIGINT), SortedRangeSet.of(Range.equal(BIGINT, 0L), Range.equal(BIGINT, 1L)));
        assertOverlaps(SortedRangeSet.all(BIGINT), SortedRangeSet.of(Range.greaterThan(BIGINT, 0L)));
        assertOverlaps(SortedRangeSet.all(BIGINT), SortedRangeSet.of(Range.greaterThan(BIGINT, 0L), Range.lessThan(BIGINT, 0L)));

        assertDoesNotOverlap(SortedRangeSet.none(BIGINT), SortedRangeSet.all(BIGINT));
        assertDoesNotOverlap(SortedRangeSet.none(BIGINT), SortedRangeSet.none(BIGINT));
        assertDoesNotOverlap(SortedRangeSet.none(BIGINT), SortedRangeSet.of(BIGINT, 0L));
        assertDoesNotOverlap(SortedRangeSet.none(BIGINT), SortedRangeSet.of(Range.equal(BIGINT, 0L), Range.equal(BIGINT, 1L)));
        assertDoesNotOverlap(SortedRangeSet.none(BIGINT), SortedRangeSet.of(Range.greaterThan(BIGINT, 0L)));
        assertDoesNotOverlap(SortedRangeSet.none(BIGINT), SortedRangeSet.of(Range.greaterThan(BIGINT, 0L), Range.lessThan(BIGINT, 0L)));

        assertOverlaps(SortedRangeSet.of(BIGINT, 0L), SortedRangeSet.all(BIGINT));
        assertDoesNotOverlap(SortedRangeSet.of(BIGINT, 0L), SortedRangeSet.none(BIGINT));
        assertOverlaps(SortedRangeSet.of(BIGINT, 0L), SortedRangeSet.of(BIGINT, 0L));
        assertOverlaps(SortedRangeSet.of(BIGINT, 0L), SortedRangeSet.of(Range.equal(BIGINT, 0L), Range.equal(BIGINT, 1L)));
        assertDoesNotOverlap(SortedRangeSet.of(BIGINT, 0L), SortedRangeSet.of(Range.greaterThan(BIGINT, 0L)));
        assertDoesNotOverlap(SortedRangeSet.of(BIGINT, 0L), SortedRangeSet.of(Range.greaterThan(BIGINT, 0L), Range.lessThan(BIGINT, 0L)));

        assertOverlaps(SortedRangeSet.of(Range.equal(BIGINT, 0L), Range.equal(BIGINT, 1L)), SortedRangeSet.of(Range.equal(BIGINT, 1L)));
        assertDoesNotOverlap(SortedRangeSet.of(Range.equal(BIGINT, 0L), Range.equal(BIGINT, 1L)), SortedRangeSet.of(Range.equal(BIGINT, 2L)));
        assertOverlaps(SortedRangeSet.of(Range.greaterThanOrEqual(BIGINT, 0L)), SortedRangeSet.of(Range.greaterThan(BIGINT, 0L)));
        assertOverlaps(SortedRangeSet.of(Range.greaterThan(BIGINT, 0L)), SortedRangeSet.of(Range.greaterThanOrEqual(BIGINT, 0L)));
        assertDoesNotOverlap(SortedRangeSet.of(Range.lessThan(BIGINT, 0L)), SortedRangeSet.of(Range.greaterThan(BIGINT, 0L)));

        // distinct values
        SortedRangeSet testRangeSet = SortedRangeSet.of(BIGINT, 500L, LongStream.range(501, 1001).boxed().filter(i -> i % 4 == 0).toList().toArray());
        // beginning of set
        assertOverlaps(testRangeSet, SortedRangeSet.of(BIGINT, 500L));
        assertDoesNotOverlap(testRangeSet, SortedRangeSet.of(BIGINT, 499L));
        assertDoesNotOverlap(testRangeSet, SortedRangeSet.of(BIGINT, 400L, LongStream.range(401, 500).boxed().filter(i -> i % 15 == 0).toList().toArray()));
        assertOverlaps(testRangeSet, SortedRangeSet.of(BIGINT, 515L, LongStream.range(530, 550).boxed().filter(i -> i % 15 == 0).toList().toArray()));
        assertDoesNotOverlap(testRangeSet, SortedRangeSet.of(Range.range(BIGINT, 100L, false, 399L, false), Range.range(BIGINT, 400L, false, 499L, false)));
        assertOverlaps(testRangeSet, SortedRangeSet.of(Range.range(BIGINT, 100L, false, 399L, false), Range.range(BIGINT, 400L, false, 501L, false)));
        // end of set
        assertOverlaps(testRangeSet, SortedRangeSet.of(BIGINT, 1000L));
        assertDoesNotOverlap(testRangeSet, SortedRangeSet.of(BIGINT, 1001L));
        assertDoesNotOverlap(testRangeSet, SortedRangeSet.of(BIGINT, 965L, LongStream.range(966, 1100).boxed().filter(i -> i % 15 == 0).toList().toArray()));
        assertOverlaps(testRangeSet, SortedRangeSet.of(BIGINT, 955L, LongStream.range(956, 1100).boxed().filter(i -> i % 15 == 0).toList().toArray()));
        assertDoesNotOverlap(testRangeSet, SortedRangeSet.of(BIGINT, 1001L, LongStream.range(1002L, 1100).boxed().toList().toArray()));
        assertDoesNotOverlap(testRangeSet, SortedRangeSet.of(Range.range(BIGINT, 1000L, false, 1399L, false), Range.range(BIGINT, 1400L, false, 1499L, false)));
        assertOverlaps(testRangeSet, SortedRangeSet.of(Range.range(BIGINT, 999L, false, 1399L, false), Range.range(BIGINT, 1400L, false, 1501L, false)));

        // middle of set
        assertOverlaps(testRangeSet, SortedRangeSet.of(BIGINT, 768L));
        assertDoesNotOverlap(testRangeSet, SortedRangeSet.of(BIGINT, 769L));
        assertOverlaps(testRangeSet, SortedRangeSet.of(BIGINT, 715L, LongStream.range(730, 800).boxed().filter(i -> i % 15 == 0).toList().toArray()));
        assertDoesNotOverlap(testRangeSet, SortedRangeSet.of(BIGINT, 715L, LongStream.range(730, 780).boxed().filter(i -> i % 15 == 0).toList().toArray()));
        assertDoesNotOverlap(testRangeSet, SortedRangeSet.of(Range.range(BIGINT, 768L, false, 772L, false), Range.range(BIGINT, 772L, false, 776L, false)));
        assertOverlaps(testRangeSet, SortedRangeSet.of(Range.range(BIGINT, 764L, false, 770L, false), Range.range(BIGINT, 772L, false, 776L, false)));

        // ranges
        testRangeSet = SortedRangeSet.of(
                Range.range(BIGINT, 499L, false, 505L, false),
                LongStream.range(100, 201).filter(i -> i % 10 == 0)
                        .mapToObj(i -> Range.range(BIGINT, i * 5, false, (i + 1) * 5, false)).toList().toArray(Range[]::new));
        // beginning of set
        assertOverlaps(testRangeSet, SortedRangeSet.of(BIGINT, 500L));
        assertDoesNotOverlap(testRangeSet, SortedRangeSet.of(BIGINT, 499L));
        assertDoesNotOverlap(testRangeSet, SortedRangeSet.of(BIGINT, 400L, LongStream.range(401, 500).boxed().toList().toArray()));
        assertOverlaps(testRangeSet, SortedRangeSet.of(BIGINT, 520L, 540L, 551L));
        assertDoesNotOverlap(testRangeSet, SortedRangeSet.of(Range.range(BIGINT, 100L, false, 399L, false), Range.range(BIGINT, 400L, false, 499L, false)));
        assertOverlaps(testRangeSet, SortedRangeSet.of(Range.range(BIGINT, 100L, false, 399L, false), Range.range(BIGINT, 400L, false, 501L, false)));
        // end of set
        assertOverlaps(testRangeSet, SortedRangeSet.of(BIGINT, 1001L));
        assertDoesNotOverlap(testRangeSet, SortedRangeSet.of(BIGINT, 1005L));
        assertDoesNotOverlap(testRangeSet, SortedRangeSet.of(BIGINT, 965L, LongStream.range(966, 1100).boxed().filter(i -> i % 15 == 0).toList().toArray()));
        assertOverlaps(testRangeSet, SortedRangeSet.of(BIGINT, 950L, 970L, 999L, 1001L, 1006L));
        assertDoesNotOverlap(testRangeSet, SortedRangeSet.of(BIGINT, 1005L, LongStream.range(1006L, 1100).boxed().toList().toArray()));
        assertDoesNotOverlap(testRangeSet, SortedRangeSet.of(Range.range(BIGINT, 1005L, false, 1399L, false), Range.range(BIGINT, 1400L, false, 1499L, false)));
        assertOverlaps(testRangeSet, SortedRangeSet.of(Range.range(BIGINT, 999L, false, 1399L, false), Range.range(BIGINT, 1400L, false, 1501L, false)));

        // middle of set
        assertOverlaps(testRangeSet, SortedRangeSet.of(BIGINT, 754L));
        assertDoesNotOverlap(testRangeSet, SortedRangeSet.of(BIGINT, 755L));
        assertOverlaps(testRangeSet, SortedRangeSet.of(BIGINT, 715L, LongStream.range(730, 800).boxed().toList().toArray()));
        assertDoesNotOverlap(testRangeSet, SortedRangeSet.of(BIGINT, 715L, LongStream.range(730, 780).boxed().filter(i -> i % 15 == 0).toList().toArray()));
        assertDoesNotOverlap(testRangeSet, SortedRangeSet.of(Range.range(BIGINT, 768L, false, 772L, false), Range.range(BIGINT, 772L, false, 776L, false)));
        assertOverlaps(testRangeSet, SortedRangeSet.of(Range.range(BIGINT, 750L, false, 770L, false), Range.range(BIGINT, 772L, false, 776L, false)));
    }

    private void assertOverlaps(SortedRangeSet first, SortedRangeSet second)
    {
        assertThat(first.overlaps(second)).isTrue();
        assertThat(first.linearSearchOverlaps(second)).isTrue();
        assertThat(first.binarySearchOverlaps(second)).isTrue();
        assertThat(second.overlaps(first)).isTrue();
        assertThat(second.linearSearchOverlaps(first)).isTrue();
        assertThat(second.binarySearchOverlaps(first)).isTrue();
    }

    private void assertDoesNotOverlap(SortedRangeSet first, SortedRangeSet second)
    {
        assertThat(first.overlaps(second)).isFalse();
        assertThat(first.linearSearchOverlaps(second)).isFalse();
        assertThat(first.binarySearchOverlaps(second)).isFalse();
        assertThat(second.overlaps(first)).isFalse();
        assertThat(second.linearSearchOverlaps(first)).isFalse();
        assertThat(second.binarySearchOverlaps(first)).isFalse();
    }

    @Test
    public void testContains()
    {
        assertThat(SortedRangeSet.all(BIGINT).contains(SortedRangeSet.all(BIGINT))).isTrue();
        assertThat(SortedRangeSet.all(BIGINT).contains(SortedRangeSet.none(BIGINT))).isTrue();
        assertThat(SortedRangeSet.all(BIGINT).contains(SortedRangeSet.of(BIGINT, 0L))).isTrue();
        assertThat(SortedRangeSet.all(BIGINT).contains(SortedRangeSet.of(Range.equal(BIGINT, 0L), Range.equal(BIGINT, 1L)))).isTrue();
        assertThat(SortedRangeSet.all(BIGINT).contains(SortedRangeSet.of(Range.greaterThan(BIGINT, 0L)))).isTrue();
        assertThat(SortedRangeSet.all(BIGINT).contains(SortedRangeSet.of(Range.greaterThan(BIGINT, 0L), Range.lessThan(BIGINT, 0L)))).isTrue();

        assertThat(SortedRangeSet.none(BIGINT).contains(SortedRangeSet.all(BIGINT))).isFalse();
        assertThat(SortedRangeSet.none(BIGINT).contains(SortedRangeSet.none(BIGINT))).isTrue();
        assertThat(SortedRangeSet.none(BIGINT).contains(SortedRangeSet.of(BIGINT, 0L))).isFalse();
        assertThat(SortedRangeSet.none(BIGINT).contains(SortedRangeSet.of(Range.equal(BIGINT, 0L), Range.equal(BIGINT, 1L)))).isFalse();
        assertThat(SortedRangeSet.none(BIGINT).contains(SortedRangeSet.of(Range.greaterThan(BIGINT, 0L)))).isFalse();
        assertThat(SortedRangeSet.none(BIGINT).contains(SortedRangeSet.of(Range.greaterThan(BIGINT, 0L), Range.lessThan(BIGINT, 0L)))).isFalse();

        ValueSet valueSet = SortedRangeSet.of(BIGINT, 0L);
        assertThat(valueSet.contains(valueSet)).isTrue();

        assertThat(SortedRangeSet.of(BIGINT, 0L).contains(SortedRangeSet.all(BIGINT))).isFalse();
        assertThat(SortedRangeSet.of(BIGINT, 0L).contains(SortedRangeSet.none(BIGINT))).isTrue();
        assertThat(SortedRangeSet.of(BIGINT, 0L).contains(SortedRangeSet.of(BIGINT, 0L))).isTrue();
        assertThat(SortedRangeSet.of(BIGINT, 0L).contains(SortedRangeSet.of(Range.equal(BIGINT, 0L), Range.equal(BIGINT, 1L)))).isFalse();
        assertThat(SortedRangeSet.of(BIGINT, 0L).contains(SortedRangeSet.of(Range.greaterThan(BIGINT, 0L)))).isFalse();
        assertThat(SortedRangeSet.of(BIGINT, 0L).contains(SortedRangeSet.of(Range.greaterThan(BIGINT, 0L), Range.lessThan(BIGINT, 0L)))).isFalse();

        assertThat(SortedRangeSet.of(Range.equal(BIGINT, 0L), Range.equal(BIGINT, 1L)).contains(SortedRangeSet.of(Range.equal(BIGINT, 1L)))).isTrue();
        assertThat(SortedRangeSet.of(Range.equal(BIGINT, 0L), Range.equal(BIGINT, 1L)).contains(SortedRangeSet.of(Range.equal(BIGINT, 1L), Range.equal(BIGINT, 2L)))).isFalse();
        assertThat(SortedRangeSet.of(Range.greaterThanOrEqual(BIGINT, 0L)).contains(SortedRangeSet.of(Range.greaterThan(BIGINT, 0L)))).isTrue();
        assertThat(SortedRangeSet.of(Range.greaterThan(BIGINT, 0L)).contains(SortedRangeSet.of(Range.greaterThanOrEqual(BIGINT, 0L)))).isFalse();
        assertThat(SortedRangeSet.of(Range.lessThan(BIGINT, 0L)).contains(SortedRangeSet.of(Range.greaterThan(BIGINT, 0L)))).isFalse();

        Range rangeA = Range.range(BIGINT, 0L, true, 2L, true);
        Range rangeB = Range.range(BIGINT, 4L, true, 6L, true);
        Range rangeC = Range.range(BIGINT, 8L, true, 10L, true);
        assertThat(SortedRangeSet.of(rangeA, rangeB).contains(SortedRangeSet.of(rangeC))).isFalse();
        assertThat(SortedRangeSet.of(rangeB, rangeC).contains(SortedRangeSet.of(rangeA))).isFalse();
        assertThat(SortedRangeSet.of(rangeA, rangeC).contains(SortedRangeSet.of(rangeB))).isFalse();
        assertThat(SortedRangeSet.of(rangeA, rangeB).contains(SortedRangeSet.of(rangeB, rangeC))).isFalse();
        assertThat(SortedRangeSet.of(rangeA, rangeB, rangeC).contains(SortedRangeSet.of(rangeA))).isTrue();
        assertThat(SortedRangeSet.of(rangeA, rangeB, rangeC).contains(SortedRangeSet.of(rangeB))).isTrue();
        assertThat(SortedRangeSet.of(rangeA, rangeB, rangeC).contains(SortedRangeSet.of(rangeC))).isTrue();
        assertThat(SortedRangeSet.of(rangeA, rangeB, rangeC).contains(
                SortedRangeSet.of(Range.equal(BIGINT, 4L), Range.equal(BIGINT, 6L), Range.equal(BIGINT, 9L)))).isTrue();
        assertThat(SortedRangeSet.of(rangeA, rangeB, rangeC).contains(
                SortedRangeSet.of(Range.equal(BIGINT, 1L), Range.range(BIGINT, 6L, true, 10L, true)))).isFalse();
    }

    @Test
    public void testContainsValue()
    {
        // BIGINT all
        assertSortedRangeSet(SortedRangeSet.all(BIGINT))
                .containsValue(Long.MIN_VALUE)
                .containsValue(0L)
                .containsValue(42L)
                .containsValue(Long.MAX_VALUE);

        // BIGINT range
        assertSortedRangeSet(SortedRangeSet.of(Range.range(BIGINT, 10L, true, 41L, true)))
                .doesNotContainValue(9L)
                .containsValue(10L)
                .containsValue(11L)
                .containsValue(30L)
                .containsValue(41L)
                .doesNotContainValue(42L);

        assertSortedRangeSet(SortedRangeSet.of(Range.range(BIGINT, 10L, false, 41L, false)))
                .doesNotContainValue(10L)
                .containsValue(11L)
                .containsValue(40L)
                .doesNotContainValue(41L);

        // REAL all
        assertSortedRangeSet(SortedRangeSet.all(REAL))
                .containsValue((long) floatToRawIntBits(42.0f))
                .containsValue((long) floatToRawIntBits(Float.NaN));

        // REAL range
        assertSortedRangeSet(SortedRangeSet.of(Range.range(REAL, (long) floatToRawIntBits(10.0f), true, (long) floatToRawIntBits(41.0f), true)))
                .doesNotContainValue((long) floatToRawIntBits(9.999999f))
                .containsValue((long) floatToRawIntBits(10.0f))
                .containsValue((long) floatToRawIntBits(41.0f))
                .doesNotContainValue((long) floatToRawIntBits(41.00001f))
                .doesNotContainValue((long) floatToRawIntBits(Float.NaN));

        assertSortedRangeSet(SortedRangeSet.of(Range.range(REAL, (long) floatToRawIntBits(10.0f), false, (long) floatToRawIntBits(41.0f), false)))
                .doesNotContainValue((long) floatToRawIntBits(10.0f))
                .containsValue((long) floatToRawIntBits(10.00001f))
                .containsValue((long) floatToRawIntBits(40.99999f))
                .doesNotContainValue((long) floatToRawIntBits(41.0f))
                .doesNotContainValue((long) floatToRawIntBits(Float.NaN));

        // DOUBLE all
        assertSortedRangeSet(SortedRangeSet.all(DOUBLE))
                .containsValue(42.0)
                .containsValue(Double.NaN);

        // DOUBLE range
        assertSortedRangeSet(SortedRangeSet.of(Range.range(DOUBLE, 10.0, true, 41.0, true)))
                .doesNotContainValue(9.999999999999999)
                .containsValue(10.0)
                .containsValue(41.0)
                .doesNotContainValue(41.00000000000001)
                .doesNotContainValue(Double.NaN);

        assertSortedRangeSet(SortedRangeSet.of(Range.range(DOUBLE, 10.0, false, 41.0, false)))
                .doesNotContainValue(10.0)
                .containsValue(10.00000000000001)
                .containsValue(40.99999999999999)
                .doesNotContainValue(41.0)
                .doesNotContainValue(Double.NaN);
    }

    @Test
    public void testContainsValueRejectNull()
    {
        SortedRangeSet all = SortedRangeSet.all(BIGINT);
        SortedRangeSet none = SortedRangeSet.none(BIGINT);
        SortedRangeSet someRange = SortedRangeSet.of(Range.range(BIGINT, 10L, false, 41L, false));

        assertThatThrownBy(() -> all.containsValue(null))
                .hasMessage("value is null");
        assertThatThrownBy(() -> none.containsValue(null))
                .hasMessage("value is null");
        assertThatThrownBy(() -> someRange.containsValue(null))
                .hasMessage("value is null");
    }

    @Test
    public void testIntersect()
    {
        assertIntersect(
                SortedRangeSet.none(BIGINT),
                SortedRangeSet.none(BIGINT),
                SortedRangeSet.none(BIGINT));

        assertIntersect(
                SortedRangeSet.all(BIGINT),
                SortedRangeSet.all(BIGINT),
                SortedRangeSet.all(BIGINT));

        assertIntersect(
                SortedRangeSet.none(BIGINT),
                SortedRangeSet.all(BIGINT),
                SortedRangeSet.none(BIGINT));

        assertIntersect(
                SortedRangeSet.of(Range.equal(BIGINT, 1L)),
                SortedRangeSet.of(Range.equal(BIGINT, 2L)),
                SortedRangeSet.none(BIGINT));

        assertIntersect(
                SortedRangeSet.of(Range.equal(BIGINT, 1L), Range.equal(BIGINT, 2L), Range.equal(BIGINT, 3L)),
                SortedRangeSet.of(Range.equal(BIGINT, 2L), Range.equal(BIGINT, 4L)),
                SortedRangeSet.of(Range.equal(BIGINT, 2L)));

        assertIntersect(
                SortedRangeSet.all(BIGINT),
                SortedRangeSet.of(Range.equal(BIGINT, 2L), Range.equal(BIGINT, 4L)),
                SortedRangeSet.of(Range.equal(BIGINT, 2L), Range.equal(BIGINT, 4L)));

        assertIntersect(
                SortedRangeSet.of(Range.range(BIGINT, 0L, true, 4L, false)),
                SortedRangeSet.of(Range.equal(BIGINT, 2L), Range.greaterThan(BIGINT, 3L)),
                SortedRangeSet.of(Range.equal(BIGINT, 2L), Range.range(BIGINT, 3L, false, 4L, false)));

        assertIntersect(
                SortedRangeSet.of(Range.greaterThanOrEqual(BIGINT, 0L)),
                SortedRangeSet.of(Range.lessThanOrEqual(BIGINT, 0L)),
                SortedRangeSet.of(Range.equal(BIGINT, 0L)));

        assertIntersect(
                SortedRangeSet.of(Range.greaterThanOrEqual(BIGINT, -1L)),
                SortedRangeSet.of(Range.lessThanOrEqual(BIGINT, 1L)),
                SortedRangeSet.of(Range.range(BIGINT, -1L, true, 1L, true)));

        assertIntersect(
                SortedRangeSet.of(Range.range(BIGINT, 1L, true, 9L, true), Range.range(BIGINT, 12L, true, 18L, true)),
                SortedRangeSet.of(Range.range(BIGINT, 7L, true, 15L, true), Range.range(BIGINT, 17L, true, 21L, true)),
                SortedRangeSet.of(
                        Range.range(BIGINT, 7L, true, 9L, true),
                        Range.range(BIGINT, 12L, true, 15L, true),
                        Range.range(BIGINT, 17L, true, 18L, true)));

        assertIntersect(
                SortedRangeSet.of(Range.range(BIGINT, 1L, true, 9L, true), Range.range(BIGINT, 12L, true, 18L, true)),
                SortedRangeSet.of(BIGINT, 0L, LongStream.rangeClosed(1L, 25L).boxed().toArray()),
                SortedRangeSet.of(BIGINT, 1L, Stream.concat(LongStream.rangeClosed(2, 9).boxed(), LongStream.rangeClosed(12, 18).boxed()).toArray()));

        assertIntersect(
                SortedRangeSet.of(Range.range(BIGINT, 2L, false, 9L, false), Range.range(BIGINT, 12L, false, 18L, false)),
                SortedRangeSet.of(BIGINT, 0L, LongStream.rangeClosed(1L, 25L).boxed().toArray()),
                SortedRangeSet.of(BIGINT, 3L, Stream.concat(LongStream.rangeClosed(4, 8).boxed(), LongStream.rangeClosed(13, 17).boxed()).toArray()));

        assertIntersect(
                SortedRangeSet.of(Range.range(BIGINT, 0L, true, 50L, true)),
                SortedRangeSet.of(
                        Range.range(BIGINT, 50L, false, 100L, true),
                        Range.range(BIGINT, 150L, true, 200L, true)),
                SortedRangeSet.none(BIGINT));

        assertIntersect(
                SortedRangeSet.of(Range.range(BIGINT, 50L, true, 100L, true)),
                SortedRangeSet.of(
                        Range.range(BIGINT, 0L, true, 50L, false),
                        Range.range(BIGINT, 150L, true, 200L, true)),
                SortedRangeSet.none(BIGINT));

        assertIntersect(
                SortedRangeSet.of(Range.range(BIGINT, 200L, true, 300L, true)),
                SortedRangeSet.of(
                        Range.range(BIGINT, 0L, true, 50L, true),
                        Range.range(BIGINT, 150L, true, 200L, false)),
                SortedRangeSet.none(BIGINT));

        assertIntersect(
                SortedRangeSet.of(Range.range(BIGINT, 10L, true, 20L, true)),
                SortedRangeSet.of(
                        Range.range(BIGINT, 8L, true, 12L, true),
                        Range.range(BIGINT, 18L, true, 22L, true)),
                SortedRangeSet.of(
                        Range.range(BIGINT, 10L, true, 12L, true),
                        Range.range(BIGINT, 18L, true, 20L, true)));

        assertIntersect(
                SortedRangeSet.of(Range.range(BIGINT, 10L, true, 20L, true)),
                SortedRangeSet.of(
                        Range.range(BIGINT, 12L, true, 18L, true)),
                SortedRangeSet.of(
                        Range.range(BIGINT, 12L, true, 18L, true)));

        assertIntersect(
                SortedRangeSet.of(Range.range(BIGINT, 10L, true, 20L, true)),
                SortedRangeSet.of(
                        Range.range(BIGINT, 12L, true, 14L, true),
                        Range.range(BIGINT, 16L, true, 18L, true),
                        Range.range(BIGINT, 22L, true, 24L, true)),
                SortedRangeSet.of(
                        Range.range(BIGINT, 12L, true, 14L, true),
                        Range.range(BIGINT, 16L, true, 18L, true)));

        assertIntersect(
                SortedRangeSet.of(
                        Range.equal(BIGINT, 1L),
                        LongStream.range(1L, 5L).mapToObj(l -> Range.range(BIGINT, l * 10, l % 2 == 0, (l + 1) * 10 - 1, l % 2 == 1)).toList().toArray(Range[]::new)),
                SortedRangeSet.of(
                        Range.range(BIGINT, 9L, true, 30L, true),
                        LongStream.rangeClosed(4L, 10L).mapToObj(l -> Range.range(BIGINT, l * 10, l % 2 == 1, (l + 1) * 10 - 1, l % 2 == 0)).toList().toArray(Range[]::new)),
                SortedRangeSet.of(
                        Range.range(BIGINT, 10L, false, 19L, true),
                        Range.range(BIGINT, 20L, true, 29L, false),
                        Range.range(BIGINT, 40L, false, 49L, false)));

        // ValueBlock
        List<Slice> slices = IntStream.rangeClosed(0, 500)
                .mapToObj(String::valueOf)
                .map(Slices::utf8Slice)
                .sorted()
                .toList();
        assertIntersect(
                SortedRangeSet.copyOf(VARCHAR,
                        Stream.concat(
                                IntStream.range(0, 2).mapToObj(l -> Range.range(VARCHAR, slices.get(l * 50), l % 2 == 0, slices.get((l + 1) * 50 - 1), l % 2 == 1)),
                                IntStream.range(3, 5).mapToObj(l -> Range.range(VARCHAR, slices.get(l * 50), l % 2 == 0, slices.get((l + 1) * 50 - 1), l % 2 == 1))).toList()),
                SortedRangeSet.copyOf(
                        VARCHAR,
                        IntStream.rangeClosed(1, 50).mapToObj(l -> Range.range(VARCHAR, slices.get(l * 5), l % 2 == 1, slices.get((l + 1) * 5 - 1), l % 2 == 0)).toList()),
                SortedRangeSet.copyOf(
                        VARCHAR,
                        Stream.concat(
                                IntStream.rangeClosed(1, 19).mapToObj(l -> Range.range(VARCHAR, slices.get(l * 5), l % 2 == 1, slices.get((l + 1) * 5 - 1), l % 2 == 0)),
                                IntStream.rangeClosed(30, 49).mapToObj(l -> Range.range(VARCHAR, slices.get(l * 5), l % 2 == 1, slices.get((l + 1) * 5 - 1), l % 2 == 0))).toList()));
    }

    @Test
    public void testLinearDiscreteSetIntersect()
    {
        SortedRangeSet result = SortedRangeSet.of(BIGINT, 1L, 2L, 10L, 11L, 20L, 21L)
                .linearDiscreteSetIntersect(SortedRangeSet.of(BIGINT, 1L, 2L, 20L, 21L, 30L));
        assertThat(result).isEqualTo(SortedRangeSet.of(BIGINT, 1L, 2L, 20L, 21L));
        assertThat(result.isDiscreteSet()).isTrue();

        result = SortedRangeSet.of(BIGINT, 1L, 2L, 10L)
                .linearDiscreteSetIntersect(SortedRangeSet.of(BIGINT, 1L, 2L, 11L));
        assertThat(result).isEqualTo(SortedRangeSet.of(BIGINT, 1L, 2L));
        assertThat(result.isDiscreteSet()).isTrue();

        result = SortedRangeSet.of(BIGINT, 1L, 2L, 10L)
                .linearDiscreteSetIntersect(SortedRangeSet.of(BIGINT, 42L));
        assertThat(result).isEqualTo(SortedRangeSet.none(BIGINT));
        assertThat(result.isDiscreteSet()).isFalse();
    }

    @Test
    public void testIntersectReturnsOperand()
    {
        SortedRangeSet set = SortedRangeSet.of(BIGINT, 1L, 2L, 3L);
        SortedRangeSet all = SortedRangeSet.all(BIGINT);
        assertThat(set.intersect(set)).isSameAs(set);
        assertThat(set.intersect(all)).isSameAs(set);
        assertThat(all.intersect(set)).isSameAs(set);
    }

    @Test
    public void testIntersectionRetainedSize()
    {
        for (Type type : List.of(BIGINT, VARCHAR)) {
            SortedRangeSet large = SortedRangeSet.of(type, LongStream.range(0, 10_000)
                    .mapToObj(value -> intersectionValue(type, value * 4))
                    .toList());
            SortedRangeSet singleton = SortedRangeSet.of(type, intersectionValue(type, 20_000));
            SortedRangeSet overlapping = SortedRangeSet.of(type, LongStream.range(5_000, 15_000)
                    .mapToObj(value -> intersectionValue(type, value * 4 + (value == 5_000 ? 0 : 1)))
                    .toList());

            assertCompactResult(large.intersect(singleton), singleton);
            assertCompactResult(singleton.intersect(large), singleton);
            assertCompactResult(large.binarySearchIntersect(singleton), singleton);
            assertCompactResult(large.linearDiscreteSetIntersect(overlapping), singleton);
            assertCompactResult(large.linearSearchIntersect(overlapping), singleton);
        }
    }

    @Test
    public void testBinaryIntersectionGrowingResult()
    {
        SortedRangeSet points = SortedRangeSet.of(BIGINT, LongStream.range(0, 10_000).map(value -> value * 4).boxed().toList());
        SortedRangeSet ranges = SortedRangeSet.of(
                Range.lessThan(BIGINT, -1L),
                Range.equal(BIGINT, 4L),
                Range.range(BIGINT, 100L, false, 20_000L, true),
                Range.greaterThan(BIGINT, 30_000L));
        SortedRangeSet expected = SortedRangeSet.of(BIGINT, LongStream.range(0, 10_000)
                .map(value -> value * 4)
                .filter(value -> value == 4 || (value > 100 && value <= 20_000) || value > 30_000)
                .boxed()
                .toList());
        assertIntersect(points, ranges, expected);
    }

    @Test
    public void testUnionRetainedSize()
    {
        SortedRangeSet large = SortedRangeSet.of(BIGINT, LongStream.range(0, 10_000).map(value -> value * 4).boxed().toList());
        SortedRangeSet covering = SortedRangeSet.of(Range.range(BIGINT, -1L, true, 100_000L, true));

        assertCompactResult(large.union(covering), covering);
        assertCompactResult(covering.union(large), covering);
    }

    private static Object intersectionValue(Type type, long value)
    {
        if (type.equals(BIGINT)) {
            return value;
        }
        return utf8Slice("%08d".formatted(value));
    }

    private static void assertCompactResult(SortedRangeSet actual, SortedRangeSet expected)
    {
        assertThat(actual).isEqualTo(expected);
        // Allow representation overhead, but not backing arrays sized for the input sets.
        assertThat(actual.getRetainedSizeInBytes()).isLessThan(1024);
    }

    private void assertIntersect(SortedRangeSet first, SortedRangeSet second, SortedRangeSet result)
    {
        assertThat(first.intersect(second)).isEqualTo(result);
        assertThat(first.linearSearchIntersect(second)).isEqualTo(result);
        assertThat(first.binarySearchIntersect(second)).isEqualTo(result);
        assertThat(second.intersect(first)).isEqualTo(result);
        assertThat(second.linearSearchIntersect(first)).isEqualTo(result);
        assertThat(second.binarySearchIntersect(first)).isEqualTo(result);

        // force discrete set to be evaluated
        first.isDiscreteSet();
        second.isDiscreteSet();
        assertThat(first.getDiscreteSetMarker()).isNotEqualTo(UNKNOWN);
        assertThat(second.getDiscreteSetMarker()).isNotEqualTo(UNKNOWN);
        assertThat(first.intersect(second).isDiscreteSet()).isEqualTo(result.isDiscreteSet());
    }

    @Test
    public void testUnion()
    {
        assertUnion(SortedRangeSet.none(BIGINT), SortedRangeSet.none(BIGINT), SortedRangeSet.none(BIGINT));
        assertUnion(SortedRangeSet.all(BIGINT), SortedRangeSet.all(BIGINT), SortedRangeSet.all(BIGINT));
        assertUnion(SortedRangeSet.none(BIGINT), SortedRangeSet.all(BIGINT), SortedRangeSet.all(BIGINT));
        assertUnion(SortedRangeSet.none(BIGINT), SortedRangeSet.of(Range.equal(BIGINT, 2L)), SortedRangeSet.of(Range.equal(BIGINT, 2L)));

        assertUnion(
                SortedRangeSet.of(Range.equal(BIGINT, 1L), Range.equal(BIGINT, 2L)),
                SortedRangeSet.of(Range.equal(BIGINT, 2L), Range.equal(BIGINT, 3L)),
                SortedRangeSet.of(Range.equal(BIGINT, 1L), Range.equal(BIGINT, 2L), Range.equal(BIGINT, 3L)));

        assertUnion(SortedRangeSet.all(BIGINT), SortedRangeSet.of(Range.equal(BIGINT, 0L)), SortedRangeSet.all(BIGINT));

        assertUnion(
                SortedRangeSet.of(Range.range(BIGINT, 0L, true, 4L, false)),
                SortedRangeSet.of(Range.greaterThan(BIGINT, 3L)),
                SortedRangeSet.of(Range.greaterThanOrEqual(BIGINT, 0L)));

        assertUnion(
                SortedRangeSet.of(Range.greaterThanOrEqual(BIGINT, 0L)),
                SortedRangeSet.of(Range.lessThanOrEqual(BIGINT, 0L)),
                SortedRangeSet.of(Range.all(BIGINT)));

        assertUnion(
                SortedRangeSet.of(Range.greaterThan(BIGINT, 0L)),
                SortedRangeSet.of(Range.lessThan(BIGINT, 0L)),
                SortedRangeSet.of(BIGINT, 0L).complement());

        assertUnion(
                SortedRangeSet.of(Range.range(BIGINT, 0L, true, 10L, false)),
                SortedRangeSet.of(Range.equal(BIGINT, 9L)),
                SortedRangeSet.of(Range.range(BIGINT, 0L, true, 10L, false)));

        // two low-unbounded, first shorter
        assertUnion(
                SortedRangeSet.of(Range.lessThan(BIGINT, 5L)),
                SortedRangeSet.of(Range.lessThan(BIGINT, 10L)),
                SortedRangeSet.of(Range.lessThan(BIGINT, 10L)));
        assertUnion(
                SortedRangeSet.of(Range.lessThan(BIGINT, 10L)),
                SortedRangeSet.of(Range.lessThanOrEqual(BIGINT, 10L)),
                SortedRangeSet.of(Range.lessThanOrEqual(BIGINT, 10L)));

        // two low-unbounded, second shorter
        assertUnion(
                SortedRangeSet.of(Range.lessThan(BIGINT, 10L)),
                SortedRangeSet.of(Range.lessThan(BIGINT, 5L)),
                SortedRangeSet.of(Range.lessThan(BIGINT, 10L)));
        assertUnion(
                SortedRangeSet.of(Range.lessThanOrEqual(BIGINT, 10L)),
                SortedRangeSet.of(Range.lessThan(BIGINT, 10L)),
                SortedRangeSet.of(Range.lessThanOrEqual(BIGINT, 10L)));

        // two high-unbounded, first shorter
        assertUnion(
                SortedRangeSet.of(Range.greaterThan(BIGINT, 10L)),
                SortedRangeSet.of(Range.greaterThan(BIGINT, 5L)),
                SortedRangeSet.of(Range.greaterThan(BIGINT, 5L)));
        assertUnion(
                SortedRangeSet.of(Range.greaterThan(BIGINT, 10L)),
                SortedRangeSet.of(Range.greaterThanOrEqual(BIGINT, 10L)),
                SortedRangeSet.of(Range.greaterThanOrEqual(BIGINT, 10L)));

        // two high-unbounded, second shorter
        assertUnion(
                SortedRangeSet.of(Range.greaterThan(BIGINT, 5L)),
                SortedRangeSet.of(Range.greaterThan(BIGINT, 10L)),
                SortedRangeSet.of(Range.greaterThan(BIGINT, 5L)));
        assertUnion(
                SortedRangeSet.of(Range.greaterThanOrEqual(BIGINT, 10L)),
                SortedRangeSet.of(Range.greaterThan(BIGINT, 10L)),
                SortedRangeSet.of(Range.greaterThanOrEqual(BIGINT, 10L)));

        assertUnion(
                SortedRangeSet.of(Range.range(createVarcharType(25), utf8Slice("LARGE PLATED "), true, utf8Slice("LARGE PLATED!"), false)),
                SortedRangeSet.of(Range.equal(createVarcharType(25), utf8Slice("LARGE PLATED NICKEL"))),
                SortedRangeSet.of(Range.range(createVarcharType(25), utf8Slice("LARGE PLATED "), true, utf8Slice("LARGE PLATED!"), false)));
    }

    @Test
    public void testLinearDiscreteSetUnion()
    {
        SortedRangeSet result = SortedRangeSet.of(BIGINT, 1L, 2L, 3L, 10L, 20L, 30L)
                .linearDiscreteSetUnion(SortedRangeSet.of(BIGINT, 100L, 101L, 102L, 103L));
        assertThat(result).isEqualTo(SortedRangeSet.of(BIGINT, 1L, 2L, 3L, 10L, 20L, 30L, 100L, 101L, 102L, 103L));
        assertThat(result.isDiscreteSet()).isTrue();

        result = SortedRangeSet.of(BIGINT, 100L, 101L, 102L, 103L)
                .linearDiscreteSetUnion(SortedRangeSet.of(BIGINT, 1L, 2L, 3L, 10L, 20L, 30L));
        assertThat(result).isEqualTo(SortedRangeSet.of(BIGINT, 1L, 2L, 3L, 10L, 20L, 30L, 100L, 101L, 102L, 103L));
        assertThat(result.isDiscreteSet()).isTrue();

        result = SortedRangeSet.of(BIGINT, 1L, 3L, 5L, 7L, 9L)
                .linearDiscreteSetUnion(SortedRangeSet.of(BIGINT, 2L, 4L, 6L, 8L, 10L));
        assertThat(result).isEqualTo(SortedRangeSet.of(BIGINT, 1L, 2L, 3L, 4L, 5L, 6L, 7L, 8L, 9L, 10L));
        assertThat(result.isDiscreteSet()).isTrue();

        result = SortedRangeSet.of(BIGINT, 1L)
                .linearDiscreteSetUnion(SortedRangeSet.of(BIGINT, 2L, 4L, 6L, 8L, 10L));
        assertThat(result).isEqualTo(SortedRangeSet.of(BIGINT, 1L, 2L, 4L, 6L, 8L, 10L));
        assertThat(result.isDiscreteSet()).isTrue();

        result = SortedRangeSet.of(BIGINT, 1L, 3L, 5L, 7L, 9L)
                .linearDiscreteSetUnion(SortedRangeSet.of(BIGINT, 2L));
        assertThat(result).isEqualTo(SortedRangeSet.of(BIGINT, 1L, 2L, 3L, 5L, 7L, 9L));
        assertThat(result.isDiscreteSet()).isTrue();

        result = SortedRangeSet.of(BIGINT, 1L, 2L, 3L, 5L, 7L)
                .linearDiscreteSetUnion(SortedRangeSet.of(BIGINT, 2L, 3L, 5L));
        assertThat(result).isEqualTo(SortedRangeSet.of(BIGINT, 1L, 2L, 3L, 5L, 7L));
        assertThat(result.isDiscreteSet()).isTrue();

        result = SortedRangeSet.of(BIGINT, 1L, 2L, 10L, 11L, 20L, 21L)
                .linearDiscreteSetUnion(SortedRangeSet.of(BIGINT, 1L, 2L, 12L, 20L, 21L, 30L));
        assertThat(result).isEqualTo(SortedRangeSet.of(BIGINT, 1L, 2L, 10L, 11L, 12L, 20L, 21L, 30L));
        assertThat(result.isDiscreteSet()).isTrue();
    }

    @Test
    public void testUnionManyInterleavedDiscreteSets()
    {
        for (int setCount : List.of(2, 3, 5, 8, 20)) {
            List<ValueSet> sets = new ArrayList<>();
            for (int setIndex = 0; setIndex < setCount; setIndex++) {
                int offset = setIndex;
                sets.add(SortedRangeSet.of(BIGINT, LongStream.range(0, 50).map(index -> index * setCount + offset).boxed().toList()));
            }
            ValueSet result = sets.get(0).union(sets.subList(1, sets.size()));
            assertThat(result).isEqualTo(SortedRangeSet.of(BIGINT, LongStream.range(0, 50L * setCount).boxed().toList()));
            assertThat(result.isDiscreteSet()).isTrue();
        }
    }

    @Test
    public void testUnionManyOverlappingDiscreteSets()
    {
        ValueSet result = SortedRangeSet.of(BIGINT, 1L, 5L, 9L)
                .union(List.of(
                        SortedRangeSet.of(BIGINT, 5L, 7L),
                        SortedRangeSet.of(BIGINT, 5L, 9L, 11L),
                        SortedRangeSet.of(BIGINT, 1L)));
        assertThat(result).isEqualTo(SortedRangeSet.of(BIGINT, 1L, 5L, 7L, 9L, 11L));
        assertThat(result.isDiscreteSet()).isTrue();

        result = SortedRangeSet.of(BIGINT, LongStream.rangeClosed(1, 10).boxed().toList())
                .union(List.of(
                        SortedRangeSet.of(BIGINT, LongStream.rangeClosed(11, 20).boxed().toList()),
                        SortedRangeSet.of(BIGINT, LongStream.rangeClosed(5, 15).boxed().toList()),
                        SortedRangeSet.of(BIGINT, LongStream.rangeClosed(30, 40).boxed().toList())));
        assertThat(result).isEqualTo(SortedRangeSet.of(BIGINT, LongStream.concat(LongStream.rangeClosed(1, 20), LongStream.rangeClosed(30, 40)).boxed().toList()));
        assertThat(result.isDiscreteSet()).isTrue();
    }

    @Test
    public void testUnionManyIdenticalDiscreteSets()
    {
        SortedRangeSet set = SortedRangeSet.of(BIGINT, 1L, 2L, 3L);
        ValueSet result = set.union(List.of(set, set, set));
        assertThat(result).isEqualTo(set);
        assertThat(result.isDiscreteSet()).isTrue();
    }

    @Test
    public void testUnionManyDiscreteSetsRandomized()
    {
        Random random = new Random(42);
        for (int iteration = 0; iteration < 200; iteration++) {
            int setCount = 2 + random.nextInt(10);
            List<ValueSet> sets = new ArrayList<>();
            SortedSet<Long> expected = new TreeSet<>();
            for (int setIndex = 0; setIndex < setCount; setIndex++) {
                SortedSet<Long> values = new TreeSet<>();
                int valueCount = 1 + random.nextInt(50);
                for (int valueIndex = 0; valueIndex < valueCount; valueIndex++) {
                    values.add((long) random.nextInt(100));
                }
                expected.addAll(values);
                sets.add(SortedRangeSet.of(BIGINT, List.copyOf(values)));
            }
            ValueSet result = sets.get(0).union(sets.subList(1, sets.size()));
            assertThat(result).isEqualTo(SortedRangeSet.of(BIGINT, List.copyOf(expected)));
            assertThat(result.isDiscreteSet()).isTrue();
        }
    }

    @Test
    public void testUnionManyDiscreteSetsWithPreviousUnion()
    {
        ValueSet previousUnion = SortedRangeSet.of(BIGINT, 2L, 6L).union(List.of(SortedRangeSet.of(BIGINT, 4L)));
        ValueSet result = previousUnion.union(List.of(SortedRangeSet.of(BIGINT, 1L, 3L, 4L), previousUnion, SortedRangeSet.of(BIGINT, 7L)));
        assertThat(result).isEqualTo(SortedRangeSet.of(BIGINT, 1L, 2L, 3L, 4L, 6L, 7L));
        assertThat(result.isDiscreteSet()).isTrue();
    }

    @Test
    public void testUnionManyVarcharDiscreteSets()
            throws Exception
    {
        SortedRangeSet compact = SortedRangeSet.of(VARCHAR, utf8Slice("a"), utf8Slice("c"));
        assertThat(compact.getSortedRanges()).isInstanceOf(DictionaryBlock.class);

        JsonMapper mapper = createJsonMapper();
        ObjectNode json = mapper.valueToTree(compact);
        json.put("discreteSetMarker", "UNKNOWN");
        SortedRangeSet pairForm = mapper.treeToValue(json, SortedRangeSet.class);
        assertThat(pairForm.isDiscreteSet()).isTrue();

        ValueSet result = pairForm.union(List.of(SortedRangeSet.of(VARCHAR, utf8Slice("b")), SortedRangeSet.of(VARCHAR, utf8Slice("c"), utf8Slice("d"))));
        assertThat(result).isEqualTo(SortedRangeSet.of(VARCHAR, utf8Slice("a"), utf8Slice("b"), utf8Slice("c"), utf8Slice("d")));
        assertThat(result.isDiscreteSet()).isTrue();
    }

    @Test
    public void testUnionManyRunLengthEncodedDiscreteSets()
            throws Exception
    {
        JsonMapper mapper = createJsonMapper();
        ObjectNode json = mapper.valueToTree(SortedRangeSet.of(BIGINT, 7L));
        json.set("sortedRanges", mapper.valueToTree(RunLengthEncodedBlock.create(BIGINT, 7L, 2)));
        json.put("discreteSetMarker", "UNKNOWN");
        SortedRangeSet runLengthEncoded = mapper.treeToValue(json, SortedRangeSet.class);
        assertThat(runLengthEncoded.getSortedRanges()).isInstanceOf(RunLengthEncodedBlock.class);
        assertThat(runLengthEncoded.isDiscreteSet()).isTrue();

        ValueSet result = runLengthEncoded.union(List.of(SortedRangeSet.of(BIGINT, 5L, 9L), runLengthEncoded));
        assertThat(result).isEqualTo(SortedRangeSet.of(BIGINT, 5L, 7L, 9L));
        assertThat(result.isDiscreteSet()).isTrue();
    }

    @Test
    public void testUnionManyDoubleDiscreteSets()
    {
        ValueSet result = ValueSet.of(DOUBLE, 1.0, Double.NaN)
                .union(List.of(ValueSet.of(DOUBLE, -0.0, 2.0), ValueSet.of(DOUBLE, 0.0)));
        assertThat(result).isEqualTo(ValueSet.of(DOUBLE, 0.0, 1.0, 2.0, Double.NaN));
        assertThat(result.containsValue(-0.0)).isTrue();
        assertThat(result.containsValue(Double.NaN)).isTrue();
        assertThat(result.isDiscreteSet()).isTrue();
    }

    @Test
    public void testUnionManyArrayDiscreteSets()
    {
        ArrayType arrayType = new ArrayType(BIGINT);
        ValueSet result = SortedRangeSet.of(arrayType, bigintArray(1, 2), bigintArray(3))
                .union(List.of(SortedRangeSet.of(arrayType, bigintArray(1), bigintArray(3)), SortedRangeSet.of(arrayType, bigintArray(1, 2), bigintArray(2))));
        assertThat(result).isEqualTo(SortedRangeSet.of(arrayType, bigintArray(1), bigintArray(1, 2), bigintArray(2), bigintArray(3)));
        assertThat(result.isDiscreteSet()).isTrue();
    }

    private static Block bigintArray(long... values)
    {
        BlockBuilder blockBuilder = BIGINT.createBlockBuilder(null, values.length);
        for (long value : values) {
            BIGINT.writeLong(blockBuilder, value);
        }
        return blockBuilder.build();
    }

    @Test
    public void testUnionManyWithEmptyAndAllSets()
    {
        ValueSet result = SortedRangeSet.none(BIGINT)
                .union(List.of(SortedRangeSet.none(BIGINT), SortedRangeSet.of(BIGINT, 2L), SortedRangeSet.none(BIGINT), SortedRangeSet.of(BIGINT, 1L, 3L)));
        assertThat(result).isEqualTo(SortedRangeSet.of(BIGINT, 1L, 2L, 3L));
        assertThat(result.isDiscreteSet()).isTrue();

        result = SortedRangeSet.none(VARCHAR)
                .union(List.of(
                        SortedRangeSet.of(VARCHAR, utf8Slice("b"), utf8Slice("d")),
                        SortedRangeSet.none(VARCHAR),
                        SortedRangeSet.of(VARCHAR, utf8Slice("a"), utf8Slice("b"), utf8Slice("c"))));
        assertThat(result).isEqualTo(SortedRangeSet.of(VARCHAR, utf8Slice("a"), utf8Slice("b"), utf8Slice("c"), utf8Slice("d")));
        assertThat(result.isDiscreteSet()).isTrue();

        assertThat(SortedRangeSet.none(BIGINT).union(List.of(SortedRangeSet.none(BIGINT), SortedRangeSet.none(BIGINT))).isNone()).isTrue();

        SortedRangeSet single = SortedRangeSet.of(BIGINT, 1L, 2L);
        assertThat(SortedRangeSet.none(BIGINT).union(List.of(SortedRangeSet.none(BIGINT), single))).isSameAs(single);
        assertThat(single.union(List.of(SortedRangeSet.none(BIGINT)))).isSameAs(single);

        assertThat(SortedRangeSet.of(BIGINT, 1L).union(List.of(SortedRangeSet.of(BIGINT, 2L), SortedRangeSet.all(BIGINT)))).isEqualTo(SortedRangeSet.all(BIGINT));
    }

    @Test
    public void testUnionManyMixedSets()
    {
        ValueSet result = SortedRangeSet.of(BIGINT, 1L, 5L)
                .union(List.of(
                        SortedRangeSet.of(Range.range(BIGINT, 2L, true, 3L, true)),
                        SortedRangeSet.of(BIGINT, 4L, 6L),
                        SortedRangeSet.of(Range.greaterThan(BIGINT, 10L))));
        assertThat(result).isEqualTo(SortedRangeSet.of(
                Range.equal(BIGINT, 1L),
                Range.range(BIGINT, 2L, true, 3L, true),
                Range.equal(BIGINT, 4L),
                Range.equal(BIGINT, 5L),
                Range.equal(BIGINT, 6L),
                Range.greaterThan(BIGINT, 10L)));
        assertThat(result.isDiscreteSet()).isFalse();
    }

    @Test
    public void testUnionManyWithNonDiscreteFirstSet()
    {
        ValueSet result = SortedRangeSet.of(Range.range(BIGINT, 1L, true, 3L, true))
                .union(List.of(SortedRangeSet.of(BIGINT, 5L), SortedRangeSet.of(BIGINT, 2L, 7L)));
        assertThat(result).isEqualTo(SortedRangeSet.of(Range.range(BIGINT, 1L, true, 3L, true), Range.equal(BIGINT, 5L), Range.equal(BIGINT, 7L)));
        assertThat(result.isDiscreteSet()).isFalse();
    }

    @Test
    public void testUnionManyWithUnboundedSet()
    {
        ValueSet result = SortedRangeSet.of(BIGINT, 1L, 5L)
                .union(List.of(SortedRangeSet.of(Range.lessThan(BIGINT, 0L)), SortedRangeSet.of(BIGINT, 3L)));
        assertThat(result).isEqualTo(SortedRangeSet.of(Range.lessThan(BIGINT, 0L), Range.equal(BIGINT, 1L), Range.equal(BIGINT, 3L), Range.equal(BIGINT, 5L)));
        assertThat(result.isDiscreteSet()).isFalse();
    }

    @Test
    public void testSubtract()
    {
        assertThat(SortedRangeSet.all(BIGINT).subtract(SortedRangeSet.all(BIGINT))).isEqualTo(SortedRangeSet.none(BIGINT));
        assertThat(SortedRangeSet.all(BIGINT).subtract(SortedRangeSet.none(BIGINT))).isEqualTo(SortedRangeSet.all(BIGINT));
        assertThat(SortedRangeSet.all(BIGINT).subtract(SortedRangeSet.of(BIGINT, 0L))).isEqualTo(SortedRangeSet.of(BIGINT, 0L).complement());
        assertThat(SortedRangeSet.all(BIGINT).subtract(SortedRangeSet.of(Range.equal(BIGINT, 0L), Range.equal(BIGINT, 1L)))).isEqualTo(SortedRangeSet.of(Range.equal(BIGINT, 0L), Range.equal(BIGINT, 1L)).complement());
        assertThat(SortedRangeSet.all(BIGINT).subtract(SortedRangeSet.of(Range.greaterThan(BIGINT, 0L)))).isEqualTo(SortedRangeSet.of(Range.lessThanOrEqual(BIGINT, 0L)));

        assertThat(SortedRangeSet.none(BIGINT).subtract(SortedRangeSet.all(BIGINT))).isEqualTo(SortedRangeSet.none(BIGINT));
        assertThat(SortedRangeSet.none(BIGINT).subtract(SortedRangeSet.none(BIGINT))).isEqualTo(SortedRangeSet.none(BIGINT));
        assertThat(SortedRangeSet.none(BIGINT).subtract(SortedRangeSet.of(BIGINT, 0L))).isEqualTo(SortedRangeSet.none(BIGINT));
        assertThat(SortedRangeSet.none(BIGINT).subtract(SortedRangeSet.of(Range.equal(BIGINT, 0L), Range.equal(BIGINT, 1L)))).isEqualTo(SortedRangeSet.none(BIGINT));
        assertThat(SortedRangeSet.none(BIGINT).subtract(SortedRangeSet.of(Range.greaterThan(BIGINT, 0L)))).isEqualTo(SortedRangeSet.none(BIGINT));

        assertThat(SortedRangeSet.of(BIGINT, 0L).subtract(SortedRangeSet.all(BIGINT))).isEqualTo(SortedRangeSet.none(BIGINT));
        assertThat(SortedRangeSet.of(BIGINT, 0L).subtract(SortedRangeSet.none(BIGINT))).isEqualTo(SortedRangeSet.of(BIGINT, 0L));
        assertThat(SortedRangeSet.of(BIGINT, 0L).subtract(SortedRangeSet.of(BIGINT, 0L))).isEqualTo(SortedRangeSet.none(BIGINT));
        assertThat(SortedRangeSet.of(BIGINT, 0L).subtract(SortedRangeSet.of(Range.equal(BIGINT, 0L), Range.equal(BIGINT, 1L)))).isEqualTo(SortedRangeSet.none(BIGINT));
        assertThat(SortedRangeSet.of(BIGINT, 0L).subtract(SortedRangeSet.of(Range.greaterThan(BIGINT, 0L)))).isEqualTo(SortedRangeSet.of(BIGINT, 0L));

        assertThat(SortedRangeSet.of(Range.equal(BIGINT, 0L), Range.equal(BIGINT, 1L)).subtract(SortedRangeSet.all(BIGINT))).isEqualTo(SortedRangeSet.none(BIGINT));
        assertThat(SortedRangeSet.of(Range.equal(BIGINT, 0L), Range.equal(BIGINT, 1L)).subtract(SortedRangeSet.none(BIGINT))).isEqualTo(SortedRangeSet.of(Range.equal(BIGINT, 0L), Range.equal(BIGINT, 1L)));
        assertThat(SortedRangeSet.of(Range.equal(BIGINT, 0L), Range.equal(BIGINT, 1L)).subtract(SortedRangeSet.of(BIGINT, 0L))).isEqualTo(SortedRangeSet.of(BIGINT, 1L));
        assertThat(SortedRangeSet.of(Range.equal(BIGINT, 0L), Range.equal(BIGINT, 1L)).subtract(SortedRangeSet.of(Range.equal(BIGINT, 0L), Range.equal(BIGINT, 1L)))).isEqualTo(SortedRangeSet.none(BIGINT));
        assertThat(SortedRangeSet.of(Range.equal(BIGINT, 0L), Range.equal(BIGINT, 1L)).subtract(SortedRangeSet.of(Range.greaterThan(BIGINT, 0L)))).isEqualTo(SortedRangeSet.of(Range.equal(BIGINT, 0L)));

        assertThat(SortedRangeSet.of(Range.greaterThan(BIGINT, 0L)).subtract(SortedRangeSet.all(BIGINT))).isEqualTo(SortedRangeSet.none(BIGINT));
        assertThat(SortedRangeSet.of(Range.greaterThan(BIGINT, 0L)).subtract(SortedRangeSet.none(BIGINT))).isEqualTo(SortedRangeSet.of(Range.greaterThan(BIGINT, 0L)));
        assertThat(SortedRangeSet.of(Range.greaterThan(BIGINT, 0L)).subtract(SortedRangeSet.of(BIGINT, 0L))).isEqualTo(SortedRangeSet.of(Range.greaterThan(BIGINT, 0L)));
        assertThat(SortedRangeSet.of(Range.greaterThan(BIGINT, 0L)).subtract(SortedRangeSet.of(Range.equal(BIGINT, 0L), Range.equal(BIGINT, 1L)))).isEqualTo(SortedRangeSet.of(Range.range(BIGINT, 0L, false, 1L, false), Range.greaterThan(BIGINT, 1L)));
        assertThat(SortedRangeSet.of(Range.greaterThan(BIGINT, 0L)).subtract(SortedRangeSet.of(Range.greaterThan(BIGINT, 0L)))).isEqualTo(SortedRangeSet.none(BIGINT));
    }

    @Test
    public void testSubtractBoundariesAndFastPaths()
            throws Exception
    {
        // Reuse operand on no-op and disjoint subtractions
        SortedRangeSet points = SortedRangeSet.of(BIGINT, 10L, 20L, 30L);
        assertThat(points.subtract(SortedRangeSet.none(BIGINT))).isSameAs(points);
        assertThat(points.subtract(SortedRangeSet.of(BIGINT, 1L, 5L))).isSameAs(points);
        assertThat(points.subtract(SortedRangeSet.of(BIGINT, 40L, 50L))).isSameAs(points);
        assertThat(points.subtract(SortedRangeSet.of(BIGINT, 15L, 25L))).isSameAs(points);
        assertThat(points.subtract(points)).isEqualTo(SortedRangeSet.none(BIGINT));

        // Open/closed boundary splits producing single values and discrete marker transitions
        SortedRangeSet closed = SortedRangeSet.of(Range.range(BIGINT, 1L, true, 5L, true));
        SortedRangeSet openInterior = SortedRangeSet.of(Range.range(BIGINT, 1L, false, 5L, false));
        ValueSet boundaryPoints = closed.subtract(openInterior);
        assertThat(boundaryPoints).isEqualTo(SortedRangeSet.of(BIGINT, 1L, 5L));
        assertThat(boundaryPoints.isDiscreteSet()).isTrue();

        // Long.MIN_VALUE and Long.MAX_VALUE extremes
        SortedRangeSet extremes = SortedRangeSet.of(BIGINT, Long.MIN_VALUE, -1L, 0L, 1L, Long.MAX_VALUE);
        SortedRangeSet minMaxOnly = SortedRangeSet.of(BIGINT, Long.MIN_VALUE, Long.MAX_VALUE);
        assertSubtractMatchesOracle(extremes, minMaxOnly);
        assertSubtractMatchesOracle(minMaxOnly, extremes);
        assertSubtractMatchesOracle(SortedRangeSet.of(Range.range(BIGINT, Long.MIN_VALUE, true, Long.MAX_VALUE, true)), minMaxOnly);
        assertSubtractMatchesOracle(SortedRangeSet.of(Range.lessThanOrEqual(BIGINT, Long.MIN_VALUE)), SortedRangeSet.of(BIGINT, Long.MIN_VALUE));
        assertSubtractMatchesOracle(SortedRangeSet.of(Range.greaterThanOrEqual(BIGINT, Long.MAX_VALUE)), SortedRangeSet.of(BIGINT, Long.MAX_VALUE));

        // Asymmetric discrete-minus-discrete (small - large and large - small) and equal-size linear
        SortedRangeSet largeDiscrete = SortedRangeSet.of(BIGINT, LongStream.range(0, 2_000).map(i -> i * 2).boxed().toList());
        SortedRangeSet smallDiscrete = SortedRangeSet.of(BIGINT, 0L, 1L, 200L, 201L, 3_998L, 4_000L);
        SortedRangeSet overlappingDiscrete = SortedRangeSet.of(BIGINT, LongStream.range(0, 2_000).map(i -> i * 2 + (i % 2)).boxed().toList());
        assertSubtractMatchesOracle(smallDiscrete, largeDiscrete);
        assertSubtractMatchesOracle(largeDiscrete, smallDiscrete);
        assertSubtractMatchesOracle(largeDiscrete, overlappingDiscrete);
        assertSubtractMatchesOracle(SortedRangeSet.of(BIGINT, 0L, 200L, 3_998L), largeDiscrete);

        // Asymmetric discrete-minus-ranges and ranges-minus-discrete
        SortedRangeSet smallRanges = SortedRangeSet.of(
                Range.lessThan(BIGINT, 10L),
                Range.range(BIGINT, 100L, false, 200L, true),
                Range.range(BIGINT, 300L, true, 300L, true),
                Range.greaterThanOrEqual(BIGINT, 3_990L));
        SortedRangeSet manyRanges = SortedRangeSet.copyOf(BIGINT, LongStream.range(0, 500)
                .mapToObj(i -> Range.range(BIGINT, i * 8, i % 2 == 0, i * 8 + 4, i % 3 == 0))
                .toList());
        assertSubtractMatchesOracle(smallDiscrete, manyRanges);
        assertSubtractMatchesOracle(largeDiscrete, smallRanges);
        assertSubtractMatchesOracle(largeDiscrete, manyRanges);
        assertSubtractMatchesOracle(manyRanges, smallDiscrete);
        assertSubtractMatchesOracle(smallRanges, largeDiscrete);
        assertSubtractMatchesOracle(manyRanges, smallRanges);
        assertSubtractMatchesOracle(smallRanges, manyRanges);

        // Non-compact (pair-form) discrete sets
        JsonMapper mapper = createJsonMapper();
        SortedRangeSet varcharCompact = SortedRangeSet.of(VARCHAR, utf8Slice("a"), utf8Slice("c"), utf8Slice("e"));
        ObjectNode pairJson = mapper.valueToTree(varcharCompact);
        pairJson.put("discreteSetMarker", "UNKNOWN");
        SortedRangeSet varcharPair = mapper.treeToValue(pairJson, SortedRangeSet.class);
        assertThat(varcharPair.isDiscreteSet()).isTrue();
        assertSubtractMatchesOracle(varcharPair, SortedRangeSet.of(VARCHAR, utf8Slice("c"), utf8Slice("f")));
        assertSubtractMatchesOracle(SortedRangeSet.of(VARCHAR, utf8Slice("a"), utf8Slice("b"), utf8Slice("c")), varcharPair);

        // ArrayType (generic Block comparator, non-long / non-slice)
        ArrayType arrayType = new ArrayType(BIGINT);
        SortedRangeSet arrayLeft = SortedRangeSet.of(arrayType, bigintArray(1), bigintArray(1, 2), bigintArray(2), bigintArray(3));
        SortedRangeSet arrayRight = SortedRangeSet.of(arrayType, bigintArray(1, 2), bigintArray(3), bigintArray(4));
        assertSubtractMatchesOracle(arrayLeft, arrayRight);
    }

    @Test
    public void testSubtractRetainedSize()
    {
        for (Type type : List.of(BIGINT, VARCHAR)) {
            SortedRangeSet large = SortedRangeSet.of(type, LongStream.range(0, 10_000)
                    .mapToObj(value -> intersectionValue(type, value * 4))
                    .toList());
            SortedRangeSet almostAll = SortedRangeSet.of(type, LongStream.range(1, 10_000)
                    .mapToObj(value -> intersectionValue(type, value * 4))
                    .toList());
            SortedRangeSet expected = SortedRangeSet.of(type, intersectionValue(type, 0));

            assertCompactResult(large.subtractRanges(almostAll), expected);
            assertCompactResult(large.linearDiscreteSetSubtract(almostAll), expected);

            // Small-minus-large reaches binary-search subtraction through dispatch and compacts from 150 down to 1
            SortedRangeSet small = SortedRangeSet.of(type, LongStream.range(0, 150)
                    .mapToObj(value -> intersectionValue(type, value * 4))
                    .toList());
            assertCompactResult(small.subtractRanges(almostAll), expected);
            assertCompactResult(small.binarySearchDiscreteSetSubtract(almostAll), expected);

            SortedRangeSet largeRanges = SortedRangeSet.copyOf(type, LongStream.range(0, 10_000)
                    .mapToObj(value -> Range.range(type, intersectionValue(type, value * 4), true, intersectionValue(type, value * 4 + 2), true))
                    .toList());
            SortedRangeSet almostAllRanges = SortedRangeSet.copyOf(type, LongStream.range(1, 10_000)
                    .mapToObj(value -> Range.range(type, intersectionValue(type, value * 4), true, intersectionValue(type, value * 4 + 2), true))
                    .toList());
            SortedRangeSet expectedRange = SortedRangeSet.of(Range.range(type, intersectionValue(type, 0), true, intersectionValue(type, 2), true));
            assertCompactResult(largeRanges.subtractRanges(almostAllRanges), expectedRange);
            assertCompactResult(largeRanges.rangeSetSubtract(almostAllRanges), expectedRange);
        }
    }

    @Test
    public void testSubtractRandomizedParity()
    {
        Random random = new Random(12345);
        for (int iteration = 0; iteration < 300; iteration++) {
            SortedRangeSet leftBigint = randomBigintRangeSet(random);
            SortedRangeSet rightBigint = randomBigintRangeSet(random);
            assertSubtractMatchesOracle(leftBigint, rightBigint, "bigint iteration %d: %s - %s".formatted(iteration, leftBigint, rightBigint));

            SortedRangeSet leftVarchar = randomVarcharRangeSet(random);
            SortedRangeSet rightVarchar = randomVarcharRangeSet(random);
            assertSubtractMatchesOracle(leftVarchar, rightVarchar, "varchar iteration %d: %s - %s".formatted(iteration, leftVarchar, rightVarchar));

            SortedRangeSet leftDouble = randomDoubleRangeSet(random);
            SortedRangeSet rightDouble = randomDoubleRangeSet(random);
            assertSubtractMatchesOracle(leftDouble, rightDouble, "double iteration %d: %s - %s".formatted(iteration, leftDouble, rightDouble));
        }
    }

    @Test
    public void testIntersectRanges()
    {
        // Unbounded single-point exclusions
        List<SortedRangeSet> notEquals = LongStream.range(0, 200)
                .mapToObj(i -> SortedRangeSet.of(Range.lessThan(BIGINT, i), Range.greaterThan(BIGINT, i)))
                .toList();
        SortedRangeSet expected = SortedRangeSet.of(BIGINT, LongStream.range(0, 200).boxed().toList()).complement();
        assertThat(SortedRangeSet.intersectRanges(notEquals)).isEqualTo(expected);

        // Mixed single-range bounds + single-point exclusions + bounded gaps + general multi-range sets
        List<SortedRangeSet> mixed = List.of(
                SortedRangeSet.of(Range.greaterThanOrEqual(BIGINT, 4L)),
                SortedRangeSet.of(Range.lessThanOrEqual(BIGINT, 20L)),
                SortedRangeSet.of(Range.lessThan(BIGINT, 5L), Range.greaterThan(BIGINT, 5L)),
                SortedRangeSet.of(Range.range(BIGINT, 2L, true, 10L, false), Range.range(BIGINT, 10L, false, 18L, true)),
                SortedRangeSet.of(Range.lessThan(BIGINT, 7L), Range.greaterThan(BIGINT, 9L)),
                SortedRangeSet.of(Range.range(BIGINT, 3L, true, 15L, true), Range.range(BIGINT, 17L, true, 25L, true)));
        SortedRangeSet expectedMixed = SortedRangeSet.of(
                Range.range(BIGINT, 4L, true, 5L, false),
                Range.range(BIGINT, 5L, false, 7L, false),
                Range.range(BIGINT, 9L, false, 10L, false),
                Range.range(BIGINT, 10L, false, 15L, true),
                Range.range(BIGINT, 17L, true, 18L, true));
        SortedRangeSet sequential = mixed.getFirst();
        for (int i = 1; i < mixed.size(); i++) {
            sequential = sequential.intersect(mixed.get(i));
        }
        assertThat(SortedRangeSet.intersectRanges(mixed))
                .isEqualTo(expectedMixed)
                .isEqualTo(sequential);

        // Discrete set mixed with exclusions and multi-range sets
        List<SortedRangeSet> withDiscrete = List.of(
                SortedRangeSet.of(BIGINT, 1L, 2L, 3L, 5L, 8L, 10L),
                SortedRangeSet.of(Range.lessThan(BIGINT, 2L), Range.greaterThan(BIGINT, 2L)),
                SortedRangeSet.of(Range.lessThan(BIGINT, 8L), Range.greaterThan(BIGINT, 8L)),
                SortedRangeSet.of(Range.range(BIGINT, 1L, true, 4L, true), Range.range(BIGINT, 6L, true, 12L, true)));
        assertThat(SortedRangeSet.intersectRanges(withDiscrete)).isEqualTo(SortedRangeSet.of(BIGINT, 1L, 3L, 10L));

        // Large discrete set combined with multiple NOT BETWEENs: no-op preserves input identity, and removing points matches sequential
        SortedRangeSet largeDiscrete = SortedRangeSet.of(BIGINT, LongStream.range(0, 200).map(i -> i * 10).boxed().toList());
        SortedRangeSet nonMatchingNotBetween = SortedRangeSet.of(Range.lessThan(BIGINT, 251L), Range.greaterThan(BIGINT, 259L));
        assertThat(largeDiscrete.intersect(nonMatchingNotBetween)).isSameAs(largeDiscrete);

        List<SortedRangeSet> discreteWithNotBetweens = List.of(
                largeDiscrete,
                SortedRangeSet.of(Range.lessThan(BIGINT, 50L), Range.greaterThan(BIGINT, 80L)),
                SortedRangeSet.of(Range.lessThan(BIGINT, 500L), Range.greaterThan(BIGINT, 550L)),
                SortedRangeSet.of(Range.lessThan(BIGINT, 1_500L), Range.greaterThan(BIGINT, 1_530L)));
        SortedRangeSet expectedDiscrete = discreteWithNotBetweens.getFirst();
        for (int i = 1; i < discreteWithNotBetweens.size(); i++) {
            expectedDiscrete = expectedDiscrete.intersect(discreteWithNotBetweens.get(i));
        }
        assertThat(SortedRangeSet.intersectRanges(discreteWithNotBetweens)).isEqualTo(expectedDiscrete);
    }

    private static void assertSubtractMatchesOracle(SortedRangeSet left, SortedRangeSet right)
    {
        assertSubtractMatchesOracle(left, right, "%s - %s".formatted(left, right));
    }

    private static void assertSubtractMatchesOracle(SortedRangeSet left, SortedRangeSet right, String description)
    {
        SortedRangeSet expected = left.intersect(right.complement());
        SortedRangeSet actual = left.subtractRanges(right);
        assertThat(actual).as(description).isEqualTo(expected);
        assertThat(actual.hashCode()).as(description).isEqualTo(expected.hashCode());
        assertThat(actual.isDiscreteSet()).as(description).isEqualTo(expected.isDiscreteSet());

        // Also test after forcing discrete markers to be evaluated
        left.isDiscreteSet();
        right.isDiscreteSet();
        SortedRangeSet actualEvaluated = left.subtractRanges(right);
        assertThat(actualEvaluated).as(description).isEqualTo(expected);
        assertThat(actualEvaluated.isDiscreteSet()).as(description).isEqualTo(expected.isDiscreteSet());

        if (left.isDiscreteSet() && right.isDiscreteSet()) {
            assertThat(left.linearDiscreteSetSubtract(right)).as(description).isEqualTo(expected);
            assertThat(left.binarySearchDiscreteSetSubtract(right)).as(description).isEqualTo(expected);
        }
        if (left.getDiscreteSetMarker() != DISCRETE && !left.isNone() && !right.isNone()) {
            assertThat(left.rangeSetSubtract(right)).as(description).isEqualTo(expected);
        }
    }

    private static SortedRangeSet randomBigintRangeSet(Random random)
    {
        int kind = random.nextInt(5);
        if (kind == 0) {
            return SortedRangeSet.none(BIGINT);
        }
        if (kind == 1) {
            return SortedRangeSet.all(BIGINT);
        }
        if (kind == 2) {
            int count = 1 + random.nextInt(15);
            List<Long> values = new ArrayList<>(count);
            for (int i = 0; i < count; i++) {
                values.add((long) (random.nextInt(41) - 20));
            }
            return SortedRangeSet.of(BIGINT, values);
        }
        int rangeCount = 1 + random.nextInt(6);
        List<Range> ranges = new ArrayList<>(rangeCount);
        for (int i = 0; i < rangeCount; i++) {
            int rangeKind = random.nextInt(6);
            long first = random.nextInt(41) - 20L;
            long second = random.nextInt(41) - 20L;
            long low = min(first, second);
            long high = max(first, second);
            if (rangeKind == 0) {
                ranges.add(random.nextBoolean() ? Range.lessThan(BIGINT, low) : Range.lessThanOrEqual(BIGINT, low));
            }
            else if (rangeKind == 1) {
                ranges.add(random.nextBoolean() ? Range.greaterThan(BIGINT, low) : Range.greaterThanOrEqual(BIGINT, low));
            }
            else if (rangeKind == 2 || low == high) {
                ranges.add(Range.equal(BIGINT, low));
            }
            else {
                ranges.add(Range.range(BIGINT, low, random.nextBoolean(), high, random.nextBoolean()));
            }
        }
        return SortedRangeSet.copyOf(BIGINT, ranges);
    }

    private static SortedRangeSet randomVarcharRangeSet(Random random)
    {
        int kind = random.nextInt(4);
        if (kind == 0) {
            return SortedRangeSet.none(VARCHAR);
        }
        if (kind == 1) {
            int count = 1 + random.nextInt(12);
            List<Slice> values = new ArrayList<>(count);
            for (int i = 0; i < count; i++) {
                values.add(utf8Slice("v%02d".formatted(random.nextInt(25))));
            }
            return SortedRangeSet.of(VARCHAR, values);
        }
        int rangeCount = 1 + random.nextInt(5);
        List<Range> ranges = new ArrayList<>(rangeCount);
        for (int i = 0; i < rangeCount; i++) {
            int first = random.nextInt(25);
            int second = random.nextInt(25);
            int low = min(first, second);
            int high = max(first, second);
            Slice lowValue = utf8Slice("v%02d".formatted(low));
            Slice highValue = utf8Slice("v%02d".formatted(high));
            if (low == high) {
                ranges.add(Range.equal(VARCHAR, lowValue));
            }
            else if (random.nextInt(5) == 0) {
                ranges.add(Range.lessThan(VARCHAR, lowValue));
            }
            else if (random.nextInt(5) == 0) {
                ranges.add(Range.greaterThan(VARCHAR, highValue));
            }
            else {
                ranges.add(Range.range(VARCHAR, lowValue, random.nextBoolean(), highValue, random.nextBoolean()));
            }
        }
        return SortedRangeSet.copyOf(VARCHAR, ranges);
    }

    private static SortedRangeSet randomDoubleRangeSet(Random random)
    {
        double[] pool = {Double.NEGATIVE_INFINITY, -10.0, -1.0, -0.0, 0.0, 1.0, 2.5, 10.0, Double.POSITIVE_INFINITY};
        int kind = random.nextInt(4);
        if (kind == 0) {
            return SortedRangeSet.none(DOUBLE);
        }
        if (kind == 1) {
            int count = 1 + random.nextInt(8);
            List<Double> values = new ArrayList<>(count);
            for (int i = 0; i < count; i++) {
                values.add(pool[random.nextInt(pool.length)]);
            }
            return SortedRangeSet.of(DOUBLE, values);
        }
        int rangeCount = 1 + random.nextInt(4);
        List<Range> ranges = new ArrayList<>(rangeCount);
        for (int i = 0; i < rangeCount; i++) {
            double first = pool[random.nextInt(pool.length)];
            double second = pool[random.nextInt(pool.length)];
            // Keep original order when two doubles compare equal so signed zero is preserved
            double low = first <= second ? first : second;
            double high = first <= second ? second : first;
            if (low == high) {
                ranges.add(Range.equal(DOUBLE, low));
            }
            else {
                ranges.add(Range.range(DOUBLE, low, random.nextBoolean(), high, random.nextBoolean()));
            }
        }
        return SortedRangeSet.copyOf(DOUBLE, ranges);
    }

    @Test
    public void testJsonSerialization()
    {
        assertJsonRoundTrip(SortedRangeSet.all(BIGINT));
        assertJsonRoundTrip(SortedRangeSet.none(DOUBLE));
        assertJsonRoundTrip(SortedRangeSet.of(VARCHAR, utf8Slice("abc")));
        assertJsonRoundTrip(SortedRangeSet.of(Range.equal(BOOLEAN, true), Range.equal(BOOLEAN, false)));
        assertJsonRoundTrip(SortedRangeSet.of(Range.lessThan(BIGINT, 0L), Range.greaterThanOrEqual(BIGINT, 10L)));
    }

    @Test
    public void testJsonSerializationOfMixedInclusiveMarkers()
            throws Exception
    {
        List<Range> mixedBounds = new ArrayList<>();
        for (long low = 0; low < 100; low += 4) {
            mixedBounds.add(Range.range(BIGINT, low, low % 8 == 0, low + 2, low % 3 == 0));
        }
        assertJsonRoundTrip(SortedRangeSet.of(mixedBounds.get(0), mixedBounds.subList(1, mixedBounds.size()).toArray(new Range[0])));

        // bound counts that fill the packed bytes exactly
        for (int rangeCount : List.of(4, 8)) {
            SortedRangeSet set = SortedRangeSet.of(mixedBounds.get(0), mixedBounds.subList(1, rangeCount).toArray(new Range[0]));
            assertThat(set.getRangeCount()).isEqualTo(rangeCount);
            assertJsonRoundTrip(set);
        }
    }

    @Test
    public void testJsonRejectsMissingInclusiveMarkers()
    {
        JsonMapper mapper = createJsonMapper();
        ObjectNode json = mapper.valueToTree(SortedRangeSet.of(Range.equal(BIGINT, 0L), Range.equal(BIGINT, 1L)));
        json.putNull("inclusive");
        assertThatThrownBy(() -> mapper.treeToValue(json, SortedRangeSet.class))
                .hasRootCauseInstanceOf(IllegalArgumentException.class)
                .hasRootCauseMessage("inclusive is null");
    }

    @Test
    public void testJsonRejectsMissingSortedRanges()
    {
        JsonMapper mapper = createJsonMapper();
        ObjectNode json = mapper.valueToTree(SortedRangeSet.of(Range.equal(BIGINT, 0L), Range.equal(BIGINT, 1L)));
        json.putNull("sortedRanges");
        assertThatThrownBy(() -> mapper.treeToValue(json, SortedRangeSet.class))
                .hasRootCauseInstanceOf(NullPointerException.class)
                .hasRootCauseMessage("sortedRanges is null");
    }

    @Test
    public void testJsonRejectsMissizedInclusiveMarkers()
    {
        JsonMapper mapper = createJsonMapper();
        ObjectNode shortJson = mapper.valueToTree(SortedRangeSet.of(Range.equal(BIGINT, 0L), Range.equal(BIGINT, 1L)));
        shortJson.set("inclusive", mapper.valueToTree(new byte[] {}));
        assertThatThrownBy(() -> mapper.treeToValue(shortJson, SortedRangeSet.class))
                .hasRootCauseInstanceOf(IllegalArgumentException.class)
                .hasRootCauseMessage("Size mismatch between inclusive markers and sortedRanges block: 0 bytes, expected 1 bytes for 4 positions");

        ObjectNode longJson = mapper.valueToTree(SortedRangeSet.of(Range.equal(BIGINT, 0L), Range.equal(BIGINT, 1L)));
        longJson.set("inclusive", mapper.valueToTree(new byte[] {0b1111, 0}));
        assertThatThrownBy(() -> mapper.treeToValue(longJson, SortedRangeSet.class))
                .hasRootCauseInstanceOf(IllegalArgumentException.class)
                .hasRootCauseMessage("Size mismatch between inclusive markers and sortedRanges block: 2 bytes, expected 1 bytes for 4 positions");
    }

    @Test
    public void testJsonRejectsInclusiveMarkersBeyondLastPosition()
    {
        JsonMapper mapper = createJsonMapper();
        ObjectNode json = mapper.valueToTree(SortedRangeSet.of(Range.equal(BIGINT, 0L), Range.equal(BIGINT, 1L)));
        json.set("inclusive", mapper.valueToTree(new byte[] {0b11111}));
        assertThatThrownBy(() -> mapper.treeToValue(json, SortedRangeSet.class))
                .hasRootCauseInstanceOf(IllegalArgumentException.class)
                .hasRootCauseMessage("Invalid inclusive marker beyond position 3");
    }

    @Test
    public void testJsonRejectsNullValueInDiscreteSet()
    {
        JsonMapper mapper = createJsonMapper();
        BlockBuilder nullThenValue = BIGINT.createBlockBuilder(null, 2);
        nullThenValue.appendNull();
        BIGINT.writeLong(nullThenValue, 1);
        ObjectNode json = mapper.valueToTree(SortedRangeSet.of(BIGINT, 1L));
        json.set("sortedRanges", mapper.valueToTree(nullThenValue.build()));
        json.set("inclusive", mapper.valueToTree(new byte[] {0b10}));
        assertThatThrownBy(() -> mapper.treeToValue(json, SortedRangeSet.class))
                .hasRootCauseInstanceOf(IllegalArgumentException.class)
                .hasRootCauseMessage("Invalid null value at position 0 of a discrete set");
    }

    private static void assertJsonRoundTrip(SortedRangeSet set)
    {
        JsonMapper mapper = createJsonMapper();
        assertThat(mapper.readValue(mapper.writeValueAsString(set), SortedRangeSet.class)).isEqualTo(set);
    }

    private static JsonMapper createJsonMapper()
    {
        return new JsonMapperProvider()
                .withJsonDeserializers(Map.of(
                        Type.class, new TestingTypeDeserializer(new TestingTypeManager()),
                        Block.class, new TestingBlockJsonSerde.Deserializer(new TestingBlockEncodingSerde())))
                .withJsonSerializers(Map.of(
                        Block.class, new TestingBlockJsonSerde.Serializer(new TestingBlockEncodingSerde())))
                .get();
    }

    @Test
    public void testJsonRejectsMalformedNullBounds()
    {
        JsonMapper mapper = createJsonMapper();

        BlockBuilder interiorNull = BIGINT.createBlockBuilder(null, 4);
        BIGINT.writeLong(interiorNull, 1);
        interiorNull.appendNull();
        BIGINT.writeLong(interiorNull, 3);
        BIGINT.writeLong(interiorNull, 4);
        ObjectNode interiorNullJson = mapper.valueToTree(SortedRangeSet.of(Range.range(BIGINT, 1L, true, 2L, true), Range.range(BIGINT, 3L, true, 4L, true)));
        interiorNullJson.set("sortedRanges", mapper.valueToTree(interiorNull.build()));
        interiorNullJson.set("inclusive", mapper.valueToTree(new byte[] {0b1101}));
        assertThatThrownBy(() -> mapper.treeToValue(interiorNullJson, SortedRangeSet.class))
                .hasRootCauseInstanceOf(IllegalArgumentException.class)
                .hasRootCauseMessage("Invalid null value at position 1 of 4");

        ObjectNode inclusiveNullJson = mapper.valueToTree(SortedRangeSet.all(BIGINT));
        inclusiveNullJson.set("inclusive", mapper.valueToTree(new byte[] {0b01}));
        assertThatThrownBy(() -> mapper.treeToValue(inclusiveNullJson, SortedRangeSet.class))
                .hasRootCauseInstanceOf(IllegalArgumentException.class)
                .hasRootCauseMessage("Invalid inclusive marker for null value at position 0");
    }

    @Test
    public void testExpandRangesForDenseType()
    {
        for (Type type : Arrays.asList(BIGINT, INTEGER, SMALLINT, TINYINT, createDecimalType(2), DATE, TIMESTAMP_MICROS)) {
            assertThat(ValueSet.ofRanges(Range.equal(type, 1L))
                    .tryExpandRanges(0))
                    .isEqualTo(Optional.empty());

            assertThat(ValueSet.none(type)
                    .tryExpandRanges(0))
                    .isEqualTo(Optional.of(List.of()));

            assertThat(ValueSet.ofRanges(Range.range(type, 1L, true, 5L, true))
                    .tryExpandRanges(10))
                    .isEqualTo(Optional.of(List.of(1L, 2L, 3L, 4L, 5L)));

            assertThat(ValueSet.of(type, 1L, 2L, 3L, 4L, 5L)
                    .tryExpandRanges(10))
                    .isEqualTo(Optional.of(List.of(1L, 2L, 3L, 4L, 5L)));

            type.getRange().ifPresent(range -> {
                long min = (long) range.getMin();

                assertThat(ValueSet.ofRanges(Range.range(type, min, true, min + 3, true))
                        .tryExpandRanges(10))
                        .isEqualTo(Optional.of(List.of(min, min + 1, min + 2, min + 3)));
                assertThat(ValueSet.ofRanges(Range.lessThan(type, min + 4))
                        .tryExpandRanges(10))
                        .isEqualTo(Optional.of(List.of(min, min + 1, min + 2, min + 3)));
                assertThat(ValueSet.ofRanges(Range.lessThanOrEqual(type, min + 3))
                        .tryExpandRanges(10))
                        .isEqualTo(Optional.of(List.of(min, min + 1, min + 2, min + 3)));

                long max = (long) range.getMax();

                assertThat(ValueSet.ofRanges(Range.range(type, max - 3, true, max, true))
                        .tryExpandRanges(10))
                        .isEqualTo(Optional.of(List.of(max - 3, max - 2, max - 1, max)));
                assertThat(ValueSet.ofRanges(Range.greaterThan(type, max - 4))
                        .tryExpandRanges(10))
                        .isEqualTo(Optional.of(List.of(max - 3, max - 2, max - 1, max)));
                assertThat(ValueSet.ofRanges(Range.greaterThanOrEqual(type, max - 3))
                        .tryExpandRanges(10))
                        .isEqualTo(Optional.of(List.of(max - 3, max - 2, max - 1, max)));
            });

            assertThat(ValueSet.ofRanges(Range.range(type, 1L, true, 5L, true))
                    .tryExpandRanges(10))
                    .isEqualTo(Optional.of(List.of(1L, 2L, 3L, 4L, 5L)));

            assertThat(ValueSet.ofRanges(Range.range(type, 1L, true, 5L, true))
                    .tryExpandRanges(5))
                    .isEqualTo(Optional.of(List.of(1L, 2L, 3L, 4L, 5L)));

            assertThat(ValueSet.ofRanges(Range.range(type, 1L, true, 5L, false))
                    .tryExpandRanges(5))
                    .isEqualTo(Optional.of(List.of(1L, 2L, 3L, 4L)));

            assertThat(ValueSet.ofRanges(Range.range(type, 1L, true, 6L, true))
                    .tryExpandRanges(5))
                    .isEqualTo(Optional.empty());

            assertThat(ValueSet.ofRanges(Range.range(type, 1L, true, 6L, false))
                    .tryExpandRanges(5))
                    .isEqualTo(Optional.of(List.of(1L, 2L, 3L, 4L, 5L)));

            assertThat(ValueSet.ofRanges(Range.range(type, 1L, false, 5L, true))
                    .tryExpandRanges(5))
                    .isEqualTo(Optional.of(List.of(2L, 3L, 4L, 5L)));

            assertThat(ValueSet.ofRanges(Range.range(type, 1L, true, 5L, false))
                    .tryExpandRanges(5))
                    .isEqualTo(Optional.of(List.of(1L, 2L, 3L, 4L)));

            assertThat(ValueSet.ofRanges(Range.range(type, 1L, false, 5L, false))
                    .tryExpandRanges(5))
                    .isEqualTo(Optional.of(List.of(2L, 3L, 4L)));

            assertThat(ValueSet.ofRanges(Range.range(type, 1L, false, 2L, false))
                    .tryExpandRanges(5))
                    .isEqualTo(Optional.of(List.of()));

            assertThat(ValueSet.ofRanges(Range.range(type, 1L, false, 3L, false))
                    .tryExpandRanges(5))
                    .isEqualTo(Optional.of(List.of(2L)));

            assertThat(ValueSet.ofRanges(Range.range(type, 1L, true, 5L, true))
                    .tryExpandRanges(3))
                    .isEqualTo(Optional.empty());

            assertThat(ValueSet.of(type, 1L, 2L, 3L, 4L, 5L)
                    .tryExpandRanges(3))
                    .isEqualTo(Optional.empty());

            assertThat(ValueSet.ofRanges(Range.greaterThan(type, 1L))
                    .tryExpandRanges(3))
                    .isEqualTo(Optional.empty());

            assertThat(ValueSet.ofRanges(Range.greaterThanOrEqual(type, 1L))
                    .tryExpandRanges(3))
                    .isEqualTo(Optional.empty());

            assertThat(ValueSet.ofRanges(Range.lessThan(type, 1L))
                    .tryExpandRanges(3))
                    .isEqualTo(Optional.empty());

            assertThat(ValueSet.ofRanges(Range.lessThanOrEqual(type, 1L))
                    .tryExpandRanges(3))
                    .isEqualTo(Optional.empty());
        }
    }

    @Test
    public void testExpandRangesForTypesWithPrecisionStep()
    {
        assertExpandRangesWithStep(TIMESTAMP_SECONDS, MICROSECONDS_PER_SECOND, -9_223_372_036_854_000_000L, 9_223_372_036_854_000_000L);
        assertExpandRangesWithStep(TIMESTAMP_MILLIS, MICROSECONDS_PER_MILLISECOND, -9_223_372_036_854_775_000L, 9_223_372_036_854_775_000L);
        assertExpandRangesWithStep(TIME_SECONDS, PICOSECONDS_PER_SECOND, 0, 86_399_000_000_000_000L);
        assertExpandRangesWithStep(TIME_MILLIS, PICOSECONDS_PER_MILLISECOND, 0, 86_399_999_000_000_000L);
        assertExpandRangesWithStep(TIME_PICOS, 1, 0, 86_399_999_999_999_999L);
    }

    private static void assertExpandRangesWithStep(Type type, long step, long min, long max)
    {
        assertThat(ValueSet.ofRanges(Range.range(type, step, true, 4 * step, true))
                .tryExpandRanges(10))
                .isEqualTo(Optional.of(List.of(step, 2 * step, 3 * step, 4 * step)));
        assertThat(ValueSet.ofRanges(Range.range(type, step, false, 4 * step, false))
                .tryExpandRanges(10))
                .isEqualTo(Optional.of(List.of(2 * step, 3 * step)));
        assertThat(ValueSet.ofRanges(Range.range(type, step, true, 4 * step, true))
                .tryExpandRanges(3))
                .isEqualTo(Optional.empty());
        assertThat(ValueSet.ofRanges(Range.lessThan(type, min + 3 * step))
                .tryExpandRanges(10))
                .isEqualTo(Optional.of(List.of(min, min + step, min + 2 * step)));
        assertThat(ValueSet.ofRanges(Range.greaterThan(type, max - 3 * step))
                .tryExpandRanges(10))
                .isEqualTo(Optional.of(List.of(max - 2 * step, max - step, max)));
    }

    @Test
    public void testExpandRangesAroundZero()
    {
        assertThat(ValueSet.ofRanges(Range.range(DATE, -4L, true, -1L, true))
                .tryExpandRanges(10))
                .isEqualTo(Optional.of(List.of(-4L, -3L, -2L, -1L)));
        assertThat(ValueSet.ofRanges(Range.range(DATE, -2L, false, 2L, false))
                .tryExpandRanges(10))
                .isEqualTo(Optional.of(List.of(-1L, 0L, 1L)));
        assertThat(ValueSet.ofRanges(Range.range(TIMESTAMP_MILLIS, -4_000L, true, -1_000L, true))
                .tryExpandRanges(10))
                .isEqualTo(Optional.of(List.of(-4_000L, -3_000L, -2_000L, -1_000L)));
        assertThat(ValueSet.ofRanges(Range.range(TIMESTAMP_MILLIS, -2_000L, false, 2_000L, false))
                .tryExpandRanges(10))
                .isEqualTo(Optional.of(List.of(-1_000L, 0L, 1_000L)));
    }

    @Test
    public void testExpandRangesWithOffGridBounds()
    {
        assertThat(ValueSet.ofRanges(Range.range(TIMESTAMP_MILLIS, 1_500L, true, 3_000L, true))
                .tryExpandRanges(10))
                .isEqualTo(Optional.empty());
        assertThat(ValueSet.ofRanges(Range.range(TIMESTAMP_MILLIS, -3_000L, true, -1_500L, true))
                .tryExpandRanges(10))
                .isEqualTo(Optional.empty());
        assertThat(ValueSet.ofRanges(Range.range(TIME_MILLIS, 1_000_000_000L, true, 2_500_000_000L, true))
                .tryExpandRanges(10))
                .isEqualTo(Optional.empty());
    }

    @Test
    public void testExpandRangesBeyondLimit()
    {
        ValueSet twoRanges = ValueSet.ofRanges(Range.range(BIGINT, 1L, true, 3L, true), Range.range(BIGINT, 10L, false, 13L, false));
        assertThat(twoRanges.tryExpandRanges(5)).hasValue(List.of(1L, 2L, 3L, 11L, 12L));
        assertThat(twoRanges.tryExpandRanges(4)).isEmpty();

        assertThat(ValueSet.ofRanges(Range.range(BIGINT, 0L, true, 1L << 40, true)).tryExpandRanges(Integer.MAX_VALUE)).isEmpty();
        assertThat(ValueSet.ofRanges(Range.range(BIGINT, 0L, true, Long.MAX_VALUE, true)).tryExpandRanges(10)).isEmpty();
        assertThat(ValueSet.all(BIGINT).tryExpandRanges(10)).isEmpty();
    }

    @Test
    public void testRangeSetHashcode()
    {
        assertThat(ValueSet.ofRanges(Range.lessThan(INTEGER, 0L)).hashCode()).isNotEqualTo(ValueSet.ofRanges(Range.greaterThan(INTEGER, 0L)).hashCode());
        assertThat(ValueSet.ofRanges(Range.lessThan(INTEGER, 1L)).hashCode()).isNotEqualTo(ValueSet.ofRanges(Range.range(INTEGER, 0L, false, 1L, false)).hashCode());
    }

    private void assertUnion(SortedRangeSet first, SortedRangeSet second, SortedRangeSet expected)
    {
        assertThat(first.union(second)).isEqualTo(expected);
        assertThat(first.union(ImmutableList.of(first, second))).isEqualTo(expected);

        // force discrete set to be evaluated
        first.isDiscreteSet();
        second.isDiscreteSet();
        assertThat(first.getDiscreteSetMarker()).isNotEqualTo(UNKNOWN);
        assertThat(second.getDiscreteSetMarker()).isNotEqualTo(UNKNOWN);
        assertThat(first.union(second).isDiscreteSet()).isEqualTo(expected.isDiscreteSet());
    }

    private static SortedRangeSetAssert assertSortedRangeSet(SortedRangeSet sortedRangeSet)
    {
        return assertThat((AssertProvider<SortedRangeSetAssert>) () -> new SortedRangeSetAssert(sortedRangeSet));
    }

    private static class SortedRangeSetAssert
    {
        private final SortedRangeSet sortedRangeSet;

        public SortedRangeSetAssert(SortedRangeSet sortedRangeSet)
        {
            this.sortedRangeSet = requireNonNull(sortedRangeSet, "sortedRangeSet is null");
        }

        public SortedRangeSetAssert containsValue(Object value)
        {
            if (!sortedRangeSet.containsValue(value)) {
                throw new AssertionError(format("Expected %s to contain %s", sortedRangeSet, value));
            }
            return this;
        }

        public SortedRangeSetAssert doesNotContainValue(Object value)
        {
            if (sortedRangeSet.containsValue(value)) {
                throw new AssertionError(format("Expected %s not to contain %s", sortedRangeSet, value));
            }
            return this;
        }
    }
}
