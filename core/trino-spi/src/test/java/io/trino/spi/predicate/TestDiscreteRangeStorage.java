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

import io.airlift.json.JsonMapperProvider;
import io.trino.spi.block.Block;
import io.trino.spi.block.BlockBuilder;
import io.trino.spi.block.DictionaryBlock;
import io.trino.spi.block.TestingBlockEncodingSerde;
import io.trino.spi.block.TestingBlockJsonSerde;
import io.trino.spi.block.ValueBlock;
import io.trino.spi.type.TestingTypeDeserializer;
import io.trino.spi.type.TestingTypeManager;
import io.trino.spi.type.TrinoNumber;
import io.trino.spi.type.Type;
import org.junit.jupiter.api.Test;
import tools.jackson.databind.json.JsonMapper;
import tools.jackson.databind.node.ObjectNode;

import java.math.BigDecimal;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.Set;
import java.util.TreeSet;
import java.util.stream.IntStream;

import static io.airlift.slice.Slices.utf8Slice;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.DoubleType.DOUBLE;
import static io.trino.spi.type.IntegerType.INTEGER;
import static io.trino.spi.type.NumberType.NUMBER;
import static io.trino.spi.type.RealType.REAL;
import static io.trino.spi.type.VarcharType.VARCHAR;
import static java.lang.Float.floatToRawIntBits;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

final class TestDiscreteRangeStorage
{
    @Test
    void testRetainedSizeAndLegacyViews()
    {
        SortedRangeSet compact = SortedRangeSet.of(BIGINT, IntStream.range(0, 10_000).mapToObj(value -> (long) value).toList());
        long retainedSize = compact.getRetainedSizeInBytes();
        assertThat(retainedSize).isBetween(80_000L, 85_000L);
        assertThat(compact.getSortedRanges().getPositionCount()).isEqualTo(20_000);
        assertThat(compact.getInclusive()).hasSize(20_000).containsOnly(true);
        assertThat(compact.getOrderedRanges()).hasSize(10_000);
        assertThat(compact.getSpan()).isEqualTo(Range.range(BIGINT, 0L, true, 9_999L, true));
        assertThat(compact.getRetainedSizeInBytes()).isEqualTo(retainedSize);

        SortedRangeSet compactVarchar = SortedRangeSet.of(
                VARCHAR,
                IntStream.range(0, 10_000).mapToObj(index -> value(VARCHAR, index)).toList());
        assertThat(compactVarchar.getRetainedSizeInBytes()).isBetween(160_000L, 175_000L);
    }

    @Test
    void testEqualityAcrossStorageForms()
    {
        for (Type type : List.of(INTEGER, BIGINT, VARCHAR, DOUBLE, REAL, NUMBER)) {
            List<Object> values = IntStream.range(0, 100).mapToObj(index -> value(type, index * 2)).toList();
            SortedRangeSet compact = SortedRangeSet.of(type, values);
            SortedRangeSet legacy = SortedRangeSet.copyOf(type, values.stream().map(value -> Range.equal(type, value)).toList());
            assertThat(compact).isEqualTo(legacy);
            assertThat(legacy).isEqualTo(compact);
            assertThat(compact.hashCode()).isEqualTo(legacy.hashCode());
            assertThat(legacy.isDiscreteSet()).isTrue();
            assertThat(compact.getRetainedSizeInBytes()).isLessThan(legacy.getRetainedSizeInBytes());
            assertThat(compact.complement()).isEqualTo(legacy.complement());
        }
    }

    @Test
    void testMixedStorageOperations()
    {
        Random random = new Random(91837);
        for (Type type : List.of(INTEGER, BIGINT, VARCHAR, DOUBLE, REAL, NUMBER)) {
            for (int iteration = 0; iteration < 100; iteration++) {
                List<Integer> leftKeys = IntStream.range(0, 20).mapToObj(_ -> random.nextInt(40)).toList();
                List<Integer> rightKeys = IntStream.range(0, 20).mapToObj(_ -> random.nextInt(40)).toList();
                List<Object> leftValues = leftKeys.stream().map(key -> value(type, key)).toList();
                List<Object> rightValues = rightKeys.stream().map(key -> value(type, key)).toList();

                Set<Integer> expectedUnionKeys = new TreeSet<>(leftKeys);
                expectedUnionKeys.addAll(rightKeys);
                List<Range> expectedUnionRanges = expectedUnionKeys.stream().map(key -> Range.equal(type, value(type, key))).toList();

                Set<Integer> expectedIntersectionKeys = new TreeSet<>(leftKeys);
                expectedIntersectionKeys.retainAll(rightKeys);
                List<Range> expectedIntersectionRanges = expectedIntersectionKeys.stream().map(key -> Range.equal(type, value(type, key))).toList();

                SortedRangeSet left = SortedRangeSet.of(type, leftValues);
                SortedRangeSet right = SortedRangeSet.of(type, rightValues);
                SortedRangeSet legacyLeftUnknown = SortedRangeSet.copyOf(type, leftValues.stream().map(value -> Range.equal(type, value)).toList());
                SortedRangeSet legacyRightUnknown = SortedRangeSet.copyOf(type, rightValues.stream().map(value -> Range.equal(type, value)).toList());
                SortedRangeSet legacyLeftDiscrete = SortedRangeSet.copyOf(type, leftValues.stream().map(value -> Range.equal(type, value)).toList());
                SortedRangeSet legacyRightDiscrete = SortedRangeSet.copyOf(type, rightValues.stream().map(value -> Range.equal(type, value)).toList());
                assertThat(legacyLeftDiscrete.isDiscreteSet()).isTrue();
                assertThat(legacyRightDiscrete.isDiscreteSet()).isTrue();

                List<Map.Entry<String, SortedRangeSet>> leftVariants = List.of(
                        Map.entry("compact", left),
                        Map.entry("legacy-unknown", legacyLeftUnknown),
                        Map.entry("legacy-discrete", legacyLeftDiscrete));
                List<Map.Entry<String, SortedRangeSet>> rightVariants = List.of(
                        Map.entry("compact", right),
                        Map.entry("legacy-unknown", legacyRightUnknown),
                        Map.entry("legacy-discrete", legacyRightDiscrete));

                boolean expectedContains = new TreeSet<>(leftKeys).containsAll(rightKeys);
                for (Map.Entry<String, SortedRangeSet> first : leftVariants) {
                    for (Map.Entry<String, SortedRangeSet> second : rightVariants) {
                        String context = "type=%s iteration=%s left=%s right=%s".formatted(type, iteration, first.getKey(), second.getKey());
                        SortedRangeSet actualUnion = first.getValue().union(second.getValue());
                        assertThat(actualUnion.getOrderedRanges())
                                .as("union %s", context)
                                .isEqualTo(expectedUnionRanges);

                        SortedRangeSet actualIntersection = first.getValue().intersect(second.getValue());
                        assertThat(actualIntersection.isNone())
                                .as("intersect.isNone %s", context)
                                .isEqualTo(expectedIntersectionRanges.isEmpty());
                        assertThat(actualIntersection.getOrderedRanges())
                                .as("intersect %s", context)
                                .isEqualTo(expectedIntersectionRanges);
                        assertThat(first.getValue().overlaps(second.getValue()))
                                .as("overlaps %s", context)
                                .isEqualTo(!expectedIntersectionRanges.isEmpty());
                        assertThat(first.getValue().contains(second.getValue()))
                                .as("contains %s", context)
                                .isEqualTo(expectedContains);
                    }
                }

                assertThat(left.unionRanges(List.of(right, legacyRightDiscrete)).getOrderedRanges())
                        .as("k-way union type=%s iteration=%s", type, iteration)
                        .isEqualTo(expectedUnionRanges);
                assertThat(legacyLeftDiscrete.unionRanges(List.of(right, legacyRightDiscrete)).getOrderedRanges())
                        .as("k-way union starting with legacy discrete type=%s iteration=%s", type, iteration)
                        .isEqualTo(expectedUnionRanges);
                assertThat(left.union(SortedRangeSet.none(type))).isSameAs(left);
                assertThat(SortedRangeSet.none(type).union(left)).isSameAs(left);

                SortedRangeSet interval = SortedRangeSet.of(Range.range(type, value(type, 10), false, value(type, 30), true));
                List<Range> expectedIntervalIntersection = new TreeSet<>(leftKeys).stream()
                        .filter(key -> key > 10 && key <= 30)
                        .map(key -> Range.equal(type, value(type, key)))
                        .toList();
                assertThat(left.intersect(interval).getOrderedRanges())
                        .as("intersect interval type=%s iteration=%s", type, iteration)
                        .isEqualTo(expectedIntervalIntersection);
                assertThat(interval.intersect(left).getOrderedRanges())
                        .as("interval intersect compact type=%s iteration=%s", type, iteration)
                        .isEqualTo(expectedIntervalIntersection);

                List<Range> unionRanges = new ArrayList<>(left.getOrderedRanges());
                unionRanges.addAll(right.getOrderedRanges());
                unionRanges.addAll(interval.getOrderedRanges());
                assertThat(left.unionRanges(List.of(right, interval)))
                        .as("mixed union with interval type=%s iteration=%s", type, iteration)
                        .isEqualTo(SortedRangeSet.copyOf(type, unionRanges));
                assertThat(left.complement())
                        .as("complement type=%s iteration=%s", type, iteration)
                        .isEqualTo(legacyLeftUnknown.complement());
            }
        }
    }

    @Test
    void testSkewedDiscreteIntersection()
    {
        for (Type type : List.of(INTEGER, BIGINT, VARCHAR, DOUBLE, REAL, NUMBER)) {
            List<Object> values = IntStream.range(0, 1000).mapToObj(index -> value(type, index * 2)).toList();
            SortedRangeSet compact = SortedRangeSet.of(type, values);
            SortedRangeSet legacyUnknown = SortedRangeSet.copyOf(type, values.stream().map(value -> Range.equal(type, value)).toList());
            SortedRangeSet legacyDiscrete = SortedRangeSet.copyOf(type, values.stream().map(value -> Range.equal(type, value)).toList());
            assertThat(legacyDiscrete.isDiscreteSet()).isTrue();

            SortedRangeSet coveringRange = SortedRangeSet.of(Range.range(type, value(type, 0), true, value(type, 1998), true));
            assertThat(compact.intersect(coveringRange)).isSameAs(compact);
            assertThat(coveringRange.intersect(compact)).isSameAs(compact);
            assertThat(legacyDiscrete.intersect(coveringRange)).isSameAs(legacyDiscrete);

            for (SortedRangeSet candidate : List.of(
                    SortedRangeSet.of(Range.range(type, value(type, 100), false, value(type, 300), false)),
                    SortedRangeSet.of(Range.range(type, value(type, 101), true, value(type, 301), true)),
                    SortedRangeSet.of(Range.lessThan(type, value(type, 0))),
                    SortedRangeSet.of(Range.greaterThan(type, value(type, 1998))),
                    SortedRangeSet.of(Range.greaterThanOrEqual(type, value(type, 1998))),
                    SortedRangeSet.of(Range.lessThanOrEqual(type, value(type, 100)), Range.greaterThan(type, value(type, 1000))),
                    SortedRangeSet.of(type, value(type, 0), value(type, 1000), value(type, 1998)),
                    coveringRange)) {
                SortedRangeSet expected = legacyUnknown.linearSearchIntersect(candidate);
                for (SortedRangeSet probe : List.of(compact, legacyDiscrete)) {
                    assertThat(probe.intersect(candidate)).isEqualTo(expected);
                    assertThat(candidate.intersect(probe)).isEqualTo(expected);
                }
            }
        }
    }

    @Test
    void testSerializationCompatibility()
    {
        JsonMapper mapper = new JsonMapperProvider()
                .withJsonDeserializers(Map.of(
                        Type.class, new TestingTypeDeserializer(new TestingTypeManager()),
                        Block.class, new TestingBlockJsonSerde.Deserializer(new TestingBlockEncodingSerde())))
                .withJsonSerializers(Map.of(Block.class, new TestingBlockJsonSerde.Serializer(new TestingBlockEncodingSerde())))
                .get();
        for (Type type : List.of(INTEGER, BIGINT, VARCHAR, DOUBLE, REAL, NUMBER)) {
            List<Object> values = IntStream.range(0, 100).mapToObj(index -> value(type, index * 2)).toList();
            SortedRangeSet compact = SortedRangeSet.of(type, values);
            SortedRangeSet legacy = SortedRangeSet.copyOf(type, values.stream().map(value -> Range.equal(type, value)).toList());
            assertThat(legacy.isDiscreteSet()).isTrue();
            for (SortedRangeSet source : List.of(compact, legacy)) {
                SortedRangeSet restored = mapper.readValue(mapper.writeValueAsBytes(source), SortedRangeSet.class);
                assertThat(restored).isEqualTo(compact);
                assertThat(restored.hashCode()).isEqualTo(source.hashCode());
                assertThat(restored.getRetainedSizeInBytes()).isLessThan(legacy.getRetainedSizeInBytes());
            }
        }

        // Narrow fixed-width types serialize as flat pair blocks so wire size does not grow over legacy pair storage.
        List<Long> integerValues = IntStream.range(0, 1000).mapToObj(index -> (long) index * 2).toList();
        SortedRangeSet compactInteger = SortedRangeSet.of(INTEGER, integerValues);
        SortedRangeSet legacyInteger = SortedRangeSet.copyOf(INTEGER, integerValues.stream().map(value -> Range.equal(INTEGER, value)).toList());
        assertThat(legacyInteger.isDiscreteSet()).isTrue();
        assertThat(compactInteger.getSortedRanges()).isInstanceOf(ValueBlock.class).isNotInstanceOf(DictionaryBlock.class);
        byte[] compactIntegerBytes = mapper.writeValueAsBytes(compactInteger);
        byte[] legacyIntegerBytes = mapper.writeValueAsBytes(legacyInteger);
        assertThat(compactIntegerBytes.length).isLessThanOrEqualTo(legacyIntegerBytes.length);
        SortedRangeSet restoredInteger = mapper.readValue(compactIntegerBytes, SortedRangeSet.class);
        assertThat(restoredInteger).isEqualTo(compactInteger);
        assertThat(restoredInteger.getRetainedSizeInBytes()).isLessThan(legacyInteger.getRetainedSizeInBytes());

        ObjectNode invalidRange = mapper.valueToTree(SortedRangeSet.of(Range.range(BIGINT, 1L, true, 2L, true)));
        invalidRange.put("discreteSetMarker", "DISCRETE");
        assertThatThrownBy(() -> mapper.treeToValue(invalidRange, SortedRangeSet.class))
                .hasRootCauseInstanceOf(IllegalArgumentException.class)
                .hasRootCauseMessage("Bounds at index 0 are not a single inclusive value");

        ObjectNode invalidInclusive = mapper.valueToTree(SortedRangeSet.of(Range.equal(BIGINT, 1L)));
        invalidInclusive.put("inclusive", new byte[] {0b01});
        invalidInclusive.put("discreteSetMarker", "DISCRETE");
        assertThatThrownBy(() -> mapper.treeToValue(invalidInclusive, SortedRangeSet.class))
                .hasRootCauseInstanceOf(IllegalArgumentException.class)
                .hasRootCauseMessage("Bounds at index 0 are not a single inclusive value");

        BlockBuilder nanBlockBuilder = DOUBLE.createBlockBuilder(null, 2);
        DOUBLE.writeDouble(nanBlockBuilder, Double.NaN);
        DOUBLE.writeDouble(nanBlockBuilder, Double.NaN);
        ObjectNode nanPayload = mapper.valueToTree(SortedRangeSet.of(Range.equal(DOUBLE, 1.0)));
        nanPayload.set("sortedRanges", mapper.valueToTree(nanBlockBuilder.build()));
        assertThatThrownBy(() -> mapper.treeToValue(nanPayload, SortedRangeSet.class))
                .hasRootCauseInstanceOf(IllegalArgumentException.class)
                .hasRootCauseMessage("Invalid NaN value at position 0");
    }

    @Test
    void testDoubleNegativeZeroPreservation()
    {
        SortedRangeSet negativeFirst = SortedRangeSet.of(DOUBLE, List.of(1.0, -0.0, 0.0, -1.0));
        assertThat(negativeFirst.getDiscreteSet()).containsExactly(-1.0, -0.0, 1.0);
        assertThat(Double.doubleToRawLongBits((double) negativeFirst.getDiscreteSet().get(1)))
                .isEqualTo(Double.doubleToRawLongBits(-0.0));

        SortedRangeSet positiveFirst = SortedRangeSet.of(DOUBLE, List.of(1.0, 0.0, -0.0, -1.0));
        assertThat(positiveFirst.getDiscreteSet()).containsExactly(-1.0, 0.0, 1.0);
        assertThat(Double.doubleToRawLongBits((double) positiveFirst.getDiscreteSet().get(1)))
                .isEqualTo(Double.doubleToRawLongBits(0.0));

        BlockBuilder blockBuilder = DOUBLE.createBlockBuilder(null, 4);
        DOUBLE.writeDouble(blockBuilder, 1.0);
        DOUBLE.writeDouble(blockBuilder, -0.0);
        DOUBLE.writeDouble(blockBuilder, 0.0);
        DOUBLE.writeDouble(blockBuilder, -1.0);
        SortedRangeSet negativeFirstFromBlock = SortedRangeSet.copyOfUnorderedValues(DOUBLE, blockBuilder.build());
        assertThat(negativeFirstFromBlock.getDiscreteSet()).containsExactly(-1.0, -0.0, 1.0);
        assertThat(Double.doubleToRawLongBits((double) negativeFirstFromBlock.getDiscreteSet().get(1)))
                .isEqualTo(Double.doubleToRawLongBits(-0.0));
    }

    private static Object value(Type type, int value)
    {
        if (type.equals(INTEGER) || type.equals(BIGINT)) {
            return (long) value;
        }
        if (type.equals(VARCHAR)) {
            return utf8Slice("%012d".formatted(value));
        }
        if (type.equals(DOUBLE)) {
            return (double) value;
        }
        if (type.equals(REAL)) {
            return (long) floatToRawIntBits(value);
        }
        return TrinoNumber.from(BigDecimal.valueOf(value));
    }
}
