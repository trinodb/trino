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
import com.google.common.collect.ImmutableMap;
import io.airlift.json.JsonMapperProvider;
import io.trino.spi.block.Block;
import io.trino.spi.block.TestingBlockEncodingSerde;
import io.trino.spi.block.TestingBlockJsonSerde;
import io.trino.spi.connector.ColumnHandle;
import io.trino.spi.type.TestingTypeDeserializer;
import io.trino.spi.type.TestingTypeManager;
import io.trino.spi.type.Type;
import org.junit.jupiter.api.Test;
import tools.jackson.core.JsonParser;
import tools.jackson.core.type.TypeReference;
import tools.jackson.databind.DeserializationContext;
import tools.jackson.databind.ValueDeserializer;
import tools.jackson.databind.json.JsonMapper;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Random;
import java.util.function.Function;
import java.util.function.Predicate;

import static io.airlift.slice.Slices.utf8Slice;
import static io.trino.spi.predicate.TupleDomain.all;
import static io.trino.spi.predicate.TupleDomain.columnWiseUnion;
import static io.trino.spi.predicate.TupleDomain.strictUnion;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.BooleanType.BOOLEAN;
import static io.trino.spi.type.DoubleType.DOUBLE;
import static io.trino.spi.type.HyperLogLogType.HYPER_LOG_LOG;
import static io.trino.spi.type.TestingIdType.ID;
import static io.trino.spi.type.VarcharType.VARCHAR;
import static java.lang.String.format;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

public class TestTupleDomain
{
    public record TestingColumnHandle(String name)
            implements ColumnHandle {}

    private static final ColumnHandle A = new TestingColumnHandle("a");
    private static final ColumnHandle B = new TestingColumnHandle("b");
    private static final ColumnHandle C = new TestingColumnHandle("c");
    private static final ColumnHandle D = new TestingColumnHandle("d");
    private static final ColumnHandle E = new TestingColumnHandle("e");

    @Test
    public void testNone()
    {
        assertThat(TupleDomain.none().isNone()).isTrue();
        assertThat(TupleDomain.<ColumnHandle>none()).isEqualTo(TupleDomain.withColumnDomains(ImmutableMap.of(
                A, Domain.none(BIGINT))));
        assertThat(TupleDomain.<ColumnHandle>none()).isEqualTo(TupleDomain.withColumnDomains(ImmutableMap.of(
                A, Domain.all(BIGINT),
                B, Domain.none(VARCHAR))));
    }

    @Test
    public void testAll()
    {
        assertThat(all().isAll()).isTrue();
        assertThat(TupleDomain.<ColumnHandle>all()).isEqualTo(TupleDomain.withColumnDomains(ImmutableMap.of(
                A, Domain.all(BIGINT))));
        assertThat(TupleDomain.<ColumnHandle>all()).isEqualTo(TupleDomain.withColumnDomains(ImmutableMap.<ColumnHandle, Domain>of()));
    }

    @Test
    public void testNormalizationAndDefensiveCopy()
    {
        Domain point = Domain.singleValue(BIGINT, 1L);
        Map<ColumnHandle, Domain> columns = new LinkedHashMap<>();
        columns.put(B, point);
        columns.put(C, Domain.all(BIGINT));
        columns.put(A, point);
        TupleDomain<ColumnHandle> domain = TupleDomain.withColumnDomains(columns);
        columns.clear();
        assertThat(domain.getDomains().orElseThrow().keySet()).containsExactly(B, A);
        assertThat(domain.getDomains().orElseThrow()).containsEntry(A, point).containsEntry(B, point);
        assertThatThrownBy(() -> domain.getDomains().orElseThrow().clear()).isInstanceOf(UnsupportedOperationException.class);
        assertThat(TupleDomain.withColumnDomains(Map.of(A, Domain.all(BIGINT)))).isSameAs(TupleDomain.all());
        assertThat(TupleDomain.withColumnDomains(Map.of(A, Domain.none(BIGINT)))).isSameAs(TupleDomain.none());
    }

    @Test
    public void testUnchangedTransformations()
    {
        TupleDomain<ColumnHandle> domain = TupleDomain.withColumnDomains(ImmutableMap.of(
                B, Domain.singleValue(BIGINT, 1L),
                A, Domain.singleValue(BIGINT, 2L)));
        assertThat(domain.simplify()).isSameAs(domain);
        assertThat(domain.filter((_, _) -> true)).isSameAs(domain);
        assertThat(domain.transformDomains((_, value) -> value)).isSameAs(domain);
        assertThat(domain.filter((_, _) -> false)).isSameAs(TupleDomain.all());

        TupleDomain<ColumnHandle> changed = domain.transformDomains((key, value) -> key.equals(B) ? Domain.all(BIGINT) : value);
        assertThat(changed.getDomains().orElseThrow().keySet()).containsExactly(A);
        assertThat(domain.getDomains().orElseThrow().keySet()).containsExactly(B, A);
        assertThatThrownBy(() -> changed.getDomains().orElseThrow().clear()).isInstanceOf(UnsupportedOperationException.class);

        List<ColumnHandle> visited = new ArrayList<>();
        assertThat(domain.transformDomains((key, _) -> {
            visited.add(key);
            return Domain.none(BIGINT);
        })).isSameAs(TupleDomain.none());
        assertThat(visited).containsExactly(B, A);
    }

    @Test
    public void testStrictUnionReusesSuperset()
    {
        TupleDomain<ColumnHandle> narrow = TupleDomain.withColumnDomains(Map.of(A, Domain.singleValue(BIGINT, 1L)));
        TupleDomain<ColumnHandle> wide = TupleDomain.withColumnDomains(Map.of(A, Domain.notNull(BIGINT)));
        assertThat(strictUnion(List.of(narrow, wide)).orElseThrow()).isSameAs(wide);
        assertThat(strictUnion(List.of(wide, narrow)).orElseThrow()).isSameAs(wide);
    }

    @Test
    public void testIntersection()
    {
        TupleDomain<ColumnHandle> tupleDomain1 = TupleDomain.withColumnDomains(
                ImmutableMap.<ColumnHandle, Domain>builder()
                        .put(A, Domain.all(VARCHAR))
                        .put(B, Domain.notNull(DOUBLE))
                        .put(C, Domain.singleValue(BIGINT, 1L))
                        .put(D, Domain.create(ValueSet.ofRanges(Range.greaterThanOrEqual(DOUBLE, 0.0)), true))
                        .buildOrThrow());

        TupleDomain<ColumnHandle> tupleDomain2 = TupleDomain.withColumnDomains(
                ImmutableMap.<ColumnHandle, Domain>builder()
                        .put(A, Domain.singleValue(VARCHAR, utf8Slice("value")))
                        .put(B, Domain.singleValue(DOUBLE, 0.0))
                        .put(C, Domain.singleValue(BIGINT, 1L))
                        .put(D, Domain.create(ValueSet.ofRanges(Range.lessThan(DOUBLE, 10.0)), false))
                        .buildOrThrow());

        TupleDomain<ColumnHandle> expectedTupleDomain = TupleDomain.withColumnDomains(
                ImmutableMap.<ColumnHandle, Domain>builder()
                        .put(A, Domain.singleValue(VARCHAR, utf8Slice("value")))
                        .put(B, Domain.singleValue(DOUBLE, 0.0))
                        .put(C, Domain.singleValue(BIGINT, 1L))
                        .put(D, Domain.create(ValueSet.ofRanges(Range.range(DOUBLE, 0.0, true, 10.0, false)), false))
                        .buildOrThrow());

        assertThat(tupleDomain1.intersect(tupleDomain2)).isEqualTo(expectedTupleDomain);
        assertThat(tupleDomain2.intersect(tupleDomain1)).isEqualTo(expectedTupleDomain);

        assertThat(TupleDomain.intersect(ImmutableList.of())).isEqualTo(all());
        assertThat(TupleDomain.intersect(ImmutableList.of(tupleDomain1))).isEqualTo(tupleDomain1);
        assertThat(TupleDomain.intersect(ImmutableList.of(tupleDomain1, tupleDomain2))).isEqualTo(expectedTupleDomain);

        TupleDomain<ColumnHandle> tupleDomain3 = TupleDomain.withColumnDomains(ImmutableMap.of(
                C, Domain.singleValue(BIGINT, 1L),
                D, Domain.create(ValueSet.ofRanges(Range.range(DOUBLE, 5.0, true, 100.0, true)), true)));
        expectedTupleDomain = TupleDomain.withColumnDomains(
                ImmutableMap.of(
                        A, Domain.singleValue(VARCHAR, utf8Slice("value")),
                        B, Domain.singleValue(DOUBLE, 0.0),
                        C, Domain.singleValue(BIGINT, 1L),
                        D, Domain.create(ValueSet.ofRanges(Range.range(DOUBLE, 5.0, true, 10.0, false)), false)));
        assertThat(TupleDomain.intersect(ImmutableList.of(tupleDomain1, tupleDomain2, tupleDomain3))).isEqualTo(expectedTupleDomain);
    }

    @Test
    public void testIntersectListBatchedAndEdgeCases()
    {
        // All-equal, all(), none() combinations
        TupleDomain<ColumnHandle> single = TupleDomain.withColumnDomains(Map.of(A, Domain.singleValue(BIGINT, 1L)));
        assertThat(TupleDomain.intersect(List.of(single, single, single))).isSameAs(single);
        assertThat(TupleDomain.intersect(List.of(all(), all(), all()))).isEqualTo(all());
        assertThat(TupleDomain.intersect(List.of(all(), single, all()))).isSameAs(single);
        assertThat(TupleDomain.intersect(List.of(single, all(), TupleDomain.none()))).isEqualTo(TupleDomain.none());

        // Many BIGINT x <> i with mixed nullAllowed and single-range bounds
        List<TupleDomain<ColumnHandle>> bigintNotEquals = new ArrayList<>();
        for (long i = 0; i < 100; i++) {
            Domain notEqual = Domain.create(ValueSet.ofRanges(Range.lessThan(BIGINT, i), Range.greaterThan(BIGINT, i)), i % 2 == 0);
            bigintNotEquals.add(TupleDomain.withColumnDomains(Map.of(A, notEqual)));
        }
        bigintNotEquals.add(TupleDomain.withColumnDomains(Map.of(A, Domain.create(ValueSet.ofRanges(Range.greaterThanOrEqual(BIGINT, 10L)), true))));
        bigintNotEquals.add(TupleDomain.withColumnDomains(Map.of(A, Domain.create(ValueSet.ofRanges(Range.lessThanOrEqual(BIGINT, 90L)), true))));
        assertIntersectListMatchesSequential(bigintNotEquals);

        // Many VARCHAR s <> v_i
        List<TupleDomain<ColumnHandle>> varcharNotEquals = new ArrayList<>();
        for (int i = 0; i < 100; i++) {
            Domain notEqual = Domain.singleValue(VARCHAR, utf8Slice("val_%04d".formatted(i))).complement();
            varcharNotEquals.add(TupleDomain.withColumnDomains(Map.of(A, notEqual)));
        }
        assertIntersectListMatchesSequential(varcharNotEquals);

        // Many DOUBLE d <> v_i with NaN, -0.0, 0.0, infinities, and varying nullAllowed
        List<TupleDomain<ColumnHandle>> doubleDomains = new ArrayList<>();
        doubleDomains.add(TupleDomain.withColumnDomains(Map.of(A, Domain.create(ValueSet.of(DOUBLE, -0.0).complement(), true))));
        doubleDomains.add(TupleDomain.withColumnDomains(Map.of(A, Domain.create(ValueSet.of(DOUBLE, 0.0).complement(), false))));
        doubleDomains.add(TupleDomain.withColumnDomains(Map.of(A, Domain.create(ValueSet.of(DOUBLE, Double.NEGATIVE_INFINITY).complement(), true))));
        doubleDomains.add(TupleDomain.withColumnDomains(Map.of(A, Domain.create(ValueSet.of(DOUBLE, Double.POSITIVE_INFINITY).complement(), true))));
        doubleDomains.add(TupleDomain.withColumnDomains(Map.of(A, Domain.create(ValueSet.of(DOUBLE, Double.NaN).complement(), true))));
        for (int i = 1; i < 40; i++) {
            doubleDomains.add(TupleDomain.withColumnDomains(Map.of(A, Domain.create(ValueSet.of(DOUBLE, (double) i).complement(), i % 2 == 0))));
        }
        assertIntersectListMatchesSequential(doubleDomains);

        // DOUBLE where ordered ranges become empty through batched intersection while NaN remains
        List<TupleDomain<ColumnHandle>> doubleOnlyNaN = List.of(
                TupleDomain.withColumnDomains(Map.of(A, Domain.multipleValues(DOUBLE, List.of(1.0, 4.0, 8.0, Double.NaN)))),
                TupleDomain.withColumnDomains(Map.of(A, Domain.multipleValues(DOUBLE, List.of(2.0, 4.0, 8.0, Double.NaN)))),
                TupleDomain.withColumnDomains(Map.of(A, Domain.multipleValues(DOUBLE, List.of(3.0, 5.0, Double.NaN)))),
                TupleDomain.withColumnDomains(Map.of(A, Domain.multipleValues(DOUBLE, List.of(6.0, 7.0, Double.NaN)))));
        assertIntersectListMatchesSequential(doubleOnlyNaN);
        assertThat(TupleDomain.intersect(doubleOnlyNaN))
                .isEqualTo(TupleDomain.withColumnDomains(Map.of(A, Domain.singleValue(DOUBLE, Double.NaN))));

        // Asymmetric discrete IN + <> through TupleDomain.intersect (covers both binary-search subtraction directions)
        List<Object> sparseInValues = new ArrayList<>(300);
        for (long i = 0; i < 300; i++) {
            sparseInValues.add(i * 2);
        }
        List<TupleDomain<ColumnHandle>> largeInSmallNotEquals = new ArrayList<>();
        largeInSmallNotEquals.add(TupleDomain.withColumnDomains(Map.of(A, Domain.multipleValues(BIGINT, sparseInValues))));
        largeInSmallNotEquals.add(TupleDomain.withColumnDomains(Map.of(A, Domain.singleValue(BIGINT, 0L).complement())));
        largeInSmallNotEquals.add(TupleDomain.withColumnDomains(Map.of(A, Domain.singleValue(BIGINT, 100L).complement())));
        largeInSmallNotEquals.add(TupleDomain.withColumnDomains(Map.of(A, Domain.singleValue(BIGINT, 598L).complement())));
        largeInSmallNotEquals.add(TupleDomain.withColumnDomains(Map.of(A, Domain.singleValue(BIGINT, 1L).complement())));
        assertIntersectListMatchesSequential(largeInSmallNotEquals);

        List<TupleDomain<ColumnHandle>> smallInLargeNotEquals = new ArrayList<>();
        smallInLargeNotEquals.add(TupleDomain.withColumnDomains(Map.of(A, Domain.multipleValues(BIGINT, List.of(0L, 100L, 200L, 1_000L)))));
        for (long i = 0; i < 300; i++) {
            smallInLargeNotEquals.add(TupleDomain.withColumnDomains(Map.of(A, Domain.singleValue(BIGINT, i).complement())));
        }
        assertIntersectListMatchesSequential(smallInLargeNotEquals);

        // EquatableValueSet: exclusions only, and mixed inclusions + exclusions where both matter
        List<TupleDomain<ColumnHandle>> equatableExclusions = new ArrayList<>();
        for (long i = 0; i < 50; i++) {
            equatableExclusions.add(TupleDomain.withColumnDomains(Map.of(A, Domain.singleValue(ID, i).complement())));
        }
        assertIntersectListMatchesSequential(equatableExclusions);

        List<TupleDomain<ColumnHandle>> equatableMixed = new ArrayList<>(equatableExclusions);
        equatableMixed.add(TupleDomain.withColumnDomains(Map.of(A, Domain.multipleValues(ID, List.of(10L, 11L, 60L, 70L, 90L)))));
        equatableMixed.add(TupleDomain.withColumnDomains(Map.of(A, Domain.multipleValues(ID, List.of(10L, 11L, 60L, 80L)))));
        assertIntersectListMatchesSequential(equatableMixed);
        assertThat(TupleDomain.intersect(equatableMixed))
                .isEqualTo(TupleDomain.withColumnDomains(Map.of(A, Domain.singleValue(ID, 60L))));

        // AllOrNoneValueSet through the per-column loop
        List<TupleDomain<ColumnHandle>> allOrNoneConflict = List.of(
                TupleDomain.withColumnDomains(Map.of(A, Domain.notNull(HYPER_LOG_LOG))),
                TupleDomain.withColumnDomains(Map.of(A, Domain.notNull(HYPER_LOG_LOG))),
                TupleDomain.withColumnDomains(Map.of(A, Domain.onlyNull(HYPER_LOG_LOG))));
        assertIntersectListMatchesSequential(allOrNoneConflict);
        assertThat(TupleDomain.intersect(allOrNoneConflict)).isEqualTo(TupleDomain.none());

        // Early none rejection on 2nd occurrence before processing subsequent domains
        List<TupleDomain<ColumnHandle>> earlyNoneConflict = List.of(
                TupleDomain.withColumnDomains(Map.of(A, Domain.multipleValues(BIGINT, List.of(1L, 2L, 3L)))),
                TupleDomain.withColumnDomains(Map.of(A, Domain.create(ValueSet.ofRanges(Range.range(BIGINT, 100L, true, 200L, true)), false))),
                TupleDomain.withColumnDomains(Map.of(B, Domain.multipleValues(BIGINT, List.of(10L, 20L, 30L)))));
        assertThat(TupleDomain.intersect(earlyNoneConflict)).isEqualTo(TupleDomain.none());

        // Multi-column key ordering and merged values preserved
        List<TupleDomain<ColumnHandle>> multiColumnDomains = List.of(
                TupleDomain.withColumnDomains(ImmutableMap.of(
                        C, Domain.singleValue(BIGINT, 1L).complement(),
                        A, Domain.create(ValueSet.ofRanges(Range.greaterThan(BIGINT, 0L)), false))),
                TupleDomain.withColumnDomains(ImmutableMap.of(
                        B, Domain.singleValue(BIGINT, 2L).complement(),
                        C, Domain.singleValue(BIGINT, 3L).complement())),
                TupleDomain.withColumnDomains(ImmutableMap.of(
                        A, Domain.create(ValueSet.ofRanges(Range.lessThan(BIGINT, 10L)), false),
                        C, Domain.singleValue(BIGINT, 4L).complement())),
                TupleDomain.withColumnDomains(ImmutableMap.of(
                        C, Domain.singleValue(BIGINT, 5L).complement())));
        TupleDomain<ColumnHandle> multiResult = TupleDomain.intersect(multiColumnDomains);
        assertIntersectListMatchesSequential(multiColumnDomains);
        assertThat(multiResult.getDomains().orElseThrow().keySet()).containsExactly(C, A, B);
        assertThat(multiResult).isEqualTo(TupleDomain.withColumnDomains(ImmutableMap.of(
                C, Domain.multipleValues(BIGINT, List.of(1L, 3L, 4L, 5L)).complement(),
                A, Domain.create(ValueSet.ofRanges(Range.range(BIGINT, 0L, false, 10L, false)), false),
                B, Domain.singleValue(BIGINT, 2L).complement())));
    }

    @Test
    public void testBatchedIntersectionWithOnlyNull()
    {
        TupleDomain<ColumnHandle> distinctFromOne = TupleDomain.withColumnDomains(Map.of(A, Domain.singleValue(BIGINT, 1L).complement()));
        TupleDomain<ColumnHandle> distinctFromTwo = TupleDomain.withColumnDomains(Map.of(A, Domain.singleValue(BIGINT, 2L).complement()));
        TupleDomain<ColumnHandle> onlyNull = TupleDomain.withColumnDomains(Map.of(A, Domain.onlyNull(BIGINT)));
        TupleDomain<ColumnHandle> threeOrNull = TupleDomain.withColumnDomains(Map.of(A, Domain.singleValue(BIGINT, 3L, true)));
        TupleDomain<ColumnHandle> three = TupleDomain.withColumnDomains(Map.of(A, Domain.singleValue(BIGINT, 3L)));

        assertThat(TupleDomain.intersect(List.of(distinctFromOne, distinctFromTwo, onlyNull, threeOrNull))).isEqualTo(onlyNull);
        assertThat(TupleDomain.intersect(List.of(distinctFromOne, distinctFromTwo, onlyNull, three))).isEqualTo(TupleDomain.none());
    }

    @Test
    public void testIntersectListRandomizedParity()
    {
        Random random = new Random(98765);
        List<ColumnHandle> columns = List.of(A, B, C);
        for (int iteration = 0; iteration < 200; iteration++) {
            int count = random.nextInt(12);
            List<TupleDomain<ColumnHandle>> tupleDomains = new ArrayList<>(count);
            for (int i = 0; i < count; i++) {
                int kind = random.nextInt(15);
                if (kind == 0) {
                    tupleDomains.add(TupleDomain.all());
                    continue;
                }
                if (kind == 1) {
                    tupleDomains.add(TupleDomain.none());
                    continue;
                }
                Map<ColumnHandle, Domain> map = new LinkedHashMap<>();
                for (ColumnHandle column : columns) {
                    if (random.nextBoolean()) {
                        if (column.equals(A)) {
                            map.put(column, randomBigintDomain(random));
                        }
                        else if (column.equals(B)) {
                            map.put(column, randomDoubleDomain(random));
                        }
                        else {
                            map.put(column, randomEquatableDomain(random));
                        }
                    }
                }
                tupleDomains.add(TupleDomain.withColumnDomains(map));
            }
            assertIntersectListMatchesSequential(tupleDomains, "iteration %d: %s".formatted(iteration, tupleDomains));
        }
    }

    private static void assertIntersectListMatchesSequential(List<TupleDomain<ColumnHandle>> tupleDomains)
    {
        assertIntersectListMatchesSequential(tupleDomains, tupleDomains.toString());
    }

    private static void assertIntersectListMatchesSequential(List<TupleDomain<ColumnHandle>> tupleDomains, String description)
    {
        TupleDomain<ColumnHandle> expected = TupleDomain.all();
        for (TupleDomain<ColumnHandle> domain : tupleDomains) {
            expected = expected.intersect(domain);
        }
        TupleDomain<ColumnHandle> actual = TupleDomain.intersect(tupleDomains);
        assertThat(actual).as(description).isEqualTo(expected);
        assertThat(actual.hashCode()).as(description).isEqualTo(expected.hashCode());
    }

    private static Domain randomBigintDomain(Random random)
    {
        boolean nullAllowed = random.nextBoolean();
        int kind = random.nextInt(6);
        long value = random.nextInt(10) - 5L;
        return switch (kind) {
            case 0 -> Domain.create(ValueSet.none(BIGINT), nullAllowed);
            case 1 -> Domain.create(ValueSet.all(BIGINT), nullAllowed);
            case 2 -> Domain.create(ValueSet.of(BIGINT, value).complement(), nullAllowed);
            case 3 -> Domain.create(ValueSet.ofRanges(Range.greaterThan(BIGINT, value)), nullAllowed);
            case 4 -> Domain.create(ValueSet.ofRanges(Range.lessThan(BIGINT, value), Range.greaterThan(BIGINT, value + 2)), nullAllowed);
            default -> Domain.create(ValueSet.of(BIGINT, value, value + 2, value + 4), nullAllowed);
        };
    }

    private static Domain randomDoubleDomain(Random random)
    {
        boolean nullAllowed = random.nextBoolean();
        double[] values = {Double.NEGATIVE_INFINITY, -1.0, -0.0, 0.0, 1.0, 2.0, Double.POSITIVE_INFINITY, Double.NaN};
        double value = values[random.nextInt(values.length)];
        int kind = random.nextInt(5);
        return switch (kind) {
            case 0 -> Domain.create(ValueSet.none(DOUBLE), nullAllowed);
            case 1 -> Domain.create(ValueSet.of(DOUBLE, value), nullAllowed);
            case 2 -> Domain.create(ValueSet.of(DOUBLE, value).complement(), nullAllowed);
            case 3 -> Domain.create(ValueSet.of(DOUBLE, value, Double.NaN), nullAllowed);
            default -> Domain.create(ValueSet.ofRanges(Range.greaterThanOrEqual(DOUBLE, -1.0)), nullAllowed);
        };
    }

    private static Domain randomEquatableDomain(Random random)
    {
        boolean nullAllowed = random.nextBoolean();
        long value = random.nextInt(6);
        int kind = random.nextInt(5);
        return switch (kind) {
            case 0 -> Domain.create(ValueSet.none(ID), nullAllowed);
            case 1 -> Domain.create(ValueSet.all(ID), nullAllowed);
            case 2 -> Domain.create(ValueSet.of(ID, value).complement(), nullAllowed);
            case 3 -> Domain.create(ValueSet.of(ID, value, value + 1, value + 2), nullAllowed);
            default -> Domain.create(ValueSet.of(ID, value, value + 3).complement(), nullAllowed);
        };
    }

    @Test
    public void testNoneIntersection()
    {
        assertThat(TupleDomain.none().intersect(all())).isEqualTo(TupleDomain.none());
        assertThat(all().intersect(TupleDomain.none())).isEqualTo(TupleDomain.none());
        assertThat(TupleDomain.none().intersect(TupleDomain.none())).isEqualTo(TupleDomain.none());
        assertThat(TupleDomain.withColumnDomains(ImmutableMap.of(A, Domain.onlyNull(BIGINT)))
                .intersect(TupleDomain.withColumnDomains(ImmutableMap.of(A, Domain.notNull(BIGINT))))).isEqualTo(TupleDomain.<ColumnHandle>none());
    }

    @Test
    public void testMismatchedColumnIntersection()
    {
        TupleDomain<ColumnHandle> tupleDomain1 = TupleDomain.withColumnDomains(
                ImmutableMap.of(
                        A, Domain.all(DOUBLE),
                        B, Domain.singleValue(VARCHAR, utf8Slice("value"))));

        TupleDomain<ColumnHandle> tupleDomain2 = TupleDomain.withColumnDomains(
                ImmutableMap.of(
                        A, Domain.create(ValueSet.ofRanges(Range.greaterThanOrEqual(DOUBLE, 0.0)), true),
                        C, Domain.singleValue(BIGINT, 1L)));

        TupleDomain<ColumnHandle> expectedTupleDomain = TupleDomain.withColumnDomains(ImmutableMap.of(
                A, Domain.create(ValueSet.ofRanges(Range.greaterThanOrEqual(DOUBLE, 0.0)), true),
                B, Domain.singleValue(VARCHAR, utf8Slice("value")),
                C, Domain.singleValue(BIGINT, 1L)));

        assertThat(tupleDomain1.intersect(tupleDomain2)).isEqualTo(expectedTupleDomain);
    }

    @Test
    public void testIntersectResultType()
    {
        TupleDomain<Number> numberDomain = TupleDomain.withColumnDomains(Map.of(10, Domain.singleValue(BIGINT, 42L)));
        TupleDomain<Integer> integerDomain = TupleDomain.withColumnDomains(Map.of(10, Domain.multipleValues(BIGINT, List.of(41L, 42L, 42L))));
        // Declare explicit variable to verify assignability from the derived type of TupleDomain.intersect
        TupleDomain<Number> intersection = numberDomain.intersect(integerDomain);
        assertThat(intersection).isEqualTo(numberDomain);
        // Sadly, this cannot be made to work:
        //   intersection = integerDomain.intersect(numberDomain)
        // but this can:
        intersection = TupleDomain.intersect(List.of(integerDomain, numberDomain));
        assertThat(intersection).isEqualTo(numberDomain);
    }

    @Test
    public void testColumnWiseUnion()
    {
        TupleDomain<ColumnHandle> tupleDomain1 = TupleDomain.withColumnDomains(
                ImmutableMap.<ColumnHandle, Domain>builder()
                        .put(A, Domain.all(VARCHAR))
                        .put(B, Domain.notNull(DOUBLE))
                        .put(C, Domain.onlyNull(BIGINT))
                        .put(D, Domain.singleValue(BIGINT, 1L))
                        .put(E, Domain.create(ValueSet.ofRanges(Range.greaterThanOrEqual(DOUBLE, 0.0)), true))
                        .buildOrThrow());

        TupleDomain<ColumnHandle> tupleDomain2 = TupleDomain.withColumnDomains(
                ImmutableMap.<ColumnHandle, Domain>builder()
                        .put(A, Domain.singleValue(VARCHAR, utf8Slice("value")))
                        .put(B, Domain.singleValue(DOUBLE, 0.0))
                        .put(C, Domain.notNull(BIGINT))
                        .put(D, Domain.singleValue(BIGINT, 1L))
                        .put(E, Domain.create(ValueSet.ofRanges(Range.lessThan(DOUBLE, 10.0)), false))
                        .buildOrThrow());

        TupleDomain<ColumnHandle> expectedTupleDomain = TupleDomain.withColumnDomains(
                ImmutableMap.<ColumnHandle, Domain>builder()
                        .put(A, Domain.all(VARCHAR))
                        .put(B, Domain.notNull(DOUBLE))
                        .put(C, Domain.all(BIGINT))
                        .put(D, Domain.singleValue(BIGINT, 1L))
                        .put(E, Domain.singleValue(DOUBLE, Double.NaN).complement())
                        .buildOrThrow());

        assertThat(columnWiseUnion(tupleDomain1, tupleDomain2)).isEqualTo(expectedTupleDomain);
    }

    @Test
    public void testNoneColumnWiseUnion()
    {
        assertThat(columnWiseUnion(TupleDomain.none(), all())).isEqualTo(all());
        assertThat(columnWiseUnion(all(), TupleDomain.none())).isEqualTo(all());
        assertThat(columnWiseUnion(TupleDomain.none(), TupleDomain.none())).isEqualTo(TupleDomain.none());
        assertThat(columnWiseUnion(
                TupleDomain.withColumnDomains(ImmutableMap.of(A, Domain.onlyNull(BIGINT))),
                TupleDomain.withColumnDomains(ImmutableMap.of(A, Domain.notNull(BIGINT))))).isEqualTo(TupleDomain.<ColumnHandle>all());
    }

    @Test
    public void testMismatchedColumnWiseUnion()
    {
        TupleDomain<ColumnHandle> tupleDomain1 = TupleDomain.withColumnDomains(
                ImmutableMap.of(
                        A, Domain.all(DOUBLE),
                        B, Domain.singleValue(VARCHAR, utf8Slice("value"))));

        TupleDomain<ColumnHandle> tupleDomain2 = TupleDomain.withColumnDomains(
                ImmutableMap.of(
                        A, Domain.create(ValueSet.ofRanges(Range.greaterThanOrEqual(DOUBLE, 0.0)), true),
                        C, Domain.singleValue(BIGINT, 1L)));

        TupleDomain<ColumnHandle> expectedTupleDomain = TupleDomain.withColumnDomains(ImmutableMap.of(A, Domain.all(DOUBLE)));

        assertThat(columnWiseUnion(tupleDomain1, tupleDomain2)).isEqualTo(expectedTupleDomain);
    }

    @Test
    public void testOverlaps()
    {
        TupleDomain<ColumnHandle> emptyTupleDomain = TupleDomain.withColumnDomains(
                Map.of(A, Domain.create(ValueSet.copyOf(BIGINT, List.of()), false)));
        assertThat(emptyTupleDomain.overlaps(emptyTupleDomain)).isEqualTo(false);

        verifyOverlaps(ImmutableMap.of(), ImmutableMap.of(), true);

        verifyOverlaps(
                ImmutableMap.of(),
                ImmutableMap.of(A, Domain.singleValue(BIGINT, 0L)),
                true);

        verifyOverlaps(
                ImmutableMap.of(),
                ImmutableMap.of(A, Domain.none(BIGINT)),
                false);

        verifyOverlaps(
                ImmutableMap.of(A, Domain.none(BIGINT)),
                ImmutableMap.of(A, Domain.none(BIGINT)),
                false);

        verifyOverlaps(
                ImmutableMap.of(A, Domain.all(BIGINT)),
                ImmutableMap.of(A, Domain.all(BIGINT)),
                true);

        verifyOverlaps(
                ImmutableMap.of(A, Domain.singleValue(BIGINT, 1L)),
                ImmutableMap.of(A, Domain.singleValue(BIGINT, 1L)),
                true);

        verifyOverlaps(
                ImmutableMap.of(A, Domain.singleValue(BIGINT, 1L)),
                ImmutableMap.of(B, Domain.singleValue(VARCHAR, utf8Slice("value"))),
                true);

        verifyOverlaps(
                ImmutableMap.of(A, Domain.singleValue(BIGINT, 1L)),
                ImmutableMap.of(A, Domain.all(BIGINT)),
                true);

        verifyOverlaps(
                ImmutableMap.of(A, Domain.singleValue(BIGINT, 1L)),
                ImmutableMap.of(A, Domain.singleValue(BIGINT, 2L)),
                false);

        verifyOverlaps(
                ImmutableMap.of(
                        A, Domain.singleValue(BIGINT, 1L),
                        B, Domain.singleValue(BIGINT, 1L)),
                ImmutableMap.of(
                        A, Domain.singleValue(BIGINT, 1L),
                        B, Domain.singleValue(BIGINT, 2L)),
                false);

        verifyOverlaps(
                ImmutableMap.of(
                        A, Domain.singleValue(BIGINT, 1L),
                        B, Domain.singleValue(BIGINT, 1L)),
                ImmutableMap.of(
                        B, Domain.singleValue(BIGINT, 1L)),
                true);

        verifyOverlaps(
                ImmutableMap.of(
                        A, Domain.singleValue(BIGINT, 1L),
                        B, Domain.singleValue(BIGINT, 1L)),
                ImmutableMap.of(
                        B, Domain.singleValue(BIGINT, 2L)),
                false);

        verifyOverlaps(
                ImmutableMap.of(
                        A, Domain.singleValue(BIGINT, 1L)),
                ImmutableMap.of(
                        B, Domain.singleValue(BIGINT, 2L)),
                true);

        verifyOverlaps(
                ImmutableMap.of(
                        A, Domain.singleValue(BIGINT, 1L),
                        B, Domain.all(BIGINT)),
                ImmutableMap.of(
                        A, Domain.singleValue(BIGINT, 1L),
                        B, Domain.singleValue(BIGINT, 2L)),
                true);
    }

    @Test
    public void testContains()
    {
        assertThat(contains(
                ImmutableMap.of(),
                ImmutableMap.of())).isTrue();

        assertThat(contains(
                ImmutableMap.of(),
                ImmutableMap.of(A, Domain.none(BIGINT)))).isTrue();

        assertThat(contains(
                ImmutableMap.of(),
                ImmutableMap.of(A, Domain.all(BIGINT)))).isTrue();

        assertThat(contains(
                ImmutableMap.of(),
                ImmutableMap.of(A, Domain.singleValue(DOUBLE, 0.0)))).isTrue();

        assertThat(contains(
                ImmutableMap.of(A, Domain.none(BIGINT)),
                ImmutableMap.of())).isFalse();

        assertThat(contains(
                ImmutableMap.of(A, Domain.none(BIGINT)),
                ImmutableMap.of(A, Domain.none(BIGINT)))).isTrue();

        assertThat(contains(
                ImmutableMap.of(A, Domain.none(BIGINT)),
                ImmutableMap.of(A, Domain.all(BIGINT)))).isFalse();

        assertThat(contains(
                ImmutableMap.of(A, Domain.none(BIGINT)),
                ImmutableMap.of(A, Domain.singleValue(BIGINT, 0L)))).isFalse();

        assertThat(contains(
                ImmutableMap.of(A, Domain.all(BIGINT)),
                ImmutableMap.of())).isTrue();

        assertThat(contains(
                ImmutableMap.of(A, Domain.all(BIGINT)),
                ImmutableMap.of(A, Domain.none(BIGINT)))).isTrue();

        assertThat(contains(
                ImmutableMap.of(A, Domain.all(BIGINT)),
                ImmutableMap.of(A, Domain.all(BIGINT)))).isTrue();

        assertThat(contains(
                ImmutableMap.of(A, Domain.all(BIGINT)),
                ImmutableMap.of(A, Domain.singleValue(BIGINT, 0L)))).isTrue();

        assertThat(contains(
                ImmutableMap.of(A, Domain.singleValue(BIGINT, 0L)),
                ImmutableMap.of())).isFalse();

        assertThat(contains(
                ImmutableMap.of(A, Domain.singleValue(BIGINT, 0L)),
                ImmutableMap.of(A, Domain.none(BIGINT)))).isTrue();

        assertThat(contains(
                ImmutableMap.of(A, Domain.singleValue(BIGINT, 0L)),
                ImmutableMap.of(A, Domain.all(BIGINT)))).isFalse();

        assertThat(contains(
                ImmutableMap.of(A, Domain.singleValue(BIGINT, 0L)),
                ImmutableMap.of(A, Domain.singleValue(BIGINT, 0L)))).isTrue();

        assertThat(contains(
                ImmutableMap.of(A, Domain.singleValue(BIGINT, 0L)),
                ImmutableMap.of(B, Domain.singleValue(VARCHAR, utf8Slice("value"))))).isFalse();

        assertThat(contains(
                ImmutableMap.of(
                        A, Domain.singleValue(BIGINT, 0L),
                        B, Domain.singleValue(VARCHAR, utf8Slice("value"))),
                ImmutableMap.of(B, Domain.singleValue(VARCHAR, utf8Slice("value"))))).isFalse();

        assertThat(contains(
                ImmutableMap.of(
                        A, Domain.singleValue(BIGINT, 0L),
                        B, Domain.singleValue(VARCHAR, utf8Slice("value"))),
                ImmutableMap.of(B, Domain.none(VARCHAR)))).isTrue();

        assertThat(contains(
                ImmutableMap.of(
                        A, Domain.singleValue(BIGINT, 0L),
                        B, Domain.singleValue(VARCHAR, utf8Slice("value"))),
                ImmutableMap.of(
                        A, Domain.singleValue(BIGINT, 1L),
                        B, Domain.none(VARCHAR)))).isTrue();

        assertThat(contains(
                ImmutableMap.of(
                        B, Domain.singleValue(VARCHAR, utf8Slice("value"))),
                ImmutableMap.of(
                        A, Domain.singleValue(BIGINT, 0L),
                        B, Domain.singleValue(VARCHAR, utf8Slice("value"))))).isTrue();

        assertThat(contains(
                ImmutableMap.of(
                        A, Domain.all(BIGINT),
                        B, Domain.singleValue(VARCHAR, utf8Slice("value"))),
                ImmutableMap.of(
                        A, Domain.singleValue(BIGINT, 0L),
                        B, Domain.singleValue(VARCHAR, utf8Slice("value"))))).isTrue();

        assertThat(contains(
                ImmutableMap.of(
                        A, Domain.all(BIGINT),
                        B, Domain.singleValue(VARCHAR, utf8Slice("value"))),
                ImmutableMap.of(
                        A, Domain.singleValue(BIGINT, 0L),
                        B, Domain.singleValue(VARCHAR, utf8Slice("value2"))))).isFalse();

        assertThat(contains(
                ImmutableMap.of(
                        A, Domain.all(BIGINT),
                        B, Domain.singleValue(VARCHAR, utf8Slice("value"))),
                ImmutableMap.of(
                        A, Domain.singleValue(BIGINT, 0L),
                        B, Domain.singleValue(VARCHAR, utf8Slice("value2")),
                        C, Domain.none(VARCHAR)))).isTrue();

        assertThat(contains(
                ImmutableMap.of(
                        A, Domain.all(BIGINT),
                        B, Domain.singleValue(VARCHAR, utf8Slice("value")),
                        C, Domain.none(VARCHAR)),
                ImmutableMap.of(
                        A, Domain.singleValue(BIGINT, 0L),
                        B, Domain.singleValue(VARCHAR, utf8Slice("value2"))))).isFalse();

        assertThat(contains(
                ImmutableMap.of(
                        A, Domain.all(BIGINT),
                        B, Domain.singleValue(VARCHAR, utf8Slice("value")),
                        C, Domain.none(VARCHAR)),
                ImmutableMap.of(
                        A, Domain.singleValue(BIGINT, 0L),
                        B, Domain.none(VARCHAR)))).isTrue();

        assertThat(contains(
                ImmutableMap.of(A, Domain.singleValue(DOUBLE, 0.0)),
                ImmutableMap.of(A, Domain.singleValue(DOUBLE, -0.0))))
                .isTrue();

        assertThat(contains(
                ImmutableMap.of(A, Domain.singleValue(DOUBLE, -0.0)),
                ImmutableMap.of(A, Domain.singleValue(DOUBLE, 0.0))))
                .isTrue();
    }

    @Test
    public void testEquals()
    {
        assertThat(equals(
                ImmutableMap.of(),
                ImmutableMap.of())).isTrue();

        assertThat(equals(
                ImmutableMap.of(),
                ImmutableMap.of(A, Domain.all(BIGINT)))).isTrue();

        assertThat(equals(
                ImmutableMap.of(),
                ImmutableMap.of(A, Domain.none(BIGINT)))).isFalse();

        assertThat(equals(
                ImmutableMap.of(),
                ImmutableMap.of(A, Domain.singleValue(BIGINT, 0L)))).isFalse();

        assertThat(equals(
                ImmutableMap.of(A, Domain.all(BIGINT)),
                ImmutableMap.of(A, Domain.all(BIGINT)))).isTrue();

        assertThat(equals(
                ImmutableMap.of(A, Domain.all(BIGINT)),
                ImmutableMap.of(A, Domain.none(BIGINT)))).isFalse();

        assertThat(equals(
                ImmutableMap.of(A, Domain.all(BIGINT)),
                ImmutableMap.of(A, Domain.singleValue(BIGINT, 0L)))).isFalse();

        assertThat(equals(
                ImmutableMap.of(A, Domain.none(BIGINT)),
                ImmutableMap.of(A, Domain.none(BIGINT)))).isTrue();

        assertThat(equals(
                ImmutableMap.of(A, Domain.none(BIGINT)),
                ImmutableMap.of(A, Domain.singleValue(BIGINT, 0L)))).isFalse();

        assertThat(equals(
                ImmutableMap.of(A, Domain.singleValue(BIGINT, 0L)),
                ImmutableMap.of(A, Domain.singleValue(BIGINT, 0L)))).isTrue();

        assertThat(equals(
                ImmutableMap.of(A, Domain.singleValue(BIGINT, 0L)),
                ImmutableMap.of(B, Domain.singleValue(BIGINT, 0L)))).isFalse();

        assertThat(equals(
                ImmutableMap.of(A, Domain.singleValue(BIGINT, 0L)),
                ImmutableMap.of(A, Domain.singleValue(BIGINT, 1L)))).isFalse();

        assertThat(equals(
                ImmutableMap.of(A, Domain.all(BIGINT)),
                ImmutableMap.of(B, Domain.all(VARCHAR)))).isTrue();

        assertThat(equals(
                ImmutableMap.of(A, Domain.none(BIGINT)),
                ImmutableMap.of(B, Domain.none(VARCHAR)))).isTrue();

        assertThat(equals(
                ImmutableMap.of(A, Domain.none(BIGINT)),
                ImmutableMap.of(
                        A, Domain.singleValue(BIGINT, 0L),
                        B, Domain.none(VARCHAR)))).isTrue();

        assertThat(equals(
                ImmutableMap.of(
                        A, Domain.singleValue(BIGINT, 1L)),
                ImmutableMap.of(
                        A, Domain.singleValue(BIGINT, 0L),
                        B, Domain.none(VARCHAR)))).isFalse();

        assertThat(equals(
                ImmutableMap.of(
                        A, Domain.singleValue(BIGINT, 1L),
                        C, Domain.none(DOUBLE)),
                ImmutableMap.of(
                        A, Domain.singleValue(BIGINT, 0L),
                        B, Domain.none(VARCHAR)))).isTrue();

        assertThat(equals(
                ImmutableMap.of(
                        A, Domain.singleValue(BIGINT, 0L),
                        B, Domain.all(DOUBLE)),
                ImmutableMap.of(
                        A, Domain.singleValue(BIGINT, 0L),
                        B, Domain.all(DOUBLE)))).isTrue();

        assertThat(equals(
                ImmutableMap.of(
                        A, Domain.singleValue(BIGINT, 0L),
                        B, Domain.all(VARCHAR)),
                ImmutableMap.of(
                        A, Domain.singleValue(BIGINT, 0L),
                        C, Domain.all(DOUBLE)))).isTrue();

        assertThat(equals(
                ImmutableMap.of(
                        A, Domain.singleValue(BIGINT, 0L),
                        B, Domain.all(VARCHAR)),
                ImmutableMap.of(
                        A, Domain.singleValue(BIGINT, 1L),
                        C, Domain.all(DOUBLE)))).isFalse();

        assertThat(equals(
                ImmutableMap.of(
                        A, Domain.singleValue(BIGINT, 0L),
                        B, Domain.all(VARCHAR)),
                ImmutableMap.of(
                        A, Domain.singleValue(BIGINT, 0L),
                        C, Domain.singleValue(DOUBLE, 0.0)))).isFalse();

        assertThat(equals(
                ImmutableMap.of(A, Domain.singleValue(DOUBLE, 0.0)),
                ImmutableMap.of(A, Domain.singleValue(DOUBLE, -0.0))))
                .isTrue();
    }

    @Test
    public void testIsNone()
    {
        assertThat(TupleDomain.withColumnDomains(ImmutableMap.<ColumnHandle, Domain>of()).isNone()).isFalse();
        assertThat(TupleDomain.withColumnDomains(ImmutableMap.of(A, Domain.singleValue(BIGINT, 0L))).isNone()).isFalse();
        assertThat(TupleDomain.withColumnDomains(ImmutableMap.of(A, Domain.none(BIGINT))).isNone()).isTrue();
        assertThat(TupleDomain.withColumnDomains(ImmutableMap.of(A, Domain.all(BIGINT))).isNone()).isFalse();
        assertThat(TupleDomain.withColumnDomains(ImmutableMap.of(A, Domain.all(BIGINT), B, Domain.none(BIGINT))).isNone()).isTrue();
    }

    @Test
    public void testIsAll()
    {
        assertThat(TupleDomain.withColumnDomains(ImmutableMap.<ColumnHandle, Domain>of()).isAll()).isTrue();
        assertThat(TupleDomain.withColumnDomains(ImmutableMap.of(A, Domain.singleValue(BIGINT, 0L))).isAll()).isFalse();
        assertThat(TupleDomain.withColumnDomains(ImmutableMap.of(A, Domain.all(BIGINT))).isAll()).isTrue();
        assertThat(TupleDomain.withColumnDomains(ImmutableMap.of(A, Domain.singleValue(BIGINT, 0L), B, Domain.all(BIGINT))).isAll()).isFalse();
    }

    @Test
    public void testExtractFixedValues()
    {
        assertThat(TupleDomain.extractFixedValues(TupleDomain.withColumnDomains(
                ImmutableMap.<ColumnHandle, Domain>builder()
                        .put(A, Domain.all(DOUBLE))
                        .put(B, Domain.singleValue(VARCHAR, utf8Slice("value")))
                        .put(C, Domain.onlyNull(BIGINT))
                        .put(D, Domain.create(ValueSet.ofRanges(Range.equal(BIGINT, 1L)), true))
                        .buildOrThrow())).get()).isEqualTo(ImmutableMap.of(
                B, NullableValue.of(VARCHAR, utf8Slice("value")),
                C, NullableValue.asNull(BIGINT)));
    }

    @Test
    public void testExtractFixedValuesFromNone()
    {
        assertThat(TupleDomain.extractFixedValues(TupleDomain.none())).isEmpty();
    }

    @Test
    public void testExtractFixedValuesFromAll()
    {
        assertThat(TupleDomain.extractFixedValues(all()).get()).isEqualTo(ImmutableMap.of());
    }

    @Test
    public void testSingleValuesMapToDomain()
    {
        assertThat(TupleDomain.fromFixedValues(
                ImmutableMap.<ColumnHandle, NullableValue>builder()
                        .put(A, NullableValue.of(BIGINT, 1L))
                        .put(B, NullableValue.of(VARCHAR, utf8Slice("value")))
                        .put(C, NullableValue.of(DOUBLE, 0.01))
                        .put(D, NullableValue.asNull(BOOLEAN))
                        .buildOrThrow())).isEqualTo(TupleDomain.withColumnDomains(ImmutableMap.<ColumnHandle, Domain>builder()
                .put(A, Domain.singleValue(BIGINT, 1L))
                .put(B, Domain.singleValue(VARCHAR, utf8Slice("value")))
                .put(C, Domain.singleValue(DOUBLE, 0.01))
                .put(D, Domain.onlyNull(BOOLEAN))
                .buildOrThrow()));
    }

    @Test
    public void testEmptySingleValuesMapToDomain()
    {
        assertThat(TupleDomain.fromFixedValues(ImmutableMap.of())).isEqualTo(all());
    }

    @Test
    public void testJsonSerialization()
            throws Exception
    {
        JsonMapper mapper = new JsonMapperProvider()
                .withJsonDeserializers(Map.of(
                        Type.class, new TestingTypeDeserializer(new TestingTypeManager()),
                        Block.class, new TestingBlockJsonSerde.Deserializer(new TestingBlockEncodingSerde()),
                        ColumnHandle.class, new ValueDeserializer<ColumnHandle>()
                        {
                            @Override
                            public ColumnHandle deserialize(JsonParser parser, DeserializationContext context)
                            {
                                return context.readValue(parser, TestingColumnHandle.class);
                            }
                        }))
                .withJsonSerializers(Map.of(
                        Block.class, new TestingBlockJsonSerde.Serializer(new TestingBlockEncodingSerde())))
                .get();

        TupleDomain<ColumnHandle> tupleDomain = TupleDomain.all();
        assertThat(tupleDomain).isEqualTo(mapper.readValue(mapper.writeValueAsString(tupleDomain), new TypeReference<TupleDomain<ColumnHandle>>() {}));

        tupleDomain = TupleDomain.none();
        assertThat(tupleDomain).isEqualTo(mapper.readValue(mapper.writeValueAsString(tupleDomain), new TypeReference<TupleDomain<ColumnHandle>>() {}));

        tupleDomain = TupleDomain.fromFixedValues(ImmutableMap.of(A, NullableValue.of(BIGINT, 1L), B, NullableValue.asNull(VARCHAR)));
        assertThat(tupleDomain).isEqualTo(mapper.readValue(mapper.writeValueAsString(tupleDomain), new TypeReference<TupleDomain<ColumnHandle>>() {}));
    }

    @Test
    public void testTransformKeys()
    {
        Map<Integer, Domain> domains = ImmutableMap.<Integer, Domain>builder()
                .put(1, Domain.singleValue(BIGINT, 1L))
                .put(2, Domain.singleValue(BIGINT, 2L))
                .put(3, Domain.singleValue(BIGINT, 3L))
                .buildOrThrow();

        TupleDomain<Integer> domain = TupleDomain.withColumnDomains(domains);
        TupleDomain<String> transformed = domain.transformKeys(Object::toString);

        Map<String, Domain> expected = ImmutableMap.<String, Domain>builder()
                .put("1", Domain.singleValue(BIGINT, 1L))
                .put("2", Domain.singleValue(BIGINT, 2L))
                .put("3", Domain.singleValue(BIGINT, 3L))
                .buildOrThrow();

        assertThat(transformed.getDomains().get()).isEqualTo(expected);
    }

    @Test
    public void testTransformKeysFailsWithNonUniqueMapping()
    {
        Map<Integer, Domain> domains = ImmutableMap.<Integer, Domain>builder()
                .put(1, Domain.singleValue(BIGINT, 1L))
                .put(2, Domain.singleValue(BIGINT, 2L))
                .put(3, Domain.singleValue(BIGINT, 3L))
                .buildOrThrow();

        TupleDomain<Integer> domain = TupleDomain.withColumnDomains(domains);

        assertThatThrownBy(() -> domain.transformKeys(_ -> "x"))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("Every argument must have a unique mapping. 2 maps to [ SortedRangeSet[type=bigint, ranges=1, {[2]}] ] and [ SortedRangeSet[type=bigint, ranges=1, {[1]}] ]");
    }

    /**
     * Ensure {@link TupleDomain#transformKeys(Function)} fails when the function returns {@code null}.
     * {@code null}-friendliness could be a source of potential bugs. For example code like
     * <pre>{@code
     * TupleDomain<Symbol> tupleDomain = ...;
     * TupleDomain<ColumnHandle> converted = tupleDomain.transform(tableScan.getAssignments()::get);
     * }</pre>
     * would silently drops information about correlated symbols.
     */
    @Test
    public void testTransformKeysRejectsNull()
    {
        Map<Integer, Domain> domains = ImmutableMap.<Integer, Domain>builder()
                .put(1, Domain.singleValue(BIGINT, 1L))
                .put(2, Domain.singleValue(BIGINT, 2L))
                .put(3, Domain.singleValue(BIGINT, 3L))
                .buildOrThrow();

        TupleDomain<Integer> domain = TupleDomain.withColumnDomains(domains);

        assertThatThrownBy(() -> domain.transformKeys(input -> input == 2 ? null : input))
                .isInstanceOf(NullPointerException.class)
                .hasMessageMatching("mapping function \\S+ returned null for 2");
    }

    @Test
    public void testAsPredicate()
    {
        NullableValue doubleNull = NullableValue.asNull(DOUBLE);
        NullableValue doubleZero = NullableValue.of(DOUBLE, 0.0);
        NullableValue doubleOne = NullableValue.of(DOUBLE, 1.0);

        ValueSet doublePositiveValues = ValueSet.ofRanges(Range.greaterThan(DOUBLE, 0.0));

        TupleDomain<ColumnHandle> aJustZero = TupleDomain.withColumnDomains(Map.of(A, Domain.singleValue(DOUBLE, 0.0)));
        TupleDomain<ColumnHandle> aJustNull = TupleDomain.withColumnDomains(Map.of(A, Domain.onlyNull(DOUBLE)));
        TupleDomain<ColumnHandle> aZeroAndNull = TupleDomain.withColumnDomains(Map.of(A, Domain.create(ValueSet.of(DOUBLE, 0.0), true)));
        TupleDomain<ColumnHandle> aPositive = TupleDomain.withColumnDomains(Map.of(A, Domain.create(doublePositiveValues, false)));
        TupleDomain<ColumnHandle> bPositive = TupleDomain.withColumnDomains(Map.of(B, Domain.create(doublePositiveValues, false)));
        TupleDomain<ColumnHandle> abPositive = TupleDomain.withColumnDomains(Map.of(
                A, Domain.create(doublePositiveValues, false),
                B, Domain.create(doublePositiveValues, false)));

        // all
        testAsPredicate(TupleDomain.all(), Map.of(), true);
        testAsPredicate(TupleDomain.all(), Map.of(A, doubleZero), true);
        testAsPredicate(TupleDomain.all(), Map.of(A, doubleNull), true);

        // none
        testAsPredicate(TupleDomain.none(), Map.of(), false);
        testAsPredicate(TupleDomain.none(), Map.of(A, doubleZero), false);
        testAsPredicate(TupleDomain.none(), Map.of(A, doubleNull), false);

        // empty bindings
        testAsPredicate(aJustZero, Map.of(), true);
        testAsPredicate(aJustNull, Map.of(), true);
        testAsPredicate(aPositive, Map.of(), true);
        testAsPredicate(bPositive, Map.of(), true);
        testAsPredicate(abPositive, Map.of(), true);

        // constraint on same column
        testAsPredicate(aJustZero, Map.of(A, doubleZero), true);
        testAsPredicate(aJustZero, Map.of(A, doubleNull), false);

        testAsPredicate(aJustNull, Map.of(A, doubleZero), false);
        testAsPredicate(aJustNull, Map.of(A, doubleNull), true);

        testAsPredicate(aZeroAndNull, Map.of(A, doubleZero), true);
        testAsPredicate(aZeroAndNull, Map.of(A, doubleNull), true);

        testAsPredicate(aPositive, Map.of(A, doubleZero), false);
        testAsPredicate(aPositive, Map.of(A, doubleNull), false);

        // constraint on different column
        testAsPredicate(bPositive, Map.of(A, doubleZero), true);
        testAsPredicate(bPositive, Map.of(A, doubleNull), true);

        // constraint and binding keys intersecting
        testAsPredicate(
                abPositive,
                Map.of(
                        B, doubleZero,
                        C, doubleOne),
                false);
        testAsPredicate(
                abPositive,
                Map.of(
                        B, doubleOne,
                        C, doubleOne),
                true);
        testAsPredicate(
                abPositive,
                Map.of(
                        B, doubleOne,
                        C, doubleZero),
                true);
    }

    @Test
    public void testStrictUnionEmptyList()
    {
        assertThat(strictUnion(List.of())).isEqualTo(Optional.of(TupleDomain.none()));
    }

    @Test
    public void testStrictUnionAllNone()
    {
        assertThat(strictUnion(List.of(TupleDomain.none(), TupleDomain.none())))
                .isEqualTo(Optional.of(TupleDomain.none()));
    }

    @Test
    public void testStrictUnionOneIsSuperSet()
    {
        TupleDomain<ColumnHandle> narrow = TupleDomain.withColumnDomains(
                ImmutableMap.of(A, Domain.singleValue(BIGINT, 1L)));
        TupleDomain<ColumnHandle> wide = TupleDomain.withColumnDomains(
                ImmutableMap.of(A, Domain.create(ValueSet.ofRanges(Range.range(BIGINT, 0L, true, 10L, true)), false)));

        assertThat(strictUnion(List.of(narrow, wide)))
                .isEqualTo(Optional.of(columnWiseUnion(narrow, wide)));
    }

    @Test
    public void testStrictUnionSingleMatchingColumn()
    {
        TupleDomain<ColumnHandle> domain1 = TupleDomain.withColumnDomains(
                ImmutableMap.of(A, Domain.singleValue(BIGINT, 1L)));
        TupleDomain<ColumnHandle> domain2 = TupleDomain.withColumnDomains(
                ImmutableMap.of(A, Domain.singleValue(BIGINT, 2L)));

        Optional<TupleDomain<ColumnHandle>> result = strictUnion(List.of(domain1, domain2));
        assertThat(result).isPresent();
        assertThat(result.get()).isEqualTo(columnWiseUnion(domain1, domain2));
    }

    @Test
    public void testStrictUnionMultipleColumnsNotExact()
    {
        TupleDomain<ColumnHandle> domain1 = TupleDomain.withColumnDomains(
                ImmutableMap.of(
                        A, Domain.singleValue(BIGINT, 1L),
                        B, Domain.singleValue(BIGINT, 2L)));
        TupleDomain<ColumnHandle> domain2 = TupleDomain.withColumnDomains(
                ImmutableMap.of(
                        A, Domain.singleValue(BIGINT, 2L),
                        B, Domain.singleValue(BIGINT, 3L)));

        assertThat(strictUnion(List.of(domain1, domain2))).isEmpty();
    }

    @Test
    public void testStrictUnionDifferentSingleColumns()
    {
        TupleDomain<ColumnHandle> domain1 = TupleDomain.withColumnDomains(
                ImmutableMap.of(A, Domain.singleValue(BIGINT, 1L)));
        TupleDomain<ColumnHandle> domain2 = TupleDomain.withColumnDomains(
                ImmutableMap.of(B, Domain.singleValue(BIGINT, 2L)));

        assertThat(strictUnion(List.of(domain1, domain2))).isEmpty();
    }

    @Test
    public void testStrictUnionWithNoneAmongOthers()
    {
        TupleDomain<ColumnHandle> domain1 = TupleDomain.withColumnDomains(
                ImmutableMap.of(A, Domain.singleValue(BIGINT, 1L)));
        TupleDomain<ColumnHandle> domain2 = TupleDomain.withColumnDomains(
                ImmutableMap.of(A, Domain.singleValue(BIGINT, 2L)));

        Optional<TupleDomain<ColumnHandle>> result = strictUnion(List.of(domain1, TupleDomain.none(), domain2));
        assertThat(result).isPresent();
        assertThat(result.get()).isEqualTo(columnWiseUnion(domain1, domain2));
    }

    @Test
    public void testStrictUnionDoublePreservesNaNExclusion()
    {
        // Covering all ordered values does not add NaN to the union.
        TupleDomain<ColumnHandle> domain1 = TupleDomain.withColumnDomains(
                ImmutableMap.of(A, Domain.create(ValueSet.ofRanges(Range.greaterThan(DOUBLE, 0.0)), false)));
        TupleDomain<ColumnHandle> domain2 = TupleDomain.withColumnDomains(
                ImmutableMap.of(A, Domain.create(ValueSet.ofRanges(Range.lessThanOrEqual(DOUBLE, 0.0)), false)));

        assertThat(strictUnion(List.of(domain1, domain2))).contains(TupleDomain.withColumnDomains(
                ImmutableMap.of(A, Domain.create(ValueSet.of(DOUBLE, Double.NaN).complement(), false))));
    }

    @Test
    public void testStrictUnionDoubleNoNaNIssue()
    {
        // Two double ranges that don't union to cover the entire value set
        TupleDomain<ColumnHandle> domain1 = TupleDomain.withColumnDomains(
                ImmutableMap.of(A, Domain.create(ValueSet.ofRanges(Range.greaterThan(DOUBLE, 5.0)), false)));
        TupleDomain<ColumnHandle> domain2 = TupleDomain.withColumnDomains(
                ImmutableMap.of(A, Domain.create(ValueSet.ofRanges(Range.lessThan(DOUBLE, 0.0)), false)));

        Optional<TupleDomain<ColumnHandle>> result = strictUnion(List.of(domain1, domain2));
        assertThat(result).isPresent();
        assertThat(result.get()).isEqualTo(columnWiseUnion(domain1, domain2));
    }

    @Test
    public void testStrictUnionDoubleInputAlreadyContainsNaN()
    {
        // One input's value set is ALL (includes NaN), so NaN in the union is not implicitly added
        TupleDomain<ColumnHandle> domain1 = TupleDomain.withColumnDomains(
                ImmutableMap.of(A, Domain.notNull(DOUBLE)));
        TupleDomain<ColumnHandle> domain2 = TupleDomain.withColumnDomains(
                ImmutableMap.of(A, Domain.create(ValueSet.ofRanges(Range.lessThan(DOUBLE, 0.0)), false)));

        Optional<TupleDomain<ColumnHandle>> result = strictUnion(List.of(domain1, domain2));
        assertThat(result).isPresent();
        assertThat(result.get()).isEqualTo(columnWiseUnion(domain1, domain2));
    }

    private void testAsPredicate(TupleDomain<ColumnHandle> tupleDomain, Map<ColumnHandle, NullableValue> bindings, boolean expected)
    {
        Predicate<Map<ColumnHandle, NullableValue>> predicate = tupleDomain.asPredicate();
        boolean result = predicate.test(bindings);
        assertThat(expected)
                .withFailMessage(() -> format("asPredicate(%s).test(%s) returned %s instead of %s", tupleDomain, bindings, result, expected))
                .isEqualTo(result);
    }

    private void verifyOverlaps(Map<ColumnHandle, Domain> domains1, Map<ColumnHandle, Domain> domains2, boolean expected)
    {
        TupleDomain<ColumnHandle> tupleDomain1 = TupleDomain.withColumnDomains(domains1);
        TupleDomain<ColumnHandle> tupleDomain2 = TupleDomain.withColumnDomains(domains2);
        assertThat(tupleDomain1.overlaps(tupleDomain2)).isEqualTo(expected);
        assertThat(tupleDomain2.overlaps(tupleDomain1)).isEqualTo(expected);
        assertThat(tupleDomain1.intersect(tupleDomain2).isNone()).isEqualTo(!expected);
    }

    private boolean contains(Map<ColumnHandle, Domain> superSet, Map<ColumnHandle, Domain> subSet)
    {
        TupleDomain<ColumnHandle> superSetTupleDomain = TupleDomain.withColumnDomains(superSet);
        TupleDomain<ColumnHandle> subSetTupleDomain = TupleDomain.withColumnDomains(subSet);
        boolean contains = superSetTupleDomain.contains(subSetTupleDomain);
        // Results from computing contains using union and using the method directly should match
        assertThat(contains).isEqualTo(containsFromUnion(superSetTupleDomain, subSetTupleDomain));
        return contains;
    }

    private static boolean containsFromUnion(TupleDomain<ColumnHandle> superSetTupleDomain, TupleDomain<ColumnHandle> subSetTupleDomain)
    {
        return subSetTupleDomain.isNone()
                || columnWiseUnion(superSetTupleDomain, subSetTupleDomain).equals(superSetTupleDomain);
    }

    private boolean equals(Map<ColumnHandle, Domain> domains1, Map<ColumnHandle, Domain> domains2)
    {
        TupleDomain<ColumnHandle> tupleDomain1 = TupleDomain.withColumnDomains(domains1);
        TupleDomain<ColumnHandle> tupleDOmain2 = TupleDomain.withColumnDomains(domains2);
        return tupleDomain1.equals(tupleDOmain2);
    }
}
