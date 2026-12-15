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

import com.google.common.collect.ImmutableList;
import com.google.common.util.concurrent.ListenableFuture;
import io.airlift.slice.Slice;
import io.trino.memory.context.LocalMemoryContext;
import io.trino.memory.context.MemoryReservationHandler;
import io.trino.spi.Page;
import io.trino.spi.PageBuilder;
import io.trino.spi.block.LongArrayBlockBuilder;
import io.trino.spi.connector.SortOrder;
import io.trino.spi.type.Type;
import io.trino.spi.type.TypeOperators;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Random;
import java.util.function.Supplier;
import java.util.stream.IntStream;

import static com.google.common.collect.ImmutableList.toImmutableList;
import static com.google.common.util.concurrent.Futures.immediateVoidFuture;
import static io.airlift.slice.SizeOf.sizeOfLongArray;
import static io.airlift.slice.Slices.utf8Slice;
import static io.airlift.slice.Slices.wrappedBuffer;
import static io.trino.memory.context.AggregatedMemoryContext.newRootAggregatedMemoryContext;
import static io.trino.memory.context.AggregatedMemoryContext.newSimpleAggregatedMemoryContext;
import static io.trino.operator.PagesIndexOrdering.CARDINALITY_SAMPLE_POSITIONS;
import static io.trino.operator.PagesIndexOrdering.MIN_SORT_KEY_PREFIX_POSITIONS;
import static io.trino.spi.connector.SortOrder.ASC_NULLS_FIRST;
import static io.trino.spi.connector.SortOrder.ASC_NULLS_LAST;
import static io.trino.spi.connector.SortOrder.DESC_NULLS_LAST;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.BooleanType.BOOLEAN;
import static io.trino.spi.type.DoubleType.DOUBLE;
import static io.trino.spi.type.IntegerType.INTEGER;
import static io.trino.spi.type.RealType.REAL;
import static io.trino.spi.type.SmallintType.SMALLINT;
import static io.trino.spi.type.TinyintType.TINYINT;
import static io.trino.spi.type.TypeUtils.writeNativeValue;
import static io.trino.spi.type.VarcharType.VARCHAR;
import static io.trino.type.IpAddressType.IPADDRESS;
import static java.lang.Double.doubleToRawLongBits;
import static java.lang.Float.floatToRawIntBits;
import static org.assertj.core.api.Assertions.assertThat;

public class TestPagesIndexOrdering
{
    private static final TypeOperators TYPE_OPERATORS = new TypeOperators();
    private static final int POSITION_COUNT = 4000;

    @Test
    public void testNullFreeExactKeysWithTies()
    {
        // Null-free exact single-channel types keep sortKeyPrefixDecidesTies = true even with few distinct keys
        Random random = new Random(42);
        List<Object> tinyintValues = nonNullValues(random, ImmutableList.of((long) Byte.MIN_VALUE, -1L, 0L, 1L, (long) Byte.MAX_VALUE), () -> (long) (byte) random.nextInt());
        assertSortsCorrectly(TINYINT, tinyintValues);

        List<Object> booleanValues = nonNullValues(random, ImmutableList.of(false, true), random::nextBoolean);
        assertSortsCorrectly(BOOLEAN, booleanValues);
    }

    @Test
    public void testFirstNullAfterCardinalitySample()
    {
        // More than CARDINALITY_SAMPLE_POSITIONS rows with the first null appearing only after the sample,
        // exercising filling after the sample and clearing decidesTies when a colliding null appears late
        Random random = new Random(42);
        int rowCount = CARDINALITY_SAMPLE_POSITIONS + 500;
        List<Object> values = new ArrayList<>(rowCount);
        for (int i = 0; i < CARDINALITY_SAMPLE_POSITIONS; i++) {
            values.add(random.nextLong());
        }
        // include extreme values that collide with the null key (Long.MIN_VALUE and Long.MAX_VALUE) plus nulls
        values.add(Long.MIN_VALUE);
        values.add(Long.MAX_VALUE);
        for (int i = values.size(); i < rowCount; i++) {
            values.add(i % 10 == 0 ? null : random.nextLong());
        }

        assertSortsCorrectly(BIGINT, values);
    }

    @Test
    public void testSignedZeroTieBreakerDouble()
    {
        // -0.0 and 0.0 compare equal, so the secondary sort column must break ties between them
        int rowCount = MIN_SORT_KEY_PREFIX_POSITIONS * 4;
        PageBuilder pageBuilder = new PageBuilder(ImmutableList.of(DOUBLE, BIGINT));
        LongArrayBlockBuilder doubleBuilder = (LongArrayBlockBuilder) pageBuilder.getBlockBuilder(0);
        for (int i = 0; i < rowCount; i++) {
            pageBuilder.declarePosition();
            if (i % 4 == 0) {
                doubleBuilder.writeLong(doubleToRawLongBits(-0.0));
                BIGINT.writeLong(pageBuilder.getBlockBuilder(1), rowCount - i);
            }
            else if (i % 4 == 1) {
                doubleBuilder.writeLong(doubleToRawLongBits(0.0));
                BIGINT.writeLong(pageBuilder.getBlockBuilder(1), i);
            }
            else if (i % 4 == 2) {
                // non-canonical NaN bit pattern
                doubleBuilder.writeLong(0xFFF8_0000_0000_0001L);
                BIGINT.writeLong(pageBuilder.getBlockBuilder(1), rowCount - i);
            }
            else {
                doubleBuilder.writeLong(doubleToRawLongBits((double) i - rowCount / 2.0));
                BIGINT.writeLong(pageBuilder.getBlockBuilder(1), i);
            }
        }
        TestPages data = new TestPages(ImmutableList.of(DOUBLE, BIGINT), ImmutableList.of(pageBuilder.build()));

        for (SortOrder leadingOrder : SortOrder.values()) {
            assertSortCorrect(ImmutableList.of(leadingOrder, ASC_NULLS_LAST), data);
            assertSortCorrect(ImmutableList.of(leadingOrder, DESC_NULLS_LAST), data);
        }
    }

    @Test
    public void testSignedZeroTieBreakerReal()
    {
        int rowCount = MIN_SORT_KEY_PREFIX_POSITIONS * 4;
        List<Object> leading = new ArrayList<>(rowCount);
        List<Object> secondary = new ArrayList<>(rowCount);
        for (int i = 0; i < rowCount; i++) {
            if (i % 4 == 0) {
                leading.add((long) floatToRawIntBits(-0.0f));
                secondary.add((long) (rowCount - i));
            }
            else if (i % 4 == 1) {
                leading.add((long) floatToRawIntBits(0.0f));
                secondary.add((long) i);
            }
            else if (i % 4 == 2) {
                // non-canonical NaN bit pattern
                leading.add((long) 0xFFC0_0001);
                secondary.add((long) (rowCount - i));
            }
            else {
                leading.add((long) floatToRawIntBits(i - rowCount / 2.0f));
                secondary.add((long) i);
            }
        }
        TestPages data = buildPages(ImmutableList.of(REAL, BIGINT), ImmutableList.of(leading, secondary));

        for (SortOrder leadingOrder : SortOrder.values()) {
            assertSortCorrect(ImmutableList.of(leadingOrder, ASC_NULLS_LAST), data);
            assertSortCorrect(ImmutableList.of(leadingOrder, DESC_NULLS_LAST), data);
        }
    }

    @Test
    public void testMultipleSortChannels()
    {
        // Leading channel fills all 64 bits with high cardinality plus ties that break on the secondary channel
        Random random = new Random(42);
        List<Object> leading = values(random, ImmutableList.of(0L, 1L, 2L), () -> randomWithTies(random, random::nextLong));
        List<Object> secondary = values(random, ImmutableList.of(Long.MIN_VALUE, Long.MAX_VALUE), random::nextLong);

        for (SortOrder leadingOrder : SortOrder.values()) {
            for (SortOrder secondaryOrder : ImmutableList.of(ASC_NULLS_FIRST, DESC_NULLS_LAST)) {
                assertSortCorrect(
                        ImmutableList.of(leadingOrder, secondaryOrder),
                        buildPages(ImmutableList.of(BIGINT, BIGINT), ImmutableList.of(leading, secondary)));
            }
        }
    }

    @Test
    public void testCompositePrefixIntegerInteger()
    {
        // 32 + 1 null bit each: second channel truncated by 2 bits
        Random random = new Random(42);
        List<Object> leading = values(random, ImmutableList.of(0L, 1L), () -> (long) random.nextInt(4));
        List<Object> secondary = values(random, ImmutableList.of((long) Integer.MIN_VALUE, (long) Integer.MAX_VALUE, -1L, 0L), () -> (long) random.nextInt());

        for (SortOrder leadingOrder : SortOrder.values()) {
            for (SortOrder secondaryOrder : SortOrder.values()) {
                assertSortCorrect(
                        ImmutableList.of(leadingOrder, secondaryOrder),
                        buildPages(ImmutableList.of(INTEGER, INTEGER), ImmutableList.of(leading, secondary)));
            }
        }
    }

    @Test
    public void testCompositePrefixSmallintChannelsDecideTies()
    {
        // 17 bits per field: three smallint channels pack exactly, so ties are decided by the prefix
        Random random = new Random(42);
        List<Object> first = values(random, ImmutableList.of((long) Short.MIN_VALUE, (long) Short.MAX_VALUE), () -> (long) random.nextInt(8));
        List<Object> second = values(random, ImmutableList.of(0L), () -> (long) random.nextInt(8));
        List<Object> third = values(random, ImmutableList.of(0L), () -> (long) (short) random.nextInt());

        assertSortCorrect(
                ImmutableList.of(ASC_NULLS_FIRST, DESC_NULLS_LAST, ASC_NULLS_LAST),
                buildPages(ImmutableList.of(SMALLINT, SMALLINT, SMALLINT), ImmutableList.of(first, second, third)));
    }

    @Test
    public void testCompositePrefixBooleanBigint()
    {
        Random random = new Random(42);
        List<Object> leading = values(random, ImmutableList.of(true, false), random::nextBoolean);
        List<Object> secondary = values(random, ImmutableList.of(Long.MIN_VALUE, Long.MAX_VALUE, 0L, 1L, -1L), () -> randomWithTies(random, random::nextLong));

        for (SortOrder leadingOrder : SortOrder.values()) {
            assertSortCorrect(
                    ImmutableList.of(leadingOrder, ASC_NULLS_LAST),
                    buildPages(ImmutableList.of(BOOLEAN, BIGINT), ImmutableList.of(leading, secondary)));
        }
    }

    @Test
    public void testCompositePrefixIntegerVarchar()
    {
        // varchar is inexact, so it must be the last packed channel
        Random random = new Random(42);
        List<Object> leading = values(random, ImmutableList.of(0L, 1L), () -> (long) random.nextInt(4));
        List<Object> secondary = values(random, ImmutableList.of(utf8Slice(""), utf8Slice("a")), () -> utf8Slice(randomString(random)));

        assertSortCorrect(
                ImmutableList.of(ASC_NULLS_FIRST, DESC_NULLS_LAST),
                buildPages(ImmutableList.of(INTEGER, VARCHAR), ImmutableList.of(leading, secondary)));
    }

    @Test
    public void testVarcharWithCommonPrefixBailOut()
    {
        // All keys share the first 8 bytes, so the cardinality sample abandons prefixes and falls back to the comparator
        Random random = new Random(42);
        List<Object> leading = values(random, ImmutableList.of(), () -> utf8Slice("https://www.example.com/" + randomString(random)));
        List<Object> secondary = values(random, ImmutableList.of(), random::nextLong);

        assertSortCorrect(
                ImmutableList.of(ASC_NULLS_FIRST, DESC_NULLS_LAST),
                buildPages(ImmutableList.of(VARCHAR, BIGINT), ImmutableList.of(leading, secondary)));
    }

    @Test
    public void testBelowSortKeyPrefixThreshold()
    {
        Random random = new Random(42);
        List<Object> values = new ArrayList<>();
        for (int i = 0; i < MIN_SORT_KEY_PREFIX_POSITIONS - 2; i++) {
            values.add(randomWithTies(random, random::nextLong));
        }
        values.add(null);
        assertSortsCorrectly(BIGINT, values);
    }

    @Test
    public void testSubRangeSort()
    {
        // Sort a sub-range starting after row 0 (like window partitions) and verify surrounding rows are untouched
        Random random = new Random(42);
        int prefixLength = 137;
        int rangeLength = 500;
        int suffixLength = 93;
        int totalPositions = prefixLength + rangeLength + suffixLength;
        List<Object> values = new ArrayList<>(totalPositions);
        for (int i = 0; i < totalPositions; i++) {
            values.add(random.nextInt(10) == 0 ? null : random.nextLong());
        }

        List<Type> types = ImmutableList.of(BIGINT);
        PagesIndex pagesIndex = new PagesIndex.TestingFactory(false).newPagesIndex(types, totalPositions);
        buildPages(types, ImmutableList.of(values)).pages().forEach(pagesIndex::addPage);

        long[] addressesBefore = pagesIndex.getValueAddresses().toLongArray();
        PagesIndexOrdering ordering = pagesIndex.createPagesIndexComparator(ImmutableList.of(0), ImmutableList.of(ASC_NULLS_LAST));
        pagesIndex.sort(ordering, prefixLength, prefixLength + rangeLength, newSimpleAggregatedMemoryContext().newLocalMemoryContext("test"));
        long[] addressesAfter = pagesIndex.getValueAddresses().toLongArray();

        // prefix and suffix outside [prefixLength, prefixLength + rangeLength) must remain unchanged
        assertThat(Arrays.copyOfRange(addressesAfter, 0, prefixLength))
                .isEqualTo(Arrays.copyOfRange(addressesBefore, 0, prefixLength));
        assertThat(Arrays.copyOfRange(addressesAfter, prefixLength + rangeLength, totalPositions))
                .isEqualTo(Arrays.copyOfRange(addressesBefore, prefixLength + rangeLength, totalPositions));

        PagesIndexComparator comparator = new SimplePagesIndexComparator(types, ImmutableList.of(0), ImmutableList.of(ASC_NULLS_LAST), TYPE_OPERATORS);
        for (int position = prefixLength + 1; position < prefixLength + rangeLength; position++) {
            assertThat(comparator.compareTo(pagesIndex, position - 1, position)).isLessThanOrEqualTo(0);
        }
    }

    @Test
    public void testSortPresortedGroupsReusesPrefixBuffer()
    {
        Random random = new Random(42);
        int[] groupSizes = {30, 300, 200, 70, 600};
        int maxGroupSize = 600;
        int totalPositions = Arrays.stream(groupSizes).sum();
        List<Object> groups = new ArrayList<>(totalPositions);
        List<Object> first = new ArrayList<>(totalPositions);
        List<Object> second = new ArrayList<>(totalPositions);
        for (int group = 0; group < groupSizes.length; group++) {
            for (int i = 0; i < groupSizes[group]; i++) {
                groups.add((long) group);
                first.add(random.nextInt(10) == 0 ? null : (long) random.nextInt(8));
                second.add(random.nextInt(10) == 0 ? null : (long) random.nextInt());
            }
        }

        List<Type> types = ImmutableList.of(BIGINT, INTEGER, INTEGER);
        List<Integer> sortChannels = ImmutableList.of(1, 2);
        List<SortOrder> sortOrders = ImmutableList.of(ASC_NULLS_FIRST, DESC_NULLS_LAST);
        PagesIndex pagesIndex = new PagesIndex.TestingFactory(false).newPagesIndex(types, totalPositions);
        buildPages(types, ImmutableList.of(groups, first, second)).pages().forEach(pagesIndex::addPage);

        List<Long> tryReserveDeltas = new ArrayList<>();
        List<Long> reserveDeltas = new ArrayList<>();
        LocalMemoryContext memoryContext = newRootAggregatedMemoryContext(
                new MemoryReservationHandler()
                {
                    @Override
                    public ListenableFuture<Void> reserveMemory(String allocationTag, long delta)
                    {
                        reserveDeltas.add(delta);
                        return immediateVoidFuture();
                    }

                    @Override
                    public boolean tryReserveMemory(String allocationTag, long delta)
                    {
                        tryReserveDeltas.add(delta);
                        return true;
                    }
                },
                Long.MAX_VALUE)
                .newLocalMemoryContext("test");

        PagesHashStrategy groupHashStrategy = pagesIndex.createPagesHashStrategy(ImmutableList.of(0));
        PagesIndexOrdering ordering = pagesIndex.createPagesIndexComparator(sortChannels, sortOrders);
        pagesIndex.sortPresortedGroups(ordering, groupHashStrategy, memoryContext);

        long expectedBufferSize = sizeOfLongArray(maxGroupSize);
        assertThat(tryReserveDeltas).containsExactly(expectedBufferSize);
        assertThat(reserveDeltas).containsExactly(-expectedBufferSize);
        assertThat(memoryContext.getBytes()).isZero();

        PagesIndexComparator comparator = new SimplePagesIndexComparator(ImmutableList.of(INTEGER, INTEGER), sortChannels, sortOrders, TYPE_OPERATORS);
        int start = 0;
        for (int groupSize : groupSizes) {
            int end = start + groupSize;
            for (int position = start + 1; position < end; position++) {
                assertThat(pagesIndex.positionIdenticalToPosition(groupHashStrategy, start, position)).isTrue();
                assertThat(comparator.compareTo(pagesIndex, position - 1, position)).isLessThanOrEqualTo(0);
            }
            start = end;
        }
    }

    @Test
    public void testFallsBackToComparatorWhenMemoryReservationFails()
    {
        Random random = new Random(42);
        List<Object> values = values(random, ImmutableList.of(Long.MIN_VALUE, 0L, Long.MAX_VALUE), random::nextLong);
        List<Type> types = ImmutableList.of(BIGINT);
        PagesIndex pagesIndex = new PagesIndex.TestingFactory(false).newPagesIndex(types, values.size());
        buildPages(types, ImmutableList.of(values)).pages().forEach(pagesIndex::addPage);

        // memory context that denies every trySetBytes reservation and forbids hard reservations
        LocalMemoryContext fullMemoryContext = newRootAggregatedMemoryContext(
                new MemoryReservationHandler()
                {
                    @Override
                    public ListenableFuture<Void> reserveMemory(String allocationTag, long delta)
                    {
                        throw new AssertionError("Hard reservation must not be used for optional sort key prefixes");
                    }

                    @Override
                    public boolean tryReserveMemory(String allocationTag, long delta)
                    {
                        return false;
                    }
                },
                0)
                .newLocalMemoryContext("test");

        pagesIndex.sort(ImmutableList.of(0), ImmutableList.of(ASC_NULLS_LAST), fullMemoryContext);
        assertThat(fullMemoryContext.getBytes()).isZero();

        PagesIndexComparator comparator = new SimplePagesIndexComparator(types, ImmutableList.of(0), ImmutableList.of(ASC_NULLS_LAST), TYPE_OPERATORS);
        for (int position = 1; position < pagesIndex.getPositionCount(); position++) {
            assertThat(comparator.compareTo(pagesIndex, position - 1, position)).isLessThanOrEqualTo(0);
        }
    }

    @Test
    public void testUnsupportedTypeUsesComparatorPath()
    {
        Random random = new Random(42);
        List<Object> values = values(random, ImmutableList.of(), () -> randomBytes(random, 16));
        assertSortsCorrectly(IPADDRESS, values);
    }

    private static void assertSortsCorrectly(Type type, List<Object> values)
    {
        TestPages data = buildPages(ImmutableList.of(type), ImmutableList.of(values));
        for (SortOrder sortOrder : SortOrder.values()) {
            assertSortCorrect(ImmutableList.of(sortOrder), data);
        }
    }

    private static void assertSortCorrect(List<SortOrder> sortOrders, TestPages data)
    {
        List<Type> types = data.types();
        List<Integer> sortChannels = IntStream.range(0, sortOrders.size()).boxed().collect(toImmutableList());

        PagesIndex pagesIndex = new PagesIndex.TestingFactory(false).newPagesIndex(types, POSITION_COUNT);
        data.pages().forEach(pagesIndex::addPage);

        long[] addressesBefore = pagesIndex.getValueAddresses().toLongArray();
        Arrays.sort(addressesBefore);

        LocalMemoryContext memoryContext = newSimpleAggregatedMemoryContext().newLocalMemoryContext("test");
        pagesIndex.sort(sortChannels, sortOrders, memoryContext);
        assertThat(memoryContext.getBytes()).isZero();

        long[] addressesAfter = pagesIndex.getValueAddresses().toLongArray();
        Arrays.sort(addressesAfter);
        assertThat(addressesAfter)
                .as("sort must permute the positions, not add or drop any")
                .isEqualTo(addressesBefore);

        PagesIndexComparator comparator = new SimplePagesIndexComparator(types, sortChannels, sortOrders, TYPE_OPERATORS);
        for (int position = 1; position < pagesIndex.getPositionCount(); position++) {
            assertThat(comparator.compareTo(pagesIndex, position - 1, position))
                    .as("positions %s and %s are out of order for %s %s", position - 1, position, types, sortOrders)
                    .isLessThanOrEqualTo(0);
        }
    }

    private record TestPages(List<Type> types, List<Page> pages) {}

    private static List<Object> values(Random random, List<Object> edgeValues, Supplier<Object> randomValue)
    {
        List<Object> values = new ArrayList<>();
        // include each edge value twice to create ties
        values.addAll(edgeValues);
        values.addAll(edgeValues);
        while (values.size() < POSITION_COUNT) {
            if (random.nextInt(10) == 0) {
                values.add(null);
            }
            else {
                values.add(randomValue.get());
            }
        }
        Collections.shuffle(values, random);
        return values;
    }

    private static List<Object> nonNullValues(Random random, List<Object> edgeValues, Supplier<Object> randomValue)
    {
        List<Object> values = new ArrayList<>();
        values.addAll(edgeValues);
        values.addAll(edgeValues);
        while (values.size() < POSITION_COUNT) {
            values.add(randomValue.get());
        }
        Collections.shuffle(values, random);
        return values;
    }

    private static Object randomWithTies(Random random, Supplier<Object> randomValue)
    {
        // mix a small domain into the random values to exercise duplicate handling
        if (random.nextInt(4) == 0) {
            return (long) random.nextInt(10);
        }
        return randomValue.get();
    }

    private static Slice randomBytes(Random random, int length)
    {
        byte[] bytes = new byte[length];
        random.nextBytes(bytes);
        return wrappedBuffer(bytes);
    }

    private static String randomString(Random random)
    {
        int length = random.nextInt(16);
        StringBuilder value = new StringBuilder(length);
        for (int i = 0; i < length; i++) {
            value.append((char) ('a' + random.nextInt(26)));
        }
        return value.toString();
    }

    private static TestPages buildPages(List<Type> types, List<List<Object>> columns)
    {
        int positionCount = columns.getFirst().size();
        List<Page> pages = new ArrayList<>();
        PageBuilder pageBuilder = new PageBuilder(types);
        for (int position = 0; position < positionCount; position++) {
            pageBuilder.declarePosition();
            for (int channel = 0; channel < types.size(); channel++) {
                writeNativeValue(types.get(channel), pageBuilder.getBlockBuilder(channel), columns.get(channel).get(position));
            }
            if (pageBuilder.isFull() || (position > 0 && position % 977 == 0)) {
                pages.add(pageBuilder.build());
                pageBuilder.reset();
            }
        }
        if (!pageBuilder.isEmpty()) {
            pages.add(pageBuilder.build());
        }
        return new TestPages(types, pages);
    }
}
