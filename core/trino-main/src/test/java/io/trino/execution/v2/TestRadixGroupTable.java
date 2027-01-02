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
package io.trino.execution.v2;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import io.airlift.slice.Slice;
import io.airlift.slice.Slices;
import io.trino.execution.v2.RadixAggregationLayout.AggregateColumn;
import io.trino.execution.v2.RadixAggregationLayout.Function;
import io.trino.execution.v2.RadixAggregationLayout.KeyColumn;
import io.trino.metadata.TestingFunctionResolution;
import io.trino.spi.Page;
import io.trino.spi.PageBuilder;
import io.trino.spi.block.Block;
import io.trino.spi.block.LongArrayBlock;
import io.trino.spi.type.Int128;
import io.trino.spi.type.Type;
import io.trino.sql.ir.Reference;
import io.trino.sql.planner.Symbol;
import io.trino.sql.planner.plan.AggregationNode.Aggregation;
import io.trino.sql.planner.plan.PlanNodeId;
import io.trino.sql.planner.plan.ValuesNode;
import org.junit.jupiter.api.Test;

import java.math.BigInteger;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Random;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Consumer;
import java.util.stream.IntStream;
import java.util.stream.LongStream;
import java.util.stream.Stream;

import static com.google.common.collect.ImmutableList.toImmutableList;
import static io.trino.spi.StandardErrorCode.NUMERIC_VALUE_OUT_OF_RANGE;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.DateType.DATE;
import static io.trino.spi.type.DecimalType.createDecimalType;
import static io.trino.spi.type.IntegerType.INTEGER;
import static io.trino.spi.type.TypeUtils.writeNativeValue;
import static io.trino.sql.analyzer.TypeDescriptorProvider.fromTypes;
import static io.trino.sql.planner.plan.AggregationNode.singleAggregation;
import static io.trino.sql.planner.plan.AggregationNode.singleGroupingSet;
import static io.trino.testing.assertions.TrinoExceptionAssert.assertTrinoExceptionThrownBy;
import static java.lang.Math.min;
import static org.assertj.core.api.Assertions.assertThat;

/// Groups rows from [RadixRows] in a [RadixGroupTable] and compares the groups with exact arithmetic.
final class TestRadixGroupTable
{
    private static final TestingFunctionResolution FUNCTIONS = new TestingFunctionResolution();
    private static final PlanNodeId ID = new PlanNodeId("radix");
    private static final int PARTITION_BITS = 4;
    private static final int MAX_ROWS = 20_000;
    // Two short keys share a word
    private static final List<List<Type>> KEYS = ImmutableList.of(
            ImmutableList.of(BIGINT),
            ImmutableList.of(INTEGER, DATE),
            ImmutableList.of(BIGINT, INTEGER, BIGINT, DATE));
    private static final AggregateFunction COUNT = new AggregateFunction("count", BIGINT);
    private static final AggregateFunction SUM = new AggregateFunction("sum", BIGINT);
    private static final AggregateFunction MIN = new AggregateFunction("min", BIGINT);
    private static final AggregateFunction MAX = new AggregateFunction("max", BIGINT);
    private static final AggregateFunction DECIMAL_SUM = new AggregateFunction("sum", createDecimalType(18, 0));

    private record AggregateFunction(String name, Type argument)
    {
        private Type stateType()
        {
            return FUNCTIONS.getAggregateFunction(name, fromTypes(argument)).getIntermediateType();
        }

        // Each value is the state of a row, or null
        private BigInteger merge(BigInteger left, BigInteger right)
        {
            if (left == null || right == null) {
                return left == null ? right : left;
            }
            return switch (name) {
                case "min" -> left.min(right);
                case "max" -> left.max(right);
                default -> left.add(right);
            };
        }

        private Object nativeState(BigInteger value)
        {
            if (value == null) {
                return null;
            }
            if (argument == BIGINT) {
                return value.longValueExact();
            }
            // As the ordinary sum writes a state without an overflow
            Int128 sum = Int128.valueOf(value);
            Slice state = Slices.allocate(sum.getHigh() == 0 ? Long.BYTES : 2 * Long.BYTES);
            state.setLong(0, sum.getLow());
            if (sum.getHigh() != 0) {
                state.setLong(Long.BYTES, sum.getHigh());
            }
            return state;
        }
    }

    @Test
    void testRandomRows()
    {
        for (int seed = 0; seed < 300; seed++) {
            Random random = new Random(seed);
            List<Type> keys = KEYS.get(random.nextInt(KEYS.size()));
            List<AggregateFunction> functions = Stream.of(COUNT, SUM, MIN, MAX, DECIMAL_SUM).filter(_ -> random.nextBoolean()).collect(toImmutableList());
            RadixAggregationLayout layout = createLayout(keys, functions);

            Map<List<Long>, List<BigInteger>> expected = new HashMap<>();
            List<RadixRows> sources = new ArrayList<>();
            int maxGroups = 1 + random.nextInt(MAX_ROWS);
            for (int source = 0; source < 3; source++) {
                sources.add(randomRows(random, layout, keys, functions, maxGroups, expected));
            }
            if (random.nextBoolean()) {
                sources = replaceWithGroups(layout, sources, 1 + random.nextInt(1 << PARTITION_BITS));
            }

            Map<List<Long>, List<BigInteger>> actual = new HashMap<>();
            int partitionBits = 1 + random.nextInt(PARTITION_BITS);
            forEachPartition(layout, sources, partitionBits, 1 << partitionBits, table -> {
                Map<List<Long>, List<BigInteger>> groups = groups(layout, table);
                assertThat(groups).hasSize(table.groups());
                actual.putAll(groups);
            });
            assertThat(actual).as("seed %s", seed).isEqualTo(expected);
        }
    }

    @Test
    void testOverflow()
    {
        // A table that has only a sum merges it in another way
        for (List<AggregateFunction> functions : ImmutableList.of(ImmutableList.of(SUM), ImmutableList.of(SUM, MAX))) {
            RadixAggregationLayout layout = createLayout(ImmutableList.of(BIGINT), functions);
            long[] values = {Long.MAX_VALUE, 1};
            RadixBatch batch = load(layout, new long[2], values, values);
            RadixGroupTable table = new RadixGroupTable(layout, false);
            table.reset(RadixGroupTable.capacityFor(batch.count), 0);
            assertTrinoExceptionThrownBy(() -> table.merge(batch))
                    .hasErrorCode(NUMERIC_VALUE_OUT_OF_RANGE)
                    .hasMessage("bigint addition overflow");
        }
    }

    // Only the high bits of these keys differ, or others that would cancel them out if a hash just folded them together
    @Test
    void testHash()
    {
        RadixAggregationLayout layout = createLayout(ImmutableList.of(BIGINT), ImmutableList.of());
        for (long stride : new long[] {1L << 43, (1L << 43) | (1L << 22)}) {
            RadixBatch batch = load(layout, LongStream.range(0, RadixBatch.CAPACITY).map(i -> i * stride).toArray());
            // A table finds the place of a group with these bits only
            assertThat(Arrays.stream(batch.hashes).map(hash -> hash >>> RadixAggregationLayout.SPARE_HASH_BITS).distinct())
                    .hasSize(RadixBatch.CAPACITY);
        }
    }

    // Rows can move to the partitions in memory that was reserved before, even if they need more bits than the rows there
    @Test
    void testAppendBytes()
    {
        RadixAggregationLayout layout = createLayout(ImmutableList.of(BIGINT), ImmutableList.of(SUM, MAX));
        for (int count : new int[] {1, 1_000, 30_000}) {
            RadixRows rows = new RadixRows(layout, 12, 1 << 26);
            rows.useSmallSlabs();
            appendReserved(rows, ImmutableList.of(load(layout, new long[1], new long[] {1}, new long[] {1})));

            List<RadixBatch> batches = new ArrayList<>();
            for (int start = 0; start < count; start += RadixBatch.CAPACITY) {
                long[] keys = LongStream.range(start, min(count, start + RadixBatch.CAPACITY)).toArray();
                // Each batch needs more bits than the one before
                int bits = 8 + batches.size();
                batches.add(load(layout, keys, LongStream.of(keys).map(_ -> 1L << bits).toArray(), LongStream.of(keys).map(_ -> -1L << bits).toArray()));
            }
            appendReserved(rows, batches);
        }
    }

    private static void appendReserved(RadixRows rows, List<RadixBatch> batches)
    {
        long maxBytes = rows.maxAppendBytes(batches.stream().mapToLong(batch -> batch.count).sum());
        batches.forEach(rows::expect);
        long bytes = 0;
        for (RadixBatch batch : batches) {
            bytes += rows.prepareAppend(batch);
            rows.append(batch);
        }
        assertThat(bytes).isPositive().isLessThanOrEqualTo(maxBytes);
    }

    // Each column has a bigint for each row
    private static RadixBatch load(RadixAggregationLayout layout, long[]... columns)
    {
        Block[] blocks = Arrays.stream(columns)
                .map(values -> new LongArrayBlock(values.length, Optional.empty(), values))
                .toArray(Block[]::new);
        RadixBatch batch = new RadixBatch(layout);
        new RadixBatchLoader(layout).load(blocks, 0, columns[0].length, batch);
        return batch;
    }

    private static RadixAggregationLayout createLayout(List<Type> keys, List<AggregateFunction> functions)
    {
        ImmutableMap.Builder<Symbol, Aggregation> aggregations = ImmutableMap.builder();
        for (int index = 0; index < functions.size(); index++) {
            AggregateFunction function = functions.get(index);
            aggregations.put(new Symbol(function.argument(), "result" + index), new Aggregation(
                    FUNCTIONS.resolveFunction(function.name(), fromTypes(function.argument())),
                    ImmutableList.of(new Reference(function.stateType(), "state" + index)),
                    false,
                    Optional.empty(),
                    Optional.empty(),
                    Optional.empty()));
        }
        List<Symbol> keySymbols = IntStream.range(0, keys.size())
                .mapToObj(index -> new Symbol(keys.get(index), "key" + index))
                .collect(toImmutableList());
        return RadixAggregationLayout.create(
                singleAggregation(ID, new ValuesNode(ID, 0), aggregations.buildOrThrow(), singleGroupingSet(keySymbols)),
                functions.stream().map(AggregateFunction::stateType).collect(toImmutableList())).orElseThrow();
    }

    private static RadixRows randomRows(
            Random random,
            RadixAggregationLayout layout,
            List<Type> keys,
            List<AggregateFunction> functions,
            int maxGroups,
            Map<List<Long>, List<BigInteger>> expected)
    {
        RadixRows rows = new RadixRows(layout, PARTITION_BITS, 1 << random.nextInt(27));
        RadixBatchLoader loader = new RadixBatchLoader(layout);
        RadixBatch batch = new RadixBatch(layout);
        List<Type> types = ImmutableList.<Type>builder()
                .addAll(keys)
                .addAll(functions.stream().map(AggregateFunction::stateType).iterator())
                .build();
        int remaining = random.nextInt(MAX_ROWS);
        while (remaining > 0) {
            int count = min(remaining, 1 + random.nextInt(RadixBatch.CAPACITY));
            remaining -= count;
            boolean hasNulls = random.nextBoolean();
            // Later batches can need more bits than the format of the rows has
            int valueBits = 1 + random.nextInt(Long.SIZE);
            PageBuilder page = new PageBuilder(types);
            for (int position = 0; position < count; position++) {
                page.declarePosition();
                List<Long> key = new ArrayList<>();
                long group = random.nextInt(maxGroups);
                for (int index = 0; index < keys.size(); index++) {
                    long value = keys.get(index) == BIGINT ? group * 0x9E37_79B9_7F4A_7C15L : group - index;
                    key.add(group % (index + 7) == 0 ? null : (Long) value);
                }
                List<BigInteger> states = new ArrayList<>();
                for (AggregateFunction function : functions) {
                    long value = random.nextLong() >> (Long.SIZE - valueBits);
                    if (function == COUNT) {
                        states.add(BigInteger.valueOf(value & 0xFFFF));
                    }
                    else if (hasNulls && random.nextInt(4) == 0) {
                        states.add(null);
                    }
                    else if (function == SUM) {
                        // No sum of all rows overflows
                        states.add(BigInteger.valueOf(value >> 16));
                    }
                    else if (function == DECIMAL_SUM) {
                        states.add(BigInteger.valueOf(value).shiftLeft(random.nextInt(64)));
                    }
                    else {
                        states.add(BigInteger.valueOf(value));
                    }
                }
                List<Object> row = new ArrayList<>(key);
                for (int index = 0; index < functions.size(); index++) {
                    row.add(functions.get(index).nativeState(states.get(index)));
                }
                for (int index = 0; index < types.size(); index++) {
                    writeNativeValue(types.get(index), page.getBlockBuilder(index), row.get(index));
                }
                expected.merge(key, states, (previous, added) -> mergeStates(functions, previous, added));
            }
            loader.load(blocks(page.build()), 0, count, batch);
            rows.prepareAppend(batch);
            rows.append(batch);
        }
        rows.seal();
        return rows;
    }

    private static List<BigInteger> mergeStates(List<AggregateFunction> functions, List<BigInteger> left, List<BigInteger> right)
    {
        List<BigInteger> merged = new ArrayList<>();
        for (int index = 0; index < functions.size(); index++) {
            merged.add(functions.get(index).merge(left.get(index), right.get(index)));
        }
        return merged;
    }

    // Replaces the rows of the first partitions with their groups
    private static List<RadixRows> replaceWithGroups(RadixAggregationLayout layout, List<RadixRows> sources, int partitions)
    {
        RadixRows groups = new RadixRows(layout, PARTITION_BITS, 1 << 20);
        RadixBatch batch = new RadixBatch(layout);
        forEachPartition(layout, sources, PARTITION_BITS, partitions, table -> {
            while (table.nextGroups(batch)) {
                groups.prepareAppend(batch);
                groups.append(batch);
            }
        });
        groups.seal();
        for (RadixRows source : sources) {
            source.dropPartitions(partitions);
            if (!source.isEmpty()) {
                assertThat(source.rowCount()).isEqualTo(IntStream.range(0, 1 << PARTITION_BITS).mapToLong(source::rows).sum());
            }
        }
        return ImmutableList.<RadixRows>builder().addAll(sources).add(groups).build();
    }

    // A partition here is one or more adjacent partitions of the rows
    private static void forEachPartition(RadixAggregationLayout layout, List<RadixRows> sources, int partitionBits, int partitions, Consumer<RadixGroupTable> consumer)
    {
        AtomicLong reservedBytes = new AtomicLong();
        RadixPartitionGrouper grouper = new RadixPartitionGrouper(layout, sources, PARTITION_BITS, partitionBits, reservedBytes::set);
        int adjacent = 1 << (PARTITION_BITS - partitionBits);
        for (int partition = 0; partition < partitions; partition++) {
            long rows = IntStream.range(partition * adjacent, (partition + 1) * adjacent)
                    .mapToLong(index -> sources.stream().mapToLong(source -> source.rows(index)).sum())
                    .sum();
            if (rows > 0) {
                RadixGroupTable table = grouper.group(partition, rows);
                assertThat(table.sizeInBytes()).isLessThan(reservedBytes.get());
                consumer.accept(table);
            }
        }
    }

    private static Map<List<Long>, List<BigInteger>> groups(RadixAggregationLayout layout, RadixGroupTable table)
    {
        int count = table.groups();
        long[][] words = new long[table.tableLayout().words()][count];
        for (int word = 0; word < words.length; word++) {
            table.copyWords(word, 0, count, words[word]);
        }
        long[] nulls = new long[count];
        if (table.isNullable()) {
            nulls = words[table.tableLayout().nulls()];
            RadixGroupTable.flipBits(nulls, layout.stateNullMask(), count);
        }
        RadixAggregationLayout.restoreFirstWords(words[0], Arrays.copyOfRange(words, 1, layout.keyWords()), nulls, table.isNullable(), layout.keyNullMask(), count);

        Map<List<Long>, List<BigInteger>> groups = new HashMap<>();
        for (int group = 0; group < count; group++) {
            List<Long> key = new ArrayList<>();
            for (int index = 0; index < layout.keys().size(); index++) {
                KeyColumn column = layout.keys().get(index);
                long word = words[column.word()][group] >>> column.shift();
                long value = column.bits() == Integer.SIZE ? (int) word : word;
                key.add((nulls[group] >>> index & 1) == 1 ? null : (Long) value);
            }
            List<BigInteger> states = new ArrayList<>();
            for (AggregateColumn aggregate : layout.aggregates()) {
                int word = table.tableLayout().states()[aggregate.firstState()];
                long low = words[word][group];
                if (aggregate.function() != Function.COUNT && (nulls[group] >>> aggregate.nullBit() & 1) == 1) {
                    states.add(null);
                    continue;
                }
                states.add(switch (aggregate.function()) {
                    case COUNT, SUM_BIGINT -> BigInteger.valueOf(low);
                    case SUM_DECIMAL -> Int128.valueOf(words[word + 1][group], low).toBigInteger().add(BigInteger.valueOf(words[word + 2][group]).shiftLeft(128));
                    case MIN, MAX -> {
                        long[] value = {low};
                        RadixGroupTable.restoreExtremes(layout.states().get(aggregate.firstState()), value, null, 1);
                        yield BigInteger.valueOf(value[0]);
                    }
                    case SUM_DOUBLE, AVERAGE_DOUBLE, AVERAGE_DECIMAL -> throw new AssertionError("Unexpected function " + aggregate.function());
                });
            }
            groups.put(key, states);
        }
        return groups;
    }

    private static Block[] blocks(Page page)
    {
        return IntStream.range(0, page.getChannelCount()).mapToObj(page::getBlock).toArray(Block[]::new);
    }
}
