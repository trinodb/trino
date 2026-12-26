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
package io.trino.operator.output;

import com.google.common.collect.ImmutableList;
import io.airlift.slice.Slice;
import io.trino.connector.CatalogServiceProvider;
import io.trino.execution.SaltedKeys;
import io.trino.execution.SaltedKeys.SaltedKey;
import io.trino.operator.NullSafeHashCompiler;
import io.trino.operator.PartitionFunction;
import io.trino.spi.Page;
import io.trino.spi.block.Block;
import io.trino.spi.block.BlockBuilder;
import io.trino.spi.type.DecimalType;
import io.trino.spi.type.Int128;
import io.trino.spi.type.Type;
import io.trino.spi.type.TypeOperators;
import io.trino.sql.planner.PartitionFunctionProvider;
import io.trino.type.BlockTypeOperators;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.function.IntFunction;
import java.util.function.IntPredicate;
import java.util.stream.IntStream;

import static io.trino.SessionTestUtils.TEST_SESSION;
import static io.trino.block.BlockAssertions.createDoublesBlock;
import static io.trino.block.BlockAssertions.createLongsBlock;
import static io.trino.block.BlockAssertions.createStringsBlock;
import static io.trino.metadata.InternalBlockEncodingSerde.TESTING_BLOCK_ENCODING_SERDE;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.DecimalType.createDecimalType;
import static io.trino.spi.type.DoubleType.DOUBLE;
import static io.trino.spi.type.VarcharType.VARCHAR;
import static io.trino.sql.planner.SystemPartitioningHandle.FIXED_HASH_DISTRIBUTION;
import static java.lang.Double.longBitsToDouble;
import static org.assertj.core.api.Assertions.assertThat;

final class TestSaltingPartitionFunction
{
    private static final int PARTITIONS = 16;
    private static final int ROWS = 3_000;
    private static final TypeOperators TYPE_OPERATORS = new TypeOperators();

    @Test
    void testBigint()
    {
        assertSalted(ImmutableList.of(BIGINT), longs(row -> (long) (row % 3 == 0 ? 42 : row)), row -> row % 3 == 0);
    }

    @Test
    void testCompositeKey()
    {
        List<String> names = IntStream.range(0, ROWS).mapToObj(row -> row % 3 == 2 ? "other" : "hot").toList();
        assertSalted(ImmutableList.of(VARCHAR, BIGINT), createStringsBlock(names), longs(row -> (long) (row % 3 == 1 ? -row : 42)), row -> row % 3 == 0);
    }

    @Test
    void testNull()
    {
        // Zero has the hash of null, and so the same home, but is not the salted key
        Block keys = longs(row -> row % 3 == 0 ? null : Long.valueOf(row % 3 == 1 ? 0 : row));
        PartitionFunction base = partitionFunction(ImmutableList.of(BIGINT));
        assertThat(base.getPartition(new Page(keys), 1)).isEqualTo(base.getPartition(new Page(keys), 0));
        assertSalted(ImmutableList.of(BIGINT), keys, row -> row % 3 == 0);
    }

    @Test
    void testLongDecimal()
    {
        // The keys differ only in their high or only in their low word
        DecimalType type = createDecimalType(38);
        BlockBuilder keys = type.createFixedSizeBlockBuilder(ROWS);
        for (int row = 0; row < ROWS; row++) {
            type.writeObject(keys, row % 3 == 0 ? Int128.valueOf(1, 1) : row % 3 == 1 ? Int128.valueOf(1, 2) : Int128.valueOf(2, 1));
        }
        assertSalted(ImmutableList.of(type), keys.build(), row -> row % 3 == 0);
    }

    @Test
    void testNaN()
    {
        // All forms of NaN are identical, although the join does not match them
        double otherNaN = longBitsToDouble(0xFFF8000000000001L);
        Block keys = createDoublesBlock(IntStream.range(0, ROWS).mapToObj(row -> row % 3 == 0 ? Double.NaN : row % 3 == 1 ? otherNaN : row).toList());
        assertSalted(ImmutableList.of(DOUBLE), keys, row -> row % 3 != 2);
    }

    @Test
    void testNegativeZero()
    {
        // Both zeros are one key to the join, and are identical to the type
        Block keys = createDoublesBlock(IntStream.range(0, ROWS).mapToObj(row -> row % 3 == 0 ? 0.0 : row % 3 == 1 ? -0.0 : row).toList());
        assertSalted(ImmutableList.of(DOUBLE), keys, row -> row % 3 != 2);
    }

    @Test
    void testOnlyHigherVersionReplacesKeys()
    {
        Page page = new Page(createLongsBlock(42));
        HotKeyTracker tracker = new HotKeyTracker(() -> {});
        PartitionFunction base = partitionFunction(ImmutableList.of(BIGINT));
        PartitionFunction function = saltingPartitionFunction(ImmutableList.of(BIGINT), base, tracker);
        Slice key = serde(ImmutableList.of(BIGINT)).encode(page, 0);
        int home = base.getPartition(page, 0);
        int first = (home + 1) % PARTITIONS;
        int second = (home + 2) % PARTITIONS;

        assertThat(function.getPartition(page, 0)).isEqualTo(home);
        tracker.setSaltedKeys(new SaltedKeys(2, ImmutableList.of(new SaltedKey(key, home, ImmutableList.of(first)))));
        assertThat(function.getPartition(page, 0)).isEqualTo(first);
        tracker.setSaltedKeys(new SaltedKeys(1, ImmutableList.of(new SaltedKey(key, home, ImmutableList.of(second)))));
        assertThat(function.getPartition(page, 0)).isEqualTo(first);
        tracker.setSaltedKeys(new SaltedKeys(3, ImmutableList.of()));
        assertThat(function.getPartition(page, 0)).isEqualTo(home);
    }

    private static void assertSalted(List<Type> types, Block column, IntPredicate salted)
    {
        assertSalted(types, new Page(column), salted);
    }

    private static void assertSalted(List<Type> types, Block firstColumn, Block secondColumn, IntPredicate salted)
    {
        assertSalted(types, new Page(firstColumn, secondColumn), salted);
    }

    /**
     * Salts the key of the first row, and checks that exactly the salted rows are spread evenly.
     */
    private static void assertSalted(List<Type> types, Page page, IntPredicate salted)
    {
        PartitionFunction base = partitionFunction(types);
        int home = base.getPartition(page, 0);
        List<Integer> targets = ImmutableList.of(home, (home + 3) % PARTITIONS, (home + 5) % PARTITIONS, (home + 6) % PARTITIONS);
        HotKeyTracker tracker = new HotKeyTracker(() -> {});
        tracker.setSaltedKeys(new SaltedKeys(1, ImmutableList.of(new SaltedKey(serde(types).encode(page, 0), home, targets))));
        PartitionFunction function = saltingPartitionFunction(types, base, tracker);

        int[] partitions = new int[ROWS];
        function.getPartitions(page, 0, ROWS, partitions);
        assertPartitions(base, page, partitions, targets, salted);

        assertPartitions(base, page, IntStream.range(0, ROWS).map(row -> function.getPartition(page, row)).toArray(), targets, salted);
    }

    private static void assertPartitions(PartitionFunction base, Page page, int[] partitions, List<Integer> targets, IntPredicate salted)
    {
        int saltedRows = 0;
        int[] rowsPerTarget = new int[PARTITIONS];
        for (int row = 0; row < ROWS; row++) {
            if (salted.test(row)) {
                saltedRows++;
                rowsPerTarget[partitions[row]]++;
            }
            else {
                assertThat(partitions[row]).isEqualTo(base.getPartition(page, row));
            }
        }
        int rowsPerTargetFloor = saltedRows / targets.size();
        assertThat(targets).allSatisfy(target -> assertThat(rowsPerTarget[target]).isBetween(rowsPerTargetFloor, rowsPerTargetFloor + 1));
    }

    private static PartitionFunction partitionFunction(List<Type> types)
    {
        return new PartitionFunctionProvider(new NullSafeHashCompiler(TYPE_OPERATORS), CatalogServiceProvider.fail())
                .getPartitionFunction(TEST_SESSION, FIXED_HASH_DISTRIBUTION, types, IntStream.range(0, PARTITIONS).toArray());
    }

    private static PartitionFunction saltingPartitionFunction(List<Type> types, PartitionFunction base, HotKeyTracker tracker)
    {
        return new SaltingPartitionFunction.Factory(types, new BlockTypeOperators(TYPE_OPERATORS), TESTING_BLOCK_ENCODING_SERDE, tracker).create(base);
    }

    private static PartitioningKeySerde serde(List<Type> types)
    {
        return new PartitioningKeySerde(types, TESTING_BLOCK_ENCODING_SERDE);
    }

    private static Block longs(IntFunction<Long> values)
    {
        return createLongsBlock(IntStream.range(0, ROWS).mapToObj(values).toList());
    }
}
