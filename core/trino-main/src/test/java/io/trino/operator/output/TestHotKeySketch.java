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
import io.trino.execution.OutputSkewReport;
import io.trino.execution.OutputSkewReport.HotKey;
import io.trino.execution.SaltedKeys;
import io.trino.execution.SaltedKeys.SaltedKey;
import io.trino.spi.Page;
import io.trino.spi.block.LongArrayBlock;
import io.trino.spi.type.Type;
import io.trino.type.BlockTypeOperators;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.util.Arrays;
import java.util.List;
import java.util.Optional;
import java.util.Random;
import java.util.SplittableRandom;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.IntToLongFunction;
import java.util.stream.IntStream;

import static com.google.common.collect.ImmutableList.toImmutableList;
import static com.google.common.collect.Iterables.getOnlyElement;
import static io.airlift.slice.Slices.utf8Slice;
import static io.trino.block.BlockAssertions.createStringsBlock;
import static io.trino.metadata.InternalBlockEncodingSerde.TESTING_BLOCK_ENCODING_SERDE;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.VarcharType.VARCHAR;
import static org.assertj.core.api.Assertions.assertThat;

final class TestHotKeySketch
{
    private static final int ROWS = 1_000_000;
    private static final int ROWS_PER_PAGE = 1_000;

    private final AtomicInteger statusChanges = new AtomicInteger();
    private final HotKeyTracker tracker = new HotKeyTracker(statusChanges::incrementAndGet);

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void testDominantKey(boolean rowWise)
    {
        OutputSkewReport report = report(row -> row % 2 == 0 ? -7 : row, rowWise);
        assertThat(report.rowCount()).isEqualTo(ROWS);
        HotKey hotKey = getOnlyElement(report.hotKeys());
        assertThat(value(hotKey)).isEqualTo(-7);
        assertThat(hotKey.homePartition()).isEqualTo(3);
        assertThat(hotKey.rowCount()).isBetween(ROWS * 45L / 100, ROWS * 55L / 100);
        assertThat(statusChanges).hasValue(1);
    }

    @Test
    void testZipf()
    {
        double[] cumulative = new double[100_000];
        double total = 0;
        for (int i = 0; i < cumulative.length; i++) {
            total += Math.pow(i + 1, -1.3);
            cumulative[i] = total;
        }
        Random random = new Random(42);
        double scale = total;
        OutputSkewReport report = report(_ -> {
            int index = Arrays.binarySearch(cumulative, random.nextDouble() * scale);
            return index < 0 ? -index : index + 1;
        });
        assertThat(report.hotKeys().stream().limit(3).map(TestHotKeySketch::value).collect(toImmutableList())).containsExactly(1L, 2L, 3L);
        for (int i = 0; i < 3; i++) {
            double expectedRows = ROWS * Math.pow(i + 1, -1.3) / total;
            assertThat((double) report.hotKeys().get(i).rowCount()).isBetween(expectedRows * 0.7, expectedRows * 1.1);
        }
    }

    @Test
    void testNoHotKey()
    {
        Random random = new Random(42);
        assertThat(report(_ -> random.nextInt(1_000_000)).hotKeys()).isEmpty();
        // A sample of every 64th row would see a single key
        assertThat(report(row -> row % 64).hotKeys()).isEmpty();
        assertThat(statusChanges).hasValue(0);
    }

    @Test
    void testManyHotKeys()
    {
        assertThat(report(row -> row % 20).hotKeys().stream().map(TestHotKeySketch::value))
                .hasSize(20)
                .doesNotHaveDuplicates();

        // A salted key gives its place to others
        HotKey salted = tracker.getReport().orElseThrow().hotKeys().getFirst();
        tracker.setSaltedKeys(new SaltedKeys(1, ImmutableList.of(new SaltedKey(salted.key(), salted.homePartition(), ImmutableList.of(0, 1)))));
        assertThat(tracker.getReport().orElseThrow().hotKeys())
                .hasSize(19)
                .doesNotContain(salted);

        // Long keys do not make the task status large, and do not keep out a short one
        HotKeyTracker longKeys = new HotKeyTracker(() -> {});
        HotKey shortKey = new HotKey(utf8Slice("short"), 0, 50_000);
        longKeys.addRows(ROWS, ImmutableList.<HotKey>builder()
                .addAll(IntStream.range(0, 10).mapToObj(i -> new HotKey(utf8Slice(String.valueOf(i).repeat(1000)), 0, 90_000 - i)).iterator())
                .add(shortKey)
                .build());
        List<HotKey> reported = longKeys.getReport().orElseThrow().hotKeys();
        assertThat(reported).hasSize(9);
        assertThat(reported.getFirst().rowCount()).isEqualTo(90_000);
        assertThat(reported.getLast()).isEqualTo(shortKey);
    }

    @Test
    void testManyPartitionsReportSmallerShares()
    {
        HotKey hotKey = new HotKey(utf8Slice("key"), 0, 5_000);
        tracker.addRows(ROWS, ImmutableList.of(hotKey));
        assertThat(tracker.getReport().orElseThrow().hotKeys()).isEmpty();
        // 0.4% of the rows are hot with 1,000 partitions
        tracker.setPartitionCount(1000);
        assertThat(tracker.getReport().orElseThrow().hotKeys()).containsExactly(hotKey);
    }

    @Test
    void testLargeKeyIsNotReported()
    {
        HotKeySketch sketch = sketch(VARCHAR);
        sketch.addRun(new Page(createStringsBlock("x".repeat(PartitioningKeySerde.MAX_KEY_SIZE_IN_BYTES))), 0, ROWS, 0);
        sketch.publish(tracker);
        assertThat(tracker.getReport()).contains(new OutputSkewReport(ROWS, ImmutableList.of()));
    }

    private OutputSkewReport report(IntToLongFunction values)
    {
        return report(values, false);
    }

    private OutputSkewReport report(IntToLongFunction values, boolean rowWise)
    {
        HotKeySketch sketch = sketch(BIGINT);
        int[] partitions = new int[ROWS_PER_PAGE];
        Arrays.fill(partitions, 3);
        for (int row = 0; row < ROWS; row += ROWS_PER_PAGE) {
            long[] page = new long[ROWS_PER_PAGE];
            for (int i = 0; i < page.length; i++) {
                page[i] = values.applyAsLong(row + i);
            }
            Page arguments = new Page(new LongArrayBlock(page.length, Optional.empty(), page));
            if (rowWise) {
                for (int position = 0; position < page.length; position++) {
                    sketch.add(arguments, position, partitions[position]);
                }
            }
            else {
                sketch.addAll(arguments, 0, page.length, partitions);
            }
            sketch.publish(tracker);
        }
        return tracker.getReport().orElseThrow();
    }

    private static HotKeySketch sketch(Type type)
    {
        List<Type> types = ImmutableList.of(type);
        // With a random seed, the row count of a key would sometimes be outside the bounds of the tests
        return new HotKeySketch(
                new PartitioningKeyOperators(types, new BlockTypeOperators()),
                new PartitioningKeySerde(types, TESTING_BLOCK_ENCODING_SERDE),
                new SplittableRandom(42));
    }

    private static long value(HotKey hotKey)
    {
        return BIGINT.getLong(new PartitioningKeySerde(ImmutableList.of(BIGINT), TESTING_BLOCK_ENCODING_SERDE).decode(hotKey.key()).getBlock(0), 0);
    }
}
