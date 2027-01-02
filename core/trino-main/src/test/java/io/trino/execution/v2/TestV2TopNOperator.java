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
import com.google.common.util.concurrent.ListenableFuture;
import com.google.common.util.concurrent.SettableFuture;
import io.airlift.slice.Slice;
import io.airlift.slice.Slices;
import io.airlift.units.DataSize;
import io.trino.operator.GroupedTopNRowNumberBuilder;
import io.trino.operator.NoChannelGroupByHash;
import io.trino.operator.PageOrdering;
import io.trino.operator.PageWithPositionComparator;
import io.trino.operator.project.SelectedPositions;
import io.trino.spi.Page;
import io.trino.spi.block.Block;
import io.trino.spi.block.DictionaryBlock;
import io.trino.spi.block.LongArrayBlock;
import io.trino.spi.block.RunLengthEncodedBlock;
import io.trino.spi.block.VariableWidthBlock;
import io.trino.spi.connector.SortOrder;
import io.trino.spi.type.Type;
import io.trino.spi.type.TypeOperators;
import io.trino.sql.gen.OrderingCompiler;
import io.trino.sql.planner.plan.PlanNodeId;
import it.unimi.dsi.fastutil.ints.Int2IntOpenHashMap;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.EnumSource;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Optional;
import java.util.Random;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Function;
import java.util.function.IntFunction;
import java.util.stream.IntStream;

import static com.google.common.collect.ImmutableList.toImmutableList;
import static com.google.common.collect.ImmutableSet.toImmutableSet;
import static com.google.common.util.concurrent.MoreExecutors.directExecutor;
import static io.airlift.slice.SizeOf.instanceSize;
import static io.airlift.slice.SizeOf.sizeOfByteArray;
import static io.airlift.slice.SizeOf.sizeOfIntArray;
import static io.airlift.slice.SizeOf.sizeOfLongArray;
import static io.airlift.slice.SizeOf.sizeOfObjectArray;
import static io.airlift.slice.Slices.utf8Slice;
import static io.airlift.units.DataSize.Unit.KILOBYTE;
import static io.airlift.units.DataSize.Unit.MEGABYTE;
import static io.trino.SessionTestUtils.TEST_SESSION;
import static io.trino.block.BlockAssertions.createLongSequenceBlock;
import static io.trino.block.BlockAssertions.createLongsBlock;
import static io.trino.block.BlockAssertions.createStringsBlock;
import static io.trino.execution.SplitRunner.BlockedReason.MEMORY;
import static io.trino.execution.SplitRunner.BlockedReason.OUTPUT;
import static io.trino.execution.v2.TestingBatches.batchOf;
import static io.trino.execution.v2.TestingBatches.fromPage;
import static io.trino.execution.v2.V2DriverHarness.collect;
import static io.trino.execution.v2.V2DriverHarness.sink;
import static io.trino.execution.v2.V2DriverHarness.source;
import static io.trino.operator.PageAssertions.assertPageEquals;
import static io.trino.operator.project.SelectedPositions.positionsList;
import static io.trino.operator.project.SelectedPositions.positionsRange;
import static io.trino.spi.connector.SortOrder.ASC_NULLS_FIRST;
import static io.trino.spi.connector.SortOrder.ASC_NULLS_LAST;
import static io.trino.spi.connector.SortOrder.DESC_NULLS_LAST;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.TypeUtils.readNativeValue;
import static io.trino.spi.type.TypeUtils.writeNativeValues;
import static io.trino.spi.type.VarcharType.VARCHAR;
import static java.util.Collections.nCopies;
import static java.util.concurrent.TimeUnit.SECONDS;
import static org.assertj.core.api.Assertions.assertThat;

@Timeout(30)
final class TestV2TopNOperator
{
    private static final OrderingCompiler ORDERING = new OrderingCompiler(new TypeOperators());

    private final V2DriverHarness harness = V2DriverHarness.create();

    @AfterEach
    void tearDown()
    {
        harness.close();
    }

    @Test
    void testSelectedRowsSurviveReaderReuse()
            throws Exception
    {
        // Sort on the first and last channels, with payload between them.
        List<Type> types = ImmutableList.of(BIGINT, VARCHAR, VARCHAR, BIGINT);
        var topN = topN(types, ImmutableList.of(0, 3), ImmutableList.of(ASC_NULLS_FIRST, DESC_NULLS_LAST), 5);
        var limit = new OperatorFactory(2, new PlanNodeId("limit"), "limit", _ -> new LimitOperator(5));
        List<String> loads = new ArrayList<>();
        List<Page> results = new ArrayList<>();
        var running = submit(context -> output -> {
            long[] keys = {-100, 5, 8, -200, 5, 2, 1};
            long[] valid = {~(1L << 2)};
            long[] ids = {0, 1, 2, 3, 4, 5, 6};
            int[] nameIds = {0, 1, 0, 1, 0, 1, 0};
            var scores = new LongArrayBlock(keys.length, Optional.of(valid), keys);
            var rowIds = new LongArrayBlock(ids.length, Optional.empty(), ids);
            var text = utf8Slice("first");
            var value = new VariableWidthBlock(1, text, new int[] {0, text.length()}, Optional.empty());
            var payload = RunLengthEncodedBlock.create(value, keys.length);
            var nameBytes = utf8Slice("aabb");
            var names = DictionaryBlock.create(keys.length, new VariableWidthBlock(2, nameBytes, new int[] {0, 2, 4}, Optional.empty()), nameIds);
            var page = new Page(scores, payload, rowIds, names);
            var consumer = context.driverContext().getV2Accounting().operators().get(1);
            for (int read = 0; read < 3; read++) {
                context.checkpoint();
                assertThat(output.demand()).isEqualTo(Long.MAX_VALUE);
                int[] positions = {-1, 3, 1, 0, 3, 4, -1};
                if (read > 0) {
                    // This row ties the root's score. Its ID admits it in the
                    // second read and rejects it in the third.
                    keys[1] = 5;
                    ids[1] = read == 1 ? 9 : 3;
                    text.setBytes(0, utf8Slice("later"));
                    nameBytes.setBytes(0, utf8Slice("ccdd"));
                    positions = new int[] {-1, 0, 3, 4, -1};
                }
                var batch = batchOf(keys.length,
                        selection -> load(loads, "scores", selection, scores),
                        _ -> {
                            throw new AssertionError("Projected-out column loaded");
                        },
                        selection -> {
                            // A legacy adapter would force this column before
                            // delivering any input positions to TopN.
                            assertThat(consumer.inputPositions()).isPositive();
                            return load(loads, "text", selection, payload);
                        },
                        selection -> load(loads, "ids", selection, rowIds),
                        selection -> load(loads, "names", selection, names))
                        .select(positionsRange(1, 6))
                        .select(positionsList(positions, 1, positions.length - 2))
                        .project(0, 2, 4, 3);
                var memory = context.localMemoryContext();
                memory.setBytes(page.getRetainedSizeInBytes());
                try {
                    context.waitForMemory();
                    assertThat(output.emit(batch)).isTrue();
                }
                finally {
                    Arrays.fill(keys, 99);
                    Arrays.fill(valid, -1);
                    Arrays.fill(ids, 99);
                    Arrays.fill(nameIds, 1);
                    Arrays.fill(positions, 0);
                    text.setBytes(0, utf8Slice("!!!!!"));
                    nameBytes.setBytes(0, utf8Slice("!!!!"));
                    memory.setBytes(0);
                }
            }
        }, ImmutableList.of(topN, limit), collect(3, results));
        running.awaitSuccess();

        // Every row of the first read enters the heap, so it is copied once.
        // In later reads one score ties the root's and the others are worse.
        // These columns are computed for each selection, so only the row that
        // ties loads its ID. The second read copies it, since it displaces the
        // root, and reuses the keys it compared. The third read loads only its
        // keys.
        assertThat(loads).containsExactly(
                "scores 5",
                "ids 5",
                "text 5",
                "names 5",
                "scores 3",
                "scores 1",
                "ids 1",
                "text 1",
                "names 1",
                "scores 3",
                "scores 1",
                "ids 1");
        // Both copies of the selected peer survive, with the compact RLE and
        // dictionary values they had when they were read.
        assertThat(results).singleElement().satisfies(page -> assertPageEquals(types, page, new Page(
                createLongsBlock(null, 2L, 5L, 5L, 5L),
                createStringsBlock("first", "first", "later", "first", "first"),
                createStringsBlock("aa", "bb", "dd", "aa", "aa"),
                createLongsBlock(2, 5, 9, 4, 4))));
    }

    @Test
    void testUnselectedPayloadDoesNotConsumeCopyBudget()
            throws Exception
    {
        // The reader owns a two-megabyte value. There is room for the
        // selected rows and heap, but no second copy of that value.
        Page input = new Page(createLongsBlock(2, 1, 0), createStringsBlock("two", "one", "x".repeat(2 * 1024 * 1024)));
        harness.task().getQueryContext().initializeMemoryLimits(false, input.getRetainedSizeInBytes() + DataSize.of(1, MEGABYTE).toBytes());
        List<Type> types = ImmutableList.of(BIGINT, VARCHAR);
        var topN = topN(types, 0, 3);
        List<Page> results = new ArrayList<>();
        submit(context -> output -> {
            context.checkpoint();
            try (var memory = OperatorMemory.create(context)) {
                try (var _ = memory.charge(input.getRetainedSizeInBytes())) {
                    Batch batch = Batch.source(input.getPositionCount(), input.getChannelCount(), _ -> false, input::getBlock);
                    assertThat(output.emitFinal(batch.select(positionsList(new int[] {1, 0, 1}, 0, 3)))).isTrue();
                }
                memory.verifyReleased();
            }
        }, ImmutableList.of(topN), collect(2, results)).awaitSuccess();
        assertThat(results).singleElement().satisfies(page -> assertPageEquals(types, page, new Page(
                createLongsBlock(1, 1, 2),
                createStringsBlock("one", "one", "two"))));
    }

    @Test
    void testLosingPageReservesScratchBeforeLoadingKeys()
            throws Exception
    {
        // A small seed fills the heap, and every row of a larger page loses.
        // The scratch still grows with the page, and is reserved as if rows
        // could win, but the heap never sees the page.
        int size = 4096;
        List<Type> types = ImmutableList.of(VARCHAR, BIGINT);
        var ordering = ORDERING.compilePageOrdering(ImmutableList.of(BIGINT), ImmutableList.of(1), ImmutableList.of(ASC_NULLS_FIRST));
        var topN = TopNOperator.createOperatorFactory(1, new PlanNodeId("top"), types, ImmutableList.of(1), 2, ordering);
        var seed = new Page(createStringsBlock("a", "b"), createLongsBlock(1, 2));
        var losing = new Page(createStringsBlock(nCopies(size, "x")), createLongSequenceBlock(10, 10 + size));
        // The scratch of the comparison and four lists of the rows the filter
        // keeps, in different coordinates.
        long scratch = 7 * sizeOfIntArray(size) + 3 * sizeOfLongArray(size) + sizeOfObjectArray(2) + Page.getInstanceSizeInBytes(2);

        var reference = new GroupedTopNRowNumberBuilder(types, ordering, 2, false, new int[0], new NoChannelGroupByHash());
        assertThat(reference.processPage(seed).process()).isTrue();
        long seeded = reference.getEstimatedSizeInBytes();

        var pool = harness.memoryPool();
        List<String> loads = new ArrayList<>();
        List<Page> results = new ArrayList<>();
        try (var pressure = MemoryPressureFixture.on(harness.task())) {
            var running = submit(context -> output -> {
                context.checkpoint();
                assertThat(context.emitOwned(output, seed)).isTrue();
                assertThat(pool.getReservedBytes()).isEqualTo(seeded);
                var topNMemory = context.driverContext().getV2Accounting().operators().get(1).operatorMemory();
                try (var memory = OperatorMemory.create(context)) {
                    try (var _ = memory.charge(losing.getRetainedSizeInBytes())) {
                        pressure.leave(scratch / 2);
                        assertThat(output.emit(batchOf(
                                size,
                                selection -> load(loads, "text", selection, losing.getBlock(0)),
                                selection -> load(loads, "keys", selection, losing.getBlock(1))))).isTrue();
                        // The heap did not grow, so only it stays charged.
                        assertThat(topNMemory.usedBytesOpaque()).isEqualTo(seeded);
                    }
                    memory.verifyReleased();
                }
            }, ImmutableList.of(topN), collect(2, results));

            running.assertBlocked(MEMORY);
            assertThat(loads).isEmpty();
            assertThat(running.operatorBytes(1)).isEqualTo(seeded + scratch);
            pressure.relieve();
            running.awaitSuccess();
        }
        assertThat(loads).containsExactly("keys " + size);
        assertThat(results).singleElement().satisfies(page -> assertPageEquals(types, page, seed));
    }

    private enum Outcome
    {
        CANCEL_RESERVATION,
        CANCEL_OUTPUT,
        FAIL_OUTPUT,
        DRAIN,
    }

    @ParameterizedTest
    @EnumSource(Outcome.class)
    void testSparseSurvivorAndRelease(Outcome outcome)
            throws Exception
    {
        int count = 64;
        String large = "x".repeat(16 * 1024);
        IntFunction<String> medium = position -> "%04d".formatted(position).repeat(256);
        var first = new Page(createLongSequenceBlock(100, 100 + count), createStringsBlock(nCopies(count, large)));
        var second = new Page(createLongSequenceBlock(0, count - 1), createStringsBlock(IntStream.range(0, count - 1).mapToObj(medium).toList()));
        var ordering = ORDERING.compilePageOrdering(ImmutableList.of(BIGINT), ImmutableList.of(0), ImmutableList.of(ASC_NULLS_FIRST));
        List<Type> types = ImmutableList.of(BIGINT, VARCHAR);
        var topN = TopNOperator.createOperatorFactory(1, new PlanNodeId("top"), types, ImmutableList.of(0), count, ordering);

        // Account for exactly one detached heap at each transfer. Use the
        // shared builder for sizing only, with a separate row oracle below.
        var reference = new GroupedTopNRowNumberBuilder(types, ordering, count, false, new int[0], new NoChannelGroupByHash());
        assertThat(reference.processPage(first).process()).isTrue();
        long retained = reference.getEstimatedSizeInBytes();
        assertThat(retained).isGreaterThanOrEqualTo((long) count * large.length());
        assertThat(reference.processPage(TestingBatches.copy(fromPage(second))).process()).isTrue();
        long compacted = reference.getEstimatedSizeInBytes();
        assertThat(compacted).isPositive().isLessThan(retained / 2);
        long pageBytes = reference.buildResult().next().getRetainedSizeInBytes();
        long draining = reference.getEstimatedSizeInBytes();

        var pool = harness.memoryPool();
        var credit = SettableFuture.<Void>create();
        List<String> events = new ArrayList<>();
        try (var pressure = MemoryPressureFixture.on(harness.task())) {
            var running = submit(context -> output -> {
                context.checkpoint();
                assertThat(context.emitOwned(output, first)).isTrue();
                assertThat(pool.getReservedBytes()).isEqualTo(retained);
                // Leave room for the next borrowed input and its scratch, but not for
                // its surviving rows. Their copy is allocated before the heap
                // waits, while it still retains the whole first page.
                pressure.leave(second.getRetainedSizeInBytes() + DataSize.of(16, KILOBYTE).toBytes());
                context.checkpoint();
                var reader = context.localMemoryContext();
                reader.setBytes(second.getRetainedSizeInBytes());
                try {
                    context.waitForMemory();
                    assertThat(output.emitFinal(fromPage(second))).isTrue();
                }
                finally {
                    reader.setBytes(0);
                }
                // Only key 100 still references the first page. The builder
                // compacts it at the end of processPage, before the next read.
                assertThat(pool.getReservedBytes()).isEqualTo(compacted);
            }, ImmutableList.of(topN), sink(2, context -> new Sink()
            {
                @Override
                public boolean emit(Batch batch)
                {
                    events.add("waiting");
                    context.await(credit, OUTPUT);
                    assertThat(batch.positionCount()).isEqualTo(count);
                    for (int position = 0; position < count - 1; position++) {
                        assertThat(BIGINT.getLong(batch.block(0), position)).isEqualTo(position);
                        assertThat(VARCHAR.getSlice(batch.block(1), position).toStringUtf8()).isEqualTo(medium.apply(position));
                    }
                    assertThat(BIGINT.getLong(batch.block(0), count - 1)).isEqualTo(100);
                    assertThat(VARCHAR.getSlice(batch.block(1), count - 1).toStringUtf8()).isEqualTo(large);
                    events.add("received");
                    return true;
                }

                @Override
                public void finish()
                {
                    // Operator contexts are still live. Destroy must not mask
                    // an unbalanced release on the successful path.
                    assertThat(pool.getReservedBytes()).isZero();
                    events.add("finished");
                }
            }));

            running.assertBlocked(MEMORY);
            assertThat(running.localOperatorBytes(0)).isEqualTo(second.getRetainedSizeInBytes());
            assertThat(running.operatorBytes(1)).isGreaterThan(retained + (count - 1L) * medium.apply(0).length());
            assertThat(pool.getReservedBytes()).isEqualTo(pressure.held() + second.getRetainedSizeInBytes() + running.operatorBytes(1));
            if (outcome != Outcome.CANCEL_RESERVATION) {
                pressure.relieve();
                running.assertBlocked(OUTPUT);
                assertThat(running.emittingOperatorBytes(1)).isEqualTo(pageBytes);
                assertThat(running.operatorBytes(1)).isEqualTo(draining + pageBytes);
                assertThat(pool.getReservedBytes()).isEqualTo(draining + pageBytes);
            }

            switch (outcome) {
                case DRAIN -> {
                    credit.set(null);
                    running.awaitSuccess();
                    assertThat(events).containsExactly("waiting", "received", "finished");
                }
                case FAIL_OUTPUT -> {
                    var failure = new IllegalStateException("Output failed");
                    credit.setException(failure);
                    running.assertFailedWith(failure);
                    assertThat(events).containsExactly("waiting");
                }
                case CANCEL_RESERVATION, CANCEL_OUTPUT -> {
                    running.cancel();
                    assertThat(events).containsExactlyElementsOf(outcome == Outcome.CANCEL_OUTPUT ? ImmutableList.of("waiting") : ImmutableList.of());
                }
            }
            assertThat(running.driver().getMemoryUsage()).isZero();
            assertThat(running.driver().isFullyBlocked()).isFalse();
            assertThat(pool.getReservedBytes()).isEqualTo(pressure.held());
        }
    }

    private enum Narrowing
    {
        ACCEPT,
        // a peer's threshold already dropped every other row, and the reader
        // is first offered the survivors when the heap copies them
        ACCEPT_AFTER_THRESHOLD,
        CANCEL,
        REFUSE,
    }

    /**
     * A reader that accepts the survivors shrinks its keys to them, lowers its
     * charge and reuses the old key storage. The heap references the old keys
     * until it installs the copy, so it charges them through the payload wait.
     * A reader that refuses still charges them too, until the heap is measured
     * again.
     */
    @ParameterizedTest
    @EnumSource(Narrowing.class)
    void testHeapChargesOldKeysUntilSurvivorsInstalled(Narrowing narrowing)
            throws Exception
    {
        int count = 64;
        IntFunction<String> key = position -> "%04d".formatted(position).repeat(4096);
        Slice keyStorage = Slices.allocate(count * key.apply(0).length());
        int[] offsets = new int[count + 1];
        for (int position = 0; position < count; position++) {
            keyStorage.setBytes(offsets[position], utf8Slice(key.apply(position)));
            offsets[position + 1] = offsets[position] + key.apply(position).length();
        }
        Block keys = new VariableWidthBlock(count, keyStorage, offsets, Optional.empty());
        long keyBytes = keys.getRetainedSizeInBytes();
        List<Type> types = ImmutableList.of(VARCHAR, BIGINT);
        var topN = topN(types, 0, 2);
        var expected = new Page(createStringsBlock(key.apply(0), key.apply(1)), createLongsBlock(0, 1));
        if (narrowing == Narrowing.ACCEPT_AFTER_THRESHOLD) {
            harness.run(ImmutableList.of(expected), topN);
        }

        var pool = harness.memoryPool();
        List<Page> results = new ArrayList<>();
        try (var pressure = MemoryPressureFixture.on(harness.task())) {
            var running = submit(context -> output -> {
                context.checkpoint();
                var topNMemory = context.driverContext().getV2Accounting().operators().get(1).operatorMemory();
                try (var memory = OperatorMemory.create(context)) {
                    var reader = memory.allocate("reader");
                    reader.reserve(keyBytes);
                    Block[] blocks = {keys, createLongSequenceBlock(0, count)};
                    Batch batch = Batch.source(count, blocks.length, positions -> {
                        if (narrowing != Narrowing.REFUSE) {
                            for (int channel = 0; channel < blocks.length; channel++) {
                                blocks[channel] = copy(blocks[channel], positions);
                            }
                            reader.set(blocks[0].getRetainedSizeInBytes());
                            keyStorage.fill((byte) '!');
                        }
                        // Leave no room for the payload, which loads only after this.
                        pressure.leave(1);
                        return narrowing != Narrowing.REFUSE;
                    }, channel -> {
                        if (channel == 1) {
                            reader.reserve(blocks[0].getRetainedSizeInBytes() + blocks[1].getRetainedSizeInBytes());
                        }
                        return blocks[channel];
                    });
                    assertThat(output.emitFinal(batch)).isTrue();
                    // Measured again, the heap retains only the survivors.
                    assertThat(topNMemory.usedBytesOpaque()).isLessThan(keyBytes / 4);
                    reader.release();
                }
            }, ImmutableList.of(topN), collect(2, results));

            running.assertBlocked(MEMORY);
            long readerBytes = running.operatorBytes(0);
            long topNBytes = running.operatorBytes(1);
            assertThat(pool.getReservedBytes()).isEqualTo(pressure.held() + readerBytes + topNBytes);
            assertThat(topNBytes).isGreaterThanOrEqualTo(keyBytes);
            if (narrowing == Narrowing.REFUSE) {
                // The reader still lends the keys, so this call charges them twice.
                assertThat(readerBytes).isGreaterThan(keyBytes);
            }
            else {
                assertThat(readerBytes).isLessThan(keyBytes / 4);
            }

            if (narrowing == Narrowing.CANCEL) {
                running.cancel();
                assertThat(results).isEmpty();
                assertThat(pool.getReservedBytes()).isEqualTo(pressure.held());
            }
            else {
                pressure.relieve();
                running.awaitSuccess();
                assertThat(results).singleElement().satisfies(page -> assertPageEquals(types, page, expected));
            }
        }
    }

    private enum PeerOutcome
    {
        DRAIN,
        CANCEL_TOP_N,
        NO_HEADROOM,
    }

    @ParameterizedTest
    @EnumSource(PeerOutcome.class)
    void testPeerProgressDuringPartialTopN(PeerOutcome outcome)
            throws Exception
    {
        int keep = 64;
        int rows = keep + 1;
        int width = 4096;
        // Descending keys evict position zero. The remaining short IDs are
        // 63, 0, ..., 62 in input order. The wide column uses only two IDs.
        long[] keys = IntStream.range(0, rows).mapToLong(i -> keep - i).toArray();
        var bytes = Slices.allocate(keep);
        for (int i = 0; i < keep; i++) {
            bytes.setByte(i, '!' + i);
        }
        var shorts = new VariableWidthBlock(keep, bytes, IntStream.rangeClosed(0, keep).toArray(), Optional.empty());
        String left = "L".repeat(width);
        String right = "R".repeat(width);
        var wide = createStringsBlock(left, right);
        var input = new Page(
                DictionaryBlock.create(rows, shorts, IntStream.range(0, rows).map(i -> (i + keep - 2) % keep).toArray()),
                DictionaryBlock.create(rows, wide, IntStream.range(0, rows).map(i -> i % 2).toArray()),
                new LongArrayBlock(rows, Optional.empty(), keys));
        List<Type> types = ImmutableList.of(VARCHAR, VARCHAR, BIGINT);
        var ordering = ORDERING.compilePageOrdering(ImmutableList.of(BIGINT), ImmutableList.of(2), ImmutableList.of(ASC_NULLS_FIRST));
        var topN = TopNOperator.createOperatorFactory(1, new PlanNodeId("top"), types, ImmutableList.of(2), keep, ordering);

        // Size the builder before loading keys and again inside detach, before
        // it accounts for the new page. This partial selection raises the
        // reservation to the live heap, scratch and original comparison keys.
        var reference = new GroupedTopNRowNumberBuilder(types, ordering, keep, false, new int[0], new NoChannelGroupByHash());
        long scratch = 3 * sizeOfIntArray(rows) + 3 * sizeOfLongArray(rows) + sizeOfObjectArray(3) + Page.getInstanceSizeInBytes(3);
        long initial = reference.getEstimatedSizeInBytes() + scratch;
        var heap = new AtomicLong();
        assertThat(reference.processBorrowedPage(input, positions -> {
            heap.set(reference.getEstimatedSizeInBytes());
            return input.copyPositions(positions, 0, positions.length);
        }).process()).isTrue();
        long live = heap.get() + scratch + input.getBlock(2).getRetainedSizeInBytes();
        assertThat(live).isGreaterThan(initial);

        // The last column's key payload stays reserved across both dictionaries.
        long base = live + Page.getInstanceSizeInBytes(3) + (long) keep * Long.BYTES;
        long map = instanceSize(Int2IntOpenHashMap.class);
        long remap = map + 2 * sizeOfIntArray(2 * keep + 1) + 2 * sizeOfIntArray(keep);
        long copy = sizeOfIntArray(keep) + sizeOfByteArray(keep) + sizeOfIntArray(keep + 1);
        long second = base + shorts.getRetainedSizeInBytes() + sizeOfIntArray(keep) + sizeOfIntArray(2);
        long secondRemap = second + map + 2 * sizeOfIntArray(5);
        long secondPayload = second + sizeOfByteArray(2 * width) + sizeOfIntArray(3);
        assertThat(secondRemap).isBetween(base + copy + 1, base + remap - 1);
        assertThat(secondPayload).isGreaterThan(base + remap);

        var pool = harness.memoryPool();
        var credit = SettableFuture.<Void>create();
        List<Page> results = new ArrayList<>();
        try (var pressure = MemoryPressureFixture.on(harness.task())) {
            var owner = submit(context -> output -> {
                var storage = context.driverContext().getV2Accounting().operators().get(1).operatorMemory();
                var reader = context.localMemoryContext();
                reader.setBytes(input.getRetainedSizeInBytes());
                try {
                    context.waitForMemory();
                    Batch batch = Batch.source(rows, 3, positions -> {
                        assertThat(positions.isList()).isTrue();
                        assertThat(positions.size()).isEqualTo(keep);
                        for (int i = 0; i < keep; i++) {
                            assertThat(positions.getPositions()[positions.getOffset() + i]).isEqualTo(i + 1);
                        }
                        assertThat(storage.usedBytesOpaque()).isEqualTo(live);
                        pressure.leave(base + remap - live);
                        // Keep the original page charged and force the selection list.
                        return false;
                    }, channel -> {
                        if (channel == 2) {
                            assertThat(storage.usedBytesOpaque()).isEqualTo(initial);
                        }
                        return input.getBlock(channel);
                    });
                    assertThat(output.emitFinal(batch)).isTrue();
                    assertThat(storage.usedBytesOpaque()).isEqualTo(reference.getEstimatedSizeInBytes());
                    Arrays.fill(keys, -1);
                    bytes.fill((byte) 0);
                    wide.getRawSlice().fill((byte) 0);
                    Arrays.fill(((DictionaryBlock) input.getBlock(1)).getRawIds(), 0);
                }
                finally {
                    reader.setBytes(0);
                }
            }, ImmutableList.of(topN), collect(2, results));

            owner.assertBlocked(MEMORY);
            assertThat(owner.operatorBytes(1)).isEqualTo(base + remap);
            assertThat(pool.getFreeBytes()).isZero();

            // The peer owns the scheduler's only slot. Grant the remap, then
            // park the peer before TopN can resume. In the tight control, the
            // entire shrink only brings the pool back to zero free bytes.
            int peerRows = 4 * keep;
            long peerBytes = Page.getInstanceSizeInBytes(1) + instanceSize(LongArrayBlock.class) + sizeOfLongArray(peerRows);
            long deficit = outcome == PeerOutcome.NO_HEADROOM ? remap - copy : 0;
            assertThat(peerBytes).isGreaterThan(deficit);
            var requested = SettableFuture.<ListenableFuture<Void>>create();
            var atWake = new AtomicLong(-1);
            var sum = new AtomicLong();
            var peer = submit(context -> output -> {
                var reader = context.localMemoryContext();
                pressure.hold(pressure.held() - (peerBytes - deficit));
                assertThat(owner.blocked().get()).isNull();
                var grant = reader.setBytes(peerBytes);
                try {
                    assertThat(grant.isDone()).isFalse();
                    assertThat(pool.getFreeBytes()).isEqualTo(-deficit);
                    grant.addListener(() -> atWake.set(pool.getFreeBytes()), directExecutor());
                    requested.set(grant);
                    context.waitForMemory();
                    long[] values = IntStream.rangeClosed(1, peerRows).asLongStream().toArray();
                    var page = new Page(new LongArrayBlock(peerRows, Optional.empty(), values));
                    assertThat(page.getRetainedSizeInBytes()).isEqualTo(peerBytes);
                    assertThat(output.emitFinal(fromPage(page))).isTrue();
                }
                finally {
                    reader.setBytes(0);
                }
            }, ImmutableList.of(), sink(1, context -> batch -> {
                Block block = batch.block(0);
                long total = 0;
                for (int i = 0; i < batch.positionCount(); i++) {
                    total += BIGINT.getLong(block, i);
                }
                sum.set(total);
                context.await(credit, OUTPUT);
                return true;
            }));

            var grant = requested.get(10, SECONDS);
            owner.assertBlocked(MEMORY);
            boolean woke = grant.isDone();
            peer.assertBlocked(woke ? OUTPUT : MEMORY);
            long work = sum.get();
            long freeAtWake = atWake.get();
            long held = owner.operatorBytes(1);
            // With no headroom, replacing scratch can block on the next remap.
            // Holding the old high-water charge defers that wait to the payload.
            assertThat(held).isIn(secondRemap, secondPayload);
            assertThat(results).isEmpty();
            assertThat(peer.driver().getMemoryUsage()).isEqualTo(peerBytes);
            assertThat(owner.driver().getMemoryUsage()).isEqualTo(input.getRetainedSizeInBytes() + held);
            assertThat(pool.getReservedBytes()).isEqualTo(pressure.held() + owner.driver().getMemoryUsage() + peerBytes);

            if (outcome == PeerOutcome.CANCEL_TOP_N) {
                owner.cancel();
                assertThat(results).isEmpty();
                assertThat(pool.getReservedBytes()).isEqualTo(pressure.held() + peerBytes);
            }
            pressure.relieve();
            credit.set(null);
            peer.awaitSuccess();
            long expectedSum = (long) peerRows * (peerRows + 1) / 2;
            assertThat(sum).hasValue(expectedSum);
            if (outcome != PeerOutcome.CANCEL_TOP_N) {
                owner.awaitSuccess();
                assertThat(results).singleElement().satisfies(page -> {
                    assertThat(page.getPositionCount()).isEqualTo(keep);
                    for (int i = 0; i < keep; i++) {
                        // In key order the short payloads descend from 62 to 0, then wrap to 63.
                        int label = i == keep - 1 ? keep - 1 : keep - 2 - i;
                        assertThat(BIGINT.getLong(page.getBlock(2), i)).isEqualTo(i);
                        assertThat(VARCHAR.getSlice(page.getBlock(0), i).toStringUtf8()).isEqualTo(String.valueOf((char) ('!' + label)));
                        assertThat(VARCHAR.getSlice(page.getBlock(1), i).toStringUtf8()).isEqualTo(i % 2 == 0 ? left : right);
                    }
                });
            }
            harness.assertReservation(0);

            // Diagnose the pre-relief snapshot only after both drivers drain.
            if (outcome == PeerOutcome.NO_HEADROOM) {
                assertThat(woke).isFalse();
                assertThat(work).isZero();
                assertThat(freeAtWake).isEqualTo(-1);
            }
            else {
                assertThat(held).isEqualTo(secondPayload);
                assertThat(work).as("peer sum before relief, grant complete=%s, free at wake=%s", woke, freeAtWake).isEqualTo(expectedSum);
                assertThat(woke).isTrue();
                assertThat(freeAtWake).isEqualTo(remap - copy);
            }
        }
        finally {
            credit.set(null);
        }
    }

    /**
     * Sorts on a dictionary column and on the column that is its dictionary,
     * in both orders. From the time a page enters the heap until the heap
     * installs the copy of its survivor, TopN charges the keys, and the charge
     * does not depend on their order.
     */
    @Test
    void testKeyChargeDoesNotDependOnSortOrder()
            throws Exception
    {
        Block dictionary = new LongArrayBlock(2, Optional.empty(), new long[] {1, 2});
        Block keys = DictionaryBlock.create(2, dictionary, new int[] {1, 0});
        List<Type> types = nCopies(3, BIGINT);
        // what TopN charges as the payload loads for the copy of the survivor
        List<Long> charges = new ArrayList<>();
        for (List<Integer> sortChannels : ImmutableList.of(ImmutableList.of(0, 1), ImmutableList.of(1, 0))) {
            var topN = topN(types, sortChannels, nCopies(2, ASC_NULLS_FIRST), 1);
            submit(context -> output -> {
                context.checkpoint();
                var topNMemory = context.driverContext().getV2Accounting().operators().get(1).operatorMemory();
                assertThat(output.emitFinal(batchOf(
                        2,
                        Batch.Column.fixed(keys),
                        Batch.Column.fixed(dictionary),
                        selection -> {
                            charges.add(topNMemory.usedBytesOpaque());
                            return selection.select(createLongsBlock(10, 20));
                        }))).isTrue();
            }, ImmutableList.of(topN), sink(2, _ -> _ -> true)).awaitSuccess();
        }
        assertThat(charges).hasSize(2);
        assertThat(charges.getFirst()).isEqualTo(charges.getLast());
    }

    private enum KeyRows
    {
        // the reader refuses, and the keys read a list of positions at an offset
        REFUSED,
        // the reader accepts one selection and refuses the next, so the keys
        // translate two later selections back to the rows it accepted
        ACCEPTED_THEN_REFUSED,
    }

    /**
     * Sorts on an alias of a reader column, a dictionary column, a computed
     * column and the reader column itself, over rows selected from two reads.
     * After each read, the reader and the selections overwrite their storage.
     * Every row of the first read enters the heap, which bounds the score of
     * the second read. That drops one row, and the other three displace three
     * rows of the heap. The rows kept have the values they were read
     * with, the reader columns load in key order, and no key view holds the
     * caller's positions.
     */
    @ParameterizedTest
    @EnumSource(KeyRows.class)
    void testSelectedKeysSurviveStorageReuse(KeyRows keyRows)
            throws Exception
    {
        // the reader's score, ID and group, then minus the ID and the score again
        List<Type> types = nCopies(5, BIGINT);
        List<Integer> sortChannels = ImmutableList.of(4, 2, 3, 0);
        PageOrdering compiled = ordering(types, sortChannels, nCopies(4, ASC_NULLS_FIRST));
        PageWithPositionComparator comparator = compiled.getComparator();
        long[][] scores = {{5, 3, 9, 3, 7, 1, 3, 8}, {2, 4, 6, 0, 3, 4, 9, 3}};
        long[][] ids = {{0, 1, 2, 3, 4, 5, 6, 7}, {10, 11, 12, 13, 14, 15, 16, 17}};
        int[][] groups = {{0, 1, 0, 0, 1, 0, 1, 1}, {1, 0, 1, 1, 0, 1, 0, 0}};
        // Both shapes select rows 1, 3, 5 and 6 of the first read, and rows
        // 0, 1, 3 and 7 of the second.
        int[][] firsts = keyRows == KeyRows.REFUSED ? new int[][] {{-1, -1, 1, 3, 5, 6}, {-1, -1, 0, 1, 3, 7}} : new int[][] {{0, 1, 3, 5, 6, 7}, {0, 1, 2, 3, 6, 7}};
        int[][] seconds = {{1, 2, 3, 4, 5}, {0, 1, 3, 4, 5}};
        int[][] thirds = {{-1, 0, 1, 2, 3}, {-1, 0, 1, 2, 4}};

        // the storage of the reader and of the selections, reused for every read
        long[] scoreValues = new long[8];
        long[] idValues = new long[8];
        int[] groupIds = new int[8];
        int[] first = new int[6];
        int[] second = new int[5];
        int[] third = new int[5];
        List<int[]> selections = ImmutableList.of(first, second, third);

        AtomicLong views = new AtomicLong();
        AtomicLong borrowed = new AtomicLong();
        PageWithPositionComparator observedComparator = (left, leftPosition, right, rightPosition) -> {
            for (Page page : ImmutableList.of(left, right)) {
                for (int channel : sortChannels) {
                    if (page.getBlock(channel) instanceof DictionaryBlock view) {
                        views.incrementAndGet();
                        if (selections.stream().anyMatch(positions -> positions == view.getRawIds())) {
                            borrowed.incrementAndGet();
                        }
                    }
                }
            }
            return comparator.compareTo(left, leftPosition, right, rightPosition);
        };
        PageOrdering ordering = new PageOrdering(observedComparator, ImmutableList.of(compiled::fillFirstSortKeyPrefixes), false, false);
        Operator select = (input, output) -> {
            Batch rows = keyRows == KeyRows.REFUSED ? input : input.select(positionsList(second, 0, 5)).select(positionsList(third, 1, 4));
            Block idBlock = rows.block(1);
            long[] minusIds = new long[rows.positionCount()];
            for (int position = 0; position < minusIds.length; position++) {
                minusIds[position] = -BIGINT.getLong(idBlock, position);
            }
            Batch.Column computed = Batch.Column.fixed(new LongArrayBlock(minusIds.length, Optional.empty(), minusIds));
            return output.emitFinal(rows.project(3, new int[] {0, 1, 2, 3, 0}, new Batch.Column[] {computed}));
        };
        List<OperatorFactory> operators = ImmutableList.of(new OperatorFactory(1, new PlanNodeId("select"), "select", _ -> select), TopNOperator.createOperatorFactory(2, new PlanNodeId("top"), types, sortChannels, 4, ordering));

        Block dictionary = createLongsBlock(10, 20);
        List<String> loads = new ArrayList<>();
        List<Integer> offers = new ArrayList<>();
        List<Page> results = new ArrayList<>();
        submit(context -> output -> {
            for (int read = 0; read < 2; read++) {
                context.checkpoint();
                System.arraycopy(scores[read], 0, scoreValues, 0, scoreValues.length);
                System.arraycopy(ids[read], 0, idValues, 0, idValues.length);
                System.arraycopy(groups[read], 0, groupIds, 0, groupIds.length);
                System.arraycopy(firsts[read], 0, first, 0, first.length);
                System.arraycopy(seconds[read], 0, second, 0, second.length);
                System.arraycopy(thirds[read], 0, third, 0, third.length);
                Block[] blocks = {new LongArrayBlock(8, Optional.empty(), scoreValues), new LongArrayBlock(8, Optional.empty(), idValues), DictionaryBlock.create(8, dictionary, groupIds)};
                AtomicBoolean refuse = new AtomicBoolean(keyRows == KeyRows.REFUSED);
                Batch batch = Batch.source(8, blocks.length, positions -> {
                    offers.add(positions.size());
                    if (refuse.getAndSet(true)) {
                        return false;
                    }
                    for (int channel = 0; channel < blocks.length; channel++) {
                        blocks[channel] = copy(blocks[channel], positions);
                    }
                    return true;
                }, channel -> {
                    loads.add("c" + channel);
                    return blocks[channel];
                });
                try {
                    assertThat(output.emitFinal(batch.select(keyRows == KeyRows.REFUSED ? positionsList(first, 2, 4) : positionsList(first, 0, 6)))).isTrue();
                }
                finally {
                    Arrays.fill(scoreValues, 99);
                    Arrays.fill(idValues, 99);
                    Arrays.fill(groupIds, 1);
                    for (int[] positions : selections) {
                        Arrays.fill(positions, 0);
                    }
                }
            }
        }, operators, collect(3, results)).awaitSuccess();

        // the three rows of the second read and row 5 of the first, by score
        assertThat(results).singleElement().satisfies(page -> assertPageEquals(types, page, new Page(
                createLongsBlock(0, 1, 2, 3),
                createLongsBlock(13, 5, 10, 17),
                createLongsBlock(20, 10, 20, 10),
                createLongsBlock(-13, -5, -10, -17),
                createLongsBlock(0, 1, 2, 3))));
        // The operator loads the IDs, then TopN the score and the group, and
        // the copies reuse them. Each read offers the rows the operators
        // select, once each, and the second read also offers the three
        // survivors TopN copies.
        assertThat(loads).containsExactly("c1", "c0", "c2", "c1", "c0", "c2");
        assertThat(offers).isEqualTo(keyRows == KeyRows.REFUSED ? ImmutableList.of(4, 4, 3) : ImmutableList.of(6, 4, 6, 4, 3));
        assertThat(views).hasPositiveValue();
        assertThat(borrowed).hasValue(0);
    }

    /**
     * Drivers of one TopN run in turn. Once the heap of one is full, the next
     * drops the rows whose first key is worse than the last of that heap. A
     * batch without another row loads only its first key. Otherwise the payload
     * loads only for the rows the heap copies. The columns here are computed for
     * each selection, so the second key also loads only for the rows kept. A
     * reader would load it for the whole batch.
     */
    @Test
    void testPeerThresholdSkipsLoads()
            throws Exception
    {
        List<Type> types = ImmutableList.of(VARCHAR, BIGINT, BIGINT);
        var topN = topN(types, ImmutableList.of(1, 2), nCopies(2, ASC_NULLS_FIRST), 2);
        var best = new Page(createStringsBlock("a"), createLongsBlock(1), createLongsBlock(5));
        var worse = new Page(createStringsBlock("b", "c", "d"), createLongsBlock(4, 3, 5), createLongsBlock(0, 0, 0));
        var tie = new Page(createStringsBlock("e", "f", "g"), createLongsBlock(2, 1, 9), createLongsBlock(0, 0, 0));

        // This heap is full, and its last first key is 1.
        assertThat(harness.run(ImmutableList.of(best, best), topN)).singleElement().satisfies(page -> assertThat(page.getPositionCount()).isEqualTo(2));

        List<String> loads = new ArrayList<>();
        List<Page> results = new ArrayList<>();
        submit(context -> output -> {
            for (Page page : ImmutableList.of(worse, tie)) {
                context.checkpoint();
                assertThat(output.emitFinal(observedBatch(loads, page))).isTrue();
            }
        }, ImmutableList.of(topN), collect(2, results)).awaitSuccess();

        // Every row of the first page is worse, so only its first key loads.
        // One row of the second page ties the bound. The heap copies it, so its
        // payload loads, and the copy reuses the second key computed to compare
        // the row.
        assertThat(loads).containsExactly(
                "first 3",
                "first 3",
                "second 1",
                "payload 1");
        assertThat(results).singleElement().satisfies(page -> assertPageEquals(types, page, tie.getRegion(1, 1)));
    }

    /**
     * After a batch that the bound cannot narrow, a driver takes the next four
     * unfiltered, which loads their second key too. Then it filters again.
     */
    @Test
    void testDriverPausesUselessFilter()
            throws Exception
    {
        List<Type> types = ImmutableList.of(VARCHAR, BIGINT, BIGINT);
        var topN = topN(types, ImmutableList.of(1, 2), nCopies(2, ASC_NULLS_FIRST), 1);
        harness.run(ImmutableList.of(new Page(createStringsBlock("a"), createLongsBlock(1), createLongsBlock(5))), topN);

        List<String> loads = new ArrayList<>();
        List<Page> results = new ArrayList<>();
        var tie = new Page(createStringsBlock("b"), createLongsBlock(1), createLongsBlock(0));
        var worse = new Page(createStringsBlock("c"), createLongsBlock(2), createLongsBlock(0));
        submit(context -> output -> {
            for (Page page : ImmutableList.of(tie, worse, worse, worse, worse, worse, worse)) {
                context.checkpoint();
                assertThat(output.emitFinal(observedBatch(loads, page))).isTrue();
            }
        }, ImmutableList.of(topN), collect(2, results)).awaitSuccess();

        // the tie, and the four batches of the pause
        assertThat(loads).filteredOn(load -> load.startsWith("second")).hasSize(5);
        assertThat(loads).endsWith("second 1", "first 1", "first 1");
        assertThat(results).singleElement().satisfies(page -> assertPageEquals(types, page, tie));
    }

    /**
     * With a single sort key that its prefix fully decides, a row that ties the
     * last row of a full heap is dropped too, since a TopN can return either.
     */
    @Test
    void testPeerThresholdDropsTies()
            throws Exception
    {
        List<Type> types = ImmutableList.of(VARCHAR, BIGINT);
        var topN = topN(types, 1, 2);
        var full = new Page(createStringsBlock("a", "b"), createLongsBlock(0, 1));
        assertThat(harness.run(ImmutableList.of(full), topN)).singleElement().satisfies(page -> assertPageEquals(types, page, full));

        List<String> loads = new ArrayList<>();
        var tie = new Page(createStringsBlock("c", "d", "e"), createLongsBlock(2, 1, 9));
        submit(_ -> output -> assertThat(output.emitFinal(observedBatch(loads, tie))).isTrue(), ImmutableList.of(topN), sink(2, _ -> _ -> true)).awaitSuccess();
        assertThat(loads).containsExactly("first 3");
    }

    /**
     * A null last has the prefix of the largest value, which still ranks ahead
     * of it.
     */
    @Test
    void testNullThresholdKeepsLargestValue()
            throws Exception
    {
        List<Type> types = ImmutableList.of(VARCHAR, BIGINT);
        var nullsLast = topN(types, ImmutableList.of(1), ImmutableList.of(ASC_NULLS_LAST), 1);
        harness.run(ImmutableList.of(new Page(createStringsBlock("f"), createLongsBlock((Long) null))), nullsLast);
        var largest = new Page(createStringsBlock("g"), createLongsBlock(Long.MAX_VALUE));
        assertThat(harness.run(ImmutableList.of(largest), nullsLast)).singleElement().satisfies(page -> assertPageEquals(types, page, largest));
    }

    /**
     * No heap is full, but two together hold as many rows as the TopN returns,
     * so they bound the next driver, unless the limit is too large to share.
     */
    @ParameterizedTest
    @CsvSource({"1000, first 2", "1001, payload 2"})
    void testPeersTogetherSetThreshold(int count, String lastLoad)
            throws Exception
    {
        List<Type> types = ImmutableList.of(VARCHAR, BIGINT);
        var topN = topN(types, 1, count);
        List<String> loads = new ArrayList<>();
        for (Page page : ImmutableList.of(
                new Page(createStringsBlock(nCopies(count - 1, "a")), createLongSequenceBlock(1, count)),
                new Page(createStringsBlock("b"), createLongsBlock(count)),
                new Page(createStringsBlock("c", "d"), createLongsBlock(count + 1, count + 2)))) {
            submit(_ -> output -> assertThat(output.emitFinal(observedBatch(loads, page))).isTrue(), ImmutableList.of(topN), sink(2, _ -> _ -> true)).awaitSuccess();
        }
        assertThat(loads).endsWith(lastLoad);
    }

    /**
     * Values of a first sort key: extremes, neighbors, and values that share a
     * sort key prefix without being the same.
     */
    private enum FirstKey
    {
        BIGINTS(BIGINT, Long.MIN_VALUE, Long.MIN_VALUE + 1, -1L, 0L, 1L, 7L, Long.MAX_VALUE - 1, Long.MAX_VALUE),
        // the prefix holds only the first bytes
        VARCHARS(VARCHAR, utf8Slice(""), utf8Slice("\0"), utf8Slice("a"), utf8Slice("long shared prefix"), utf8Slice("long shared prefix 1"), utf8Slice("long shared prefix 10"), utf8Slice("long shared prefix 2"), utf8Slice("long shared"), utf8Slice("\uD83D\uDE00"));

        private final Type type;
        private final List<Object> values;

        FirstKey(Type type, Object... values)
        {
            this.type = type;
            this.values = ImmutableList.copyOf(values);
        }
    }

    /**
     * Three drivers of one TopN run in turn, so the later ones read a bound.
     * Together they return the rows a sort of the whole input would.
     */
    @ParameterizedTest
    @EnumSource(FirstKey.class)
    void testDriversMatchSort(FirstKey firstKey)
            throws Exception
    {
        for (SortOrder sortOrder : SortOrder.values()) {
            for (int keys : new int[] {1, 2}) {
                // At 40, the drivers together set the bound before a heap is full
                for (int count : new int[] {1, 10, 40}) {
                    // Nulls alone open the input. With ten, a heap of ten is full.
                    // With one, it is not and bounds nothing.
                    for (int openingNulls : count == 1 ? new int[] {1} : new int[] {1, 10}) {
                        assertDriversMatchSort(firstKey, sortOrder, keys, count, openingNulls);
                    }
                }
            }
        }
    }

    private void assertDriversMatchSort(FirstKey firstKey, SortOrder sortOrder, int keys, int count, int openingNulls)
            throws Exception
    {
        List<Type> types = ImmutableList.of(BIGINT, firstKey.type, BIGINT);
        List<Integer> sortChannels = ImmutableList.of(1, 2).subList(0, keys);
        List<SortOrder> sortOrders = ImmutableList.of(sortOrder, ASC_NULLS_FIRST).subList(0, keys);
        var topN = topN(types, sortChannels, sortOrders, count);
        Random random = new Random(42);
        List<Page> input = new ArrayList<>();
        List<Page> results = new ArrayList<>();
        for (int driver = 0; driver < 3; driver++) {
            List<Page> pages = new ArrayList<>();
            if (driver == 0) {
                pages.add(keyPage(types, 0, nCopies(openingNulls, null), random, driver));
            }
            for (int rows : new int[] {0, 0, 8, 8, 8, 8, 8, 8}) {
                List<Object> values = new ArrayList<>();
                for (int position = 0; position < rows; position++) {
                    values.add(random.nextInt(32) == 0 ? null : firstKey.values.get(random.nextInt(firstKey.values.size())));
                }
                pages.add(keyPage(types, input.size() + pages.size(), values, random, driver));
            }
            input.addAll(pages);
            submit(context -> output -> {
                for (int page = 0; page < pages.size(); page++) {
                    context.checkpoint();
                    // alternate between stable pages and borrowed batches
                    Batch batch = page % 2 == 0 ? Batch.stable(pages.get(page)) : fromPage(pages.get(page));
                    assertThat(output.emit(batch)).isTrue();
                }
            }, ImmutableList.of(topN), collect(2, results)).awaitSuccess();
        }
        assertTopRows(
                "%s, %s keys, limit %s, %s opening nulls".formatted(sortOrder, keys, count, openingNulls),
                types,
                ordering(types, sortChannels, sortOrders).getComparator(),
                count,
                input,
                results);
    }

    @Test
    void testConcurrentDriversMatchSort()
            throws Exception
    {
        int drivers = 32;
        List<Type> types = nCopies(3, BIGINT);
        List<Integer> sortChannels = ImmutableList.of(1, 2);
        List<SortOrder> sortOrders = ImmutableList.of(DESC_NULLS_LAST, ASC_NULLS_FIRST);
        var topN = topN(types, sortChannels, sortOrders, 10);
        Random random = new Random(42);
        List<Page> input = new ArrayList<>();
        List<List<Page>> outputs = new ArrayList<>();
        try (var parallel = V2DriverHarness.create(DataSize.of(32, MEGABYTE), TEST_SESSION, 8)) {
            List<TestingExchangeDriver> running = new ArrayList<>();
            for (int driver = 0; driver < drivers; driver++) {
                List<Page> pages = new ArrayList<>();
                for (int page = 0; page < 50; page++) {
                    // Keys improve from page to page, so the bound keeps falling
                    int best = page * 10;
                    List<Object> values = new ArrayList<>();
                    random.longs(64, best, best + 100).forEach(values::add);
                    pages.add(keyPage(types, input.size() + pages.size(), values, random, driver));
                }
                input.addAll(pages);
                List<Page> output = new ArrayList<>();
                outputs.add(output);
                running.add(parallel.submit(source(context -> batches -> {
                    for (Page page : pages) {
                        context.checkpoint();
                        assertThat(batches.emit(fromPage(page))).isTrue();
                    }
                }), ImmutableList.of(topN), collect(2, output)));
            }
            for (TestingExchangeDriver driver : running) {
                driver.awaitSuccess();
            }
        }
        assertTopRows("concurrent", types, ordering(types, sortChannels, sortOrders).getComparator(), 10, input, outputs.stream().flatMap(List::stream).toList());
    }

    /**
     * A page of distinct row IDs, the given first keys and random second keys.
     * Later drivers have better second keys, so their rows win the ties.
     */
    private static Page keyPage(List<Type> types, int pageIndex, List<Object> firstKeys, Random random, int driver)
    {
        int rows = firstKeys.size();
        return new Page(
                createLongSequenceBlock(pageIndex * 100, pageIndex * 100 + rows),
                writeNativeValues(types.get(1), firstKeys),
                new LongArrayBlock(rows, Optional.empty(), random.longs(rows, 0, 3).map(value -> value - 10L * driver).toArray()));
    }

    private record Row(Page page, int position)
    {
        private static List<Row> sorted(List<Page> pages, PageWithPositionComparator comparator)
        {
            return pages.stream()
                    .flatMap(page -> IntStream.range(0, page.getPositionCount()).mapToObj(position -> new Row(page, position)))
                    .sorted((left, right) -> comparator.compareTo(left.page, left.position, right.page, right.position))
                    .toList();
        }

        private List<Object> values(List<Type> types)
        {
            List<Object> values = new ArrayList<>();
            for (int channel = 0; channel < types.size(); channel++) {
                values.add(readNativeValue(types.get(channel), page.getBlock(channel), position));
            }
            return values;
        }
    }

    /**
     * SQL allows any of the rows that tie, so compare only the sort keys, and
     * check that every row is a different input row.
     */
    private static void assertTopRows(String description, List<Type> types, PageWithPositionComparator comparator, int count, List<Page> input, List<Page> output)
    {
        List<Row> inputRows = Row.sorted(input, comparator);
        List<Row> expected = inputRows.stream().limit(count).toList();
        List<Row> outputRows = Row.sorted(output, comparator);
        List<Row> actual = outputRows.stream().limit(count).toList();
        assertThat(actual).as(description).hasSameSizeAs(expected);
        for (int rank = 0; rank < expected.size(); rank++) {
            Row left = actual.get(rank);
            Row right = expected.get(rank);
            assertThat(comparator.compareTo(left.page, left.position, right.page, right.position))
                    .as("%s: rank %s is %s, expected %s", description, rank, left.values(types), right.values(types))
                    .isZero();
        }
        assertThat(outputRows.stream().map(row -> row.values(types)).toList())
                .as(description)
                .doesNotHaveDuplicates()
                .isSubsetOf(inputRows.stream().map(row -> row.values(types)).collect(toImmutableSet()));
    }

    @Test
    void testStablePageRetainedWithoutCopying()
            throws Exception
    {
        int rows = 256;
        List<Type> types = ImmutableList.of(BIGINT, VARCHAR);
        Block keys = createLongSequenceBlock(10, 10 + rows);
        Block dictionary = createStringsBlock("alpha".repeat(16), "beta".repeat(16), "gamma".repeat(16), "delta".repeat(16));
        Block payload = DictionaryBlock.create(rows, dictionary, IntStream.range(0, rows).map(i -> i % 4).toArray());
        Page first = new Page(keys, payload);
        Page second = new Page(createLongSequenceBlock(0, 4), createStringsBlock("a", "b", "c", "d"));

        AtomicBoolean sawExactRetainedBlocks = new AtomicBoolean();
        PageWithPositionComparator delegate = ORDERING.compilePageOrdering(ImmutableList.of(BIGINT), ImmutableList.of(0), ImmutableList.of(ASC_NULLS_FIRST)).getComparator();
        PageOrdering ordering = PageOrdering.comparatorOnly((left, leftPosition, right, rightPosition) -> {
            for (Page page : ImmutableList.of(left, right)) {
                if (page.getBlock(0) == keys && page.getBlock(1) == payload) {
                    sawExactRetainedBlocks.set(true);
                }
            }
            return delegate.compareTo(left, leftPosition, right, rightPosition);
        });
        var topN = TopNOperator.createOperatorFactory(1, new PlanNodeId("top"), types, ImmutableList.of(0), rows, ordering);
        List<Page> results = harness.run(ImmutableList.of(first, second), topN);

        assertThat(sawExactRetainedBlocks).isTrue();
        assertThat(results).singleElement().satisfies(page -> {
            assertThat(page.getPositionCount()).isEqualTo(rows);
            assertThat(BIGINT.getLong(page.getBlock(0), 0)).isEqualTo(0L);
            assertThat(BIGINT.getLong(page.getBlock(0), 4)).isEqualTo(10L);
            assertThat(VARCHAR.getSlice(page.getBlock(1), 4).toStringUtf8()).isEqualTo("alpha".repeat(16));
        });

        // A stable page with excess slack is compacted inside a private page shell without mutating the producer's page.
        Block sliced = createLongSequenceBlock(0, 10_000).getRegion(0, 4);
        Page slacky = new Page(createLongSequenceBlock(0, 4), sliced);
        var slackTopN = topN(ImmutableList.of(BIGINT, BIGINT), 0, 4);
        List<Page> slackResults = harness.run(ImmutableList.of(slacky), slackTopN);
        assertThat(slacky.getBlock(1)).isSameAs(sliced);
        assertThat(slackResults).singleElement().satisfies(page -> assertPageEquals(ImmutableList.of(BIGINT, BIGINT), page, slacky));
    }

    /**
     * A batch of computed columns, a payload and then the sort keys, that logs the rows each loads.
     */
    private static Batch observedBatch(List<String> loads, Page page)
    {
        List<String> names = ImmutableList.of("payload", "first", "second");
        return batchOf(
                page.getPositionCount(),
                IntStream.range(0, page.getChannelCount())
                        .mapToObj(channel -> (Batch.Column) selection -> load(loads, names.get(channel), selection, page.getBlock(channel)))
                        .toArray(Batch.Column[]::new));
    }

    private static OperatorFactory topN(List<Type> types, int key, int count)
    {
        return topN(types, ImmutableList.of(key), ImmutableList.of(ASC_NULLS_FIRST), count);
    }

    private static OperatorFactory topN(List<Type> types, List<Integer> sortChannels, List<SortOrder> sortOrders, int count)
    {
        return TopNOperator.createOperatorFactory(1, new PlanNodeId("top"), types, sortChannels, count, ordering(types, sortChannels, sortOrders));
    }

    private static PageOrdering ordering(List<Type> types, List<Integer> sortChannels, List<SortOrder> sortOrders)
    {
        return ORDERING.compilePageOrdering(sortChannels.stream().map(types::get).collect(toImmutableList()), sortChannels, sortOrders);
    }

    private static Block copy(Block block, SelectedPositions positions)
    {
        if (positions.isList()) {
            return block.copyPositions(positions.getPositions(), positions.getOffset(), positions.size());
        }
        return block.copyRegion(positions.getOffset(), positions.size());
    }

    private static Block load(List<String> loads, String name, SelectedPositions selection, Block block)
    {
        loads.add(name + " " + selection.size());
        return selection.select(block);
    }

    private TestingExchangeDriver submit(Function<ExecutionContext, Source> reader, List<OperatorFactory> operators, EndpointFactory<Sink> writer)
    {
        return harness.submit(source(reader), operators, writer);
    }
}
