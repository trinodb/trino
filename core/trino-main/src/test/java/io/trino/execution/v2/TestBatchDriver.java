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
import com.google.common.util.concurrent.SettableFuture;
import io.airlift.units.DataSize;
import io.trino.operator.TaskStats;
import io.trino.spi.Page;
import io.trino.spi.block.ArrayBlock;
import io.trino.spi.block.BitArrayBlock;
import io.trino.spi.block.Bitmap;
import io.trino.spi.block.Block;
import io.trino.spi.block.DictionaryBlock;
import io.trino.spi.block.IntArrayBlock;
import io.trino.spi.block.LongArrayBlock;
import io.trino.spi.block.RunLengthEncodedBlock;
import io.trino.spi.block.ValueBlock;
import io.trino.spi.block.VariableWidthBlock;
import it.unimi.dsi.fastutil.ints.Int2IntOpenHashMap;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.CancellationException;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;
import java.util.function.Function;
import java.util.function.IntConsumer;

import static com.google.common.reflect.Reflection.newProxy;
import static com.google.common.util.concurrent.MoreExecutors.directExecutor;
import static io.airlift.slice.SizeOf.instanceSize;
import static io.airlift.slice.SizeOf.sizeOfByteArray;
import static io.airlift.slice.SizeOf.sizeOfIntArray;
import static io.airlift.slice.Slices.allocate;
import static io.airlift.slice.Slices.utf8Slice;
import static io.airlift.units.DataSize.Unit.MEGABYTE;
import static io.trino.block.BlockAssertions.createLongSequenceBlock;
import static io.trino.block.BlockAssertions.createLongsBlock;
import static io.trino.block.BlockAssertions.createStringsBlock;
import static io.trino.execution.SplitRunner.BlockedReason.MEMORY;
import static io.trino.execution.SplitRunner.BlockedReason.OUTPUT;
import static io.trino.execution.v2.BatchAssertions.poisoningReader;
import static io.trino.execution.v2.TestingBatches.batchOf;
import static io.trino.execution.v2.TestingBatches.collectPages;
import static io.trino.execution.v2.TestingBatches.copy;
import static io.trino.execution.v2.TestingBatches.fromPage;
import static io.trino.execution.v2.TestingBatches.pages;
import static io.trino.operator.BlockedReason.WAITING_FOR_MEMORY;
import static io.trino.operator.PageAssertions.assertPageEquals;
import static io.trino.operator.project.SelectedPositions.positionsList;
import static io.trino.operator.project.SelectedPositions.positionsRange;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.VarcharType.VARCHAR;
import static java.util.concurrent.TimeUnit.SECONDS;
import static java.util.stream.IntStream.range;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

@Timeout(30)
final class TestBatchDriver
{
    private static final long LIVE_BYTES = 128;
    private final V2DriverHarness harness = V2DriverHarness.create();

    @AfterEach
    void tearDown()
    {
        harness.close();
    }

    @ParameterizedTest
    @ValueSource(ints = {0, 1, 2})
    void testFinalSelectionAcrossProjection(int accepted)
            throws Exception
    {
        List<Integer> attempts = new ArrayList<>();
        List<Integer> decoded = new ArrayList<>();
        var computations = new AtomicInteger();
        Source source = output -> {
            assertThat(output.demand()).isEqualTo(2);
            var reader = new AtomicReference<Block>(createLongSequenceBlock(10, 20));
            Batch batch = Batch.source(10, 3, positions -> {
                attempts.add(positions.size());
                if (attempts.size() > accepted) {
                    return false;
                }
                reader.set(positions.select(reader.get()));
                return true;
            }, channel -> {
                assertThat(channel).isNotEqualTo(2);
                if (channel == 1) {
                    decoded.add(reader.get().getPositionCount());
                }
                return reader.get();
            });
            assertThat(output.emitFinal(batch)).isFalse();
        };
        Operator filter = (input, output) -> {
            assertThat(BIGINT.getLong(input.block(0), 8)).isEqualTo(18);
            return output.emitFinal(input.select(positionsList(new int[] {-1, 2, 5, 8, -1}, 1, 3)));
        };
        Operator project = (input, output) -> {
            Batch.Column computed = positions -> {
                computations.incrementAndGet();
                assertThat(positions.size()).isEqualTo(2);
                return input.select(positions).block(1);
            };
            Batch projection = input.project(2, new int[] {2, 0, 2}, new Batch.Column[] {computed});
            // Cache an input column before the second narrowing.
            assertThat(BIGINT.getLong(input.block(0), 2)).isEqualTo(18);
            return output.emitFinal(projection.project(1, 2, 0));
        };
        Operator limit = new Operator()
        {
            @Override
            public long inputDemand(long downstream)
            {
                return Math.min(2, downstream);
            }

            @Override
            public boolean process(Batch input, OperatorOutput output)
            {
                assertThat(output.emitFinal(input.select(positionsRange(0, 2)))).isTrue();
                return false;
            }
        };
        Sink sink = input -> {
            assertThat(input.positionCount()).isEqualTo(2);
            for (int i = 0; i < 3; i++) {
                assertThat(BIGINT.getLong(input.block(i), 0)).isEqualTo(12);
                assertThat(BIGINT.getLong(input.block(i), 1)).isEqualTo(15);
            }
            return true;
        };
        var running = submit(source, sink, filter, project, limit);
        running.awaitSuccess();
        assertThat(attempts).containsExactly(3, 2);
        assertThat(decoded).containsExactly(switch (accepted) {
            case 0 -> 10;
            case 1 -> 3;
            default -> 2;
        });
        assertThat(computations).hasValue(1);
        assertThat(running.driver().getV2Accounting().operators()).extracting(V2OperatorStats::inputPositions).containsExactly(10L, 10L, 3L, 3L, 2L);
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void testRetainAfterReaderSelection(boolean acceptSecond)
            throws Exception
    {
        List<int[]> requests = new ArrayList<>();
        List<Integer> keys = new ArrayList<>();
        List<Integer> payloads = new ArrayList<>();
        Source source = output -> {
            var reader = new AtomicReference<>(new LongArrayBlock(8, Optional.empty(), new long[] {0, 1, 2, 3, 4, 5, 6, 7}));
            var text = utf8Slice("old");
            Batch batch = Batch.source(8, 3, positions -> {
                int offset = positions.getOffset();
                requests.add(Arrays.copyOfRange(positions.getPositions(), offset, offset + positions.size()));
                if (requests.size() == 2 && !acceptSecond) {
                    return false;
                }
                LongArrayBlock old = reader.get();
                reader.set(old.copyPositions(positions.getPositions(), offset, positions.size()));
                Arrays.fill(old.getRawValues(), -1);
                return true;
            }, channel -> {
                int size = reader.get().getPositionCount();
                if (channel == 0) {
                    keys.add(size);
                    return reader.get();
                }
                assertThat(channel).isOne();
                payloads.add(size);
                return RunLengthEncodedBlock.create(new VariableWidthBlock(1, text, new int[] {0, 3}, Optional.empty()), size);
            });
            assertThat(output.emitFinal(batch)).isTrue();
            Arrays.fill(reader.get().getRawValues(), -1);
            text.setByte(0, 'x');
        };
        Operator filter = (input, output) -> {
            assertThat(BIGINT.getLong(input.block(0), 7)).isEqualTo(7);
            return output.emitFinal(input.select(positionsList(new int[] {-1, 1, 3, 4, 7}, 1, 4)));
        };
        var loads = new AtomicInteger();
        Operator project = (input, output) -> {
            long[] fixed = {40, 41, 42, 43};
            Batch.Column alias = positions -> {
                loads.incrementAndGet();
                return input.select(positions).block(0);
            };
            Batch result = input.append(alias)
                    .append(alias)
                    .append(Batch.Column.fixed(new LongArrayBlock(4, Optional.empty(), fixed)))
                    .project(3, 4, 3, 4, 1, 5);
            boolean more = output.emitFinal(result);
            Arrays.fill(fixed, -1);
            return more;
        };
        // Warm one alias before narrowing, the other in the consumer.
        Operator warm = (input, output) -> {
            assertThat(BIGINT.getLong(input.block(0), 1)).isEqualTo(3);
            assertThat(BIGINT.getLong(input.block(5), 1)).isEqualTo(41);
            return output.emitFinal(input);
        };
        var sink = retainingSink(input -> {
            assertThat(BIGINT.getLong(input.block(1), 3)).isEqualTo(7);
            return input.select(positionsList(new int[] {-1, 1, 3, -1}, 1, 2));
        }, page -> assertPageEquals(ImmutableList.of(BIGINT, BIGINT, BIGINT, BIGINT, VARCHAR, BIGINT), page, new Page(
                createLongsBlock(3, 7),
                createLongsBlock(3, 7),
                createLongsBlock(3, 7),
                createLongsBlock(3, 7),
                createStringsBlock("old", "old"),
                createLongsBlock(41, 43))));
        harness.submit(_ -> source, sink, filter, project, warm).awaitSuccess();
        assertThat(requests).hasSize(2);
        assertThat(requests.getFirst()).containsExactly(1, 3, 4, 7);
        assertThat(requests.getLast()).containsExactly(1, 3);
        assertThat(keys).containsExactlyElementsOf(acceptSecond ? List.of(8, 4, 2) : List.of(8, 4));
        assertThat(payloads).containsExactly(acceptSecond ? 2 : 4);
        assertThat(loads).hasValue(acceptSecond ? 4 : 2);
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void testNarrowingAfterOrdinaryDelivery(boolean republish)
            throws Exception
    {
        var attempts = new AtomicInteger();
        Operator branches = (input, output) -> {
            Batch sibling = input.append(positions -> input.select(positions).block(0)).project(1);
            assertThat(output.emit(sibling)).isTrue();
            // The ordinary delivery released its cached slot, so a fresh slot narrows as well
            Batch last = republish ? sibling : input.append(positions -> input.select(positions).block(0)).project(1);
            return output.emitFinal(last.select(positionsRange(1, 2)));
        };
        List<Long> firstValues = new ArrayList<>();
        Sink sink = input -> firstValues.add(BIGINT.getLong(input.block(0), 0));
        submit(poisoningReader(attempts), sink, branches).awaitSuccess();
        assertThat(firstValues).containsExactly(10L, 11L);
        assertThat(attempts).hasValue(1);
    }

    @Test
    void testRetainInOrdinaryBranchPreservesWiderInput()
            throws Exception
    {
        Source source = output -> output.emitFinal(Batch.source(5, 1, _ -> {
            throw new AssertionError("Narrowed an ordinary delivery");
        }, _ -> createLongSequenceBlock(10, 15)));
        Operator branches = (input, output) -> {
            Batch branch = input.append(positions -> input.select(positions).block(0)).project(0, 1, 1);
            assertThat(output.emit(branch)).isTrue();
            assertThat(input.block(0).getPositionCount()).isEqualTo(5);
            return true;
        };
        var sink = retainingSink(
                input -> input.project(2).select(positionsRange(1, 2)),
                page -> assertPageEquals(ImmutableList.of(BIGINT), page, new Page(createLongsBlock(11, 12))));
        harness.submit(_ -> source, sink, branches).awaitSuccess();
    }

    @ParameterizedTest
    @CsvSource({"1, true", "2, true", "1, false", "2, false"})
    void testRetainReorderedOrRepeatedRows(int last, boolean retain)
            throws Exception
    {
        int[] ids = {2, last};
        long[] valid = {0b1101};
        Block expected = last == 1 ? createLongsBlock(2L, null) : createLongsBlock(2, 2);
        Source source = output -> {
            Batch batch = Batch.source(4, 1, _ -> {
                throw new AssertionError("Unsafe selection sent to reader");
            }, _ -> new LongArrayBlock(4, Optional.of(valid), new long[] {0, 1, 2, 3}));
            assertThat(output.emitFinal(batch)).isTrue();
            Arrays.fill(ids, 0);
            Arrays.fill(valid, 0);
        };
        if (retain) {
            var sink = retainingSink(
                    input -> input.select(positionsList(ids, 0, 2)),
                    page -> assertPageEquals(ImmutableList.of(BIGINT), page, new Page(expected)));
            harness.submit(_ -> source, sink).awaitSuccess();
            return;
        }
        Operator project = (input, output) -> output.emitFinal(input.select(positionsList(ids, 0, 2)));
        Sink sink = input -> {
            assertPageEquals(ImmutableList.of(BIGINT), new Page(input.block(0)), new Page(expected));
            return true;
        };
        submit(source, sink, project).awaitSuccess();
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void testRetainWaitsForTheDetachedPage(boolean cancel)
            throws Exception
    {
        long[] values = {1, 2, 3, 4};
        Page input = new Page(new LongArrayBlock(4, Optional.empty(), values));
        Block expectedBlock = createLongSequenceBlock(2, 4);
        Page expected = new Page(expectedBlock, expectedBlock);
        long retained = LIVE_BYTES + Page.getInstanceSizeInBytes(2) + expectedBlock.getRetainedSizeInBytes();
        var returned = new AtomicInteger();
        try (var pressure = MemoryPressureFixture.leaving(harness.task(), input.getRetainedSizeInBytes() + retained)) {
            var sink = retainingSink(
                    batch -> batch.select(positionsRange(1, 2)).project(0, 0),
                    page -> {
                        assertThat(page.getBlock(1)).isSameAs(page.getBlock(0));
                        assertPageEquals(ImmutableList.of(BIGINT, BIGINT), page, expected);
                    });
            var running = harness.submit(context -> output -> {
                context.localMemoryContext().setBytes(input.getRetainedSizeInBytes());
                context.waitForMemory();
                assertThat(output.emitFinal(fromPage(input))).isTrue();
                returned.incrementAndGet();
                Arrays.fill(values, -1);
            }, sink);

            running.assertBlocked(MEMORY);
            var contexts = running.driver().getV2Accounting().operators();
            assertThat(contexts.getFirst().operatorMemory().primarySlotBytesOpaque()).isEqualTo(input.getRetainedSizeInBytes());
            assertThat(contexts.getLast().operatorMemory().usedBytesOpaque()).isEqualTo(retained);
            assertThat(harness.memoryPool().getFreeBytes()).isZero();
            assertThat(returned).hasValue(0);
            TaskStats summary = harness.task().getSummarizedTaskStats();
            assertThat(summary.processedInputPositions()).isEqualTo(4);
            assertThat(summary.blockedReasons()).containsExactly(WAITING_FOR_MEMORY);
            if (cancel) {
                running.owner().get(10, SECONDS).cancel();
                assertThatThrownBy(() -> running.done().get(10, SECONDS)).hasCauseInstanceOf(CancellationException.class);
                assertThat(returned).hasValue(0);
            }
            else {
                pressure.relieveBy(1);
                running.awaitSuccess();
                assertThat(returned).hasValue(1);
            }
            assertThat(running.driver().getMemoryUsage()).isZero();
            pressure.assertOnlyPressureReserved();
        }
    }

    private enum CopyOutcome
    {
        RESUME,
        CANCEL,
        FAIL,
    }

    @ParameterizedTest
    @CsvSource({"true, RESUME", "false, RESUME", "true, CANCEL", "false, CANCEL", "true, FAIL", "false, FAIL"})
    void testReserveBeforeCopy(boolean pageBridge, CopyOutcome outcome)
            throws Exception
    {
        String value = "v".repeat(256 * 1024);
        String expression = "e".repeat(64 * 1024);
        var raw = createStringsBlock("x".repeat(1024 * 1024), value, "unused", "tail");
        boolean preload = outcome == CopyOutcome.RESUME;
        var computed = preload ? createStringsBlock("unused", expression, "unused", "end") : createStringsBlock(expression, "end");
        long sourceBytes = raw.getRetainedSizeInBytes() + computed.getRetainedSizeInBytes();
        long live = pageBridge ? 0 : LIVE_BYTES;
        // The sparse input drops a large value. Batch retention copies the
        // repeated computed alias once, while emitCopy keeps leaves
        // independent so page-retaining sinks never double-charge them.
        int expectedCopies = pageBridge ? 3 : 2;
        long payload = Page.getInstanceSizeInBytes(3) +
                (pageBridge ? 6L : 4L) * Integer.BYTES +
                value.length() + 4 +
                (pageBridge ? 2L : 1L) * (expression.length() + 3);
        var resultBlock = createStringsBlock(expression, "end");
        var expected = new Page(createStringsBlock(value, "tail"), resultBlock, resultBlock).copyPositions(new int[] {0, 1}, 0, 2);
        long retained = pageBridge
                ? expected.getRetainedSizeInBytes()
                : Page.getInstanceSizeInBytes(3) + expected.getBlock(0).getRetainedSizeInBytes() + expected.getBlock(1).getRetainedSizeInBytes();
        assertThat(retained).isGreaterThan(payload + 1);

        var copies = new AtomicInteger();
        var views = new AtomicInteger();
        var copied = SettableFuture.<Void>create();
        var failSecondCopy = new AtomicBoolean();
        var failure = new IllegalStateException("second copy failed");
        Function<ValueBlock, ValueBlock> observe = block -> newProxy(ValueBlock.class, (_, method, arguments) -> {
            Object result = method.invoke(block, arguments);
            if (method.getName().equals("getPositions")) {
                views.incrementAndGet();
            }
            if (method.getName().equals("copyPositions")) {
                int count = copies.incrementAndGet();
                if (count == 2 && failSecondCopy.get()) {
                    throw failure;
                }
                if (count == expectedCopies) {
                    copied.set(null);
                }
            }
            return result;
        });
        var evaluations = new AtomicInteger();
        var delivered = new AtomicReference<Page>();
        Function<ExecutionContext, Sink> sink = retainingSink(Function.identity(), delivered::set);
        if (pageBridge) {
            sink = context -> input -> context.emitCopy(page -> {
                var contexts = context.driverContext().getV2Accounting().operators();
                assertThat(contexts.getFirst().operatorMemory().primarySlotBytesOpaque()).isEqualTo(sourceBytes);
                assertThat(context.operatorMemory().emitSlotBytesOpaque()).isEqualTo(retained);
                delivered.set(page);
                return true;
            }, input);
        }

        try (var pressure = MemoryPressureFixture.leaving(harness.task(), sourceBytes + live + payload)) {
            Operator select = (input, output) -> {
                if (preload) {
                    assertThat(input.block(1).getPositionCount()).isEqualTo(4);
                }
                Batch selected = input.select(positionsList(new int[] {-1, 1, 3}, 1, 2));
                return output.emitFinal(selected.project(0, 1, 1));
            };
            var running = harness.submit(context -> output -> {
                var active = context.localMemoryContext();
                active.setBytes(raw.getRetainedSizeInBytes());
                context.waitForMemory();
                Batch input = Batch.source(4, 1, _ -> false, _ -> observe.apply(raw));
                try {
                    Batch projection = input.append(positions -> {
                        evaluations.incrementAndGet();
                        assertThat(positions.size()).isEqualTo(computed.getPositionCount());
                        active.addBytes(computed.getRetainedSizeInBytes());
                        context.waitForMemory();
                        return observe.apply(computed);
                    });
                    assertThat(output.emitFinal(projection)).isTrue();
                    raw.getRawSlice().setByte(raw.getRawSliceOffset(1), '!');
                    computed.getRawSlice().setByte(computed.getRawSliceOffset(preload ? 1 : 0), '!');
                }
                finally {
                    input.release();
                    assertThat(active.getBytes()).isEqualTo(sourceBytes);
                    active.setBytes(0);
                }
            }, sink, select);

            running.assertBlocked(MEMORY);
            int copiesBeforeGrant = copies.get();
            int viewsBeforeGrant = views.get();
            if (copiesBeforeGrant != 0 || viewsBeforeGrant != 0) {
                // Drain an early copier before reporting the work observed at
                // the barrier. A failure injected earlier would hide that work.
                pressure.relieve();
                running.awaitSuccess();
                pressure.assertReleased();
            }
            assertThat(copiesBeforeGrant).as("before grant copies=%s views=%s", copiesBeforeGrant, viewsBeforeGrant).isZero();
            assertThat(viewsBeforeGrant).isZero();
            var contexts = running.driver().getV2Accounting().operators();
            assertThat(evaluations).hasValue(1);
            assertThat(harness.memoryPool().getFreeBytes()).isZero();
            assertThat(contexts.getFirst().operatorMemory().primarySlotBytesOpaque()).isEqualTo(sourceBytes);
            assertThat(contexts.get(1).operatorMemory().primarySlotBytesOpaque()).isZero();
            assertThat(contexts.getLast().operatorMemory().usedBytesOpaque()).isEqualTo(live + payload);
            switch (outcome) {
                case RESUME -> {
                    // One byte grants the payload. The exact retained page then
                    // needs more space before either owner may publish it.
                    pressure.relieveBy(1);
                    copied.get(10, SECONDS);
                    running.assertBlocked(MEMORY);
                    assertThat(copies).hasValue(expectedCopies);
                    assertThat(delivered.get()).isNull();
                    assertThat(harness.memoryPool().getReservedBytes()).isEqualTo(pressure.held() + sourceBytes + live + retained);
                    pressure.relieve();
                    running.awaitSuccess();
                    assertPageEquals(ImmutableList.of(VARCHAR, VARCHAR, VARCHAR), delivered.get(), expected);
                    if (pageBridge) {
                        assertThat(delivered.get().getBlock(2)).isNotSameAs(delivered.get().getBlock(1));
                    }
                    else {
                        assertThat(delivered.get().getBlock(2)).isSameAs(delivered.get().getBlock(1));
                    }
                }
                case CANCEL -> {
                    running.owner().get(10, SECONDS).cancel();
                    assertThatThrownBy(() -> running.done().get(10, SECONDS)).hasCauseInstanceOf(CancellationException.class);
                    assertThat(copies).hasValue(0);
                }
                case FAIL -> {
                    failSecondCopy.set(true);
                    pressure.relieve();
                    assertThatThrownBy(() -> running.done().get(10, SECONDS)).cause().isSameAs(failure);
                    assertThat(copies).hasValue(2);
                }
            }
            assertThat(evaluations).hasValue(1);
            assertThat(running.driver().getMemoryUsage()).isZero();
            pressure.assertOnlyPressureReserved();
        }
    }

    enum CopyShape
    {
        ROTATED(8192, 1024),
        PAIR(2, 1024 * 1024),
        ONE_ID(2, 1024 * 1024),
        ARRAY(8192, 1024);

        private static final int ROWS = 8192;

        private final int entries;
        private final int width;

        CopyShape(int entries, int width)
        {
            this.entries = entries;
            this.width = width;
        }

        int entries()
        {
            return entries;
        }

        private int id(int row)
        {
            return switch (this) {
                case ROTATED -> (row + ROWS - 1) % ROWS;
                case PAIR -> 1 - row % 2;
                case ONE_ID -> 1;
                case ARRAY -> row;
            };
        }

        private int distinct()
        {
            return this == ONE_ID ? 1 : entries;
        }

        VariableWidthBlock createValues()
        {
            var bytes = allocate(entries * width);
            for (int position = 0; position < entries; position++) {
                // Two ASCII bytes identify the row and exercise both ends.
                bytes.setByte(position * width, 1 + position / 100);
                bytes.setByte((position + 1) * width - 1, 1 + position % 100);
            }
            return new VariableWidthBlock(entries, bytes, range(0, entries + 1).map(i -> i * width).toArray(), Optional.empty());
        }

        Page page(ValueBlock values)
        {
            if (this == ARRAY) {
                return new Page(ArrayBlock.fromElementBlock(1, Optional.empty(), new int[] {0, entries}, values));
            }
            return new Page(DictionaryBlock.create(ROWS, values, range(0, ROWS).map(this::id).toArray()));
        }

        long remapArrays()
        {
            // Output ids, distinct positions and the two backing arrays of
            // a 75% load factor map for these power-of-two input sizes.
            return Page.getInstanceSizeInBytes(1) + sizeOfIntArray(ROWS) + sizeOfIntArray(entries) + 2 * sizeOfIntArray(2 * entries + 1);
        }

        long outputArrays()
        {
            long bytes = sizeOfByteArray(distinct() * width) + sizeOfIntArray(distinct() + 1);
            if (this == PAIR) {
                bytes += sizeOfIntArray(ROWS);
            }
            return Page.getInstanceSizeInBytes(1) + bytes;
        }

        void verify(Page page)
        {
            Block block = page.getBlock(0);
            switch (this) {
                case ROTATED -> assertThat(block).isInstanceOf(ValueBlock.class);
                case PAIR -> assertThat(block).isInstanceOf(DictionaryBlock.class);
                case ONE_ID -> assertThat(block).isInstanceOf(RunLengthEncodedBlock.class);
                case ARRAY -> {
                    assertThat(block.getPositionCount()).isOne();
                    block = ((ArrayBlock) block).getElementsBlock();
                }
            }
            assertThat(block.getPositionCount()).isEqualTo(ROWS);
            ValueBlock values = block.getUnderlyingValueBlock();
            assertThat(values.getPositionCount()).isEqualTo(distinct());
            for (int row = 0; row < ROWS; row++) {
                var value = VARCHAR.getSlice(values, block.getUnderlyingValuePosition(row));
                assertThat(value.length()).isEqualTo(width);
                assertThat(value.getByte(0)).isEqualTo((byte) (1 + id(row) / 100));
                assertThat(value.getByte(width - 1)).isEqualTo((byte) (1 + id(row) % 100));
            }
        }
    }

    private enum Prefix
    {
        SHORT_DICTIONARY,
        ARRAY,
    }

    // Use real blocks throughout. A proxy can change both the estimate and the SPI copy path.
    @ParameterizedTest
    @CsvSource({
            "SHORT_DICTIONARY, true, false", "SHORT_DICTIONARY, false, false", "SHORT_DICTIONARY, true, true", "SHORT_DICTIONARY, false, true",
            "ARRAY, true, false", "ARRAY, false, false", "ARRAY, true, true", "ARRAY, false, true",
    })
    void testDictionaryAfterPrefix(Prefix prefix, boolean pageBridge, boolean cancel)
            throws Exception
    {
        int count = CopyShape.ROWS;
        long header = Page.getInstanceSizeInBytes(2);
        long live = pageBridge ? 0 : LIVE_BYTES;
        long previous = LIVE_BYTES + 1;
        var wide = CopyShape.PAIR.createValues();
        Block second = CopyShape.PAIR.page(wide).getBlock(0);
        long payload = CopyShape.PAIR.outputArrays() - Page.getInstanceSizeInBytes(1) + sizeOfIntArray(2);
        long index = instanceSize(Int2IntOpenHashMap.class);
        long remap = CopyShape.PAIR.remapArrays() - Page.getInstanceSizeInBytes(1) + index;

        Block first;
        Runnable recycle;
        Consumer<Block> verify;
        long available;
        long expected;
        long expectedWake = -1;
        if (prefix == Prefix.ARRAY) {
            // A compact 1 MiB child. The array has no flat payload estimate.
            long[] elements = new long[count * 16];
            elements[0] = 123;
            first = ArrayBlock.fromElementBlock(
                    count,
                    Optional.empty(),
                    range(0, count + 1).map(i -> 16 * i).toArray(),
                    new LongArrayBlock(elements.length, Optional.empty(), elements));
            recycle = () -> elements[0] = -1;
            verify = block -> assertThat(BIGINT.getLong(((ArrayBlock) block).getElementsBlock(), 0)).isEqualTo(123);
            // The dense positions used by the array are still live. Force the
            // remap wait on cancellation and the payload wait on resume.
            available = header + sizeOfIntArray(count) + (cancel ? remap : payload);
            expected = available + first.getRetainedSizeInBytes();
        }
        else {
            var bytes = allocate(count);
            bytes.setByte(count - 1, 'z');
            var values = new VariableWidthBlock(count, bytes, range(0, count + 1).toArray(), Optional.empty());
            var dictionary = (DictionaryBlock) CopyShape.ROTATED.page(values).getBlock(0);
            assertThat(dictionary.isCompact()).isTrue();
            first = dictionary;
            recycle = () -> bytes.fill((byte) 0);
            verify = block -> assertThat(VARCHAR.getSlice(block, 0).getByte(0)).isEqualTo((byte) 'z');
            long scratch = header + CopyShape.ROTATED.remapArrays() - Page.getInstanceSizeInBytes(1) + index;
            long copy = header + sizeOfIntArray(count) + sizeOfByteArray(count) + sizeOfIntArray(count + 1);
            if (!pageBridge && cancel) {
                previous = live + copy + 4096;
            }
            available = scratch + 1;
            expectedWake = pageBridge ? copy : Math.max(previous - live, copy);
            expected = header + values.getRetainedSizeInBytes() + payload;
        }

        Page input = new Page(first, second);
        long sourceBytes = input.getRetainedSizeInBytes();
        var wake = new AtomicLong(-1);
        var waiting = new AtomicBoolean();
        try (var pressure = MemoryPressureFixture.leaving(harness.task(), sourceBytes + live + available)) {
            // The pool has granted the first remap. Have a peer take the last
            // byte and record the exact charge when its pending future completes.
            pressure.onReserve(memory -> {
                if (prefix == Prefix.SHORT_DICTIONARY && memory.getFreeBytes() == 1) {
                    var pending = pressure.add(1);
                    waiting.set(!pending.isDone());
                    pending.addListener(() -> wake.set(available - 1 - memory.getFreeBytes()), directExecutor());
                }
            });
            var delivered = new AtomicReference<Page>();
            Function<ExecutionContext, Sink> sink = retainingSink(Function.identity(), delivered::set, previous);
            if (pageBridge) {
                sink = context -> batch -> context.emitCopy(page -> {
                    assertThat(context.operatorMemory().emitSlotBytesOpaque()).isEqualTo(page.getRetainedSizeInBytes());
                    delivered.set(page);
                    return true;
                }, batch);
            }
            var running = harness.submit(context -> output -> {
                var active = context.localMemoryContext();
                active.setBytes(sourceBytes);
                context.waitForMemory();
                try {
                    assertThat(output.emitFinal(fromPage(input))).isTrue();
                    recycle.run();
                    wide.getRawSlice().fill((byte) 0);
                    Arrays.fill(((DictionaryBlock) second).getRawIds(), 0);
                }
                finally {
                    assertThat(active.getBytes()).isEqualTo(sourceBytes);
                    active.setBytes(0);
                }
            }, sink);

            running.assertBlocked(MEMORY);
            long atWake = wake.get();
            boolean peerBlocked = waiting.get();
            long request = running.driver().getMemoryUsage() - sourceBytes - live;
            Page early = delivered.get();
            if (cancel) {
                running.owner().get(10, SECONDS).cancel();
                assertThatThrownBy(() -> running.done().get(10, SECONDS)).hasCauseInstanceOf(CancellationException.class);
                assertThat(delivered.get()).isNull();
            }
            else {
                pressure.relieve();
                running.awaitSuccess();
                verify.accept(delivered.get().getBlock(0));
                CopyShape.PAIR.verify(delivered.get().getColumns(1));
            }
            assertThat(running.driver().getMemoryUsage()).isZero();
            pressure.assertOnlyPressureReserved();
            pressure.relieve();
            pressure.assertReleased();
            assertThat(early).isNull();
            assertThat(peerBlocked).isEqualTo(prefix == Prefix.SHORT_DICTIONARY);
            assertThat(request).as("dictionary grant after %s", prefix).isEqualTo(expected);
            assertThat(atWake).as("charge at peer wake before second wait").isEqualTo(expectedWake);
        }
    }

    @Test
    void testDictionaryKeepsPreviousReservation()
            throws Exception
    {
        Page page = CopyShape.PAIR.page(createStringsBlock("a", "b"));
        try (var pressure = MemoryPressureFixture.on(harness.task())) {
            harness.submit(context -> output -> {
                var active = context.localMemoryContext();
                active.setBytes(page.getRetainedSizeInBytes());
                context.waitForMemory();
                assertThat(output.emitFinal(fromPage(page))).isTrue();
                active.setBytes(0);
            }, context -> input -> {
                try (var memory = OperatorMemory.create(context)) {
                    var state = memory.allocate("owner");
                    long previous = 128 * 1024;
                    state.reserve(previous);
                    var peer = pressure.leave(0);
                    assertThat(peer.isDone()).isFalse();
                    Page copy = input.retainFinal(state, LIVE_BYTES);
                    assertThat(copy.getRetainedSizeInBytes() + LIVE_BYTES).isLessThan(previous);
                    assertThat(state.bytes()).isEqualTo(previous);
                    // Even a transient dip below the floor would have woken the peer.
                    assertThat(peer.isDone()).isFalse();
                    state.release();
                    assertThat(peer.isDone()).isTrue();
                    memory.verifyReleased();
                    return true;
                }
            }).awaitSuccess();
            pressure.assertOnlyPressureReserved();
        }
    }

    private record ChildCopy(int positions, long charge, long freeBytes) {}

    private static ValueBlock observeChildCopies(ValueBlock values, IntConsumer copied)
    {
        return newProxy(ValueBlock.class, (_, method, arguments) -> {
            Object result = method.invoke(values, arguments);
            // Follow the actual child returned by SPI through getElementsBlock
            // and any subsequent detach copy in RLE handling.
            if (method.getName().equals("copyPositions")) {
                copied.accept(((ValueBlock) result).getPositionCount());
                return observeChildCopies((ValueBlock) result, copied);
            }
            if (method.getName().equals("getRegion")) {
                return observeChildCopies((ValueBlock) result, copied);
            }
            return result;
        });
    }

    private enum GrantAction
    {
        RESUME,
        CANCEL,
        CANCEL_REMAP,
    }

    @ParameterizedTest
    @CsvSource({
            "ROTATED, true, RESUME", "ROTATED, false, RESUME", "ROTATED, true, CANCEL", "ROTATED, false, CANCEL",
            "PAIR, true, RESUME", "PAIR, false, RESUME", "PAIR, true, CANCEL", "PAIR, false, CANCEL",
            "ONE_ID, true, RESUME", "ONE_ID, false, RESUME", "ONE_ID, true, CANCEL", "ONE_ID, false, CANCEL",
            "ARRAY, true, RESUME", "ARRAY, false, RESUME", "ARRAY, true, CANCEL", "ARRAY, false, CANCEL",
            "ROTATED, true, CANCEL_REMAP", "ROTATED, false, CANCEL_REMAP",
    })
    void testChildCopyGrant(CopyShape shape, boolean pageBridge, GrantAction action)
            throws Exception
    {
        var values = shape.createValues();
        long live = pageBridge ? 0 : LIVE_BYTES;
        var copies = new CopyOnWriteArrayList<ChildCopy>();
        var delivered = new AtomicReference<Page>();
        try (var pressure = MemoryPressureFixture.on(harness.task())) {
            // Leave more than the old high-water estimate, but less than the
            // retained page or the arrays needed during the child copy.
            Page input = shape.page(observeChildCopies(values, positions -> copies.add(new ChildCopy(
                    positions, harness.memoryPool().getReservedBytes() - pressure.held(), harness.memoryPool().getFreeBytes()))));
            long sourceBytes = input.getRetainedSizeInBytes();
            long available = shape.outputArrays();
            if (action == GrantAction.CANCEL_REMAP) {
                available = Page.getInstanceSizeInBytes(1) + sizeOfIntArray(CopyShape.ROWS);
            }
            pressure.leave(sourceBytes + live + available);
            Function<ExecutionContext, Sink> sink = retainingSink(Function.identity(), delivered::set);
            if (pageBridge) {
                sink = context -> batch -> context.emitCopy(page -> {
                    assertThat(context.operatorMemory().emitSlotBytesOpaque()).isEqualTo(page.getRetainedSizeInBytes());
                    delivered.set(page);
                    return true;
                }, batch);
            }

            var running = harness.submit(context -> output -> {
                var active = context.localMemoryContext();
                active.setBytes(sourceBytes);
                context.waitForMemory();
                try {
                    assertThat(output.emitFinal(fromPage(input))).isTrue();
                    values.getRawSlice().fill((byte) 0);
                    Arrays.fill(values.getRawOffsets(), 0);
                    if (input.getBlock(0) instanceof DictionaryBlock dictionary) {
                        Arrays.fill(dictionary.getRawIds(), 0);
                    }
                    else {
                        Arrays.fill(((ArrayBlock) input.getBlock(0)).getRawOffsets(), 0);
                    }
                }
                finally {
                    assertThat(active.getBytes()).isEqualTo(sourceBytes);
                    active.setBytes(0);
                }
            }, sink);

            running.assertBlocked(MEMORY);
            List<ChildCopy> early = List.copyOf(copies);
            long request = running.driver().getMemoryUsage() - sourceBytes - live;
            Page published = delivered.get();
            if (action != GrantAction.RESUME) {
                running.owner().get(10, SECONDS).cancel();
                assertThatThrownBy(() -> running.done().get(10, SECONDS)).hasCauseInstanceOf(CancellationException.class);
                assertThat(delivered.get()).isNull();
            }
            else {
                pressure.relieve();
                running.awaitSuccess();
                shape.verify(delivered.get());
            }
            assertThat(running.driver().getMemoryUsage()).isZero();
            pressure.assertOnlyPressureReserved();
            pressure.relieve();
            pressure.assertReleased();
            assertThat(published).isNull();

            if (shape == CopyShape.ARRAY) {
                // Negative control. Neither arm protects nested allocations.
                assertThat(early).hasSize(1).allSatisfy(copy -> {
                    assertThat(copy.positions()).isEqualTo(shape.entries);
                    assertThat(copy.charge()).isEqualTo(sourceBytes + live + Page.getInstanceSizeInBytes(1));
                });
                assertThat(copies).containsExactlyElementsOf(early);
                assertThat(request).isGreaterThan(shape.outputArrays());
                return;
            }
            assertThat(early).as("before grant %s, requested %s", early, request).isEmpty();
            if (action == GrantAction.CANCEL_REMAP) {
                assertThat(request).isGreaterThanOrEqualTo(shape.remapArrays()).isLessThan(shape.outputArrays());
            }
            else {
                assertThat(request).isEqualTo(shape.outputArrays() + sizeOfIntArray(shape.entries));
            }
            if (action != GrantAction.RESUME) {
                assertThat(copies).isEmpty();
            }
            else {
                assertThat(copies).singleElement().satisfies(copy -> {
                    assertThat(copy.positions()).isEqualTo(shape.distinct());
                    assertThat(copy.charge()).isEqualTo(sourceBytes + live + request);
                    assertThat(copy.freeBytes()).isPositive();
                });
            }
        }
    }

    @ParameterizedTest
    @EnumSource(value = CopyShape.class, names = {"PAIR", "ONE_ID"})
    void testWideDictionaryFitsRetainedBudget(CopyShape shape)
            throws Exception
    {
        var values = shape.createValues();
        Page input = shape.page(values);
        long retained = input.copyPositions(range(0, CopyShape.ROWS).toArray(), 0, CopyShape.ROWS).getRetainedSizeInBytes();
        harness.task().getQueryContext().initializeMemoryLimits(false, input.getRetainedSizeInBytes() + LIVE_BYTES + retained);
        harness.submit(context -> output -> {
            var active = context.localMemoryContext();
            active.setBytes(input.getRetainedSizeInBytes());
            context.waitForMemory();
            assertThat(output.emitFinal(fromPage(input))).isTrue();
            active.setBytes(0);
            values.getRawSlice().fill((byte) 0);
            Arrays.fill(((DictionaryBlock) input.getBlock(0)).getRawIds(), 0);
        }, retainingSink(Function.identity(), page -> {
            assertThat(page.getRetainedSizeInBytes()).isEqualTo(retained);
            shape.verify(page);
        })).awaitSuccess();
    }

    @Test
    void testCompactCopyFitsRetainedBudget()
            throws Exception
    {
        int count = 2048;
        var data = utf8Slice("v".repeat(64 * 1024));
        var value = new VariableWidthBlock(1, data, new int[] {0, data.length()}, Optional.empty());
        var bits = new BitArrayBlock(count, Optional.empty(), Bitmap.allocateWords(count, true));
        Page input = new Page(
                RunLengthEncodedBlock.create(value, count),
                DictionaryBlock.create(count, bits, range(0, count).toArray()));
        // Neither the expanded RLE nor a word per bit fits this budget.
        long retained = input.copyPositions(range(0, count).toArray(), 0, count).getRetainedSizeInBytes();
        harness.task().getQueryContext().initializeMemoryLimits(false, input.getRetainedSizeInBytes() + LIVE_BYTES + retained);
        harness.submit(context -> output -> {
            var active = context.localMemoryContext();
            active.setBytes(input.getRetainedSizeInBytes());
            context.waitForMemory();
            assertThat(output.emitFinal(fromPage(input))).isTrue();
            active.setBytes(0);
            data.setByte(0, '!');
        }, retainingSink(Function.identity(), page -> {
            assertThat(page.getRetainedSizeInBytes()).isEqualTo(retained);
            assertThat(VARCHAR.getSlice(page.getBlock(0), count - 1).getByte(0)).isEqualTo((byte) 'v');
            assertThat(((BitArrayBlock) page.getBlock(1)).getBoolean(count - 1)).isTrue();
        })).awaitSuccess();
    }

    private enum CopyRoute
    {
        RETAIN,
        ORDINARY,
        PAGE,
    }

    @ParameterizedTest
    @CsvSource({"RETAIN, 200", "RETAIN, 3", "ORDINARY, 3", "PAGE, 3"})
    void testWideSparseCopy(CopyRoute route, int sources)
            throws Exception
    {
        int width = 200;
        int count = 8192;
        int[] filter = range(0, 2 * count).map(i -> 2 * i).toArray();
        int[] survivors = range(-1, count + 1).map(i -> 2 * i + 1).toArray();
        var selected = positionsList(survivors, 1, count);
        // Keep the last payload distinct so resolving it can actually block.
        int[] layout = range(0, width).map(i -> i % (sources - 1)).toArray();
        layout[width - 1] = sources - 1;
        var views = new AtomicInteger();
        var copies = new AtomicInteger();
        var sharedIds = new AtomicInteger();
        List<Integer> loads = new ArrayList<>();
        List<Integer> attempts = new ArrayList<>();
        try (var pressure = MemoryPressureFixture.on(harness.task())) {
            Function<ExecutionContext, Source> source = context -> output -> {
                var active = context.localMemoryContext();
                List<int[]> buffers = new ArrayList<>();
                Batch batch = Batch.source(4 * count, sources, positions -> {
                    attempts.add(positions.size());
                    return positions.size() == filter.length;
                }, channel -> {
                    loads.add(channel);
                    int[] values = range(0, filter.length).map(i -> channel * 100_000 + filter[i]).toArray();
                    buffers.add(values);
                    var block = new IntArrayBlock(values.length, Optional.empty(), values);
                    if (channel == sources - 1) {
                        pressure.leave(block.getRetainedSizeInBytes());
                    }
                    active.addBytes(block.getRetainedSizeInBytes());
                    context.waitForMemory();
                    return newProxy(ValueBlock.class, (_, method, arguments) -> {
                        Object result = method.invoke(block, arguments);
                        if (method.getName().equals("getPositions")) {
                            views.addAndGet(((DictionaryBlock) result).getRawIds().length);
                        }
                        if (method.getName().equals("copyPositions")) {
                            copies.incrementAndGet();
                            if (arguments[0] == survivors) {
                                sharedIds.incrementAndGet();
                            }
                        }
                        return result;
                    });
                });
                assertThat(output.emitFinal(batch)).isTrue();
                buffers.forEach(values -> Arrays.fill(values, -1));
                Arrays.fill(survivors, -1);
            };
            Operator narrow = (input, output) -> output.emitFinal(input.select(positionsList(filter, 0, filter.length)));
            Operator project = (input, output) -> {
                Batch result = input.project(layout);
                if (route == CopyRoute.ORDINARY) {
                    assertThat(output.emit(result)).isTrue();
                    assertThat(input.block(0).getPositionCount()).isEqualTo(filter.length);
                    return true;
                }
                return output.emitFinal(route == CopyRoute.PAGE ? result.select(selected) : result);
            };
            Consumer<Page> verify = page -> {
                assertThat(page.getPositionCount()).isEqualTo(count);
                assertThat(page.getChannelCount()).isEqualTo(width);
                int[] expected = new int[count];
                for (int channel = 0; channel < width; channel++) {
                    for (int i = 0; i < count; i++) {
                        expected[i] = layout[channel] * 100_000 + 4 * i + 2;
                    }
                    assertThat(Arrays.mismatch(((IntArrayBlock) page.getBlock(channel)).getRawValues(), expected)).isEqualTo(-1);
                }
            };
            Function<ExecutionContext, Sink> sink = retainingSink(input -> input.select(selected), verify);
            if (route == CopyRoute.PAGE) {
                sink = context -> input -> context.emitCopy(page -> {
                    assertThat(context.operatorMemory().emitSlotBytesOpaque()).isEqualTo(page.getRetainedSizeInBytes());
                    verify.accept(page);
                    return true;
                }, input);
            }
            var running = harness.submit(source, sink, narrow, project);
            running.assertBlocked(MEMORY);
            assertThat(running.driver().getV2Accounting().operators().getFirst().memoryBlockedFuture().isDone()).isFalse();
            assertThat(harness.memoryPool().getFreeBytes()).isZero();
            int idsAtWait = views.get();
            int copiesAtWait = copies.get();
            pressure.relieve();
            running.awaitSuccess();

            assertThat(loads).containsExactlyElementsOf(range(0, sources).boxed().toList());
            assertThat(attempts).containsExactlyElementsOf(route == CopyRoute.ORDINARY ? List.of(filter.length) : List.of(filter.length, count));

            record Work(int viewIdsAtWait, int directCopiesAtWait, int totalViewIds, int directCopies, int copiesUsingSurvivorIds) {}

            int expectedCopies = route == CopyRoute.PAGE ? width : sources;
            assertThat(new Work(idsAtWait, copiesAtWait, views.get(), copies.get(), sharedIds.get()))
                    .isEqualTo(new Work(0, 0, 0, expectedCopies, expectedCopies));
        }
    }

    @ParameterizedTest
    @CsvSource({"false, false", "false, true", "true, false", "true, true"})
    void testRetainDuringSecondPayloadLoad(boolean fail, boolean pageBridge)
            throws Exception
    {
        var failure = new IllegalStateException("second payload failed");
        String value = "p".repeat(256 * 1024);
        var data = utf8Slice(value);
        var first = new VariableWidthBlock(1, data, new int[] {0, data.length()}, Optional.empty());
        var tail = utf8Slice("tail");
        var second = new VariableWidthBlock(1, tail, new int[] {0, tail.length()}, Optional.empty());
        var copies = new AtomicInteger();
        ValueBlock observed = newProxy(ValueBlock.class, (_, method, arguments) -> {
            Object result = method.invoke(first, arguments);
            if (method.getName().equals("copyPositions")) {
                copies.incrementAndGet();
                assertThat(((VariableWidthBlock) result).getRawSlice().byteArray()).isNotSameAs(data.byteArray());
            }
            return result;
        });

        try (var pressure = MemoryPressureFixture.on(harness.task())) {
            Consumer<Page> verify = page -> assertPageEquals(
                    ImmutableList.of(VARCHAR, VARCHAR), page, new Page(createStringsBlock(value), createStringsBlock("tail")));
            Function<ExecutionContext, Sink> sink = retainingSink(Function.identity(), verify);
            if (pageBridge) {
                sink = context -> input -> context.emitCopy(page -> {
                    verify.accept(page);
                    return true;
                }, input);
            }
            var running = harness.submit(context -> output -> {
                var active = context.localMemoryContext();
                active.setBytes(first.getRetainedSizeInBytes());
                context.waitForMemory();
                Batch batch = Batch.source(1, 2, _ -> false, channel -> {
                    if (channel == 0) {
                        return observed;
                    }
                    pressure.leave(second.getRetainedSizeInBytes());
                    active.addBytes(second.getRetainedSizeInBytes());
                    context.waitForMemory();
                    if (fail) {
                        throw failure;
                    }
                    return second;
                });
                assertThat(output.emitFinal(batch)).isTrue();
                data.setByte(0, 'x');
                tail.setByte(0, 'x');
            }, sink);

            running.assertBlocked(MEMORY);
            var contexts = running.driver().getV2Accounting().operators();
            assertThat(contexts.getFirst().memoryBlockedFuture().isDone()).isFalse();
            assertThat(copies).hasValue(0);
            long sourceBytes = first.getRetainedSizeInBytes() + second.getRetainedSizeInBytes();
            assertThat(contexts.getFirst().operatorMemory().primarySlotBytesOpaque()).isEqualTo(sourceBytes);
            long sinkBytes = pageBridge ? 0 : LIVE_BYTES + 1;
            assertThat(contexts.getLast().operatorMemory().usedBytesOpaque()).isEqualTo(sinkBytes);
            assertThat(harness.memoryPool().getReservedBytes()).isEqualTo(pressure.held() + sourceBytes + sinkBytes);
            pressure.relieve();
            if (fail) {
                assertThatThrownBy(() -> running.done().get(10, SECONDS)).cause().isSameAs(failure);
                assertThat(copies).hasValue(0);
            }
            else {
                running.awaitSuccess();
                assertThat(copies).hasValue(1);
            }
            assertThat(running.driver().getMemoryUsage()).isZero();
            pressure.assertReleased();
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void testRetainRestoresPendingSlotsOnFailure(boolean failSelection)
    {
        var failure = new IllegalStateException("retention failed");
        Source source = output -> output.emitFinal(Batch.source(4, 0, _ -> {
            if (failSelection) {
                throw failure;
            }
            return true;
        }, _ -> {
            throw new AssertionError("No reader columns");
        }));
        var running = harness.submit(_ -> source, context -> input -> {
            try (var memory = OperatorMemory.create(context)) {
                var state = memory.allocate("state");
                state.reserve(LIVE_BYTES);
                Batch pending = input.append(positions -> positions.select(createLongSequenceBlock(0, 4))).append(_ -> {
                    assertThat(failSelection).isFalse();
                    throw failure;
                });
                try {
                    pending.select(positionsRange(1, 2)).retainFinal(state, LIVE_BYTES);
                    throw new AssertionError("Expected retention failure");
                }
                finally {
                    assertThat(input.loadedBytes()).isZero();
                    assertThat(state.bytes()).isEqualTo(LIVE_BYTES);
                }
            }
        });
        assertThatThrownBy(() -> running.done().get(10, SECONDS)).cause().isSameAs(failure);
        assertThat(running.driver().getMemoryUsage()).isZero();
    }

    @ParameterizedTest
    @ValueSource(ints = {1, 8, 64})
    void testIndependentAppendStages(int depth)
            throws Exception
    {
        List<Integer> calls = new ArrayList<>();
        int[] loads = new int[depth];
        long[] values = {10, 11, 12, 13, 14, 15};
        var decoded = new ArrayList<Integer>();
        Source source = output -> {
            var reader = new AtomicReference<Block>(new LongArrayBlock(values.length, Optional.empty(), values));
            Batch batch = Batch.source(values.length, 2, positions -> {
                decoded.add(positions.size());
                reader.set(positions.select(createLongSequenceBlock(10, 16)));
                Arrays.fill(values, -1);
                return true;
            }, channel -> {
                assertThat(channel).isZero();
                return reader.get();
            });
            assertThat(output.emitFinal(batch)).isFalse();
        };
        Operator[] stages = new Operator[depth + 2];
        stages[0] = (input, output) -> output.emitFinal(input.project(0, 0));
        for (int i = 0; i < depth; i++) {
            int index = i;
            stages[i + 1] = (input, output) -> {
                calls.add(index);
                assertThat(input.channelCount()).isEqualTo(index + 2);
                Batch result = input.append(positions -> {
                    loads[index]++;
                    return input.select(positions).block(0);
                });
                boolean more = output.emitFinal(result);
                assertThatThrownBy(result::channelCount).isInstanceOf(IllegalStateException.class);
                return more;
            };
        }
        stages[depth + 1] = (input, output) -> {
            // The cached result aliases a reader that poisons its old buffer.
            assertThat(BIGINT.getLong(input.block(2), 1)).isEqualTo(11);
            return output.emitFinal(input.select(positionsList(new int[] {-1, 1, 3, 5}, 1, 3)));
        };
        Sink sink = input -> {
            assertThat(input.channelCount()).isEqualTo(depth + 2);
            assertThat(values[1]).isEqualTo(-1);
            for (int channel = depth + 1; channel >= 0; channel--) {
                assertThat(BIGINT.getLong(input.block(channel), 0)).isEqualTo(11);
                assertThat(BIGINT.getLong(input.block(channel), 2)).isEqualTo(15);
            }
            return false;
        };
        var running = submit(source, sink, stages);
        running.awaitSuccess();
        assertThat(decoded).containsExactly(3);
        assertThat(calls).hasSize(depth).isSorted().doesNotHaveDuplicates();
        assertThat(loads[0]).isEqualTo(2);
        for (int i = 1; i < depth; i++) {
            assertThat(loads[i]).isOne();
        }
        assertThat(running.driver().getV2Accounting().operators()).hasSize(depth + 4);
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void testNonFinalAppendsRestoreTheInput(boolean fail)
            throws Exception
    {
        List<Long> observed = new ArrayList<>();
        var failure = new IllegalStateException("sink failed");
        Source source = output -> output.emitFinal(batchOf(2));
        Operator branches = (input, output) -> {
            Batch left = input.append(Batch.Column.fixed(createLongSequenceBlock(10, 12)));
            Batch right = input.append(Batch.Column.fixed(createLongSequenceBlock(20, 22)));
            assertThat(output.emit(left)).isTrue();
            assertThat(input.loadedBytes()).isZero();
            assertThat(output.emit(right)).isTrue();
            assertThat(input.loadedBytes()).isZero();
            for (int i = 0; i < 32; i++) {
                try {
                    assertThat(output.emit(input.append(Batch.Column.fixed(createLongSequenceBlock(i, i + 2))))).isTrue();
                }
                finally {
                    // The input's live stack has neither the branch result nor
                    // bytes for any earlier temporary, even on failure.
                    assertThat(input.loadedBytes()).isZero();
                    assertThat(input.channelCount()).isZero();
                }
            }
            assertThat(output.emit(left)).isTrue();
            return output.emitFinal(right);
        };
        Sink sink = input -> {
            Block block = input.block(0);
            observed.add(BIGINT.getLong(block, 0));
            assertThat(input.loadedBytes()).isEqualTo(block.getSizeInBytes());
            if (fail && observed.size() == 6) {
                throw failure;
            }
            return true;
        };
        var running = submit(source, sink, branches);
        if (fail) {
            assertThatThrownBy(() -> running.done().get(10, SECONDS)).cause().isSameAs(failure);
            assertThat(observed).containsExactly(10L, 20L, 0L, 1L, 2L, 3L);
        }
        else {
            running.awaitSuccess();
            assertThat(observed).hasSize(36).startsWith(10L, 20L, 0L).endsWith(31L, 10L, 20L);
        }
        assertThat(running.driver().getMemoryUsage()).isZero();
    }

    @Test
    void testDemandDoesNotTruncateFilteredInput()
            throws Exception
    {
        Source source = output -> {
            assertThat(output.demand()).isOne();
            assertThat(output.emitFinal(batchOf(3, _ -> {
                throw new AssertionError("Dropped batch loaded");
            }))).isTrue();
            assertThat(output.demand()).isOne();
            assertThat(output.emitFinal(fromPage(new Page(createLongSequenceBlock(10, 14))))).isFalse();
        };
        Operator filter = (input, output) -> {
            if (input.positionCount() == 3) {
                return true;
            }
            return output.emitFinal(input.select(positionsRange(3, 1)));
        };
        Operator limit = new Operator()
        {
            @Override
            public long inputDemand(long downstream)
            {
                return 1;
            }

            @Override
            public boolean process(Batch input, OperatorOutput output)
            {
                output.emitFinal(input);
                return false;
            }
        };
        List<Page> pages = new ArrayList<>();
        var running = submit(source, collectPages(pages), filter, limit);
        running.awaitSuccess();
        assertThat(BIGINT.getLong(pages.getFirst().getBlock(0), 0)).isEqualTo(13);
        assertThat(running.driver().getV2Accounting().operators()).extracting(V2OperatorStats::inputPositions).containsExactly(7L, 7L, 1L, 1L);
    }

    @Test
    void testNarrowingRefreshesReaderAliasesButPreservesFixedResults()
            throws Exception
    {
        long[] values = {1, 2, 3};
        var volatileCalls = new AtomicInteger();
        Source source = output -> {
            var reader = new AtomicReference<Block>(new LongArrayBlock(3, Optional.empty(), values));
            output.emitFinal(Batch.source(3, 1, positions -> {
                reader.set(positions.select(createLongSequenceBlock(1, 4)));
                Arrays.fill(values, -1);
                return true;
            }, _ -> reader.get()));
        };
        Operator project = (input, output) -> {
            Block fixed = createLongSequenceBlock(volatileCalls.incrementAndGet(), 4);
            assertThat(BIGINT.getLong(input.block(0), 1)).isEqualTo(2);
            return output.emitFinal(input.append(Batch.Column.fixed(fixed)));
        };
        Operator limit = (input, output) -> output.emitFinal(input.select(positionsRange(1, 1)));
        Sink sink = input -> {
            assertThat(values[1]).isEqualTo(-1);
            assertThat(BIGINT.getLong(input.block(0), 0)).isEqualTo(2);
            assertThat(BIGINT.getLong(input.block(1), 0)).isEqualTo(2);
            return true;
        };
        submit(source, sink, project, limit).awaitSuccess();
        assertThat(volatileCalls).hasValue(1);
    }

    @Test
    void testOrdinaryDeliveryCannotNarrowEvenThroughFinalProjection()
            throws Exception
    {
        List<Long> rows = new ArrayList<>();
        Source source = output -> output.emitFinal(Batch.source(6, 1, _ -> {
            throw new AssertionError("Unexpected destructive selection");
        }, _ -> createLongSequenceBlock(0, 6)));
        Operator branches = (input, output) -> {
            assertThat(BIGINT.getLong(input.select(positionsRange(1, 1)).block(0), 0)).isOne();
            assertThat(output.emit(input.select(positionsRange(2, 3)))).isTrue();
            assertThat(BIGINT.getLong(input.block(0), 5)).isEqualTo(5);
            return output.emit(input);
        };
        Operator project = (input, output) -> output.emitFinal(input.project(0));
        Operator prefix = (input, output) -> output.emitFinal(input.select(positionsRange(0, 1)));
        Sink sink = input -> rows.add(BIGINT.getLong(input.block(0), 0));
        submit(source, sink, branches, project, prefix).awaitSuccess();
        assertThat(rows).containsExactly(2L, 0L);
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void testBorrowExpiresOnReturnAndThrow(boolean fail)
            throws Exception
    {
        var failure = new IllegalStateException("sink failure");
        var retained = new AtomicReference<Page>();
        var escaped = new AtomicReference<Batch>();
        var derived = new AtomicReference<Batch>();
        var closes = new AtomicInteger();
        Source source = output -> {
            long[] buffer = {12, 34};
            try {
                output.emit(fromPage(new Page(new LongArrayBlock(2, Optional.empty(), buffer))));
            }
            finally {
                Arrays.fill(buffer, -1);
                assertThatThrownBy(() -> escaped.get().block(0)).isInstanceOf(IllegalStateException.class);
                assertThatThrownBy(() -> derived.get().block(0)).isInstanceOf(IllegalStateException.class);
                closes.incrementAndGet();
            }
        };
        Operator forward = (input, output) -> {
            boolean more = output.emit(input);
            assertThatThrownBy(() -> escaped.get().positionCount()).isInstanceOf(IllegalStateException.class);
            assertThat(BIGINT.getLong(input.block(0), 1)).isEqualTo(34);
            return more;
        };
        Sink sink = input -> {
            escaped.set(input.project(0));
            derived.set(input.append(Batch.Column.fixed(createLongSequenceBlock(33, 35))));
            assertThat(BIGINT.getLong(derived.get().block(0), 1)).isEqualTo(34);
            retained.set(copy(input));
            if (fail) {
                throw failure;
            }
            return true;
        };
        var running = submit(source, sink, forward);
        if (fail) {
            assertThatThrownBy(() -> running.done().get(10, SECONDS)).cause().isSameAs(failure);
        }
        else {
            running.awaitSuccess();
        }
        assertThat(closes).hasValue(1);
        assertThat(BIGINT.getLong(retained.get().getBlock(0), 1)).isEqualTo(34);
    }

    @Test
    void testPressureHookKeepsTheEmitCharge()
            throws Exception
    {
        long stateBytes = DataSize.of(1, MEGABYTE).toBytes();
        Page page = new Page(createLongSequenceBlock(0, 10));
        var producer = new AtomicReference<ExecutionContext>();
        var operator = V2DriverHarness.operator(1, context -> {
            producer.set(context);
            context.control().onMemoryPressure(context.stats(), () -> context.localMemoryContext().setBytes(0));
            return (_, output) -> {
                context.localMemoryContext().setBytes(stateBytes);
                return context.emitOwned(output, page);
            };
        });
        harness.submit(ImmutableList.of(new Page(1)), ImmutableList.of(operator), context -> _ -> {
            // Fits only once the hook drops the operator's state
            context.localMemoryContext().setBytes(harness.memoryPool().getMaxBytes() - stateBytes);
            context.waitForMemory();
            assertThat(producer.get().operatorMemory().usedBytesOpaque()).isEqualTo(page.getRetainedSizeInBytes());
            context.localMemoryContext().setBytes(0);
            return true;
        }).awaitSuccess();
        assertThat(producer.get().operatorMemory().usedBytesOpaque()).isZero();
    }

    @Test
    void testStableRegionUsesProducerReservation()
            throws Exception
    {
        Page page = new Page(createLongSequenceBlock(10, 15));
        long bytes = page.getRetainedSizeInBytes();
        var credit = SettableFuture.<Void>create();
        long visible = page.getRegion(1, 2).getSizeInBytes();
        try (var pressure = MemoryPressureFixture.leaving(harness.task(), bytes + 1)) {
            Operator region = (input, output) -> output.emitFinal(input.select(positionsRange(1, 2)));
            Operator forward = (input, output) -> output.emit(input);
            var running = harness.submit(context -> output -> {
                var active = context.localMemoryContext();
                active.setBytes(bytes);
                context.waitForMemory();
                try {
                    output.emitPage(page);
                }
                finally {
                    active.setBytes(0);
                }
            }, context -> input -> {
                Page result = input.stablePage();
                assertThat(result).isNotNull();
                assertThat(result.getPositionCount()).isEqualTo(2);
                assertThat(((LongArrayBlock) result.getBlock(0)).getRawValues())
                        .isSameAs(((LongArrayBlock) page.getBlock(0)).getRawValues());
                context.await(credit, OUTPUT);
                assertThat(BIGINT.getLong(result.getBlock(0), 1)).isEqualTo(12);
                return false;
            }, region, forward);
            running.assertBlocked(OUTPUT);
            assertThat(harness.memoryPool().getFreeBytes()).isOne();
            assertThat(running.driver().getMemoryUsage()).isEqualTo(bytes);
            credit.set(null);
            running.awaitSuccess();
            assertThat(running.driver().getV2Accounting().operators()).extracting(V2OperatorStats::inputDataSize)
                    .containsExactly(page.getSizeInBytes(), page.getSizeInBytes(), visible, visible);
        }
        finally {
            credit.set(null);
        }
    }

    @Test
    void testRecycledListCannotChangeLegacyOutput()
            throws Exception
    {
        int[] indices = {3, 1};
        List<Page> retained = new ArrayList<>();
        Operator select = (input, output) -> {
            output.emitFinal(input.select(positionsList(indices, 0, 2)));
            Arrays.fill(indices, -1);
            return false;
        };
        harness.submit(_ -> pages(new Page(createLongSequenceBlock(10, 15))), context -> input -> context.emitCopy(retained::add, input), select).awaitSuccess();
        assertThat(BIGINT.getLong(retained.getFirst().getBlock(0), 0)).isEqualTo(13);
        assertThat(BIGINT.getLong(retained.getFirst().getBlock(0), 1)).isEqualTo(11);
    }

    private static Function<ExecutionContext, Sink> retainingSink(Function<Batch, Batch> select, Consumer<Page> verify)
    {
        return BatchAssertions.retainingSink(select, verify, LIVE_BYTES, LIVE_BYTES + 1);
    }

    private static Function<ExecutionContext, Sink> retainingSink(Function<Batch, Batch> select, Consumer<Page> verify, long previous)
    {
        return BatchAssertions.retainingSink(select, verify, LIVE_BYTES, previous);
    }

    @Test
    void testStablePageStatsDeduplicated()
            throws Exception
    {
        Block values = createStringsBlock("alpha", "beta", "gamma");
        Page input = new Page(values);
        var stableDelivered = new AtomicReference<Page>();
        Source stableSource = output -> output.emitPage(input);
        Operator duplicate = (batch, output) -> output.emitFinal(batch.project(0, 0, 0));
        Sink capture = batch -> {
            stableDelivered.set(batch.stablePage());
            return true;
        };
        var stableRun = submit(stableSource, capture, duplicate);
        stableRun.awaitSuccess();
        assertThat(stableDelivered.get().getBlock(0)).isSameAs(values);
        assertThat(stableDelivered.get().getBlock(1)).isSameAs(values);
        assertThat(stableDelivered.get().getBlock(2)).isSameAs(values);
        assertThat(stableRun.driver().getV2Accounting().operators().get(1).outputDataSize()).isEqualTo(values.getSizeInBytes());
        assertThat(stableRun.driver().getV2Accounting().operators().get(2).inputDataSize()).isEqualTo(values.getSizeInBytes());
    }

    private TestingExchangeDriver submit(Source source, Sink sink, Operator... operators)
    {
        return harness.submit(_ -> source, _ -> sink, operators);
    }
}
