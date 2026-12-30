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
import io.airlift.units.DataSize;
import io.trino.connector.TestingColumnHandle;
import io.trino.execution.SplitRunner.BlockedReason;
import io.trino.execution.v2.MemoryPressureFixture.Charge;
import io.trino.execution.v2.MemoryPressureFixture.ChargeRecorder;
import io.trino.metadata.Split;
import io.trino.metadata.TestingFunctionResolution;
import io.trino.operator.DriverContext;
import io.trino.operator.FlatHashStrategyCompiler;
import io.trino.operator.NullSafeHashCompiler;
import io.trino.operator.TestingSourcePage;
import io.trino.operator.aggregation.TestingAggregationFunction;
import io.trino.spi.Page;
import io.trino.spi.block.Block;
import io.trino.spi.block.LongArrayBlock;
import io.trino.spi.block.RunLengthEncodedBlock;
import io.trino.spi.connector.ColumnHandle;
import io.trino.spi.connector.ConnectorPageSource;
import io.trino.spi.connector.DynamicFilter;
import io.trino.spi.connector.SourcePage;
import io.trino.spi.type.TypeOperators;
import io.trino.sql.planner.plan.PlanNodeId;
import io.trino.testing.TestingSplit;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import java.util.ArrayList;
import java.util.BitSet;
import java.util.List;
import java.util.Optional;
import java.util.OptionalInt;
import java.util.concurrent.CancellationException;

import static com.google.common.collect.ImmutableList.toImmutableList;
import static io.airlift.concurrent.MoreFutures.getDone;
import static io.airlift.slice.SizeOf.sizeOfIntArray;
import static io.airlift.units.DataSize.Unit.KILOBYTE;
import static io.airlift.units.DataSize.Unit.MEGABYTE;
import static io.trino.execution.SplitRunner.BlockedReason.MEMORY;
import static io.trino.execution.v2.TestingHashAggregation.hashAggregation;
import static io.trino.execution.v2.V2DriverHarness.sink;
import static io.trino.memory.context.AggregatedMemoryContext.newSimpleAggregatedMemoryContext;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.sql.analyzer.TypeDescriptorProvider.fromTypes;
import static io.trino.sql.planner.plan.AggregationNode.Step.PARTIAL;
import static io.trino.testing.TestingHandles.TEST_CATALOG_HANDLE;
import static io.trino.testing.TestingHandles.TEST_TABLE_HANDLE;
import static java.lang.Math.toIntExact;
import static java.util.Collections.nCopies;
import static java.util.Objects.requireNonNull;
import static java.util.stream.IntStream.range;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

final class TestV2GroupedSumGrowth
{
    private static final TypeOperators TYPES = new TypeOperators();
    private static final TestingAggregationFunction SUM = new TestingFunctionResolution().getAggregateFunction("sum", fromTypes(BIGINT));
    // The flat state rows of 32 sums, 288 bytes each, fill slabs of 1,024 rows. The warm page's 2,500 groups take three
    // slabs, and only the 3,073 groups after the second page need a fourth.
    private static final int ROWS = 3073;
    private static final int CANCEL_IDS_ROWS = ROWS + 16_384;
    private static final int WARM_GROUPS = 2500;
    // Too far apart for a dense table
    private static final long KEY_STRIDE = 40_000;
    private static final int CALLS = 32;
    private static final int COLUMNS = 1 + CALLS;
    private static final long IDS_STEP = sizeOfIntArray(CANCEL_IDS_ROWS) - sizeOfIntArray(ROWS);
    // Between the builder after the second page without growth (warm + REHASHED_STEP) and with it (warm + GROWTH_NET_STEP).
    // The flat builder warms at 960 KiB, below the per-field builder's more than 1 MiB, so the limit is warm + 256 KiB.
    private static final DataSize LIMIT = DataSize.of(1216, KILOBYTE);
    // Between REHASHED_STEP (64 KiB) and REHASH_STEP (192 KiB), so the rehash outgrows the pool and the rehashed builder
    // fits in it, unless its rows grow.
    private static final long HEADROOM = 163_840;
    private static final long GRANT = DataSize.of(2, MEGABYTE).toBytes();

    // Both inputs take the BIGINT hash from 4,096 to 8,192 slots on the
    // second page (+147,456 B temporary rehash, +73,728 B net hash growth),
    // quantized to 64 KiB steps above the warmed builder.
    private static final long REHASH_STEP = 196_608;
    // Once the rehash frees the old table, the builder with the group ids of the page is one step above the warm builder:
    // the warm builder measures 973,512 B, with the held group-id scratch, and the net hash growth takes it to 1,047,240 B,
    // between warm (983,040 B) and warm + 64 KiB.
    private static final long REHASHED_STEP = 65_536;
    // In GROWTH the fourth slab of flat state rows, 1,024 rows of 288 bytes, adds 294,928 B to the net hash growth.
    private static final long GROWTH_NET_STEP = 393_216;

    private enum Mode
    {
        OUTPUT,
        GROWTH,
        CANCEL_GROWTH,
        CANCEL_IDS,
    }

    @ParameterizedTest
    @EnumSource(Mode.class)
    void testBorrowedScan(Mode mode)
    {
        try (var harness = V2DriverHarness.create();
                var pressure = MemoryPressureFixture.on(harness.task())) {
            Probe probe = new Probe(harness.newDriver(), pressure, mode);
            try (var scan = scan(probe.inputs);
                    var output = sink(2, _ -> probe::output)) {
                Runnable run = () -> Driver.run(
                        probe.driver,
                        probe,
                        scan,
                        ImmutableList.of(aggregation()),
                        output,
                        Optional.of(new Split(TEST_CATALOG_HANDLE, TestingSplit.createLocalSplit())),
                        () -> {});
                if (mode == Mode.CANCEL_GROWTH || mode == Mode.CANCEL_IDS) {
                    assertThatThrownBy(run::run)
                            .isInstanceOf(CancellationException.class)
                            .satisfies(failure -> assertThat(failure.getSuppressed()).isEmpty());
                }
                else {
                    run.run();
                }
                probe.verify();
            }
        }
    }

    private static EndpointFactory<Source> scan(Inputs inputs)
    {
        List<ColumnHandle> columns = range(0, COLUMNS + 1)
                .mapToObj(channel -> (ColumnHandle) new TestingColumnHandle("c" + channel))
                .collect(toImmutableList());
        return TableScanBatchSource.createOperatorFactory(
                0,
                new PlanNodeId("scan"),
                (_, _) -> (_, _, _, _, _, _, _) -> inputs,
                TEST_TABLE_HANDLE,
                Optional.empty(),
                columns,
                nCopies(columns.size(), BIGINT),
                DynamicFilter.EMPTY,
                newSimpleAggregatedMemoryContext());
    }

    private static OperatorFactory aggregation()
    {
        return hashAggregation(
                1,
                new PlanNodeId("sum"),
                ImmutableList.of(BIGINT),
                ImmutableList.of(0),
                PARTIAL,
                range(1, COLUMNS)
                        .mapToObj(channel -> SUM.createAggregatorFactory(PARTIAL, ImmutableList.of(channel), OptionalInt.empty()))
                        .collect(toImmutableList()),
                WARM_GROUPS,
                LIMIT,
                new FlatHashStrategyCompiler(TYPES, new NullSafeHashCompiler(TYPES)));
    }

    private static final class Inputs
            implements ConnectorPageSource
    {
        private final int groups;
        private final int secondPageRows;
        private int pages;
        private int loads;
        private long bytes;
        private long retained;
        private boolean closed;

        private Inputs(int groups, int secondPageRows)
        {
            this.groups = groups;
            this.secondPageRows = secondPageRows;
        }

        @Override
        public SourcePage getNextSourcePage()
        {
            int page = ++pages;
            int rows = page == 1 ? ROWS : secondPageRows;
            // The last column must stay unloaded. The scan charges each
            // decoded block before the consumer sees it.
            Block[] decoded = new Block[COLUMNS + 1];
            return new TestingSourcePage(rows, decoded)
            {
                @Override
                public Block getBlock(int channel)
                {
                    assertThat(closed).isFalse();
                    assertThat(pages).isEqualTo(page);
                    assertThat(channel).isLessThan(COLUMNS);
                    assertThat(wasLoaded(channel)).isFalse();
                    if (channel == 0) {
                        // Between the matched runs only the last key differs.
                        int count = page == 1 ? WARM_GROUPS : groups;
                        decoded[channel] = new LongArrayBlock(rows, Optional.empty(), range(0, rows).mapToLong(row -> row % count * KEY_STRIDE).toArray());
                    }
                    else if (page == 2 && channel == CALLS) {
                        // Even the SUM selecting no input must grow its state.
                        decoded[channel] = RunLengthEncodedBlock.create(BIGINT, null, rows);
                    }
                    else {
                        long value = page == 1 ? channel : channel + 1000;
                        decoded[channel] = RunLengthEncodedBlock.create(BIGINT, value, rows);
                    }
                    loads++;
                    bytes += decoded[channel].getSizeInBytes();
                    retained = getRetainedSizeInBytes();
                    return super.getBlock(channel);
                }
            };
        }

        @Override
        public boolean isFinished()
        {
            return pages == 2 || closed;
        }

        @Override
        public long getCompletedBytes()
        {
            return bytes;
        }

        @Override
        public long getReadTimeNanos()
        {
            return 0;
        }

        @Override
        public void close()
        {
            assertThat(closed).isFalse();
            closed = true;
        }
    }

    private static final class Probe
            implements DriverControl
    {
        private final DriverContext driver;
        private final MemoryPressureFixture pressure;
        private final Mode mode;
        private final Inputs inputs;
        private final List<String> awaits = new ArrayList<>();
        private final List<Long> flushBytes = new ArrayList<>();
        private ChargeRecorder recorder;
        private long warm;
        private long outputBytes;
        private int waits;
        private boolean releasedBeforeClose;

        private Probe(DriverContext driver, MemoryPressureFixture pressure, Mode mode)
        {
            this.driver = driver;
            this.pressure = pressure;
            this.mode = mode;
            inputs = new Inputs(mode == Mode.OUTPUT ? ROWS - 1 : ROWS, mode == Mode.CANCEL_IDS ? CANCEL_IDS_ROWS : ROWS);
        }

        @Override
        public void checkpoint()
        {
            // The driver checkpoints after the last successful flush, before
            // destroying the operator contexts. Cleanup must not hide a leak.
            if (outputBytes > 0 && aggregateBytes() == 0) {
                releasedBeforeClose = true;
            }
        }

        @Override
        public void observe(ListenableFuture<?> future)
        {
            throw new AssertionError("Unexpected observation");
        }

        @Override
        public void await(ListenableFuture<?> future, BlockedReason reason)
        {
            if (warm == 0) {
                getDone(future);
                if (inputs.loads == 2 * COLUMNS) {
                    // Apply pressure after the scan charges the last argument
                    // and before the second page reserves its group ids.
                    assertThat(reason).isEqualTo(MEMORY);
                    long scanCharged = roundUp64KiB(inputs.retained);
                    assertThat(scanBytes()).isPositive().isEqualTo(scanCharged);
                    warm = aggregateBytes();
                    assertThat(warm).isPositive().isLessThan(LIMIT.toBytes());
                    assertThat(pressure.pool().getReservedBytes()).isEqualTo(warm + scanCharged);
                    long headroom = mode == Mode.CANCEL_IDS ? IDS_STEP - 1 : HEADROOM;
                    getDone(pressure.leave(headroom));
                    recorder = pressure.record(aggregation(), HashAggregationOperator.class, warm)
                            .onCharge((charge, current) -> {
                                if (charge.method().equals("update")) {
                                    // the rehash, and in GROWTH the rows of the fourth slab, are charged before they are allocated
                                    assertThat(current.getFreeBytes()).isEqualTo(HEADROOM - charge.after()).isNegative();
                                }
                            });
                    pressure.onReserve(current -> {
                        if (current.getReservedBytes() - pressure.held() - scanBytes() != aggregateBytes()) {
                            caller();
                        }
                    });
                }
                return;
            }

            assertThat(reason).isEqualTo(MEMORY);
            String method = caller().getMethodName();
            awaits.add(method);
            assertThat(aggregation().operatorMemory().primarySlotBytesOpaque()).isZero();
            long state = aggregateBytes();
            assertThat(scanBytes()).isEqualTo(inputs.closed ? 0 : roundUp64KiB(inputs.retained));
            assertThat(driver.getMemoryUsage()).isEqualTo(scanBytes() + state);
            assertThat(pressure.pool().getReservedBytes()).isEqualTo(driver.getMemoryUsage() + pressure.held());
            if (method.equals("process")) {
                assertThat(inputs.closed).isFalse();
                assertThat(state).isEqualTo(warm + expectedNetStep());
                assertThat(future.isDone()).isEqualTo(mode == Mode.OUTPUT);
                if (mode == Mode.OUTPUT) {
                    assertThat(state).isLessThanOrEqualTo(LIMIT.toBytes());
                }
            }

            if (method.equals("flush")) {
                assertThat(future.isDone()).isTrue();
                flushBytes.add(state);
            }

            if (!future.isDone()) {
                waits++;
                assertThat(waits).isOne();
                assertThat(outputBytes).isZero();
                assertThat(pressure.pool().getFreeBytes()).isNegative();
                switch (mode) {
                    case CANCEL_IDS -> {
                        assertThat(method).isEqualTo("accumulate");
                        assertThat(inputs.closed).isFalse();
                        assertThat(pressure.pool().getFreeBytes()).isEqualTo(-1);
                        assertThat(state).isEqualTo(warm + IDS_STEP);
                    }
                    case GROWTH, CANCEL_GROWTH -> {
                        assertThat(method).isEqualTo("process");
                        assertThat(state).isGreaterThan(LIMIT.toBytes());
                        assertThat(pressure.pool().getFreeBytes()).isEqualTo(HEADROOM - GROWTH_NET_STEP);
                    }
                    case OUTPUT -> throw new AssertionError("The last page fits without external relief");
                }
                if (mode == Mode.CANCEL_IDS || mode == Mode.CANCEL_GROWTH) {
                    throw new CancellationException();
                }
                // Only the pre-flush growth case gets external relief.
                pressure.relieveBy(GRANT);
            }
            getDone(future);
        }

        private long expectedNetStep()
        {
            // Without growth the builder stays at warm + REHASHED_STEP after the page, because the page allocates nothing
            // that outlives the rehash: its group ids fit the scratch held since the warm page, the flat state rows keep
            // their three slabs, and the fused update keeps no per-position state.
            return rowsGrow() ? GROWTH_NET_STEP : REHASHED_STEP;
        }

        private boolean rowsGrow()
        {
            return inputs.groups == ROWS;
        }

        private long scanBytes()
        {
            return driver.getV2Accounting().operators().getFirst().operatorMemory().usedBytesOpaque();
        }

        private V2OperatorStats aggregation()
        {
            return driver.getV2Accounting().operators().get(1);
        }

        private long aggregateBytes()
        {
            return aggregation().operatorMemory().usedBytesOpaque();
        }

        private static StackWalker.StackFrame caller()
        {
            return StackWalker.getInstance().walk(frames -> frames
                    .filter(frame -> frame.getClassName().equals(HashAggregationOperator.class.getName()))
                    .findFirst()
                    .orElseThrow());
        }

        private boolean output(Batch batch)
        {
            Page page = requireNonNull(batch.stablePage());
            assertThat(outputBytes).isZero();
            assertThat(inputs.closed).isEqualTo(mode == Mode.OUTPUT);
            outputBytes = page.getRetainedSizeInBytes();
            long outputCharged = roundUp64KiB(outputBytes);
            long scanCharged = roundUp64KiB(inputs.retained);
            // Releasing the held group-id scratch (12,312 B) on flush leaves either builder in its 64 KiB step.
            // The hash releases its slots (98,304 B) before the first output page, which is one step less for OUTPUT and two for GROWTH.
            long flushStart = mode == Mode.OUTPUT ? warm + REHASHED_STEP - 65_536 : warm + GROWTH_NET_STEP - 131_072;
            assertThat(flushBytes).containsExactly(flushStart, outputCharged);
            assertThat(aggregateBytes()).isEqualTo(outputCharged);
            assertThat(scanBytes()).isEqualTo(inputs.closed ? 0 : scanCharged);
            long grant = mode == Mode.GROWTH ? GRANT : 0;
            assertThat(pressure.pool().getFreeBytes()).isEqualTo(HEADROOM + grant + warm + scanCharged - scanBytes() - outputCharged);
            assertThat(page.getChannelCount()).isEqualTo(COLUMNS);
            assertThat(page.getPositionCount()).isEqualTo(inputs.groups);
            BitSet seen = new BitSet();
            for (int row = 0; row < page.getPositionCount(); row++) {
                assertThat(page.getBlock(0).isNull(row)).isFalse();
                long value = BIGINT.getLong(page.getBlock(0), row);
                assertThat(value % KEY_STRIDE).isZero();
                int key = toIntExact(value / KEY_STRIDE);
                assertThat(key).isBetween(0, inputs.groups - 1);
                assertThat(seen.get(key)).isFalse();
                seen.set(key);
                // The first 573 keys (ROWS - WARM_GROUPS) occur twice on the warm page.
                // Only the 3,072-group control repeats key 0 on the next page.
                int first = key < WARM_GROUPS ? 1 : 0;
                if (key < ROWS - WARM_GROUPS) {
                    first++;
                }
                int second = key == 0 && inputs.groups < ROWS ? 2 : 1;
                for (int channel = 1; channel < COLUMNS; channel++) {
                    Block block = page.getBlock(channel);
                    if (channel == CALLS && first == 0) {
                        assertThat(block.isNull(row)).isTrue();
                        continue;
                    }
                    long sum = (long) first * channel;
                    if (channel != CALLS) {
                        sum += (long) second * (1000 + channel);
                    }
                    assertThat(BIGINT.getObjectValue(block, row)).isEqualTo(sum);
                }
            }
            return true;
        }

        private void verify()
        {
            assertThat(inputs.closed).isTrue();
            assertThat(inputs.pages).isEqualTo(2);
            assertThat(inputs.loads).isEqualTo(2 * COLUMNS);
            var scan = driver.getOperatorStats().getFirst();
            assertThat(scan.getOperatorType()).isEqualTo(TableScanBatchSource.class.getSimpleName());
            long totalRows = (long) ROWS + inputs.secondPageRows;
            assertThat(scan.getPhysicalInputPositions()).isEqualTo(totalRows);
            assertThat(scan.getPhysicalInputDataSize().toBytes()).isEqualTo(inputs.bytes);
            var partial = aggregation().toOperatorStats();
            assertThat(partial.getOperatorType()).isEqualTo(HashAggregationOperator.class.getSimpleName());
            assertThat(partial.getInputPositions()).isEqualTo(totalRows);
            assertThat(partial.getInputDataSize().toBytes()).isEqualTo(inputs.bytes);
            assertThat(partial.getOutputPositions()).isEqualTo(mode == Mode.CANCEL_GROWTH || mode == Mode.CANCEL_IDS ? 0 : inputs.groups);
            assertThat(waits).isEqualTo(mode == Mode.OUTPUT ? 0 : 1);

            List<Charge> expected = new ArrayList<>();
            if (mode == Mode.CANCEL_IDS) {
                expected.add(new Charge("accumulate", 0, IDS_STEP));
            }
            else {
                // Same-size batches reuse the held group-id scratch with zero accumulate reserve.
                expected.add(new Charge("update", 0, REHASH_STEP));
                if (rowsGrow()) {
                    // The old hash arrays have gone. The rows report their fourth slab before they allocate it.
                    expected.add(new Charge("update", REHASHED_STEP, GROWTH_NET_STEP));
                }
                // Without growth nothing outlives the rehash, so measuring the builder after the page charges nothing.
            }
            switch (mode) {
                case CANCEL_IDS -> assertThat(awaits).containsExactly("accumulate");
                case CANCEL_GROWTH -> assertThat(awaits).containsExactly("accumulate", "process");
                case GROWTH, OUTPUT -> {
                    assertThat(awaits).containsExactly("accumulate", "process", "flush", "flush");
                    assertThat(outputBytes).isPositive();
                    assertThat(releasedBeforeClose).isTrue();
                }
            }
            if (mode == Mode.CANCEL_GROWTH || mode == Mode.CANCEL_IDS) {
                assertThat(outputBytes).isZero();
                assertThat(flushBytes).isEmpty();
            }
            if (mode == Mode.OUTPUT) {
                // Without the fourth slab, the flat rows and the hash, once it released its slots, are charged one
                // step below the output page, so replacing the builder with its page charges that step.
                expected.add(new Charge("flush", 0, 65_536));
            }
            // In GROWTH, replacing the larger builder with its page only frees memory.
            assertThat(recorder.charges()).containsExactlyElementsOf(expected);
            assertThat(driver.getMemoryUsage()).isZero();
            pressure.assertOnlyPressureReserved();
        }
    }

    private static long roundUp64KiB(long bytes)
    {
        return bytes == 0 ? 0 : ((bytes + 65_535L) & ~65_535L);
    }
}
