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
import com.google.common.util.concurrent.SettableFuture;
import io.airlift.units.DataSize;
import io.trino.operator.GroupIdOperator.GroupIdOperatorFactory;
import io.trino.spi.Page;
import io.trino.spi.block.RunLengthEncodedBlock;
import io.trino.spi.type.Type;
import io.trino.sql.planner.plan.PlanNodeId;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

import static io.airlift.units.DataSize.Unit.MEGABYTE;
import static io.trino.block.BlockAssertions.createLongsBlock;
import static io.trino.block.BlockAssertions.createStringsBlock;
import static io.trino.execution.SplitRunner.BlockedReason.MEMORY;
import static io.trino.execution.SplitRunner.BlockedReason.OUTPUT;
import static io.trino.execution.v2.TestingBatches.copy;
import static io.trino.execution.v2.TestingBatches.withAcquired;
import static io.trino.execution.v2.V2DriverHarness.sink;
import static io.trino.execution.v2.V2DriverHarness.source;
import static io.trino.operator.OperatorAssertion.toPages;
import static io.trino.operator.PageAssertions.assertPageEquals;
import static io.trino.operator.project.SelectedPositions.positionsList;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.VarcharType.VARCHAR;
import static java.util.Objects.requireNonNull;
import static org.assertj.core.api.Assertions.assertThat;

@Timeout(30)
final class TestV2GroupIdOperator
{
    private static final PlanNodeId ID = new PlanNodeId("groups");
    private static final List<Type> TYPES = ImmutableList.of(VARCHAR, BIGINT, BIGINT, BIGINT, BIGINT);
    // The first input is both a grouping key and an argument. Only the argument survives the empty set.
    private static final List<Map<Integer, Integer>> SETS = ImmutableList.of(
            ImmutableMap.of(0, 1, 1, 0, 2, 2, 3, 0),
            ImmutableMap.of(0, 1, 2, 2, 3, 0),
            ImmutableMap.of(3, 0));
    private static final Page INPUT = new Page(createLongsBlock(10L, null, 30L), createStringsBlock("a", "b", null), createLongsBlock(100, 200, 300));

    private final V2DriverHarness harness = V2DriverHarness.create(DataSize.of(8, MEGABYTE));

    @AfterEach
    void tearDown()
    {
        harness.close();
    }

    /**
     * Every grouping set reads the same borrowed rows, so a consumer may narrow
     * the reader only once the last set is delivered. Only the generated null
     * and group id columns are charged, and only while they are delivered.
     */
    @Test
    void testBorrowedInput()
            throws Exception
    {
        var narrowings = new AtomicInteger();
        Source input = output -> assertThat(output.emitFinal(Batch.source(INPUT.getPositionCount(), INPUT.getChannelCount(), _ -> {
            narrowings.incrementAndGet();
            return false;
        }, INPUT::getBlock))).isTrue();
        var delivered = new ArrayList<Page>();
        var collectSink = sink(2, context -> batch -> {
            int set = delivered.size();
            assertThat(narrowings).hasValue(0);
            long generatedBytes = 0;
            for (int channel = 0; channel < TYPES.size(); channel++) {
                if (!SETS.get(set).containsKey(channel)) {
                    generatedBytes += batch.block(channel).getRetainedSizeInBytes();
                }
            }
            var operator = context.driverContext().getV2Accounting().operators().get(1);
            assertThat(operator.operatorMemory().usedBytesOpaque()).isEqualTo(generatedBytes);
            delivered.add(copy(batch));
            // A consumer that keeps one row narrows the reader when the delivery allows it
            return withAcquired(batch.select(positionsList(new int[] {0}, 0, 1)), _ -> true);
        });
        harness.submit(source(_ -> input), ImmutableList.of(GroupIdOperator.createOperatorFactory(1, ID, TYPES, SETS)), collectSink).awaitSuccess();

        assertThat(narrowings).hasValue(1);
        var expected = toPages(new GroupIdOperatorFactory(0, ID, TYPES, SETS), harness.newDriver(), ImmutableList.of(INPUT));
        assertThat(delivered).hasSameSizeAs(expected);
        for (int index = 0; index < expected.size(); index++) {
            assertPageEquals(TYPES, delivered.get(index), expected.get(index));
        }
    }

    enum Outcome
    {
        FINISH,
        STOP,
        FAILURE,
        CANCEL_MEMORY,
        CANCEL_OUTPUT,
    }

    @ParameterizedTest
    @EnumSource(Outcome.class)
    void testDeliveryBetweenSets(Outcome outcome)
            throws Exception
    {
        var pool = harness.memoryPool();
        var credit = SettableFuture.<Void>create();
        var delivered = new ArrayList<Page>();
        var finished = new AtomicBoolean();
        var bytesAtClose = new AtomicLong(-1);
        long inputBytes = INPUT.getRetainedSizeInBytes();
        try (var pressure = MemoryPressureFixture.on(harness.task())) {
            var run = harness.submit(ImmutableList.of(INPUT, INPUT), ImmutableList.of(GroupIdOperator.createOperatorFactory(1, ID, TYPES, SETS)), context -> new Sink()
            {
                @Override
                public boolean emit(Batch batch)
                {
                    Page page = requireNonNull(batch.stablePage());
                    delivered.add(page);
                    if (delivered.size() == 1) {
                        // The first set borrows every data block, including two references to input 0.
                        assertThat(pool.getReservedBytes()).isEqualTo(inputBytes + generatedBytes(page, 4));
                        // Leave just enough room for the first set. The second adds a null column.
                        assertThat(pressure.tryHold(pool.getFreeBytes() - 1)).isTrue();
                    }
                    if (delivered.size() == 2) {
                        context.await(credit, OUTPUT);
                        return outcome != Outcome.STOP;
                    }
                    if (delivered.size() == 3) {
                        assertThat(pool.getReservedBytes()).isEqualTo(inputBytes + generatedBytes(page, 0, 1, 2, 4));
                    }
                    return true;
                }

                @Override
                public void finish()
                {
                    finished.set(true);
                }

                @Override
                public void close()
                {
                    // The source has closed, but the operator context has not been destroyed yet.
                    bytesAtClose.set(pool.getReservedBytes() - pressure.held());
                }
            });
            run.assertBlocked(MEMORY);
            assertThat(delivered).hasSize(1);
            long secondBytes = run.emittingOperatorBytes(1);
            assertThat(run.localOperatorBytes(0)).isEqualTo(inputBytes);
            assertThat(pool.getReservedBytes()).isEqualTo(pressure.held() + inputBytes + secondBytes);
            if (outcome != Outcome.CANCEL_MEMORY) {
                assertThat(pressure.tryHold(0)).isTrue();
                run.assertBlocked(OUTPUT);
                assertThat(delivered).hasSize(2);
                Page second = delivered.getLast();
                assertThat(BIGINT.getLong(second.getBlock(4), 0)).isOne();
                assertThat(second.getBlock(3)).isSameAs(INPUT.getBlock(0));
                assertThat(second.getBlock(1)).isInstanceOf(RunLengthEncodedBlock.class);
                assertThat(secondBytes).isEqualTo(generatedBytes(second, 1, 4));
                assertThat(pool.getReservedBytes()).isEqualTo(inputBytes + secondBytes);
            }

            switch (outcome) {
                case FINISH, STOP -> {
                    credit.set(null);
                    run.awaitSuccess();
                }
                case FAILURE -> {
                    var failure = new IllegalStateException("delivery failed");
                    credit.setException(failure);
                    run.assertFailedWith(failure);
                }
                case CANCEL_MEMORY, CANCEL_OUTPUT -> run.cancel();
            }
            assertThat(finished.get()).isEqualTo(outcome == Outcome.FINISH);
            assertThat(delivered).hasSize(switch (outcome) {
                case FINISH -> 6;
                case CANCEL_MEMORY -> 1;
                case STOP, FAILURE, CANCEL_OUTPUT -> 2;
            });
            assertThat(run.driver().getOperatorStats().get(1).getInputPositions()).isEqualTo(outcome == Outcome.FINISH ? 6 : 3);
            assertThat(bytesAtClose.get()).isZero();
            assertThat(run.driver().getMemoryUsage()).isZero();
        }
    }

    private static long generatedBytes(Page page, int... channels)
    {
        long bytes = Page.getInstanceSizeInBytes(page.getChannelCount());
        for (int channel : channels) {
            bytes += page.getBlock(channel).getRetainedSizeInBytes();
        }
        return bytes;
    }
}
