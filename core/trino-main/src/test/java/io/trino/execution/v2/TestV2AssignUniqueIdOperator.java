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
import io.airlift.units.DataSize;
import io.trino.execution.StageId;
import io.trino.execution.TaskId;
import io.trino.execution.TaskStateMachine;
import io.trino.execution.executor.scheduler.FairScheduler;
import io.trino.operator.TaskContext;
import io.trino.spi.Page;
import io.trino.spi.QueryId;
import io.trino.spi.block.Block;
import io.trino.spi.block.LongArrayBlock;
import io.trino.sql.planner.plan.PlanNodeId;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;

import static com.google.common.util.concurrent.MoreExecutors.directExecutor;
import static io.airlift.concurrent.Threads.daemonThreadsNamed;
import static io.airlift.units.DataSize.Unit.MEGABYTE;
import static io.trino.RowPagesBuilder.rowPagesBuilder;
import static io.trino.SessionTestUtils.TEST_SESSION;
import static io.trino.block.BlockAssertions.createEmptyLongsBlock;
import static io.trino.block.BlockAssertions.createLongsBlock;
import static io.trino.execution.v2.AssignUniqueIdOperator.MAX_ROW_ID;
import static io.trino.execution.v2.AssignUniqueIdOperator.ROW_IDS_PER_REQUEST;
import static io.trino.execution.v2.TestingBatches.batchOf;
import static io.trino.execution.v2.TestingBatches.collectPages;
import static io.trino.execution.v2.V2DriverHarness.v2TaskContext;
import static io.trino.spi.StandardErrorCode.NOT_SUPPORTED;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.testing.assertions.TrinoExceptionAssert.assertThatTrinoException;
import static java.util.concurrent.Executors.newSingleThreadScheduledExecutor;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

@Timeout(30)
final class TestV2AssignUniqueIdOperator
{
    private static final PlanNodeId FIRST = new PlanNodeId("unique-1");
    private static final PlanNodeId SECOND = new PlanNodeId("unique-2");

    private final FairScheduler scheduler = FairScheduler.newInstance(1);
    private final ScheduledExecutorService executor = newSingleThreadScheduledExecutor(daemonThreadsNamed("test-v2-assign-unique-id-%s"));
    private int nextPipeline;

    @AfterEach
    void tearDown()
    {
        scheduler.close();
        executor.shutdownNow();
    }

    @Test
    void testUniqueIdsAcrossDriversNodesTasksAndStages()
            throws Exception
    {
        List<Page> input = rowPagesBuilder(BIGINT)
                .addSequencePage(50, 0)
                .addSequencePage(50, 50)
                .build();

        // Exact stock bit layout: (stageId << 54) | (partitionId << 40) | rowId.
        // Multiple drivers and two AssignUniqueId nodes in one task share a single pool.
        Set<Long> allIds = new HashSet<>();
        // 1023 and 16383 are the largest ids that fit.
        for (int stageId : ImmutableList.of(1, 1023)) {
            for (int partitionId : ImmutableList.of(0, 16383)) {
                TaskContext task = taskContext(stageId, partitionId);
                AtomicLong sharedPool = new AtomicLong();
                OperatorFactory firstNode = AssignUniqueIdOperator.createOperatorFactory(1, FIRST, sharedPool);
                OperatorFactory secondNode = AssignUniqueIdOperator.createOperatorFactory(2, SECOND, sharedPool);

                long expectedMask = (((long) stageId) << 54) | (((long) partitionId) << 40);
                // Two drivers on firstNode plus one driver on secondNode (q21 two-node-per-task shape).
                for (OperatorFactory factory : ImmutableList.of(firstNode, firstNode, secondNode)) {
                    List<Page> output = run(task, input, factory);
                    int count = 0;
                    for (Page page : output) {
                        assertThat(page.getChannelCount()).isEqualTo(2);
                        Block idBlock = page.getBlock(1);
                        for (int position = 0; position < page.getPositionCount(); position++) {
                            long id = BIGINT.getLong(idBlock, position);
                            assertThat(id & ~((1L << 40) - 1)).isEqualTo(expectedMask);
                            assertThat(allIds.add(id)).isTrue();
                            count++;
                        }
                    }
                    assertThat(count).isEqualTo(100);
                }
                assertThat(task.getMemoryReservation().toBytes()).isZero();
                assertThat(task.getQueryContext().getMemoryPool().getReservedBytes()).isZero();
            }
        }
        assertThat(allIds).hasSize(2 * 2 * 3 * 100);
    }

    @Test
    void testPoolRolloverAndExhaustion()
            throws Exception
    {
        TaskContext task = taskContext(1, 0);
        // Two drivers sharing a pool near ROW_IDS_PER_REQUEST receive disjoint ranges across the boundary.
        AtomicLong rolloverPool = new AtomicLong(ROW_IDS_PER_REQUEST - 5);
        OperatorFactory rolloverFactory = AssignUniqueIdOperator.createOperatorFactory(1, FIRST, rolloverPool);
        AtomicLong nearLimitPool = new AtomicLong(MAX_ROW_ID - 3);
        OperatorFactory nearLimitFactory = AssignUniqueIdOperator.createOperatorFactory(1, FIRST, nearLimitPool);
        List<Page> exactFit = run(task, ImmutableList.of(new Page(createLongsBlock(1, 2, 3))), nearLimitFactory);
        Block idBlock = exactFit.getFirst().getBlock(1);
        long mask = 1L << 54;
        assertThat(BIGINT.getLong(idBlock, 0)).isEqualTo(mask | (MAX_ROW_ID - 3));
        assertThat(BIGINT.getLong(idBlock, 1)).isEqualTo(mask | (MAX_ROW_ID - 2));
        assertThat(BIGINT.getLong(idBlock, 2)).isEqualTo(mask | (MAX_ROW_ID - 1));

        // Requesting one more row past MAX_ROW_ID raises stock's IllegalStateException.
        AtomicLong overflowPool = new AtomicLong(MAX_ROW_ID - 2);
        OperatorFactory overflowFactory = AssignUniqueIdOperator.createOperatorFactory(1, FIRST, overflowPool);
        assertThatThrownBy(() -> run(task, ImmutableList.of(new Page(createLongsBlock(1, 2, 3))), overflowFactory))
                .hasCauseInstanceOf(IllegalStateException.class)
                .hasRootCauseMessage("Unique row id exceeds a limit: " + MAX_ROW_ID);

        // Two drivers using rolloverPool get disjoint ranges across the boundary.
        Set<Long> rolloverIds = new HashSet<>();
        for (int driver = 0; driver < 2; driver++) {
            for (Page page : run(task, ImmutableList.of(new Page(createLongsBlock(10, 20))), rolloverFactory)) {
                for (int position = 0; position < page.getPositionCount(); position++) {
                    assertThat(rolloverIds.add(BIGINT.getLong(page.getBlock(1), position))).isTrue();
                }
            }
        }
        assertThat(rolloverIds).hasSize(4);
        assertThat(task.getMemoryReservation().toBytes()).isZero();
        assertThat(task.getQueryContext().getMemoryPool().getReservedBytes()).isZero();
    }

    @Test
    void testIdsOutsideLayoutFail()
    {
        // A stage or partition id too large for its bits would repeat the ids of another task
        List<Page> input = ImmutableList.of(new Page(createLongsBlock(1)));
        OperatorFactory factory = AssignUniqueIdOperator.createOperatorFactory(1, FIRST, new AtomicLong());
        assertThatThrownBy(() -> run(taskContext(1024, 0), input, factory))
                .cause()
                .satisfies(cause -> assertThatTrinoException(cause)
                        .hasErrorCode(NOT_SUPPORTED)
                        .hasMessage("Stage id 1024 exceeds the largest stage id 1023 supported for unique row ids"));
        assertThatThrownBy(() -> run(taskContext(0, 16384), input, factory))
                .cause()
                .satisfies(cause -> assertThatTrinoException(cause)
                        .hasErrorCode(NOT_SUPPORTED)
                        .hasMessage("Task partition id 16384 exceeds the largest task partition id 16383 supported for unique row ids"));
    }

    @Test
    void testEmptyPagesPassThroughAndEarlyStop()
            throws Exception
    {
        TaskContext task = taskContext(2, 1);
        AtomicLong pool = new AtomicLong();
        OperatorFactory factory = AssignUniqueIdOperator.createOperatorFactory(1, FIRST, pool);

        Block inputBlock = createLongsBlock(10, 20, 30);
        Page empty = new Page(createEmptyLongsBlock());
        List<Page> output = run(task, ImmutableList.of(empty, new Page(inputBlock), empty), factory);
        assertThat(output).hasSize(1);
        assertThat(output.getFirst().getPositionCount()).isEqualTo(3);
        assertThat(output.getFirst().getBlock(0)).isSameAs(inputBlock);

        // Early stop after first page releases all memory cleanly.
        List<Page> stopped = new ArrayList<>();
        var source = ValuesSource.createOperatorFactory(0, FIRST, ImmutableList.of(
                new Page(createLongsBlock(1, 2)),
                new Page(createLongsBlock(3, 4))));
        var sink = new EndpointFactory<Sink>(2, FIRST, "stop-after-one", _ -> batch -> {
            collectPages(stopped).emit(batch);
            return false;
        });
        var driver = task.addPipelineContext(nextPipeline++, true, true, false).addDriverContext();
        TestingExchangeDriver.submit(scheduler, driver, source, ImmutableList.of(factory), sink, () -> {}).awaitSuccess();
        assertThat(stopped).hasSize(1);
        assertThat(task.getMemoryReservation().toBytes()).isZero();
        assertThat(task.getQueryContext().getMemoryPool().getReservedBytes()).isZero();
    }

    @Test
    void testBorrowedBatchesKeepPayloadUnloaded()
            throws Exception
    {
        TaskContext task = taskContext(1, 2);
        OperatorFactory factory = AssignUniqueIdOperator.createOperatorFactory(1, FIRST, new AtomicLong());
        Batch.Column unused = _ -> {
            throw new AssertionError("Unexpected payload load");
        };
        Source input = output -> {
            assertThat(output.emitFinal(batchOf(4, unused))).isTrue();
            assertThat(output.emitFinal(batchOf(3, unused))).isTrue();
        };
        // The ids are borrowed for the call, so a batch consumer copies what it keeps
        var backing = new AtomicReference<long[]>();
        List<Long> ids = new ArrayList<>();
        Sink sink = batch -> {
            Block block = batch.block(1);
            long[] values = ((LongArrayBlock) block).getRawValues();
            if (backing.get() == null) {
                backing.set(values);
            }
            assertThat(values).isSameAs(backing.get());
            for (int position = 0; position < block.getPositionCount(); position++) {
                ids.add(BIGINT.getLong(block, position));
            }
            return true;
        };
        var source = new EndpointFactory<Source>(0, FIRST, "input", _ -> input);
        var collect = new EndpointFactory<Sink>(2, FIRST, "collect", _ -> sink);
        var driver = task.addPipelineContext(nextPipeline++, true, true, false).addDriverContext();
        TestingExchangeDriver.submit(scheduler, driver, source, ImmutableList.of(factory), collect, () -> {}).awaitSuccess();

        long mask = (1L << 54) | (2L << 40);
        assertThat(ids).containsExactly(mask, mask | 1, mask | 2, mask | 3, mask | 4, mask | 5, mask | 6);
        assertThat(task.getMemoryReservation().toBytes()).isZero();
        assertThat(task.getQueryContext().getMemoryPool().getReservedBytes()).isZero();
    }

    private TaskContext taskContext(int stageId, int partitionId)
    {
        return v2TaskContext(
                directExecutor(),
                executor,
                TEST_SESSION,
                new TaskStateMachine(new TaskId(new StageId(new QueryId("test_query"), stageId), partitionId, 0), directExecutor()),
                DataSize.of(256, MEGABYTE),
                DataSize.of(8, MEGABYTE));
    }

    private List<Page> run(TaskContext task, List<Page> input, OperatorFactory operator)
            throws Exception
    {
        List<Page> output = new ArrayList<>();
        var source = ValuesSource.createOperatorFactory(0, FIRST, input);
        var sink = new EndpointFactory<Sink>(operator.operatorId() + 1, FIRST, "collect", _ -> collectPages(output));
        var driver = task.addPipelineContext(nextPipeline++, true, true, false).addDriverContext();
        TestingExchangeDriver.submit(scheduler, driver, source, ImmutableList.of(operator), sink, () -> {}).awaitSuccess();
        return output;
    }
}
