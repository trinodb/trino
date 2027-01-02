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

import io.trino.execution.TaskId;
import io.trino.spi.Page;
import io.trino.spi.TrinoException;
import io.trino.spi.block.LongArrayBlock;
import io.trino.sql.planner.plan.PlanNodeId;

import java.util.Optional;
import java.util.concurrent.atomic.AtomicLong;

import static com.google.common.base.Preconditions.checkState;
import static com.google.common.base.Verify.verify;
import static io.trino.spi.StandardErrorCode.NOT_SUPPORTED;
import static java.lang.String.format;
import static java.util.Objects.requireNonNull;

/**
 * Appends a task-, stage-, and driver-unique BIGINT row ID column using the exact stock bit layout:
 * {@code (stageId << 54) | (partitionId << 40) | rowId}. All operators in a task draw disjoint row-ID
 * ranges from a single shared pool.
 */
public final class AssignUniqueIdOperator
        implements Operator
{
    static final long ROW_IDS_PER_REQUEST = 1L << 20L;
    static final long MAX_ROW_ID = 1L << 40L;
    private static final int MAX_PARTITION_ID = 1 << 14;
    private static final int MAX_STAGE_ID = 1 << 10;

    public static OperatorFactory createOperatorFactory(int operatorId, PlanNodeId planNodeId, AtomicLong valuePool)
    {
        requireNonNull(valuePool, "valuePool is null");
        return new OperatorFactory(
                operatorId,
                planNodeId,
                AssignUniqueIdOperator.class.getSimpleName(),
                context -> new AssignUniqueIdOperator(context, valuePool));
    }

    private final AtomicLong rowIdPool;
    private final long uniqueValueMask;
    private final OperatorMemory memory;
    private final ReusableLongColumn ids;

    private long rowIdCounter;
    private long maxRowIdCounterValue;

    private AssignUniqueIdOperator(ExecutionContext context, AtomicLong rowIdPool)
    {
        requireNonNull(context, "context is null");
        this.rowIdPool = requireNonNull(rowIdPool, "rowIdPool is null");
        TaskId taskId = context.taskId();
        // Larger ids would overflow into the bits of another stage or partition and repeat its ids
        if (taskId.stageId().id() >= MAX_STAGE_ID) {
            throw new TrinoException(NOT_SUPPORTED, format("Stage id %s exceeds the largest stage id %s supported for unique row ids", taskId.stageId().id(), MAX_STAGE_ID - 1));
        }
        if (taskId.partitionId() >= MAX_PARTITION_ID) {
            throw new TrinoException(NOT_SUPPORTED, format("Task partition id %s exceeds the largest task partition id %s supported for unique row ids", taskId.partitionId(), MAX_PARTITION_ID - 1));
        }
        uniqueValueMask = (((long) taskId.stageId().id()) << 54) | (((long) taskId.partitionId()) << 40);
        memory = OperatorMemory.create(context);
        ids = new ReusableLongColumn(memory, "AssignUniqueId");
        requestValues();
    }

    @Override
    public boolean process(Batch input, OperatorOutput output)
    {
        int rows = input.positionCount();
        if (rows == 0) {
            return true;
        }

        // Preserve the stable-page handoff without copying or charging input
        // blocks. Its consumer may keep the appended column after return.
        Page stable = input.stablePage();
        boolean reuse = false;
        try {
            long[] values = ids.acquire(rows, stable != null, input.channelCount());
            for (int position = 0; position < rows; position++) {
                if (rowIdCounter >= maxRowIdCounterValue) {
                    requestValues();
                }
                long rowId = rowIdCounter++;
                verify((rowId & uniqueValueMask) == 0, "RowId and uniqueValue mask overlaps");
                values[position] = uniqueValueMask | rowId;
            }
            var block = new LongArrayBlock(rows, Optional.empty(), values);
            if (stable != null) {
                return output.emitPage(stable.appendColumn(block));
            }
            reuse = output.emitFinal(input.append(Batch.Column.fixed(block)));
            return reuse;
        }
        finally {
            ids.release(reuse);
        }
    }

    @Override
    public void finish(OperatorOutput output)
    {
        ids.discard();
    }

    private void requestValues()
    {
        rowIdCounter = rowIdPool.getAndAdd(ROW_IDS_PER_REQUEST);
        maxRowIdCounterValue = Math.min(rowIdCounter + ROW_IDS_PER_REQUEST, MAX_ROW_ID);
        checkState(rowIdCounter < MAX_ROW_ID, "Unique row id exceeds a limit: %s", MAX_ROW_ID);
    }

    @Override
    public void close()
    {
        ids.close();
        memory.close();
    }
}
