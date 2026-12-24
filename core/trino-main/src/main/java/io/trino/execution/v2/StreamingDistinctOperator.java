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

import io.trino.spi.Page;
import io.trino.spi.block.Block;
import io.trino.spi.block.LongArrayBlockBuilder;
import io.trino.spi.block.RunLengthEncodedBlock;
import io.trino.sql.planner.plan.PlanNodeId;

import static com.google.common.base.Preconditions.checkArgument;
import static io.trino.operator.project.PageProcessor.MAX_BATCH_SIZE;
import static io.trino.spi.type.BigintType.BIGINT;
import static java.lang.Math.min;

/**
 * Emit one BIGINT key per contiguous group. The input must deliver all rows
 * for a key consecutively to a single driver. With no aggregates the first
 * row determines the result, so only the previous scalar crosses pages.
 */
public final class StreamingDistinctOperator
        implements Operator
{
    public static OperatorFactory createOperatorFactory(int operatorId, PlanNodeId planNodeId, int bigintChannel)
    {
        checkArgument(bigintChannel >= 0, "bigintChannel is negative");
        return new OperatorFactory(operatorId, planNodeId, StreamingDistinctOperator.class.getSimpleName(), context -> new StreamingDistinctOperator(context, bigintChannel));
    }

    private final ExecutionContext context;
    private final int bigintChannel;
    private boolean hasPrevious;
    private boolean previousNull;
    private long previousKey;

    private StreamingDistinctOperator(ExecutionContext context, int bigintChannel)
    {
        this.context = context;
        this.bigintChannel = bigintChannel;
    }

    @Override
    public boolean process(Batch input, OperatorOutput output)
    {
        int rows = input.positionCount();
        if (rows == 0) {
            return true;
        }

        // Only the key is read, and only its previous scalar outlives the call
        Block keys = input.block(bigintChannel);
        int positions = keys instanceof RunLengthEncodedBlock ? 1 : rows;
        int start = 0;
        while (start < positions) {
            context.checkpoint();
            int end = start + min(positions - start, MAX_BATCH_SIZE);
            if (!processBatch(keys, start, end, output)) {
                return false;
            }
            start = end;
        }
        return true;
    }

    private boolean processBatch(Block keys, int start, int end, OperatorOutput output)
    {
        var builder = new LongArrayBlockBuilder(null, end - start);
        for (int position = start; position < end; position++) {
            boolean isNull = keys.isNull(position);
            long key = isNull ? 0 : BIGINT.getLong(keys, position);
            if (hasPrevious && previousNull == isNull && previousKey == key) {
                continue;
            }

            if (isNull) {
                builder.appendNull();
            }
            else {
                builder.writeLong(key);
            }
            hasPrevious = true;
            previousNull = isNull;
            previousKey = key;
        }

        if (builder.getPositionCount() == 0) {
            return true;
        }
        return context.emitOwned(output, new Page(builder.buildValueBlock()));
    }
}
