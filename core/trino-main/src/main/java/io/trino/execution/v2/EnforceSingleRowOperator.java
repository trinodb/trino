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
import io.trino.spi.Page;
import io.trino.spi.TrinoException;
import io.trino.spi.block.Block;
import io.trino.spi.type.Type;
import io.trino.sql.planner.plan.PlanNodeId;
import jakarta.annotation.Nullable;

import java.util.List;

import static io.trino.spi.StandardErrorCode.SUBQUERY_MULTIPLE_ROWS;

public final class EnforceSingleRowOperator
        implements Operator
{
    public static OperatorFactory createOperatorFactory(int operatorId, PlanNodeId planNodeId, List<? extends Type> types)
    {
        List<Type> sourceTypes = ImmutableList.copyOf(types);
        return new OperatorFactory(operatorId, planNodeId, EnforceSingleRowOperator.class.getSimpleName(), context -> new EnforceSingleRowOperator(context, sourceTypes));
    }

    private final List<Type> types;
    private final OperatorMemory memory;
    private final OperatorMemory.Allocation storage;
    @Nullable
    private Page row;

    private EnforceSingleRowOperator(ExecutionContext context, List<Type> types)
    {
        this.types = types;
        memory = OperatorMemory.create(context);
        storage = memory.allocate("EnforceSingleRow");
    }

    @Override
    public long inputDemand(long downstream)
    {
        // Only the end of input proves that no second row follows.
        return Long.MAX_VALUE;
    }

    @Override
    public boolean process(Batch input, OperatorOutput output)
    {
        int rows = input.positionCount();
        if (rows == 0) {
            return true;
        }
        if (row != null || rows > 1) {
            throw new TrinoException(SUBQUERY_MULTIPLE_ROWS, "Scalar sub-query has returned multiple rows");
        }

        // The candidate outlives the input, whose reader may reuse its storage
        // and which may be a region of a much larger page. Detach it now.
        row = input.retainFinal(storage, 0);
        return true;
    }

    @Override
    public void finish(OperatorOutput output)
    {
        if (row == null) {
            Page nulls = new Page(1, types.stream().map(Type::createNullBlock).toArray(Block[]::new));
            storage.reserve(nulls.getRetainedSizeInBytes());
            row = nulls;
        }
        // Keep the row charged until the consumer accepts it
        output.emitPage(row);
        row = null;
        storage.release();
    }

    @Override
    public void close()
    {
        row = null;
        memory.close();
    }
}
