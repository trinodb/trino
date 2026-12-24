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

import io.trino.sql.planner.plan.PlanNodeId;

import static com.google.common.base.Preconditions.checkArgument;
import static io.trino.operator.project.SelectedPositions.positionsRange;

/**
 * Passes the first rows and stops. The prefix is a selection, so a deferred
 * column loads only for rows that reach the consumer, and upstream learns how
 * many more rows can matter.
 */
public final class LimitOperator
        implements Operator
{
    public static OperatorFactory createOperatorFactory(int operatorId, PlanNodeId planNodeId, long limit)
    {
        checkArgument(limit >= 0, "limit is negative");
        return new OperatorFactory(operatorId, planNodeId, LimitOperator.class.getSimpleName(), _ -> new LimitOperator(limit));
    }

    private long remaining;

    public LimitOperator(long limit)
    {
        checkArgument(limit >= 0, "limit is negative");
        remaining = limit;
    }

    @Override
    public boolean isInitiallyFinished()
    {
        return remaining == 0;
    }

    @Override
    public long inputDemand(long downstream)
    {
        return Math.min(remaining, downstream);
    }

    @Override
    public boolean process(Batch input, OperatorOutput output)
    {
        int count = (int) Math.min(input.positionCount(), remaining);
        if (count == 0) {
            return remaining > 0;
        }
        remaining -= count;
        // The limit never reads this input again, so the reader can narrow to the prefix
        return output.emitFinal(input.select(positionsRange(0, count))) && remaining > 0;
    }
}
