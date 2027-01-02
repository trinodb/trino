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

import com.google.common.util.concurrent.ListenableFuture;
import io.trino.execution.v2.memory.DynamicQueryBudget;
import io.trino.execution.v2.memory.MaintenanceHeadroom;
import io.trino.execution.v2.memory.ReclaimPriority;
import io.trino.memory.QueryContext;
import io.trino.operator.TaskContext;
import io.trino.spi.UncheckedCloseable;

import static com.google.common.util.concurrent.Futures.immediateVoidFuture;
import static io.trino.execution.v2.memory.DynamicQueryBudget.BudgetMode.FAIL_AT_BUDGET;
import static java.util.Objects.requireNonNull;

/// Query-level spill policy and headroom hooks observed by [ExecutionContext]
/// and [OperatorMemory] on the driver thread.
interface SpillRuntime
{
    SpillRuntime NONE = new SpillRuntime() {};

    static SpillRuntime forTask(TaskContext taskContext)
    {
        requireNonNull(taskContext, "taskContext is null");
        QueryContext queryContext = taskContext.getQueryContext();
        DynamicQueryBudget budget = queryContext.getDynamicQueryBudget().orElse(null);
        MaintenanceHeadroom headroom = queryContext.getMaintenanceHeadroom();
        if (budget == null && headroom.maxTicketBytes() == 0) {
            return NONE;
        }
        return new SpillRuntime()
        {
            @Override
            public boolean failAtBudget()
            {
                return budget == null || budget.mode() == FAIL_AT_BUDGET;
            }

            @Override
            public boolean isPaused()
            {
                return budget != null && budget.isPaused();
            }

            @Override
            public boolean isPausedOrOverBudget()
            {
                return budget != null && budget.isPausedOrOverBudget();
            }

            @Override
            public ListenableFuture<Void> whenAllowedToGrow()
            {
                return budget == null ? immediateVoidFuture() : budget.whenAllowedToGrow();
            }

            @Override
            public long availableLimitBytes()
            {
                return budget == null ? Long.MAX_VALUE : budget.availableLimitBytes();
            }

            @Override
            public boolean hasSpareMemory()
            {
                return budget == null || budget.hasSpareMemory();
            }

            @Override
            public long maxHeadroomTicketBytes()
            {
                return headroom.maxTicketBytes();
            }

            @Override
            public ListenableFuture<MaintenanceHeadroom.Ticket> acquireHeadroom(long minBytes, long preferredBytes, ReclaimPriority priority)
            {
                return headroom.acquire(minBytes, preferredBytes, priority);
            }

            @Override
            public UncheckedCloseable beginSpill()
            {
                return budget == null || budget.mode() == FAIL_AT_BUDGET ? () -> {} : budget.beginSpill();
            }
        };
    }

    default boolean failAtBudget()
    {
        return true;
    }

    default boolean isPaused()
    {
        return false;
    }

    default boolean isPausedOrOverBudget()
    {
        return isPaused();
    }

    default ListenableFuture<Void> whenAllowedToGrow()
    {
        return immediateVoidFuture();
    }

    /// The most memory the query can use now, or [Long#MAX_VALUE] without a budget
    default long availableLimitBytes()
    {
        return Long.MAX_VALUE;
    }

    /// Whether the query uses less than half the memory it can use now, so an operator can buffer
    /// more rows before it spills
    default boolean hasSpareMemory()
    {
        return true;
    }

    default long maxHeadroomTicketBytes()
    {
        return 0;
    }

    /// Whether an operator can spill to stay within the budget. A query that fails at its budget, or
    /// whose headroom cannot fund the smallest spill write, waits for memory and fails at the limit.
    default boolean canSpill(long minWriteBytes)
    {
        return !failAtBudget() && maxHeadroomTicketBytes() >= minWriteBytes;
    }

    default ListenableFuture<MaintenanceHeadroom.Ticket> acquireHeadroom(long minBytes, long preferredBytes, ReclaimPriority priority)
    {
        throw new IllegalStateException("Maintenance headroom is not available");
    }

    default UncheckedCloseable beginSpill()
    {
        return () -> {};
    }
}
