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
package io.trino.execution.v2.memory;

import com.google.common.annotations.VisibleForTesting;
import com.google.common.collect.ImmutableList;
import io.trino.execution.v2.memory.V2OperatorMemory.Slot;
import io.trino.memory.context.AggregatedMemoryContext;
import io.trino.memory.context.LocalMemoryContext;
import jakarta.annotation.Nullable;

import java.util.ArrayList;
import java.util.List;

import static com.google.common.base.Preconditions.checkState;
import static java.util.Objects.requireNonNull;

/// Hierarchical per-driver [AggregatedMemoryContext] backed by [DriverMemoryLease].
/// Detaches closed per-partition child scopes and [Slot]s immediately so
/// long-running drivers retain O(live) state.
public final class DriverAggregatedMemoryAdapter
        implements AggregatedMemoryContext
{
    private final DriverMemoryLease lease;
    private final V2OperatorMemory operator;
    @Nullable
    private final DriverAggregatedMemoryAdapter parent;
    private final Runnable waitForMemory;
    private final List<DriverLocalMemoryAdapter> localChildren = new ArrayList<>();
    private final List<DriverAggregatedMemoryAdapter> aggregatedChildren = new ArrayList<>();
    private boolean closed;

    public DriverAggregatedMemoryAdapter(DriverMemoryLease lease, V2OperatorMemory operator, Runnable waitForMemory)
    {
        this(lease, operator, null, waitForMemory);
    }

    public DriverAggregatedMemoryAdapter(DriverMemoryLease lease, V2OperatorMemory operator)
    {
        this(lease, operator, null, () -> {});
    }

    private DriverAggregatedMemoryAdapter(
            DriverMemoryLease lease,
            V2OperatorMemory operator,
            @Nullable DriverAggregatedMemoryAdapter parent,
            Runnable waitForMemory)
    {
        this.lease = requireNonNull(lease, "lease is null");
        this.operator = requireNonNull(operator, "operator is null");
        this.parent = parent;
        this.waitForMemory = requireNonNull(waitForMemory, "waitForMemory is null");
    }

    @Override
    public AggregatedMemoryContext newAggregatedMemoryContext()
    {
        lease.checkOwnerThread();
        checkState(!closed, "DriverAggregatedMemoryAdapter is already closed");
        DriverAggregatedMemoryAdapter child = new DriverAggregatedMemoryAdapter(lease, operator, this, waitForMemory);
        aggregatedChildren.add(child);
        return child;
    }

    @Override
    public LocalMemoryContext newLocalMemoryContext(String allocationTag)
    {
        lease.checkOwnerThread();
        checkState(!closed, "DriverAggregatedMemoryAdapter is already closed");
        Slot slot = operator.allocateSlot(requireNonNull(allocationTag, "allocationTag is null"));
        DriverLocalMemoryAdapter child = new DriverLocalMemoryAdapter(lease, slot, this::removeLocalChild);
        localChildren.add(child);
        return child;
    }

    @Override
    public long getBytes()
    {
        lease.checkOwnerThread();
        if (closed) {
            return 0;
        }
        long total = 0;
        for (DriverLocalMemoryAdapter child : localChildren) {
            total += child.getBytes();
        }
        for (DriverAggregatedMemoryAdapter child : aggregatedChildren) {
            total += child.getBytes();
        }
        return total;
    }

    @Override
    public void waitForMemory()
    {
        waitForMemory.run();
    }

    @VisibleForTesting
    int childScopeCount()
    {
        return aggregatedChildren.size();
    }

    @VisibleForTesting
    int localChildCount()
    {
        return localChildren.size();
    }

    @Override
    public void close()
    {
        lease.checkOwnerThread();
        if (closed) {
            return;
        }
        closed = true;
        List<DriverAggregatedMemoryAdapter> nested = ImmutableList.copyOf(aggregatedChildren);
        aggregatedChildren.clear();
        for (DriverAggregatedMemoryAdapter child : nested) {
            child.close();
        }
        List<DriverLocalMemoryAdapter> locals = ImmutableList.copyOf(localChildren);
        localChildren.clear();
        for (DriverLocalMemoryAdapter child : locals) {
            child.close();
        }
        if (parent != null) {
            parent.removeAggregatedChild(this);
        }
    }

    private void removeLocalChild(DriverLocalMemoryAdapter child)
    {
        if (!closed) {
            localChildren.remove(child);
        }
    }

    private void removeAggregatedChild(DriverAggregatedMemoryAdapter child)
    {
        if (!closed) {
            aggregatedChildren.remove(child);
        }
    }
}
