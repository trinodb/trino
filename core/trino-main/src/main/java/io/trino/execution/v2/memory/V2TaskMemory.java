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

import com.google.common.collect.ImmutableList;
import com.google.errorprone.annotations.ThreadSafe;
import io.trino.execution.TaskId;
import io.trino.memory.context.AggregatedMemoryContext;
import io.trino.memory.context.LocalMemoryContext;
import io.trino.plugin.base.util.UncheckedCloseable;
import jakarta.annotation.Nullable;

import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.BooleanSupplier;

import static com.google.common.base.Preconditions.checkArgument;
import static com.google.common.base.Preconditions.checkState;
import static java.util.Objects.requireNonNull;

/// Task-scoped V2 memory coordinator. Tracks task reservation and peak bytes
/// across [DriverMemoryLease]s and [SharedMemoryAccount]s, exposes a
/// thread-safe [AggregatedMemoryContext] for cross-driver owners, and closes
/// any remaining shared accounts when the task ends.
@ThreadSafe
public final class V2TaskMemory
        implements UncheckedCloseable
{
    private final TaskId taskId;
    private final LeaseGrantor grantor;
    private final long maxCushionBytes;
    private final AtomicLong reservedBytes = new AtomicLong();
    private final AtomicLong peakReservedBytes = new AtomicLong();
    private final SharedAggregatedMemoryAdapter sharedAggregatedAdapter;

    public V2TaskMemory(TaskId taskId, DynamicQueryBudget budget)
    {
        this(taskId, (LeaseGrantor) budget, DynamicQueryBudget.MAX_LEASE_BYTES);
    }

    public V2TaskMemory(TaskId taskId, DynamicQueryBudget budget, long maxCushionBytes)
    {
        this(taskId, (LeaseGrantor) budget, maxCushionBytes);
    }

    V2TaskMemory(TaskId taskId, LeaseGrantor grantor)
    {
        this(taskId, grantor, DynamicQueryBudget.MAX_LEASE_BYTES);
    }

    V2TaskMemory(TaskId taskId, LeaseGrantor grantor, long maxCushionBytes)
    {
        this.taskId = requireNonNull(taskId, "taskId is null");
        this.grantor = requireNonNull(grantor, "grantor is null");
        checkArgument(maxCushionBytes >= 0, "maxCushionBytes must be >= 0: %s", maxCushionBytes);
        this.maxCushionBytes = maxCushionBytes;
        this.sharedAggregatedAdapter = new SharedAggregatedMemoryAdapter(this, null);
    }

    public long reservedBytes()
    {
        return reservedBytes.get();
    }

    public long peakReservedBytes()
    {
        return peakReservedBytes.get();
    }

    public DriverMemoryLease newDriverLease(BooleanSupplier holdingHeadroom)
    {
        return new DriverMemoryLease(taskId, grantor, this, holdingHeadroom, maxCushionBytes);
    }

    public SharedMemoryAccount newSharedAccount(String tag)
    {
        return sharedAggregatedAdapter.newSharedAccount(tag);
    }

    public AggregatedMemoryContext sharedAggregatedAdapter()
    {
        return sharedAggregatedAdapter;
    }

    /// Close all open shared accounts and nested scopes owned by this task.
    @Override
    public void close()
    {
        sharedAggregatedAdapter.close();
    }

    void recordReservedDelta(long delta)
    {
        if (delta == 0) {
            return;
        }
        long current = reservedBytes.addAndGet(delta);
        if (delta > 0) {
            peakReservedBytes.accumulateAndGet(current, Math::max);
        }
    }

    @ThreadSafe
    private static final class SharedAggregatedMemoryAdapter
            implements AggregatedMemoryContext
    {
        private final V2TaskMemory taskMemory;
        @Nullable
        private final SharedAggregatedMemoryAdapter parent;
        private final CopyOnWriteArrayList<SharedMemoryAccount> localChildren = new CopyOnWriteArrayList<>();
        private final CopyOnWriteArrayList<SharedAggregatedMemoryAdapter> aggregatedChildren = new CopyOnWriteArrayList<>();
        private volatile boolean closed;

        private SharedAggregatedMemoryAdapter(V2TaskMemory taskMemory, @Nullable SharedAggregatedMemoryAdapter parent)
        {
            this.taskMemory = taskMemory;
            this.parent = parent;
        }

        @Override
        public synchronized AggregatedMemoryContext newAggregatedMemoryContext()
        {
            checkState(!closed, "SharedAggregatedMemoryAdapter is already closed");
            SharedAggregatedMemoryAdapter child = new SharedAggregatedMemoryAdapter(taskMemory, this);
            aggregatedChildren.add(child);
            return child;
        }

        @Override
        public LocalMemoryContext newLocalMemoryContext(String allocationTag)
        {
            return newSharedAccount(allocationTag);
        }

        synchronized SharedMemoryAccount newSharedAccount(String allocationTag)
        {
            checkState(!closed, "SharedAggregatedMemoryAdapter is already closed");
            requireNonNull(allocationTag, "allocationTag is null");
            SharedMemoryAccount account = new SharedMemoryAccount(
                    taskMemory.taskId,
                    allocationTag,
                    taskMemory.grantor,
                    taskMemory,
                    this::removeLocalChild);
            localChildren.add(account);
            return account;
        }

        @Override
        public long getBytes()
        {
            if (closed) {
                return 0;
            }
            if (parent == null) {
                return taskMemory.reservedBytes();
            }
            long total = 0;
            for (SharedMemoryAccount child : localChildren) {
                total += child.getBytes();
            }
            for (SharedAggregatedMemoryAdapter child : aggregatedChildren) {
                total += child.getBytes();
            }
            return total;
        }

        @Override
        public void close()
        {
            List<SharedAggregatedMemoryAdapter> nested;
            List<SharedMemoryAccount> locals;
            synchronized (this) {
                if (closed) {
                    return;
                }
                closed = true;
                nested = ImmutableList.copyOf(aggregatedChildren);
                aggregatedChildren.clear();
                locals = ImmutableList.copyOf(localChildren);
                localChildren.clear();
            }
            for (SharedAggregatedMemoryAdapter child : nested) {
                child.close();
            }
            for (SharedMemoryAccount child : locals) {
                child.close();
            }
            if (parent != null) {
                parent.removeAggregatedChild(this);
            }
        }

        private void removeLocalChild(SharedMemoryAccount child)
        {
            if (!closed) {
                localChildren.remove(child);
            }
        }

        private void removeAggregatedChild(SharedAggregatedMemoryAdapter child)
        {
            if (!closed) {
                aggregatedChildren.remove(child);
            }
        }
    }
}
