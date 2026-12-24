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

import com.google.common.util.concurrent.ListenableFuture;
import io.trino.execution.v2.memory.V2OperatorMemory.Slot;
import io.trino.memory.context.LocalMemoryContext;
import jakarta.annotation.Nullable;

import java.util.function.Consumer;

import static com.google.common.base.MoreObjects.toStringHelper;
import static com.google.common.base.Preconditions.checkArgument;
import static com.google.common.base.Preconditions.checkState;
import static java.util.Objects.requireNonNull;

/// Unsynchronized driver-thread [LocalMemoryContext] backed by a [Slot] on
/// [DriverMemoryLease]. Detaches its slot immediately on close.
public final class DriverLocalMemoryAdapter
        implements LocalMemoryContext
{
    private final DriverMemoryLease lease;
    private final Slot slot;
    @Nullable
    private final Consumer<DriverLocalMemoryAdapter> onClose;
    private boolean closed;

    public DriverLocalMemoryAdapter(DriverMemoryLease lease, Slot slot)
    {
        this(lease, slot, null);
    }

    DriverLocalMemoryAdapter(DriverMemoryLease lease, Slot slot, @Nullable Consumer<DriverLocalMemoryAdapter> onClose)
    {
        this.lease = requireNonNull(lease, "lease is null");
        this.slot = requireNonNull(slot, "slot is null");
        this.onClose = onClose;
    }

    @Override
    public long getBytes()
    {
        return closed ? 0 : slot.bytesOpaque();
    }

    @Override
    public ListenableFuture<Void> setBytes(long bytes)
    {
        checkState(!closed, "DriverLocalMemoryAdapter is already closed");
        return lease.updateSlot(slot, bytes);
    }

    @Override
    public ListenableFuture<Void> addBytes(long delta)
    {
        checkState(!closed, "DriverLocalMemoryAdapter is already closed");
        long target = Math.addExact(slot.bytesOpaque(), delta);
        checkArgument(target >= 0, "bytes cannot be negative: %s", target);
        return lease.updateSlot(slot, target);
    }

    @Override
    public boolean trySetBytes(long bytes)
    {
        checkState(!closed, "DriverLocalMemoryAdapter is already closed");
        return lease.tryUpdateSlot(slot, bytes);
    }

    @Override
    public void close()
    {
        if (closed) {
            return;
        }
        closed = true;
        lease.closeSlot(slot);
        if (onClose != null) {
            onClose.accept(this);
        }
    }

    @Override
    public String toString()
    {
        return toStringHelper(this)
                .add("tag", slot.tag())
                .add("bytes", getBytes())
                .toString();
    }
}
