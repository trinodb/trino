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
import com.google.common.util.concurrent.ListenableFuture;
import jakarta.annotation.Nullable;

import java.lang.invoke.MethodHandles;
import java.lang.invoke.VarHandle;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.Future;

import static io.trino.operator.Operator.NOT_BLOCKED;
import static java.util.Objects.requireNonNull;

/// Per-operator memory state owned by a [DriverMemoryLease]. Closed [Slot]s
/// detach from the active list immediately while their historical peaks remain
/// folded into [#peakBytesOpaque()], keeping per-partition scopes O(1).
public final class V2OperatorMemory
{
    private static final VarHandle USED_BYTES;
    private static final VarHandle PEAK_BYTES;

    static {
        try {
            MethodHandles.Lookup lookup = MethodHandles.lookup();
            USED_BYTES = lookup.findVarHandle(V2OperatorMemory.class, "usedBytes", long.class);
            PEAK_BYTES = lookup.findVarHandle(V2OperatorMemory.class, "peakBytes", long.class);
        }
        catch (ReflectiveOperationException e) {
            throw new ExceptionInInitializerError(e);
        }
    }

    private final DriverMemoryLease lease;
    private final int operatorId;
    private final CopyOnWriteArrayList<Slot> activeSlots = new CopyOnWriteArrayList<>();
    private final CopyOnWriteArrayList<SharedMemoryAccount> sharedAccounts = new CopyOnWriteArrayList<>();
    @Nullable
    private volatile Slot primarySlot;
    @Nullable
    private volatile Slot emitSlot;
    private long usedBytes;
    private long peakBytes;
    private volatile long closedSharedPeakBytes;
    private volatile ListenableFuture<Void> blockedFuture = NOT_BLOCKED;

    V2OperatorMemory(DriverMemoryLease lease, int operatorId)
    {
        this.lease = requireNonNull(lease, "lease is null");
        this.operatorId = operatorId;
    }

    public int operatorId()
    {
        return operatorId;
    }

    public DriverMemoryLease lease()
    {
        return lease;
    }

    public Slot primarySlot(String tag)
    {
        if (primarySlot == null) {
            primarySlot = allocateSlot(requireNonNull(tag, "tag is null"));
        }
        return primarySlot;
    }

    public long primarySlotBytesOpaque()
    {
        Slot slot = primarySlot;
        return slot == null ? 0 : slot.bytesOpaque();
    }

    public Slot emitSlot(String tag)
    {
        if (emitSlot == null) {
            emitSlot = allocateSlot(requireNonNull(tag, "tag is null"));
        }
        return emitSlot;
    }

    public long emitSlotBytesOpaque()
    {
        Slot slot = emitSlot;
        return slot == null ? 0 : slot.bytesOpaque();
    }

    public void attachSharedAccount(SharedMemoryAccount account)
    {
        sharedAccounts.add(requireNonNull(account, "account is null"));
    }

    public Slot allocateSlot(String tag)
    {
        Slot slot = new Slot(this, tag);
        activeSlots.add(slot);
        return slot;
    }

    public void detachSlot(Slot slot)
    {
        requireNonNull(slot, "slot is null");
        slot.closed = true;
        activeSlots.remove(slot);
    }

    public long usedBytesOpaque()
    {
        return (long) USED_BYTES.getOpaque(this) + sharedBytesOpaque();
    }

    public long sharedBytesOpaque()
    {
        if (sharedAccounts.isEmpty()) {
            return 0;
        }
        long total = 0;
        for (SharedMemoryAccount account : sharedAccounts) {
            total += account.usedBytesOpaque();
        }
        return total;
    }

    public long peakBytesOpaque()
    {
        long peak = Math.max((long) PEAK_BYTES.getOpaque(this), closedSharedPeakBytes);
        if (!sharedAccounts.isEmpty()) {
            long sharedPeak = 0;
            for (SharedMemoryAccount account : sharedAccounts) {
                sharedPeak += account.peakBytesOpaque();
            }
            peak = Math.max(peak, sharedPeak);
        }
        return peak;
    }

    public ListenableFuture<Void> blockedFuture()
    {
        ListenableFuture<Void> current = blockedFuture;
        if (current.state() != Future.State.SUCCESS) {
            return current;
        }
        if (!sharedAccounts.isEmpty()) {
            for (SharedMemoryAccount account : sharedAccounts) {
                ListenableFuture<Void> sharedBlocked = account.blockedFuture();
                if (sharedBlocked.state() != Future.State.SUCCESS) {
                    return sharedBlocked;
                }
            }
        }
        return NOT_BLOCKED;
    }

    void setBlockedFuture(ListenableFuture<Void> blockedFuture)
    {
        this.blockedFuture = requireNonNull(blockedFuture, "blockedFuture is null");
    }

    long peakSlotBytes(String tag)
    {
        long peak = 0;
        for (Slot slot : activeSlots) {
            if (slot.tag().equals(tag)) {
                peak = Math.max(peak, slot.peakBytesOpaque());
            }
        }
        return peak;
    }

    public boolean isWaitingForMemory()
    {
        return blockedFuture().state() != Future.State.SUCCESS;
    }

    @VisibleForTesting
    int activeSlotCount()
    {
        return activeSlots.size();
    }

    void addBytesOpaque(long delta)
    {
        long next = usedBytes + delta;
        USED_BYTES.setOpaque(this, next);
        long combined = next + sharedBytesOpaque();
        if (combined > peakBytes) {
            PEAK_BYTES.setOpaque(this, combined);
        }
    }

    void accumulateTags(Map<String, Long> totals)
    {
        for (Slot slot : activeSlots) {
            long bytes = slot.bytesOpaque();
            if (bytes > 0) {
                totals.merge(slot.tag(), bytes, Long::sum);
            }
        }
    }

    public void closeAllSlots()
    {
        for (Slot slot : List.copyOf(activeSlots)) {
            lease.closeSlot(slot);
        }
        closeSharedAccounts();
        blockedFuture = NOT_BLOCKED;
    }

    void forceZeroAllSlots()
    {
        for (Slot slot : activeSlots) {
            slot.forceZeroOpaque();
        }
        activeSlots.clear();
        closeSharedAccounts();
        blockedFuture = NOT_BLOCKED;
        USED_BYTES.setOpaque(this, 0L);
    }

    private void closeSharedAccounts()
    {
        if (sharedAccounts.isEmpty()) {
            return;
        }
        long sharedPeak = 0;
        for (SharedMemoryAccount account : List.copyOf(sharedAccounts)) {
            sharedPeak += account.peakBytesOpaque();
            account.close();
        }
        if (sharedPeak > closedSharedPeakBytes) {
            closedSharedPeakBytes = sharedPeak;
        }
        sharedAccounts.clear();
    }

    /// Single-writer memory slot on a [DriverMemoryLease], read lock-free by
    /// pull-only stats and out-of-memory tag walkers.
    public static final class Slot
    {
        private static final VarHandle BYTES;
        private static final VarHandle PEAK_BYTES;

        static {
            try {
                MethodHandles.Lookup lookup = MethodHandles.lookup();
                BYTES = lookup.findVarHandle(Slot.class, "bytes", long.class);
                PEAK_BYTES = lookup.findVarHandle(Slot.class, "peakBytes", long.class);
            }
            catch (ReflectiveOperationException e) {
                throw new ExceptionInInitializerError(e);
            }
        }

        private final V2OperatorMemory operator;
        private final String tag;
        private long bytes;
        private long peakBytes;
        private boolean closed;

        Slot(V2OperatorMemory operator, String tag)
        {
            this.operator = requireNonNull(operator, "operator is null");
            this.tag = requireNonNull(tag, "tag is null");
        }

        public V2OperatorMemory operator()
        {
            return operator;
        }

        public String tag()
        {
            return tag;
        }

        public long bytesOpaque()
        {
            return (long) BYTES.getOpaque(this);
        }

        public long peakBytesOpaque()
        {
            return (long) PEAK_BYTES.getOpaque(this);
        }

        public boolean isClosed()
        {
            return closed;
        }

        void setBytesOpaque(long newBytes)
        {
            BYTES.setOpaque(this, newBytes);
            if (newBytes > peakBytes) {
                PEAK_BYTES.setOpaque(this, newBytes);
            }
        }

        void forceZeroOpaque()
        {
            BYTES.setOpaque(this, 0L);
            closed = true;
        }
    }
}
