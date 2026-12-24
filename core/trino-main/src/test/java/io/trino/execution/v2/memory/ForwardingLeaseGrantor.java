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
import io.trino.execution.TaskId;
import io.trino.execution.v2.memory.DynamicQueryBudget.LeaseGrant;
import io.trino.execution.v2.memory.DynamicQueryBudget.LeaseParticipant;
import io.trino.execution.v2.memory.DynamicQueryBudget.SharedAccountParticipant;
import io.trino.execution.v2.memory.DynamicQueryBudget.TrimSignal;
import io.trino.plugin.base.util.UncheckedCloseable;
import jakarta.annotation.Nullable;

class ForwardingLeaseGrantor
        implements LeaseGrantor
{
    private final LeaseGrantor delegate;

    ForwardingLeaseGrantor(LeaseGrantor delegate)
    {
        this.delegate = delegate;
    }

    @Override
    public TrimSignal trimSignal()
    {
        return delegate.trimSignal();
    }

    @Override
    public UncheckedCloseable registerLease(LeaseParticipant lease)
    {
        return delegate.registerLease(lease);
    }

    @Override
    public UncheckedCloseable registerSharedAccount(SharedAccountParticipant account)
    {
        return delegate.registerSharedAccount(account);
    }

    @Override
    public LeaseGrant reserveLease(LeaseParticipant lease, TaskId taskId, long exactNeed, long desiredCushion)
    {
        return delegate.reserveLease(lease, taskId, exactNeed, desiredCushion);
    }

    @Override
    @Nullable
    public LeaseGrant tryReserveLease(LeaseParticipant lease, TaskId taskId, long exactNeed, long desiredCushion)
    {
        return delegate.tryReserveLease(lease, taskId, exactNeed, desiredCushion);
    }

    @Override
    public int freeLease(LeaseParticipant lease, TaskId taskId, long bytes)
    {
        return delegate.freeLease(lease, taskId, bytes);
    }

    @Override
    public int onTrimObserved(LeaseParticipant lease)
    {
        return delegate.onTrimObserved(lease);
    }

    @Override
    public void closeLease(LeaseParticipant lease, TaskId taskId, long remainingBytes)
    {
        delegate.closeLease(lease, taskId, remainingBytes);
    }

    @Override
    public ListenableFuture<Void> reserveShared(SharedMemoryAccount account, TaskId taskId, long targetBytes, long deltaBytes)
    {
        return delegate.reserveShared(account, taskId, targetBytes, deltaBytes);
    }

    @Override
    public boolean tryReserveShared(SharedMemoryAccount account, TaskId taskId, long targetBytes, long deltaBytes)
    {
        return delegate.tryReserveShared(account, taskId, targetBytes, deltaBytes);
    }

    @Override
    public void free(TaskId taskId, long bytes)
    {
        delegate.free(taskId, bytes);
    }
}
