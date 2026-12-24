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
import com.google.errorprone.annotations.ThreadSafe;
import io.trino.execution.TaskId;
import io.trino.execution.v2.memory.DynamicQueryBudget.LeaseGrant;
import io.trino.execution.v2.memory.DynamicQueryBudget.LeaseParticipant;
import io.trino.execution.v2.memory.DynamicQueryBudget.SharedAccountParticipant;
import io.trino.execution.v2.memory.DynamicQueryBudget.TrimSignal;
import io.trino.plugin.base.util.UncheckedCloseable;
import jakarta.annotation.Nullable;

/// Package-private contract implemented directly by [DynamicQueryBudget] so
/// lease and shared-account tests can observe budget interactions without
/// duplicating enforcement.
@ThreadSafe
interface LeaseGrantor
{
    TrimSignal trimSignal();

    UncheckedCloseable registerLease(LeaseParticipant lease);

    UncheckedCloseable registerSharedAccount(SharedAccountParticipant account);

    LeaseGrant reserveLease(LeaseParticipant lease, TaskId taskId, long exactNeed, long desiredCushion);

    @Nullable
    LeaseGrant tryReserveLease(LeaseParticipant lease, TaskId taskId, long exactNeed, long desiredCushion);

    int freeLease(LeaseParticipant lease, TaskId taskId, long bytes);

    int onTrimObserved(LeaseParticipant lease);

    void closeLease(LeaseParticipant lease, TaskId taskId, long remainingBytes);

    ListenableFuture<Void> reserveShared(SharedMemoryAccount account, TaskId taskId, long targetBytes, long deltaBytes);

    boolean tryReserveShared(SharedMemoryAccount account, TaskId taskId, long targetBytes, long deltaBytes);

    void free(TaskId taskId, long bytes);
}
