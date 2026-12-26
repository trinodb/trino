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
package io.trino.execution.buffer;

import com.google.common.util.concurrent.ListenableFuture;
import com.google.common.util.concurrent.SettableFuture;
import com.google.errorprone.annotations.ThreadSafe;
import io.airlift.units.DataSize;
import io.trino.execution.buffer.PipelinedOutputBuffers.BufferType;

import java.util.Optional;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;

import static com.google.common.util.concurrent.Futures.nonCancellationPropagating;
import static java.util.Objects.requireNonNull;

/// Connects a task that started before its output type was chosen with the coordinator that
/// chooses it. The task reports what it buffers, and at once whatever can settle the choice.
@ThreadSafe
public final class UndecidedOutput
{
    private final long broadcastLimit;
    private final Runnable notifyStatusChanged;
    private final SettableFuture<Optional<BufferType>> decided = SettableFuture.create();
    // One view for every reader, so all of them see the choice at the same time
    private final ListenableFuture<Optional<BufferType>> decision = nonCancellationPropagating(decided);
    private final AtomicLong bufferedBytes = new AtomicLong();
    private final AtomicBoolean inputFinished = new AtomicBoolean();
    private final AtomicBoolean cannotBufferMore = new AtomicBoolean();
    private volatile DataSize maxBroadcastBufferSize = DataSize.ofBytes(Long.MAX_VALUE);

    public UndecidedOutput(DataSize broadcastLimit, Runnable notifyStatusChanged)
    {
        this.broadcastLimit = broadcastLimit.toBytes();
        this.notifyStatusChanged = requireNonNull(notifyStatusChanged, "notifyStatusChanged is null");
    }

    /// Completes with the chosen type once the buffer accepts pages of that type, or empty when
    /// the buffer ends before any choice. Never fails.
    public ListenableFuture<Optional<BufferType>> getDecision()
    {
        return decision;
    }

    void decide(Optional<BufferType> type)
    {
        decided.set(type);
    }

    public void addBufferedBytes(long bytes)
    {
        long total = bufferedBytes.addAndGet(bytes);
        if (total > broadcastLimit && total - bytes <= broadcastLimit) {
            notifyStatusChanged.run();
        }
    }

    /// Report the end of the input only after the bytes of its last page
    public void setInputFinished()
    {
        if (inputFinished.compareAndSet(false, true)) {
            notifyStatusChanged.run();
        }
    }

    public void setCannotBufferMore()
    {
        if (cannotBufferMore.compareAndSet(false, true)) {
            notifyStatusChanged.run();
        }
    }

    /// Bound the buffer of a broadcast by the memory of the query. The task sets this before it
    /// reports anything, so before the coordinator can choose to broadcast.
    public void setMaxBroadcastBufferSize(DataSize maxBroadcastBufferSize)
    {
        this.maxBroadcastBufferSize = requireNonNull(maxBroadcastBufferSize, "maxBroadcastBufferSize is null");
    }

    DataSize getMaxBroadcastBufferSize()
    {
        return maxBroadcastBufferSize;
    }

    public UndecidedOutputStatus getStatus()
    {
        // Read the end of the input first, so a status that reports it has the final size
        boolean finished = inputFinished.get();
        return new UndecidedOutputStatus(DataSize.ofBytes(bufferedBytes.get()), finished, cannotBufferMore.get());
    }
}
