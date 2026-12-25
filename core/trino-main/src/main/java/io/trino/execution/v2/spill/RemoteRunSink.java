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
package io.trino.execution.v2.spill;

import com.google.common.collect.ImmutableList;
import com.google.common.util.concurrent.ListenableFuture;
import com.google.common.util.concurrent.ListeningExecutorService;
import io.trino.execution.v2.spill.SpillBufferPool.Lease;
import io.trino.spi.TrinoException;
import jakarta.annotation.Nullable;

import java.nio.ByteBuffer;
import java.util.ArrayDeque;
import java.util.Queue;
import java.util.concurrent.Executor;
import java.util.concurrent.RejectedExecutionException;

import static com.google.common.base.Preconditions.checkState;
import static com.google.common.util.concurrent.Futures.immediateVoidFuture;
import static com.google.common.util.concurrent.MoreExecutors.directExecutor;
import static io.trino.spi.StandardErrorCode.GENERIC_INTERNAL_ERROR;
import static java.util.Objects.requireNonNull;

/// The remote end of a run that is being written. It keeps the bytes in memory
/// until they reach the size floor. Then it opens the object and streams. A run
/// that turns out smaller is handed over with [#takeStaged] instead, to share an
/// object with others.
///
/// The lease pays for the bytes staged here, for the chunk on its way to the
/// output, and for what the open output buffers. Once the staged bytes are
/// written, it shrinks to the last two. The sink holds the lease until none of
/// these exist, even when that is after the writer was closed, and never asks for
/// another.
///
/// The driver waits for the lease, charges bytes, takes over a run that stayed
/// in memory, starts the commit, and aborts. The writes, the commit, and
/// abandoning an object that was started run on the remote IO executor, one at a
/// time. A segment has no driver, and one remote IO thread does all of this.
final class RemoteRunSink
{
    private final RemoteObjectWriter object;
    private final Lease lease;
    private final long minObjectBytes;
    private final long streamingLeaseBytes;

    private final Queue<byte[]> staged = new ArrayDeque<>();
    private long stagedBytes;
    private boolean streaming;
    private ListenableFuture<?> commit = immediateVoidFuture();
    @Nullable
    private RemoteObject committed;
    // Stops a commit at its next chunk.
    private volatile boolean aborted;

    /// @param streamingLeaseBytes the part of the lease that is still needed once no bytes are staged
    RemoteRunSink(RemoteObjectWriter object, Lease lease, long minObjectBytes, long streamingLeaseBytes)
    {
        this.object = requireNonNull(object, "object is null");
        this.lease = requireNonNull(lease, "lease is null");
        this.minObjectBytes = minObjectBytes;
        this.streamingLeaseBytes = streamingLeaseBytes;
    }

    /// The writer waits for this before it hands over any bytes.
    ListenableFuture<Void> ready()
    {
        return lease.granted();
    }

    void charge(long bytes)
    {
        object.charge().add(bytes);
    }

    /// Whether staged bytes must go out with [#writeStagedChunk] before the sink takes more.
    boolean hasBacklog()
    {
        return streaming && !staged.isEmpty();
    }

    void writeStagedChunk()
    {
        byte[] chunk = staged.remove();
        object.write(chunk, 0, chunk.length);
        if (staged.isEmpty()) {
            // Nothing is staged again after this.
            lease.shrinkTo(streamingLeaseBytes);
        }
    }

    /// Take all remaining bytes of `source`, which has an array.
    void write(ByteBuffer source)
    {
        int length = source.remaining();
        if (streaming) {
            checkState(staged.isEmpty(), "Staged bytes must be written first");
            object.write(source.array(), source.arrayOffset() + source.position(), length);
            source.position(source.limit());
            return;
        }
        byte[] chunk = new byte[length];
        source.get(chunk);
        staged.add(chunk);
        stagedBytes += length;
        streaming = stagedBytes >= minObjectBytes;
    }

    /// Whether the whole run is still in memory once the writer is done.
    boolean isStaged()
    {
        return !streaming;
    }

    /// Hand over the bytes of a run that is staged as a whole, and the part of
    /// the lease that pays for them. The sink is done after that.
    StagedBytes takeStaged()
    {
        checkState(!streaming, "Spill run is streaming");
        lease.shrinkTo(stagedBytes);
        StagedBytes taken = new StagedBytes(ImmutableList.copyOf(staged), lease);
        staged.clear();
        return taken;
    }

    /// Finish the object of a run that is not staged, on the remote executor.
    ListenableFuture<RemoteLocation> commit(ListeningExecutorService remoteExecutor)
    {
        ListenableFuture<RemoteLocation> location = remoteExecutor.submit(this::finishObject);
        commit = location;
        return location;
    }

    private RemoteLocation finishObject()
    {
        while (!staged.isEmpty()) {
            checkNotAborted();
            writeStagedChunk();
        }
        checkNotAborted();
        committed = object.commit(1);
        lease.close();
        return new RemoteLocation(committed, 0);
    }

    /// The charge for the bytes of a run that is handed over.
    RemoteSpillTracker.Charge charge()
    {
        return object.charge();
    }

    /// Give up the run without waiting for the network. No write may be running,
    /// but a commit may still run, or may have created the object. Abandoning an
    /// object that was never started takes no request, so that happens on the
    /// calling thread, or on the one that ends the commit. A started object is
    /// abandoned there only after shutdown.
    void abort(Executor remoteExecutor)
    {
        aborted = true;
        commit.addListener(
                () -> {
                    if (!object.isStarted()) {
                        abandon();
                        return;
                    }
                    try {
                        remoteExecutor.execute(this::abandon);
                    }
                    catch (RejectedExecutionException _) {
                        // Shutting down, and the upload must not outlive the lease.
                        abandon();
                    }
                },
                directExecutor());
    }

    private void abandon()
    {
        staged.clear();
        if (committed != null) {
            // No run took over the object.
            committed.release();
        }
        else {
            object.abandon();
        }
        lease.close();
    }

    private void checkNotAborted()
    {
        if (aborted) {
            throw new TrinoException(GENERIC_INTERNAL_ERROR, "Spill run was aborted");
        }
    }
}
