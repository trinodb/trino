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

import com.google.common.collect.ImmutableList;
import com.google.common.primitives.ImmutableLongArray;
import com.google.common.util.concurrent.ListenableFuture;
import com.google.common.util.concurrent.SettableFuture;
import com.google.errorprone.annotations.ThreadSafe;
import com.google.errorprone.annotations.concurrent.GuardedBy;
import io.airlift.slice.Slice;
import io.trino.execution.TaskId;
import io.trino.execution.v2.spill.SpillRunDescriptor;
import io.trino.execution.v2.spill.SpillRunHandle;
import io.trino.execution.v2.spill.SpillRunHints.ReadPattern;
import io.trino.execution.v2.spill.SpillSegmentStore;
import io.trino.operator.SpillContext;

import java.util.ArrayDeque;
import java.util.Collection;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Queue;
import java.util.function.Supplier;

import static com.google.common.base.Preconditions.checkState;
import static com.google.common.util.concurrent.Futures.immediateFuture;
import static com.google.common.util.concurrent.Futures.nonCancellationPropagating;
import static io.airlift.slice.Slices.EMPTY_SLICE;
import static io.trino.execution.buffer.CompressionCodec.NONE;
import static java.lang.Math.max;

/// Keeps segments in memory. Writes and reads can be held until the test lets them go.
@ThreadSafe
public final class TestingSpillSegmentStore
        implements SpillSegmentStore
{
    @GuardedBy("this")
    private final Map<String, List<Slice>> segments = new HashMap<>();
    // published segments, by the key of their object
    @GuardedBy("this")
    private final Map<String, List<Slice>> objects = new HashMap<>();
    @GuardedBy("this")
    private final Queue<HeldCall<?>> heldWrites = new ArrayDeque<>();
    @GuardedBy("this")
    private final Queue<HeldCall<?>> heldReads = new ArrayDeque<>();
    @GuardedBy("this")
    private boolean holdWrites;
    @GuardedBy("this")
    private boolean holdReads;
    @GuardedBy("this")
    private int writes;
    @GuardedBy("this")
    private int reads;
    @GuardedBy("this")
    private int storedSegments;
    @GuardedBy("this")
    private int attachedSegments;

    public synchronized void holdWrites()
    {
        holdWrites = true;
    }

    public synchronized void holdReads()
    {
        holdReads = true;
    }

    public synchronized int heldWrites()
    {
        return heldWrites.size();
    }

    public synchronized int heldReads()
    {
        return heldReads.size();
    }

    /// How many segments the buffer has asked to write.
    public synchronized int writes()
    {
        return writes;
    }

    /// How many segments were stored, including those that are deleted.
    public synchronized int storedSegments()
    {
        return storedSegments;
    }

    public synchronized int reads()
    {
        return reads;
    }

    /// Segments that nobody has deleted.
    public synchronized int segments()
    {
        return segments.size();
    }

    /// Objects of published segments that nobody has deleted.
    public synchronized int objects()
    {
        return objects.size();
    }

    public void releaseWrite()
    {
        takeHeldWrite().finish(Optional.empty());
    }

    public void failWrite(Throwable failure)
    {
        takeHeldWrite().finish(Optional.of(failure));
    }

    public void releaseRead()
    {
        takeHeldRead().finish(Optional.empty());
    }

    public void failRead(Throwable failure)
    {
        takeHeldRead().finish(Optional.of(failure));
    }

    private synchronized HeldCall<?> takeHeldWrite()
    {
        return heldWrites.remove();
    }

    private synchronized HeldCall<?> takeHeldRead()
    {
        return heldReads.remove();
    }

    @Override
    public ListenableFuture<SpilledSegment> writeSegment(TaskId taskId, SpillContext spillContext, Supplier<List<Slice>> pages)
    {
        HeldCall<SpilledSegment> call = new HeldCall<>(() -> storeSegment(pages.get()), SettableFuture.create());
        synchronized (this) {
            writes++;
            if (holdWrites) {
                heldWrites.add(call);
                return nonCancellationPropagating(call.result());
            }
        }
        call.finish(Optional.empty());
        return call.result();
    }

    private synchronized SpilledSegment storeSegment(List<Slice> pages)
    {
        checkState(!pages.isEmpty(), "Segment is empty");
        ImmutableLongArray.Builder pageOffsets = ImmutableLongArray.builder(pages.size() + 1);
        long offset = 0;
        int largestPage = 0;
        pageOffsets.add(offset);
        for (Slice page : pages) {
            offset += page.length();
            largestPage = max(largestPage, page.length());
            pageOffsets.add(offset);
        }
        SpillRunHandle handle = new SpillRunHandle("segment-" + storedSegments++, pages.size(), offset, offset, largestPage);
        checkState(segments.put(handle.id(), pages) == null, "Duplicate segment id");
        return new SpilledSegment(handle, pageOffsets.build());
    }

    @Override
    public ListenableFuture<List<Slice>> readPages(SpillRunHandle segment, long offset, long length)
    {
        HeldCall<List<Slice>> call = new HeldCall<>(() -> loadPages(segment, offset, length), SettableFuture.create());
        synchronized (this) {
            reads++;
            if (holdReads) {
                heldReads.add(call);
                return nonCancellationPropagating(call.result());
            }
        }
        call.finish(Optional.empty());
        return call.result();
    }

    private synchronized List<Slice> loadPages(SpillRunHandle segment, long offset, long length)
    {
        List<Slice> pages = segments.get(segment.id());
        checkState(pages != null, "Segment is deleted");
        ImmutableList.Builder<Slice> result = ImmutableList.builder();
        long position = 0;
        for (Slice page : pages) {
            if (position >= offset && position < offset + length) {
                result.add(page.copy());
            }
            position += page.length();
        }
        return result.build();
    }

    @Override
    public synchronized void deleteSegment(SpillRunHandle segment)
    {
        segments.remove(segment.id());
    }

    @Override
    public synchronized ListenableFuture<List<SpillRunDescriptor>> publishSegments(List<SpillRunHandle> segments)
    {
        ImmutableList.Builder<SpillRunDescriptor> descriptors = ImmutableList.builder();
        for (SpillRunHandle segment : segments) {
            List<Slice> pages = this.segments.get(segment.id());
            checkState(pages != null, "Segment is deleted");
            String remoteKey = "object-" + segment.id();
            objects.put(remoteKey, pages);
            descriptors.add(new SpillRunDescriptor(segment.id(), remoteKey, 0, segment.diskBytes(), false, segment.rowCount(), segment.uncompressedBytes(), segment.diskBytes(), segment.maxFrameBytes(), NONE, EMPTY_SLICE));
        }
        return immediateFuture(descriptors.build());
    }

    @Override
    public synchronized SpillRunHandle attachSegment(SpillRunDescriptor descriptor, TaskId taskId, ReadPattern readPattern)
    {
        List<Slice> pages = objects.get(descriptor.remoteKey());
        checkState(pages != null, "Object is deleted");
        SpillRunHandle handle = new SpillRunHandle("attached-" + attachedSegments++, descriptor.rowCount(), descriptor.uncompressedBytes(), descriptor.diskBytes(), descriptor.maxFrameBytes());
        segments.put(handle.id(), pages);
        return handle;
    }

    @Override
    public synchronized void deletePublishedObjects(Collection<String> remoteKeys)
    {
        remoteKeys.forEach(objects::remove);
    }

    private record HeldCall<T>(Supplier<T> work, SettableFuture<T> result)
    {
        void finish(Optional<Throwable> failure)
        {
            if (failure.isPresent()) {
                result.setException(failure.get());
                return;
            }
            try {
                result.set(work.get());
            }
            catch (RuntimeException e) {
                result.setException(e);
            }
        }
    }
}
