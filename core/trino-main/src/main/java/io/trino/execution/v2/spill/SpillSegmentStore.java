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

import com.google.common.primitives.ImmutableLongArray;
import com.google.common.util.concurrent.ListenableFuture;
import io.airlift.slice.Slice;
import io.trino.execution.TaskId;
import io.trino.execution.v2.spill.SpillRunHints.ReadPattern;
import io.trino.operator.SpillContext;

import java.util.Collection;
import java.util.List;
import java.util.function.Supplier;

import static java.util.Objects.requireNonNull;

/// Where an output buffer spills pages that are serialized already and that
/// several consumers read, in any order and more than once. A segment is a
/// sealed run of such pages, so it moves between local disk and remote storage,
/// is limited, and is published like the runs of a [SpillStorage].
///
/// There is no driver here that could wait, so callers may be on any thread,
/// also one that must never block. The calls wait neither for IO nor for memory.
/// What takes time happens on the IO threads of the storage, and every failure
/// comes through the returned future. The future may complete on an IO thread,
/// or before the call returns, so do little in its listeners. After shutdown
/// began, writes, reads and publishing fail, and [#deleteSegment] deletes on the
/// calling thread. Calls under way still end.
///
/// Every segment belongs to the caller, who has to delete it, also when the task
/// ends. Never cancel the future of a write: that does not stop it, and the handle
/// of the segment is lost with the future.
public interface SpillSegmentStore
{
    /// Write serialized pages, at least one, as a segment of the task. When the
    /// write fails, nothing is left of it. While it runs, it uses a buffer of up to
    /// 1 MB and a copy of one page, which nothing charges.
    ///
    /// An IO thread asks `pages` for them when the write starts, and again when it
    /// starts over in remote storage because local disk does not take the segment.
    /// They have to be the same each time. The storage does not hold them while the
    /// write waits, so it also asks again after a wait. When `pages` throws, the
    /// write fails with that exception. It must not be a
    /// [io.trino.spi.TrinoException], because the storage would take that for a
    /// failure of local disk.
    ///
    /// The segment gets a local spill context of its own from `spillContext`. IO
    /// threads use `spillContext` concurrently, and maybe still after the task has
    /// ended, because the charge is released when the file is gone. Bytes in
    /// remote storage count for the query's remote spill instead.
    ///
    /// A write under way belongs to the caller: [SpillStorage#deleteTaskRuns] and
    /// [SpillStorage#deleteQueryRuns] do not see it. So when the caller loses
    /// interest, it still has to wait for the future, and then delete the segment.
    ListenableFuture<SpilledSegment> writeSegment(TaskId taskId, SpillContext spillContext, Supplier<List<Slice>> pages);

    /// Read the pages in the byte range `[offset, offset + length)` of a segment,
    /// which must start and end where pages do. Nothing stays open afterwards, so
    /// it costs the same to read on from there, to read again, or to skip.
    ///
    /// The storage charges nothing for this memory, so the caller does. While the
    /// read runs it holds the stored bytes and the pages, which is up to twice
    /// `length`. What the client of an object store needs fits in that as well.
    /// Afterwards only the pages are left. Each has an array of exactly its own
    /// size, so it can be kept or dropped without the others, and its retained size
    /// is what it holds.
    ListenableFuture<List<Slice>> readPages(SpillRunHandle segment, long offset, long length);

    /// Like [SpillStorage#publishRuns]. Storage that keeps its segments on the
    /// worker supports neither this nor [#attachSegment], and throws
    /// [UnsupportedOperationException].
    ListenableFuture<List<SpillRunDescriptor>> publishSegments(List<SpillRunHandle> segments);

    /// Like [SpillStorage#attachRun] for one of several consumers, so deleting the
    /// attached segment leaves the remote data. The caller has to keep the page
    /// offsets that go with the descriptor, and says whether this node reads the
    /// same pages again.
    SpillRunHandle attachSegment(SpillRunDescriptor descriptor, TaskId taskId, ReadPattern readPattern);

    /// Whether the storage outlives this node, so that [#publishSegments] works.
    default boolean isDurable()
    {
        return false;
    }

    /// Delete the objects of published segments in the background. Every node may
    /// call this, also one that did not write them, but only when nobody reads any
    /// segment in them anymore. Never fails.
    default void deletePublishedObjects(Collection<String> remoteKeys)
    {
        throw new UnsupportedOperationException("Publishing segments is not supported");
    }

    /// Delete a sealed segment. Its file and its charges go away soon after. A
    /// read under way may still succeed, and then the file goes when it ends.
    /// Idempotent, and never fails. [SpillStorage#deleteTaskRuns] also deletes the
    /// segments of a task, but it is only for a task that is done, and only V2 tasks
    /// call it.
    void deleteSegment(SpillRunHandle segment);

    /// @param pageOffsets where each page starts in the segment, and last where the segment ends
    record SpilledSegment(SpillRunHandle handle, ImmutableLongArray pageOffsets)
    {
        public SpilledSegment
        {
            requireNonNull(handle, "handle is null");
            requireNonNull(pageOffsets, "pageOffsets is null");
        }
    }
}
