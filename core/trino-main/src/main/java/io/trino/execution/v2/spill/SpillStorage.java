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
import io.trino.execution.TaskId;
import io.trino.execution.v2.ExecutionContext;
import io.trino.spi.QueryId;
import io.trino.spi.type.Type;

import java.util.Collection;
import java.util.List;

import static com.google.common.collect.Iterables.getOnlyElement;

/// Where operators write and read sealed spill runs. Operators only see run
/// handles, so a durable store can replace local disk without changing them.
/// [LocalSpillStorage] keeps the runs on local disk, and [TieredSpillStorage]
/// moves them on to object storage. There a run can be published, and then
/// attached by another worker.
///
/// A writer or reader keeps the IO buffers its caller funds within
/// `bufferBytes`, next to the [#writerSerdeBufferBytes] or
/// [#readerSerdeBufferBytes] of its pages. The caller funds both until
/// `close()` returns: from a maintenance headroom ticket when writing a run or
/// merging runs into a run, and from its own query allocation for a final
/// merge, which may merge runs into a run before it emits output.
public interface SpillStorage
{
    /// The memory a writer needs, next to its IO buffers, to serialize, compress
    /// and encrypt pages of up to `pageBytes`.
    long writerSerdeBufferBytes(long pageBytes);

    /// The memory a reader needs, next to its IO buffers, to decrypt, decompress
    /// and deserialize pages of up to `pageBytes`.
    long readerSerdeBufferBytes(long pageBytes);

    /// Start a run. The writer waits for IO on the driver through `context`.
    /// Close it before starting another one: open writers may hold shared memory
    /// that the next one waits for.
    default SpillRunWriter createRun(List<Type> types, long bufferBytes, ExecutionContext context)
    {
        return createRun(types, bufferBytes, SpillRunHints.DEFAULT, context);
    }

    /// Start a run whose use the caller knows something about.
    SpillRunWriter createRun(List<Type> types, long bufferBytes, SpillRunHints hints, ExecutionContext context);

    /// Read a sealed run. The reader waits for IO on the driver through
    /// `context`.
    SpillRunReader openRun(SpillRunHandle handle, List<Type> types, long bufferBytes, ExecutionContext context);

    /// Read a page-aligned byte range `[offset, offset + length)` of a sealed
    /// run. The reader waits for IO on the driver through `context`.
    SpillRunReader openRunRange(SpillRunHandle handle, List<Type> types, long offset, long length, long bufferBytes, ExecutionContext context);

    /// Delete a sealed run and release its spill space. Idempotent.
    void deleteRun(SpillRunHandle handle);

    /// Backstop for task teardown, once every driver of the task has ended:
    /// release whatever runs, writers and readers the task left.
    void deleteTaskRuns(TaskId taskId);

    /// Whether reading the run now goes to remote storage.
    boolean isRemote(SpillRunHandle handle);

    /// How many remote runs one merge should read at a time, next to any number
    /// of local ones. At least two, because a merge needs that many. A remote
    /// reader needs larger buffers than its caller funds, and gets them only while
    /// there are few of them.
    int maxRemoteMergeFanIn();

    /// Wait, on the driver through `context`, until the run is in remote
    /// storage, and return what another worker needs to read it. From then on
    /// neither [#deleteRun] nor [#deleteTaskRuns] deletes the remote data. It
    /// belongs to whoever holds the descriptor, until an exclusive attach or
    /// [#deleteQueryRuns] deletes it. Idempotent. Storage that keeps its runs on
    /// the worker supports neither this nor [#attachRun].
    default SpillRunDescriptor publishRun(SpillRunHandle handle, ExecutionContext context)
    {
        return getOnlyElement(publishRuns(ImmutableList.of(handle), context));
    }

    /// Publish several runs, and return their descriptors in the same order. All
    /// of them need room under the remote spill limits at the same time. When this
    /// fails or is canceled, no run is published, and all of them still belong to
    /// their tasks. The only exception is a run that is deleted meanwhile, which
    /// may fail this after others are published.
    List<SpillRunDescriptor> publishRuns(List<SpillRunHandle> handles, ExecutionContext context);

    /// Make a published run readable here, without IO. The new handle belongs
    /// to the task, and works like that of a run written here.
    /// [#readerSerdeBufferBytes] goes by the codec of this node, so size readers of
    /// the run by the codec in its descriptor.
    SpillRunHandle attachRun(SpillRunDescriptor descriptor, List<Type> types, TaskId taskId, AttachMode mode);

    /// Backstop for the end of a query: release what the query left here, and
    /// delete the remote data of its published runs. `publishedRemoteKeys` are
    /// the keys from the descriptors, because storage does not remember them.
    /// Storage that publishes nothing leaves its runs to [#deleteTaskRuns].
    void deleteQueryRuns(QueryId queryId, Collection<String> publishedRemoteKeys);

    enum AttachMode
    {
        /// This is the run's only consumer, so deleting the attached run, also when
        /// its task ends, deletes the object, unless other runs share it.
        EXCLUSIVE,
        /// Others may read the run too, so only [#deleteQueryRuns] deletes its remote data.
        SHARED,
    }
}
