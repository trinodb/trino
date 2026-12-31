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

import io.trino.execution.TaskId;
import io.trino.execution.v2.ExecutionContext;
import io.trino.spi.type.Type;

import java.util.List;

/// Where operators write and read sealed spill runs. Operators only see run
/// handles, so a durable store can replace local disk without changing them.
/// [LocalSpillStorage] keeps the runs on local disk, and [TieredSpillStorage]
/// moves them on to object storage.
///
/// A writer or reader keeps the IO buffers its caller funds within
/// `bufferBytes`, next to the [#writerSerdeBufferBytes] or
/// [#readerSerdeBufferBytes] of its pages. The caller funds both until
/// `close()` returns: from a maintenance headroom ticket when writing a run or
/// merging runs into a run, and from its own query allocation when a final
/// merge emits output.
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
}
