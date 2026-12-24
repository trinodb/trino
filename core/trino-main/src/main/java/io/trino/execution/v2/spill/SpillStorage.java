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
import io.trino.spi.QueryId;
import io.trino.spi.type.Type;

import java.util.List;

/// Where operators write and read sealed spill runs. Operators only see run
/// handles, so a durable store can replace local disk without changing them.
///
/// A writer or reader keeps its buffers within `bufferBytes`. The caller
/// funds them until `close()` returns: from a maintenance headroom ticket
/// when writing a run or merging runs into a run, and from its own query
/// allocation when a final merge emits output.
public interface SpillStorage
{
    /// Start a run. The writer waits for IO on the driver through `context`.
    SpillRunWriter createRun(QueryId queryId, List<Type> types, long bufferBytes, ExecutionContext context);

    /// Read a sealed run. The reader waits for IO on the driver through
    /// `context`.
    SpillRunReader openRun(SpillRunHandle handle, List<Type> types, long bufferBytes, ExecutionContext context);

    /// Read a page-aligned byte range `[offset, offset + length)` of a sealed
    /// run. The reader waits for IO on the driver through `context`.
    default SpillRunReader openRunRange(SpillRunHandle handle, List<Type> types, long offset, long length, long bufferBytes, ExecutionContext context)
    {
        throw new UnsupportedOperationException("Range reads are not supported");
    }

    /// Delete a sealed run and release its spill space. Idempotent.
    void deleteRun(SpillRunHandle handle);

    /// Backstop for task teardown, once every driver of the task has ended:
    /// release whatever runs, writers and readers the task left. Storage that
    /// tracks nothing per task has nothing to release.
    default void deleteTaskRuns(TaskId taskId) {}
}
