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
package io.trino.execution.v2;

import io.trino.execution.TaskId;
import io.trino.execution.v2.spill.SpillRunDescriptor;
import io.trino.execution.v2.spill.SpillRunHandle;
import io.trino.execution.v2.spill.SpillRunHints;
import io.trino.execution.v2.spill.SpillRunReader;
import io.trino.execution.v2.spill.SpillRunWriter;
import io.trino.execution.v2.spill.SpillStorage;
import io.trino.spi.QueryId;
import io.trino.spi.type.Type;

import java.util.Collection;
import java.util.List;

import static java.util.Objects.requireNonNull;

// Spill storage that passes every call on, so a test overrides only the call it intercepts
public class ForwardingSpillStorage
        implements SpillStorage
{
    private final SpillStorage delegate;

    public ForwardingSpillStorage(SpillStorage delegate)
    {
        this.delegate = requireNonNull(delegate, "delegate is null");
    }

    @Override
    public long writerSerdeBufferBytes(long pageBytes)
    {
        return delegate.writerSerdeBufferBytes(pageBytes);
    }

    @Override
    public long readerSerdeBufferBytes(long pageBytes)
    {
        return delegate.readerSerdeBufferBytes(pageBytes);
    }

    @Override
    public SpillRunWriter createRun(List<Type> types, long bufferBytes, SpillRunHints hints, ExecutionContext context)
    {
        return delegate.createRun(types, bufferBytes, hints, context);
    }

    @Override
    public SpillRunReader openRun(SpillRunHandle handle, List<Type> types, long bufferBytes, ExecutionContext context)
    {
        return delegate.openRun(handle, types, bufferBytes, context);
    }

    @Override
    public SpillRunReader openRunRange(SpillRunHandle handle, List<Type> types, long offset, long length, long bufferBytes, ExecutionContext context)
    {
        return delegate.openRunRange(handle, types, offset, length, bufferBytes, context);
    }

    @Override
    public void deleteRun(SpillRunHandle handle)
    {
        delegate.deleteRun(handle);
    }

    @Override
    public void deleteTaskRuns(TaskId taskId)
    {
        delegate.deleteTaskRuns(taskId);
    }

    @Override
    public boolean isRemote(SpillRunHandle handle)
    {
        return delegate.isRemote(handle);
    }

    @Override
    public int maxRemoteMergeFanIn()
    {
        return delegate.maxRemoteMergeFanIn();
    }

    @Override
    public List<SpillRunDescriptor> publishRuns(List<SpillRunHandle> handles, ExecutionContext context)
    {
        return delegate.publishRuns(handles, context);
    }

    @Override
    public SpillRunHandle attachRun(SpillRunDescriptor descriptor, List<Type> types, TaskId taskId, AttachMode mode)
    {
        return delegate.attachRun(descriptor, types, taskId, mode);
    }

    @Override
    public void deleteQueryRuns(QueryId queryId, Collection<String> publishedRemoteKeys)
    {
        delegate.deleteQueryRuns(queryId, publishedRemoteKeys);
    }
}
