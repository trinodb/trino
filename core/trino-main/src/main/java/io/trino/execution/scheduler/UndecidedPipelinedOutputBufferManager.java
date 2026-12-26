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
package io.trino.execution.scheduler;

import com.google.errorprone.annotations.ThreadSafe;
import com.google.errorprone.annotations.concurrent.GuardedBy;
import io.airlift.units.DataSize;
import io.trino.execution.buffer.PipelinedOutputBuffers;
import io.trino.execution.buffer.PipelinedOutputBuffers.OutputBufferId;
import jakarta.annotation.Nullable;

import java.util.Set;

import static com.google.common.base.Preconditions.checkState;
import static io.trino.execution.buffer.PipelinedOutputBuffers.createUndecided;
import static java.util.Objects.requireNonNull;

/**
 * The output buffers of a stage that starts before the type of its output is chosen.
 */
@ThreadSafe
class UndecidedPipelinedOutputBufferManager
        implements PipelinedOutputBufferManager
{
    private final PipelinedOutputBuffers undecided;
    @GuardedBy("this")
    @Nullable
    private PipelinedOutputBufferManager chosen;

    public UndecidedPipelinedOutputBufferManager(DataSize broadcastLimit)
    {
        this.undecided = createUndecided(broadcastLimit);
    }

    public synchronized void choose(PipelinedOutputBufferManager chosen)
    {
        checkState(this.chosen == null, "Output type is already chosen");
        this.chosen = requireNonNull(chosen, "chosen is null");
    }

    @Override
    public void addOutputBuffer(OutputBufferId newBuffer)
    {
        PipelinedOutputBufferManager chosen = getChosen();
        checkState(chosen != null, "Output type is not chosen");
        chosen.addOutputBuffer(newBuffer);
    }

    @Override
    public void noMoreBuffers()
    {
        // A reader that is canceled before the choice never had a buffer
        PipelinedOutputBufferManager chosen = getChosen();
        if (chosen != null) {
            chosen.noMoreBuffers();
        }
    }

    @Override
    public void abandonBuffers(Set<OutputBufferId> bufferIds)
    {
        PipelinedOutputBufferManager chosen = getChosen();
        checkState(chosen != null, "Output type is not chosen");
        chosen.abandonBuffers(bufferIds);
    }

    @Override
    public PipelinedOutputBuffers getOutputBuffers()
    {
        PipelinedOutputBufferManager chosen = getChosen();
        if (chosen == null) {
            return undecided;
        }
        return chosen.getOutputBuffers();
    }

    @Nullable
    private synchronized PipelinedOutputBufferManager getChosen()
    {
        return chosen;
    }
}
