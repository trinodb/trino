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

import com.google.errorprone.annotations.concurrent.GuardedBy;
import io.trino.plugin.base.util.UncheckedCloseable;

import java.util.function.Supplier;

import static com.google.common.base.Preconditions.checkState;
import static java.util.Objects.requireNonNull;

/// The pipelines that can still create one join's probe operators, starting with the main pipeline.
/// Branches that share the probe add theirs, and the last to close lets go of the join.
final class ProbePipelines
{
    private final Runnable onLastClosed;
    private final Pipeline primary = new Pipeline();
    @GuardedBy("this")
    private int open = 1;

    ProbePipelines(Runnable onLastClosed)
    {
        this.onLastClosed = requireNonNull(onLastClosed, "onLastClosed is null");
    }

    /// The supplier retains what the probe reads before the last pipeline can close
    synchronized <T> T create(Supplier<T> probe)
    {
        checkState(open > 0, "Probe factory is closed");
        return probe.get();
    }

    /// Idempotent
    void closePrimary()
    {
        primary.close();
    }

    synchronized UncheckedCloseable add()
    {
        checkState(open > 0, "Probe factory is closed");
        open++;
        return new Pipeline();
    }

    private final class Pipeline
            implements UncheckedCloseable
    {
        @GuardedBy("ProbePipelines.this")
        private boolean closed;

        @Override
        public void close()
        {
            synchronized (ProbePipelines.this) {
                if (closed) {
                    return;
                }
                closed = true;
                open--;
                if (open > 0) {
                    return;
                }
            }
            onLastClosed.run();
        }
    }
}
