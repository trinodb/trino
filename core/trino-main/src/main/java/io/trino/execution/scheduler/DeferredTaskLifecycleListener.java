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
import io.trino.execution.RemoteTask;
import io.trino.sql.planner.plan.PlanFragmentId;
import jakarta.annotation.Nullable;

import java.util.ArrayList;
import java.util.List;
import java.util.function.Consumer;

import static com.google.common.base.Preconditions.checkState;
import static java.util.Objects.requireNonNull;

/**
 * Records the task events of a stage until the stage that reads its output is known, which then gets every event
 * once and in order.
 */
@ThreadSafe
final class DeferredTaskLifecycleListener
        implements TaskLifecycleListener
{
    @GuardedBy("this")
    private final List<Consumer<TaskLifecycleListener>> events = new ArrayList<>();
    @GuardedBy("this")
    @Nullable
    private TaskLifecycleListener listener;

    @Override
    public void taskCreated(PlanFragmentId fragmentId, RemoteTask task)
    {
        notify(listener -> listener.taskCreated(fragmentId, task));
    }

    @Override
    public void noMoreTasks(PlanFragmentId fragmentId)
    {
        notify(listener -> listener.noMoreTasks(fragmentId));
    }

    private synchronized void notify(Consumer<TaskLifecycleListener> event)
    {
        if (listener == null) {
            events.add(event);
        }
        else {
            event.accept(listener);
        }
    }

    // An event that arrives meanwhile waits, so that it cannot overtake the recorded ones
    public synchronized void connect(TaskLifecycleListener listener)
    {
        checkState(this.listener == null, "Already connected");
        this.listener = requireNonNull(listener, "listener is null");
        events.forEach(event -> event.accept(listener));
        events.clear();
    }
}
