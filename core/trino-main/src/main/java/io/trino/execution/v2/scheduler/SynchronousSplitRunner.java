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
package io.trino.execution.v2.scheduler;

import com.google.common.util.concurrent.ListenableFuture;
import io.airlift.units.Duration;
import io.trino.execution.SplitRunner;

/// A split that keeps its stack across waits. Only the thread-per-driver executor can run it.
public interface SynchronousSplitRunner
        extends SplitRunner
{
    /// Start the scheduler on the split thread and close it before publishing final driver statistics.
    void run(DriverScheduler.Factory schedulerFactory);

    @Override
    default ListenableFuture<Void> processFor(Duration duration)
    {
        throw new UnsupportedOperationException("Synchronous splits require the thread-per-driver executor");
    }
}
