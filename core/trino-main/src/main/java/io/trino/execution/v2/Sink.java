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

import io.trino.plugin.base.util.UncheckedCloseable;

import java.util.OptionalInt;

/**
 * The driver binds its sink last and starts it before reading the source.
 * Use ExecutionContext for waits. False from emit stops the pipeline and
 * relinquishes finish. Record output after projection or serialization.
 */
@FunctionalInterface
public interface Sink
        extends UncheckedCloseable
{
    /**
     * Called once after binding. A partitioned build uses its reader's
     * queue index because drivers can bind their sinks in a different order.
     */
    default void start(OptionalInt localPartition)
    {
        start();
    }

    /**
     * Register any downstream stop signal here, before the first source wait.
     */
    default void start() {}

    /// Consume synchronously, or copy and charge any values retained across calls.
    boolean emit(Batch input);

    /// Publish completed rows before a source wait without finishing the sink.
    default void flush() {}

    /// Wait until the sink can accept output, calling beforeWait before blocking.
    default void awaitCapacity(Runnable beforeWait) {}

    /**
     * Called once after successful upstream completion, including empty input.
     * Complete pending work before returning.
     */
    default void finish() {}

    /**
     * Always called. Cleanup must also handle partial startup and abort.
     */
    @Override
    default void close() {}
}
