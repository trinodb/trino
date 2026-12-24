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

import io.trino.metadata.Split;
import io.trino.plugin.base.util.UncheckedCloseable;

import java.util.Optional;
import java.util.OptionalInt;

import static com.google.common.base.Preconditions.checkArgument;

/**
 * One driver owns this source. Bind resources in the factory and defer reads
 * to start or produce. Use {@link ExecutionContext} for waits and checkpoints.
 * Framework calls can unwind start or batch production. Propagate exceptions
 * and release temporary resources in finally or try-with-resources.
 */
@FunctionalInterface
public interface Source
        extends UncheckedCloseable
{
    /**
     * A reader of a single local exchange queue reports the index it
     * claimed at binding. Available before start, even for empty input.
     */
    default OptionalInt localPartition()
    {
        return OptionalInt.empty();
    }

    /**
     * Called once before the first read. A scan receives its one partitioned
     * split here. Remote locations are delivered separately to the pipeline.
     */
    default void start(Optional<Split> split)
    {
        checkArgument(split.isEmpty(), "Source does not accept a split");
    }

    /// Checkpoint between batches. Finish one synchronous delivery before advancing the
    /// reader or reusing its buffers. Return on successful EOF or the first false emit.
    void produce(OperatorOutput output);

    /// Surface any stored failure before the driver abandons this input.
    /// May be called before start. Do not poll or wait for another batch.
    default void checkForFailure() {}

    /// Release all owned resources. Called once, even before start or
    /// after a partially completed read.
    @Override
    default void close() {}
}
