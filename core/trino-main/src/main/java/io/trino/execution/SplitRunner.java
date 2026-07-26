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
package io.trino.execution;

import com.google.common.util.concurrent.ListenableFuture;
import io.airlift.units.Duration;
import io.opentelemetry.api.trace.Span;

import java.io.Closeable;
import java.util.List;

public interface SplitRunner
        extends Closeable
{
    int getPipelineId();

    Span getPipelineSpan();

    boolean isFinished();

    ListenableFuture<Void> processFor(Duration duration);

    // Reports what the last processFor call blocked on.
    default BlockedReason getBlockedReason()
    {
        return BlockedReason.OPERATOR;
    }

    /// When [#processFor] last returned an unfinished blocked future, the ids of the pipelines whose
    /// output this split is waiting on (e.g. the build pipeline a hash-join probe reads from, or
    /// every pipeline feeding a local exchange). The scheduler donates priority to those pipelines
    /// while this split is blocked so the dependency clears sooner. Empty when the block has no
    /// identifiable producer pipeline.
    default List<Integer> getBlockedProducerPipelines()
    {
        return List.of();
    }

    /// When [#processFor] last returned an unfinished blocked future, the ids of the producer tasks
    /// this split is waiting on over an exchange (e.g. the upstream-stage tasks feeding an exchange
    /// consumer). The scheduler donates priority to any that are co-located on this worker so they
    /// drain sooner. Empty when the block has no identifiable producer tasks.
    default List<TaskId> getBlockedProducerTasks()
    {
        return List.of();
    }

    String getInfo();

    @Override
    void close();

    // Declared in increasing precedence when several operators block at once.
    enum BlockedReason
    {
        // The pipeline source operator waits for input.
        SOURCE,
        // An operator between the source and the sink waits, such as a join probe waiting for its build.
        OPERATOR,
        // The pipeline sink waits for its consumer.
        OUTPUT,
        // An operator waits for memory or for revocation.
        MEMORY,
        /**/;

        /// A split blocked for this reason waits on work in flight, not on a consumer or another operator.
        public boolean isInFlight()
        {
            return switch (this) {
                case SOURCE, MEMORY -> true;
                case OUTPUT, OPERATOR -> false;
            };
        }
    }
}
