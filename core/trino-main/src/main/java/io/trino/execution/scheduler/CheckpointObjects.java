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

import com.google.common.collect.ImmutableList;
import com.google.errorprone.annotations.concurrent.GuardedBy;
import io.trino.execution.buffer.CheckpointSegment;
import io.trino.execution.v2.spill.SpillSegmentStore;

import java.util.HashSet;
import java.util.List;
import java.util.Set;

import static com.google.common.collect.ImmutableList.toImmutableList;
import static java.util.Objects.requireNonNull;

/**
 * Deletes what a query has written to checkpoints when the query is done. That includes checkpoints that no task has read, because
 * the region that wrote them failed afterward.
 */
class CheckpointObjects
{
    private final SpillSegmentStore store;

    @GuardedBy("this")
    private final Set<String> remoteKeys = new HashSet<>();
    @GuardedBy("this")
    private boolean closed;

    CheckpointObjects(SpillSegmentStore store)
    {
        this.store = requireNonNull(store, "store is null");
    }

    void add(List<CheckpointSegment> segments)
    {
        List<String> keys = segments.stream()
                .map(segment -> segment.getDescriptor().remoteKey())
                .collect(toImmutableList());
        synchronized (this) {
            if (!closed) {
                remoteKeys.addAll(keys);
                return;
            }
        }
        store.deletePublishedObjects(keys);
    }

    void close()
    {
        List<String> keys;
        synchronized (this) {
            closed = true;
            keys = ImmutableList.copyOf(remoteKeys);
            remoteKeys.clear();
        }
        store.deletePublishedObjects(keys);
    }
}
