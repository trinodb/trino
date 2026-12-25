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
package io.trino.execution.buffer;

import io.airlift.units.DataSize;
import io.trino.execution.v2.memory.DynamicQueryBudget;
import io.trino.execution.v2.memory.MaintenanceHeadroom;
import io.trino.execution.v2.spill.SpillSegmentStore;
import io.trino.operator.SpillContext;

import java.util.Optional;
import java.util.function.Supplier;

import static com.google.common.base.Preconditions.checkArgument;
import static java.util.Objects.requireNonNull;

/// What an output buffer needs to spill.
///
/// @param spillContext charges the local spill of the task. IO threads use it concurrently, also after the task has ended.
/// @param budget the budget of the query, once a task has created it
/// @param headroom pays for the memory that writes use. With [MaintenanceHeadroom#NONE] nothing does.
/// @param targetSegmentSize how much output goes into one segment
/// @param maxInFlightSpillSize how much output may be waiting or being written before producers have to wait
public record OutputBufferSpill(
        SpillSegmentStore store,
        SpillContext spillContext,
        Supplier<Optional<DynamicQueryBudget>> budget,
        MaintenanceHeadroom headroom,
        DataSize targetSegmentSize,
        DataSize maxInFlightSpillSize)
{
    public OutputBufferSpill
    {
        requireNonNull(store, "store is null");
        requireNonNull(spillContext, "spillContext is null");
        requireNonNull(budget, "budget is null");
        requireNonNull(headroom, "headroom is null");
        requireNonNull(targetSegmentSize, "targetSegmentSize is null");
        requireNonNull(maxInFlightSpillSize, "maxInFlightSpillSize is null");
        checkArgument(targetSegmentSize.toBytes() > 0, "targetSegmentSize is zero");
        checkArgument(maxInFlightSpillSize.toBytes() > 0, "maxInFlightSpillSize is zero");
    }
}
