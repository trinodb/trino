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
package io.trino.sql.planner.runtimeconstraint;

import com.google.errorprone.annotations.Immutable;

import java.util.OptionalLong;

import static com.google.common.base.Preconditions.checkArgument;
import static java.util.Objects.requireNonNull;

@Immutable
public record RuntimeConstraintContribution(
        ProducerGroupId groupId,
        ProducerBindingId bindingId,
        int logicalPartitionId,
        int taskAttemptId,
        long version,
        RuntimeConstraintPayload payload,
        OptionalLong maxRetainedBytes)
{
    public RuntimeConstraintContribution(
            ProducerGroupId groupId,
            ProducerBindingId bindingId,
            int logicalPartitionId,
            int taskAttemptId,
            long version,
            RuntimeConstraintPayload payload)
    {
        this(groupId, bindingId, logicalPartitionId, taskAttemptId, version, payload, OptionalLong.empty());
    }

    /// `maxRetainedBytes` is the budget of the contribution's source, which bounds the contribution before the source is
    /// registered with the coordinator.
    public RuntimeConstraintContribution
    {
        requireNonNull(groupId, "groupId is null");
        requireNonNull(bindingId, "bindingId is null");
        checkArgument(logicalPartitionId >= 0, "logicalPartitionId is negative");
        checkArgument(taskAttemptId >= 0, "taskAttemptId is negative");
        checkArgument(version > 0, "version must be positive");
        requireNonNull(payload, "payload is null");
        maxRetainedBytes = maxRetainedBytes == null ? OptionalLong.empty() : maxRetainedBytes;
        checkArgument(maxRetainedBytes.orElse(0) >= 0, "maxRetainedBytes is negative");
    }
}
