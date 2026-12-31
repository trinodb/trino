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

import java.net.URI;
import java.util.Optional;

import static com.google.common.base.Preconditions.checkArgument;
import static io.trino.sql.planner.runtimeconstraint.RuntimeConstraintPublicationState.FINAL;
import static io.trino.sql.planner.runtimeconstraint.RuntimeConstraintPublicationState.PENDING;
import static java.util.Objects.requireNonNull;

/// A snapshot as a task update carries it. A FINAL snapshot names where the task fetches its payload's binary form and how
/// large that is, so a task update never carries a filter.
@Immutable
public record RuntimeConstraintSnapshotReference(
        RuntimeConstraintId constraintId,
        long generation,
        long version,
        RuntimeConstraintPublicationState state,
        Optional<URI> payloadLocation,
        long payloadSizeInBytes)
{
    public RuntimeConstraintSnapshotReference
    {
        requireNonNull(constraintId, "constraintId is null");
        checkArgument(generation >= 0, "generation is negative");
        checkArgument(version >= 0, "version is negative");
        requireNonNull(state, "state is null");
        checkArgument(state != PENDING, "transported runtime constraint snapshot is pending");
        requireNonNull(payloadLocation, "payloadLocation is null");
        checkArgument(state.hasPayload() == payloadLocation.isPresent(), "only final snapshots have a payload location");
        checkArgument(payloadLocation.isPresent() ? payloadSizeInBytes > 0 : payloadSizeInBytes == 0, "invalid payload size: %s", payloadSizeInBytes);
    }

    /// The reference of a terminal snapshot without a payload, which carries the whole snapshot.
    public static RuntimeConstraintSnapshotReference terminal(RuntimeConstraintSnapshot snapshot)
    {
        checkArgument(snapshot.state() != FINAL, "final snapshot has a payload");
        return new RuntimeConstraintSnapshotReference(snapshot.constraintId(), snapshot.generation(), snapshot.version(), snapshot.state(), Optional.empty(), 0);
    }

    public static RuntimeConstraintSnapshotReference finalSnapshot(
            RuntimeConstraintId constraintId,
            long generation,
            long version,
            URI payloadLocation,
            long payloadSizeInBytes)
    {
        return new RuntimeConstraintSnapshotReference(constraintId, generation, version, FINAL, Optional.of(payloadLocation), payloadSizeInBytes);
    }
}
