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
package io.trino.operator;

import io.trino.sql.planner.runtimeconstraint.RuntimeConstraintId;
import io.trino.sql.planner.runtimeconstraint.RuntimeConstraintPayload;
import io.trino.sql.planner.runtimeconstraint.RuntimeConstraintSnapshot;
import io.trino.sql.planner.runtimeconstraint.RuntimeConstraintSubscriptions;

import java.util.Optional;
import java.util.concurrent.CompletableFuture;

import static io.trino.sql.planner.runtimeconstraint.RuntimeConstraintPublicationState.PENDING;
import static java.util.Objects.requireNonNull;

/// An engine operator's view of one runtime constraint at its physical boundary, for operators that consume payloads
/// themselves rather than through a connector `DynamicFilter`.
///
/// Values arrive after every transformation between the producer and this boundary. A snapshot's version is the
/// generation of its value: a consumer that installed a filter refines it in place when a newer version arrives. A
/// payload of a kind the consumer does not accept is still usable through its membership projection.
public final class RuntimeConstraintEndpoint
{
    private final RuntimeConstraintSubscriptions subscriptions;
    private final RuntimeConstraintId subscriptionId;
    private final RuntimeConstraintId constraintId;
    private final TaskRuntimeConstraintManager manager;

    RuntimeConstraintEndpoint(RuntimeConstraintSubscriptions subscriptions, RuntimeConstraintId subscriptionId, RuntimeConstraintId constraintId, TaskRuntimeConstraintManager manager)
    {
        this.subscriptions = requireNonNull(subscriptions, "subscriptions is null");
        this.subscriptionId = requireNonNull(subscriptionId, "subscriptionId is null");
        this.constraintId = requireNonNull(constraintId, "constraintId is null");
        this.manager = requireNonNull(manager, "manager is null");
    }

    /// The constraint as identified by its producer.
    public RuntimeConstraintId constraintId()
    {
        return constraintId;
    }

    public RuntimeConstraintProducerLocality producerLocality()
    {
        return manager.isProducedInTask(constraintId) ? RuntimeConstraintProducerLocality.SAME_TASK : RuntimeConstraintProducerLocality.OTHER_TASK;
    }

    /// Whether waiting for the constraint's first value can pay off: it is still pending, and it is not of a kind whose
    /// producer often depends on this consumer's output. Whether and how long to wait is the consumer's decision; a
    /// same-task producer usually completes much sooner than a remote one.
    public boolean isAwaitable()
    {
        return latest().map(snapshot -> snapshot.state() == PENDING).orElse(true) && !manager.isSoundInTask(constraintId);
    }

    /// The latest snapshot at this boundary, if one has arrived.
    public Optional<RuntimeConstraintSnapshot> latest()
    {
        return subscriptions.latest(subscriptionId);
    }

    /// Returns a future of the first snapshot newer than `afterVersion`, or of the terminal snapshot.
    public CompletableFuture<RuntimeConstraintSnapshot> waitForUpdate(long afterVersion)
    {
        return subscriptions.waitForUpdate(subscriptionId, afterVersion);
    }

    /// The latest payload, if it is of the given kind.
    public <T extends RuntimeConstraintPayload> Optional<T> payload(Class<T> kind)
    {
        return latest().flatMap(RuntimeConstraintSnapshot::payload).filter(kind::isInstance).map(kind::cast);
    }
}
