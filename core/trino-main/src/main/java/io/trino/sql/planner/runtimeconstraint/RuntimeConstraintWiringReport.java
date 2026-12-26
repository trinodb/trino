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

import com.google.common.collect.ImmutableList;
import io.trino.operator.RuntimeConstraintRequest;
import io.trino.sql.planner.plan.PlanFragmentId;
import io.trino.sql.planner.plan.PlanNodeId;

import java.util.List;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.regex.Pattern;

import static com.google.common.base.Preconditions.checkArgument;
import static com.google.common.collect.ImmutableList.toImmutableList;
import static java.util.Objects.requireNonNull;

/// How a task's operators take part in runtime constraints, which the task reports to the coordinator in its task info: the
/// sources whose contributions the coordinator unions, the requests that its remote exchanges send to the tasks producing
/// their rows, and which of the requests the coordinator sent the task's output applied or rejected.
public record RuntimeConstraintWiringReport(
        List<Source> sources,
        List<RemoteRequest> remoteRequests,
        List<RuntimeConstraintRequest> appliedOutputRequests,
        List<RuntimeConstraintRequest> rejectedOutputRequests)
{
    public static final RuntimeConstraintWiringReport EMPTY = new RuntimeConstraintWiringReport(ImmutableList.of(), ImmutableList.of(), ImmutableList.of(), ImmutableList.of());

    public RuntimeConstraintWiringReport
    {
        sources = ImmutableList.copyOf(requireNonNull(sources, "sources is null"));
        remoteRequests = ImmutableList.copyOf(requireNonNull(remoteRequests, "remoteRequests is null"));
        appliedOutputRequests = ImmutableList.copyOf(requireNonNull(appliedOutputRequests, "appliedOutputRequests is null"));
        rejectedOutputRequests = ImmutableList.copyOf(requireNonNull(rejectedOutputRequests, "rejectedOutputRequests is null"));
    }

    public record CollectedConstraint(RuntimeConstraintId constraintId)
    {
        public CollectedConstraint
        {
            requireNonNull(constraintId, "constraintId is null");
        }
    }

    /// A source of contributions to its constraints, one from each partition of the task's stage, which the coordinator
    /// unions once every partition contributed. A plan node may register further sources beside its own, each told apart
    /// by a `discriminator` of lowercase letters and digits. `maxRetainedBytes` bounds the source's union in place of the
    /// coordinator's default budget.
    public record Source(
            PlanNodeId sourceId,
            List<CollectedConstraint> constraints,
            Optional<String> discriminator,
            OptionalLong maxRetainedBytes)
    {
        private static final Pattern DISCRIMINATOR = Pattern.compile("[a-z0-9]+");

        public Source
        {
            requireNonNull(sourceId, "sourceId is null");
            constraints = ImmutableList.copyOf(requireNonNull(constraints, "constraints is null"));
            requireNonNull(discriminator, "discriminator is null");
            discriminator.ifPresent(value -> checkArgument(DISCRIMINATOR.matcher(value).matches(), "runtime constraint source discriminator must be lowercase letters and digits: %s", value));
            requireNonNull(maxRetainedBytes, "maxRetainedBytes is null");
            checkArgument(maxRetainedBytes.orElse(0) >= 0, "runtime constraint source maxRetainedBytes is negative");
        }

        public List<RuntimeConstraintId> constraintIds()
        {
            return constraints.stream()
                    .map(CollectedConstraint::constraintId)
                    .collect(toImmutableList());
        }
    }

    /// A request that a remote exchange sends to the tasks of the fragments producing its rows.
    public record RemoteRequest(List<PlanFragmentId> sourceFragmentIds, RuntimeConstraintRequest request)
    {
        public RemoteRequest
        {
            sourceFragmentIds = ImmutableList.copyOf(requireNonNull(sourceFragmentIds, "sourceFragmentIds is null"));
            checkArgument(!sourceFragmentIds.isEmpty(), "sourceFragmentIds is empty");
            requireNonNull(request, "request is null");
        }
    }
}
