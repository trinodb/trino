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
import io.trino.spi.connector.ColumnHandle;
import io.trino.spi.type.Type;
import io.trino.sql.ir.ComparisonOperator;
import io.trino.sql.planner.plan.PlanFragmentId;
import io.trino.sql.planner.plan.PlanNodeId;

import java.util.List;
import java.util.Optional;
import java.util.OptionalLong;

import static java.util.Objects.requireNonNull;

public record RuntimeConstraintWiringReport(
        List<ScanWiring> scans,
        List<Source> sources,
        List<RemoteRequest> remoteRequests,
        List<RuntimeConstraintRequest> appliedOutputRequests,
        List<RuntimeConstraintRequest> rejectedOutputRequests,
        List<RuntimeConstraintSubscription> subscriptions,
        List<RuntimeConstraintSubscription.Input> subscriptionInputs)
{
    public static final RuntimeConstraintWiringReport EMPTY = new RuntimeConstraintWiringReport(ImmutableList.of(), ImmutableList.of(), ImmutableList.of(), ImmutableList.of(), ImmutableList.of());

    public RuntimeConstraintWiringReport(List<ScanWiring> scans)
    {
        this(scans, ImmutableList.of(), ImmutableList.of(), ImmutableList.of(), ImmutableList.of());
    }

    public RuntimeConstraintWiringReport(List<ScanWiring> scans, List<Source> sources)
    {
        this(scans, sources, ImmutableList.of(), ImmutableList.of(), ImmutableList.of());
    }

    public RuntimeConstraintWiringReport(List<ScanWiring> scans, List<Source> sources, List<RemoteRequest> remoteRequests)
    {
        this(scans, sources, remoteRequests, ImmutableList.of(), ImmutableList.of());
    }

    public RuntimeConstraintWiringReport(
            List<ScanWiring> scans,
            List<Source> sources,
            List<RemoteRequest> remoteRequests,
            List<RuntimeConstraintRequest> appliedOutputRequests)
    {
        this(scans, sources, remoteRequests, appliedOutputRequests, ImmutableList.of());
    }

    public RuntimeConstraintWiringReport(
            List<ScanWiring> scans,
            List<Source> sources,
            List<RemoteRequest> remoteRequests,
            List<RuntimeConstraintRequest> appliedOutputRequests,
            List<RuntimeConstraintRequest> rejectedOutputRequests)
    {
        this(scans, sources, remoteRequests, appliedOutputRequests, rejectedOutputRequests, ImmutableList.of(), ImmutableList.of());
    }

    public RuntimeConstraintWiringReport
    {
        subscriptions = subscriptions == null ? ImmutableList.of() : ImmutableList.copyOf(subscriptions);
        subscriptionInputs = subscriptionInputs == null ? ImmutableList.of() : ImmutableList.copyOf(subscriptionInputs);
        scans = ImmutableList.copyOf(requireNonNull(scans, "scans is null"));
        sources = ImmutableList.copyOf(requireNonNull(sources, "sources is null"));
        remoteRequests = remoteRequests == null ? ImmutableList.of() : ImmutableList.copyOf(remoteRequests);
        appliedOutputRequests = appliedOutputRequests == null ? ImmutableList.of() : ImmutableList.copyOf(appliedOutputRequests);
        rejectedOutputRequests = rejectedOutputRequests == null ? ImmutableList.of() : ImmutableList.copyOf(rejectedOutputRequests);
    }

    public record CollectedConstraint(RuntimeConstraintId constraintId, RuntimeConstraintKind kind, ComparisonOperator operator, boolean nullAllowed, int collectedLaneIndex)
    {
        public CollectedConstraint(RuntimeConstraintId constraintId, int collectedLaneIndex)
        {
            this(constraintId, ComparisonOperator.EQUAL, false, collectedLaneIndex);
        }

        public CollectedConstraint(RuntimeConstraintId constraintId, ComparisonOperator operator, boolean nullAllowed, int collectedLaneIndex)
        {
            this(constraintId, RuntimeConstraintKind.MEMBERSHIP, operator, nullAllowed, collectedLaneIndex);
        }

        public CollectedConstraint
        {
            requireNonNull(constraintId, "constraintId is null");
            requireNonNull(kind, "kind is null");
            requireNonNull(operator, "operator is null");
            if (collectedLaneIndex < 0) {
                throw new IllegalArgumentException("collectedLaneIndex is negative");
            }
        }
    }

    /// A collection source. `completeWithinTask` states that the task's own contribution covers every row that the
    /// task's consumers of these constraints can match, so they may use it before the distributed result completes. A
    /// partitioned join build qualifies: the task's probe rows are in its build's key partition. Collection relocated to
    /// a fragment's output does not. A plan node may register further sources beside its own, each told apart by a
    /// `discriminator` of lowercase letters and digits. `maxRetainedBytes` bounds the source's collected value in place of
    /// the coordinator's default per-constraint budget.
    public record Source(
            PlanNodeId sourceId,
            List<CollectedConstraint> constraints,
            List<Type> types,
            DistributedCompletionPolicy completionPolicy,
            boolean replicated,
            boolean completeWithinTask,
            Optional<String> discriminator,
            OptionalLong maxRetainedBytes)
    {
        public Source(PlanNodeId sourceId, List<CollectedConstraint> constraints, List<Type> types)
        {
            this(sourceId, constraints, types, DistributedCompletionPolicy.UNION_ALL_PARTITIONS);
        }

        public Source(PlanNodeId sourceId, List<CollectedConstraint> constraints, List<Type> types, DistributedCompletionPolicy completionPolicy)
        {
            this(sourceId, constraints, types, completionPolicy, completionPolicy == DistributedCompletionPolicy.EQUIVALENT_REPLICAS);
        }

        public Source(PlanNodeId sourceId, List<CollectedConstraint> constraints, List<Type> types, DistributedCompletionPolicy completionPolicy, boolean replicated)
        {
            this(sourceId, constraints, types, completionPolicy, replicated, completionPolicy == DistributedCompletionPolicy.EQUIVALENT_REPLICAS);
        }

        public Source(PlanNodeId sourceId, List<CollectedConstraint> constraints, List<Type> types, DistributedCompletionPolicy completionPolicy, boolean replicated, boolean completeWithinTask)
        {
            this(sourceId, constraints, types, completionPolicy, replicated, completeWithinTask, Optional.empty(), OptionalLong.empty());
        }

        public Source
        {
            requireNonNull(sourceId, "sourceId is null");
            constraints = ImmutableList.copyOf(requireNonNull(constraints, "constraints is null"));
            types = ImmutableList.copyOf(requireNonNull(types, "types is null"));
            completionPolicy = completionPolicy == null ? DistributedCompletionPolicy.UNION_ALL_PARTITIONS : completionPolicy;
            int laneCount = types.size();
            if (constraints.stream().anyMatch(constraint -> constraint.collectedLaneIndex() >= laneCount)) {
                throw new IllegalArgumentException("runtime constraint source lane index is out of bounds");
            }
            discriminator = discriminator == null ? Optional.empty() : discriminator;
            if (discriminator.isPresent() && !discriminator.get().matches("[a-z0-9]+")) {
                throw new IllegalArgumentException("runtime constraint source discriminator must be lowercase letters and digits: " + discriminator.get());
            }
            maxRetainedBytes = maxRetainedBytes == null ? OptionalLong.empty() : maxRetainedBytes;
            if (maxRetainedBytes.orElse(0) < 0) {
                throw new IllegalArgumentException("runtime constraint source maxRetainedBytes is negative");
            }
        }

        public List<RuntimeConstraintId> constraintIds()
        {
            return constraints.stream().map(CollectedConstraint::constraintId).toList();
        }
    }

    public record ScanWiring(PlanNodeId scanId, List<Binding> bindings)
    {
        public ScanWiring
        {
            requireNonNull(scanId, "scanId is null");
            bindings = ImmutableList.copyOf(requireNonNull(bindings, "bindings is null"));
        }
    }

    /// Binds a constraint to scan columns: `column` for the first lane and `additionalColumns` for the further lanes of
    /// a tuple request.
    public record Binding(RuntimeConstraintRequest request, ColumnHandle column, List<ColumnHandle> additionalColumns)
    {
        public Binding(RuntimeConstraintId constraintId, ColumnHandle column)
        {
            this(new RuntimeConstraintRequest(constraintId, 0), column);
        }

        public Binding(RuntimeConstraintRequest request, ColumnHandle column)
        {
            this(request, column, ImmutableList.of());
        }

        public Binding
        {
            requireNonNull(request, "request is null");
            if (!request.isConstraint()) {
                throw new IllegalArgumentException("scan binding must contain a constraint request");
            }
            requireNonNull(column, "column is null");
            additionalColumns = additionalColumns == null ? ImmutableList.of() : ImmutableList.copyOf(additionalColumns);
            if (additionalColumns.size() != request.channels().size() - 1) {
                throw new IllegalArgumentException("scan binding must have a column for every lane");
            }
        }

        /// Every lane's column, in order.
        public List<ColumnHandle> columns()
        {
            return ImmutableList.<ColumnHandle>builder().add(column).addAll(additionalColumns).build();
        }

        public RuntimeConstraintId constraintId()
        {
            return request.constraintId();
        }
    }

    public record RemoteRequest(List<PlanFragmentId> sourceFragmentIds, RuntimeConstraintRequest request)
    {
        public RemoteRequest
        {
            sourceFragmentIds = ImmutableList.copyOf(requireNonNull(sourceFragmentIds, "sourceFragmentIds is null"));
            if (sourceFragmentIds.isEmpty()) {
                throw new IllegalArgumentException("sourceFragmentIds is empty");
            }
            requireNonNull(request, "request is null");
        }
    }
}
