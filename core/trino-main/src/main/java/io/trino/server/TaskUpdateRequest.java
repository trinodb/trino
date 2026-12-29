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
package io.trino.server;

import com.fasterxml.jackson.annotation.JsonInclude;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import io.airlift.slice.Slice;
import io.opentelemetry.api.trace.Span;
import io.trino.SessionRepresentation;
import io.trino.execution.SaltedKeys;
import io.trino.execution.SplitAssignment;
import io.trino.execution.TaskInitialization;
import io.trino.execution.buffer.OutputBuffers;
import io.trino.metadata.SessionPropertyManager;
import io.trino.operator.RuntimeConstraintRequest;
import io.trino.spi.connector.ConnectorTableCredentials;
import io.trino.spi.predicate.Domain;
import io.trino.sql.planner.PlanFragment;
import io.trino.sql.planner.plan.DynamicFilterId;
import io.trino.sql.planner.plan.PlanNodeId;
import io.trino.sql.planner.runtimeconstraint.RuntimeConstraintUpdateBatch;

import java.util.List;
import java.util.Map;
import java.util.Optional;

import static com.fasterxml.jackson.annotation.JsonInclude.Include.NON_EMPTY;
import static com.google.common.base.MoreObjects.toStringHelper;
import static com.google.common.base.Preconditions.checkArgument;
import static java.util.Objects.requireNonNull;

/**
 * @param initialState what the worker needs to create the task, present until the worker acknowledges it
 * @param outputIds the output buffers, absent when the worker acknowledged the current version
 */
public record TaskUpdateRequest(
        Optional<InitialState> initialState,
        @JsonInclude(NON_EMPTY) List<SplitAssignment> splitAssignments,
        Optional<OutputBuffers> outputIds,
        @JsonInclude(NON_EMPTY) Map<DynamicFilterId, Domain> dynamicFilterDomains,
        Optional<SaltedKeys> saltedKeys,
        boolean speculative,
        @JsonInclude(NON_EMPTY) List<RuntimeConstraintRequest> runtimeConstraintWiringRequests,
        Optional<RuntimeConstraintUpdateBatch> runtimeConstraintUpdates,
        long runtimeConstraintContributionAcknowledgement)
{
    public TaskUpdateRequest
    {
        requireNonNull(initialState, "initialState is null");
        splitAssignments = splitAssignments == null ? ImmutableList.of() : ImmutableList.copyOf(splitAssignments);
        requireNonNull(outputIds, "outputIds is null");
        dynamicFilterDomains = dynamicFilterDomains == null ? ImmutableMap.of() : ImmutableMap.copyOf(dynamicFilterDomains);
        requireNonNull(saltedKeys, "saltedKeys is null");
        runtimeConstraintWiringRequests = runtimeConstraintWiringRequests == null ? ImmutableList.of() : ImmutableList.copyOf(runtimeConstraintWiringRequests);
        requireNonNull(runtimeConstraintUpdates, "runtimeConstraintUpdates is null");
        checkArgument(runtimeConstraintContributionAcknowledgement >= 0, "runtimeConstraintContributionAcknowledgement is negative");
    }

    @Override
    public String toString()
    {
        return toStringHelper(this)
                .add("initialState", initialState)
                .add("splitAssignments", splitAssignments)
                .add("outputIds", outputIds)
                .add("dynamicFilterDomains", dynamicFilterDomains)
                .add("saltedKeysVersion", saltedKeys.map(SaltedKeys::version))
                .add("speculative", speculative)
                .add("runtimeConstraintWiringRequests", runtimeConstraintWiringRequests)
                .add("runtimeConstraintUpdates", runtimeConstraintUpdates)
                .add("runtimeConstraintContributionAcknowledgement", runtimeConstraintContributionAcknowledgement)
                .toString();
    }

    /**
     * @param extraCredentials extraCredentials is stored separately from SessionRepresentation to avoid being leaked
     */
    public record InitialState(
            SessionRepresentation session,
            Map<String, String> extraCredentials,
            Optional<Slice> exchangeEncryptionKey,
            Span stageSpan,
            PlanFragment fragment,
            Map<PlanNodeId, ConnectorTableCredentials> tableCredentials)
    {
        public InitialState
        {
            requireNonNull(session, "session is null");
            extraCredentials = ImmutableMap.copyOf(extraCredentials);
            requireNonNull(exchangeEncryptionKey, "exchangeEncryptionKey is null");
            requireNonNull(stageSpan, "stageSpan is null");
            requireNonNull(fragment, "fragment is null");
            tableCredentials = ImmutableMap.copyOf(tableCredentials);
        }

        public TaskInitialization toTaskInitialization(SessionPropertyManager sessionPropertyManager)
        {
            return new TaskInitialization(
                    session.toSession(sessionPropertyManager, extraCredentials, exchangeEncryptionKey),
                    stageSpan,
                    fragment,
                    tableCredentials);
        }

        @Override
        public String toString()
        {
            return toStringHelper(this)
                    .add("session", session)
                    .add("extraCredentials", extraCredentials.keySet())
                    .add("exchangeEncryptionKey", exchangeEncryptionKey.map(_ -> "[REDACTED]"))
                    .add("fragment", fragment)
                    .toString();
        }
    }
}
