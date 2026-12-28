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

import com.fasterxml.jackson.annotation.JsonCreator;
import com.fasterxml.jackson.annotation.JsonIgnore;
import com.fasterxml.jackson.annotation.JsonProperty;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import io.airlift.slice.Slice;
import io.opentelemetry.api.trace.Span;
import io.trino.SessionRepresentation;
import io.trino.execution.SplitAssignment;
import io.trino.execution.buffer.OutputBuffers;
import io.trino.spi.connector.ConnectorTableCredentials;
import io.trino.spi.predicate.Domain;
import io.trino.sql.planner.PlanFragment;
import io.trino.sql.planner.plan.DynamicFilterId;
import io.trino.sql.planner.plan.PlanNodeId;

import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.function.Function;

import static com.google.common.base.MoreObjects.toStringHelper;
import static com.google.common.base.Preconditions.checkArgument;
import static java.util.Objects.requireNonNull;

/**
 * Request to create or update a remote task.
 * {@code extraCredentials} is stored separately from {@link SessionRepresentation} to avoid being leaked.
 */
public final class TaskUpdateRequest
{
    private final SessionRepresentation session;
    private final Map<String, String> extraCredentials;
    private final Span stageSpan;
    private final Optional<PlanFragment> fragment;
    private final Optional<SerializedPlanFragment> serializedFragment;
    private final Map<PlanNodeId, ConnectorTableCredentials> tableCredentials;
    private final List<SplitAssignment> splitAssignments;
    private final OutputBuffers outputIds;
    private final Map<DynamicFilterId, Domain> dynamicFilterDomains;
    private final Optional<Slice> exchangeEncryptionKey;
    private final boolean speculative;

    @JsonCreator
    public TaskUpdateRequest(
            @JsonProperty("session") SessionRepresentation session,
            @JsonProperty("extraCredentials") Map<String, String> extraCredentials,
            @JsonProperty("stageSpan") Span stageSpan,
            @JsonProperty("fragment") Optional<PlanFragment> fragment,
            @JsonProperty("tableCredentials") Map<PlanNodeId, ConnectorTableCredentials> tableCredentials,
            @JsonProperty("splitAssignments") List<SplitAssignment> splitAssignments,
            @JsonProperty("outputIds") OutputBuffers outputIds,
            @JsonProperty("dynamicFilterDomains") Map<DynamicFilterId, Domain> dynamicFilterDomains,
            @JsonProperty("exchangeEncryptionKey") Optional<Slice> exchangeEncryptionKey,
            @JsonProperty("speculative") boolean speculative)
    {
        this(session,
                extraCredentials,
                stageSpan,
                fragment,
                Optional.empty(),
                tableCredentials,
                splitAssignments,
                outputIds,
                dynamicFilterDomains,
                exchangeEncryptionKey,
                speculative);
    }

    private TaskUpdateRequest(
            SessionRepresentation session,
            Map<String, String> extraCredentials,
            Span stageSpan,
            Optional<PlanFragment> fragment,
            Optional<SerializedPlanFragment> serializedFragment,
            Map<PlanNodeId, ConnectorTableCredentials> tableCredentials,
            List<SplitAssignment> splitAssignments,
            OutputBuffers outputIds,
            Map<DynamicFilterId, Domain> dynamicFilterDomains,
            Optional<Slice> exchangeEncryptionKey,
            boolean speculative)
    {
        this.session = requireNonNull(session, "session is null");
        this.extraCredentials = requireNonNull(extraCredentials, "extraCredentials is null");
        this.stageSpan = requireNonNull(stageSpan, "stageSpan is null");
        this.fragment = requireNonNull(fragment, "fragment is null");
        this.serializedFragment = requireNonNull(serializedFragment, "serializedFragment is null");
        checkArgument(serializedFragment.isEmpty() || fragment.isPresent(), "serializedFragment requires fragment to be present");
        this.tableCredentials = ImmutableMap.copyOf(tableCredentials);
        this.splitAssignments = ImmutableList.copyOf(splitAssignments);
        this.outputIds = requireNonNull(outputIds, "outputIds is null");
        this.dynamicFilterDomains = ImmutableMap.copyOf(dynamicFilterDomains);
        this.exchangeEncryptionKey = requireNonNull(exchangeEncryptionKey, "exchangeEncryptionKey is null");
        this.speculative = speculative;
    }

    public static TaskUpdateRequest withSerializedFragment(
            SessionRepresentation session,
            Map<String, String> extraCredentials,
            Span stageSpan,
            Optional<PlanFragment> fragment,
            Optional<SerializedPlanFragment> serializedFragment,
            Map<PlanNodeId, ConnectorTableCredentials> tableCredentials,
            List<SplitAssignment> splitAssignments,
            OutputBuffers outputIds,
            Map<DynamicFilterId, Domain> dynamicFilterDomains,
            Optional<Slice> exchangeEncryptionKey,
            boolean speculative)
    {
        return new TaskUpdateRequest(
                session,
                extraCredentials,
                stageSpan,
                fragment,
                serializedFragment,
                tableCredentials,
                splitAssignments,
                outputIds,
                dynamicFilterDomains,
                exchangeEncryptionKey,
                speculative);
    }

    @JsonProperty
    public SessionRepresentation session()
    {
        return session;
    }

    @JsonProperty
    public Map<String, String> extraCredentials()
    {
        return extraCredentials;
    }

    @JsonProperty
    public Span stageSpan()
    {
        return stageSpan;
    }

    @JsonIgnore
    public Optional<PlanFragment> fragment()
    {
        return fragment;
    }

    @JsonProperty("fragment")
    public Optional<Object> fragmentForSerialization()
    {
        if (serializedFragment.isPresent()) {
            return Optional.of(serializedFragment.get().getSerializedJson());
        }
        return fragment.map(Function.identity());
    }

    @JsonProperty
    public Map<PlanNodeId, ConnectorTableCredentials> tableCredentials()
    {
        return tableCredentials;
    }

    @JsonProperty
    public List<SplitAssignment> splitAssignments()
    {
        return splitAssignments;
    }

    @JsonProperty
    public OutputBuffers outputIds()
    {
        return outputIds;
    }

    @JsonProperty
    public Map<DynamicFilterId, Domain> dynamicFilterDomains()
    {
        return dynamicFilterDomains;
    }

    @JsonProperty
    public Optional<Slice> exchangeEncryptionKey()
    {
        return exchangeEncryptionKey;
    }

    @JsonProperty
    public boolean speculative()
    {
        return speculative;
    }

    @Override
    public boolean equals(Object o)
    {
        if (this == o) {
            return true;
        }
        if (o == null || getClass() != o.getClass()) {
            return false;
        }
        TaskUpdateRequest that = (TaskUpdateRequest) o;
        return speculative == that.speculative &&
                Objects.equals(session, that.session) &&
                Objects.equals(extraCredentials, that.extraCredentials) &&
                Objects.equals(stageSpan, that.stageSpan) &&
                Objects.equals(fragment, that.fragment) &&
                Objects.equals(tableCredentials, that.tableCredentials) &&
                Objects.equals(splitAssignments, that.splitAssignments) &&
                Objects.equals(outputIds, that.outputIds) &&
                Objects.equals(dynamicFilterDomains, that.dynamicFilterDomains) &&
                Objects.equals(exchangeEncryptionKey, that.exchangeEncryptionKey);
    }

    @Override
    public int hashCode()
    {
        return Objects.hash(
                session,
                extraCredentials,
                stageSpan,
                fragment,
                tableCredentials,
                splitAssignments,
                outputIds,
                dynamicFilterDomains,
                exchangeEncryptionKey,
                speculative);
    }

    @Override
    public String toString()
    {
        return toStringHelper(this)
                .add("session", session)
                .add("extraCredentials", extraCredentials.keySet())
                .add("fragment", fragment)
                .add("splitAssignments", splitAssignments)
                .add("outputIds", outputIds)
                .add("dynamicFilterDomains", dynamicFilterDomains)
                .add("exchangeEncryptionKey", exchangeEncryptionKey.map(_ -> "[REDACTED]"))
                .add("speculative", speculative)
                .toString();
    }
}
