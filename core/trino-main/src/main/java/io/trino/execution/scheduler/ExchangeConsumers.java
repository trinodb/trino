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

import com.google.common.collect.ImmutableMap;
import io.trino.execution.buffer.PipelinedOutputBuffers.OutputBufferId;
import io.trino.sql.planner.PlanFragment;
import io.trino.sql.planner.plan.PlanFragmentId;
import io.trino.sql.planner.plan.PlanNodeId;
import io.trino.sql.planner.plan.RemoteSourceNode;

import java.util.Collection;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Set;

import static com.google.common.base.Preconditions.checkArgument;
import static com.google.common.collect.ImmutableMap.toImmutableMap;
import static com.google.common.collect.ImmutableSet.toImmutableSet;
import static java.util.Objects.requireNonNull;

/**
 * Remote sources reading the output of each fragment. A fragment shared by several consumers,
 * e.g. a common table expression, has one consumer per remote source reading it. Consumer {@code c}
 * of a fragment with {@code n} consumers reads partition {@code p} from output buffer {@code p * n + c}.
 */
public final class ExchangeConsumers
{
    static final ExchangeConsumers EMPTY = new ExchangeConsumers(ImmutableMap.of());

    // consumer index of every remote source reading a fragment
    private final Map<PlanFragmentId, Map<PlanNodeId, Integer>> consumers;

    private ExchangeConsumers(Map<PlanFragmentId, Map<PlanNodeId, Integer>> consumers)
    {
        this.consumers = ImmutableMap.copyOf(requireNonNull(consumers, "consumers is null"));
    }

    /**
     * Consumers are numbered in the order of the fragments and of their remote sources.
     */
    public static ExchangeConsumers create(Collection<PlanFragment> fragments)
    {
        Map<PlanFragmentId, Map<PlanNodeId, Integer>> consumers = new LinkedHashMap<>();
        for (PlanFragment fragment : fragments) {
            for (RemoteSourceNode remoteSource : fragment.getRemoteSourceNodes()) {
                for (PlanFragmentId sourceFragmentId : remoteSource.getSourceFragmentIds()) {
                    Map<PlanNodeId, Integer> fragmentConsumers = consumers.computeIfAbsent(sourceFragmentId, _ -> new LinkedHashMap<>());
                    checkArgument(fragmentConsumers.putIfAbsent(remoteSource.getId(), fragmentConsumers.size()) == null, "Duplicate remote source %s", remoteSource.getId());
                }
            }
        }
        return new ExchangeConsumers(consumers.entrySet().stream()
                .collect(toImmutableMap(Map.Entry::getKey, entry -> ImmutableMap.copyOf(entry.getValue()))));
    }

    /**
     * Returns the number of remote sources reading the fragment, or 1 for a fragment that is not read by any
     * of the given fragments, like the root fragment.
     */
    int getConsumerCount(PlanFragmentId fragmentId)
    {
        Map<PlanNodeId, Integer> fragmentConsumers = consumers.get(fragmentId);
        if (fragmentConsumers == null) {
            return 1;
        }
        return fragmentConsumers.size();
    }

    /**
     * Returns the fragments that several remote sources read.
     */
    public Set<PlanFragmentId> getSharedFragments()
    {
        return consumers.keySet().stream()
                .filter(fragmentId -> getConsumerCount(fragmentId) > 1)
                .collect(toImmutableSet());
    }

    OutputBufferId getOutputBufferId(PlanFragmentId fragmentId, PlanNodeId remoteSourceId, int partition)
    {
        Map<PlanNodeId, Integer> fragmentConsumers = consumers.get(fragmentId);
        if (fragmentConsumers == null) {
            return new OutputBufferId(partition);
        }
        Integer consumer = fragmentConsumers.get(remoteSourceId);
        checkArgument(consumer != null, "%s is not a consumer of fragment %s", remoteSourceId, fragmentId);
        return new OutputBufferId(partition * fragmentConsumers.size() + consumer);
    }

    /**
     * Returns those of the given output buffers of the fragment that the remote source reads.
     */
    Set<OutputBufferId> filterOutputBufferIds(PlanFragmentId fragmentId, PlanNodeId remoteSourceId, Set<OutputBufferId> bufferIds)
    {
        int consumerCount = getConsumerCount(fragmentId);
        return bufferIds.stream()
                .filter(bufferId -> getOutputBufferId(fragmentId, remoteSourceId, bufferId.id() / consumerCount).equals(bufferId))
                .collect(toImmutableSet());
    }
}
