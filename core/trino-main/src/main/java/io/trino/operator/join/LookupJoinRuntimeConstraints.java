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
package io.trino.operator.join;

import com.google.common.collect.ImmutableList;
import io.trino.operator.RuntimeConstraintRequest;
import io.trino.operator.RuntimeConstraintWiringContext;
import io.trino.spi.type.Type;
import io.trino.sql.ir.ComparisonOperator;
import io.trino.sql.planner.plan.PlanNodeId;

import java.util.List;
import java.util.function.Consumer;
import java.util.stream.IntStream;
import java.util.stream.Stream;

import static com.google.common.collect.ImmutableList.toImmutableList;
import static io.trino.operator.join.JoinType.FULL_OUTER;
import static io.trino.operator.join.JoinType.INNER;
import static io.trino.operator.join.JoinType.PROBE_OUTER;

/// The probe side of a lookup join's runtime constraints, shared by the spilling and non-spilling operator factories.
public final class LookupJoinRuntimeConstraints
{
    private LookupJoinRuntimeConstraints() {}

    /// The constraints the join originates for its probe input: equality with each join key and the comparisons of the
    /// join filter, and with `bloomFilter` the Bloom filter of the build keys for the probe side's partitioner.
    public static List<RuntimeConstraintRequest> probeRequests(
            JoinType joinType,
            PlanNodeId planNodeId,
            List<Type> probeTypes,
            List<Integer> probeJoinChannels,
            List<RuntimeConstraintComparison> comparisons,
            boolean bloomFilter)
    {
        if (joinType == PROBE_OUTER || joinType == FULL_OUTER) {
            return ImmutableList.of();
        }
        List<RuntimeConstraintRequest> requests = Stream.concat(
                        IntStream.range(0, probeJoinChannels.size())
                                .mapToObj(index -> new RuntimeConstraintRequest(
                                        RuntimeConstraintRequest.joinConstraintId(planNodeId, index),
                                        probeJoinChannels.get(index),
                                        ComparisonOperator.EQUAL,
                                        false,
                                        probeTypes.get(probeJoinChannels.get(index)))),
                        IntStream.range(0, comparisons.size())
                                .mapToObj(index -> {
                                    RuntimeConstraintComparison comparison = comparisons.get(index);
                                    return new RuntimeConstraintRequest(
                                            RuntimeConstraintRequest.joinConstraintId(planNodeId, probeJoinChannels.size() + index),
                                            comparison.probeChannel(),
                                            comparison.operator(),
                                            comparison.nullAllowed(),
                                            comparison.probeType());
                                }))
                .collect(toImmutableList());
        if (!bloomFilter || probeJoinChannels.isEmpty()) {
            return requests;
        }
        return ImmutableList.<RuntimeConstraintRequest>builder()
                .addAll(requests)
                .add(RuntimeConstraintRequest.bloomFilter(planNodeId, probeJoinChannels))
                .build();
    }

    /// Routes a constraint on the join output to the probe input, and for an inner join also to the build.
    public static void propagate(
            String operatorType,
            JoinType joinType,
            JoinBridgeManager<?> joinBridgeManager,
            List<Integer> probeOutputChannels,
            List<Integer> probeJoinChannels,
            List<Type> buildOutputTypes,
            RuntimeConstraintRequest request,
            Consumer<RuntimeConstraintRequest> input,
            RuntimeConstraintWiringContext context)
    {
        if (joinType == INNER && request.isConstraint() &&
                request.channelsMatch(channel -> channel >= probeOutputChannels.size() && channel < probeOutputChannels.size() + buildOutputTypes.size())) {
            context.bindLocalSource(joinBridgeManager, request.mapChannels(channel -> channel - probeOutputChannels.size()));
            return;
        }
        if ((joinType != INNER && joinType != PROBE_OUTER) || !request.channelsMatch(channel -> channel < probeOutputChannels.size())) {
            context.stop(operatorType, request);
            return;
        }
        input.accept(request.mapChannels(probeOutputChannels::get));
        if (joinType == INNER && request.isConstraint() && !request.isTuple()) {
            // Inner join rows match on equal keys, so a constraint on a probe key also constrains the build key.
            // The build side addresses its join keys after its output channels.
            int keyIndex = probeJoinChannels.indexOf(probeOutputChannels.get(request.channel()));
            if (keyIndex >= 0) {
                context.bindLocalSource(joinBridgeManager, request.withChannel(buildOutputTypes.size() + keyIndex));
            }
        }
    }
}
