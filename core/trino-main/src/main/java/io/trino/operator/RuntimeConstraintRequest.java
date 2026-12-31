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

import com.google.common.collect.ImmutableList;
import io.trino.sql.planner.plan.PlanNodeId;
import io.trino.sql.planner.runtimeconstraint.RuntimeConstraintId;

import java.util.List;
import java.util.function.IntPredicate;
import java.util.function.IntUnaryOperator;

import static com.google.common.base.Preconditions.checkArgument;
import static com.google.common.collect.ImmutableList.toImmutableList;
import static java.util.Objects.requireNonNull;

/// A request for a runtime constraint on the rows an operator receives, over the ordered tuple of `channel` and
/// `additionalChannels`. A remote exchange reports it to the coordinator, which sends it to the tasks producing those rows,
/// and only a producer task's output consumes it.
///
/// The request is scoped to producer outputs: the operators it crosses map its channels or stop it, but never subscribe to
/// its constraint, and every other consumer, such as a scan, stops it. A tuple maps as a unit, so an operator that cannot
/// map every lane stops the whole request.
public record RuntimeConstraintRequest(
        RuntimeConstraintId constraintId,
        int channel,
        List<Integer> additionalChannels)
{
    public RuntimeConstraintRequest
    {
        requireNonNull(constraintId, "constraintId is null");
        checkArgument(channel >= 0, "channel is negative");
        additionalChannels = additionalChannels == null ? ImmutableList.of() : ImmutableList.copyOf(additionalChannels);
        checkArgument(additionalChannels.stream().allMatch(value -> value >= 0), "additional channel is negative");
    }

    /// The request of a partitioned join for the Bloom filter of its build keys, over the tuple of all its probe keys.
    public static RuntimeConstraintRequest bloomFilter(PlanNodeId joinId, List<Integer> probeKeyChannels)
    {
        requireNonNull(probeKeyChannels, "probeKeyChannels is null");
        checkArgument(!probeKeyChannels.isEmpty(), "a Bloom filter has at least one probe key");
        return new RuntimeConstraintRequest(bloomFilterConstraintId(joinId), probeKeyChannels.getFirst(), probeKeyChannels.subList(1, probeKeyChannels.size()));
    }

    public static RuntimeConstraintId bloomFilterConstraintId(PlanNodeId joinId)
    {
        requireNonNull(joinId, "joinId is null");
        return new RuntimeConstraintId("bloom_" + joinId + "_constraint");
    }

    /// The requested channels, in tuple order.
    public List<Integer> channels()
    {
        return ImmutableList.<Integer>builder().add(channel).addAll(additionalChannels).build();
    }

    public boolean channelsMatch(IntPredicate predicate)
    {
        requireNonNull(predicate, "predicate is null");
        return predicate.test(channel) && additionalChannels.stream().allMatch(predicate::test);
    }

    /// The same request over the channels that `mapping` gives each lane, as an operator's input carries them.
    public RuntimeConstraintRequest mapChannels(IntUnaryOperator mapping)
    {
        requireNonNull(mapping, "mapping is null");
        return new RuntimeConstraintRequest(
                constraintId,
                mapping.applyAsInt(channel),
                additionalChannels.stream()
                        .map(mapping::applyAsInt)
                        .collect(toImmutableList()));
    }
}
