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
import io.trino.spi.type.Type;
import io.trino.sql.ir.ComparisonOperator;
import io.trino.sql.planner.plan.PlanNodeId;
import io.trino.sql.planner.runtimeconstraint.RuntimeConstraintId;

import java.util.List;
import java.util.Optional;
import java.util.OptionalInt;
import java.util.function.IntPredicate;
import java.util.function.IntUnaryOperator;

import static com.google.common.base.Preconditions.checkArgument;
import static com.google.common.collect.ImmutableList.toImmutableList;
import static java.util.Objects.requireNonNull;

public record RuntimeConstraintRequest(
        RuntimeConstraintId constraintId,
        int channel,
        Kind kind,
        ComparisonOperator operator,
        boolean nullAllowed,
        Optional<Type> targetType,
        OptionalInt relatedChannel,
        Optional<RuntimeConstraintId> subscriptionId,
        List<Integer> additionalChannels,
        ConsumptionScope consumptionScope)
{
    private static final RuntimeConstraintId TRUE_DEMAND_ID = new RuntimeConstraintId("$require_true");
    private static final RuntimeConstraintId COMPARISON_DEMAND_ID = new RuntimeConstraintId("$comparison");
    private static final String COLLECTION_SOURCE_PREFIX = "$runtime_constraint_collection_";

    public RuntimeConstraintRequest(
            RuntimeConstraintId constraintId,
            int channel,
            Kind kind,
            ComparisonOperator operator,
            boolean nullAllowed,
            Optional<Type> targetType,
            OptionalInt relatedChannel)
    {
        this(constraintId, channel, kind, operator, nullAllowed, targetType, relatedChannel, Optional.empty());
    }

    public RuntimeConstraintRequest(
            RuntimeConstraintId constraintId,
            int channel,
            Kind kind,
            ComparisonOperator operator,
            boolean nullAllowed,
            Optional<Type> targetType,
            OptionalInt relatedChannel,
            Optional<RuntimeConstraintId> subscriptionId)
    {
        this(constraintId, channel, kind, operator, nullAllowed, targetType, relatedChannel, subscriptionId, ImmutableList.of());
    }

    public RuntimeConstraintRequest(
            RuntimeConstraintId constraintId,
            int channel,
            Kind kind,
            ComparisonOperator operator,
            boolean nullAllowed,
            Optional<Type> targetType,
            OptionalInt relatedChannel,
            Optional<RuntimeConstraintId> subscriptionId,
            List<Integer> additionalChannels)
    {
        this(constraintId, channel, kind, operator, nullAllowed, targetType, relatedChannel, subscriptionId, additionalChannels, ConsumptionScope.ANY);
    }

    /// A constraint on an ordered tuple of channels, routed as one request. Every operator must map all of its lanes
    /// or stop it; correlation between the lanes is only as good as the operators that preserve it. A producer that
    /// originates a tuple also originates the scalar request of each lane, so stopping a tuple loses only correlation.
    public static RuntimeConstraintRequest tuple(RuntimeConstraintId constraintId, List<Integer> channels, boolean nullAllowed)
    {
        checkArgument(channels.size() > 1, "a tuple has at least two lanes");
        return new RuntimeConstraintRequest(constraintId, channels.getFirst(), Kind.CONSTRAINT, ComparisonOperator.EQUAL, nullAllowed, Optional.empty(), OptionalInt.empty(), Optional.empty(), channels.subList(1, channels.size()));
    }

    /// The request of a partitioned join for the Bloom filter of its build keys, over the tuple of all its probe keys.
    /// Only the partitioner of the probe side's producers applies it, before it shuffles rows to the join's tasks.
    public static RuntimeConstraintRequest bloomFilter(PlanNodeId joinId, List<Integer> probeKeyChannels)
    {
        requireNonNull(probeKeyChannels, "probeKeyChannels is null");
        checkArgument(!probeKeyChannels.isEmpty(), "a Bloom filter has at least one probe key");
        RuntimeConstraintId constraintId = bloomFilterConstraintId(joinId);
        RuntimeConstraintRequest request = probeKeyChannels.size() == 1
                ? new RuntimeConstraintRequest(constraintId, probeKeyChannels.getFirst())
                : tuple(constraintId, probeKeyChannels, false);
        return request.withConsumptionScope(ConsumptionScope.PRODUCER_OUTPUT);
    }

    public RuntimeConstraintId subscription()
    {
        return subscriptionId.orElse(constraintId);
    }

    public RuntimeConstraintRequest withSubscription(RuntimeConstraintId id)
    {
        checkArgument(isConstraint(), "only constraints have subscriptions");
        return new RuntimeConstraintRequest(constraintId, channel, kind, operator, nullAllowed, targetType, relatedChannel, Optional.of(id), additionalChannels, consumptionScope);
    }

    public RuntimeConstraintRequest(RuntimeConstraintId constraintId, int channel)
    {
        this(constraintId, channel, Kind.CONSTRAINT, ComparisonOperator.EQUAL, false, Optional.empty(), OptionalInt.empty());
    }

    public RuntimeConstraintRequest(
            RuntimeConstraintId constraintId,
            int channel,
            ComparisonOperator operator,
            boolean nullAllowed,
            Type targetType)
    {
        this(constraintId, channel, Kind.CONSTRAINT, operator, nullAllowed, Optional.of(targetType), OptionalInt.empty());
    }

    public RuntimeConstraintRequest
    {
        requireNonNull(constraintId, "constraintId is null");
        requireNonNull(kind, "kind is null");
        requireNonNull(operator, "operator is null");
        requireNonNull(targetType, "targetType is null");
        requireNonNull(relatedChannel, "relatedChannel is null");
        subscriptionId = subscriptionId == null ? Optional.empty() : subscriptionId;
        checkArgument(subscriptionId.isEmpty() || kind == Kind.CONSTRAINT, "only constraints have subscriptions");
        checkArgument(channel >= 0, "channel is negative");
        checkArgument(!nullAllowed || operator == ComparisonOperator.EQUAL, "nullAllowed requires equality");
        checkArgument(kind == Kind.COMPARISON_DEMAND ^ relatedChannel.isEmpty(), "relatedChannel must be present only for comparison demands");
        relatedChannel.ifPresent(value -> checkArgument(value >= 0, "relatedChannel is negative"));
        additionalChannels = additionalChannels == null ? ImmutableList.of() : ImmutableList.copyOf(additionalChannels);
        checkArgument(additionalChannels.stream().allMatch(value -> value >= 0), "additional channel is negative");
        checkArgument(additionalChannels.isEmpty() || (kind == Kind.CONSTRAINT && operator == ComparisonOperator.EQUAL && targetType.isEmpty()), "only equality constraints without a cast can be tuples");
        consumptionScope = consumptionScope == null ? ConsumptionScope.ANY : consumptionScope;
        checkArgument(consumptionScope == ConsumptionScope.ANY || kind == Kind.CONSTRAINT, "only constraints can be scoped to producer outputs");
    }

    /// Restricts where the request may be consumed. Operators route a scoped request as any other.
    public RuntimeConstraintRequest withConsumptionScope(ConsumptionScope consumptionScope)
    {
        requireNonNull(consumptionScope, "consumptionScope is null");
        return new RuntimeConstraintRequest(constraintId, channel, kind, operator, nullAllowed, targetType, relatedChannel, subscriptionId, additionalChannels, consumptionScope);
    }

    /// Whether only a fragment's output operator may consume the request.
    public boolean isProducerOutputScoped()
    {
        return consumptionScope == ConsumptionScope.PRODUCER_OUTPUT;
    }

    /// Whether the request constrains an ordered tuple of channels rather than one channel.
    public boolean isTuple()
    {
        return !additionalChannels.isEmpty();
    }

    /// Every lane's channel, in order.
    public List<Integer> channels()
    {
        return ImmutableList.<Integer>builder().add(channel).addAll(additionalChannels).build();
    }

    public RuntimeConstraintRequest withChannel(int channel)
    {
        checkArgument(!isComparisonDemand(), "comparison demand requires both channels to be mapped");
        checkArgument(!isTuple(), "tuple requires every lane to be mapped");
        return new RuntimeConstraintRequest(constraintId, channel, kind, operator, nullAllowed, targetType, relatedChannel, subscriptionId, ImmutableList.of(), consumptionScope);
    }

    public RuntimeConstraintRequest mapChannels(IntUnaryOperator mapping)
    {
        requireNonNull(mapping, "mapping is null");
        return new RuntimeConstraintRequest(
                constraintId,
                mapping.applyAsInt(channel),
                kind,
                operator,
                nullAllowed,
                targetType,
                relatedChannel.isPresent() ? OptionalInt.of(mapping.applyAsInt(relatedChannel.orElseThrow())) : OptionalInt.empty(),
                subscriptionId,
                additionalChannels.stream().map(mapping::applyAsInt).collect(toImmutableList()),
                consumptionScope);
    }

    public boolean channelsMatch(IntPredicate predicate)
    {
        requireNonNull(predicate, "predicate is null");
        return predicate.test(channel) &&
                (relatedChannel.isEmpty() || predicate.test(relatedChannel.orElseThrow())) &&
                additionalChannels.stream().allMatch(predicate::test);
    }

    public RuntimeConstraintRequest withChannelAndTargetType(int channel, Type targetType)
    {
        checkArgument(!isTuple(), "a tuple lane cannot be cast");
        return new RuntimeConstraintRequest(constraintId, channel, kind, operator, nullAllowed, Optional.of(requireNonNull(targetType, "targetType is null")), relatedChannel, subscriptionId, ImmutableList.of(), consumptionScope);
    }

    public static RuntimeConstraintRequest requireTrue(int channel)
    {
        return new RuntimeConstraintRequest(TRUE_DEMAND_ID, channel, Kind.REQUIRE_TRUE, ComparisonOperator.EQUAL, false, Optional.empty(), OptionalInt.empty());
    }

    public static RuntimeConstraintRequest comparisonDemand(int leftChannel, int rightChannel, ComparisonOperator operator, boolean nullAllowed)
    {
        return new RuntimeConstraintRequest(COMPARISON_DEMAND_ID, leftChannel, Kind.COMPARISON_DEMAND, operator, nullAllowed, Optional.empty(), OptionalInt.of(rightChannel));
    }

    public static RuntimeConstraintRequest collection(
            RuntimeConstraintId constraintId,
            int channel,
            ComparisonOperator operator,
            boolean nullAllowed,
            Type targetType,
            boolean replicated)
    {
        return new RuntimeConstraintRequest(constraintId, channel, replicated ? Kind.REPLICATED_COLLECTION : Kind.COLLECTION, operator, nullAllowed, Optional.of(targetType), OptionalInt.empty());
    }

    public boolean isConstraint()
    {
        return kind == Kind.CONSTRAINT;
    }

    public boolean isComparisonDemand()
    {
        return kind == Kind.COMPARISON_DEMAND;
    }

    public boolean isCollection()
    {
        return kind == Kind.COLLECTION || kind == Kind.REPLICATED_COLLECTION;
    }

    public boolean isReplicatedCollection()
    {
        return kind == Kind.REPLICATED_COLLECTION;
    }

    public PlanNodeId collectionSourceId()
    {
        checkArgument(isCollection(), "request is not a collection request");
        return new PlanNodeId(COLLECTION_SOURCE_PREFIX + constraintId);
    }

    public static RuntimeConstraintId joinConstraintId(PlanNodeId joinId, int keyIndex)
    {
        requireNonNull(joinId, "joinId is null");
        checkArgument(keyIndex >= 0, "keyIndex is negative");
        return new RuntimeConstraintId("join_" + joinId + "_constraint_" + keyIndex);
    }

    public static RuntimeConstraintId semiJoinConstraintId(PlanNodeId semiJoinId)
    {
        requireNonNull(semiJoinId, "semiJoinId is null");
        return new RuntimeConstraintId("semijoin_" + semiJoinId + "_constraint");
    }

    public static RuntimeConstraintId bloomFilterConstraintId(PlanNodeId joinId)
    {
        requireNonNull(joinId, "joinId is null");
        return new RuntimeConstraintId("bloom_" + joinId + "_constraint");
    }

    public enum Kind
    {
        CONSTRAINT,
        COLLECTION,
        REPLICATED_COLLECTION,
        REQUIRE_TRUE,
        COMPARISON_DEMAND,
    }

    /// Where a constraint may be consumed.
    public enum ConsumptionScope
    {
        /// Any consumer, such as a scan, may subscribe to the constraint.
        ANY,
        /// Only a fragment's output operator may consume the constraint. Every other consumer stops it, so no scan subscribes
        /// to it or waits for it.
        PRODUCER_OUTPUT,
    }
}
