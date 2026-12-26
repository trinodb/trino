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

import com.google.common.collect.ImmutableMap;
import io.airlift.units.DataSize;
import io.trino.memory.context.LocalMemoryContext;
import io.trino.operator.DynamicFilterSourceOperator.Channel;
import io.trino.spi.Page;
import io.trino.spi.block.Block;
import io.trino.spi.predicate.Domain;
import io.trino.spi.predicate.TupleDomain;
import io.trino.spi.type.TypeOperators;
import io.trino.sql.planner.DynamicFilterSourceConsumer;
import io.trino.sql.planner.plan.DynamicFilterId;
import jakarta.annotation.Nullable;

import java.util.List;

import static java.util.Arrays.stream;
import static java.util.Objects.requireNonNull;

/**
 * Summarizes the join keys of one build partition as the domains of its dynamic filters.
 * The partition contributes a domain that allows every value once its keys are too many to
 * describe or when there are no channels, a domain that allows no value when it has no rows,
 * and nothing once the consumer already has its result.
 */
public final class JoinDomainAccumulator
{
    private final LocalMemoryContext userMemoryContext;
    private final DynamicFilterSourceConsumer dynamicPredicateConsumer;

    private final List<Channel> channels;
    private final JoinDomainBuilder.Operators[] channelOperators;
    private final int maxDistinctValues;
    private final DataSize maxFilterSize;

    @Nullable
    private JoinDomainBuilder[] joinDomainBuilders;

    private int minMaxCollectionLimit;
    private boolean collectionStopped;

    /**
     * Charges the collected values to the memory context, which the operator owns and clears.
     */
    public JoinDomainAccumulator(
            DynamicFilterSourceConsumer dynamicPredicateConsumer,
            List<Channel> channels,
            int maxDistinctValues,
            DataSize maxFilterSize,
            int minMaxCollectionLimit,
            JoinDomainBuilder.Operators[] channelOperators,
            LocalMemoryContext userMemoryContext)
    {
        this.userMemoryContext = requireNonNull(userMemoryContext, "userMemoryContext is null");
        this.minMaxCollectionLimit = minMaxCollectionLimit;
        this.dynamicPredicateConsumer = requireNonNull(dynamicPredicateConsumer, "dynamicPredicateConsumer is null");
        this.channels = requireNonNull(channels, "channels is null");
        this.channelOperators = requireNonNull(channelOperators, "channelOperators is null");
        this.maxDistinctValues = maxDistinctValues;
        this.maxFilterSize = requireNonNull(maxFilterSize, "maxFilterSize is null");
    }

    /**
     * Resolves the type operators of each channel once, so the accumulators of a task's build drivers can share them.
     */
    public static JoinDomainBuilder.Operators[] createChannelOperators(List<Channel> channels, TypeOperators typeOperators)
    {
        requireNonNull(channels, "channels is null");
        JoinDomainBuilder.Operators[] operators = new JoinDomainBuilder.Operators[channels.size()];
        for (int i = 0; i < channels.size(); i++) {
            operators[i] = JoinDomainBuilder.Operators.create(channels.get(i).type(), typeOperators);
        }
        return operators;
    }

    /**
     * Creates the domain builders before the first page, so their initial memory is charged up front.
     */
    public void allocate()
    {
        if (collectionStopped || channels.isEmpty() || joinDomainBuilders != null || stopIfConsumerComplete()) {
            return;
        }
        allocateBuilders();
        long retainedSize = 0;
        for (JoinDomainBuilder builder : joinDomainBuilders) {
            retainedSize += builder.getRetainedSizeInBytes();
        }
        userMemoryContext.setBytes(retainedSize);
    }

    public void add(Page page)
    {
        if (collectionStopped || channels.isEmpty() || page.getPositionCount() == 0 || stopIfConsumerComplete()) {
            return;
        }

        if (joinDomainBuilders == null) {
            allocateBuilders();
        }

        if (minMaxCollectionLimit >= 0) {
            minMaxCollectionLimit -= page.getPositionCount();
            if (minMaxCollectionLimit < 0) {
                for (int channelIndex = 0; channelIndex < channels.size(); channelIndex++) {
                    joinDomainBuilders[channelIndex].disableMinMax();
                }
                finishDomainCollectionIfNecessary();
                if (collectionStopped) {
                    return;
                }
            }
        }

        // Collect only the columns which are relevant for the JOIN.
        long retainedSize = 0;
        for (int channelIndex = 0; channelIndex < channels.size(); ++channelIndex) {
            Block block = page.getBlock(channels.get(channelIndex).index());
            joinDomainBuilders[channelIndex].add(block);
            if (collectionStopped) {
                return;
            }
            retainedSize += joinDomainBuilders[channelIndex].getRetainedSizeInBytes();
        }
        userMemoryContext.setBytes(retainedSize);
    }

    /**
     * Contributes the domains of every value added. Contributes nothing once collection stopped
     * or the consumer already has its result, a domain that allows every value when there are no
     * channels, and a domain that allows no value when no rows were added. Contributes at most
     * once, so a second call contributes nothing.
     */
    public void finish()
    {
        if (collectionStopped || stopIfConsumerComplete()) {
            return;
        }
        collectionStopped = true;
        if (channels.isEmpty()) {
            dynamicPredicateConsumer.addPartition(TupleDomain.all());
            return;
        }
        if (joinDomainBuilders == null) {
            dynamicPredicateConsumer.addPartition(TupleDomain.none());
            return;
        }

        ImmutableMap.Builder<DynamicFilterId, Domain> domainsBuilder = ImmutableMap.builder();
        for (int channelIndex = 0; channelIndex < channels.size(); ++channelIndex) {
            DynamicFilterId filterId = channels.get(channelIndex).filterId();
            domainsBuilder.put(filterId, joinDomainBuilders[channelIndex].build());
        }
        dynamicPredicateConsumer.addPartition(TupleDomain.withColumnDomains(domainsBuilder.buildOrThrow()));
        releaseCollectedState();
    }

    /**
     * Drops the collected values without contributing them.
     */
    public void release()
    {
        collectionStopped = true;
        releaseCollectedState();
    }

    private void allocateBuilders()
    {
        boolean minMaxEnabled = minMaxCollectionLimit > 0;
        joinDomainBuilders = new JoinDomainBuilder[channels.size()];
        for (int channelIndex = 0; channelIndex < channels.size(); channelIndex++) {
            joinDomainBuilders[channelIndex] = new JoinDomainBuilder(
                    channelOperators[channelIndex],
                    maxDistinctValues,
                    maxFilterSize,
                    minMaxEnabled,
                    this::finishDomainCollectionIfNecessary);
        }
    }

    private void finishDomainCollectionIfNecessary()
    {
        if (!collectionStopped && joinDomainBuilders != null && stream(joinDomainBuilders).noneMatch(JoinDomainBuilder::isCollecting)) {
            // allow all probe-side values to be read.
            dynamicPredicateConsumer.addPartition(TupleDomain.all());
            collectionStopped = true;
            releaseCollectedState();
        }
    }

    // The consumer already has its result, so the collected values are not needed
    private boolean stopIfConsumerComplete()
    {
        if (!dynamicPredicateConsumer.isDomainCollectionComplete()) {
            return false;
        }
        collectionStopped = true;
        releaseCollectedState();
        return true;
    }

    private void releaseCollectedState()
    {
        userMemoryContext.setBytes(0);
        joinDomainBuilders = null;
    }
}
