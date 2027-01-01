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
package io.trino.sql.planner.v2.cascades.cost;

import io.airlift.units.DataSize;
import io.trino.Session;
import io.trino.cost.TaskCountEstimator;
import io.trino.operator.RetryPolicy;
import io.trino.sql.planner.OptimizerConfig.JoinDistributionType;
import io.trino.sql.planner.OptimizerConfig.JoinReorderingStrategy;

import static com.google.common.base.Preconditions.checkArgument;
import static io.trino.SystemSessionProperties.getJoinDistributionType;
import static io.trino.SystemSessionProperties.getJoinMaxBroadcastTableSize;
import static io.trino.SystemSessionProperties.getJoinReorderingStrategy;
import static io.trino.SystemSessionProperties.getQueryMaxMemoryPerNode;
import static io.trino.SystemSessionProperties.getRetryPolicy;
import static io.trino.SystemSessionProperties.getTaskConcurrency;
import static io.trino.SystemSessionProperties.isColocatedJoinEnabled;
import static io.trino.SystemSessionProperties.isDistributedSortEnabled;
import static io.trino.SystemSessionProperties.isEnableDynamicFiltering;
import static io.trino.SystemSessionProperties.isForceSingleNodeOutput;
import static io.trino.SystemSessionProperties.isPushPartialAggregationThroughJoin;
import static io.trino.SystemSessionProperties.isUseExactPartitioning;
import static io.trino.SystemSessionProperties.isUsePartialDistinctLimit;
import static io.trino.SystemSessionProperties.preferPartialAggregation;
import static java.util.Objects.requireNonNull;

/**
 * The parts of the session and the cluster that affect optimizer decisions. They are read once per
 * query, because looking up a session property is far too slow for the search.
 *
 * @param taskCount the number of tasks a distributed stage runs on
 * @param taskConcurrency the number of drivers that share the work of a stateful operator within a task
 * @param maxBroadcastSizeInBytes the largest build side to consider for a broadcast join, unless that saves far more than it costs
 * @param maxTaskMemoryInBytes the memory a query can use on one node before it spills
 * @param maxLargeBroadcastMemoryInBytes the largest hash table that every task may have for a build side over {@code maxBroadcastSizeInBytes}
 * @param distributedSort whether a sort may run on many tasks, followed by a merge
 * @param colocatedJoins whether a join may read two bucketed tables without an exchange
 * @param dynamicFiltering whether a join filters the table scans of its probe side
 * @param directSemiJoins whether an inner join may become a semi join, which returns each row of one side at most once
 * @param exactPartitioning whether rows must be partitioned on all grouping keys, not just on some of them
 */
public record CascadesSettings(
        int taskCount,
        int taskConcurrency,
        JoinDistributionType joinDistributionType,
        JoinReorderingStrategy joinReorderingStrategy,
        double maxBroadcastSizeInBytes,
        double maxTaskMemoryInBytes,
        double maxLargeBroadcastMemoryInBytes,
        boolean partialAggregation,
        boolean partialAggregationThroughJoin,
        boolean partialDistinctLimit,
        boolean distributedSort,
        boolean forceSingleNodeOutput,
        boolean colocatedJoins,
        boolean dynamicFiltering,
        boolean directSemiJoins,
        boolean exactPartitioning)
{
    // The part of the memory of a query on one node that the hash table for these rows may take. The rest is for a wrong estimate,
    // copies while the table is built, and other operators.
    private static final double MAX_LARGE_BROADCAST_MEMORY_FRACTION = 0.1;

    public CascadesSettings
    {
        checkArgument(taskCount > 0, "taskCount must be positive");
        checkArgument(taskConcurrency > 0, "taskConcurrency must be positive");
        requireNonNull(joinDistributionType, "joinDistributionType is null");
        requireNonNull(joinReorderingStrategy, "joinReorderingStrategy is null");
        checkArgument(maxBroadcastSizeInBytes >= 0, "maxBroadcastSizeInBytes is negative or unknown");
        checkArgument(maxTaskMemoryInBytes >= 0, "maxTaskMemoryInBytes is negative or unknown");
        checkArgument(maxLargeBroadcastMemoryInBytes >= 0, "maxLargeBroadcastMemoryInBytes is negative or unknown");
    }

    public static CascadesSettings from(Session session, TaskCountEstimator taskCountEstimator, DataSize maxTaskMemory, boolean directSemiJoins)
    {
        return builder()
                .taskCount(taskCountEstimator.estimateHashedTaskCount(session))
                .taskConcurrency(getTaskConcurrency(session))
                .joinDistributionType(getJoinDistributionType(session))
                .joinReorderingStrategy(getJoinReorderingStrategy(session))
                .maxBroadcastSizeInBytes(getJoinMaxBroadcastTableSize(session).toBytes())
                .maxTaskMemoryInBytes(maxTaskMemory.toBytes())
                // Without a fixed limit per query, the memory of a task can be the whole node, which other queries need as well
                .maxLargeBroadcastMemoryInBytes(Math.min(maxTaskMemory.toBytes(), getQueryMaxMemoryPerNode(session).toBytes()) * MAX_LARGE_BROADCAST_MEMORY_FRACTION)
                .partialAggregation(preferPartialAggregation(session))
                .partialAggregationThroughJoin(isPushPartialAggregationThroughJoin(session))
                .partialDistinctLimit(isUsePartialDistinctLimit(session))
                // a distributed sort needs all stages to run at the same time, which task retries do not guarantee
                .distributedSort(isDistributedSortEnabled(session) && getRetryPolicy(session) != RetryPolicy.TASK)
                .forceSingleNodeOutput(isForceSingleNodeOutput(session))
                .colocatedJoins(isColocatedJoinEnabled(session))
                .dynamicFiltering(isEnableDynamicFiltering(session))
                .directSemiJoins(directSemiJoins)
                .exactPartitioning(isUseExactPartitioning(session))
                .build();
    }

    /**
     * Returns a builder without the size of the cluster and the limits on memory, which have no default. Every session
     * property starts out with its default.
     */
    public static Builder builder()
    {
        return new Builder();
    }

    /**
     * Returns whether the search looks for the best join order. Otherwise, the user decides about it.
     */
    public boolean reorderJoins()
    {
        return switch (joinReorderingStrategy) {
            case AUTOMATIC -> true;
            // The normalizer has already moved the cross joins
            case NONE, ELIMINATE_CROSS_JOINS -> false;
        };
    }

    /**
     * Returns whether the right side of every join has to be the build side. A user who sets both the join order and the
     * distribution decides about this as well.
     */
    public boolean keepJoinSides()
    {
        return !reorderJoins() && joinDistributionType != JoinDistributionType.AUTOMATIC;
    }

    public static final class Builder
    {
        // The checks of the settings reject a number that has not been set
        private int taskCount;
        private int taskConcurrency;
        private JoinDistributionType joinDistributionType = JoinDistributionType.AUTOMATIC;
        private JoinReorderingStrategy joinReorderingStrategy = JoinReorderingStrategy.AUTOMATIC;
        private double maxBroadcastSizeInBytes = Double.NaN;
        private double maxTaskMemoryInBytes = Double.NaN;
        private double maxLargeBroadcastMemoryInBytes = Double.NaN;
        private boolean partialAggregation = true;
        private boolean partialAggregationThroughJoin = true;
        private boolean partialDistinctLimit = true;
        private boolean distributedSort = true;
        private boolean forceSingleNodeOutput;
        private boolean colocatedJoins = true;
        private boolean dynamicFiltering = true;
        private boolean directSemiJoins = true;
        private boolean exactPartitioning;

        private Builder() {}

        public Builder taskCount(int taskCount)
        {
            this.taskCount = taskCount;
            return this;
        }

        public Builder taskConcurrency(int taskConcurrency)
        {
            this.taskConcurrency = taskConcurrency;
            return this;
        }

        public Builder joinDistributionType(JoinDistributionType joinDistributionType)
        {
            this.joinDistributionType = requireNonNull(joinDistributionType, "joinDistributionType is null");
            return this;
        }

        public Builder joinReorderingStrategy(JoinReorderingStrategy joinReorderingStrategy)
        {
            this.joinReorderingStrategy = requireNonNull(joinReorderingStrategy, "joinReorderingStrategy is null");
            return this;
        }

        public Builder maxBroadcastSizeInBytes(double maxBroadcastSizeInBytes)
        {
            this.maxBroadcastSizeInBytes = maxBroadcastSizeInBytes;
            return this;
        }

        public Builder maxTaskMemoryInBytes(double maxTaskMemoryInBytes)
        {
            this.maxTaskMemoryInBytes = maxTaskMemoryInBytes;
            return this;
        }

        public Builder maxLargeBroadcastMemoryInBytes(double maxLargeBroadcastMemoryInBytes)
        {
            this.maxLargeBroadcastMemoryInBytes = maxLargeBroadcastMemoryInBytes;
            return this;
        }

        public Builder partialAggregation(boolean partialAggregation)
        {
            this.partialAggregation = partialAggregation;
            return this;
        }

        public Builder partialAggregationThroughJoin(boolean partialAggregationThroughJoin)
        {
            this.partialAggregationThroughJoin = partialAggregationThroughJoin;
            return this;
        }

        public Builder partialDistinctLimit(boolean partialDistinctLimit)
        {
            this.partialDistinctLimit = partialDistinctLimit;
            return this;
        }

        public Builder distributedSort(boolean distributedSort)
        {
            this.distributedSort = distributedSort;
            return this;
        }

        public Builder forceSingleNodeOutput(boolean forceSingleNodeOutput)
        {
            this.forceSingleNodeOutput = forceSingleNodeOutput;
            return this;
        }

        public Builder colocatedJoins(boolean colocatedJoins)
        {
            this.colocatedJoins = colocatedJoins;
            return this;
        }

        public Builder dynamicFiltering(boolean dynamicFiltering)
        {
            this.dynamicFiltering = dynamicFiltering;
            return this;
        }

        public Builder directSemiJoins(boolean directSemiJoins)
        {
            this.directSemiJoins = directSemiJoins;
            return this;
        }

        public Builder exactPartitioning(boolean exactPartitioning)
        {
            this.exactPartitioning = exactPartitioning;
            return this;
        }

        public CascadesSettings build()
        {
            return new CascadesSettings(
                    taskCount,
                    taskConcurrency,
                    joinDistributionType,
                    joinReorderingStrategy,
                    maxBroadcastSizeInBytes,
                    maxTaskMemoryInBytes,
                    maxLargeBroadcastMemoryInBytes,
                    partialAggregation,
                    partialAggregationThroughJoin,
                    partialDistinctLimit,
                    distributedSort,
                    forceSingleNodeOutput,
                    colocatedJoins,
                    dynamicFiltering,
                    directSemiJoins,
                    exactPartitioning);
        }
    }
}
