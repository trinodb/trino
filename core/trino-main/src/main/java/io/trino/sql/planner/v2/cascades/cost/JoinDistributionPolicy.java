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

import io.trino.sql.planner.v2.cascades.operator.LogicalJoin;
import io.trino.sql.planner.v2.cascades.property.GroupProperties;

import static io.trino.sql.planner.v2.cascades.cost.CascadesCostModel.hashTableSizeInBytes;
import static io.trino.sql.planner.v2.cascades.cost.JoinDistributionPolicy.Replication.ALLOWED;
import static io.trino.sql.planner.v2.cascades.cost.JoinDistributionPolicy.Replication.NOT_ALLOWED;
import static io.trino.sql.planner.v2.cascades.cost.JoinDistributionPolicy.Replication.ONLY_IF_MUCH_CHEAPER;
import static io.trino.sql.planner.v2.cascades.property.StatsConfidence.ESTIMATED;
import static io.trino.sql.planner.v2.cascades.property.StatsConfidence.HEURISTIC_DEFAULT;

/**
 * Decides which distributions a join may have: whether every task may get a copy of the build side, whether both sides may be
 * partitioned on the keys, and whether a single task may run the whole join. Among those, the search chooses by cost.
 */
final class JoinDistributionPolicy
{
    // How much larger than the limit a build side may be if a copy on every task pays off
    private static final double MAX_LARGE_BUILD_FACTOR = 10;
    // How many times a copy of a build side over the limit has to pay off. This leaves room for a wrong estimate, and for a
    // filter that drops most probe rows before a partitioned join would send them.
    private static final double LARGE_BUILD_RISK = 100;

    /**
     * Whether every task may get a copy of the build side of a join.
     */
    enum Replication
    {
        NOT_ALLOWED,
        ALLOWED,
        /**
         * The build side is over the limit, so {@link #replicationRisk} makes the copies more expensive than they are.
         */
        ONLY_IF_MUCH_CHEAPER,
    }

    private JoinDistributionPolicy() {}

    /**
     * Returns whether every task may get a copy of the right rows of a join.
     */
    static Replication replication(LogicalJoin join, GroupProperties buildSide, CascadesSettings settings)
    {
        return switch (join.type()) {
            // Without keys, there is no other way to run the join on several tasks
            case INNER, LEFT, LEFT_SEMI, LEFT_ANTI, LEFT_MARK -> join.isWithoutKeys() ? ALLOWED : replication(buildSide, settings);
            // Every task would return its own copy of the right rows
            case RIGHT, FULL, RIGHT_SEMI, RIGHT_ANTI, RIGHT_MARK -> NOT_ALLOWED;
        };
    }

    /**
     * Returns whether every task may get a copy of the build side of a join that could also partition it.
     * <p>
     * A row count that is only a guess could be wrong by any factor, and so could the guessed selectivity
     * of a predicate. Partitioning the rows is then the safe choice, while copies of them could exhaust the
     * memory of every node.
     */
    static Replication replication(GroupProperties buildSide, CascadesSettings settings)
    {
        return switch (settings.joinDistributionType()) {
            case BROADCAST -> ALLOWED;
            case PARTITIONED -> NOT_ALLOWED;
            case AUTOMATIC -> {
                if (isOverLimit(buildSide, settings)) {
                    yield canReplicateOverLimit(buildSide, settings) ? ONLY_IF_MUCH_CHEAPER : NOT_ALLOWED;
                }
                yield buildSide.atMostOneRow() || buildSide.confidence() != HEURISTIC_DEFAULT ? ALLOWED : NOT_ALLOWED;
            }
        };
    }

    /**
     * Returns the risk of a join that may not have an alternative. Without keys, only copies let it run on several tasks.
     */
    static double replicationRisk(LogicalJoin join, GroupProperties buildSide, CascadesSettings settings)
    {
        return join.isWithoutKeys() ? 1 : replicationRisk(buildSide, settings);
    }

    /**
     * Returns how many times cheaper than its alternatives a join with a copy of the build side on every task has to be, because
     * the build side is over the limit. A user who sets the distribution has decided about this.
     */
    static double replicationRisk(GroupProperties buildSide, CascadesSettings settings)
    {
        return switch (settings.joinDistributionType()) {
            case BROADCAST, PARTITIONED -> 1;
            case AUTOMATIC -> isOverLimit(buildSide, settings) ? LARGE_BUILD_RISK : 1;
        };
    }

    private static boolean isOverLimit(GroupProperties buildSide, CascadesSettings settings)
    {
        return !buildSide.atMostOneRow() && buildSide.maxOutputSizeInBytes() > settings.maxBroadcastSizeInBytes();
    }

    /**
     * The limit protects against a wrong estimate. Partitioning the rows is not always the safe choice, though. When the rows
     * that they are joined with are larger by orders of magnitude, sending those is what makes the query slow. So rows over
     * the limit may be copied if no part of the estimate is a guess and every task has plenty of memory for them. The cost model
     * decides whether that is worth the risk. With a single task, nothing is sent to other tasks, so there is nothing to gain.
     */
    private static boolean canReplicateOverLimit(GroupProperties buildSide, CascadesSettings settings)
    {
        return settings.taskCount() > 1
                && !ESTIMATED.isMoreReliableThan(buildSide.confidence())
                && buildSide.guessedSelectivity() == 1
                && buildSide.outputSizeInBytes() <= settings.maxBroadcastSizeInBytes() * MAX_LARGE_BUILD_FACTOR
                && hashTableSizeInBytes(buildSide.estimate()) <= settings.maxLargeBroadcastMemoryInBytes();
    }

    /**
     * Returns whether a join may run on inputs that are partitioned on its keys.
     */
    static boolean canPartition(LogicalJoin join, CascadesSettings settings)
    {
        return switch (join.type()) {
            case INNER, LEFT, LEFT_SEMI, LEFT_ANTI, LEFT_MARK -> !join.isWithoutKeys() && canPartition(settings);
            // A join that keeps the right rows cannot copy them to every task. It follows a setting to do that by swapping its
            // inputs, but if these have to stay where they are, partitions are the only way to run it on several tasks.
            case RIGHT, RIGHT_SEMI, RIGHT_ANTI, RIGHT_MARK -> !join.isWithoutKeys() && (canPartition(settings) || settings.keepJoinSides());
            case FULL -> !join.isWithoutKeys();
        };
    }

    /**
     * Returns whether joins may run on partitions at all, if they can also get a copy of the build side on every task.
     */
    static boolean canPartition(CascadesSettings settings)
    {
        return settings.joinDistributionType().canPartition();
    }

    /**
     * Returns whether a single task may run a whole join. It needs as much memory for the build side as each task that has a copy
     * of it, so a build side that is too large for that is partitioned instead.
     *
     * @param canPartition whether the join can also run on partitions
     */
    static boolean canRunOnSingleTask(GroupProperties buildSide, boolean canPartition, CascadesSettings settings)
    {
        return !canPartition || replication(buildSide, settings) == ALLOWED;
    }
}
