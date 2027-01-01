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

import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ImmutableSet;
import io.trino.cost.PlanNodeStatsEstimate;
import io.trino.sql.planner.OptimizerConfig.JoinDistributionType;
import io.trino.sql.planner.plan.JoinType;
import io.trino.sql.planner.v2.cascades.cost.JoinDistributionPolicy.Replication;
import io.trino.sql.planner.v2.cascades.operator.LogicalJoin;
import io.trino.sql.planner.v2.cascades.property.GroupProperties;
import io.trino.sql.planner.v2.cascades.property.LogicalProperties;
import io.trino.sql.planner.v2.cascades.property.RowConstraints;
import io.trino.sql.planner.v2.cascades.property.RowEstimate;
import io.trino.sql.planner.v2.cascades.property.StatsConfidence;
import io.trino.sql.planner.v2.cascades.property.SymbolSet;
import it.unimi.dsi.fastutil.ints.IntImmutableList;
import org.junit.jupiter.api.Test;

import java.util.Optional;
import java.util.Set;

import static io.trino.sql.planner.OptimizerConfig.JoinDistributionType.AUTOMATIC;
import static io.trino.sql.planner.OptimizerConfig.JoinDistributionType.BROADCAST;
import static io.trino.sql.planner.OptimizerConfig.JoinDistributionType.PARTITIONED;
import static io.trino.sql.planner.OptimizerConfig.JoinReorderingStrategy.NONE;
import static io.trino.sql.planner.plan.JoinType.FULL;
import static io.trino.sql.planner.plan.JoinType.INNER;
import static io.trino.sql.planner.plan.JoinType.LEFT;
import static io.trino.sql.planner.plan.JoinType.LEFT_ANTI;
import static io.trino.sql.planner.plan.JoinType.LEFT_MARK;
import static io.trino.sql.planner.plan.JoinType.LEFT_SEMI;
import static io.trino.sql.planner.v2.cascades.cost.JoinDistributionPolicy.Replication.ALLOWED;
import static io.trino.sql.planner.v2.cascades.cost.JoinDistributionPolicy.Replication.NOT_ALLOWED;
import static io.trino.sql.planner.v2.cascades.cost.JoinDistributionPolicy.Replication.ONLY_IF_MUCH_CHEAPER;
import static io.trino.sql.planner.v2.cascades.cost.JoinDistributionPolicy.canPartition;
import static io.trino.sql.planner.v2.cascades.cost.JoinDistributionPolicy.canRunOnSingleTask;
import static io.trino.sql.planner.v2.cascades.cost.JoinDistributionPolicy.replication;
import static io.trino.sql.planner.v2.cascades.cost.JoinDistributionPolicy.replicationRisk;
import static io.trino.sql.planner.v2.cascades.property.StatsConfidence.ESTIMATED;
import static io.trino.sql.planner.v2.cascades.property.StatsConfidence.HEURISTIC_DEFAULT;
import static io.trino.sql.planner.v2.cascades.property.StatsConfidence.ROUGHLY_ESTIMATED;
import static org.assertj.core.api.Assertions.assertThat;

class TestJoinDistributionPolicy
{
    private static final double LIMIT = 1_000;
    private static final CascadesSettings SETTINGS = settings(AUTOMATIC).build();

    // These never return a row because of a build row without a match, so several tasks can have a copy of the build side
    private static final Set<JoinType> REPLICABLE = ImmutableSet.of(INNER, LEFT, LEFT_SEMI, LEFT_ANTI, LEFT_MARK);

    private static final GroupProperties SMALL = build(LIMIT, ESTIMATED);
    private static final GroupProperties OVER_LIMIT = build(LIMIT + 1, ESTIMATED);
    private static final GroupProperties UNKNOWN = build(LIMIT, HEURISTIC_DEFAULT);

    @Test
    void testReplicationDependsOnBuildSide()
    {
        assertThat(replication(SMALL, SETTINGS)).isEqualTo(ALLOWED);
        assertThat(replication(build(LIMIT, ROUGHLY_ESTIMATED), SETTINGS)).isEqualTo(ALLOWED);
        // The size is a default if there are no statistics
        assertThat(replication(UNKNOWN, SETTINGS)).isEqualTo(NOT_ALLOWED);
        assertThat(replication(build(10 * LIMIT, 1, HEURISTIC_DEFAULT, 1, true), SETTINGS)).isEqualTo(ALLOWED);

        assertThat(replication(OVER_LIMIT, SETTINGS)).isEqualTo(ONLY_IF_MUCH_CHEAPER);
        assertThat(replication(build(10 * LIMIT, ESTIMATED), SETTINGS)).isEqualTo(ONLY_IF_MUCH_CHEAPER);
        assertThat(replication(build(10 * LIMIT + 1, ESTIMATED), SETTINGS)).isEqualTo(NOT_ALLOWED);
        assertThat(replication(build(LIMIT + 1, ROUGHLY_ESTIMATED), SETTINGS)).isEqualTo(NOT_ALLOWED);
        // Within the limit, but not if the guess is wrong
        assertThat(replication(build(LIMIT, 1, ESTIMATED, 0.9, false), SETTINGS)).isEqualTo(NOT_ALLOWED);
        // The hash table for many narrow rows is much larger than the rows
        assertThat(replication(build(LIMIT + 1, 10_000, ESTIMATED, 1, false), SETTINGS)).isEqualTo(NOT_ALLOWED);
    }

    @Test
    void testReplicationDependsOnSettings()
    {
        // A single task sends no rows to others that copies could save
        CascadesSettings singleTask = settings(AUTOMATIC).taskCount(1).build();
        assertThat(replication(SMALL, singleTask)).isEqualTo(ALLOWED);
        assertThat(replication(OVER_LIMIT, singleTask)).isEqualTo(NOT_ALLOWED);

        CascadesSettings noBroadcast = settings(AUTOMATIC).maxBroadcastSizeInBytes(0).build();
        assertThat(replication(build(1, ESTIMATED), noBroadcast)).isEqualTo(NOT_ALLOWED);
        assertThat(replication(build(1, 1, ESTIMATED, 1, true), noBroadcast)).isEqualTo(ALLOWED);

        for (GroupProperties build : ImmutableSet.of(SMALL, OVER_LIMIT, UNKNOWN)) {
            assertThat(replication(build, settings(BROADCAST).build())).isEqualTo(ALLOWED);
            assertThat(replication(build, settings(PARTITIONED).build())).isEqualTo(NOT_ALLOWED);
        }
    }

    @Test
    void testReplicationDependsOnJoin()
    {
        for (JoinType type : JoinType.values()) {
            for (JoinDistributionType distributionType : JoinDistributionType.values()) {
                CascadesSettings settings = settings(distributionType).build();
                for (GroupProperties build : ImmutableSet.of(SMALL, OVER_LIMIT, UNKNOWN)) {
                    Replication withKeys = NOT_ALLOWED;
                    Replication withoutKeys = NOT_ALLOWED;
                    if (REPLICABLE.contains(type)) {
                        withKeys = replication(build, settings);
                        // The rows cannot be partitioned, whatever the size and the settings
                        withoutKeys = ALLOWED;
                    }
                    assertThat(replication(joinWithKeys(type), build, settings)).describedAs("%s %s", type, distributionType).isEqualTo(withKeys);
                    assertThat(replication(joinWithoutKeys(type), build, settings)).describedAs("%s %s without keys", type, distributionType).isEqualTo(withoutKeys);
                }
            }
        }
    }

    @Test
    void testReplicationRisk()
    {
        assertThat(replicationRisk(SMALL, SETTINGS)).isEqualTo(1);
        assertThat(replicationRisk(OVER_LIMIT, SETTINGS)).isEqualTo(100);
        assertThat(replicationRisk(build(10 * LIMIT, 1, HEURISTIC_DEFAULT, 1, true), SETTINGS)).isEqualTo(1);
        // The user has decided
        assertThat(replicationRisk(OVER_LIMIT, settings(BROADCAST).build())).isEqualTo(1);

        assertThat(replicationRisk(joinWithKeys(INNER), OVER_LIMIT, SETTINGS)).isEqualTo(100);
        assertThat(replicationRisk(joinWithoutKeys(INNER), OVER_LIMIT, SETTINGS)).isEqualTo(1);
    }

    @Test
    void testPartitioning()
    {
        CascadesSettings broadcast = settings(BROADCAST).build();
        CascadesSettings broadcastInQueryOrder = settings(BROADCAST).joinReorderingStrategy(NONE).build();
        assertThat(canPartition(SETTINGS)).isTrue();
        assertThat(canPartition(settings(PARTITIONED).build())).isTrue();
        assertThat(canPartition(broadcast)).isFalse();

        for (JoinType type : JoinType.values()) {
            LogicalJoin join = joinWithKeys(type);
            assertThat(canPartition(join, SETTINGS)).describedAs(type.toString()).isTrue();
            assertThat(canPartition(join, settings(PARTITIONED).build())).describedAs(type.toString()).isTrue();
            // Neither side of a full join can be copied. The other joins can swap their sides, unless these have to stay.
            assertThat(canPartition(join, broadcast)).describedAs(type.toString()).isEqualTo(type == FULL);
            assertThat(canPartition(join, broadcastInQueryOrder)).describedAs(type.toString()).isEqualTo(!REPLICABLE.contains(type));

            for (CascadesSettings settings : ImmutableSet.of(SETTINGS, settings(PARTITIONED).build(), broadcast, broadcastInQueryOrder)) {
                assertThat(canPartition(joinWithoutKeys(type), settings)).describedAs("%s without keys", type).isFalse();
            }
        }
    }

    @Test
    void testSingleTask()
    {
        // The task needs memory for the whole build side
        assertThat(canRunOnSingleTask(SMALL, true, SETTINGS)).isTrue();
        assertThat(canRunOnSingleTask(OVER_LIMIT, true, SETTINGS)).isFalse();
        assertThat(canRunOnSingleTask(UNKNOWN, true, SETTINGS)).isFalse();
        assertThat(canRunOnSingleTask(SMALL, true, settings(PARTITIONED).build())).isFalse();
        // There is no other way to run the join
        assertThat(canRunOnSingleTask(OVER_LIMIT, false, SETTINGS)).isTrue();
        assertThat(canRunOnSingleTask(UNKNOWN, false, SETTINGS)).isTrue();
    }

    private static CascadesSettings.Builder settings(JoinDistributionType joinDistributionType)
    {
        return CascadesSettings.builder()
                .taskCount(8)
                .taskConcurrency(1)
                .joinDistributionType(joinDistributionType)
                .maxBroadcastSizeInBytes(LIMIT)
                .maxTaskMemoryInBytes(1_000 * LIMIT)
                .maxLargeBroadcastMemoryInBytes(100 * LIMIT);
    }

    private static LogicalJoin joinWithKeys(JoinType type)
    {
        return join(type, IntImmutableList.of(0), IntImmutableList.of(1));
    }

    private static LogicalJoin joinWithoutKeys(JoinType type)
    {
        return join(type, IntImmutableList.of(), IntImmutableList.of());
    }

    private static LogicalJoin join(JoinType type, IntImmutableList leftKeys, IntImmutableList rightKeys)
    {
        return new LogicalJoin(type, leftKeys, rightKeys, Optional.empty(), SymbolSet.empty(), false);
    }

    private static GroupProperties build(double sizeInBytes, StatsConfidence confidence)
    {
        return build(sizeInBytes, 1, confidence, 1, false);
    }

    private static GroupProperties build(double sizeInBytes, double rowCount, StatsConfidence confidence, double guessedSelectivity, boolean atMostOneRow)
    {
        return new GroupProperties(
                new LogicalProperties(SymbolSet.empty(), RowConstraints.none(), atMostOneRow),
                new RowEstimate(new PlanNodeStatsEstimate(rowCount, ImmutableMap.of()), confidence, guessedSelectivity, sizeInBytes));
    }
}
