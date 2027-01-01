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
package io.trino.sql.planner.v2.cascades;

import com.google.common.collect.ImmutableList;
import io.trino.sql.ir.Reference;
import io.trino.sql.planner.v2.cascades.operator.LogicalFilter;
import io.trino.sql.planner.v2.cascades.operator.PhysicalFilter;
import io.trino.sql.planner.v2.cascades.operator.PhysicalOperator;
import io.trino.sql.planner.v2.cascades.property.DistributionSpec.Distributed;
import io.trino.sql.planner.v2.cascades.property.DistributionSpec.Hash;
import io.trino.sql.planner.v2.cascades.property.DistributionSpec.Single;
import io.trino.sql.planner.v2.cascades.property.OptimizationGoal;
import io.trino.sql.planner.v2.cascades.property.PhysicalPropertySet;
import io.trino.sql.planner.v2.cascades.property.PropertyPool;
import it.unimi.dsi.fastutil.ints.IntImmutableList;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.stream.IntStream;

import static com.google.common.collect.ImmutableList.toImmutableList;
import static io.trino.spi.type.BooleanType.BOOLEAN;
import static org.assertj.core.api.Assertions.assertThat;

final class TestWinnerTable
{
    private static final PropertyPool POOL = new PropertyPool();
    private static final OptimizationGoal SINGLE = POOL.goal(POOL.properties(new Single()));
    private static final OptimizationGoal DISTRIBUTED = POOL.goal(POOL.properties(new Distributed()));

    @Test
    void testKeepsCheapestPlanPerGoal()
    {
        WinnerTable winners = new WinnerTable();
        assertThat(winners.winner(SINGLE)).isEmpty();
        assertThat(winners.cost(SINGLE)).isInfinite();

        Winner first = winner("first", 10);
        assertThat(winners.offer(SINGLE, first)).isTrue();
        assertThat(winners.offer(SINGLE, winner("tied", 10))).isFalse();
        assertThat(winners.winner(SINGLE)).contains(first);
        assertThat(winners.winner(DISTRIBUTED)).isEmpty();

        Winner cheaper = winner("cheaper", 9);
        assertThat(winners.offer(SINGLE, cheaper)).isTrue();
        assertThat(winners.winner(SINGLE)).contains(cheaper);
        assertThat(winners.cost(SINGLE)).isEqualTo(9);
    }

    @Test
    void testLowerBound()
    {
        WinnerTable winners = new WinnerTable();
        assertThat(winners.lowerBound(SINGLE)).isZero();

        winners.raiseLowerBound(SINGLE, 5);
        winners.raiseLowerBound(SINGLE, 3);
        assertThat(winners.lowerBound(SINGLE)).isEqualTo(5);

        winners.offer(SINGLE, winner("plan", 8));
        assertThat(winners.isOptimal(SINGLE)).isFalse();
        winners.raiseLowerBound(SINGLE, 8);
        assertThat(winners.isOptimal(SINGLE)).isTrue();
    }

    @Test
    void testManyGoals()
    {
        WinnerTable winners = new WinnerTable();
        List<PhysicalPropertySet> properties = IntStream.range(0, 10)
                .mapToObj(key -> POOL.properties(new Hash(IntImmutableList.of(key))))
                .collect(toImmutableList());
        for (int i = 0; i < properties.size(); i++) {
            winners.raiseLowerBound(POOL.goal(properties.get(i)), i);
            winners.raiseLowerBound(POOL.goalWithoutExchange(properties.get(i)), 100 + i);
        }
        assertThat(winners.size()).isEqualTo(20);
        assertThat(winners.lowerBound(POOL.goal(properties.get(7)))).isEqualTo(7);
        assertThat(winners.lowerBound(POOL.goalWithoutExchange(properties.get(7)))).isEqualTo(107);
    }

    private static Winner winner(String name, double cost)
    {
        PhysicalOperator operator = new PhysicalFilter(new LogicalFilter(new Reference(BOOLEAN, name)));
        return new Winner(operator, ImmutableList.of(), POOL.properties(new Single()), cost);
    }
}
