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
package io.trino.execution.progress;

import io.trino.execution.progress.StageWorkPlan.Source;
import io.trino.sql.planner.PlanFragment;
import io.trino.sql.planner.assertions.BasePlanTest;
import org.intellij.lang.annotations.Language;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.stream.IntStream;

import static com.google.common.collect.ImmutableList.toImmutableList;
import static io.trino.sql.planner.LogicalPlanner.Stage.OPTIMIZED_AND_VALIDATED;
import static java.util.stream.Collectors.joining;
import static org.assertj.core.api.Assertions.assertThat;

final class TestStageWorkPlan
        extends BasePlanTest
{
    @Test
    void testPlansOfSameFragmentAreEqual()
    {
        // a different plan means that the query was planned again
        String union = IntStream.range(1, 10)
                .mapToObj(i -> "SELECT custkey FROM orders WHERE totalprice > 1234.56 * " + i)
                .collect(joining(" UNION ALL "));
        for (PlanFragment fragment : fragments("SELECT custkey, count(*) FROM (" + union + ") GROUP BY custkey")) {
            StageWorkPlan plan = StageWorkPlan.create(fragment);
            for (int i = 0; i < 20; i++) {
                assertThat(StageWorkPlan.create(fragment)).isEqualTo(plan);
            }
        }
    }

    @Test
    void testReplicatedSource()
    {
        List<Source> sources = fragments("SELECT * FROM lineitem JOIN nation ON suppkey = nationkey").stream()
                .flatMap(fragment -> StageWorkPlan.create(fragment).sources().stream())
                .collect(toImmutableList());
        assertThat(sources).filteredOn(Source::replicated).singleElement()
                .satisfies(source -> assertThat(source.rows()).isEqualTo(25));
    }

    @Test
    void testStageWithoutTable()
    {
        for (PlanFragment fragment : fragments("SELECT * FROM (VALUES 1, 2, 3) t(x) WHERE x > random(3)")) {
            assertThat(StageWorkPlan.create(fragment).sources()).isNotEmpty();
        }
    }

    private List<PlanFragment> fragments(@Language("SQL") String sql)
    {
        return subplan(sql, OPTIMIZED_AND_VALIDATED, false).getAllFragments();
    }
}
