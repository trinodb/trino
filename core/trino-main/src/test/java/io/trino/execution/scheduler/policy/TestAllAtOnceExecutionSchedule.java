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
package io.trino.execution.scheduler.policy;

import com.google.common.collect.ImmutableList;
import io.trino.sql.planner.PlanFragment;
import io.trino.sql.planner.plan.PlanFragmentId;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.util.ArrayList;
import java.util.List;

import static com.google.common.collect.ImmutableList.toImmutableList;
import static io.trino.execution.scheduler.policy.AllAtOnceExecutionSchedule.getPreferredScheduleOrder;
import static io.trino.execution.scheduler.policy.PlanUtils.createJoinPlanFragment;
import static io.trino.execution.scheduler.policy.PlanUtils.createTableScanPlanFragment;
import static io.trino.sql.planner.plan.JoinType.INNER;
import static org.assertj.core.api.Assertions.assertThat;

final class TestAllAtOnceExecutionSchedule
{
    @Test
    @Timeout(30)
    void testChainOfSharedFragments()
    {
        // both sides of each join read the fragment before it, so the number of paths doubles with every fragment
        List<PlanFragment> sourcesFirst = new ArrayList<>();
        sourcesFirst.add(createTableScanPlanFragment("scan"));
        for (int i = 0; i < 40; i++) {
            PlanFragment source = sourcesFirst.getLast();
            sourcesFirst.add(createJoinPlanFragment(INNER, "join" + i, source, source));
        }
        List<PlanFragmentId> expected = sourcesFirst.stream()
                .map(PlanFragment::getId)
                .collect(toImmutableList());
        assertThat(getPreferredScheduleOrder(ImmutableList.copyOf(sourcesFirst.reversed()))).isEqualTo(expected);
    }
}
