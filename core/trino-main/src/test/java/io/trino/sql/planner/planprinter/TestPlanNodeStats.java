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
package io.trino.sql.planner.planprinter;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import io.airlift.units.DataSize;
import io.airlift.units.Duration;
import io.trino.spi.metrics.Metrics;
import io.trino.sql.planner.plan.PlanNodeId;
import org.junit.jupiter.api.Test;

import static java.util.concurrent.TimeUnit.MILLISECONDS;
import static java.util.concurrent.TimeUnit.NANOSECONDS;
import static org.assertj.core.api.Assertions.assertThat;

public class TestPlanNodeStats
{
    @Test
    public void testMergeWithPreservesSubMillisecondPhysicalInputReadTime()
    {
        PlanNodeId planNodeId = new PlanNodeId("scan");
        PlanNodeStats first = createPlanNodeStats(planNodeId, new Duration(400_001, NANOSECONDS));
        PlanNodeStats second = createPlanNodeStats(planNodeId, new Duration(700_002, NANOSECONDS));

        PlanNodeStats mergedSingle = first.mergeWith(second);
        PlanNodeStats mergedList = first.mergeWith(ImmutableList.of(second));

        Duration expectedReadTime = new Duration(1_100_003, NANOSECONDS);
        assertThat(mergedSingle.getPlanNodePhysicalInputReadTime()).isEqualTo(expectedReadTime);
        assertThat(mergedList.getPlanNodePhysicalInputReadTime()).isEqualTo(expectedReadTime);
    }

    private static PlanNodeStats createPlanNodeStats(PlanNodeId planNodeId, Duration physicalInputReadTime)
    {
        return new PlanNodeStats(
                planNodeId,
                new Duration(10, MILLISECONDS),
                new Duration(5, MILLISECONDS),
                new Duration(2, MILLISECONDS),
                100,
                DataSize.ofBytes(1024),
                DataSize.ofBytes(512),
                physicalInputReadTime,
                50,
                DataSize.ofBytes(512),
                DataSize.ofBytes(0),
                ImmutableMap.of(),
                Metrics.EMPTY);
    }
}
