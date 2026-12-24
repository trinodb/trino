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
import io.trino.execution.StageId;
import io.trino.execution.TaskId;
import io.trino.execution.TaskInfo;
import io.trino.operator.DriverContext;
import io.trino.operator.OperatorContext;
import io.trino.operator.TaskContext;
import io.trino.plugin.base.metrics.LongCount;
import io.trino.spi.metrics.Metrics;
import io.trino.sql.planner.plan.PlanNodeId;
import org.junit.jupiter.api.Test;

import java.net.URI;
import java.util.Optional;
import java.util.concurrent.ScheduledExecutorService;

import static io.trino.SessionTestUtils.TEST_SESSION;
import static io.trino.testing.TestingTaskContext.createTaskContext;
import static java.util.concurrent.Executors.newSingleThreadScheduledExecutor;
import static org.assertj.core.api.Assertions.assertThat;

public class TestPlanNodeStatsSummarizer
{
    @Test
    public void testOutputOperatorMetrics()
    {
        PlanNodeId fragmentRoot = new PlanNodeId("root");
        try (ScheduledExecutorService executor = newSingleThreadScheduledExecutor()) {
            TaskContext taskContext = createTaskContext(executor, executor, TEST_SESSION);
            DriverContext driverContext = taskContext.addPipelineContext(0, true, true, false).addDriverContext();
            driverContext.addOperatorContext(0, fragmentRoot, "TableScanOperator");
            OperatorContext outputOperator = driverContext.addOperatorContext(1, fragmentRoot, "PartitionedOutputOperator");
            outputOperator.setLatestMetrics(new Metrics(ImmutableMap.of("bytes", new LongCount(2))));
            outputOperator.setPipelineOperatorMetricsSupplier(() -> new Metrics(ImmutableMap.of("bytes", new LongCount(3))));
            TaskInfo task = TaskInfo.createInitialTask(
                    new TaskId(new StageId("query", 0), 0, 0),
                    URI.create("fake://task"),
                    "node",
                    false,
                    Optional.empty(),
                    taskContext.getTaskStats());

            PlanNodeStats stats = PlanNodeStatsSummarizer.aggregateTaskStats(ImmutableList.of(task, task)).get(fragmentRoot);
            assertThat(stats.getOutputOperatorMetrics().getMetrics().get("bytes")).isEqualTo(new LongCount(10));
        }
    }
}
