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
package io.trino.execution.v2;

import io.trino.execution.StageId;
import io.trino.execution.TaskId;
import io.trino.execution.TaskStateMachine;
import io.trino.execution.v2.DriverControl.TimingPhase;
import io.trino.operator.DriverContext;
import io.trino.operator.OperatorStats;
import io.trino.operator.TaskContext;
import org.assertj.core.api.ThrowableAssert.ThrowingCallable;
import org.junit.jupiter.api.Test;

import java.util.concurrent.ScheduledExecutorService;

import static com.google.common.util.concurrent.MoreExecutors.directExecutor;
import static io.airlift.concurrent.Threads.daemonThreadsNamed;
import static io.trino.SessionTestUtils.TEST_SESSION;
import static io.trino.execution.v2.V2DriverHarness.closeLeaseAfterRelease;
import static io.trino.execution.v2.V2DriverHarness.executionContext;
import static io.trino.execution.v2.V2DriverHarness.v2TaskContext;
import static java.util.concurrent.Executors.newSingleThreadScheduledExecutor;
import static java.util.concurrent.TimeUnit.NANOSECONDS;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

final class TestV2OperatorStats
{
    @Test
    void testGuardsMonotonicCountersAndAppliesWrittenDataCorrections()
    {
        ScheduledExecutorService executor = newSingleThreadScheduledExecutor(daemonThreadsNamed("test-v2-op-stats-%s"));
        try {
            TaskStateMachine stateMachine = new TaskStateMachine(new TaskId(new StageId("stats_q", 0), 0, 0), directExecutor());
            TaskContext task = v2TaskContext(directExecutor(), executor, TEST_SESSION, stateMachine);
            DriverContext driver = task.addPipelineContext(0, true, true, false).addDriverContext();
            ExecutionContext context = executionContext(driver);
            try {
                V2OperatorStats stats = context.stats();

                assertThatThrownBy(() -> stats.recordTiming(null, 1, 1))
                        .isInstanceOf(NullPointerException.class);
                assertRejectsNegative(() -> stats.recordTiming(TimingPhase.PROCESS, -1, 0), "wallNanos");
                assertRejectsNegative(() -> stats.recordTiming(TimingPhase.SOURCE, 0, -1), "cpuNanos");
                assertRejectsNegative(() -> stats.recordBlocked(-1), "wallNanos");
                assertRejectsNegative(() -> stats.recordProcessedInput(-1, 0), "sizeInBytes");
                assertRejectsNegative(() -> stats.recordProcessedInput(0, -1), "positions");
                assertRejectsNegative(() -> stats.recordOutput(-1, 0), "sizeInBytes");
                assertRejectsNegative(() -> stats.recordOutput(0, -1), "positions");
                assertRejectsNegative(() -> stats.recordPhysicalInputWithTiming(-1, 0, 0), "sizeInBytes");
                assertRejectsNegative(() -> stats.recordPhysicalInputWithTiming(0, -1, 0), "positions");
                assertRejectsNegative(() -> stats.recordPhysicalInputWithTiming(0, 0, -1), "readNanos");
                assertRejectsNegative(() -> stats.recordNetworkInput(-1, 0), "sizeInBytes");
                assertRejectsNegative(() -> stats.recordNetworkInput(0, -1), "positions");
                assertRejectsNegative(() -> stats.recordDynamicFilterSplitProcessed(-1), "dynamicFilterSplits");
                assertRejectsNegative(() -> stats.recordWriterInputDataSize(-1), "sizeInBytes");
                assertRejectsNegative(() -> stats.recordSpilledData(-1), "sizeInBytes");

                // Zero and positive values accumulate cleanly, and physical written data accepts negative compression deltas.
                stats.recordCall(TimingPhase.SOURCE);
                stats.recordTiming(TimingPhase.SOURCE, 0, 0);
                stats.recordTiming(TimingPhase.SOURCE, 100, 40);
                stats.recordCall(TimingPhase.PROCESS);
                stats.recordCall(TimingPhase.PROCESS);
                stats.recordTiming(TimingPhase.PROCESS, 200, 80);
                stats.recordCall(TimingPhase.FINISH);
                stats.recordTiming(TimingPhase.FINISH, 50, 20);
                stats.recordBlocked(0);
                stats.recordBlocked(700);
                stats.recordProcessedInput(0, 0);
                stats.recordProcessedInput(512, 12);
                stats.recordOutput(0, 0);
                stats.recordOutput(256, 6);
                stats.recordPhysicalInputWithTiming(0, 0, 0);
                stats.recordPhysicalInputWithTiming(1024, 24, 300);
                stats.recordNetworkInput(0, 0);
                stats.recordNetworkInput(128, 4);
                stats.recordDynamicFilterSplitProcessed(0);
                stats.recordDynamicFilterSplitProcessed(3);
                stats.recordWriterInputDataSize(0);
                stats.recordWriterInputDataSize(640);
                stats.recordPhysicalWrittenData(0);
                stats.recordPhysicalWrittenData(320);
                stats.recordPhysicalWrittenData(-100);
                stats.recordSpilledData(0);
                stats.recordSpilledData(70);

                OperatorStats snapshot = stats.toOperatorStats();
                assertThat(snapshot.getGetOutputCalls()).isEqualTo(1);
                assertThat(snapshot.getGetOutputWall().roundTo(NANOSECONDS)).isEqualTo(100);
                assertThat(snapshot.getGetOutputCpu().roundTo(NANOSECONDS)).isEqualTo(40);
                assertThat(snapshot.getAddInputCalls()).isEqualTo(2);
                assertThat(snapshot.getAddInputWall().roundTo(NANOSECONDS)).isEqualTo(200);
                assertThat(snapshot.getAddInputCpu().roundTo(NANOSECONDS)).isEqualTo(80);
                assertThat(snapshot.getFinishCalls()).isEqualTo(1);
                assertThat(snapshot.getFinishWall().roundTo(NANOSECONDS)).isEqualTo(50);
                assertThat(snapshot.getFinishCpu().roundTo(NANOSECONDS)).isEqualTo(20);
                assertThat(snapshot.getBlockedWall().roundTo(NANOSECONDS)).isEqualTo(700);
                assertThat(snapshot.getInputDataSize().toBytes()).isEqualTo(512);
                assertThat(snapshot.getInputPositions()).isEqualTo(12);
                assertThat(snapshot.getOutputDataSize().toBytes()).isEqualTo(256);
                assertThat(snapshot.getOutputPositions()).isEqualTo(6);
                assertThat(snapshot.getPhysicalInputDataSize().toBytes()).isEqualTo(1024);
                assertThat(snapshot.getPhysicalInputPositions()).isEqualTo(24);
                assertThat(snapshot.getPhysicalInputReadTime().roundTo(NANOSECONDS)).isEqualTo(300);
                assertThat(snapshot.getInternalNetworkInputDataSize().toBytes()).isEqualTo(128);
                assertThat(snapshot.getInternalNetworkInputPositions()).isEqualTo(4);
                assertThat(snapshot.getDynamicFilterSplitsProcessed()).isEqualTo(3);
                assertThat(stats.writerInputDataSize()).isEqualTo(640);
                assertThat(snapshot.getPhysicalWrittenDataSize().toBytes()).isEqualTo(220);
                assertThat(snapshot.getSpilledDataSize().toBytes()).isEqualTo(70);
            }
            finally {
                closeLeaseAfterRelease(context);
                stateMachine.finished();
            }
        }
        finally {
            executor.shutdownNow();
        }
    }

    private static void assertRejectsNegative(ThrowingCallable action, String expectedParameter)
    {
        assertThatThrownBy(action)
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining(expectedParameter);
    }
}
