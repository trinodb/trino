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

import io.trino.execution.buffer.PartitionedOutputBuffer;
import io.trino.operator.TaskContext;

import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

final class TestingV2Plans
{
    private TestingV2Plans() {}

    /**
     * Destroys the task output and checks that the bound plan released everything it reserved:
     * every pipeline was told no more drivers are coming, and the task holds no user memory and
     * its pool no reserved or revocable bytes.
     */
    static void assertClosed(TaskContext task, PartitionedOutputBuffer buffer, List<PipelinePlan> pipelines)
    {
        buffer.destroy();
        assertThat(pipelines).allMatch(PipelinePlan::isNoMoreDrivers);
        assertThat(task.getMemoryReservation().toBytes()).isZero();
        assertThat(task.getQueryContext().getMemoryPool().getReservedBytes()).isZero();
        assertThat(task.getQueryContext().getMemoryPool().getReservedRevocableBytes()).isZero();
    }
}
