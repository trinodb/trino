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
package io.trino.server.remotetask;

import io.trino.execution.TaskId;
import io.trino.sql.planner.runtimeconstraint.RuntimeConstraintContributionBatch;

/// The coordinator's end of the runtime constraint contributions of remote tasks. A remote task exchanges runtime
/// constraints only when its query has a sink for them.
public interface RuntimeConstraintContributionSink
{
    /// Receives a batch of contributions fetched from the task, in sequence order.
    void addTaskRuntimeConstraintContributions(TaskId taskId, RuntimeConstraintContributionBatch batch);

    /// The coordinator cannot fetch the task's pending contributions, so it never receives them.
    void taskRuntimeConstraintContributionsUndeliverable(TaskId taskId);
}
