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
package io.trino.execution;

import io.trino.sql.planner.plan.PlanNodeId;

import java.util.Optional;
import java.util.OptionalInt;

/// Scheduling metadata and factory lifetime shared by the two local planners.
/// Each engine binds and executes its own drivers.
public interface TaskPipeline
{
    int getPipelineId();

    boolean isInputDriver();

    boolean isOutputDriver();

    Optional<PlanNodeId> getSourceId();

    OptionalInt getDriverInstances();

    /// Release the factories once all drivers are bound, or when the task terminates.
    void noMoreDrivers();

    boolean isNoMoreDrivers();
}
