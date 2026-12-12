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
package io.trino.operator;

/// Where a runtime constraint's producer runs relative to the consuming task.
public enum RuntimeConstraintProducerLocality
{
    /// A producer in the same task publishes to the task's consumers without a coordinator round trip.
    SAME_TASK,
    /// The constraint arrives from the coordinator, collected from other tasks.
    OTHER_TASK,
}
