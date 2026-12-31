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
package io.trino.execution.v2.spill;

/// How badly the worker needs local disk space back.
enum ReclaimUrgency
{
    /// Prepare for pressure: start copying spill elsewhere so that it can leave
    /// the disk quickly. Copied spill may stay for reads.
    ROUTINE,
    /// Free the space.
    EVICT,
    /// The disk is nearly full. Free the space, even from data that is too
    /// small or too recent to be worth moving otherwise.
    EMERGENCY,
}
