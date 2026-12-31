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

/// The kinds of spilled data that a worker can move off its spill disks, in the
/// order it does so. A tier is asked only for what the tiers before it could not
/// free. Caches are not among them: the node's
/// [io.trino.spi.disk.DiskSpaceManager] takes their space back.
enum DiskTier
{
    /// Spilled output that several consumers read.
    MULTI_CONSUMER_BUFFER,
    /// Spilled operator state, the last to leave local disk.
    SPILL_HOT,
}
