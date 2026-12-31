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

/// Something that keeps spilled data on the worker's spill disks and can move it
/// elsewhere when the [NodeDiskManager] asks for the space.
///
/// The manager holds no lock while it calls a consumer, so a consumer may call
/// it back. The byte counts are read often and from any thread, including
/// drivers, so they must not wait for IO.
interface DiskConsumer
{
    DiskTier tier();

    /// Bytes on local disk, including those being reclaimed.
    long usedBytes();

    /// Bytes still on disk that need no further reclaim at `urgency`: they are
    /// on their way out or, for [ReclaimUrgency#ROUTINE], also have a copy
    /// elsewhere and can leave at once when evicted. The manager does not ask
    /// any consumer for these bytes again.
    long reclaimingBytes(ReclaimUrgency urgency);

    /// Free up to about `targetBytes`, or start to, and return how many bytes
    /// that covers: less when there is no more to reclaim at `urgency`, and
    /// nothing that is already being reclaimed. Must not wait for data to be
    /// copied elsewhere.
    long reclaim(long targetBytes, ReclaimUrgency urgency);
}
