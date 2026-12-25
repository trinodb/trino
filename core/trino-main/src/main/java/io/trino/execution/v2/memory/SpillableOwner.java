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
package io.trino.execution.v2.memory;

/// Operator state that the query budget can ask to spill or compact.
///
/// The budget never runs a reclaim on its own thread. It records a target
/// and wakes the owner's driver, which calls [#reclaim] on the driver thread
/// at its next safe point. An owner without a driver, such as an output buffer,
/// reclaims on an executor when it is signaled, and nobody calls [#reclaim].
public interface SpillableOwner
{
    /// Bytes a reclaim could release now, and zero while a reclaim would
    /// release nothing, such as during an emit that still reads the state.
    /// Report a positive value only if [#reclaim] will release memory;
    /// otherwise zero the report before returning zero. Any thread may call
    /// this while holding memory locks, so return a value the owner maintains,
    /// without taking a lock.
    long reclaimableBytes();

    /// Spill or compact until at least `targetBytes` are released or nothing
    /// reclaimable remains, and return the bytes released. Runs on the owner's
    /// driver thread, possibly while the operator is suspended in an emit or
    /// its own reservation, so release only storage that no suspended frame
    /// still uses. It may wait for maintenance headroom and spill IO, but must
    /// not grow the query's charge.
    long reclaim(long targetBytes);
}
