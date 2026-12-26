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

/// Who needs the bytes that a reclaim frees. Maintenance headroom serves
/// higher priorities first, and a driver reclaiming for a higher priority
/// runs ahead of its ordinary scheduling.
public enum ReclaimPriority
{
    /// An operator spills its own state after the budget denied its growth.
    ROUTINE,
    /// A shrinking budget or a blocked peer in the same query needs the bytes.
    EVACUATION;

    /// Serving order: a higher rank is served first.
    public int rank()
    {
        return switch (this) {
            case ROUTINE -> 0;
            case EVACUATION -> 1;
        };
    }

    public boolean isHigherThan(ReclaimPriority other)
    {
        return rank() > other.rank();
    }

    /// The higher of two priorities, or `first` when they rank equally.
    public static ReclaimPriority higher(ReclaimPriority first, ReclaimPriority second)
    {
        return second.isHigherThan(first) ? second : first;
    }
}
