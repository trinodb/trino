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

import static com.google.common.base.Preconditions.checkArgument;
import static java.util.Objects.requireNonNull;

/// An immutable, sealed spill run.
///
/// @param maxFrameBytes the stored size of the run's largest page frame, or zero for an
///         empty run
public record SpillRunHandle(String id, long rowCount, long uncompressedBytes, long diskBytes, int maxFrameBytes)
{
    public SpillRunHandle
    {
        requireNonNull(id, "id is null");
        checkArgument(rowCount >= 0, "rowCount is negative");
        checkArgument(uncompressedBytes >= 0, "uncompressedBytes is negative");
        checkArgument(diskBytes >= 0, "diskBytes is negative");
        checkArgument(maxFrameBytes >= 0, "maxFrameBytes is negative");
        checkArgument(maxFrameBytes <= diskBytes, "maxFrameBytes is greater than diskBytes");
    }
}
