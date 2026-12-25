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

import com.google.common.collect.ImmutableList;
import io.trino.execution.v2.spill.SpillBufferPool.Lease;

import java.util.List;

import static java.util.Objects.requireNonNull;

/// All bytes of a small run that exist only in memory, and the lease that pays for them.
record StagedBytes(List<byte[]> chunks, Lease lease)
{
    StagedBytes
    {
        chunks = ImmutableList.copyOf(chunks);
        requireNonNull(lease, "lease is null");
    }
}
