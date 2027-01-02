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
package io.trino.exchange;

import io.trino.execution.v2.spill.SpillRunDescriptor;

import static com.google.common.base.Preconditions.checkArgument;
import static io.airlift.slice.SizeOf.estimatedSizeOf;
import static io.airlift.slice.SizeOf.instanceSize;
import static java.util.Objects.requireNonNull;

/**
 * The bytes of a segment that one task reads. They start and end where pages do.
 */
public record CheckpointRange(SpillRunDescriptor segment, long offset, long length)
{
    private static final int INSTANCE_SIZE = instanceSize(CheckpointRange.class) + instanceSize(SpillRunDescriptor.class);

    public CheckpointRange
    {
        requireNonNull(segment, "segment is null");
        checkArgument(offset >= 0, "offset is negative");
        checkArgument(length >= 0 && length <= segment.diskBytes() - offset, "Range ends after the segment");
    }

    public long retainedSizeInBytes()
    {
        return INSTANCE_SIZE +
                estimatedSizeOf(segment.id()) +
                estimatedSizeOf(segment.remoteKey()) +
                segment.encryptionKey().getRetainedSize();
    }
}
