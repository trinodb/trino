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

import io.airlift.slice.Slice;
import io.trino.execution.buffer.CompressionCodec;

import static com.google.common.base.MoreObjects.toStringHelper;
import static com.google.common.base.Preconditions.checkArgument;
import static java.util.Objects.requireNonNull;

/// Everything another worker needs to read a published run from remote storage.
/// It holds the run's encryption key, so it travels only between Trino nodes.
///
/// @param id the run id its frames are bound to, which may differ from its [SpillRunHandle] id
/// @param remoteOffset where the run starts in the object
/// @param remoteObjectLength the length of the whole object, which may hold other runs
/// @param bundled whether the object holds several runs, so no one run may delete it. The
///         offset cannot tell, because the first run of a bundle starts at zero.
/// @param maxFrameBytes the stored size of the run's largest page frame, or zero for an
///         empty run
public record SpillRunDescriptor(
        String id,
        String remoteKey,
        long remoteOffset,
        long remoteObjectLength,
        boolean bundled,
        long rowCount,
        long uncompressedBytes,
        long diskBytes,
        int maxFrameBytes,
        CompressionCodec compressionCodec,
        Slice encryptionKey)
{
    public SpillRunDescriptor
    {
        requireNonNull(id, "id is null");
        requireNonNull(remoteKey, "remoteKey is null");
        checkArgument(remoteOffset >= 0, "remoteOffset is negative");
        checkArgument(remoteObjectLength >= 0, "remoteObjectLength is negative");
        checkArgument(rowCount >= 0, "rowCount is negative");
        checkArgument(uncompressedBytes >= 0, "uncompressedBytes is negative");
        checkArgument(diskBytes >= 0, "diskBytes is negative");
        checkArgument(maxFrameBytes >= 0, "maxFrameBytes is negative");
        checkArgument(maxFrameBytes <= diskBytes, "maxFrameBytes is greater than diskBytes");
        checkArgument(remoteObjectLength >= remoteOffset && remoteObjectLength - remoteOffset >= diskBytes, "Run ends after its object");
        requireNonNull(compressionCodec, "compressionCodec is null");
        requireNonNull(encryptionKey, "encryptionKey is null");
    }

    @Override
    public String toString()
    {
        return toStringHelper(this)
                .add("id", id)
                .add("remoteKey", remoteKey)
                .add("remoteOffset", remoteOffset)
                .add("remoteObjectLength", remoteObjectLength)
                .add("bundled", bundled)
                .add("rowCount", rowCount)
                .add("uncompressedBytes", uncompressedBytes)
                .add("diskBytes", diskBytes)
                .add("maxFrameBytes", maxFrameBytes)
                .add("compressionCodec", compressionCodec)
                .add("encryptionKey", "[REDACTED]")
                .toString();
    }
}
