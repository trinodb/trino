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
import io.trino.execution.TaskId;
import io.trino.execution.buffer.CompressionCodec;
import io.trino.execution.v2.spill.SpillRunHints.ReadPattern;
import io.trino.spi.QueryId;
import io.trino.spi.type.Type;

import javax.crypto.SecretKey;

import java.util.List;

import static java.util.Objects.requireNonNull;

/// What a run is, from before its first byte until it is deleted, wherever its
/// bytes are. The run id is the one its frames are bound to. The tier is the one
/// the run belongs to while it has a local file.
record RunIdentity(String runId, TaskId taskId, List<Type> types, CompressionCodec compressionCodec, SecretKey encryptionKey, ReadPattern readPattern, DiskTier tier)
{
    RunIdentity
    {
        requireNonNull(runId, "runId is null");
        requireNonNull(taskId, "taskId is null");
        types = ImmutableList.copyOf(types);
        requireNonNull(compressionCodec, "compressionCodec is null");
        requireNonNull(encryptionKey, "encryptionKey is null");
        requireNonNull(readPattern, "readPattern is null");
        requireNonNull(tier, "tier is null");
    }

    QueryId queryId()
    {
        return taskId.queryId();
    }
}
