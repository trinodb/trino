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
package io.trino.plugin.deltalake.transactionlog;

import com.google.common.collect.ImmutableMap;
import io.trino.filesystem.FileEntry;

import java.util.Map;
import java.util.Optional;

import static com.google.common.base.Preconditions.checkArgument;

/**
 * Commit files found by one listing of the transaction log from {@code firstVersion}, where {@code lastVersion} is the latest listed commit, or the checkpoint version when none is listed, and whether it has a checksum file. Versions are not checked for gaps.
 */
public record TransactionLogCommits(long firstVersion, long lastVersion, Map<Long, FileEntry> files, boolean lastVersionChecksum)
{
    public TransactionLogCommits
    {
        checkArgument(firstVersion >= 0 && firstVersion <= lastVersion, "Invalid version range: %s to %s", firstVersion, lastVersion);
        files = ImmutableMap.copyOf(files);
    }

    /**
     * Whether the listing holds the commits after {@code startVersion} through {@code endVersion}, or through {@code lastVersion} without an end version.
     */
    public boolean contains(Optional<Long> startVersion, Optional<Long> endVersion)
    {
        return startVersion.orElse(-1L) + 1 >= firstVersion && endVersion.orElse(lastVersion) <= lastVersion;
    }
}
