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

import static java.util.Objects.requireNonNull;

/// What the writer of a run knows about its use. Hints only guide placement:
/// storage may ignore them, and a run reads back the same either way.
public record SpillRunHints(ReadPattern readPattern, DurabilityMode durabilityMode)
{
    public static final SpillRunHints DEFAULT = new SpillRunHints(ReadPattern.READ_ONCE, DurabilityMode.LOCAL_FIRST);

    public SpillRunHints
    {
        requireNonNull(readPattern, "readPattern is null");
        requireNonNull(durabilityMode, "durabilityMode is null");
    }

    public enum ReadPattern
    {
        /// Read once and deleted, as in a merge, so caching what was read is a waste.
        READ_ONCE,
        /// Read by several consumers, or several times.
        MULTI_READ,
    }

    public enum DurabilityMode
    {
        /// Leave local disk only when its space is needed.
        LOCAL_FIRST,
        /// Start copying the run to remote storage as soon as it is sealed. This
        /// is best effort: if the copy fails or would pass a spill limit, the run
        /// stays local until its disk space is needed or it is published.
        EAGER_REMOTE,
    }
}
