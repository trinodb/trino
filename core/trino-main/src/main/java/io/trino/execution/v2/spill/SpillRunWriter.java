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

import io.trino.plugin.base.util.UncheckedCloseable;
import io.trino.spi.Page;

/// Writes one spill run on the driver thread.
public interface SpillRunWriter
        extends UncheckedCloseable
{
    /// Copies or serializes the page before returning, so the caller can
    /// release it. May wait on the driver for IO.
    void append(Page page);

    /// Serialized bytes written so far, updated synchronously on each [#append].
    /// Callers that lay out page-aligned segments in one run record these
    /// offsets and read segments back with [SpillStorage#openRunRange].
    default long writtenDiskBytes()
    {
        throw new UnsupportedOperationException("writtenDiskBytes is not supported");
    }

    /// Flush and close the run, and return its handle. No append may follow.
    SpillRunHandle seal();

    /// Without a seal, delete the partial run. Return only after in-flight
    /// IO has dropped every page, so the caller can then stop funding the
    /// buffers. Wait for that IO directly, not through the driver: a canceled
    /// driver can no longer wait.
    @Override
    void close();
}
