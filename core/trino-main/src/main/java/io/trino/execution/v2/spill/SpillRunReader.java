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
import jakarta.annotation.Nullable;

/// Reads one sealed spill run on the driver thread, in write order.
public interface SpillRunReader
        extends UncheckedCloseable
{
    /// The next page, or null at the end of the run. May wait on the driver
    /// for IO. The caller owns the returned page: it never aliases the
    /// reader's buffers, so it stays valid after later calls and after close.
    @Nullable
    Page nextPage();

    /// Compressed bytes read from disk by this reader so far.
    /// After [#close], reflects all bytes read before closing (including any
    /// in-flight prefetch settled on close).
    default long readDiskBytes()
    {
        return 0;
    }

    /// Return only after in-flight IO has dropped every page, so the caller
    /// can then stop funding the buffers. Wait for that IO directly, not
    /// through the driver: a canceled driver can no longer wait. The run stays
    /// until deleted.
    @Override
    void close();
}
