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

import io.airlift.log.Logger;
import io.trino.spi.Page;
import io.trino.spi.TrinoException;
import jakarta.annotation.Nullable;

import java.util.function.LongFunction;
import java.util.function.LongSupplier;

import static io.trino.spi.StandardErrorCode.CORRUPT_PAGE;
import static java.util.Objects.requireNonNull;

/// Reads a run through the block cache. A damaged block on local disk must not
/// fail a query whose object is intact. So when a page does not decode, this
/// starts over at that page without the cache, once. What does not decode then
/// is damaged in the object.
final class CachedRunReader
        implements SpillRunReader
{
    private static final Logger log = Logger.get(CachedRunReader.class);

    private final LongSupplier nextPageOffset;
    private final LongFunction<SpillRunReader> reopen;
    private SpillRunReader reader;
    private boolean reopened;
    private long earlierDiskBytes;

    /// `nextPageOffset` tells where in the run `reader` is. `reopen` drops the
    /// cached blocks at such an offset, and reads the rest of the range from
    /// remote storage. It runs after `reader` is closed.
    CachedRunReader(SpillRunReader reader, LongSupplier nextPageOffset, LongFunction<SpillRunReader> reopen)
    {
        this.reader = requireNonNull(reader, "reader is null");
        this.nextPageOffset = requireNonNull(nextPageOffset, "nextPageOffset is null");
        this.reopen = requireNonNull(reopen, "reopen is null");
    }

    @Nullable
    @Override
    public Page nextPage()
    {
        try {
            return reader.nextPage();
        }
        catch (TrinoException e) {
            if (reopened || !e.getErrorCode().equals(CORRUPT_PAGE.toErrorCode())) {
                throw e;
            }
            log.warn(e, "Failed to decode spill that was read through the local cache, so it is read again from remote storage");
            reopened = true;
            try {
                // As for any reader, this waits for at most one read.
                reader.close();
            }
            catch (RuntimeException closeFailure) {
                log.warn(closeFailure, "Failed to close the reader of spill that is read again");
            }
            SpillRunReader replacement = reopen.apply(nextPageOffset.getAsLong());
            earlierDiskBytes = reader.readDiskBytes();
            reader = replacement;
            return reader.nextPage();
        }
    }

    @Override
    public long readDiskBytes()
    {
        return earlierDiskBytes + reader.readDiskBytes();
    }

    @Override
    public void close()
    {
        reader.close();
    }
}
