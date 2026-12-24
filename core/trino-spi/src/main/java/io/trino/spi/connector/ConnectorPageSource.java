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
package io.trino.spi.connector;

import io.trino.spi.metrics.Metrics;

import java.io.Closeable;
import java.io.IOException;
import java.util.OptionalLong;
import java.util.concurrent.CompletableFuture;

public interface ConnectorPageSource
        extends Closeable
{
    CompletableFuture<?> NOT_BLOCKED = CompletableFuture.completedFuture(null);

    /**
     * Gets the number of input bytes processed by this page source so far.
     * If size is not available, this method should return zero.
     */
    long getCompletedBytes();

    /**
     * Gets the number of input rows processed by this page source so far.
     * By default, the positions count of the page returned from getNextPage
     * is used to calculate the number of input rows.
     */
    default OptionalLong getCompletedPositions()
    {
        return OptionalLong.empty();
    }

    /**
     * Gets the wall time this page source spent reading data from the input.
     * If read time is not available, this method should return zero.
     */
    long getReadTimeNanos();

    /**
     * Will this page source product more pages?
     */
    boolean isFinished();

    /**
     * Gets the next page of data. This method is allowed to return null.
     * This method is not called after {@link #isFinished()} returns {@code true}.
     */
    default SourcePage getNextSourcePage()
    {
        throw new UnsupportedOperationException();
    }

    /**
     * Get the total memory that needs to be reserved in the memory pool.
     * This memory should include any buffers, etc. that are used for reading data.
     *
     * @return the memory used so far in table read
     * @deprecated Implementations should report memory through the {@link MemoryContext} supplied to {@link ConnectorPageSourceProvider}.
     */
    @Deprecated
    default long getMemoryUsage()
    {
        return 0;
    }

    /// Returns how many bytes of the page's storage this page source has already
    /// reserved in the memory context, so the caller does not reserve them again.
    ///
    /// The memory context is the exact instance passed to `createPageSource` of
    /// [ConnectorPageSourceProvider], and the page is the one the last call to
    /// [#getNextSourcePage()] returned. Return zero for any other memory context
    /// or page.
    ///
    /// Count only storage that the retained size of the page's loaded blocks
    /// includes, and that the page returned by [SourcePage#getPage()] still
    /// references. Count each allocation once. This method must not load data or
    /// change the reported memory usage.
    ///
    /// The result can change each time the caller loads a block, gets the whole
    /// page or selects positions, even when [SourcePage#trySelectPositions(int[], int, int)]
    /// returns `false`, so the caller asks again after each of these.
    ///
    /// The counted storage must stay reserved until the next call to
    /// [#getNextSourcePage()] or [#close()]. A caller that keeps the data longer
    /// reserves it independently before that call.
    ///
    /// A page source that wraps another one and overrides this method must answer
    /// for the pages it returns itself.
    default long coveredBytes(MemoryContext memoryContext, SourcePage page)
    {
        return 0;
    }

    /**
     * Immediately finishes this page source.  Trino will always call this method.
     */
    @Override
    void close()
            throws IOException;

    /**
     * Returns a future that will be completed when the page source becomes
     * unblocked.  If the page source is not blocked, this method should return
     * {@code NOT_BLOCKED}.
     */
    default CompletableFuture<?> isBlocked()
    {
        return NOT_BLOCKED;
    }

    /**
     * Returns the connector's metrics, mapping a metric ID to its latest value.
     * Each call must return an immutable snapshot of available metrics.
     * Same ID metrics are merged across all tasks and exposed via OperatorStats.
     * This method can be called after the page source is closed.
     */
    default Metrics getMetrics()
    {
        return Metrics.EMPTY;
    }
}
