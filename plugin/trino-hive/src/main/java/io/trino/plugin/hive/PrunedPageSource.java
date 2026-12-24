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
package io.trino.plugin.hive;

import io.trino.memory.context.AggregatedMemoryContext;
import io.trino.spi.connector.ConnectorPageSource;
import io.trino.spi.connector.EmptyPageSource;
import io.trino.spi.metrics.Metrics;

import java.io.Closeable;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.util.OptionalLong;

import static java.util.Objects.requireNonNull;

// The reader has already closed. Only its final input statistics survive.
public final class PrunedPageSource
        extends EmptyPageSource
{
    private final long completedBytes;
    private final long readTimeNanos;
    private final Metrics metrics;

    private PrunedPageSource(ConnectorPageSource source)
    {
        completedBytes = source.getCompletedBytes();
        readTimeNanos = source.getReadTimeNanos();
        metrics = source.getMetrics();
    }

    // Only for a fully constructed reader with no selected stripes or row groups.
    // The factory owns the split context, including any file cache outside the reader's child context.
    public static PrunedPageSource finish(ConnectorPageSource source, AggregatedMemoryContext splitMemory)
    {
        requireNonNull(source, "source is null");
        requireNonNull(splitMemory, "splitMemory is null");
        try (Closeable _ = splitMemory::close) {
            source.close();
            return new PrunedPageSource(source);
        }
        catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    @Override
    public long getCompletedBytes()
    {
        return completedBytes;
    }

    @Override
    public OptionalLong getCompletedPositions()
    {
        return OptionalLong.of(0);
    }

    @Override
    public long getReadTimeNanos()
    {
        return readTimeNanos;
    }

    @Override
    public Metrics getMetrics()
    {
        return metrics;
    }
}
