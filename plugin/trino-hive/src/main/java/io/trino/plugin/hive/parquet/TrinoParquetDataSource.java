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
package io.trino.plugin.hive.parquet;

import io.airlift.slice.Slice;
import io.trino.filesystem.TrinoInput;
import io.trino.filesystem.TrinoInputFile;
import io.trino.parquet.AbstractParquetDataSource;
import io.trino.parquet.ParquetDataSourceId;
import io.trino.parquet.ParquetPrefetchLimiter;
import io.trino.parquet.ParquetReaderOptions;
import io.trino.plugin.base.metrics.FileFormatDataSourceStats;
import io.trino.spi.metrics.Metrics;

import java.io.IOException;
import java.util.Optional;

import static java.util.Objects.requireNonNull;

public class TrinoParquetDataSource
        extends AbstractParquetDataSource
{
    private final FileFormatDataSourceStats stats;
    private final TrinoInputFile file;
    private final TrinoInput input;

    public TrinoParquetDataSource(TrinoInputFile file, ParquetReaderOptions options, FileFormatDataSourceStats stats)
            throws IOException
    {
        this(file, options, stats, Optional.empty());
    }

    public TrinoParquetDataSource(TrinoInputFile file, ParquetReaderOptions options, FileFormatDataSourceStats stats, Optional<ParquetPrefetchLimiter> prefetchLimiter)
            throws IOException
    {
        super(new ParquetDataSourceId(file.location().toString()), file.length(), options, prefetchLimiter);
        this.stats = requireNonNull(stats, "stats is null");
        this.file = file;
        this.input = file.newInput();
    }

    @Override
    public void close()
            throws IOException
    {
        try {
            super.close();
        }
        finally {
            input.close();
        }
    }

    @Override
    protected Slice readTailInternal(int length)
            throws IOException
    {
        long readStart = System.nanoTime();
        Slice tail = input.readTail(length);
        stats.readDataBytesPerSecond(tail.length(), System.nanoTime() - readStart);
        return tail;
    }

    @Override
    protected void readInternal(long position, byte[] buffer, int bufferOffset, int bufferLength)
            throws IOException
    {
        long readStart = System.nanoTime();
        input.readFully(position, buffer, bufferOffset, bufferLength);
        stats.readDataBytesPerSecond(bufferLength, System.nanoTime() - readStart);
    }

    @Override
    protected Metrics readPrefetched(long position, byte[] buffer)
            throws IOException
    {
        // TrinoInput is not necessarily safe for concurrent reads, so every prefetch opens its own
        try (TrinoInput prefetchInput = file.newInput()) {
            long readStart = System.nanoTime();
            prefetchInput.readFully(position, buffer, 0, buffer.length);
            stats.readDataBytesPerSecond(buffer.length, System.nanoTime() - readStart);
            return prefetchInput.getMetrics();
        }
    }

    @Override
    public Metrics getMetrics()
    {
        if (!isPrefetchEnabled()) {
            return input.getMetrics();
        }
        return input.getMetrics().mergeWith(super.getMetrics());
    }
}
