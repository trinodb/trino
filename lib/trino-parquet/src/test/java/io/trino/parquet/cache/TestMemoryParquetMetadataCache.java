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
package io.trino.parquet.cache;

import com.google.common.collect.ImmutableList;
import io.airlift.units.DataSize;
import io.trino.parquet.ParquetDataSourceId;
import io.trino.parquet.metadata.ParquetMetadata;
import org.apache.parquet.format.ColumnChunk;
import org.apache.parquet.format.ColumnMetaData;
import org.apache.parquet.format.CompressionCodec;
import org.apache.parquet.format.Encoding;
import org.apache.parquet.format.FieldRepetitionType;
import org.apache.parquet.format.FileMetaData;
import org.apache.parquet.format.RowGroup;
import org.apache.parquet.format.SchemaElement;
import org.apache.parquet.format.Statistics;
import org.apache.parquet.format.Type;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.atomic.AtomicInteger;

import static io.airlift.units.DataSize.Unit.KILOBYTE;
import static io.airlift.units.DataSize.Unit.MEGABYTE;
import static java.util.concurrent.TimeUnit.SECONDS;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

final class TestMemoryParquetMetadataCache
{
    @Test
    void testCachesParsedMetadata()
            throws IOException
    {
        ParquetMetadataCache cache = new MemoryParquetMetadataCache(DataSize.of(1, MEGABYTE));
        ParquetFooterCacheKey key = new ParquetFooterCacheKey("memory:///a.parquet", 1000);
        AtomicInteger loads = new AtomicInteger();
        ParquetMetadata metadata = metadata(2, 3);

        assertThat(cache.get(key, () -> {
            loads.incrementAndGet();
            return metadata;
        })).isSameAs(metadata);
        assertThat(cache.get(key, () -> {
            loads.incrementAndGet();
            return metadata(2, 3);
        })).isSameAs(metadata);
        assertThat(loads).hasValue(1);

        // a file with another size is another file
        ParquetMetadata other = metadata(2, 3);
        assertThat(cache.get(new ParquetFooterCacheKey("memory:///a.parquet", 1001), () -> other)).isSameAs(other);
    }

    @Test
    void testFailuresAreNotCached()
            throws IOException
    {
        ParquetMetadataCache cache = new MemoryParquetMetadataCache(DataSize.of(1, MEGABYTE));
        ParquetFooterCacheKey key = new ParquetFooterCacheKey("memory:///a.parquet", 1000);

        assertThatThrownBy(() -> cache.get(key, () -> {
            throw new IOException("read failed");
        }))
                .isInstanceOf(IOException.class)
                .hasMessage("read failed");
        assertThatThrownBy(() -> cache.get(key, () -> {
            throw new IllegalStateException("parse failed");
        }))
                .isInstanceOf(IllegalStateException.class)
                .hasMessage("parse failed");

        ParquetMetadata metadata = metadata(1, 1);
        assertThat(cache.get(key, () -> metadata)).isSameAs(metadata);
    }

    @Test
    void testEntriesLargerThanCacheAreNotRetained()
            throws IOException
    {
        ParquetMetadata large = metadata(100, 100);
        assertThat(large.getEstimatedRetainedSizeInBytes()).isGreaterThan(DataSize.of(64, KILOBYTE).toBytes());

        ParquetMetadataCache cache = new MemoryParquetMetadataCache(DataSize.of(64, KILOBYTE));
        ParquetFooterCacheKey key = new ParquetFooterCacheKey("memory:///a.parquet", 1000);
        AtomicInteger loads = new AtomicInteger();
        for (int i = 0; i < 3; i++) {
            assertThat(cache.get(key, () -> {
                loads.incrementAndGet();
                return large;
            })).isSameAs(large);
        }
        assertThat(loads).hasValue(3);
    }

    @Test
    void testConcurrentLoadsOfSameFileAreCoalesced()
            throws Exception
    {
        ParquetMetadataCache cache = new MemoryParquetMetadataCache(DataSize.of(1, MEGABYTE));
        ParquetFooterCacheKey key = new ParquetFooterCacheKey("memory:///a.parquet", 1000);
        AtomicInteger loads = new AtomicInteger();
        CountDownLatch started = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        ParquetMetadata metadata = metadata(2, 3);

        try (ExecutorService executor = Executors.newFixedThreadPool(4)) {
            List<Future<ParquetMetadata>> futures = new ArrayList<>();
            futures.add(executor.submit(() -> cache.get(key, () -> {
                loads.incrementAndGet();
                started.countDown();
                try {
                    release.await(10, SECONDS);
                }
                catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    throw new IOException(e);
                }
                return metadata;
            })));
            started.await(10, SECONDS);
            for (int i = 0; i < 3; i++) {
                futures.add(executor.submit(() -> cache.get(key, () -> {
                    loads.incrementAndGet();
                    return metadata(2, 3);
                })));
            }
            release.countDown();
            for (Future<ParquetMetadata> future : futures) {
                assertThat(future.get(10, SECONDS)).isSameAs(metadata);
            }
        }
        assertThat(loads).hasValue(1);
    }

    @Test
    void testEstimatedRetainedSize()
            throws IOException
    {
        long small = metadata(1, 1).getEstimatedRetainedSizeInBytes();
        long moreRowGroups = metadata(10, 1).getEstimatedRetainedSizeInBytes();
        long moreColumns = metadata(10, 10).getEstimatedRetainedSizeInBytes();
        assertThat(small).isPositive();
        assertThat(moreRowGroups).isGreaterThan(small);
        assertThat(moreColumns).isGreaterThan(moreRowGroups);
        // every column chunk with statistics is a few hundred bytes of objects
        assertThat(moreColumns - moreRowGroups).isGreaterThan(90 * 300L);
    }

    private static ParquetMetadata metadata(int rowGroupCount, int columnCount)
            throws IOException
    {
        List<SchemaElement> schema = new ArrayList<>();
        SchemaElement root = new SchemaElement("root");
        root.setNum_children(columnCount);
        schema.add(root);
        for (int column = 0; column < columnCount; column++) {
            SchemaElement element = new SchemaElement("column_" + column);
            element.setType(Type.INT64);
            element.setRepetition_type(FieldRepetitionType.OPTIONAL);
            schema.add(element);
        }

        List<RowGroup> rowGroups = new ArrayList<>();
        long offset = 4;
        for (int rowGroup = 0; rowGroup < rowGroupCount; rowGroup++) {
            List<ColumnChunk> columns = new ArrayList<>();
            for (int column = 0; column < columnCount; column++) {
                ColumnMetaData metaData = new ColumnMetaData(
                        Type.INT64,
                        ImmutableList.of(Encoding.PLAIN, Encoding.RLE),
                        ImmutableList.of("column_" + column),
                        CompressionCodec.ZSTD,
                        100,
                        800,
                        400,
                        offset);
                Statistics statistics = new Statistics();
                statistics.setMin_value(ByteBuffer.wrap(new byte[8]));
                statistics.setMax_value(ByteBuffer.wrap(new byte[8]));
                statistics.setNull_count(0);
                metaData.setStatistics(statistics);
                ColumnChunk columnChunk = new ColumnChunk(offset);
                columnChunk.setMeta_data(metaData);
                columns.add(columnChunk);
                offset += 400;
            }
            rowGroups.add(new RowGroup(columns, 800L * columnCount, 100));
        }
        FileMetaData fileMetaData = new FileMetaData(1, schema, 100L * rowGroupCount, rowGroups);
        return new ParquetMetadata(fileMetaData, new ParquetDataSourceId("memory:///a.parquet"), Optional.empty());
    }
}
