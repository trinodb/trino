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

import io.trino.filesystem.Location;
import io.trino.filesystem.TrinoInput;
import io.trino.filesystem.TrinoInputFile;
import io.trino.filesystem.memory.MemoryInputFile;
import io.trino.memory.context.AggregatedMemoryContext;
import io.trino.plugin.base.metrics.FileFormatDataSourceStats;
import org.junit.jupiter.api.Test;

import java.io.IOException;

import static io.airlift.slice.Slices.wrappedBuffer;
import static io.trino.memory.context.AggregatedMemoryContext.newSimpleAggregatedMemoryContext;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

public class TestMemoryParquetDataSource
{
    @Test
    public void testFailedReadReleasesFile()
    {
        AggregatedMemoryContext memoryContext = newSimpleAggregatedMemoryContext();
        IOException readFailure = new IOException("read failed");
        TrinoInputFile inputFile = new MemoryInputFile(Location.of("memory:///test.parquet"), wrappedBuffer(new byte[200]))
        {
            @Override
            public TrinoInput newInput()
            {
                return new TrinoInput()
                {
                    @Override
                    public void readFully(long position, byte[] buffer, int bufferOffset, int length)
                    {
                        throw new UnsupportedOperationException();
                    }

                    @Override
                    public int readTail(byte[] buffer, int bufferOffset, int maxLength)
                            throws IOException
                    {
                        // the file is charged before it is read
                        assertThat(memoryContext.getBytes()).isEqualTo(200);
                        throw readFailure;
                    }

                    @Override
                    public void close() {}
                };
            }
        };

        // a failed read rethrows its failure and releases its charge
        assertThatThrownBy(() -> new MemoryParquetDataSource(inputFile, memoryContext, new FileFormatDataSourceStats())).isSameAs(readFailure);
        assertThat(memoryContext.getBytes()).isEqualTo(0);
    }
}
