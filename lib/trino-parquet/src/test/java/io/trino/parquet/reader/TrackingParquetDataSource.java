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
package io.trino.parquet.reader;

import com.google.common.collect.ImmutableList;
import io.airlift.slice.Slice;
import io.trino.parquet.AbstractParquetDataSource;
import io.trino.parquet.DiskRange;
import io.trino.parquet.ParquetDataSourceId;
import io.trino.parquet.ParquetReaderOptions;

import java.util.ArrayList;
import java.util.List;

import static java.lang.Math.min;
import static java.lang.Math.toIntExact;
import static java.util.Objects.requireNonNull;

public class TrackingParquetDataSource
        extends AbstractParquetDataSource
{
    private final Slice input;
    private final List<Integer> tailReads = new ArrayList<>();
    private final List<DiskRange> rangeReads = new ArrayList<>();

    public TrackingParquetDataSource(Slice input, ParquetReaderOptions options)
    {
        this(input, input.length(), options);
    }

    public TrackingParquetDataSource(Slice input, long estimatedSize, ParquetReaderOptions options)
    {
        super(new ParquetDataSourceId("tracking"), estimatedSize, options);
        this.input = requireNonNull(input, "input is null");
    }

    public List<Integer> getTailReads()
    {
        return ImmutableList.copyOf(tailReads);
    }

    public List<DiskRange> getRangeReads()
    {
        return ImmutableList.copyOf(rangeReads);
    }

    @Override
    protected Slice readTailInternal(int length)
    {
        int readSize = toIntExact(min(input.length(), length));
        tailReads.add(readSize);
        return input.slice(input.length() - readSize, readSize);
    }

    @Override
    protected void readInternal(long position, byte[] buffer, int bufferOffset, int bufferLength)
    {
        rangeReads.add(new DiskRange(position, bufferLength));
        input.getBytes(toIntExact(position), buffer, bufferOffset, bufferLength);
    }
}
