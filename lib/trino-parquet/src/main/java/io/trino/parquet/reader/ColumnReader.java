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

import java.util.Optional;

public interface ColumnReader
{
    void close();

    boolean hasPageReader();

    void setPageReader(PageReader pageReader, Optional<FilteredRowRanges> rowRanges);

    void prepareNextRead(int batchSize);

    ColumnChunk readPrimitive();

    default boolean supportsSelectedPositions()
    {
        return false;
    }

    default ColumnChunk readPrimitive(int[] positions, int offset, int positionCount)
    {
        throw new UnsupportedOperationException("Selected positions are not supported");
    }

    default ColumnChunk readPrimitivePageFiltered(int[] positions, int offset, int positionCount)
    {
        throw new UnsupportedOperationException("Page-filtered positions are not supported");
    }

    /// Returns whether the selected values of a page with plain encoding are read without decoding the others
    default boolean isPlainRandomAccess()
    {
        return false;
    }

    /// Reads which values of the batch are not null, without reading the values themselves. The bitmap uses the
    /// [io.trino.spi.block.Bitmap] encoding. Only a reader created to read just the nulls of a column supports this,
    /// and it supports no other read.
    default long[] readValidity()
    {
        throw new UnsupportedOperationException("Reading only the nulls is not supported");
    }

    default int getDataPageReadCount()
    {
        return 0;
    }

    default long preparePageFilteredRead(int[] positions, int offset, int positionCount, long maxBufferedBytes)
    {
        return 0;
    }
}
