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

import io.trino.spi.block.RunLengthEncodedBlock;
import io.trino.spi.type.Type;

import java.util.Optional;

import static java.util.Objects.requireNonNull;

/**
 * Reads a flat column annotated with the Parquet UNKNOWN logical type.
 * Such a column always contains nulls, so its values are not decoded.
 */
public final class NullOnlyColumnReader
        implements ColumnReader
{
    private static final int[] EMPTY_LEVELS = new int[0];

    private final Type type;
    private PageReader pageReader;
    private int nextBatchSize;

    public NullOnlyColumnReader(Type type)
    {
        this.type = requireNonNull(type, "type is null");
    }

    @Override
    public boolean hasPageReader()
    {
        return pageReader != null;
    }

    @Override
    public void setPageReader(PageReader pageReader, Optional<FilteredRowRanges> rowRanges)
    {
        this.pageReader = requireNonNull(pageReader, "pageReader is null");
    }

    @Override
    public void prepareNextRead(int batchSize)
    {
        nextBatchSize = batchSize;
    }

    @Override
    public ColumnChunk readPrimitive()
    {
        ColumnChunk columnChunk = new ColumnChunk(RunLengthEncodedBlock.create(type, null, nextBatchSize), EMPTY_LEVELS, EMPTY_LEVELS);
        nextBatchSize = 0;
        return columnChunk;
    }

    @Override
    public void close()
    {
        if (pageReader != null) {
            pageReader.close();
        }
    }
}
