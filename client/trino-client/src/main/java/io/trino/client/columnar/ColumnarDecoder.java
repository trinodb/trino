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
package io.trino.client.columnar;

import com.google.common.collect.AbstractIterator;
import io.trino.client.CloseableIterator;
import io.trino.client.Column;

import java.util.Arrays;
import java.util.List;

import static com.google.common.base.Preconditions.checkArgument;
import static com.google.common.base.Verify.verify;
import static com.google.common.collect.ImmutableList.toImmutableList;
import static java.util.Collections.unmodifiableList;
import static java.util.Objects.requireNonNull;

/**
 * Decodes rows in the {@link ColumnarFormat} into the objects the JSON decoder creates for the same rows.
 */
public final class ColumnarDecoder
{
    private final List<VectorReader> readers;

    public ColumnarDecoder(List<Column> columns, boolean supportsVariantBinary)
    {
        requireNonNull(columns, "columns is null");
        checkArgument(!columns.isEmpty(), "columns is empty");
        ValueFormatter formatter = new ValueFormatter();
        this.readers = columns.stream()
                .map(column -> new VectorReader(column.getTypeSignature(), supportsVariantBinary, formatter))
                .collect(toImmutableList());
    }

    /**
     * Decodes the rows lazily, in the order they were encoded.
     */
    public CloseableIterator<List<Object>> decode(byte[] data, int length)
    {
        return new RowIterator(new ColumnarInput(data, length));
    }

    private final class RowIterator
            extends AbstractIterator<List<Object>>
            implements CloseableIterator<List<Object>>
    {
        // Columns are decoded a few rows at a time. This keeps the loops tight, and the rows in the CPU cache.
        private static final int ROWS_PER_TILE = 256;

        private final ColumnarInput input;
        private final Vector[] vectors = new Vector[readers.size()];
        private int batchRows;
        private int nextBatchRow;

        private final Object[][] tile = new Object[ROWS_PER_TILE][];
        private int tileRows;
        private int nextTileRow;

        private RowIterator(ColumnarInput input)
        {
            this.input = input;
        }

        @Override
        protected List<Object> computeNext()
        {
            if (nextTileRow == tileRows && !decodeTile()) {
                return endOfData();
            }
            Object[] row = tile[nextTileRow];
            tile[nextTileRow] = null;
            nextTileRow++;
            return unmodifiableList(Arrays.asList(row));
        }

        private boolean decodeTile()
        {
            while (nextBatchRow == batchRows) {
                if (input.isFinished()) {
                    return false;
                }
                readBatch();
            }
            tileRows = Math.min(ROWS_PER_TILE, batchRows - nextBatchRow);
            nextTileRow = 0;
            for (int i = 0; i < tileRows; i++) {
                tile[i] = new Object[vectors.length];
            }
            for (int column = 0; column < vectors.length; column++) {
                vectors[column].copyTo(tile, tileRows, column, nextBatchRow);
            }
            nextBatchRow += tileRows;
            return true;
        }

        private void readBatch()
        {
            int header = input.skip(2 * Integer.BYTES);
            batchRows = ColumnarInput.getInt(input.data(), header);
            nextBatchRow = 0;
            int columns = ColumnarInput.getInt(input.data(), header + Integer.BYTES);
            verify(columns == vectors.length, "Expected %s columns, but got %s", vectors.length, columns);
            for (int column = 0; column < columns; column++) {
                vectors[column] = readers.get(column).read(input, batchRows);
            }
        }

        @Override
        public void close()
        {
            nextTileRow = tileRows;
            nextBatchRow = batchRows;
            input.skipToEnd();
        }
    }
}
