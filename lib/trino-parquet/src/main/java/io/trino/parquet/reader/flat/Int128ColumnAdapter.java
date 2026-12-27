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
package io.trino.parquet.reader.flat;

import io.trino.spi.block.Block;
import io.trino.spi.block.Int128ArrayBlock;

import java.util.List;
import java.util.Optional;

import static io.airlift.slice.SizeOf.sizeOf;
import static io.trino.parquet.reader.flat.ColumnAdapter.checkValidityWord;

public class Int128ColumnAdapter
        implements ColumnAdapter<long[]>
{
    public static final Int128ColumnAdapter INT128_ADAPTER = new Int128ColumnAdapter();

    @Override
    public long[] createBuffer(int size)
    {
        return new long[size * 2];
    }

    @Override
    public Block createNonNullBlock(long[] values)
    {
        return new Int128ArrayBlock(values.length / 2, Optional.empty(), values);
    }

    @Override
    public Block createNullableBlock(long[] valueIsValid, long[] values)
    {
        return new Int128ArrayBlock(values.length / 2, Optional.of(valueIsValid), values);
    }

    @Override
    public void copyValue(long[] source, int sourceIndex, long[] destination, int destinationIndex)
    {
        destination[destinationIndex * 2] = source[sourceIndex * 2];
        destination[(destinationIndex * 2) + 1] = source[(sourceIndex * 2) + 1];
    }

    @Override
    public void copyValues(long[] source, int sourceIndex, long[] destination, int destinationIndex, int length)
    {
        System.arraycopy(source, sourceIndex * 2, destination, destinationIndex * 2, length * 2);
    }

    @Override
    public void copyScatteredValues(long[] source, int sourceIndex, long[] destination, int destinationIndex, long validBits, int length)
    {
        checkValidityWord(validBits, length);
        int validCount = Long.bitCount(validBits);
        if (validCount * 2 <= length) {
            for (int i = 0; i < validCount; i++) {
                int sourceOffset = (sourceIndex + i) * 2;
                int destinationOffset = (destinationIndex + Long.numberOfTrailingZeros(validBits)) * 2;
                destination[destinationOffset] = source[sourceOffset];
                destination[destinationOffset + 1] = source[sourceOffset + 1];
                validBits &= validBits - 1;
            }
            return;
        }
        for (int i = 0; i < length; i++) {
            destination[(destinationIndex + i) * 2] = source[sourceIndex * 2];
            destination[((destinationIndex + i) * 2) + 1] = source[(sourceIndex * 2) + 1];
            sourceIndex += (int) (validBits >>> i) & 1;
        }
    }

    @Override
    public void decodeDictionaryIds(long[] values, int offset, int length, int[] ids, int idsOffset, long[] dictionary)
    {
        for (int i = 0; i < length; i++) {
            int dictionaryIndex = 2 * ids[idsOffset + i];
            int destinationIndex = 2 * (offset + i);
            values[destinationIndex] = dictionary[dictionaryIndex];
            values[destinationIndex + 1] = dictionary[dictionaryIndex + 1];
        }
    }

    @Override
    public void decodeScatteredDictionaryIds(long[] values, int offset, long validBits, int[] ids, int idsOffset, long[] dictionary)
    {
        int count = Long.bitCount(validBits);
        for (int i = 0; i < count; i++) {
            int dictionaryIndex = 2 * ids[idsOffset + i];
            int destinationIndex = 2 * (offset + Long.numberOfTrailingZeros(validBits));
            values[destinationIndex] = dictionary[dictionaryIndex];
            values[destinationIndex + 1] = dictionary[dictionaryIndex + 1];
            validBits &= validBits - 1;
        }
    }

    @Override
    public long getSizeInBytes(long[] values)
    {
        return sizeOf(values);
    }

    @Override
    public long[] merge(List<long[]> buffers)
    {
        return LongColumnAdapter.concatLongArrays(buffers);
    }
}
