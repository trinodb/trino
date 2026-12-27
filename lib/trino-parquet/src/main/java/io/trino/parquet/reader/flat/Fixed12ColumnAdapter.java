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
import io.trino.spi.block.Fixed12Block;

import java.util.List;
import java.util.Optional;

import static io.airlift.slice.SizeOf.sizeOf;
import static io.trino.parquet.reader.flat.ColumnAdapter.checkValidityWord;

public class Fixed12ColumnAdapter
        implements ColumnAdapter<int[]>
{
    public static final Fixed12ColumnAdapter FIXED12_ADAPTER = new Fixed12ColumnAdapter();

    @Override
    public int[] createBuffer(int size)
    {
        return new int[size * 3];
    }

    @Override
    public Block createNonNullBlock(int[] values)
    {
        return new Fixed12Block(values.length / 3, Optional.empty(), values);
    }

    @Override
    public Block createNullableBlock(long[] valueIsValid, int[] values)
    {
        return new Fixed12Block(values.length / 3, Optional.of(valueIsValid), values);
    }

    @Override
    public void copyValue(int[] source, int sourceIndex, int[] destination, int destinationIndex)
    {
        destination[destinationIndex * 3] = source[sourceIndex * 3];
        destination[(destinationIndex * 3) + 1] = source[(sourceIndex * 3) + 1];
        destination[(destinationIndex * 3) + 2] = source[(sourceIndex * 3) + 2];
    }

    @Override
    public void copyValues(int[] source, int sourceIndex, int[] destination, int destinationIndex, int length)
    {
        System.arraycopy(source, sourceIndex * 3, destination, destinationIndex * 3, length * 3);
    }

    @Override
    public void copyScatteredValues(int[] source, int sourceIndex, int[] destination, int destinationIndex, long validBits, int length)
    {
        checkValidityWord(validBits, length);
        int validCount = Long.bitCount(validBits);
        if (validCount * 2 <= length) {
            for (int i = 0; i < validCount; i++) {
                int sourceOffset = (sourceIndex + i) * 3;
                int destinationOffset = (destinationIndex + Long.numberOfTrailingZeros(validBits)) * 3;
                destination[destinationOffset] = source[sourceOffset];
                destination[destinationOffset + 1] = source[sourceOffset + 1];
                destination[destinationOffset + 2] = source[sourceOffset + 2];
                validBits &= validBits - 1;
            }
            return;
        }
        for (int i = 0; i < length; i++) {
            destination[(destinationIndex + i) * 3] = source[sourceIndex * 3];
            destination[((destinationIndex + i) * 3) + 1] = source[(sourceIndex * 3) + 1];
            destination[((destinationIndex + i) * 3) + 2] = source[(sourceIndex * 3) + 2];
            sourceIndex += (int) (validBits >>> i) & 1;
        }
    }

    @Override
    public void decodeDictionaryIds(int[] values, int offset, int length, int[] ids, int idsOffset, int[] dictionary)
    {
        for (int i = 0; i < length; i++) {
            int dictionaryIndex = 3 * ids[idsOffset + i];
            int destinationIndex = 3 * (offset + i);
            values[destinationIndex] = dictionary[dictionaryIndex];
            values[destinationIndex + 1] = dictionary[dictionaryIndex + 1];
            values[destinationIndex + 2] = dictionary[dictionaryIndex + 2];
        }
    }

    @Override
    public void decodeScatteredDictionaryIds(int[] values, int offset, long validBits, int[] ids, int idsOffset, int[] dictionary)
    {
        int count = Long.bitCount(validBits);
        for (int i = 0; i < count; i++) {
            int dictionaryIndex = 3 * ids[idsOffset + i];
            int destinationIndex = 3 * (offset + Long.numberOfTrailingZeros(validBits));
            values[destinationIndex] = dictionary[dictionaryIndex];
            values[destinationIndex + 1] = dictionary[dictionaryIndex + 1];
            values[destinationIndex + 2] = dictionary[dictionaryIndex + 2];
            validBits &= validBits - 1;
        }
    }

    @Override
    public long getSizeInBytes(int[] values)
    {
        return sizeOf(values);
    }

    @Override
    public int[] merge(List<int[]> buffers)
    {
        return IntColumnAdapter.concatIntArrays(buffers);
    }
}
