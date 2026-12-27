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
import io.trino.spi.block.ShortArrayBlock;

import java.util.List;
import java.util.Optional;

import static io.airlift.slice.SizeOf.sizeOf;
import static io.trino.parquet.reader.flat.ColumnAdapter.checkValidityWord;
import static java.lang.Math.toIntExact;

public class ShortColumnAdapter
        implements ColumnAdapter<short[]>
{
    public static final ShortColumnAdapter SHORT_ADAPTER = new ShortColumnAdapter();

    @Override
    public short[] createBuffer(int size)
    {
        return new short[size];
    }

    @Override
    public Block createNonNullBlock(short[] values)
    {
        return new ShortArrayBlock(values.length, Optional.empty(), values);
    }

    @Override
    public Block createNullableBlock(long[] valueIsValid, short[] values)
    {
        return new ShortArrayBlock(values.length, Optional.of(valueIsValid), values);
    }

    @Override
    public void copyValue(short[] source, int sourceIndex, short[] destination, int destinationIndex)
    {
        destination[destinationIndex] = source[sourceIndex];
    }

    @Override
    public void copyValues(short[] source, int sourceIndex, short[] destination, int destinationIndex, int length)
    {
        System.arraycopy(source, sourceIndex, destination, destinationIndex, length);
    }

    @Override
    public void copyScatteredValues(short[] source, int sourceIndex, short[] destination, int destinationIndex, long validBits, int length)
    {
        checkValidityWord(validBits, length);
        int validCount = Long.bitCount(validBits);
        if (validCount * 2 <= length) {
            for (int i = 0; i < validCount; i++) {
                destination[destinationIndex + Long.numberOfTrailingZeros(validBits)] = source[sourceIndex + i];
                validBits &= validBits - 1;
            }
            return;
        }
        for (int i = 0; i < length; i++) {
            destination[destinationIndex + i] = source[sourceIndex];
            sourceIndex += (int) (validBits >>> i) & 1;
        }
    }

    @Override
    public void decodeDictionaryIds(short[] values, int offset, int length, int[] ids, int idsOffset, short[] dictionary)
    {
        for (int i = 0; i < length; i++) {
            values[offset + i] = dictionary[ids[idsOffset + i]];
        }
    }

    @Override
    public void decodeScatteredDictionaryIds(short[] values, int offset, long validBits, int[] ids, int idsOffset, short[] dictionary)
    {
        int count = Long.bitCount(validBits);
        for (int i = 0; i < count; i++) {
            values[offset + Long.numberOfTrailingZeros(validBits)] = dictionary[ids[idsOffset + i]];
            validBits &= validBits - 1;
        }
    }

    @Override
    public long getSizeInBytes(short[] values)
    {
        return sizeOf(values);
    }

    @Override
    public short[] merge(List<short[]> buffers)
    {
        long resultSize = 0;
        for (short[] buffer : buffers) {
            resultSize += buffer.length;
        }
        short[] result = new short[toIntExact(resultSize)];
        int offset = 0;
        for (short[] buffer : buffers) {
            System.arraycopy(buffer, 0, result, offset, buffer.length);
            offset += buffer.length;
        }
        return result;
    }
}
