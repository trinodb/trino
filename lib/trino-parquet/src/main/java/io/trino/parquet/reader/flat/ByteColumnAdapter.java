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
import io.trino.spi.block.ByteArrayBlock;

import java.util.List;
import java.util.Optional;

import static io.airlift.slice.SizeOf.sizeOf;
import static io.trino.parquet.reader.flat.ColumnAdapter.checkValidityWord;
import static java.lang.Math.toIntExact;

public class ByteColumnAdapter
        implements ColumnAdapter<byte[]>
{
    public static final ByteColumnAdapter BYTE_ADAPTER = new ByteColumnAdapter();

    @Override
    public byte[] createBuffer(int size)
    {
        return new byte[size];
    }

    @Override
    public Block createNonNullBlock(byte[] values)
    {
        return new ByteArrayBlock(values.length, Optional.empty(), values);
    }

    @Override
    public Block createNullableBlock(long[] valueIsValid, byte[] values)
    {
        return new ByteArrayBlock(values.length, Optional.of(valueIsValid), values);
    }

    @Override
    public void copyValue(byte[] source, int sourceIndex, byte[] destination, int destinationIndex)
    {
        destination[destinationIndex] = source[sourceIndex];
    }

    @Override
    public void copyValues(byte[] source, int sourceIndex, byte[] destination, int destinationIndex, int length)
    {
        System.arraycopy(source, sourceIndex, destination, destinationIndex, length);
    }

    @Override
    public void copyScatteredValues(byte[] source, int sourceIndex, byte[] destination, int destinationIndex, long validBits, int length)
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
    public void decodeDictionaryIds(byte[] values, int offset, int length, int[] ids, int idsOffset, byte[] dictionary)
    {
        for (int i = 0; i < length; i++) {
            values[offset + i] = dictionary[ids[idsOffset + i]];
        }
    }

    @Override
    public void decodeScatteredDictionaryIds(byte[] values, int offset, long validBits, int[] ids, int idsOffset, byte[] dictionary)
    {
        int count = Long.bitCount(validBits);
        for (int i = 0; i < count; i++) {
            values[offset + Long.numberOfTrailingZeros(validBits)] = dictionary[ids[idsOffset + i]];
            validBits &= validBits - 1;
        }
    }

    @Override
    public long getSizeInBytes(byte[] values)
    {
        return sizeOf(values);
    }

    @Override
    public byte[] merge(List<byte[]> buffers)
    {
        long resultSize = 0;
        for (byte[] buffer : buffers) {
            resultSize += buffer.length;
        }
        byte[] result = new byte[toIntExact(resultSize)];
        int offset = 0;
        for (byte[] buffer : buffers) {
            System.arraycopy(buffer, 0, result, offset, buffer.length);
            offset += buffer.length;
        }
        return result;
    }
}
