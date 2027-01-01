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
package io.trino.server.protocol.columnar;

import io.airlift.slice.Slice;
import io.airlift.slice.Slices;
import io.trino.client.columnar.ColumnarFormat;
import io.trino.spi.block.Bitmap;

import java.io.IOException;
import java.io.OutputStream;
import java.util.Arrays;
import java.util.Optional;

import static io.trino.client.columnar.ColumnarFormat.ALIGNMENT;
import static io.trino.client.columnar.ColumnarFormat.HAS_VALIDITY;
import static java.lang.Math.max;
import static java.lang.Math.min;
import static java.lang.Math.toIntExact;

/// Collects encoded rows. Every buffer starts at a multiple of eight bytes, as [ColumnarFormat] requires.
public final class ColumnarOutput
{
    private byte[] bytes;
    private Slice slice;
    private int size;

    public ColumnarOutput(int expectedSize)
    {
        bytes = new byte[max(expectedSize, 1024)];
        slice = Slices.wrappedBuffer(bytes);
    }

    /// Starts over with the same buffer.
    public void reset()
    {
        size = 0;
    }

    public int size()
    {
        return size;
    }

    public void writeTo(OutputStream output)
            throws IOException
    {
        output.write(bytes, 0, size);
    }

    /// Reserves an aligned buffer at the end of the output, and returns where it starts. The buffer is not cleared,
    /// but the padding after it is.
    public int reserve(long length)
    {
        int start = size;
        int end = toIntExact((start + length + ALIGNMENT - 1) & -ALIGNMENT);
        if (end > bytes.length) {
            bytes = Arrays.copyOf(bytes, toIntExact(max(end, bytes.length * 2L)));
            slice = Slices.wrappedBuffer(bytes);
        }
        Arrays.fill(bytes, toIntExact(start + length), end, (byte) 0);
        size = end;
        return start;
    }

    /// Returns the whole output. It is replaced when a reservation outgrows it.
    public Slice slice()
    {
        return slice;
    }

    public void writeBatchHeader(int rows, int columns)
    {
        int start = reserve(2 * Integer.BYTES);
        slice.setInt(start, rows);
        slice.setInt(start + Integer.BYTES, columns);
    }

    public void writeVectorHeader(byte encoding, int vectorSize)
    {
        writeVectorHeader(encoding, Optional.empty(), vectorSize);
    }

    public void writeVectorHeader(byte encoding, Optional<Bitmap> validity, int vectorSize)
    {
        int start = reserve(2 * Integer.BYTES);
        slice.setByte(start, encoding);
        slice.setByte(start + 1, validity.isPresent() ? HAS_VALIDITY : 0);
        slice.setShort(start + 2, 0);
        slice.setInt(start + 4, vectorSize);
        validity.ifPresent(this::writeBitmap);
    }

    public void writeBitmap(Bitmap bitmap)
    {
        int bitCount = bitmap.getBitCount();
        int start = reserve((bitCount + 7) / 8);
        for (int position = 0; position < bitCount; position += Long.SIZE) {
            long word = Bitmap.getBits(bitmap.getRawWords(), bitmap.getRawBitOffset(), position, min(Long.SIZE, bitCount - position));
            slice.setLong(start + (position >> 3), word);
        }
    }

    public void writeInts(int[] values, int offset, int length)
    {
        int start = reserve((long) length * Integer.BYTES);
        slice.setInts(start, values, offset, length);
    }

    public void writeLongs(long[] values, int offset, int length)
    {
        int start = reserve((long) length * Long.BYTES);
        slice.setLongs(start, values, offset, length);
    }

    public void writeBytes(byte[] values, int offset, int length)
    {
        int start = reserve(length);
        System.arraycopy(values, offset, bytes, start, length);
    }

    public void writeBytes(Slice values, int offset, int length)
    {
        int start = reserve(length);
        slice.setBytes(start, values, offset, length);
    }

    /// Writes offsets so that the first is zero.
    public void writeOffsets(int[] offsets, int first, int positionCount)
    {
        int start = reserve((positionCount + 1L) * Integer.BYTES);
        int base = 0;
        if (positionCount > 0) {
            base = offsets[first];
        }
        slice.setInt(start, 0);
        for (int i = 1; i <= positionCount; i++) {
            slice.setInt(start + i * Integer.BYTES, offsets[first + i] - base);
        }
    }
}
