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
package io.trino.parquet.reader.decoders;

import io.airlift.slice.Slices;
import io.trino.parquet.reader.SimpleSliceInputStream;
import org.apache.parquet.io.ParquetDecodingException;

import java.lang.invoke.VarHandle;

import static com.google.common.base.Preconditions.checkArgument;
import static java.lang.invoke.MethodHandles.byteArrayViewVarHandle;
import static java.nio.ByteOrder.LITTLE_ENDIAN;
import static java.util.Objects.requireNonNull;

/**
 * Decoder for the encoding described at
 * <a href="https://github.com/apache/parquet-format/blob/master/Encodings.md#byte-stream-split-byte_stream_split--9">byte_stream_split</a>.
 * Transposes the whole page into PLAIN layout on {@link #init} and reads it with the PLAIN decoder for the same type.
 */
public final class ByteStreamSplitDecoder<T>
        implements ValueDecoder<T>
{
    private static final VarHandle INT_HANDLE = byteArrayViewVarHandle(int[].class, LITTLE_ENDIAN);
    private static final VarHandle LONG_HANDLE = byteArrayViewVarHandle(long[].class, LITTLE_ENDIAN);

    private final ValueDecoder<T> plainDecoder;
    private final int byteWidth;

    public ByteStreamSplitDecoder(ValueDecoder<T> plainDecoder, int byteWidth)
    {
        this.plainDecoder = requireNonNull(plainDecoder, "plainDecoder is null");
        checkArgument(byteWidth > 0, "byteWidth must be positive: %s", byteWidth);
        this.byteWidth = byteWidth;
    }

    @Override
    public void init(SimpleSliceInputStream input)
    {
        int length = input.available();
        if (length % byteWidth != 0) {
            throw new ParquetDecodingException("BYTE_STREAM_SPLIT page of %s bytes is not a multiple of the value width %s".formatted(length, byteWidth));
        }
        // A new array for every page, because the fixed-length binary PLAIN decoder keeps slices of its input in the output blocks
        byte[] values = new byte[length];
        transpose(input.getByteArray(), input.getByteArrayOffset(), values, length / byteWidth, byteWidth);
        input.skip(length);
        plainDecoder.init(new SimpleSliceInputStream(Slices.wrappedBuffer(values)));
    }

    @Override
    public void read(T values, int offset, int length)
    {
        plainDecoder.read(values, offset, length);
    }

    @Override
    public void skip(int n)
    {
        plainDecoder.skip(n);
    }

    /**
     * Byte {@code k} of value {@code i} is at {@code inputOffset + k * valueCount + i} in the input,
     * and is written to {@code i * byteWidth + k} in the output.
     * <p>
     * Blocks of 8 values are transposed in registers: a little-endian long read from stream {@code k} holds
     * byte {@code k} of 8 consecutive values, so the longs of 8 streams form an 8x8 byte matrix, which
     * three rounds of masked swaps transpose into 8-byte slices of the 8 values.
     */
    private static void transpose(byte[] input, int inputOffset, byte[] output, int valueCount, int byteWidth)
    {
        int transposedValues = valueCount & ~7;
        int transposedStreams = byteWidth & ~7;
        switch (byteWidth) {
            case Integer.BYTES -> {
                transposeInts(input, inputOffset, output, valueCount);
                transposedStreams = Integer.BYTES;
            }
            case Long.BYTES -> transposeLongs(input, inputOffset, output, valueCount);
            default -> transposeLongGroups(input, inputOffset, output, valueCount, byteWidth, transposedStreams, transposedValues);
        }
        // The streams after the last group of 8, and the values after the last block of 8 in the other streams
        for (int stream = 0; stream < byteWidth; stream++) {
            int streamOffset = inputOffset + stream * valueCount;
            int firstValue = 0;
            if (stream < transposedStreams) {
                firstValue = transposedValues;
            }
            for (int i = firstValue; i < valueCount; i++) {
                output[i * byteWidth + stream] = input[streamOffset + i];
            }
        }
    }

    private static void transposeInts(byte[] input, int inputOffset, byte[] output, int valueCount)
    {
        int stream0 = inputOffset;
        int stream1 = stream0 + valueCount;
        int stream2 = stream1 + valueCount;
        int stream3 = stream2 + valueCount;
        int blockEnd = valueCount & ~7;
        for (int i = 0; i < blockEnd; i += 8) {
            long word0 = (long) LONG_HANDLE.get(input, stream0 + i);
            long word1 = (long) LONG_HANDLE.get(input, stream1 + i);
            long word2 = (long) LONG_HANDLE.get(input, stream2 + i);
            long word3 = (long) LONG_HANDLE.get(input, stream3 + i);

            // The first two rounds of the 8x8 transpose swap within each 4x4 half
            long swap = ((word0 >>> 8) ^ word1) & 0x00FF00FF00FF00FFL;
            word1 ^= swap;
            word0 ^= swap << 8;
            swap = ((word2 >>> 8) ^ word3) & 0x00FF00FF00FF00FFL;
            word3 ^= swap;
            word2 ^= swap << 8;

            swap = ((word0 >>> 16) ^ word2) & 0x0000FFFF0000FFFFL;
            word2 ^= swap;
            word0 ^= swap << 16;
            swap = ((word1 >>> 16) ^ word3) & 0x0000FFFF0000FFFFL;
            word3 ^= swap;
            word1 ^= swap << 16;

            // Word r holds value i + r in its low int, and value i + 4 + r in its high int
            int outputOffset = i * Integer.BYTES;
            INT_HANDLE.set(output, outputOffset, (int) word0);
            INT_HANDLE.set(output, outputOffset + 4, (int) word1);
            INT_HANDLE.set(output, outputOffset + 8, (int) word2);
            INT_HANDLE.set(output, outputOffset + 12, (int) word3);
            INT_HANDLE.set(output, outputOffset + 16, (int) (word0 >>> 32));
            INT_HANDLE.set(output, outputOffset + 20, (int) (word1 >>> 32));
            INT_HANDLE.set(output, outputOffset + 24, (int) (word2 >>> 32));
            INT_HANDLE.set(output, outputOffset + 28, (int) (word3 >>> 32));
        }
    }

    // The 8x8 transpose is repeated in transposeLongGroups, because a constant output stride is markedly faster and a shared 8x8 helper is too large for C2 to inline
    private static void transposeLongs(byte[] input, int inputOffset, byte[] output, int valueCount)
    {
        int stream0 = inputOffset;
        int stream1 = stream0 + valueCount;
        int stream2 = stream1 + valueCount;
        int stream3 = stream2 + valueCount;
        int stream4 = stream3 + valueCount;
        int stream5 = stream4 + valueCount;
        int stream6 = stream5 + valueCount;
        int stream7 = stream6 + valueCount;
        int blockEnd = valueCount & ~7;
        for (int i = 0; i < blockEnd; i += 8) {
            long word0 = (long) LONG_HANDLE.get(input, stream0 + i);
            long word1 = (long) LONG_HANDLE.get(input, stream1 + i);
            long word2 = (long) LONG_HANDLE.get(input, stream2 + i);
            long word3 = (long) LONG_HANDLE.get(input, stream3 + i);
            long word4 = (long) LONG_HANDLE.get(input, stream4 + i);
            long word5 = (long) LONG_HANDLE.get(input, stream5 + i);
            long word6 = (long) LONG_HANDLE.get(input, stream6 + i);
            long word7 = (long) LONG_HANDLE.get(input, stream7 + i);

            long swap = ((word0 >>> 8) ^ word1) & 0x00FF00FF00FF00FFL;
            word1 ^= swap;
            word0 ^= swap << 8;
            swap = ((word2 >>> 8) ^ word3) & 0x00FF00FF00FF00FFL;
            word3 ^= swap;
            word2 ^= swap << 8;
            swap = ((word4 >>> 8) ^ word5) & 0x00FF00FF00FF00FFL;
            word5 ^= swap;
            word4 ^= swap << 8;
            swap = ((word6 >>> 8) ^ word7) & 0x00FF00FF00FF00FFL;
            word7 ^= swap;
            word6 ^= swap << 8;

            swap = ((word0 >>> 16) ^ word2) & 0x0000FFFF0000FFFFL;
            word2 ^= swap;
            word0 ^= swap << 16;
            swap = ((word1 >>> 16) ^ word3) & 0x0000FFFF0000FFFFL;
            word3 ^= swap;
            word1 ^= swap << 16;
            swap = ((word4 >>> 16) ^ word6) & 0x0000FFFF0000FFFFL;
            word6 ^= swap;
            word4 ^= swap << 16;
            swap = ((word5 >>> 16) ^ word7) & 0x0000FFFF0000FFFFL;
            word7 ^= swap;
            word5 ^= swap << 16;

            swap = ((word0 >>> 32) ^ word4) & 0x00000000FFFFFFFFL;
            word4 ^= swap;
            word0 ^= swap << 32;
            swap = ((word1 >>> 32) ^ word5) & 0x00000000FFFFFFFFL;
            word5 ^= swap;
            word1 ^= swap << 32;
            swap = ((word2 >>> 32) ^ word6) & 0x00000000FFFFFFFFL;
            word6 ^= swap;
            word2 ^= swap << 32;
            swap = ((word3 >>> 32) ^ word7) & 0x00000000FFFFFFFFL;
            word7 ^= swap;
            word3 ^= swap << 32;

            // Word r is now value i + r
            int outputOffset = i * Long.BYTES;
            LONG_HANDLE.set(output, outputOffset, word0);
            LONG_HANDLE.set(output, outputOffset + 8, word1);
            LONG_HANDLE.set(output, outputOffset + 16, word2);
            LONG_HANDLE.set(output, outputOffset + 24, word3);
            LONG_HANDLE.set(output, outputOffset + 32, word4);
            LONG_HANDLE.set(output, outputOffset + 40, word5);
            LONG_HANDLE.set(output, outputOffset + 48, word6);
            LONG_HANDLE.set(output, outputOffset + 56, word7);
        }
    }

    /**
     * Transposes the first {@code valueEnd} values of the first {@code streamEnd} streams, both multiples of 8.
     * Each group of 8 streams gives an 8-byte slice of every value.
     */
    private static void transposeLongGroups(byte[] input, int inputOffset, byte[] output, int valueCount, int byteWidth, int streamEnd, int valueEnd)
    {
        for (int group = 0; group < streamEnd; group += 8) {
            int stream0 = inputOffset + group * valueCount;
            int stream1 = stream0 + valueCount;
            int stream2 = stream1 + valueCount;
            int stream3 = stream2 + valueCount;
            int stream4 = stream3 + valueCount;
            int stream5 = stream4 + valueCount;
            int stream6 = stream5 + valueCount;
            int stream7 = stream6 + valueCount;
            for (int i = 0; i < valueEnd; i += 8) {
                long word0 = (long) LONG_HANDLE.get(input, stream0 + i);
                long word1 = (long) LONG_HANDLE.get(input, stream1 + i);
                long word2 = (long) LONG_HANDLE.get(input, stream2 + i);
                long word3 = (long) LONG_HANDLE.get(input, stream3 + i);
                long word4 = (long) LONG_HANDLE.get(input, stream4 + i);
                long word5 = (long) LONG_HANDLE.get(input, stream5 + i);
                long word6 = (long) LONG_HANDLE.get(input, stream6 + i);
                long word7 = (long) LONG_HANDLE.get(input, stream7 + i);

                long swap = ((word0 >>> 8) ^ word1) & 0x00FF00FF00FF00FFL;
                word1 ^= swap;
                word0 ^= swap << 8;
                swap = ((word2 >>> 8) ^ word3) & 0x00FF00FF00FF00FFL;
                word3 ^= swap;
                word2 ^= swap << 8;
                swap = ((word4 >>> 8) ^ word5) & 0x00FF00FF00FF00FFL;
                word5 ^= swap;
                word4 ^= swap << 8;
                swap = ((word6 >>> 8) ^ word7) & 0x00FF00FF00FF00FFL;
                word7 ^= swap;
                word6 ^= swap << 8;

                swap = ((word0 >>> 16) ^ word2) & 0x0000FFFF0000FFFFL;
                word2 ^= swap;
                word0 ^= swap << 16;
                swap = ((word1 >>> 16) ^ word3) & 0x0000FFFF0000FFFFL;
                word3 ^= swap;
                word1 ^= swap << 16;
                swap = ((word4 >>> 16) ^ word6) & 0x0000FFFF0000FFFFL;
                word6 ^= swap;
                word4 ^= swap << 16;
                swap = ((word5 >>> 16) ^ word7) & 0x0000FFFF0000FFFFL;
                word7 ^= swap;
                word5 ^= swap << 16;

                swap = ((word0 >>> 32) ^ word4) & 0x00000000FFFFFFFFL;
                word4 ^= swap;
                word0 ^= swap << 32;
                swap = ((word1 >>> 32) ^ word5) & 0x00000000FFFFFFFFL;
                word5 ^= swap;
                word1 ^= swap << 32;
                swap = ((word2 >>> 32) ^ word6) & 0x00000000FFFFFFFFL;
                word6 ^= swap;
                word2 ^= swap << 32;
                swap = ((word3 >>> 32) ^ word7) & 0x00000000FFFFFFFFL;
                word7 ^= swap;
                word3 ^= swap << 32;

                // Word r is now the slice of value i + r
                int outputOffset = i * byteWidth + group;
                LONG_HANDLE.set(output, outputOffset, word0);
                LONG_HANDLE.set(output, outputOffset + byteWidth, word1);
                LONG_HANDLE.set(output, outputOffset + 2 * byteWidth, word2);
                LONG_HANDLE.set(output, outputOffset + 3 * byteWidth, word3);
                LONG_HANDLE.set(output, outputOffset + 4 * byteWidth, word4);
                LONG_HANDLE.set(output, outputOffset + 5 * byteWidth, word5);
                LONG_HANDLE.set(output, outputOffset + 6 * byteWidth, word6);
                LONG_HANDLE.set(output, outputOffset + 7 * byteWidth, word7);
            }
        }
    }
}
