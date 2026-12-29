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

import com.google.common.annotations.VisibleForTesting;
import io.airlift.slice.Slice;
import io.trino.parquet.reader.SimpleSliceInputStream;
import jdk.incubator.vector.VectorShape;
import org.apache.parquet.io.ParquetDecodingException;

import java.util.Arrays;

import static com.google.common.base.Preconditions.checkArgument;
import static io.trino.parquet.ParquetReaderUtils.ceilDiv;
import static io.trino.parquet.ParquetReaderUtils.readFixedWidthInt;
import static io.trino.parquet.ParquetReaderUtils.readUleb128Int;
import static io.trino.parquet.reader.decoders.IntBitUnpackers.getIntBitUnpacker;
import static io.trino.parquet.reader.decoders.Vector128IntBitUnpackers.getVector128IntBitUnpacker;
import static io.trino.parquet.reader.decoders.VectorIntBitUnpackers.getVectorIntBitUnpacker;
import static io.trino.parquet.reader.decoders.VectorizedDecodingSupport.isVectorizedDecodingSupported;
import static java.lang.Math.min;
import static java.util.Objects.requireNonNull;
import static org.apache.parquet.bytes.BytesUtils.getWidthFromMaxInt;

/**
 * <a href="https://github.com/apache/parquet-format/blob/master/Encodings.md#run-length-encoding--bit-packing-hybrid-rle--3">
 * Run Length Encoding / Bit-Packing Hybrid (RLE)
 * </a>
 * This class is similar to {@link io.trino.parquet.reader.flat.NullsDecoders} but specialized for reading integers stored in bit width of 0 - 32.
 * It is used specifically for decoding dictionary ids currently.
 * It can be used for decoding definition and repetition levels of nested columns in future.
 */
public final class RleBitPackingHybridDecoder
        implements ValueDecoder<int[]>
{
    // Bit-packed values comes in batches of 8 according to specs
    private static final int EXTRACT_BATCH_SIZE = 8;
    private static final int PREFERRED_BIT_WIDTH = VectorShape.preferredShape().vectorBitSize();

    private final int bitWidth;
    private final int byteWidth;
    private final IntBitUnpacker unpacker;

    private SimpleSliceInputStream input;

    // Encoding type if decoding stopped in the middle of the group
    private boolean isRle;
    // Values left to decode in the current group
    private int valuesLeftInGroup;
    // With RLE encoding - the current value
    private int rleValue;
    // With bit-packing - buffer of EXTRACT_BATCH_SIZE values currently read.
    private int[] valuesBuffer;
    // Number of values already read in the current buffer while reading bit-packed values
    private int alreadyReadInBuffer;

    public RleBitPackingHybridDecoder(int bitWidth, boolean vectorizedDecodingEnabled)
    {
        checkArgument(bitWidth >= 0 && bitWidth <= 32, "bit width need to be between 0 and 32");
        this.bitWidth = bitWidth;
        this.byteWidth = byteWidth(bitWidth);
        this.unpacker = createUnpacker(bitWidth, vectorizedDecodingEnabled && isVectorizedDecodingSupported(), PREFERRED_BIT_WIDTH);
    }

    @Override
    public void init(SimpleSliceInputStream input)
    {
        this.input = requireNonNull(input, "input is null");
        this.valuesBuffer = new int[EXTRACT_BATCH_SIZE];
    }

    @Override
    public void read(int[] values, int offset, int length)
    {
        while (length > 0) {
            if (valuesLeftInGroup == 0) {
                readGroupHeader();
            }

            if (isRle) {
                int chunkSize = min(length, valuesLeftInGroup);
                Arrays.fill(values, offset, offset + chunkSize, rleValue);
                valuesLeftInGroup -= chunkSize;
                offset += chunkSize;
                length -= chunkSize;
            }
            else if (alreadyReadInBuffer != 0) { // bit-packed - read remaining bytes stored in the buffer
                int remainingValues = EXTRACT_BATCH_SIZE - alreadyReadInBuffer;
                int chunkSize = min(remainingValues, length);
                System.arraycopy(valuesBuffer, alreadyReadInBuffer, values, offset, chunkSize);
                valuesLeftInGroup -= chunkSize;
                alreadyReadInBuffer = (alreadyReadInBuffer + chunkSize) % EXTRACT_BATCH_SIZE;
                offset += chunkSize;
                length -= chunkSize;
            }
            else { // bit-packed
                // At this point we have only full batches to read and valuesLeftInGroup is a multiplication of 8
                int chunkSize = min(length, valuesLeftInGroup);
                int leftToRead = chunkSize % EXTRACT_BATCH_SIZE;
                int fullBatchesToRead = chunkSize - leftToRead;
                unpacker.unpack(values, offset, input, fullBatchesToRead);
                offset += fullBatchesToRead;
                if (leftToRead > 0) {
                    unpacker.unpack(valuesBuffer, 0, input, EXTRACT_BATCH_SIZE); // Unpack to temporary buffer
                    System.arraycopy(valuesBuffer, 0, values, offset, leftToRead);
                    offset += leftToRead;
                }
                alreadyReadInBuffer = leftToRead;
                valuesLeftInGroup -= chunkSize;
                length -= chunkSize;
            }
        }
        if (input.available() < 0) {
            checkMissingBytes();
        }
    }

    @Override
    public void skip(int n)
    {
        while (n > 0) {
            if (valuesLeftInGroup == 0) {
                readGroupHeader();
            }

            if (isRle) {
                int chunkSize = min(n, valuesLeftInGroup);
                valuesLeftInGroup -= chunkSize;
                n -= chunkSize;
            }
            else if (alreadyReadInBuffer != 0) { // bit-packed - skip remaining bytes stored in the buffer
                int remainingValues = EXTRACT_BATCH_SIZE - alreadyReadInBuffer;
                int chunkSize = min(remainingValues, n);
                valuesLeftInGroup -= chunkSize;
                alreadyReadInBuffer = (alreadyReadInBuffer + chunkSize) % EXTRACT_BATCH_SIZE;
                n -= chunkSize;
            }
            else { // bit-packed
                int chunkSize = min(n, valuesLeftInGroup);
                int fullBatchesToRead = chunkSize / EXTRACT_BATCH_SIZE;
                // A batch of 8 values takes bitWidth bytes. The size of a long run can overflow, so it is checked before the skip.
                if ((long) fullBatchesToRead * bitWidth > input.available()) {
                    throw missingBytes();
                }
                input.skip(fullBatchesToRead * bitWidth);
                int leftToRead = chunkSize % EXTRACT_BATCH_SIZE;
                if (leftToRead > 0) {
                    unpacker.unpack(valuesBuffer, 0, input, EXTRACT_BATCH_SIZE);
                }
                alreadyReadInBuffer = leftToRead;
                valuesLeftInGroup -= chunkSize;
                n -= chunkSize;
            }
        }
        if (input.available() < 0) {
            checkMissingBytes();
        }
    }

    /**
     * Fails when the page ended before the last value that was read or skipped. Reading the header of a run and the
     * unpackers of some bit widths do not check for the end of the page, so in a truncated page they continue into the
     * bytes that follow it.
     * <p>
     * Callers compare with the page end themselves, once per call. A check per run, or always calling this method, makes the
     * decoding loop slower.
     */
    private void checkMissingBytes()
    {
        if (!isRle && alreadyReadInBuffer > 0) {
            // The last batch of 8 values takes bitWidth bytes, but its padding may be missing. Parquet-java allows this too.
            int batchBytesInPage = bitWidth + input.available();
            if (ceilDiv(alreadyReadInBuffer * bitWidth, Byte.SIZE) <= batchBytesInPage) {
                return;
            }
        }
        throw missingBytes();
    }

    private static ParquetDecodingException missingBytes()
    {
        return new ParquetDecodingException("Corrupted Parquet file: page ends before its last value");
    }

    private void readGroupHeader()
    {
        int header = readUleb128Int(input);
        isRle = (header & 1) == 0;
        valuesLeftInGroup = header >>> 1;
        if (isRle) {
            rleValue = readFixedWidthInt(input, byteWidth);
        }
        else {
            if (valuesLeftInGroup > Integer.MAX_VALUE / EXTRACT_BATCH_SIZE) {
                throw new ParquetDecodingException("Corrupted Parquet file: bit-packed run of %s groups of 8 values is too long".formatted(valuesLeftInGroup));
            }
            // Only full bytes are encoded
            valuesLeftInGroup *= EXTRACT_BATCH_SIZE;
        }
    }

    /**
     * Checks if the RLE/bit-packed hybrid encoded {@code levels} start with a single RLE run
     * covering at least {@code valueCount} values, all equal to {@code value}.
     * Header and value are parsed exactly as {@link #readGroupHeader()} does, falling back to
     * {@code false} when the encoded bytes are too short to be parsed safely.
     */
    public static boolean isSingleRleRun(Slice levels, int value, int valueCount)
    {
        int headerLength = 0;
        while (headerLength < min(5, levels.length()) && (levels.getByte(headerLength) & 0x80) != 0) {
            headerLength++;
        }
        headerLength++;
        if (headerLength > 5 || headerLength > levels.length()) {
            return false;
        }
        int byteWidth = byteWidth(getWidthFromMaxInt(value));
        if (headerLength + byteWidth > levels.length()) {
            return false;
        }
        SimpleSliceInputStream input = new SimpleSliceInputStream(levels);
        int header = readUleb128Int(input);
        return (header & 1) == 0 && (header >>> 1) >= valueCount && readFixedWidthInt(input, byteWidth) == value;
    }

    @VisibleForTesting
    static IntBitUnpacker createUnpacker(int bitWidth, boolean vectorized, int preferredBitWidth)
    {
        if (!vectorized) {
            return getIntBitUnpacker(bitWidth);
        }
        // The 256-bit unpackers run as plain Java on 128-bit hardware, far slower than scalar
        if (preferredBitWidth < 256) {
            return getVector128IntBitUnpacker(bitWidth);
        }
        return getVectorIntBitUnpacker(bitWidth);
    }

    private static int byteWidth(int bitWidth)
    {
        // Equivalent of Math.ceil(bitWidth / Byte.SIZE) but without double arithmetics
        return (bitWidth + Byte.SIZE - 1) / Byte.SIZE;
    }
}
