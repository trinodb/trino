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
package io.trino.server.protocol.arrow;

import io.airlift.compress.v3.Compressor;
import io.airlift.compress.v3.lz4.Lz4FrameCompressor;
import io.airlift.compress.v3.zstd.ZstdCompressor;
import io.airlift.slice.Slice;
import io.airlift.slice.Slices;
import io.trino.client.ResultStreamFormat.Compression;
import io.trino.server.protocol.columnar.ColumnarOutput;
import io.trino.spi.block.Bitmap;
import it.unimi.dsi.fastutil.longs.LongArrayList;

import java.io.IOException;
import java.io.OutputStream;
import java.util.Arrays;
import java.util.Optional;

import static io.trino.server.protocol.arrow.ArrowMessages.recordBatchMessage;
import static java.lang.Math.addExact;
import static java.lang.Math.max;
import static java.lang.Math.min;
import static java.lang.Math.toIntExact;
import static java.util.Objects.requireNonNull;

/// Collects the arrays of a record batch, in the order of the schema with children after their parent. Each array is a
/// node and its buffers, which are missing for some types.
public final class ArrowBatch
{
    private static final int COMPRESSION_PREFIX_SIZE = Long.BYTES;
    private static final long NOT_COMPRESSED = -1;

    private final Compression compression;
    private final Optional<Compressor> compressor;
    private final int compressionThreshold;

    private final ColumnarOutput body = new ColumnarOutput(0);
    private final LongArrayList nodes = new LongArrayList();
    private final LongArrayList buffers = new LongArrayList();
    private Slice compressed = Slices.EMPTY_SLICE;

    /// @param compressionThreshold the size of the smallest body to compress
    public ArrowBatch(Compression compression, int compressionThreshold)
    {
        this.compression = requireNonNull(compression, "compression is null");
        this.compressor = switch (compression) {
            case NONE -> Optional.empty();
            case LZ4 -> Optional.of(Lz4FrameCompressor.create());
            case ZSTD -> Optional.of(ZstdCompressor.create());
        };
        this.compressionThreshold = compressionThreshold;
    }

    /// Starts over with the same memory.
    void reset()
    {
        body.reset();
        nodes.clear();
        buffers.clear();
    }

    /// Starts an array that has no buffer for its nulls.
    void addNode(int length, int nullCount)
    {
        nodes.add(length);
        nodes.add(nullCount);
    }

    /// Starts an array, and writes the buffer for its nulls.
    void addNode(int length, Optional<Bitmap> validity)
    {
        addNode(length, validity.map(ArrowBatch::countNulls).orElse(0));
        validity.ifPresentOrElse(this::writeBitmap, this::writeEmpty);
    }

    private static int countNulls(Bitmap validity)
    {
        int valid = 0;
        for (int position = 0; position < validity.getBitCount(); position += Long.SIZE) {
            int bitCount = min(Long.SIZE, validity.getBitCount() - position);
            valid += Long.bitCount(Bitmap.getBits(validity.getRawWords(), validity.getRawBitOffset(), position, bitCount));
        }
        return validity.getBitCount() - valid;
    }

    private void writeEmpty()
    {
        addBuffer(0);
    }

    /// Adds a buffer, and returns where it starts in the [#body()]. It is not cleared.
    int reserve(long length)
    {
        addBuffer(length);
        return body.reserve(length);
    }

    /// Returns the memory of all buffers. It is replaced when a buffer is added.
    Slice body()
    {
        return body.slice();
    }

    void writeBitmap(Bitmap bitmap)
    {
        addBuffer((bitmap.getBitCount() + 7) / 8);
        body.writeBitmap(bitmap);
    }

    void writeInts(int[] values, int offset, int length)
    {
        addBuffer((long) length * Integer.BYTES);
        body.writeInts(values, offset, length);
    }

    void writeLongs(long[] values, int offset, int length)
    {
        addBuffer((long) length * Long.BYTES);
        body.writeLongs(values, offset, length);
    }

    void writeBytes(byte[] values, int offset, int length)
    {
        addBuffer(length);
        body.writeBytes(values, offset, length);
    }

    void writeBytes(Slice values, int offset, int length)
    {
        addBuffer(length);
        body.writeBytes(values, offset, length);
    }

    /// Writes offsets so that the first is zero.
    void writeOffsets(int[] offsets, int first, int positionCount)
    {
        addBuffer((positionCount + 1L) * Integer.BYTES);
        body.writeOffsets(offsets, first, positionCount);
    }

    private void addBuffer(long length)
    {
        buffers.add(body.size());
        buffers.add(length);
    }

    /// Writes the message with the body, and returns its size.
    long writeTo(int rows, OutputStream output)
            throws IOException
    {
        if (compressor.isEmpty() || body.size() < compressionThreshold) {
            return writeTo(rows, output, buffers.toLongArray(), Compression.NONE, body.slice(), body.size());
        }
        long[] compressedBuffers = new long[buffers.size()];
        int compressedSize = compress(compressor.get(), compressedBuffers);
        return writeTo(rows, output, compressedBuffers, compression, compressed, compressedSize);
    }

    private long writeTo(int rows, OutputStream output, long[] buffers, Compression compression, Slice body, int bodySize)
            throws IOException
    {
        Slice message = recordBatchMessage(rows, nodes.toLongArray(), buffers, compression, bodySize);
        output.write(message.byteArray(), message.byteArrayOffset(), message.length());
        output.write(body.byteArray(), body.byteArrayOffset(), bodySize);
        return (long) message.length() + bodySize;
    }

    /// Compresses each buffer, with its uncompressed length before it. An empty buffer has no length.
    private int compress(Compressor compressor, long[] compressedBuffers)
    {
        int maxSize = 0;
        for (int i = 0; i < buffers.size(); i += 2) {
            maxSize = addExact(maxSize, maxCompressedLength(compressor, toIntExact(buffers.getLong(i + 1))));
        }
        if (compressed.length() < maxSize) {
            compressed = Slices.allocate(maxSize);
        }

        byte[] source = body.slice().byteArray();
        int position = 0;
        for (int i = 0; i < buffers.size(); i += 2) {
            int start = toIntExact(buffers.getLong(i));
            int length = toIntExact(buffers.getLong(i + 1));
            compressedBuffers[i] = position;
            if (length == 0) {
                continue;
            }
            int dataPosition = position + COMPRESSION_PREFIX_SIZE;
            int size = compressor.compress(source, start, length, compressed.byteArray(), dataPosition, compressed.length() - dataPosition);
            if (size < length) {
                compressed.setLong(position, length);
            }
            else {
                size = length;
                compressed.setLong(position, NOT_COMPRESSED);
                compressed.setBytes(dataPosition, source, start, length);
            }
            compressedBuffers[i + 1] = COMPRESSION_PREFIX_SIZE + size;

            int end = dataPosition + size;
            position = align(end);
            Arrays.fill(compressed.byteArray(), end, position, (byte) 0);
        }
        return position;
    }

    private static int maxCompressedLength(Compressor compressor, int length)
    {
        return align(addExact(COMPRESSION_PREFIX_SIZE, max(length, compressor.maxCompressedLength(length))));
    }

    private static int align(int size)
    {
        return addExact(size, Long.BYTES - 1) & -Long.BYTES;
    }
}
