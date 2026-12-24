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
package io.trino.execution.buffer;

import com.google.common.annotations.VisibleForTesting;
import io.airlift.compress.v3.Compressor;
import io.airlift.compress.v3.Decompressor;
import io.airlift.compress.v3.lz4.Lz4Compressor;
import io.airlift.compress.v3.lz4.Lz4Decompressor;
import io.airlift.compress.v3.zstd.ZstdCompressor;
import io.airlift.compress.v3.zstd.ZstdDecompressor;
import io.trino.metadata.InternalBlockEncodingSerde;
import io.trino.spi.block.BlockEncodingSerde;

import javax.crypto.SecretKey;

import java.lang.foreign.MemorySegment;
import java.util.Optional;

import static com.google.common.base.Preconditions.checkArgument;
import static io.airlift.slice.SizeOf.instanceSize;
import static io.trino.execution.buffer.CompressionCodec.ZSTD;
import static java.lang.Math.toIntExact;
import static java.util.Objects.requireNonNull;

public class PagesSerdeFactory
{
    private static final int SERIALIZED_PAGE_DEFAULT_BLOCK_SIZE_IN_BYTES = 64 * 1024;
    private final BlockEncodingSerde blockEncodingSerde;
    private final CompressionCodec compressionCodec;
    private final boolean packedBlockEncodings;
    private final int blockSizeInBytes;

    // created via PagesSerdes.create*
    PagesSerdeFactory(BlockEncodingSerde blockEncodingSerde, CompressionCodec compressionCodec)
    {
        this(blockEncodingSerde, compressionCodec, false);
    }

    // created via PagesSerdes.create*
    PagesSerdeFactory(BlockEncodingSerde blockEncodingSerde, CompressionCodec compressionCodec, boolean packedBlockEncodings)
    {
        this(blockEncodingSerde, compressionCodec, packedBlockEncodings, SERIALIZED_PAGE_DEFAULT_BLOCK_SIZE_IN_BYTES);
    }

    @VisibleForTesting
    PagesSerdeFactory(BlockEncodingSerde blockEncodingSerde, CompressionCodec compressionCodec, int blockSizeInBytes)
    {
        this(blockEncodingSerde, compressionCodec, false, blockSizeInBytes);
    }

    @VisibleForTesting
    PagesSerdeFactory(BlockEncodingSerde blockEncodingSerde, CompressionCodec compressionCodec, boolean packedBlockEncodings, int blockSizeInBytes)
    {
        this.blockEncodingSerde = requireNonNull(blockEncodingSerde, "blockEncodingSerde is null");
        this.compressionCodec = requireNonNull(compressionCodec, "compressionCodec is null");
        // only the engine serde knows the packed block encodings
        checkArgument(!packedBlockEncodings || blockEncodingSerde instanceof InternalBlockEncodingSerde, "packed block encodings need an InternalBlockEncodingSerde: %s", blockEncodingSerde);
        this.packedBlockEncodings = packedBlockEncodings;
        checkArgument(blockSizeInBytes >= Long.BYTES, "blockSizeInBytes must be at least %s: %s", Long.BYTES, blockSizeInBytes);
        this.blockSizeInBytes = blockSizeInBytes;
    }

    /// Creates a serializer. With packed block encodings, compression moves into the encodings for `NONE` and `LZ4`:
    /// they compress only the values a sample shows to be compressible, and the page itself is not compressed. `ZSTD`
    /// still compresses the page, over values the encodings only pack.
    public PageSerializer createSerializer(Optional<SecretKey> encryptionKey)
    {
        if (!packedBlockEncodings) {
            return new CompressingEncryptingPageSerializer(
                    blockEncodingSerde,
                    createCompressor(compressionCodec),
                    encryptionKey,
                    blockSizeInBytes);
        }
        InternalBlockEncodingSerde internalBlockEncodingSerde = (InternalBlockEncodingSerde) blockEncodingSerde;
        return switch (compressionCodec) {
            case NONE -> new CompressingEncryptingPageSerializer(internalBlockEncodingSerde.createPackedWriteSerde(true), Optional.empty(), encryptionKey, blockSizeInBytes);
            case LZ4 -> new CompressingEncryptingPageSerializer(internalBlockEncodingSerde.createPackedWriteSerde(true), Optional.of(new StoredBlockCompressor()), encryptionKey, blockSizeInBytes);
            case ZSTD -> new CompressingEncryptingPageSerializer(internalBlockEncodingSerde.createPackedWriteSerde(false), createCompressor(ZSTD), encryptionKey, blockSizeInBytes);
        };
    }

    public PageDeserializer createDeserializer(Optional<SecretKey> encryptionKey)
    {
        return new CompressingDecryptingPageDeserializer(
                blockEncodingSerde,
                createDecompressor(compressionCodec),
                decompressorRetainedSize(compressionCodec),
                encryptionKey,
                blockSizeInBytes);
    }

    public static Optional<Compressor> createCompressor(CompressionCodec compressionCodec)
    {
        return switch (compressionCodec) {
            case NONE -> Optional.empty();
            case LZ4 -> Optional.of(Lz4Compressor.create());
            case ZSTD -> Optional.of(ZstdCompressor.create());
        };
    }

    public static Optional<Decompressor> createDecompressor(CompressionCodec compressionCodec)
    {
        return switch (compressionCodec) {
            case NONE -> Optional.empty();
            case LZ4 -> Optional.of(Lz4Decompressor.create());
            case ZSTD -> Optional.of(ZstdDecompressor.create());
        };
    }

    private static int decompressorRetainedSize(CompressionCodec compressionCodec)
    {
        // TODO: implement getRetainedSizeInBytes in Lz4Decompressor and ZstdDecompressor
        return switch (compressionCodec) {
            case NONE -> 0;
            case LZ4 -> instanceSize(Lz4Decompressor.class);
            case ZSTD -> instanceSize(ZstdDecompressor.class);
        };
    }

    /// Declines to compress every block, so the page serializer stores each one under the uncompressed block marker.
    /// Packed block encodings already compress their compressible values, but the page keeps the LZ4 block frame,
    /// because a node with `exchange.packed-block-encodings.enabled` off reads LZ4 exchange pages block by block
    /// through that frame. This keeps pages readable by every node, whatever its setting.
    private static class StoredBlockCompressor
            implements Compressor
    {
        @Override
        public int maxCompressedLength(int uncompressedSize)
        {
            return uncompressedSize;
        }

        @Override
        public int compress(byte[] input, int inputOffset, int inputLength, byte[] output, int outputOffset, int maxOutputLength)
        {
            // no smaller than the input, so the block is stored
            return inputLength;
        }

        @Override
        public int compress(MemorySegment input, MemorySegment output)
        {
            return toIntExact(input.byteSize());
        }
    }
}
