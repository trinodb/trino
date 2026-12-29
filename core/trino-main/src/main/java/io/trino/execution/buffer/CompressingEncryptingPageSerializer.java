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

import com.google.common.base.VerifyException;
import com.google.common.collect.ImmutableMap;
import io.airlift.compress.v3.Compressor;
import io.airlift.slice.Slice;
import io.airlift.slice.SliceOutput;
import io.airlift.slice.Slices;
import io.trino.plugin.base.metrics.LongCount;
import io.trino.spi.Page;
import io.trino.spi.TrinoException;
import io.trino.spi.block.BlockEncodingSerde;
import io.trino.spi.metrics.Metric;
import io.trino.spi.metrics.Metrics;

import javax.crypto.Cipher;
import javax.crypto.SecretKey;
import javax.crypto.spec.GCMParameterSpec;
import javax.crypto.spec.SecretKeySpec;

import java.io.IOException;
import java.io.InputStream;
import java.nio.charset.Charset;
import java.security.GeneralSecurityException;
import java.security.SecureRandom;
import java.util.Optional;

import static com.google.common.base.Preconditions.checkArgument;
import static io.airlift.slice.SizeOf.instanceSize;
import static io.airlift.slice.SizeOf.sizeOf;
import static io.airlift.slice.SizeOf.sizeOfByteArray;
import static io.trino.execution.buffer.PageSplitterUtil.estimateSerializedSizeInBytes;
import static io.trino.execution.buffer.PagesSerdeUtil.ESTIMATED_AES_CIPHER_RETAINED_SIZE;
import static io.trino.execution.buffer.PagesSerdeUtil.SERIALIZED_PAGE_CIPHER_ASSOCIATED_DATA_SIZE;
import static io.trino.execution.buffer.PagesSerdeUtil.SERIALIZED_PAGE_CIPHER_NONCE_SIZE;
import static io.trino.execution.buffer.PagesSerdeUtil.SERIALIZED_PAGE_CIPHER_TAG_SIZE;
import static io.trino.execution.buffer.PagesSerdeUtil.SERIALIZED_PAGE_COMPRESSED_BLOCK_MASK;
import static io.trino.execution.buffer.PagesSerdeUtil.SERIALIZED_PAGE_COMPRESSED_SIZE_OFFSET;
import static io.trino.execution.buffer.PagesSerdeUtil.SERIALIZED_PAGE_HEADER_SIZE;
import static io.trino.execution.buffer.PagesSerdeUtil.SERIALIZED_PAGE_UNCOMPRESSED_SIZE_OFFSET;
import static io.trino.execution.buffer.PagesSerdeUtil.createPageCipher;
import static io.trino.execution.buffer.PagesSerdeUtil.updateEncryptedChunkAssociatedData;
import static io.trino.execution.buffer.PagesSerdeUtil.writeRawPage;
import static io.trino.spi.StandardErrorCode.GENERIC_INTERNAL_ERROR;
import static io.trino.util.Ciphers.is256BitSecretKeySpec;
import static java.lang.Math.max;
import static java.lang.Math.min;
import static java.lang.Math.round;
import static java.lang.Math.toIntExact;
import static java.util.Objects.requireNonNull;
import static javax.crypto.Cipher.ENCRYPT_MODE;

public class CompressingEncryptingPageSerializer
        implements PageSerializer
{
    private static final int INSTANCE_SIZE = instanceSize(CompressingEncryptingPageSerializer.class);

    private long inputBytes;
    private long outputBytes;

    private final BlockEncodingSerde blockEncodingSerde;
    private final Optional<PackedBlockEncodingSerde> packedBlockEncodingSerde;
    private final boolean adaptiveCompression;
    private final SerializedPageOutput output;

    /// Creates a serializer that tries the compressor, when there is one, on every block of a page, apart from blocks
    /// that packed block encodings mostly handled, and stores a block that does not compress as is. With
    /// `adaptiveCompression`, the serializer backs off for each block position within a page, as the position mostly
    /// decides which columns a block holds: after a block fails, it stores the block at that position of the next page
    /// without trying, and of twice as many pages after each further failure in a row, up to a limit, so data that does
    /// not compress costs little, while the blocks of the same pages that compress are still compressed.
    public CompressingEncryptingPageSerializer(
            BlockEncodingSerde blockEncodingSerde,
            Optional<Compressor> compressor,
            boolean adaptiveCompression,
            Optional<SecretKey> encryptionKey,
            int blockSizeInBytes)
    {
        this.blockEncodingSerde = requireNonNull(blockEncodingSerde, "blockEncodingSerde is null");
        this.packedBlockEncodingSerde = Optional.of(blockEncodingSerde)
                .filter(PackedBlockEncodingSerde.class::isInstance)
                .map(PackedBlockEncodingSerde.class::cast);
        requireNonNull(encryptionKey, "encryptionKey is null");
        encryptionKey.ifPresent(secretKey -> checkArgument(is256BitSecretKeySpec(secretKey), "encryptionKey is expected to be an instance of SecretKeySpec containing a 256bit key"));
        requireNonNull(compressor, "compressor is null");
        checkArgument(compressor.isPresent() || !adaptiveCompression, "adaptive compression needs a compressor");
        this.adaptiveCompression = adaptiveCompression;
        output = new SerializedPageOutput(
                compressor,
                adaptiveCompression,
                encryptionKey,
                blockSizeInBytes);
    }

    @Override
    public Slice serialize(Page page)
    {
        output.startPage(page.getPositionCount(), estimateSerializedSizeInBytes(page));
        packedBlockEncodingSerde.ifPresent(PackedBlockEncodingSerde::resetSavedBytes);
        writeRawPage(page, output, blockEncodingSerde);
        long savedBytes = 0;
        if (packedBlockEncodingSerde.isPresent()) {
            savedBytes = packedBlockEncodingSerde.get().savedBytes();
        }
        SerializedPage serializedPage = output.closePage(savedBytes);
        inputBytes += serializedPage.uncompressedSize();
        outputBytes += serializedPage.compressedSize();
        return serializedPage.slice();
    }

    @Override
    public long getRetainedSizeInBytes()
    {
        return INSTANCE_SIZE + output.getRetainedSize() + sizeOf(packedBlockEncodingSerde, PackedBlockEncodingSerde::getRetainedSizeInBytes);
    }

    @Override
    public Metrics getAndResetMetrics()
    {
        Metrics finalMetrics = getMetrics();
        inputBytes = 0;
        outputBytes = 0;
        packedBlockEncodingSerde.ifPresent(PackedBlockEncodingSerde::resetPackedBlockCount);
        output.resetSkippedBlocks();
        return finalMetrics;
    }

    @Override
    public Metrics getMetrics()
    {
        ImmutableMap.Builder<String, Metric<?>> metrics = ImmutableMap.<String, Metric<?>>builder()
                .put("exchangeSerializerInputBytes", new LongCount(inputBytes))
                .put("exchangeSerializerOutputBytes", new LongCount(outputBytes));
        packedBlockEncodingSerde.ifPresent(serde -> metrics.put("exchangeSerializerPackedBlocks", new LongCount(serde.packedBlockCount())));
        if (adaptiveCompression) {
            // blocks adaptive compression stored without trying the compressor
            metrics.put("exchangeSerializerSkippedBlocks", new LongCount(output.skippedBlocks()));
        }
        return new Metrics(metrics.buildOrThrow());
    }

    private static class SerializedPageOutput
            extends SliceOutput
            implements PackedValueWriter.HandledBytesOutput
    {
        private static final int INSTANCE_SIZE = instanceSize(SerializedPageOutput.class);
        private static final int ENCRYPTION_KEY_RETAINED_SIZE = toIntExact(instanceSize(SecretKeySpec.class) + sizeOfByteArray(256 / 8));
        private static final int MAX_INITIAL_BUFFER_SIZE = 16 * 1024 * 1024;
        // between pages the serializer keeps a page output buffer up to this size, which covers the 2 MB pages PageSplitterUtil targets
        private static final int MAX_RETAINED_PAGE_BUFFER_SIZE = 4 * 1024 * 1024;
        private static final SecureRandom SECURE_RANDOM = new SecureRandom();

        private static final double MINIMUM_COMPRESSION_RATIO = 0.8;
        // adaptive compression backs off for each of the first block positions of a page; the rare blocks past them,
        // such as in pages of very large rows, share the state of the last one
        private static final int MAX_ADAPTIVE_BLOCK_POSITIONS = 16;

        private final Optional<Compressor> compressor;
        private final boolean adaptiveCompression;
        private final Optional<SecretKey> encryptionKey;
        private final Optional<Cipher> cipher;
        private final int noncePrefix;
        private final Slice associatedData;

        private final WriteBuffer[] buffers;
        private final boolean hasBlockBuffer;
        private final int blockSizeInBytes;
        private int positionCount;
        private int uncompressedSize;
        private int chunkIndex;
        // the nonce is the random prefix followed by this counter, which advances with every encrypted chunk
        private long nonceCounter;
        // bytes of the compression block buffer that packed block encodings handled, in closed ranges, and the start
        // of the open range, or -1; only meaningful, and only read, when the page has a compressor
        private int handledBytes;
        private int handledStart = -1;
        // position of the next compression block within the page
        private int blockPosition;
        // adaptive compression state, which spans pages, for each block position, created on first use
        private final AdaptiveCompressionState[] adaptiveCompressionStates;
        private long skippedBlocks;

        private SerializedPageOutput(
                Optional<Compressor> compressor,
                boolean adaptiveCompression,
                Optional<SecretKey> encryptionKey,
                int blockSizeInBytes)
        {
            this.compressor = requireNonNull(compressor, "compressor is null");
            this.adaptiveCompression = adaptiveCompression;
            this.encryptionKey = requireNonNull(encryptionKey, "encryptionKey is null");
            this.blockSizeInBytes = blockSizeInBytes;
            adaptiveCompressionStates = new AdaptiveCompressionState[adaptiveCompression ? MAX_ADAPTIVE_BLOCK_POSITIONS : 0];

            buffers = new WriteBuffer[
                    (compressor.isPresent() ? 1 : 0) // compression buffer
                            + (encryptionKey.isPresent() ? 1 : 0) // encryption buffer
                            + 1 // output buffer
                    ];
            hasBlockBuffer = buffers.length > 1;
            // buffers grow as pages need them, and are reused for the next page, apart from an oversized page output buffer
            for (int i = 0; i < buffers.length; i++) {
                buffers[i] = new WriteBuffer();
            }
            if (encryptionKey.isPresent()) {
                try {
                    cipher = Optional.of(createPageCipher());
                }
                catch (GeneralSecurityException e) {
                    throw new TrinoException(GENERIC_INTERNAL_ERROR, "Failed to create cipher: " + e.getMessage(), e);
                }
                // Many serializers share a key: a spiller creates a new serializer for every spill under its own key,
                // and all tasks of a query share its exchange key. A random prefix and counter start make overlapping nonces vanishingly unlikely.
                noncePrefix = SECURE_RANDOM.nextInt();
                nonceCounter = SECURE_RANDOM.nextLong();
                associatedData = Slices.allocate(SERIALIZED_PAGE_CIPHER_ASSOCIATED_DATA_SIZE);
            }
            else {
                cipher = Optional.empty();
                noncePrefix = 0;
                associatedData = Slices.EMPTY_SLICE;
            }
        }

        public void startPage(int positionCount, long estimatedSizeInBytes)
        {
            for (WriteBuffer buffer : buffers) {
                buffer.reset();
            }
            this.positionCount = positionCount;
            uncompressedSize = 0;
            chunkIndex = 0;
            blockPosition = 0;
            handledBytes = 0;
            handledStart = -1;

            int initialSizeInBytes = (int) min(estimatedSizeInBytes, MAX_INITIAL_BUFFER_SIZE);
            WriteBuffer pageBuffer = buffers[buffers.length - 1];
            int pageBufferSize = round(initialSizeInBytes * 1.2f) + SERIALIZED_PAGE_HEADER_SIZE;
            // grow to the presize without doubling past it
            pageBuffer.growTo(pageBufferSize, pageBufferSize);
            pageBuffer.writeInt(positionCount);
            // leave space for uncompressed and compressed sizes
            pageBuffer.skip(Integer.BYTES * 2);

            if (hasBlockBuffer) {
                buffers[0].growTo(min(blockSizeInBytes, initialSizeInBytes), blockSizeInBytes);
            }
        }

        @Override
        public void beginHandledBytes()
        {
            handledStart = buffers[0].getPosition();
        }

        @Override
        public void endHandledBytes()
        {
            handledBytes += buffers[0].getPosition() - handledStart;
            handledStart = -1;
        }

        @Override
        public void writeByte(int value)
        {
            ensureCapacityFor(Byte.BYTES);
            buffers[0].writeByte(value);
            uncompressedSize += Byte.BYTES;
        }

        @Override
        public void writeShort(int value)
        {
            ensureCapacityFor(Short.BYTES);
            buffers[0].writeShort(value);
            uncompressedSize += Short.BYTES;
        }

        @Override
        public void writeInt(int value)
        {
            ensureCapacityFor(Integer.BYTES);
            buffers[0].writeInt(value);
            uncompressedSize += Integer.BYTES;
        }

        @Override
        public void writeLong(long value)
        {
            ensureCapacityFor(Long.BYTES);
            buffers[0].writeLong(value);
            uncompressedSize += Long.BYTES;
        }

        @Override
        public void writeFloat(float value)
        {
            ensureCapacityFor(Float.BYTES);
            buffers[0].writeFloat(value);
            uncompressedSize += Float.BYTES;
        }

        @Override
        public void writeDouble(double value)
        {
            ensureCapacityFor(Double.BYTES);
            buffers[0].writeDouble(value);
            uncompressedSize += Double.BYTES;
        }

        @Override
        public void writeBytes(Slice source, int sourceIndex, int length)
        {
            WriteBuffer buffer = buffers[0];
            int currentIndex = sourceIndex;
            int bytesRemaining = length;
            while (bytesRemaining > 0) {
                ensureCapacityFor(min(Long.BYTES, bytesRemaining));
                int bufferCapacity = buffer.remainingCapacity();
                int bytesToCopy = min(bytesRemaining, bufferCapacity);
                buffer.writeBytes(source, currentIndex, bytesToCopy);
                currentIndex += bytesToCopy;
                bytesRemaining -= bytesToCopy;
            }
            uncompressedSize += length;
        }

        @Override
        public void writeBytes(byte[] source, int sourceIndex, int length)
        {
            WriteBuffer buffer = buffers[0];
            int currentIndex = sourceIndex;
            int bytesRemaining = length;
            while (bytesRemaining > 0) {
                ensureCapacityFor(min(Long.BYTES, bytesRemaining));
                int bufferCapacity = buffer.remainingCapacity();
                int bytesToCopy = min(bytesRemaining, bufferCapacity);
                buffer.writeBytes(source, currentIndex, bytesToCopy);
                currentIndex += bytesToCopy;
                bytesRemaining -= bytesToCopy;
            }
            uncompressedSize += length;
        }

        @Override
        public void writeShorts(short[] source, int sourceIndex, int length)
        {
            WriteBuffer buffer = buffers[0];
            int currentIndex = sourceIndex;
            int shortsRemaining = length;
            while (shortsRemaining > 0) {
                ensureCapacityFor(min(Long.BYTES, shortsRemaining * Short.BYTES));
                int bufferCapacity = buffer.remainingCapacity();
                int shortsToCopy = min(shortsRemaining, bufferCapacity / Short.BYTES);
                buffer.writeShorts(source, currentIndex, shortsToCopy);
                currentIndex += shortsToCopy;
                shortsRemaining -= shortsToCopy;
            }
            uncompressedSize += length * Short.BYTES;
        }

        @Override
        public void writeInts(int[] source, int sourceIndex, int length)
        {
            WriteBuffer buffer = buffers[0];
            int currentIndex = sourceIndex;
            int intsRemaining = length;
            while (intsRemaining > 0) {
                ensureCapacityFor(min(Long.BYTES, intsRemaining * Integer.BYTES));
                int bufferCapacity = buffer.remainingCapacity();
                int intsToCopy = min(intsRemaining, bufferCapacity / Integer.BYTES);
                buffer.writeInts(source, currentIndex, intsToCopy);
                currentIndex += intsToCopy;
                intsRemaining -= intsToCopy;
            }
            uncompressedSize += length * Integer.BYTES;
        }

        @Override
        public void writeLongs(long[] source, int sourceIndex, int length)
        {
            WriteBuffer buffer = buffers[0];
            int currentIndex = sourceIndex;
            int longsRemaining = length;
            while (longsRemaining > 0) {
                ensureCapacityFor(min(Long.BYTES, longsRemaining * Long.BYTES));
                int bufferCapacity = buffer.remainingCapacity();
                int longsToCopy = min(longsRemaining, bufferCapacity / Long.BYTES);
                buffer.writeLongs(source, currentIndex, longsToCopy);
                currentIndex += longsToCopy;
                longsRemaining -= longsToCopy;
            }
            uncompressedSize += length * Long.BYTES;
        }

        @Override
        public void writeFloats(float[] source, int sourceIndex, int length)
        {
            WriteBuffer buffer = buffers[0];
            int currentIndex = sourceIndex;
            int floatsRemaining = length;
            while (floatsRemaining > 0) {
                ensureCapacityFor(min(Long.BYTES, floatsRemaining * Float.BYTES));
                int bufferCapacity = buffer.remainingCapacity();
                int floatsToCopy = min(floatsRemaining, bufferCapacity / Float.BYTES);
                buffer.writeFloats(source, currentIndex, floatsToCopy);
                currentIndex += floatsToCopy;
                floatsRemaining -= floatsToCopy;
            }
            uncompressedSize += length * Float.BYTES;
        }

        @Override
        public void writeDoubles(double[] source, int sourceIndex, int length)
        {
            WriteBuffer buffer = buffers[0];
            int currentIndex = sourceIndex;
            int doublesRemaining = length;
            while (doublesRemaining > 0) {
                ensureCapacityFor(min(Long.BYTES, doublesRemaining * Double.BYTES));
                int bufferCapacity = buffer.remainingCapacity();
                int doublesToCopy = min(doublesRemaining, bufferCapacity / Double.BYTES);
                buffer.writeDoubles(source, currentIndex, doublesToCopy);
                currentIndex += doublesToCopy;
                doublesRemaining -= doublesToCopy;
            }
            uncompressedSize += length * Double.BYTES;
        }

        /// Finishes the page, which reports its uncompressed size with the `savedBytes` that packed block encodings did
        /// not write, so consumers that size work by it, such as fault tolerant execution, see the size of the values at
        /// native width as with the default encodings. The reader only needs it to be at least the bytes written.
        public SerializedPage closePage(long savedBytes)
        {
            int reportedUncompressedSize = toIntExact(min(uncompressedSize + savedBytes, Integer.MAX_VALUE));
            compress();
            // the last block is the last chunk, which authenticates the size the page reports
            encrypt(true, reportedUncompressedSize);

            WriteBuffer pageBuffer = buffers[buffers.length - 1];
            int serializedPageSize = pageBuffer.getPosition();
            int compressedSize = serializedPageSize - SERIALIZED_PAGE_HEADER_SIZE;
            Slice slice = pageBuffer.getSlice();
            slice.setInt(SERIALIZED_PAGE_UNCOMPRESSED_SIZE_OFFSET, reportedUncompressedSize);
            slice.setInt(SERIALIZED_PAGE_COMPRESSED_SIZE_OFFSET, compressedSize);

            // keep the buffer for the next page and copy the page out, so the page holds no unused buffer space;
            // drop an oversized buffer instead, handing it out as the page when the page fills at least half of it
            boolean keepBuffer = slice.length() <= MAX_RETAINED_PAGE_BUFFER_SIZE;
            Slice page;
            if (keepBuffer || serializedPageSize < slice.length() / 2) {
                page = slice.copy(0, serializedPageSize);
            }
            else {
                page = slice.slice(0, serializedPageSize);
            }
            if (!keepBuffer) {
                buffers[buffers.length - 1] = new WriteBuffer();
            }
            return new SerializedPage(reportedUncompressedSize, compressedSize, page);
        }

        private void ensureCapacityFor(int bytes)
        {
            WriteBuffer buffer = buffers[0];
            if (buffer.remainingCapacity() >= bytes) {
                return;
            }
            if (!hasBlockBuffer) {
                // without block buffers, buffers[0] is the page output buffer
                buffer.ensureCapacityFor(bytes);
                return;
            }
            buffer.growTo(buffer.getPosition() + bytes, blockSizeInBytes);
            if (buffer.remainingCapacity() >= bytes) {
                return;
            }
            // flush the full block into the page output buffer
            compress();
            encrypt(false, 0);
        }

        private void compress()
        {
            if (this.compressor.isEmpty()) {
                return;
            }
            Compressor compressor = this.compressor.get();

            WriteBuffer sourceBuffer = buffers[0];
            WriteBuffer sinkBuffer = buffers[1];

            int maxCompressedLength = compressor.maxCompressedLength(sourceBuffer.getPosition());
            if (encryptionKey.isPresent()) {
                // the encryption buffer holds one block at a time
                sinkBuffer.growTo(maxCompressedLength + Integer.BYTES, compressor.maxCompressedLength(blockSizeInBytes) + Integer.BYTES);
            }
            else {
                sinkBuffer.ensureCapacityFor(maxCompressedLength + Integer.BYTES);
            }

            int uncompressedSize = sourceBuffer.getPosition();
            int blockHandledBytes = handledBytes;
            handledBytes = 0;
            if (handledStart >= 0) {
                // the open range continues in the next block
                blockHandledBytes += uncompressedSize - handledStart;
                handledStart = 0;
            }

            // packed block encodings already compressed the bytes they handled, or chose not to; a block with too few
            // other bytes to reach the ratio even if they compressed away is stored without trying
            boolean tryCompression = uncompressedSize - blockHandledBytes >= uncompressedSize * (1 - MINIMUM_COMPRESSION_RATIO);
            AdaptiveCompressionState adaptiveCompressionState = null;
            if (tryCompression && adaptiveCompression) {
                adaptiveCompressionState = adaptiveCompressionState(blockPosition);
                if (adaptiveCompressionState.skipBlock()) {
                    skippedBlocks++;
                    tryCompression = false;
                }
            }
            blockPosition++;
            boolean compressed = false;
            int compressedSize = 0;
            if (tryCompression) {
                compressedSize = compressor.compress(
                        sourceBuffer.getSlice().byteArray(),
                        sourceBuffer.getSlice().byteArrayOffset(),
                        uncompressedSize,
                        sinkBuffer.getSlice().byteArray(),
                        sinkBuffer.getSlice().byteArrayOffset() + sinkBuffer.getPosition() + Integer.BYTES,
                        maxCompressedLength);
                compressed = uncompressedSize * MINIMUM_COMPRESSION_RATIO > compressedSize;
                if (adaptiveCompressionState != null) {
                    adaptiveCompressionState.recordResult(compressed);
                }
            }
            int blockSize;
            if (!compressed) {
                sourceBuffer.getSlice().getBytes(0, sinkBuffer.getSlice(), sinkBuffer.getPosition() + Integer.BYTES, uncompressedSize);
                blockSize = uncompressedSize;
            }
            else {
                blockSize = compressedSize;
            }

            sinkBuffer.writeInt(createBlockMarker(compressed, blockSize));
            sinkBuffer.skip(blockSize);

            sourceBuffer.reset();
        }

        private AdaptiveCompressionState adaptiveCompressionState(int blockPosition)
        {
            int index = min(blockPosition, adaptiveCompressionStates.length - 1);
            AdaptiveCompressionState state = adaptiveCompressionStates[index];
            if (state == null) {
                state = new AdaptiveCompressionState();
                adaptiveCompressionStates[index] = state;
            }
            return state;
        }

        public long skippedBlocks()
        {
            return skippedBlocks;
        }

        public void resetSkippedBlocks()
        {
            skippedBlocks = 0;
        }

        private static int createBlockMarker(boolean compressed, int size)
        {
            if (compressed) {
                return size | SERIALIZED_PAGE_COMPRESSED_BLOCK_MASK;
            }
            return size;
        }

        private void encrypt(boolean lastChunk, int pageUncompressedSize)
        {
            if (encryptionKey.isEmpty()) {
                return;
            }
            WriteBuffer sourceBuffer = buffers[buffers.length - 2];
            WriteBuffer sinkBuffer = buffers[buffers.length - 1];

            sinkBuffer.ensureCapacityFor(Integer.BYTES + SERIALIZED_PAGE_CIPHER_NONCE_SIZE + sourceBuffer.getPosition() + SERIALIZED_PAGE_CIPHER_TAG_SIZE);
            // reserve space for encrypted chunk length
            int encryptedSizePosition = sinkBuffer.getPosition();
            sinkBuffer.skip(Integer.BYTES);
            int noncePosition = sinkBuffer.getPosition();
            sinkBuffer.writeInt(noncePrefix);
            sinkBuffer.writeLong(nonceCounter++);
            GCMParameterSpec parameterSpec = new GCMParameterSpec(
                    SERIALIZED_PAGE_CIPHER_TAG_SIZE * Byte.SIZE,
                    sinkBuffer.getSlice().byteArray(),
                    sinkBuffer.getSlice().byteArrayOffset() + noncePosition,
                    SERIALIZED_PAGE_CIPHER_NONCE_SIZE);
            Cipher cipher = initCipher(encryptionKey.get(), parameterSpec);
            updateEncryptedChunkAssociatedData(cipher, associatedData, positionCount, chunkIndex, lastChunk, pageUncompressedSize);
            chunkIndex++;

            int encryptedSize;
            try {
                // a single doFinal call encrypts straight into the page buffer; update would only hold back the trailing partial block
                encryptedSize = cipher.doFinal(
                        sourceBuffer.getSlice().byteArray(),
                        sourceBuffer.getSlice().byteArrayOffset(),
                        sourceBuffer.getPosition(),
                        sinkBuffer.getSlice().byteArray(),
                        sinkBuffer.getSlice().byteArrayOffset() + sinkBuffer.getPosition());
            }
            catch (GeneralSecurityException e) {
                throw new TrinoException(GENERIC_INTERNAL_ERROR, "Failed to encrypt data: " + e.getMessage(), e);
            }

            sinkBuffer.getSlice().setInt(encryptedSizePosition, encryptedSize);
            sinkBuffer.skip(encryptedSize);

            sourceBuffer.reset();
        }

        private Cipher initCipher(SecretKey key, GCMParameterSpec parameterSpec)
        {
            Cipher cipher = this.cipher.orElseThrow(() -> new VerifyException("cipher is expected to be present"));
            try {
                cipher.init(ENCRYPT_MODE, key, parameterSpec);
            }
            catch (GeneralSecurityException e) {
                throw new TrinoException(GENERIC_INTERNAL_ERROR, "Failed to init cipher: " + e.getMessage(), e);
            }
            return cipher;
        }

        @Override
        public long getRetainedSize()
        {
            long size = INSTANCE_SIZE;
            size += sizeOf(compressor, compressor -> instanceSize(compressor.getClass())
                    + compressor.getRetainedSizeInBytes(blockSizeInBytes));
            size += sizeOf(adaptiveCompressionStates);
            for (AdaptiveCompressionState state : adaptiveCompressionStates) {
                if (state != null) {
                    size += AdaptiveCompressionState.INSTANCE_SIZE;
                }
            }
            size += sizeOf(encryptionKey, _ -> ENCRYPTION_KEY_RETAINED_SIZE);
            size += sizeOf(cipher, _ -> ESTIMATED_AES_CIPHER_RETAINED_SIZE + associatedData.getRetainedSize());
            for (WriteBuffer buffer : buffers) {
                size += buffer.getRetainedSizeInBytes();
            }
            return size;
        }

        @Override
        public int writableBytes()
        {
            return Integer.MAX_VALUE;
        }

        @Override
        public boolean isWritable()
        {
            return true;
        }

        @Override
        public void writeBytes(byte[] source)
        {
            writeBytes(source, 0, source.length);
        }

        @Override
        public void writeBytes(Slice source)
        {
            writeBytes(source, 0, source.length());
        }

        @Override
        public void writeBytes(InputStream in, int length)
                throws IOException
        {
            throw new UnsupportedOperationException();
        }

        @Override
        public Slice slice()
        {
            throw new UnsupportedOperationException();
        }

        @Override
        public Slice getUnderlyingSlice()
        {
            throw new UnsupportedOperationException();
        }

        @Override
        public void reset()
        {
            throw new UnsupportedOperationException();
        }

        @Override
        public void reset(int position)
        {
            throw new UnsupportedOperationException();
        }

        @Override
        public int size()
        {
            throw new UnsupportedOperationException();
        }

        @Override
        public String toString(Charset charset)
        {
            throw new UnsupportedOperationException();
        }

        @Override
        public SliceOutput appendLong(long value)
        {
            writeLong(value);
            return this;
        }

        @Override
        public SliceOutput appendDouble(double value)
        {
            writeDouble(value);
            return this;
        }

        @Override
        public SliceOutput appendInt(int value)
        {
            writeInt(value);
            return this;
        }

        @Override
        public SliceOutput appendShort(int value)
        {
            writeShort(value);
            return this;
        }

        @Override
        public SliceOutput appendByte(int value)
        {
            writeByte(value);
            return this;
        }

        @Override
        public SliceOutput appendBytes(byte[] source, int sourceIndex, int length)
        {
            writeBytes(source, sourceIndex, length);
            return this;
        }

        @Override
        public SliceOutput appendBytes(byte[] source)
        {
            return appendBytes(source, 0, source.length);
        }

        @Override
        public SliceOutput appendBytes(Slice slice)
        {
            writeBytes(slice);
            return this;
        }
    }

    private static class AdaptiveCompressionState
    {
        private static final int INSTANCE_SIZE = instanceSize(AdaptiveCompressionState.class);
        // a block position that keeps failing is still tried once in every MAX_BLOCKS_SKIPPED_AFTER_FAILURE + 1 pages,
        // so it compresses again within that many pages once its data does
        private static final int MAX_BLOCKS_SKIPPED_AFTER_FAILURE = 60;

        private int blocksToSkip;
        private int blocksToSkipAfterFailure = 1;

        /// Returns true when the block is to be stored without trying, and counts it.
        public boolean skipBlock()
        {
            if (blocksToSkip == 0) {
                return false;
            }
            blocksToSkip--;
            return true;
        }

        public void recordResult(boolean compressed)
        {
            if (compressed) {
                blocksToSkipAfterFailure = 1;
                return;
            }
            blocksToSkip = blocksToSkipAfterFailure;
            blocksToSkipAfterFailure = min(blocksToSkipAfterFailure * 2, MAX_BLOCKS_SKIPPED_AFTER_FAILURE);
        }
    }

    private record SerializedPage(int uncompressedSize, int compressedSize, Slice slice)
    {
        private SerializedPage
        {
            requireNonNull(slice, "slice is null");
        }
    }

    private static class WriteBuffer
    {
        private static final int INSTANCE_SIZE = instanceSize(WriteBuffer.class);

        private Slice slice = Slices.EMPTY_SLICE;
        private int position;

        public void writeByte(int value)
        {
            slice.setByte(position, value);
            position += Byte.BYTES;
        }

        public void writeShort(int value)
        {
            slice.setShort(position, value);
            position += Short.BYTES;
        }

        public void writeInt(int value)
        {
            slice.setInt(position, value);
            position += Integer.BYTES;
        }

        public void writeLong(long value)
        {
            slice.setLong(position, value);
            position += Long.BYTES;
        }

        public void writeFloat(float value)
        {
            slice.setFloat(position, value);
            position += Float.BYTES;
        }

        public void writeDouble(double value)
        {
            slice.setDouble(position, value);
            position += Double.BYTES;
        }

        public void writeBytes(Slice source, int sourceIndex, int length)
        {
            slice.setBytes(position, source, sourceIndex, length);
            position += length;
        }

        public void writeBytes(byte[] source, int sourceIndex, int length)
        {
            slice.setBytes(position, source, sourceIndex, length);
            position += length;
        }

        public void writeShorts(short[] source, int sourceIndex, int length)
        {
            slice.setShorts(position, source, sourceIndex, length);
            position += length * Short.BYTES;
        }

        public void writeInts(int[] source, int sourceIndex, int length)
        {
            slice.setInts(position, source, sourceIndex, length);
            position += length * Integer.BYTES;
        }

        public void writeLongs(long[] source, int sourceIndex, int length)
        {
            slice.setLongs(position, source, sourceIndex, length);
            position += length * Long.BYTES;
        }

        public void writeFloats(float[] source, int sourceIndex, int length)
        {
            slice.setFloats(position, source, sourceIndex, length);
            position += length * Float.BYTES;
        }

        public void writeDoubles(double[] source, int sourceIndex, int length)
        {
            slice.setDoubles(position, source, sourceIndex, length);
            position += length * Double.BYTES;
        }

        public void skip(int length)
        {
            position += length;
        }

        public int remainingCapacity()
        {
            return slice.length() - position;
        }

        /**
         * Grows the capacity to {@code minCapacity} or double the current capacity, whichever is larger, without exceeding {@code maxCapacity}.
         */
        public void growTo(int minCapacity, int maxCapacity)
        {
            if (slice.length() >= min(minCapacity, maxCapacity)) {
                return;
            }
            int newCapacity = min(maxCapacity, max(minCapacity, slice.length() * 2));
            Slice newSlice = Slices.allocate(newCapacity);
            newSlice.setBytes(0, slice, 0, position);
            slice = newSlice;
        }

        public int getPosition()
        {
            return position;
        }

        public Slice getSlice()
        {
            return slice;
        }

        public void reset()
        {
            position = 0;
        }

        public long getRetainedSizeInBytes()
        {
            return INSTANCE_SIZE + slice.getRetainedSize();
        }

        public void ensureCapacityFor(int bytes)
        {
            slice = Slices.ensureSize(slice, position + bytes);
        }
    }
}
