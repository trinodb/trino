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

import com.amazon.corretto.crypto.provider.AmazonCorrettoCryptoProvider;
import com.google.common.collect.AbstractIterator;
import io.airlift.log.Logger;
import io.airlift.slice.Slice;
import io.airlift.slice.SliceInput;
import io.airlift.slice.SliceOutput;
import io.airlift.slice.Slices;
import io.airlift.slice.XxHash64;
import io.trino.spi.Page;
import io.trino.spi.block.Block;
import io.trino.spi.block.BlockEncodingSerde;

import javax.crypto.Cipher;

import java.io.EOFException;
import java.io.IOException;
import java.io.InputStream;
import java.io.UncheckedIOException;
import java.security.GeneralSecurityException;
import java.security.Provider;
import java.util.Iterator;
import java.util.List;
import java.util.Optional;

import static com.google.common.base.Preconditions.checkArgument;
import static com.google.common.base.StandardSystemProperty.OS_ARCH;
import static com.google.common.base.StandardSystemProperty.OS_NAME;
import static com.google.common.base.Verify.verify;
import static io.trino.block.BlockSerdeUtil.readBlock;
import static io.trino.block.BlockSerdeUtil.writeBlock;
import static java.util.Arrays.asList;
import static java.util.Objects.requireNonNull;

public final class PagesSerdeUtil
{
    private static final Logger log = Logger.get(PagesSerdeUtil.class);

    private PagesSerdeUtil() {}

    static final int SERIALIZED_PAGE_POSITION_COUNT_OFFSET = 0;
    static final int SERIALIZED_PAGE_UNCOMPRESSED_SIZE_OFFSET = SERIALIZED_PAGE_POSITION_COUNT_OFFSET + Integer.BYTES;
    static final int SERIALIZED_PAGE_COMPRESSED_SIZE_OFFSET = SERIALIZED_PAGE_UNCOMPRESSED_SIZE_OFFSET + Integer.BYTES;
    static final int SERIALIZED_PAGE_HEADER_SIZE = SERIALIZED_PAGE_COMPRESSED_SIZE_OFFSET + Integer.BYTES;
    static final String SERIALIZED_PAGE_CIPHER_NAME = "AES/GCM/NoPadding";
    static final int SERIALIZED_PAGE_CIPHER_NONCE_SIZE = Integer.BYTES + Long.BYTES;
    static final int SERIALIZED_PAGE_CIPHER_TAG_SIZE = 16;
    // row count, chunk index, page uncompressed size (on the last chunk), last chunk flag, as four ints
    static final int SERIALIZED_PAGE_CIPHER_ASSOCIATED_DATA_SIZE = 4 * Integer.BYTES;
    static final int SERIALIZED_PAGE_COMPRESSED_BLOCK_MASK = 1 << (Integer.SIZE - 1);
    static final int ESTIMATED_AES_CIPHER_RETAINED_SIZE = 1024;

    /**
     * Special checksum value used to verify configuration consistency across nodes (all nodes need to have data integrity configured the same way).
     *
     * Note: It's not just 0, so that hypothetical zero-ed out data is not treated as valid payload with no checksum.
     */
    public static final long NO_CHECKSUM = 0x0123456789ABCDEFL;

    static void writeRawPage(Page page, SliceOutput output, BlockEncodingSerde serde)
    {
        output.writeInt(page.getChannelCount());
        for (int channel = 0; channel < page.getChannelCount(); channel++) {
            if (serde instanceof PackedBlockEncodingSerde packedSerde) {
                // packed block encodings keep their compression state per channel
                packedSerde.beginChannel(channel);
            }
            writeBlock(serde, output, page.getBlock(channel));
        }
    }

    static Page readRawPage(int positionCount, SliceInput input, BlockEncodingSerde blockEncodingSerde)
    {
        int numberOfBlocks = input.readInt();
        Block[] blocks = new Block[numberOfBlocks];
        for (int i = 0; i < blocks.length; i++) {
            blocks[i] = readBlock(blockEncodingSerde, input);
        }

        return new Page(positionCount, blocks);
    }

    public static long calculateChecksum(List<Slice> pages)
    {
        XxHash64 hash = new XxHash64();
        for (Slice page : pages) {
            hash.update(page);
        }
        long checksum = hash.hash();
        // Since NO_CHECKSUM is assigned a special meaning, it is not a valid checksum.
        if (checksum == NO_CHECKSUM) {
            return checksum + 1;
        }
        return checksum;
    }

    public static long writePages(PageSerializer serializer, SliceOutput sliceOutput, Page... pages)
    {
        return writePages(serializer, sliceOutput, asList(pages).iterator());
    }

    public static long writePages(PageSerializer serializer, SliceOutput sliceOutput, Iterator<Page> pages)
    {
        long size = 0;
        while (pages.hasNext()) {
            Page page = pages.next();
            sliceOutput.writeBytes(serializer.serialize(page));
            size += page.getSizeInBytes();
        }
        return size;
    }

    public static Iterator<Page> readPages(PageDeserializer deserializer, InputStream inputStream)
    {
        return new PageReader(deserializer, inputStream);
    }

    public static int getSerializedPagePositionCount(Slice serializedPage)
    {
        return serializedPage.getInt(SERIALIZED_PAGE_POSITION_COUNT_OFFSET);
    }

    public static int getSerializedPageUncompressedSizeInBytes(Slice serializedPage)
    {
        return serializedPage.getInt(SERIALIZED_PAGE_UNCOMPRESSED_SIZE_OFFSET);
    }

    /**
     * Creates the AES-GCM cipher for pages. On Linux ARM it is, where available, the cipher of the Amazon Corretto Crypto Provider,
     * because the cipher of the JDK decrypts slowly there. The provider is not registered with the JDK, so only
     * page encryption uses it, and its native library loads only when the first encrypted page serde is created.
     */
    static Cipher createPageCipher()
            throws GeneralSecurityException
    {
        Optional<Provider> provider = PageCipherProviderHolder.PROVIDER;
        if (provider.isPresent()) {
            return Cipher.getInstance(SERIALIZED_PAGE_CIPHER_NAME, provider.get());
        }
        return Cipher.getInstance(SERIALIZED_PAGE_CIPHER_NAME);
    }

    private static final class PageCipherProviderHolder
    {
        private static final Optional<Provider> PROVIDER = choosePageCipherProvider();

        private static Optional<Provider> choosePageCipherProvider()
        {
            // the native library in the server is built only for Linux on ARM
            if (!"Linux".equals(OS_NAME.value()) || !"aarch64".equals(OS_ARCH.value())) {
                log.info("Page encryption uses the AES-GCM cipher of the JDK");
                return Optional.empty();
            }
            String jdkProviderName;
            try {
                jdkProviderName = Cipher.getInstance(SERIALIZED_PAGE_CIPHER_NAME).getProvider().getName();
            }
            catch (GeneralSecurityException | RuntimeException e) {
                // creating the page cipher reports the failure of the JDK cipher
                return Optional.empty();
            }
            // respect a FIPS or other provider configured for the JDK
            if (!"SunJCE".equals(jdkProviderName)) {
                log.info("Page encryption uses the AES-GCM cipher of %s, the provider configured for the JDK", jdkProviderName);
                return Optional.empty();
            }
            try {
                AmazonCorrettoCryptoProvider nativeProvider = AmazonCorrettoCryptoProvider.INSTANCE;
                if (nativeProvider.getLoadingError() != null) {
                    log.warn(nativeProvider.getLoadingError(), "Page encryption uses the AES-GCM cipher of the JDK, because the native library of the Amazon Corretto Crypto Provider failed to load");
                    return Optional.empty();
                }
                // creating a cipher fails if the self-tests of the provider fail
                Cipher.getInstance(SERIALIZED_PAGE_CIPHER_NAME, nativeProvider);
                log.info("Page encryption uses the native AES-GCM cipher of %s", nativeProvider.getName());
                return Optional.of(nativeProvider);
            }
            catch (GeneralSecurityException | RuntimeException | LinkageError e) {
                log.warn(e, "Page encryption uses the AES-GCM cipher of the JDK, because the native cipher of the Amazon Corretto Crypto Provider failed");
                return Optional.empty();
            }
        }
    }

    /**
     * Binds an encrypted chunk to the row count of its page and to its place in the page, so chunks cannot be
     * reordered, dropped or appended, and the last chunk also binds the uncompressed size of the page.
     * It does not bind the page to its stream: under one key, a page from another stream, partition or task of the query (exchange)
     * or of the spiller (spill) still authenticates, and dropping, duplicating or reordering whole pages is not detected.
     */
    static void updateEncryptedChunkAssociatedData(Cipher cipher, Slice associatedData, int positionCount, int chunkIndex, boolean lastChunk, int uncompressedSize)
    {
        associatedData.setInt(0, positionCount);
        associatedData.setInt(Integer.BYTES, chunkIndex);
        associatedData.setInt(Integer.BYTES * 2, lastChunk ? uncompressedSize : 0);
        associatedData.setInt(Integer.BYTES * 3, lastChunk ? 1 : 0);
        cipher.updateAAD(associatedData.byteArray(), associatedData.byteArrayOffset(), associatedData.length());
    }

    private static class PageReader
            extends AbstractIterator<Page>
    {
        private final PageDeserializer deserializer;
        private final InputStream inputStream;
        private final byte[] headerBuffer = new byte[SERIALIZED_PAGE_HEADER_SIZE];
        private final Slice headerSlice = Slices.wrappedBuffer(headerBuffer);

        PageReader(PageDeserializer deserializer, InputStream inputStream)
        {
            this.deserializer = requireNonNull(deserializer, "deserializer is null");
            this.inputStream = requireNonNull(inputStream, "inputStream is null");
        }

        @Override
        protected Page computeNext()
        {
            try {
                int read = inputStream.readNBytes(headerBuffer, 0, headerBuffer.length);
                if (read <= 0) {
                    return endOfData();
                }
                if (read != headerBuffer.length) {
                    throw new EOFException();
                }

                return deserializer.deserialize(readSerializedPage(headerSlice, inputStream));
            }
            catch (IOException e) {
                throw new UncheckedIOException(e);
            }
        }
    }

    public static Iterator<Slice> readSerializedPages(InputStream inputStream)
    {
        return new SerializedPageReader(inputStream);
    }

    private static class SerializedPageReader
            extends AbstractIterator<Slice>
    {
        private final InputStream inputStream;
        private final byte[] headerBuffer = new byte[SERIALIZED_PAGE_HEADER_SIZE];
        private final Slice headerSlice = Slices.wrappedBuffer(headerBuffer);

        SerializedPageReader(InputStream input)
        {
            this.inputStream = requireNonNull(input, "inputStream is null");
        }

        @Override
        protected Slice computeNext()
        {
            try {
                int read = inputStream.readNBytes(headerBuffer, 0, headerBuffer.length);
                if (read <= 0) {
                    return endOfData();
                }
                if (read != headerBuffer.length) {
                    throw new EOFException();
                }

                return readSerializedPage(headerSlice, inputStream);
            }
            catch (IOException e) {
                throw new UncheckedIOException(e);
            }
        }
    }

    public static Slice readSerializedPage(Slice headerSlice, InputStream inputStream)
            throws IOException
    {
        checkArgument(headerSlice.length() == SERIALIZED_PAGE_HEADER_SIZE, "headerSlice length should equal to %s", SERIALIZED_PAGE_HEADER_SIZE);

        int compressedSize = headerSlice.getIntUnchecked(SERIALIZED_PAGE_COMPRESSED_SIZE_OFFSET);
        byte[] outputBuffer = new byte[SERIALIZED_PAGE_HEADER_SIZE + compressedSize];
        headerSlice.getBytes(0, outputBuffer, 0, SERIALIZED_PAGE_HEADER_SIZE);
        int bytes = inputStream.readNBytes(outputBuffer, SERIALIZED_PAGE_HEADER_SIZE, compressedSize);
        verify(bytes == compressedSize, "expected to read %s bytes, but read %s", compressedSize, bytes);
        return Slices.wrappedBuffer(outputBuffer);
    }
}
