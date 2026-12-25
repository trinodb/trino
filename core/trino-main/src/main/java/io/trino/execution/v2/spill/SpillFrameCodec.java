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
package io.trino.execution.v2.spill;

import com.google.common.collect.AbstractIterator;
import com.google.common.collect.ImmutableList;
import io.airlift.slice.Slice;
import io.airlift.slice.Slices;
import io.trino.execution.buffer.PageDeserializer;
import io.trino.execution.buffer.PageSerializer;
import io.trino.spi.Page;
import io.trino.spi.TrinoException;
import jakarta.annotation.Nullable;

import javax.crypto.Cipher;
import javax.crypto.SecretKey;
import javax.crypto.spec.GCMParameterSpec;

import java.io.IOException;
import java.io.InputStream;
import java.io.UncheckedIOException;
import java.security.GeneralSecurityException;
import java.security.SecureRandom;
import java.util.List;

import static io.trino.execution.buffer.PagesSerdeUtil.createPageCipher;
import static io.trino.spi.StandardErrorCode.CORRUPT_PAGE;
import static io.trino.spi.StandardErrorCode.GENERIC_INTERNAL_ERROR;
import static java.lang.Math.addExact;
import static java.lang.Math.toIntExact;
import static java.nio.charset.StandardCharsets.UTF_8;
import static java.util.Objects.requireNonNull;
import static javax.crypto.Cipher.DECRYPT_MODE;
import static javax.crypto.Cipher.ENCRYPT_MODE;

/// Stores each serialized page of one run as an encrypted frame that can be
/// read on its own, so a range of the run needs none of the bytes before it. A
/// frame is
///
/// - a header: magic and version (4 bytes), ciphertext length (4), nonce (12)
/// - the ciphertext of the serialized page, which may be compressed
/// - a 16-byte AES-GCM tag
///
/// with integers little-endian. The tag also covers the header, the run id, and
/// the frame's offset in the run. The page serde can encrypt too, but it
/// authenticates each page on its own, so it accepts pages that were dropped,
/// duplicated, moved, or reordered. Here a frame that is out of place, or comes
/// from another run, does not decrypt. A reader also checks the length that a
/// frame claims against the run's largest frame before it allocates that much.
///
/// The nonce holds the frame's offset, which never repeats within a run, so
/// every run must have a key of its own.
final class SpillFrameCodec
{
    // "SPF", then the format version, from the highest byte down
    private static final int MAGIC_AND_VERSION = 0x53_50_46_01;

    private static final int LENGTH_OFFSET = Integer.BYTES;
    private static final int NONCE_OFFSET = LENGTH_OFFSET + Integer.BYTES;
    private static final int NONCE_BYTES = Integer.BYTES + Long.BYTES;
    private static final int HEADER_BYTES = NONCE_OFFSET + NONCE_BYTES;
    private static final int TAG_BYTES = 16;
    static final int FRAME_OVERHEAD_BYTES = HEADER_BYTES + TAG_BYTES;

    private static final SecureRandom RANDOM = new SecureRandom();

    private final String runId;
    private final SecretKey encryptionKey;

    /// The run id must be the one the run was written with, wherever the run is read.
    SpillFrameCodec(String runId, SecretKey encryptionKey)
    {
        this.runId = requireNonNull(runId, "runId is null");
        this.encryptionKey = requireNonNull(encryptionKey, "encryptionKey is null");
    }

    /// The length of the frame that stores a serialized page.
    static int frameLength(Slice serializedPage)
    {
        return addExact(serializedPage.length(), FRAME_OVERHEAD_BYTES);
    }

    /// Turns the serialized pages of one run into the bytes the run stores.
    @FunctionalInterface
    interface Framer
    {
        /// The stored form of a page, which starts `runOffset` bytes into the run.
        Slice frame(Slice serializedPage, long runOffset);
    }

    /// Frames for the run's single writer. The page may be in use elsewhere, so
    /// the frame gets an array of its own.
    Framer createFramer()
    {
        FrameCipher cipher = new FrameCipher();
        int runSalt = RANDOM.nextInt();
        return (serializedPage, runOffset) -> {
            byte[] frame = new byte[frameLength(serializedPage)];
            Slice header = Slices.wrappedBuffer(frame, 0, HEADER_BYTES);
            fillHeader(header, serializedPage.length(), runSalt, runOffset);
            try {
                cipher.start(ENCRYPT_MODE, header, runOffset).doFinal(serializedPage.byteArray(), serializedPage.byteArrayOffset(), serializedPage.length(), frame, HEADER_BYTES);
            }
            catch (GeneralSecurityException e) {
                throw new TrinoException(GENERIC_INTERNAL_ERROR, "Failed to encrypt spilled page", e);
            }
            return Slices.wrappedBuffer(frame);
        };
    }

    /// Frames for the run's single writer. The framer serializes each page itself
    /// and encrypts that serialized copy in place, so the page stays as it is.
    SpillPageFramer createPageFramer(PageSerializer serializer)
    {
        requireNonNull(serializer, "serializer is null");
        FrameCipher cipher = new FrameCipher();
        int runSalt = RANDOM.nextInt();
        return (page, runOffset) -> {
            // The serializer returns every page in an array it does not use again.
            Slice serializedPage = serializer.serialize(page);
            Slice header = Slices.allocate(HEADER_BYTES);
            fillHeader(header, serializedPage.length(), runSalt, runOffset);
            return encryptInPlace(cipher, header, serializedPage, runOffset);
        };
    }

    /// Overwrites `serializedPage` with its ciphertext, so its array must belong
    /// to the framer, and nothing else may read it.
    private static List<Slice> encryptInPlace(FrameCipher cipher, Slice header, Slice serializedPage, long runOffset)
    {
        byte[] array = serializedPage.byteArray();
        int offset = serializedPage.byteArrayOffset();
        try {
            Cipher started = cipher.start(ENCRYPT_MODE, header, runOffset);
            int encryptedBytes = started.update(array, offset, serializedPage.length(), array, offset);
            // Some ciphers hold back the last partial block, and return it with the tag.
            byte[] remainder = started.doFinal();
            return ImmutableList.of(header, serializedPage.slice(0, encryptedBytes), Slices.wrappedBuffer(remainder));
        }
        catch (GeneralSecurityException e) {
            throw new TrinoException(GENERIC_INTERNAL_ERROR, "Failed to encrypt spilled page", e);
        }
    }

    private static void fillHeader(Slice header, int length, int runSalt, long runOffset)
    {
        header.setInt(0, MAGIC_AND_VERSION);
        header.setInt(LENGTH_OFFSET, length);
        header.setInt(NONCE_OFFSET, runSalt);
        header.setLong(NONCE_OFFSET + Integer.BYTES, runOffset);
    }

    /// The pages of the frames in `[startOffset, endOffset)` of the run, whose
    /// bytes are the next ones in `input`. No frame of the run is larger than
    /// `maxFrameBytes`.
    PageReader readPages(InputStream input, long startOffset, long endOffset, int maxFrameBytes, PageDeserializer deserializer)
    {
        return new PageReader(input, startOffset, endOffset, maxFrameBytes, deserializer);
    }

    /// The serialized pages of `frames`, which start at `startOffset` of the run.
    /// Each gets an array of its own size, so holding one page keeps nothing else.
    List<Slice> readSerializedPages(byte[] frames, long startOffset, int maxFrameBytes)
    {
        ImmutableList.Builder<Slice> pages = ImmutableList.builder();
        FrameDecoder decoder = new FrameDecoder(startOffset, startOffset + frames.length, maxFrameBytes);
        while (decoder.hasNext()) {
            int position = toIntExact(decoder.offset - startOffset);
            Slice header = Slices.wrappedBuffer(frames, position, HEADER_BYTES);
            int length = decoder.payloadLength(header);
            byte[] page = new byte[length];
            decoder.decrypt(header, frames, position + HEADER_BYTES, length, page);
            pages.add(Slices.wrappedBuffer(page));
            decoder.advance(length);
        }
        return pages.build();
    }

    final class PageReader
            extends AbstractIterator<Page>
    {
        private final InputStream input;
        private final PageDeserializer deserializer;
        private final FrameDecoder decoder;
        private final Slice header = Slices.allocate(HEADER_BYTES);

        private PageReader(InputStream input, long startOffset, long endOffset, int maxFrameBytes, PageDeserializer deserializer)
        {
            this.input = requireNonNull(input, "input is null");
            this.deserializer = requireNonNull(deserializer, "deserializer is null");
            this.decoder = new FrameDecoder(startOffset, endOffset, maxFrameBytes);
        }

        /// Where the next page starts in the run, also after it failed to decode.
        long offset()
        {
            return decoder.offset;
        }

        @Override
        protected Page computeNext()
        {
            if (!decoder.hasNext()) {
                return endOfData();
            }
            readFully(header.byteArray());
            int length = decoder.payloadLength(header);
            byte[] payload = new byte[length + TAG_BYTES];
            readFully(payload);
            decoder.decrypt(header, payload, 0, length, payload);
            Page page = deserializer.deserialize(Slices.wrappedBuffer(payload, 0, length));
            decoder.advance(length);
            return page;
        }

        private void readFully(byte[] bytes)
        {
            int read;
            try {
                read = input.readNBytes(bytes, 0, bytes.length);
            }
            catch (IOException e) {
                throw new UncheckedIOException(e);
            }
            if (read != bytes.length) {
                throw decoder.corruptFrame("the data ends inside the frame", null);
            }
        }
    }

    /// Checks and decrypts the frames of a range one by one, wherever their bytes are.
    private final class FrameDecoder
    {
        private final FrameCipher cipher = new FrameCipher();
        private final long endOffset;
        private final int maxFrameBytes;
        // Where the next frame starts in the run.
        private long offset;

        private FrameDecoder(long startOffset, long endOffset, int maxFrameBytes)
        {
            this.offset = startOffset;
            this.endOffset = endOffset;
            this.maxFrameBytes = maxFrameBytes;
        }

        private boolean hasNext()
        {
            if (offset == endOffset) {
                return false;
            }
            if (endOffset - offset < FRAME_OVERHEAD_BYTES) {
                throw corruptFrame("the range ends inside the frame", null);
            }
            return true;
        }

        private int payloadLength(Slice header)
        {
            if (header.getInt(0) != MAGIC_AND_VERSION) {
                throw corruptFrame("no frame starts here", null);
            }
            // The tag has not vouched for the length yet, so check it before anyone allocates that much.
            int length = header.getInt(LENGTH_OFFSET);
            if (length < 0 || length > endOffset - offset - FRAME_OVERHEAD_BYTES) {
                throw corruptFrame("the frame does not fit in the range", null);
            }
            // The range can be the whole run, so a corrupt length that fits it can still take gigabytes.
            if (length > maxFrameBytes - FRAME_OVERHEAD_BYTES) {
                throw corruptFrame("the frame is longer than any in the run", null);
            }
            return length;
        }

        /// Decrypts to the start of `output`, which may be `bytes`. The tag follows the ciphertext.
        private void decrypt(Slice header, byte[] bytes, int position, int length, byte[] output)
        {
            try {
                cipher.start(DECRYPT_MODE, header, offset).doFinal(bytes, position, length + TAG_BYTES, output, 0);
            }
            catch (GeneralSecurityException e) {
                throw corruptFrame("the frame was altered or belongs elsewhere", e);
            }
        }

        private void advance(int length)
        {
            offset += FRAME_OVERHEAD_BYTES + length;
        }

        private TrinoException corruptFrame(String reason, @Nullable Throwable cause)
        {
            return new TrinoException(CORRUPT_PAGE, "Corrupt spill data in run %s at offset %s: %s".formatted(runId, offset, reason), cause);
        }
    }

    /// Binds each frame to the run id, the frame's offset, and its header.
    private final class FrameCipher
    {
        private final Cipher cipher;
        private final Slice additionalData;
        private final int runIdBytes;

        private FrameCipher()
        {
            try {
                cipher = createPageCipher();
            }
            catch (GeneralSecurityException e) {
                throw new TrinoException(GENERIC_INTERNAL_ERROR, "Failed to create spill cipher", e);
            }
            byte[] runIdUtf8 = runId.getBytes(UTF_8);
            runIdBytes = runIdUtf8.length;
            additionalData = Slices.allocate(runIdBytes + Long.BYTES + HEADER_BYTES);
            additionalData.setBytes(0, runIdUtf8);
        }

        private Cipher start(int mode, Slice header, long runOffset)
                throws GeneralSecurityException
        {
            cipher.init(mode, encryptionKey, new GCMParameterSpec(TAG_BYTES * Byte.SIZE, header.byteArray(), header.byteArrayOffset() + NONCE_OFFSET, NONCE_BYTES));
            additionalData.setLong(runIdBytes, runOffset);
            additionalData.setBytes(runIdBytes + Long.BYTES, header);
            cipher.updateAAD(additionalData.byteArray());
            return cipher;
        }
    }
}
