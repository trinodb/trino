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
import io.trino.execution.buffer.PagesSerdeFactory;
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
import java.util.Optional;

import static io.trino.execution.buffer.PagesSerdeUtil.createPageCipher;
import static io.trino.spi.StandardErrorCode.CORRUPT_PAGE;
import static io.trino.spi.StandardErrorCode.GENERIC_INTERNAL_ERROR;
import static java.nio.charset.StandardCharsets.UTF_8;
import static java.util.Objects.requireNonNull;
import static javax.crypto.Cipher.DECRYPT_MODE;
import static javax.crypto.Cipher.ENCRYPT_MODE;

/// Stores each page of one run as an encrypted frame that can be read on its
/// own, so a range of the run needs none of the bytes before it. A frame is
///
/// - a header: magic and version (4 bytes), ciphertext length (4), nonce (12)
/// - the ciphertext of the serialized, compressed page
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
    private static final int FRAME_OVERHEAD_BYTES = HEADER_BYTES + TAG_BYTES;

    private static final SecureRandom RANDOM = new SecureRandom();

    private final PagesSerdeFactory serdeFactory;
    private final String runId;
    private final SecretKey encryptionKey;

    /// `serdeFactory` compresses the pages. The run id must be the one the run
    /// was written with, wherever the run is read.
    SpillFrameCodec(PagesSerdeFactory serdeFactory, String runId, SecretKey encryptionKey)
    {
        this.serdeFactory = requireNonNull(serdeFactory, "serdeFactory is null");
        this.runId = requireNonNull(runId, "runId is null");
        this.encryptionKey = requireNonNull(encryptionKey, "encryptionKey is null");
    }

    /// Frames for the run's single writer. The framer serializes each page itself
    /// and encrypts that serialized copy in place, so the page stays as it is.
    SpillPageFramer createPageFramer()
    {
        PageSerializer serializer = serdeFactory.createSerializer(Optional.empty());
        FrameCipher cipher = new FrameCipher();
        int runSalt = RANDOM.nextInt();
        return (page, runOffset) -> {
            // The serializer returns every page in an array it does not use again.
            Slice serializedPage = serializer.serialize(page);
            Slice header = Slices.allocate(HEADER_BYTES);
            header.setInt(0, MAGIC_AND_VERSION);
            header.setInt(LENGTH_OFFSET, serializedPage.length());
            header.setInt(NONCE_OFFSET, runSalt);
            header.setLong(NONCE_OFFSET + Integer.BYTES, runOffset);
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

    /// The pages of the frames in `[startOffset, endOffset)` of the run, whose
    /// bytes are the next ones in `input`. No frame of the run is larger than
    /// `maxFrameBytes`.
    FrameReader readPages(InputStream input, long startOffset, long endOffset, int maxFrameBytes)
    {
        return new FrameReader(input, startOffset, endOffset, maxFrameBytes);
    }

    final class FrameReader
            extends AbstractIterator<Page>
    {
        private final InputStream input;
        private final long endOffset;
        private final int maxFrameBytes;
        private final PageDeserializer deserializer = serdeFactory.createDeserializer(Optional.empty());
        private final FrameCipher cipher = new FrameCipher();
        private final Slice header = Slices.allocate(HEADER_BYTES);
        private long offset;

        private FrameReader(InputStream input, long startOffset, long endOffset, int maxFrameBytes)
        {
            this.input = requireNonNull(input, "input is null");
            this.offset = startOffset;
            this.endOffset = endOffset;
            this.maxFrameBytes = maxFrameBytes;
        }

        /// Where the next page starts in the run, also after it failed to decode.
        long offset()
        {
            return offset;
        }

        @Override
        protected Page computeNext()
        {
            if (offset == endOffset) {
                return endOfData();
            }
            long maxLength = endOffset - offset - FRAME_OVERHEAD_BYTES;
            if (maxLength < 0) {
                throw corruptFrame("the range ends inside the frame", null);
            }
            readFully(header.byteArray());
            if (header.getInt(0) != MAGIC_AND_VERSION) {
                throw corruptFrame("no frame starts here", null);
            }
            // The tag has not vouched for the length yet, so check it before allocating that much.
            int length = header.getInt(LENGTH_OFFSET);
            if (length < 0 || length > maxLength) {
                throw corruptFrame("the frame does not fit in the range", null);
            }
            // The range can be the whole run, so a corrupt length that fits it can still take gigabytes.
            if (length > maxFrameBytes - FRAME_OVERHEAD_BYTES) {
                throw corruptFrame("the frame is longer than any in the run", null);
            }
            byte[] payload = new byte[length + TAG_BYTES];
            readFully(payload);
            try {
                cipher.start(DECRYPT_MODE, header, offset).doFinal(payload, 0, payload.length, payload, 0);
            }
            catch (GeneralSecurityException e) {
                throw corruptFrame("the frame was altered or belongs elsewhere", e);
            }
            Page page = deserializer.deserialize(Slices.wrappedBuffer(payload, 0, length));
            offset += FRAME_OVERHEAD_BYTES + length;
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
                throw corruptFrame("the data ends inside the frame", null);
            }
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
