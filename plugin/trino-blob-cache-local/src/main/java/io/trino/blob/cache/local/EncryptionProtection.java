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
package io.trino.blob.cache.local;

import com.google.common.hash.HashCode;
import com.google.common.primitives.Bytes;
import com.google.errorprone.annotations.ThreadSafe;

import javax.crypto.AEADBadTagException;
import javax.crypto.Cipher;
import javax.crypto.KDF;
import javax.crypto.KeyGenerator;
import javax.crypto.SecretKey;
import javax.crypto.spec.GCMParameterSpec;
import javax.crypto.spec.HKDFParameterSpec;

import java.nio.ByteBuffer;
import java.security.GeneralSecurityException;
import java.security.NoSuchAlgorithmException;
import java.security.SecureRandom;
import java.util.Arrays;
import java.util.HexFormat;

import static java.nio.charset.StandardCharsets.UTF_8;
import static java.util.Objects.requireNonNull;

/**
 * Encrypts blocks with AES-256-GCM. The seal is the authentication tag and the salt of the page:
 * <pre>
 * byte[16] authentication tag
 * byte[16] random salt, the same in all blocks of the page
 * </pre>
 * AES-GCM is broken when a key is used twice with the same nonce, and the configured key is used again
 * after every restart. Therefore every write of a page has a key of its own, derived from the configured
 * key and a new random salt, and the nonce is the position of the block. Repeating the salt in every
 * block allows reading any block with a single request.
 */
@ThreadSafe
final class EncryptionProtection
        implements PageProtection
{
    static final int KEY_SIZE = 32;

    private static final int TAG_SIZE = 16;
    private static final int SALT_SIZE = 16;
    private static final int NONCE_SIZE = 12;
    private static final int KEY_ID_SIZE = 8;

    private final SecretKey masterKey;
    private final SecureRandom random = new SecureRandom();
    private final String fileSuffix;

    EncryptionProtection(SecretKey key)
    {
        requireNonNull(key, "key is null");
        try {
            this.masterKey = KDF.getInstance("HKDF-SHA256")
                    .deriveKey("HKDF-PRK", HKDFParameterSpec.ofExtract().addIKM(key).extractOnly());
            // Pages encrypted with another key are recognized by their name
            this.fileSuffix = "." + HexFormat.of().formatHex(deriveData("key id", new byte[0]), 0, KEY_ID_SIZE);
        }
        catch (GeneralSecurityException e) {
            throw new IllegalStateException("Failed to derive key", e);
        }
    }

    /**
     * Uses a random key that only exists in memory, so pages can not be read after a restart.
     */
    static EncryptionProtection withRandomKey()
    {
        try {
            KeyGenerator generator = KeyGenerator.getInstance("AES");
            generator.init(KEY_SIZE * Byte.SIZE);
            return new EncryptionProtection(generator.generateKey());
        }
        catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException("AES is not available", e);
        }
    }

    @Override
    public int sealSize()
    {
        return TAG_SIZE + SALT_SIZE;
    }

    @Override
    public String fileSuffix()
    {
        return fileSuffix;
    }

    @Override
    public HashCode protectHash(String purpose, HashCode hash)
    {
        try {
            return HashCode.fromBytes(deriveData(purpose, hash.asBytes()));
        }
        catch (GeneralSecurityException e) {
            throw new IllegalStateException("Failed to derive hash", e);
        }
    }

    @Override
    public BlockSealer sealer(PageId page)
    {
        byte[] salt = new byte[SALT_SIZE];
        random.nextBytes(salt);
        try {
            return new EncryptingSealer(salt, new BlockCipher(Cipher.ENCRYPT_MODE, page, salt));
        }
        catch (GeneralSecurityException e) {
            throw new IllegalStateException("Failed to initialize encryption", e);
        }
    }

    @Override
    public BlockOpener opener(PageId page)
    {
        return new DecryptingOpener(page);
    }

    private byte[] deriveData(String purpose, byte[] context)
            throws GeneralSecurityException
    {
        return KDF.getInstance("HKDF-SHA256").deriveData(derivation(purpose, context));
    }

    private HKDFParameterSpec derivation(String purpose, byte[] context)
    {
        // Terminated, so the input for one purpose is never the input for another
        byte[] info = Bytes.concat(purpose.getBytes(UTF_8), new byte[1], context);
        return HKDFParameterSpec.expandOnly(masterKey, info, KEY_SIZE);
    }

    private record EncryptingSealer(byte[] salt, BlockCipher cipher)
            implements BlockSealer
    {
        @Override
        public void seal(ByteBuffer blocks, int start, int block)
        {
            int contentSize = blocks.position() - start;
            blocks.get(start, cipher.input, 0, contentSize);
            try {
                int encryptedSize = cipher.process(block, contentSize);
                blocks.position(start)
                        .put(cipher.output, 0, encryptedSize)
                        .put(salt);
            }
            catch (GeneralSecurityException e) {
                throw new IllegalStateException("Failed to encrypt page", e);
            }
        }
    }

    private final class DecryptingOpener
            implements BlockOpener
    {
        private final PageId page;
        // Set by the first block
        private byte[] salt;
        private BlockCipher cipher;

        private DecryptingOpener(PageId page)
        {
            this.page = page;
        }

        @Override
        public void open(ByteBuffer blocks, int start, int size, int block)
                throws CorruptPageException
        {
            int encryptedSize = size - SALT_SIZE;
            byte[] blockSalt = new byte[SALT_SIZE];
            blocks.get(start + encryptedSize, blockSalt);
            try {
                if (cipher == null) {
                    cipher = new BlockCipher(Cipher.DECRYPT_MODE, page, blockSalt);
                    salt = blockSalt;
                }
                else if (!Arrays.equals(salt, blockSalt)) {
                    throw new CorruptPageException("Page file block is from another file");
                }
                blocks.get(start, cipher.input, 0, encryptedSize);
                int contentSize = cipher.process(block, encryptedSize);
                blocks.put(start, cipher.output, 0, contentSize);
            }
            catch (AEADBadTagException e) {
                throw new CorruptPageException("Page file block is invalid", e);
            }
            catch (GeneralSecurityException e) {
                throw new IllegalStateException("Failed to decrypt page", e);
            }
        }
    }

    /**
     * Encrypts or decrypts the blocks of a single page file.
     */
    private final class BlockCipher
    {
        private final int mode;
        private final PageId page;
        private final SecretKey key;
        private final Cipher cipher = Cipher.getInstance("AES/GCM/NoPadding");
        // Separate, as the cipher makes a copy when it has to work in place
        private final byte[] input = new byte[PageFile.BLOCK_SIZE];
        private final byte[] output = new byte[PageFile.BLOCK_SIZE];

        private BlockCipher(int mode, PageId page, byte[] salt)
                throws GeneralSecurityException
        {
            this.mode = mode;
            this.page = page;
            this.key = KDF.getInstance("HKDF-SHA256").deriveKey("AES", derivation("page", salt));
        }

        /**
         * Processes the data at the start of the input, and returns the size of the output.
         */
        private int process(int block, int size)
                throws GeneralSecurityException
        {
            byte[] nonce = ByteBuffer.allocate(NONCE_SIZE)
                    .putInt(NONCE_SIZE - Integer.BYTES, block)
                    .array();
            cipher.init(mode, key, new GCMParameterSpec(TAG_SIZE * Byte.SIZE, nonce));
            // The block can not be used in place of another one
            cipher.updateAAD(ByteBuffer.allocate(3 * Long.BYTES + 2 * Integer.BYTES)
                    .putLong(page.blobHigh())
                    .putLong(page.blobLow())
                    .putLong(page.index())
                    .putInt(block)
                    .putInt(PageFile.FORMAT_VERSION)
                    .array());
            return cipher.doFinal(input, 0, size, output, 0);
        }
    }
}
