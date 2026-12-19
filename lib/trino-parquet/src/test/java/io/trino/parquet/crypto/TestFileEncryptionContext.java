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
package io.trino.parquet.crypto;

import org.apache.parquet.format.AesGcmV1;
import org.junit.jupiter.api.Test;

import java.util.Optional;

import static com.google.common.primitives.Bytes.concat;
import static java.nio.charset.StandardCharsets.UTF_8;
import static org.assertj.core.api.Assertions.assertThat;

public final class TestFileEncryptionContext
{
    private static final byte[] FOOTER_KEY = "footKeyIs16Byte?".getBytes(UTF_8);
    private static final byte[] AAD_PREFIX = "table/data/file.parquet".getBytes(UTF_8);

    @Test
    void testAlgorithm()
    {
        FileEncryptionContext context = new FileEncryptionContext(new FileEncryptionProperties(FOOTER_KEY, AAD_PREFIX));

        assertThat(context.getFileCryptoMetaData().getEncryption_algorithm().isSetAES_GCM_V1()).isTrue();
    }

    @Test
    void testAadPrefixIsNotStored()
    {
        FileEncryptionContext context = new FileEncryptionContext(new FileEncryptionProperties(FOOTER_KEY, AAD_PREFIX));

        AesGcmV1 algorithm = context.getFileCryptoMetaData().getEncryption_algorithm().getAES_GCM_V1();
        assertThat(algorithm.isSupply_aad_prefix()).isTrue();
        assertThat(algorithm.isSetAad_prefix()).isFalse();
    }

    @Test
    void testFileAad()
    {
        FileEncryptionContext context = new FileEncryptionContext(new FileEncryptionProperties(FOOTER_KEY, AAD_PREFIX));

        byte[] aadFileUnique = context.getFileCryptoMetaData().getEncryption_algorithm().getAES_GCM_V1().getAad_file_unique();
        assertThat(context.getFileAad()).isEqualTo(concat(AAD_PREFIX, aadFileUnique));
    }

    @Test
    void testWithoutAadPrefix()
    {
        FileEncryptionContext context = new FileEncryptionContext(new FileEncryptionProperties(FOOTER_KEY));

        AesGcmV1 algorithm = context.getFileCryptoMetaData().getEncryption_algorithm().getAES_GCM_V1();
        assertThat(algorithm.isSupply_aad_prefix()).isFalse();
        assertThat(context.getFileAad()).isEqualTo(algorithm.getAad_file_unique());
    }

    @Test
    void testAadFileUniqueDiffersPerFile()
    {
        FileEncryptionProperties properties = new FileEncryptionProperties(FOOTER_KEY, AAD_PREFIX);

        assertThat(new FileEncryptionContext(properties).getFileAad())
                .isNotEqualTo(new FileEncryptionContext(properties).getFileAad());
    }

    @Test
    void testFooterKeyMetadata()
    {
        byte[] footerKeyMetadata = "footer-key-id".getBytes(UTF_8);

        assertThat(new FileEncryptionContext(new FileEncryptionProperties(FOOTER_KEY, AAD_PREFIX)).getFileCryptoMetaData().isSetKey_metadata()).isFalse();
        assertThat(new FileEncryptionContext(new FileEncryptionProperties(FOOTER_KEY, Optional.of(AAD_PREFIX), Optional.of(footerKeyMetadata))).getFileCryptoMetaData().getKey_metadata())
                .isEqualTo(footerKeyMetadata);
    }
}
