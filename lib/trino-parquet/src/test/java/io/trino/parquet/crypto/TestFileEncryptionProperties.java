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

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import static java.nio.charset.StandardCharsets.UTF_8;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

public final class TestFileEncryptionProperties
{
    private static final byte[] FOOTER_KEY = "footKeyIs16Byte?".getBytes(UTF_8);
    private static final byte[] AAD_PREFIX = "table/data/file.parquet".getBytes(UTF_8);

    @ParameterizedTest
    @ValueSource(ints = {16, 24, 32})
    void testFooterKeyLength(int length)
    {
        byte[] footerKey = new byte[length];
        footerKey[0] = 1;

        assertThat(new FileEncryptionProperties(footerKey, AAD_PREFIX).footerKey()).isEqualTo(footerKey);
    }

    @Test
    void testInvalidFooterKeyLength()
    {
        assertThatThrownBy(() -> new FileEncryptionProperties("tooShortKey".getBytes(UTF_8), AAD_PREFIX))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("footerKey must be 16, 24 or 32 bytes: 11");
    }

    @Test
    void testAllZeroFooterKey()
    {
        assertThatThrownBy(() -> new FileEncryptionProperties(new byte[16], AAD_PREFIX))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("All key bytes are zero");
    }

    @Test
    void testEmptyAadPrefix()
    {
        assertThatThrownBy(() -> new FileEncryptionProperties(FOOTER_KEY, new byte[0]))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("aadPrefix is empty");
    }

    @Test
    void testCopiesArrays()
    {
        byte[] footerKey = FOOTER_KEY.clone();
        byte[] aadPrefix = AAD_PREFIX.clone();
        FileEncryptionProperties properties = new FileEncryptionProperties(footerKey, aadPrefix);

        footerKey[0]++;
        aadPrefix[0]++;

        assertThat(properties.footerKey()).isEqualTo(FOOTER_KEY);
        assertThat(properties.aadPrefix()).hasValue(AAD_PREFIX);
    }
}
