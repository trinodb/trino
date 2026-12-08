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
package io.trino.filesystem.oci;

import com.oracle.bmc.auth.AuthenticationDetailsProvider;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.io.InputStream;
import java.nio.file.Files;
import java.nio.file.Path;

import static io.trino.filesystem.oci.TestingOciApiKey.randomApiKeyAuthConfig;
import static java.nio.charset.StandardCharsets.UTF_8;
import static org.assertj.core.api.Assertions.assertThat;

final class TestOciApiKeyAuth
{
    @Test
    void testPrivateKey()
            throws IOException
    {
        OciApiKeyAuthConfig config = randomApiKeyAuthConfig();

        AuthenticationDetailsProvider provider = createProvider(config);
        assertThat(provider.getTenantId()).isEqualTo(config.getTenancyId());
        assertThat(provider.getUserId()).isEqualTo(config.getUserId());
        assertThat(provider.getFingerprint()).isEqualTo(config.getFingerprint());
        assertThat(readPrivateKey(provider)).isEqualTo(config.getPrivateKey().orElseThrow());
    }

    @Test
    void testPrivateKeyFile(@TempDir Path directory)
            throws IOException
    {
        OciApiKeyAuthConfig config = randomApiKeyAuthConfig();
        String privateKey = config.getPrivateKey().orElseThrow();
        Path privateKeyFile = directory.resolve("private-key.pem");
        Files.writeString(privateKeyFile, privateKey);
        config.setPrivateKey(null)
                .setPrivateKeyFile(privateKeyFile.toString());

        AuthenticationDetailsProvider provider = createProvider(config);
        assertThat(provider.getTenantId()).isEqualTo(config.getTenancyId());
        assertThat(provider.getUserId()).isEqualTo(config.getUserId());
        assertThat(provider.getFingerprint()).isEqualTo(config.getFingerprint());
        assertThat(readPrivateKey(provider)).isEqualTo(privateKey);
    }

    @Test
    void testPassphrase()
    {
        OciApiKeyAuthConfig config = randomApiKeyAuthConfig().setPassphrase("passphrase");

        assertThat(createProvider(config).getPassphraseCharacters()).containsExactly("passphrase".toCharArray());
    }

    private static AuthenticationDetailsProvider createProvider(OciApiKeyAuthConfig config)
    {
        return (AuthenticationDetailsProvider) new OciApiKeyAuth(config).createAuthenticationDetailsProvider();
    }

    private static String readPrivateKey(AuthenticationDetailsProvider provider)
            throws IOException
    {
        try (InputStream privateKey = provider.getPrivateKey()) {
            return new String(privateKey.readAllBytes(), UTF_8);
        }
    }
}
