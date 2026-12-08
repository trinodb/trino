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

import com.google.inject.Inject;
import com.oracle.bmc.auth.AbstractAuthenticationDetailsProvider;
import com.oracle.bmc.auth.SimpleAuthenticationDetailsProvider;
import com.oracle.bmc.auth.SimplePrivateKeySupplier;
import com.oracle.bmc.auth.StringPrivateKeySupplier;

import java.io.InputStream;
import java.util.Optional;
import java.util.function.Supplier;

public class OciApiKeyAuth
        implements OciAuth
{
    private final String tenancyId;
    private final String userId;
    private final String fingerprint;
    private final Supplier<InputStream> privateKeySupplier;
    private final Optional<String> passphrase;

    @Inject
    public OciApiKeyAuth(OciApiKeyAuthConfig config)
    {
        tenancyId = config.getTenancyId();
        userId = config.getUserId();
        fingerprint = config.getFingerprint();
        Optional<String> privateKey = config.getPrivateKey();
        if (privateKey.isPresent()) {
            privateKeySupplier = new StringPrivateKeySupplier(privateKey.get());
        }
        else {
            privateKeySupplier = new SimplePrivateKeySupplier(config.getPrivateKeyFile().orElseThrow());
        }
        passphrase = config.getPassphrase();
    }

    @Override
    public AbstractAuthenticationDetailsProvider createAuthenticationDetailsProvider()
    {
        return SimpleAuthenticationDetailsProvider.builder()
                .tenantId(tenancyId)
                .userId(userId)
                .fingerprint(fingerprint)
                .privateKeySupplier(privateKeySupplier)
                .passphraseCharacters(passphrase.map(String::toCharArray).orElse(null))
                .build();
    }
}
