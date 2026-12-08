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

import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ImmutableSet;
import io.airlift.configuration.validation.FileExists;
import jakarta.validation.constraints.AssertTrue;
import jakarta.validation.constraints.NotNull;
import org.junit.jupiter.api.Test;

import java.util.UUID;

import static io.airlift.configuration.testing.ConfigAssertions.assertFullMapping;
import static io.airlift.configuration.testing.ConfigAssertions.assertRecordedDefaults;
import static io.airlift.configuration.testing.ConfigAssertions.recordDefaults;
import static io.airlift.testing.ValidationAssertions.assertFailsValidation;

final class TestOciApiKeyAuthConfig
{
    private static final String TENANCY_ID = "ocid1.tenancy.oc1..aaaaaaaatenancy";
    private static final String USER_ID = "ocid1.user.oc1..aaaaaaaauser";
    private static final String FINGERPRINT = "20:3b:97:13:55:1c:5b:0d:d3:37:d8:50:4e:c5:3a:34";

    @Test
    void testDefaults()
    {
        assertRecordedDefaults(recordDefaults(OciApiKeyAuthConfig.class)
                .setTenancyId(null)
                .setUserId(null)
                .setFingerprint(null)
                .setPrivateKey(null)
                .setPrivateKeyFile(null)
                .setPassphrase(null));
    }

    @Test
    void testExplicitPropertyMappings()
    {
        assertFullMapping(
                ImmutableMap.<String, String>builder()
                        .put("oci.api-key.tenancy-id", TENANCY_ID)
                        .put("oci.api-key.user-id", USER_ID)
                        .put("oci.api-key.fingerprint", FINGERPRINT)
                        .put("oci.api-key.private-key", "key")
                        .put("oci.api-key.passphrase", "passphrase")
                        .buildOrThrow(),
                new OciApiKeyAuthConfig()
                        .setTenancyId(TENANCY_ID)
                        .setUserId(USER_ID)
                        .setFingerprint(FINGERPRINT)
                        .setPrivateKey("key")
                        .setPassphrase("passphrase"),
                ImmutableSet.of("oci.api-key.private-key-file"));

        assertFullMapping(
                ImmutableMap.<String, String>builder()
                        .put("oci.api-key.tenancy-id", TENANCY_ID)
                        .put("oci.api-key.user-id", USER_ID)
                        .put("oci.api-key.fingerprint", FINGERPRINT)
                        .put("oci.api-key.private-key-file", "/dev/null")
                        .put("oci.api-key.passphrase", "passphrase")
                        .buildOrThrow(),
                new OciApiKeyAuthConfig()
                        .setTenancyId(TENANCY_ID)
                        .setUserId(USER_ID)
                        .setFingerprint(FINGERPRINT)
                        .setPrivateKeyFile("/dev/null")
                        .setPassphrase("passphrase"),
                ImmutableSet.of("oci.api-key.private-key"));
    }

    @Test
    void testValidation()
    {
        assertFailsValidation(
                new OciApiKeyAuthConfig()
                        .setTenancyId(TENANCY_ID)
                        .setUserId(USER_ID)
                        .setFingerprint(FINGERPRINT),
                "privateKeyValid",
                "Exactly one of oci.api-key.private-key and oci.api-key.private-key-file must be set",
                AssertTrue.class);

        assertFailsValidation(
                new OciApiKeyAuthConfig()
                        .setTenancyId(TENANCY_ID)
                        .setUserId(USER_ID)
                        .setFingerprint(FINGERPRINT)
                        .setPrivateKey("key")
                        .setPrivateKeyFile("/dev/null"),
                "privateKeyValid",
                "Exactly one of oci.api-key.private-key and oci.api-key.private-key-file must be set",
                AssertTrue.class);

        String missingFile = "/doesNotExist-" + UUID.randomUUID();
        assertFailsValidation(
                new OciApiKeyAuthConfig()
                        .setTenancyId(TENANCY_ID)
                        .setUserId(USER_ID)
                        .setFingerprint(FINGERPRINT)
                        .setPrivateKeyFile(missingFile),
                "privateKeyFile",
                "file does not exist: " + missingFile,
                FileExists.class);

        assertFailsValidation(
                new OciApiKeyAuthConfig()
                        .setUserId(USER_ID)
                        .setFingerprint(FINGERPRINT)
                        .setPrivateKey("key"),
                "tenancyId",
                "must not be null",
                NotNull.class);

        assertFailsValidation(
                new OciApiKeyAuthConfig()
                        .setTenancyId(TENANCY_ID)
                        .setFingerprint(FINGERPRINT)
                        .setPrivateKey("key"),
                "userId",
                "must not be null",
                NotNull.class);

        assertFailsValidation(
                new OciApiKeyAuthConfig()
                        .setTenancyId(TENANCY_ID)
                        .setUserId(USER_ID)
                        .setPrivateKey("key"),
                "fingerprint",
                "must not be null",
                NotNull.class);
    }
}
