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

import io.airlift.configuration.Config;
import io.airlift.configuration.ConfigDescription;
import io.airlift.configuration.ConfigSecuritySensitive;
import io.airlift.configuration.validation.FileExists;
import jakarta.validation.constraints.AssertTrue;
import jakarta.validation.constraints.NotNull;

import java.util.Optional;

public class OciApiKeyAuthConfig
{
    private String tenancyId;
    private String userId;
    private String fingerprint;
    private String privateKey;
    private String privateKeyFile;
    private String passphrase;

    @NotNull
    public String getTenancyId()
    {
        return tenancyId;
    }

    @Config("oci.api-key.tenancy-id")
    @ConfigDescription("OCID of the tenancy")
    public OciApiKeyAuthConfig setTenancyId(String tenancyId)
    {
        this.tenancyId = tenancyId;
        return this;
    }

    @NotNull
    public String getUserId()
    {
        return userId;
    }

    @Config("oci.api-key.user-id")
    @ConfigDescription("OCID of the user")
    public OciApiKeyAuthConfig setUserId(String userId)
    {
        this.userId = userId;
        return this;
    }

    @NotNull
    public String getFingerprint()
    {
        return fingerprint;
    }

    @Config("oci.api-key.fingerprint")
    @ConfigDescription("Fingerprint of the API signing key")
    public OciApiKeyAuthConfig setFingerprint(String fingerprint)
    {
        this.fingerprint = fingerprint;
        return this;
    }

    public Optional<String> getPrivateKey()
    {
        return Optional.ofNullable(privateKey);
    }

    @Config("oci.api-key.private-key")
    @ConfigDescription("API signing private key in PEM format")
    @ConfigSecuritySensitive
    public OciApiKeyAuthConfig setPrivateKey(String privateKey)
    {
        this.privateKey = privateKey;
        return this;
    }

    public Optional<@FileExists String> getPrivateKeyFile()
    {
        return Optional.ofNullable(privateKeyFile);
    }

    @Config("oci.api-key.private-key-file")
    @ConfigDescription("Path to the API signing private key in PEM format")
    public OciApiKeyAuthConfig setPrivateKeyFile(String privateKeyFile)
    {
        this.privateKeyFile = privateKeyFile;
        return this;
    }

    public Optional<String> getPassphrase()
    {
        return Optional.ofNullable(passphrase);
    }

    @Config("oci.api-key.passphrase")
    @ConfigDescription("Passphrase of the API signing private key")
    @ConfigSecuritySensitive
    public OciApiKeyAuthConfig setPassphrase(String passphrase)
    {
        this.passphrase = passphrase;
        return this;
    }

    @AssertTrue(message = "Exactly one of oci.api-key.private-key and oci.api-key.private-key-file must be set")
    public boolean isPrivateKeyValid()
    {
        return (privateKey != null) ^ (privateKeyFile != null);
    }
}
