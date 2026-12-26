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
package io.trino.filesystem.azure;

import com.azure.core.credential.TokenCredential;
import com.azure.identity.DefaultAzureCredentialBuilder;
import com.azure.storage.blob.BlobContainerClientBuilder;
import com.azure.storage.file.datalake.DataLakeServiceClientBuilder;
import com.google.common.annotations.VisibleForTesting;
import com.google.inject.Inject;

import static java.util.Objects.requireNonNull;

public final class AzureAuthDefault
        implements AzureAuth
{
    private final TokenCredential credential;

    @Inject
    public AzureAuthDefault(AzureAuthManagedIdentityConfig config)
    {
        this(createCredential(config));
    }

    @VisibleForTesting
    AzureAuthDefault(TokenCredential credential)
    {
        this.credential = requireNonNull(credential, "credential is null");
    }

    private static TokenCredential createCredential(AzureAuthManagedIdentityConfig config)
    {
        DefaultAzureCredentialBuilder builder = new DefaultAzureCredentialBuilder();
        config.getClientId().ifPresent(builder::managedIdentityClientId);
        config.getResourceId().ifPresent(builder::managedIdentityResourceId);
        return builder.build();
    }

    @Override
    public void setAuth(String storageAccount, BlobContainerClientBuilder builder)
    {
        builder.credential(credential);
    }

    @Override
    public void setAuth(String storageAccount, DataLakeServiceClientBuilder builder)
    {
        builder.credential(credential);
    }
}
