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
package io.trino.plugin.databricks;

import io.airlift.configuration.Config;
import io.airlift.configuration.ConfigDescription;
import io.airlift.configuration.ConfigSecuritySensitive;
import jakarta.validation.constraints.AssertTrue;
import jakarta.validation.constraints.NotNull;

import java.util.Optional;

public class DatabricksConfig
{
    private Optional<String> catalog = Optional.empty();
    private Optional<String> oauthClientId = Optional.empty();
    private Optional<String> oauthClientSecret = Optional.empty();

    @NotNull
    public Optional<String> getCatalog()
    {
        return catalog;
    }

    @Config("databricks.catalog")
    @ConfigDescription("Unity Catalog catalog exposed by this Trino catalog. Defaults to the default catalog of the SQL warehouse")
    public DatabricksConfig setCatalog(String catalog)
    {
        this.catalog = Optional.ofNullable(catalog);
        return this;
    }

    @NotNull
    public Optional<String> getOauthClientId()
    {
        return oauthClientId;
    }

    @Config("databricks.oauth.client-id")
    @ConfigDescription("Client ID of the service principal, for OAuth machine-to-machine authentication")
    public DatabricksConfig setOauthClientId(String oauthClientId)
    {
        this.oauthClientId = Optional.ofNullable(oauthClientId);
        return this;
    }

    @NotNull
    public Optional<String> getOauthClientSecret()
    {
        return oauthClientSecret;
    }

    @Config("databricks.oauth.client-secret")
    @ConfigDescription("OAuth secret of the service principal")
    @ConfigSecuritySensitive
    public DatabricksConfig setOauthClientSecret(String oauthClientSecret)
    {
        this.oauthClientSecret = Optional.ofNullable(oauthClientSecret);
        return this;
    }

    @AssertTrue(message = "databricks.oauth.client-id and databricks.oauth.client-secret must be set together")
    public boolean isOauthConfigurationValid()
    {
        return oauthClientId.isPresent() == oauthClientSecret.isPresent();
    }
}
