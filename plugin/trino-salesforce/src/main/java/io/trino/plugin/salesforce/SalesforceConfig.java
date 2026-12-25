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
package io.trino.plugin.salesforce;

import io.airlift.configuration.Config;
import io.airlift.configuration.ConfigDescription;
import io.airlift.configuration.ConfigSecuritySensitive;
import io.airlift.units.Duration;
import io.airlift.units.MinDuration;
import jakarta.validation.constraints.AssertTrue;
import jakarta.validation.constraints.DecimalMax;
import jakarta.validation.constraints.DecimalMin;
import jakarta.validation.constraints.Max;
import jakarta.validation.constraints.Min;
import jakarta.validation.constraints.NotNull;
import jakarta.validation.constraints.Pattern;

import java.io.File;
import java.net.URI;
import java.util.Optional;

import static java.util.concurrent.TimeUnit.MINUTES;
import static java.util.concurrent.TimeUnit.SECONDS;

public class SalesforceConfig
{
    public enum AuthType
    {
        /// OAuth 2.0 client credentials flow
        OAUTH2,
        /// OAuth 2.0 JWT bearer flow
        JWT,
        /// A fixed access token, which is not renewed
        ACCESS_TOKEN,
    }

    public enum QueryMode
    {
        AUTO,
        REST,
        BULK,
    }

    private URI instanceUrl;
    private String apiVersion = "62.0";
    private AuthType authType = AuthType.OAUTH2;
    private Optional<String> clientId = Optional.empty();
    private Optional<String> clientSecret = Optional.empty();
    private Optional<String> accessToken = Optional.empty();
    private Optional<URI> tokenUrl = Optional.empty();
    private Optional<String> jwtUsername = Optional.empty();
    private Optional<File> jwtPrivateKeyFile = Optional.empty();
    private String jwtAudience = "https://login.salesforce.com";
    private QueryMode queryMode = QueryMode.AUTO;
    private Duration queryTimeout = new Duration(30, MINUTES);
    private int maxRetries = 3;
    private Duration retryBackoff = new Duration(1, SECONDS);
    private double apiUsageThreshold = 1.0;
    private Duration metadataCacheTtl = new Duration(10, MINUTES);
    private long metadataCacheMaximumSize = 10_000;
    private int restBatchSize = 2000;
    private long bulkRowThreshold = 100_000;
    private Duration bulkPollInterval = new Duration(2, SECONDS);
    private int bulkResultsPageSize = 10_000;
    private boolean groupByPushdownEnabled;

    @NotNull
    public URI getInstanceUrl()
    {
        return instanceUrl;
    }

    @Config("salesforce.instance-url")
    @ConfigDescription("My Domain URL of the Salesforce organization, such as https://example.my.salesforce.com")
    public SalesforceConfig setInstanceUrl(URI instanceUrl)
    {
        this.instanceUrl = instanceUrl;
        return this;
    }

    @NotNull
    @Pattern(regexp = "[1-9][0-9]{1,2}\\.0", message = "must be a Salesforce API version such as 62.0")
    public String getApiVersion()
    {
        return apiVersion;
    }

    @Config("salesforce.api-version")
    @ConfigDescription("Salesforce REST API version")
    public SalesforceConfig setApiVersion(String apiVersion)
    {
        this.apiVersion = apiVersion;
        return this;
    }

    @NotNull
    public AuthType getAuthType()
    {
        return authType;
    }

    @Config("salesforce.auth-type")
    @ConfigDescription("Authentication type: OAUTH2 (client credentials), JWT (JWT bearer) or ACCESS_TOKEN")
    public SalesforceConfig setAuthType(AuthType authType)
    {
        this.authType = authType;
        return this;
    }

    public Optional<String> getClientId()
    {
        return clientId;
    }

    @Config("salesforce.client-id")
    @ConfigDescription("Consumer key of the external client app or connected app")
    public SalesforceConfig setClientId(String clientId)
    {
        this.clientId = Optional.ofNullable(clientId);
        return this;
    }

    public Optional<String> getClientSecret()
    {
        return clientSecret;
    }

    @Config("salesforce.client-secret")
    @ConfigDescription("Consumer secret of the external client app or connected app")
    @ConfigSecuritySensitive
    public SalesforceConfig setClientSecret(String clientSecret)
    {
        this.clientSecret = Optional.ofNullable(clientSecret);
        return this;
    }

    public Optional<String> getAccessToken()
    {
        return accessToken;
    }

    @Config("salesforce.access-token")
    @ConfigDescription("Access token used when the authentication type is ACCESS_TOKEN")
    @ConfigSecuritySensitive
    public SalesforceConfig setAccessToken(String accessToken)
    {
        this.accessToken = Optional.ofNullable(accessToken);
        return this;
    }

    public Optional<URI> getTokenUrl()
    {
        return tokenUrl;
    }

    @Config("salesforce.oauth.token-url")
    @ConfigDescription("OAuth token endpoint. Defaults to /services/oauth2/token of the instance URL")
    public SalesforceConfig setTokenUrl(URI tokenUrl)
    {
        this.tokenUrl = Optional.ofNullable(tokenUrl);
        return this;
    }

    public Optional<String> getJwtUsername()
    {
        return jwtUsername;
    }

    @Config("salesforce.jwt.username")
    @ConfigDescription("Salesforce user the JWT bearer flow requests a token for")
    public SalesforceConfig setJwtUsername(String jwtUsername)
    {
        this.jwtUsername = Optional.ofNullable(jwtUsername);
        return this;
    }

    public Optional<File> getJwtPrivateKeyFile()
    {
        return jwtPrivateKeyFile;
    }

    @Config("salesforce.jwt.private-key-file")
    @ConfigDescription("PEM file with the PKCS #8 RSA private key that signs the JWT")
    public SalesforceConfig setJwtPrivateKeyFile(File jwtPrivateKeyFile)
    {
        this.jwtPrivateKeyFile = Optional.ofNullable(jwtPrivateKeyFile);
        return this;
    }

    @NotNull
    public String getJwtAudience()
    {
        return jwtAudience;
    }

    @Config("salesforce.jwt.audience")
    @ConfigDescription("Audience of the JWT: https://login.salesforce.com for production, https://test.salesforce.com for a sandbox")
    public SalesforceConfig setJwtAudience(String jwtAudience)
    {
        this.jwtAudience = jwtAudience;
        return this;
    }

    @NotNull
    public QueryMode getQueryMode()
    {
        return queryMode;
    }

    @Config("salesforce.query-mode")
    @ConfigDescription("API that reads records: REST, BULK (Bulk API 2.0 where the query allows it) or AUTO")
    public SalesforceConfig setQueryMode(QueryMode queryMode)
    {
        this.queryMode = queryMode;
        return this;
    }

    @NotNull
    @MinDuration("1s")
    public Duration getQueryTimeout()
    {
        return queryTimeout;
    }

    @Config("salesforce.query-timeout")
    @ConfigDescription("Maximum time a table scan can take, including the wait for a Bulk API job")
    public SalesforceConfig setQueryTimeout(Duration queryTimeout)
    {
        this.queryTimeout = queryTimeout;
        return this;
    }

    @Min(0)
    @Max(10)
    public int getMaxRetries()
    {
        return maxRetries;
    }

    @Config("salesforce.max-retries")
    @ConfigDescription("Number of times a failed read request is retried")
    public SalesforceConfig setMaxRetries(int maxRetries)
    {
        this.maxRetries = maxRetries;
        return this;
    }

    @NotNull
    @MinDuration("1ms")
    public Duration getRetryBackoff()
    {
        return retryBackoff;
    }

    @Config("salesforce.retry-backoff")
    @ConfigDescription("Wait before the first retry. Doubles with each further retry")
    public SalesforceConfig setRetryBackoff(Duration retryBackoff)
    {
        this.retryBackoff = retryBackoff;
        return this;
    }

    @DecimalMin("0.01")
    @DecimalMax("1.0")
    public double getApiUsageThreshold()
    {
        return apiUsageThreshold;
    }

    @Config("salesforce.api-usage-threshold")
    @ConfigDescription("Fraction of the daily API request allocation of the organization above which new table scans are refused")
    public SalesforceConfig setApiUsageThreshold(double apiUsageThreshold)
    {
        this.apiUsageThreshold = apiUsageThreshold;
        return this;
    }

    @NotNull
    @MinDuration("0s")
    public Duration getMetadataCacheTtl()
    {
        return metadataCacheTtl;
    }

    @Config("salesforce.metadata.cache-ttl")
    @ConfigDescription("Time the object list and object descriptions are cached. 0s disables the cache")
    public SalesforceConfig setMetadataCacheTtl(Duration metadataCacheTtl)
    {
        this.metadataCacheTtl = metadataCacheTtl;
        return this;
    }

    @Min(1)
    public long getMetadataCacheMaximumSize()
    {
        return metadataCacheMaximumSize;
    }

    @Config("salesforce.metadata.cache-maximum-size")
    @ConfigDescription("Maximum number of cached object descriptions")
    public SalesforceConfig setMetadataCacheMaximumSize(long metadataCacheMaximumSize)
    {
        this.metadataCacheMaximumSize = metadataCacheMaximumSize;
        return this;
    }

    @Min(200)
    @Max(2000)
    public int getRestBatchSize()
    {
        return restBatchSize;
    }

    @Config("salesforce.rest.batch-size")
    @ConfigDescription("Number of records requested per REST query response")
    public SalesforceConfig setRestBatchSize(int restBatchSize)
    {
        this.restBatchSize = restBatchSize;
        return this;
    }

    @Min(0)
    public long getBulkRowThreshold()
    {
        return bulkRowThreshold;
    }

    @Config("salesforce.bulk.row-threshold")
    @ConfigDescription("Number of matching records above which the AUTO query mode uses the Bulk API")
    public SalesforceConfig setBulkRowThreshold(long bulkRowThreshold)
    {
        this.bulkRowThreshold = bulkRowThreshold;
        return this;
    }

    @NotNull
    @MinDuration("100ms")
    public Duration getBulkPollInterval()
    {
        return bulkPollInterval;
    }

    @Config("salesforce.bulk.poll-interval")
    @ConfigDescription("Interval between status checks of a Bulk API query job")
    public SalesforceConfig setBulkPollInterval(Duration bulkPollInterval)
    {
        this.bulkPollInterval = bulkPollInterval;
        return this;
    }

    @Min(1000)
    @Max(1_000_000)
    public int getBulkResultsPageSize()
    {
        return bulkResultsPageSize;
    }

    @Config("salesforce.bulk.results-page-size")
    @ConfigDescription("Number of records requested per Bulk API result page")
    public SalesforceConfig setBulkResultsPageSize(int bulkResultsPageSize)
    {
        this.bulkResultsPageSize = bulkResultsPageSize;
        return this;
    }

    public boolean isGroupByPushdownEnabled()
    {
        return groupByPushdownEnabled;
    }

    @Config("salesforce.group-by-pushdown.enabled")
    @ConfigDescription("Push down aggregations with GROUP BY. Salesforce fails such a query when it produces more than 2000 groups")
    public SalesforceConfig setGroupByPushdownEnabled(boolean groupByPushdownEnabled)
    {
        this.groupByPushdownEnabled = groupByPushdownEnabled;
        return this;
    }

    @AssertTrue(message = "salesforce.instance-url and salesforce.oauth.token-url must use https")
    public boolean isEndpointsSecure()
    {
        return (instanceUrl == null || isSecure(instanceUrl)) && tokenUrl.map(SalesforceConfig::isSecure).orElse(true);
    }

    @AssertTrue(message = "salesforce.client-id and salesforce.client-secret are required when salesforce.auth-type is OAUTH2")
    public boolean isClientCredentialsValid()
    {
        return authType != AuthType.OAUTH2 || (clientId.isPresent() && clientSecret.isPresent());
    }

    @AssertTrue(message = "salesforce.client-id, salesforce.jwt.username and salesforce.jwt.private-key-file are required when salesforce.auth-type is JWT")
    public boolean isJwtValid()
    {
        return authType != AuthType.JWT || (clientId.isPresent() && jwtUsername.isPresent() && jwtPrivateKeyFile.isPresent());
    }

    @AssertTrue(message = "salesforce.access-token is required when salesforce.auth-type is ACCESS_TOKEN")
    public boolean isAccessTokenValid()
    {
        return authType != AuthType.ACCESS_TOKEN || accessToken.isPresent();
    }

    /// Plain HTTP is accepted for a loopback address only, which a test server uses
    private static boolean isSecure(URI uri)
    {
        if ("https".equalsIgnoreCase(uri.getScheme())) {
            return uri.getHost() != null;
        }
        return "http".equalsIgnoreCase(uri.getScheme()) && ("localhost".equals(uri.getHost()) || "127.0.0.1".equals(uri.getHost()));
    }
}
