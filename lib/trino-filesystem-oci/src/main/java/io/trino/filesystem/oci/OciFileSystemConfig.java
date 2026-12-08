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
import io.airlift.units.DataSize;
import io.airlift.units.Duration;
import io.airlift.units.MaxDataSize;
import io.airlift.units.MinDataSize;
import io.airlift.units.MinDuration;
import jakarta.validation.constraints.AssertTrue;
import jakarta.validation.constraints.Min;
import jakarta.validation.constraints.NotNull;
import jakarta.validation.constraints.Pattern;

import java.util.Optional;

import static io.airlift.units.DataSize.Unit.MEGABYTE;
import static java.util.concurrent.TimeUnit.SECONDS;

public class OciFileSystemConfig
{
    public enum AuthType
    {
        API_KEY,
        WORKLOAD_IDENTITY,
        INSTANCE_PRINCIPAL,
    }

    private AuthType authType;
    private String namespace;
    private String region;
    private String endpoint;
    private DataSize streamingPartSize = DataSize.of(32, MEGABYTE);
    private int maxConnections = 500;
    private Duration connectTimeout = new Duration(10, SECONDS);
    private Duration readTimeout = new Duration(60, SECONDS);

    @NotNull
    public AuthType getAuthType()
    {
        return authType;
    }

    @Config("oci.auth-type")
    @ConfigDescription("Authentication type for OCI Object Storage")
    public OciFileSystemConfig setAuthType(AuthType authType)
    {
        this.authType = authType;
        return this;
    }

    public Optional<@Pattern(regexp = "[a-z0-9-]+") String> getNamespace()
    {
        return Optional.ofNullable(namespace);
    }

    @Config("oci.namespace")
    @ConfigDescription("Object Storage namespace for locations that do not include one")
    public OciFileSystemConfig setNamespace(String namespace)
    {
        this.namespace = namespace;
        return this;
    }

    public Optional<String> getRegion()
    {
        return Optional.ofNullable(region);
    }

    @Config("oci.region")
    @ConfigDescription("OCI region identifier")
    public OciFileSystemConfig setRegion(String region)
    {
        this.region = region;
        return this;
    }

    public Optional<String> getEndpoint()
    {
        return Optional.ofNullable(endpoint);
    }

    @Config("oci.endpoint")
    @ConfigDescription("Endpoint to use for OCI Object Storage requests")
    public OciFileSystemConfig setEndpoint(String endpoint)
    {
        this.endpoint = endpoint;
        return this;
    }

    @NotNull
    @MinDataSize("5MB")
    @MaxDataSize("256MB")
    public DataSize getStreamingPartSize()
    {
        return streamingPartSize;
    }

    @Config("oci.streaming.part-size")
    @ConfigDescription("Part size for OCI streaming upload")
    public OciFileSystemConfig setStreamingPartSize(DataSize streamingPartSize)
    {
        this.streamingPartSize = streamingPartSize;
        return this;
    }

    @Min(1)
    public int getMaxConnections()
    {
        return maxConnections;
    }

    @Config("oci.max-connections")
    @ConfigDescription("Maximum number of connections to OCI Object Storage")
    public OciFileSystemConfig setMaxConnections(int maxConnections)
    {
        this.maxConnections = maxConnections;
        return this;
    }

    @NotNull
    @MinDuration("1ms")
    public Duration getConnectTimeout()
    {
        return connectTimeout;
    }

    @Config("oci.connect-timeout")
    @ConfigDescription("Maximum time allowed for connection establishment")
    public OciFileSystemConfig setConnectTimeout(Duration connectTimeout)
    {
        this.connectTimeout = connectTimeout;
        return this;
    }

    @NotNull
    @MinDuration("1ms")
    public Duration getReadTimeout()
    {
        return readTimeout;
    }

    @Config("oci.read-timeout")
    @ConfigDescription("Maximum time allowed for socket reads before timing out")
    public OciFileSystemConfig setReadTimeout(Duration readTimeout)
    {
        this.readTimeout = readTimeout;
        return this;
    }

    @AssertTrue(message = "At most one of oci.region and oci.endpoint can be set")
    public boolean isRegionAndEndpointExclusive()
    {
        return region == null || endpoint == null;
    }

    @AssertTrue(message = "Either oci.region or oci.endpoint must be set when oci.auth-type is API_KEY")
    public boolean isApiKeyRegionValid()
    {
        return authType != AuthType.API_KEY || region != null || endpoint != null;
    }
}
