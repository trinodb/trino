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
import com.oracle.bmc.ClientConfiguration;
import com.oracle.bmc.http.client.HttpProvider;
import com.oracle.bmc.objectstorage.ObjectStorageClient;
import io.trino.spi.classloader.ThreadContextClassLoader;

import java.util.Optional;

import static com.google.common.base.Preconditions.checkState;
import static com.oracle.bmc.retrier.RetryConfiguration.SDK_DEFAULT_RETRY_CONFIGURATION;
import static com.oracle.bmc.util.CircuitBreakerUtils.getNoCircuitBreakerConfiguration;
import static java.lang.Math.toIntExact;
import static java.util.Objects.requireNonNull;

public class OciClientFactory
{
    private final int connectTimeoutMillis;
    private final int readTimeoutMillis;
    private final int maxConnections;
    private final Optional<String> region;
    private final Optional<String> endpoint;
    private final OciAuth auth;

    @Inject
    public OciClientFactory(OciFileSystemConfig config, OciAuth auth)
    {
        connectTimeoutMillis = toIntExact(config.getConnectTimeout().toMillis());
        readTimeoutMillis = toIntExact(config.getReadTimeout().toMillis());
        maxConnections = config.getMaxConnections();
        region = config.getRegion();
        endpoint = config.getEndpoint();
        this.auth = requireNonNull(auth, "auth is null");
    }

    public ObjectStorageClient create()
    {
        // the SDK finds its default provider through the context class loader and keeps the first one it finds
        try (var _ = new ThreadContextClassLoader(OciClientFactory.class.getClassLoader())) {
            HttpProvider provider = HttpProvider.getDefault();
            checkState(provider instanceof OciHttpProvider, "Unexpected OCI SDK HTTP provider: %s", provider.getClass().getName());
        }

        ClientConfiguration configuration = ClientConfiguration.builder()
                .connectionTimeoutMillis(connectTimeoutMillis)
                .readTimeoutMillis(readTimeoutMillis)
                .retryConfiguration(SDK_DEFAULT_RETRY_CONFIGURATION)
                .circuitBreakerConfiguration(getNoCircuitBreakerConfiguration())
                .build();

        ObjectStorageClient.Builder builder = ObjectStorageClient.builder()
                .configuration(configuration)
                .httpProvider(new OciHttpProvider(maxConnections))
                .isStreamWarningEnabled(false);
        if (endpoint.isPresent()) {
            builder.endpoint(endpoint.get());
        }
        else if (region.isPresent()) {
            builder.region(region.get());
        }
        return builder.build(auth.createAuthenticationDetailsProvider());
    }
}
