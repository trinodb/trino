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

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ListMultimap;
import com.google.common.collect.MultimapBuilder;
import com.oracle.bmc.http.client.ClientProperty;
import com.oracle.bmc.http.client.HttpClient;
import com.oracle.bmc.http.client.HttpClientBuilder;
import com.oracle.bmc.http.client.RequestInterceptor;
import io.airlift.http.client.HttpClientConfig;
import io.airlift.http.client.jetty.JettyHttpClient;
import io.airlift.units.Duration;
import org.eclipse.jetty.util.ssl.SslContextFactory;

import javax.net.ssl.HostnameVerifier;
import javax.net.ssl.SSLContext;

import java.net.URI;
import java.util.Optional;
import java.util.OptionalInt;

import static com.oracle.bmc.http.client.StandardClientProperties.ASYNC_POOL_CORE_THREAD_TIMEOUT_ENABLED;
import static com.oracle.bmc.http.client.StandardClientProperties.ASYNC_POOL_SIZE;
import static com.oracle.bmc.http.client.StandardClientProperties.BUFFER_REQUEST;
import static com.oracle.bmc.http.client.StandardClientProperties.CONNECT_TIMEOUT;
import static com.oracle.bmc.http.client.StandardClientProperties.HOSTNAME_VERIFIER;
import static com.oracle.bmc.http.client.StandardClientProperties.READ_TIMEOUT;
import static com.oracle.bmc.http.client.StandardClientProperties.SSL_CONTEXT;
import static java.util.Objects.requireNonNull;
import static java.util.concurrent.TimeUnit.HOURS;
import static java.util.concurrent.TimeUnit.MILLISECONDS;

final class OciHttpClientBuilder
        implements HttpClientBuilder
{
    // Airlift waits for the response headers no longer than the client idle timeout, counted from the start of the upload
    private static final Duration RESPONSE_HEADERS_TIMEOUT = new Duration(1, HOURS);
    // Jetty cannot finish a connection without a connect timeout, and the operating system gives up on one long before this
    private static final Duration NO_CONNECT_TIMEOUT = new Duration(1, HOURS);

    private final OptionalInt maxConnections;
    private final ListMultimap<Integer, RequestInterceptor> interceptors = MultimapBuilder.treeKeys().arrayListValues().build();
    private URI baseUri;
    private Optional<Duration> connectTimeout = Optional.empty();
    private Optional<Duration> readTimeout = Optional.empty();
    private Optional<SSLContext> sslContext = Optional.empty();
    private Optional<HostnameVerifier> hostnameVerifier = Optional.empty();

    public OciHttpClientBuilder(OptionalInt maxConnections)
    {
        this.maxConnections = requireNonNull(maxConnections, "maxConnections is null");
    }

    @Override
    public HttpClientBuilder baseUri(URI uri)
    {
        this.baseUri = requireNonNull(uri, "uri is null");
        return this;
    }

    @Override
    public HttpClientBuilder baseUri(String uri)
    {
        return baseUri(URI.create(uri));
    }

    @Override
    public <T> HttpClientBuilder property(ClientProperty<T> key, T value)
    {
        if (key == CONNECT_TIMEOUT) {
            connectTimeout = Optional.of(new Duration(((java.time.Duration) value).toMillis(), MILLISECONDS));
        }
        else if (key == READ_TIMEOUT) {
            readTimeout = Optional.of(new Duration(((java.time.Duration) value).toMillis(), MILLISECONDS));
        }
        else if (key == SSL_CONTEXT) {
            sslContext = Optional.of((SSLContext) value);
        }
        else if (key == HOSTNAME_VERIFIER) {
            hostnameVerifier = Optional.of((HostnameVerifier) value);
        }
        else if (key != BUFFER_REQUEST && key != ASYNC_POOL_SIZE && key != ASYNC_POOL_CORE_THREAD_TIMEOUT_ENABLED) {
            throw new IllegalArgumentException("Unknown or unsupported HTTP client property " + key);
        }
        return this;
    }

    @Override
    public HttpClientBuilder registerRequestInterceptor(int priority, RequestInterceptor interceptor)
    {
        interceptors.put(priority, interceptor);
        return this;
    }

    @Override
    public HttpClient build()
    {
        HttpClientConfig config = new HttpClientConfig();
        connectTimeout.map(timeout -> timeout.isZero() ? NO_CONNECT_TIMEOUT : timeout).ifPresent(config::setConnectTimeout);
        Duration idleTimeout = readTimeout.orElse(config.getIdleTimeout());
        if (maxConnections.isPresent()) {
            config.setMaxConnectionsPerServer(maxConnections.orElseThrow())
                    .setIdleTimeout(RESPONSE_HEADERS_TIMEOUT)
                    .setRequestTimeout(Duration.ZERO);
        }
        else if (idleTimeout.isZero()) {
            // zero is no idle timeout to Jetty, but no wait for the response headers to Airlift
            config.setIdleTimeout(RESPONSE_HEADERS_TIMEOUT);
        }
        else {
            config.setIdleTimeout(idleTimeout);
        }
        Optional<SSLContext> sslContext = this.sslContext;
        Optional<HostnameVerifier> hostnameVerifier = this.hostnameVerifier;
        return new OciHttpClient(
                baseUri,
                ImmutableList.copyOf(interceptors.values()),
                idleTimeout,
                () -> new JettyHttpClient("oci", config, ImmutableList.of(), Optional.empty(), sslContextFactory(sslContext, hostnameVerifier)),
                maxConnections.isEmpty());
    }

    private static Optional<SslContextFactory.Client> sslContextFactory(Optional<SSLContext> sslContext, Optional<HostnameVerifier> hostnameVerifier)
    {
        if (sslContext.isEmpty() && hostnameVerifier.isEmpty()) {
            return Optional.empty();
        }
        SslContextFactory.Client sslContextFactory = new SslContextFactory.Client();
        sslContext.ifPresent(sslContextFactory::setSslContext);
        hostnameVerifier.ifPresent(verifier -> {
            sslContextFactory.setEndpointIdentificationAlgorithm(null);
            sslContextFactory.setHostnameVerifier(verifier);
        });
        return Optional.of(sslContextFactory);
    }
}
