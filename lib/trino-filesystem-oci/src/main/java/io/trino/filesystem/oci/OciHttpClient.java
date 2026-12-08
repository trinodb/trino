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
import com.oracle.bmc.http.client.HttpClient;
import com.oracle.bmc.http.client.HttpRequest;
import com.oracle.bmc.http.client.Method;
import com.oracle.bmc.http.client.RequestInterceptor;
import io.airlift.http.client.Request;
import io.airlift.http.client.jetty.JettyHttpClient;
import io.airlift.units.Duration;

import java.io.IOException;
import java.net.URI;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.TimeoutException;
import java.util.function.Supplier;

import static java.util.Objects.requireNonNull;

final class OciHttpClient
        implements HttpClient
{
    private final URI baseUri;
    private final List<RequestInterceptor> interceptors;
    private final Duration idleTimeout;
    private final Supplier<JettyHttpClient> clientFactory;
    private final Optional<JettyHttpClient> client;

    public OciHttpClient(URI baseUri, List<RequestInterceptor> interceptors, Duration idleTimeout, Supplier<JettyHttpClient> clientFactory, boolean clientPerRequest)
    {
        this.baseUri = requireNonNull(baseUri, "baseUri is null");
        this.interceptors = ImmutableList.copyOf(requireNonNull(interceptors, "interceptors is null"));
        this.idleTimeout = requireNonNull(idleTimeout, "idleTimeout is null");
        this.clientFactory = requireNonNull(clientFactory, "clientFactory is null");
        this.client = clientPerRequest ? Optional.empty() : Optional.of(clientFactory.get());
    }

    @Override
    public HttpRequest createRequest(Method method)
    {
        return new OciHttpRequest(this, method, baseUri);
    }

    @Override
    public void close()
    {
        client.ifPresent(JettyHttpClient::close);
    }

    @Override
    public boolean isProcessingException(Exception exception)
    {
        return exception instanceof IOException || exception instanceof TimeoutException;
    }

    List<RequestInterceptor> interceptors()
    {
        return interceptors;
    }

    Duration idleTimeout()
    {
        return idleTimeout;
    }

    OciHttpResponse execute(Request request)
            throws IOException
    {
        if (client.isPresent()) {
            return new OciHttpResponse(client.get().executeStreaming(request));
        }
        try (JettyHttpClient requestClient = clientFactory.get()) {
            OciHttpResponse response = new OciHttpResponse(requestClient.executeStreaming(request));
            response.bufferBody();
            return response;
        }
    }
}
