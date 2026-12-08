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

import com.oracle.bmc.http.client.HttpRequest;
import com.oracle.bmc.http.client.HttpResponse;
import com.oracle.bmc.http.client.Method;
import com.oracle.bmc.http.client.RequestInterceptor;
import io.airlift.http.client.HeaderName;
import io.airlift.http.client.Request;

import java.io.IOException;
import java.io.InputStream;
import java.net.URI;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.Executor;

import static com.google.common.base.Strings.nullToEmpty;
import static com.google.common.io.ByteStreams.limit;
import static io.airlift.http.client.HeaderNames.CONTENT_LENGTH;
import static io.airlift.http.client.StaticBodyGenerator.createStaticBodyGenerator;
import static io.airlift.http.client.StreamingBodyGenerator.streamingBodyGenerator;
import static java.nio.charset.StandardCharsets.UTF_8;
import static java.util.Objects.requireNonNull;
import static java.util.concurrent.CompletableFuture.completedFuture;
import static java.util.concurrent.CompletableFuture.failedFuture;

final class OciHttpRequest
        implements HttpRequest
{
    private static final OciJsonSerializer SERIALIZER = new OciJsonSerializer();

    private final OciHttpClient client;
    private final Method method;
    private final URI baseUri;
    private final StringBuilder path;
    private final StringBuilder query;
    private final Map<String, List<String>> headers = new LinkedHashMap<>();
    private final Map<String, Object> attributes = new HashMap<>();
    private Object body;
    private long contentLength = -1;

    public OciHttpRequest(OciHttpClient client, Method method, URI baseUri)
    {
        this.client = requireNonNull(client, "client is null");
        this.method = requireNonNull(method, "method is null");
        this.baseUri = requireNonNull(baseUri, "baseUri is null");
        this.path = new StringBuilder(nullToEmpty(baseUri.getRawPath()));
        this.query = new StringBuilder(nullToEmpty(baseUri.getRawQuery()));
    }

    private OciHttpRequest(OciHttpRequest request)
    {
        client = request.client;
        method = request.method;
        baseUri = request.baseUri;
        path = new StringBuilder(request.path);
        query = new StringBuilder(request.query);
        request.headers.forEach((name, values) -> headers.put(name, new ArrayList<>(values)));
        attributes.putAll(request.attributes);
        body = request.body;
        contentLength = request.contentLength;
    }

    @Override
    public Method method()
    {
        return method;
    }

    @Override
    public HttpRequest body(Object body)
    {
        if (body == null) {
            this.body = "";
        }
        else if (body instanceof String || body instanceof InputStream) {
            this.body = body;
        }
        else {
            try {
                this.body = SERIALIZER.writeValueAsString(body);
            }
            catch (IOException e) {
                throw new IllegalArgumentException("Unable to process JSON body", e);
            }
        }
        return this;
    }

    @Override
    public HttpRequest body(InputStream body, long contentLength)
    {
        this.body = body;
        this.contentLength = contentLength;
        return this;
    }

    @Override
    public Object body()
    {
        return body;
    }

    @Override
    public HttpRequest appendPathPart(String encodedPathPart)
    {
        if (encodedPathPart.isEmpty()) {
            return this;
        }
        boolean pathEndsWithSlash = !path.isEmpty() && path.charAt(path.length() - 1) == '/';
        boolean partStartsWithSlash = encodedPathPart.charAt(0) == '/';
        if (pathEndsWithSlash && partStartsWithSlash) {
            path.append(encodedPathPart, 1, encodedPathPart.length());
        }
        else if (pathEndsWithSlash || partStartsWithSlash) {
            path.append(encodedPathPart);
        }
        else {
            path.append('/').append(encodedPathPart);
        }
        return this;
    }

    @Override
    public HttpRequest query(String name, String value)
    {
        if (!query.isEmpty()) {
            query.append('&');
        }
        query.append(name).append('=').append(value);
        return this;
    }

    @Override
    public URI uri()
    {
        StringBuilder uri = new StringBuilder()
                .append(baseUri.getScheme())
                .append("://")
                .append(baseUri.getRawAuthority())
                .append(path);
        if (!query.isEmpty()) {
            uri.append('?').append(query);
        }
        return URI.create(uri.toString());
    }

    @Override
    public HttpRequest header(String name, String value)
    {
        headers.computeIfAbsent(name, _ -> new ArrayList<>()).add(value);
        return this;
    }

    @Override
    public Map<String, List<String>> headers()
    {
        return headers;
    }

    @Override
    public Object attribute(String name)
    {
        return attributes.get(name);
    }

    @Override
    public HttpRequest removeAttribute(String name)
    {
        attributes.remove(name);
        return this;
    }

    @Override
    public HttpRequest attribute(String name, Object value)
    {
        attributes.put(name, value);
        return this;
    }

    @Override
    public HttpRequest offloadExecutor(Executor executor)
    {
        return this;
    }

    @Override
    public HttpRequest copy()
    {
        return new OciHttpRequest(this);
    }

    @Override
    public void discard() {}

    @Override
    public CompletionStage<HttpResponse> execute()
    {
        for (RequestInterceptor interceptor : client.interceptors()) {
            interceptor.intercept(this);
        }

        Request.Builder request = Request.builder()
                .setUri(uri())
                .setMethod(method.name())
                .setFollowRedirects(false)
                .setIdleTimeout(client.idleTimeout());
        headers.forEach((name, values) -> values.forEach(value -> request.addHeader(HeaderName.of(name), value)));
        DetachableInputStream detachableBody = null;
        if (body instanceof String string) {
            request.setBodyGenerator(createStaticBodyGenerator(string, UTF_8));
        }
        else if (body instanceof InputStream stream && contentLength >= 0) {
            detachableBody = new DetachableInputStream(stream);
            request.setHeader(CONTENT_LENGTH, String.valueOf(contentLength));
            // the limit ends the body without reading the detached stream, so a response to the whole body does not fail the request
            request.setBodyGenerator(streamingBodyGenerator(limit(detachableBody, contentLength)));
        }
        else if (body instanceof InputStream stream) {
            detachableBody = new DetachableInputStream(stream);
            request.setBodyGenerator(streamingBodyGenerator(detachableBody));
        }

        try {
            return completedFuture(client.execute(request.build()));
        }
        catch (IOException | RuntimeException e) {
            return failedFuture(e);
        }
        finally {
            if (detachableBody != null) {
                detachableBody.detach();
            }
        }
    }

    // Jetty sends the body on its own thread and does not stop when a response arrives early, while a retry reads the same stream
    private static final class DetachableInputStream
            extends InputStream
    {
        private final InputStream delegate;
        private boolean detached;

        DetachableInputStream(InputStream delegate)
        {
            this.delegate = requireNonNull(delegate, "delegate is null");
        }

        @Override
        public synchronized int read()
                throws IOException
        {
            checkAttached();
            return delegate.read();
        }

        @Override
        public synchronized int read(byte[] buffer, int offset, int length)
                throws IOException
        {
            checkAttached();
            return delegate.read(buffer, offset, length);
        }

        synchronized void detach()
        {
            detached = true;
        }

        private void checkAttached()
                throws IOException
        {
            if (detached) {
                throw new IOException("Request body is no longer available");
            }
        }
    }
}
