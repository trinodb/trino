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
import com.oracle.bmc.http.client.HttpResponse;
import io.airlift.http.client.StreamingResponse;

import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.InterruptedIOException;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.CompletionStage;

import static com.google.common.collect.ImmutableSortedMap.toImmutableSortedMap;
import static com.google.common.io.ByteStreams.exhaust;
import static io.airlift.http.client.HeaderNames.CONTENT_LENGTH;
import static io.trino.filesystem.oci.OciExceptions.isInterrupt;
import static java.lang.String.CASE_INSENSITIVE_ORDER;
import static java.nio.charset.StandardCharsets.UTF_8;
import static java.util.concurrent.CompletableFuture.completedFuture;
import static java.util.concurrent.CompletableFuture.failedFuture;

final class OciHttpResponse
        implements HttpResponse
{
    private static final OciJsonSerializer SERIALIZER = new OciJsonSerializer();

    private final int status;
    private final Map<String, List<String>> headers;
    private final ResponseInputStream stream;
    private byte[] body;

    public OciHttpResponse(StreamingResponse response)
            throws IOException
    {
        status = response.getStatusCode();
        headers = response.getHeaders().asMap().entrySet().stream()
                .collect(toImmutableSortedMap(CASE_INSENSITIVE_ORDER, entry -> entry.getKey().toString(), entry -> ImmutableList.copyOf(entry.getValue())));
        stream = new ResponseInputStream(response);
    }

    @Override
    public int status()
    {
        return status;
    }

    @Override
    public Map<String, List<String>> headers()
    {
        return headers;
    }

    @Override
    public CompletionStage<InputStream> streamBody()
    {
        return completedFuture(body == null ? stream : new ByteArrayInputStream(body));
    }

    @Override
    public <T> CompletionStage<T> body(Class<T> type)
    {
        try {
            bufferBody();
            return completedFuture(body.length == 0 ? null : SERIALIZER.readValue(body, type));
        }
        catch (IOException e) {
            return failedFuture(e);
        }
    }

    @Override
    public <T> CompletionStage<List<T>> listBody(Class<T> type)
    {
        throw new UnsupportedOperationException();
    }

    @Override
    public CompletionStage<String> textBody()
    {
        try {
            bufferBody();
            return completedFuture(new String(body, UTF_8));
        }
        catch (IOException e) {
            return failedFuture(e);
        }
    }

    @Override
    public void close()
    {
        stream.close();
    }

    void bufferBody()
            throws IOException
    {
        if (body == null) {
            try (stream) {
                body = stream.readAllBytes();
            }
        }
    }

    private static final class ResponseInputStream
            extends InputStream
    {
        private static final int MAX_DRAIN_BYTES = 8 * 1024;

        private final StreamingResponse response;
        private final InputStream in;
        private boolean closed;

        private ResponseInputStream(StreamingResponse response)
                throws IOException
        {
            this.response = response;
            this.in = response.getInputStream();
        }

        @Override
        public int read()
                throws IOException
        {
            byte[] buffer = new byte[1];
            return read(buffer, 0, 1) == -1 ? -1 : buffer[0] & 0xFF;
        }

        @Override
        public int read(byte[] buffer, int offset, int length)
                throws IOException
        {
            // Jetty waits for more of the body even when no bytes are asked for
            if (length == 0) {
                return 0;
            }
            try {
                return in.read(buffer, offset, length);
            }
            catch (InterruptedIOException e) {
                // Jetty clears the interrupt status of the thread when it reports the interrupt
                if (isInterrupt(e)) {
                    Thread.currentThread().interrupt();
                }
                throw e;
            }
        }

        @Override
        public void close()
        {
            if (closed) {
                return;
            }
            closed = true;

            // Jetty returns the connection to the pool only once the body is read to the end
            try (response) {
                Optional<String> contentLength = response.getHeader(CONTENT_LENGTH);
                if (contentLength.isPresent() && Long.parseLong(contentLength.get()) - response.getBytesRead() <= MAX_DRAIN_BYTES) {
                    exhaust(this);
                }
            }
            catch (IOException _) {
                // closing the response drops the connection instead
            }
        }
    }
}
