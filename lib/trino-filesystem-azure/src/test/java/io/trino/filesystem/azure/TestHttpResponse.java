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

import com.azure.core.http.HttpHeaders;
import com.azure.core.http.HttpRequest;
import com.azure.core.http.HttpResponse;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

import java.nio.ByteBuffer;
import java.nio.charset.Charset;

import static java.nio.charset.StandardCharsets.UTF_8;

final class TestHttpResponse
        extends HttpResponse
{
    private final int statusCode;
    private final HttpHeaders headers;
    private final byte[] body;

    TestHttpResponse(HttpRequest request, int statusCode, HttpHeaders headers)
    {
        this(request, statusCode, headers, "");
    }

    TestHttpResponse(HttpRequest request, int statusCode, HttpHeaders headers, String body)
    {
        super(request);
        this.statusCode = statusCode;
        this.headers = headers;
        this.body = body.getBytes(UTF_8);
    }

    @Override
    public int getStatusCode()
    {
        return statusCode;
    }

    @Override
    @SuppressWarnings("deprecation")
    public String getHeaderValue(String name)
    {
        return headers.getValue(name);
    }

    @Override
    public HttpHeaders getHeaders()
    {
        return headers;
    }

    @Override
    public Flux<ByteBuffer> getBody()
    {
        return body.length == 0 ? Flux.empty() : Flux.just(ByteBuffer.wrap(body));
    }

    @Override
    public Mono<byte[]> getBodyAsByteArray()
    {
        return Mono.just(body);
    }

    @Override
    public Mono<String> getBodyAsString()
    {
        return Mono.just(new String(body, UTF_8));
    }

    @Override
    public Mono<String> getBodyAsString(Charset charset)
    {
        return Mono.just(new String(body, charset));
    }
}
