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
package io.trino.plugin.exchange.filesystem.azure;

import com.azure.core.http.HttpHeaders;
import com.azure.core.http.HttpRequest;
import com.azure.core.http.HttpResponse;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

import java.nio.ByteBuffer;
import java.nio.charset.Charset;

class StatusOnlyResponse
        extends HttpResponse
{
    private final int statusCode;

    StatusOnlyResponse(HttpRequest request, int statusCode)
    {
        super(request);
        this.statusCode = statusCode;
    }

    @Override
    public int getStatusCode()
    {
        return statusCode;
    }

    @Override
    @Deprecated
    public String getHeaderValue(String name)
    {
        return null;
    }

    @Override
    public HttpHeaders getHeaders()
    {
        return new HttpHeaders();
    }

    @Override
    public Flux<ByteBuffer> getBody()
    {
        return Flux.empty();
    }

    @Override
    public Mono<byte[]> getBodyAsByteArray()
    {
        return Mono.empty();
    }

    @Override
    public Mono<String> getBodyAsString()
    {
        return Mono.empty();
    }

    @Override
    public Mono<String> getBodyAsString(Charset charset)
    {
        return Mono.empty();
    }
}
