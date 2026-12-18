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

import com.azure.core.http.HttpClient;
import com.azure.core.http.HttpHeaders;
import com.azure.core.http.HttpRequest;
import com.azure.core.http.HttpResponse;
import com.azure.storage.blob.BlobServiceClientBuilder;
import com.azure.storage.common.StorageSharedKeyCredential;
import io.airlift.slice.Slices;
import io.trino.plugin.exchange.filesystem.ExchangeStorageWriter;
import org.junit.jupiter.api.Test;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

import java.nio.ByteBuffer;
import java.nio.charset.Charset;
import java.util.concurrent.atomic.AtomicInteger;

import static io.airlift.concurrent.MoreFutures.getFutureValue;
import static org.assertj.core.api.Assertions.assertThat;

class TestAzureBlobExchangeWriteReplay
{
    @Test
    void testCommitReplayedAfterAcceptedWrite()
    {
        AtomicInteger commits = new AtomicInteger();
        HttpClient httpClient = request -> {
            if (request.getUrl().getQuery().contains("comp=blocklist")) {
                // Azure accepted the first commit, but the response was lost before the SDK saw it.
                int status = 201;
                if (commits.incrementAndGet() == 1) {
                    status = 503;
                }
                else if ("*".equals(request.getHeaders().getValue("If-None-Match"))) {
                    status = 409;
                }
                return Mono.just(new Response(request, status));
            }
            return Mono.just(new Response(request, 201));
        };
        var client = new BlobServiceClientBuilder()
                .endpoint("https://account.blob.core.windows.net")
                .credential(new StorageSharedKeyCredential("account", "AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA="))
                .httpClient(httpClient)
                .buildAsyncClient()
                .getBlobContainerAsyncClient("container")
                .getBlobAsyncClient("exchange/file")
                .getBlockBlobAsyncClient();
        ExchangeStorageWriter writer = new AzureBlobFileSystemExchangeStorage.AzureExchangeStorageWriter(client, 2);

        getFutureValue(writer.write(Slices.utf8Slice("data")));
        getFutureValue(writer.finish());

        assertThat(commits).hasValue(2);
    }

    private static class Response
            extends HttpResponse
    {
        private final int status;

        Response(HttpRequest request, int status)
        {
            super(request);
            this.status = status;
        }

        @Override
        public int getStatusCode()
        {
            return status;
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
}
