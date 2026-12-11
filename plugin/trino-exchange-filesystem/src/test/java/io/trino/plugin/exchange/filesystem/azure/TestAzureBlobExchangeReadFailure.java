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
import com.azure.core.http.HttpHeaderName;
import com.azure.core.http.HttpHeaders;
import com.azure.core.http.HttpRequest;
import com.azure.core.http.HttpResponse;
import com.azure.storage.blob.BlobServiceAsyncClient;
import com.azure.storage.blob.BlobServiceClientBuilder;
import com.azure.storage.blob.models.BlobStorageException;
import com.google.common.collect.ImmutableList;
import io.airlift.slice.DynamicSliceOutput;
import io.airlift.slice.Slice;
import io.airlift.slice.Slices;
import io.trino.plugin.exchange.filesystem.ExchangeSourceFile;
import io.trino.plugin.exchange.filesystem.MetricsBuilder;
import io.trino.plugin.exchange.filesystem.azure.AzureBlobFileSystemExchangeStorage.AzureExchangeStorageReader;
import io.trino.spi.exchange.ExchangeId;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

import java.io.IOException;
import java.net.URI;
import java.nio.ByteBuffer;
import java.nio.charset.Charset;
import java.nio.file.NoSuchFileException;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.CompletionException;
import java.util.concurrent.ExecutionException;

import static com.azure.core.http.HttpHeaderName.CONTENT_LENGTH;
import static com.azure.core.http.HttpHeaderName.CONTENT_RANGE;
import static io.trino.plugin.exchange.filesystem.azure.AzureBlobFileSystemExchangeStorage.toReadFailure;
import static java.net.HttpURLConnection.HTTP_PARTIAL;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

public class TestAzureBlobExchangeReadFailure
{
    private static final URI FILE = URI.create("abfs://container@account.dfs.core.windows.net/exchange/file");
    private static final URI FIRST_FILE = URI.create("abfs://container@account.dfs.core.windows.net/exchange/0_0.data");
    private static final URI LAST_FILE = URI.create("abfs://container@account.dfs.core.windows.net/exchange/1_0.data");
    private static final ExchangeId EXCHANGE_ID = new ExchangeId("exchange");

    private static final int BLOCK_SIZE = 4;
    private static final int MAX_PAGE_SIZE = 12;

    @Test
    public void testReaderMissingLastFileOfBufferFill()
    {
        // Both files fit into a single buffer fill, which consumes all source files before the requests complete
        try (AzureExchangeStorageReader reader = createReader(LAST_FILE, 404)) {
            // Azure client completes requests asynchronously
            assertThat(reader.isBlocked())
                    .failsWithin(Duration.ofSeconds(10))
                    .withThrowableOfType(ExecutionException.class);
            assertThatThrownBy(reader::read)
                    .isInstanceOf(NoSuchFileException.class)
                    .hasMessage(LAST_FILE.toString());
        }
    }

    @Test
    public void testReaderMissingEarlierFileOfBufferFill()
    {
        try (AzureExchangeStorageReader reader = createReader(FIRST_FILE, 404)) {
            // Azure client completes requests asynchronously
            assertThat(reader.isBlocked())
                    .failsWithin(Duration.ofSeconds(10))
                    .withThrowableOfType(ExecutionException.class);
            assertThatThrownBy(reader::read)
                    .isInstanceOf(NoSuchFileException.class)
                    .hasMessage(FIRST_FILE.toString());
        }
    }

    @Test
    public void testReaderOtherFailureStaysGeneric()
    {
        try (AzureExchangeStorageReader reader = createReader(LAST_FILE, 403)) {
            // Azure client completes requests asynchronously
            assertThat(reader.isBlocked())
                    .failsWithin(Duration.ofSeconds(10))
                    .withThrowableOfType(ExecutionException.class);
            assertThatThrownBy(reader::read)
                    .isExactlyInstanceOf(IOException.class)
                    .hasRootCauseInstanceOf(BlobStorageException.class);
        }
    }

    @Test
    public void testMissingBlob()
    {
        assertThat(toReadFailure(blobStorageException(404), FILE))
                .isInstanceOf(NoSuchFileException.class)
                .hasMessage(FILE.toString());
    }

    @Test
    public void testNestedCauseIsInspected()
    {
        RuntimeException failure = new CompletionException(blobStorageException(404));
        assertThat(toReadFailure(failure, FILE))
                .isInstanceOf(NoSuchFileException.class)
                .hasCause(failure);
    }

    @Test
    public void testOtherFailureStaysGeneric()
    {
        RuntimeException failure = blobStorageException(503);
        assertThat(toReadFailure(failure, FILE))
                .isExactlyInstanceOf(IOException.class)
                .hasCause(failure);
    }

    @ParameterizedTest
    @ValueSource(ints = {3, 5})
    public void testRejectsWrongRangeBodyLength(int bodyLength)
    {
        Slice data = serialize(Slices.EMPTY_SLICE, Slices.EMPTY_SLICE);
        BlobServiceAsyncClient client = blobServiceClient(request -> {
            Range range = Range.fromRequest(FILE, request);
            int length = range.start() == 0 ? bodyLength : BLOCK_SIZE;
            return Mono.just(new RangeResponse(request, range, data.length(), Slices.allocate(length)));
        });
        try (AzureExchangeStorageReader reader = new AzureExchangeStorageReader(client, ImmutableList.of(new ExchangeSourceFile(FILE, data.length(), EXCHANGE_ID, 0, 0)), new MetricsBuilder(), BLOCK_SIZE, MAX_PAGE_SIZE)) {
            assertThat(reader.isBlocked())
                    .failsWithin(Duration.ofSeconds(10))
                    .withThrowableOfType(ExecutionException.class);
            String message = bodyLength < BLOCK_SIZE ? "Incomplete Azure range response" : "Too many bytes in Azure range response";
            assertThatThrownBy(reader::read).isExactlyInstanceOf(IOException.class).hasRootCauseMessage(message);
        }
    }

    private static Slice serialize(Slice... pages)
    {
        DynamicSliceOutput output = new DynamicSliceOutput(64);
        for (Slice page : pages) {
            output.appendInt(page.length());
            output.appendBytes(page);
        }
        return output.slice();
    }

    private static BlobStorageException blobStorageException(int statusCode)
    {
        return new BlobStorageException("storage failure", new StatusOnlyResponse(null, statusCode), null);
    }

    private static AzureExchangeStorageReader createReader(URI failingFile, int statusCode)
    {
        List<ExchangeSourceFile> sourceFiles = ImmutableList.of(
                new ExchangeSourceFile(FIRST_FILE, 16, EXCHANGE_ID, 0, 0),
                new ExchangeSourceFile(LAST_FILE, 16, EXCHANGE_ID, 1, 0));
        return new AzureExchangeStorageReader(blobServiceClient(failingFile, statusCode), sourceFiles, new MetricsBuilder(), 1024, 1024);
    }

    /**
     * Fails requests for {@code failingFile} with {@code statusCode}, requests for other files never complete
     */
    private static BlobServiceAsyncClient blobServiceClient(URI failingFile, int statusCode)
    {
        // The client URL-encodes '/' in blob names, match on the file name only
        String failingFileName = failingFile.getPath().substring(failingFile.getPath().lastIndexOf('/') + 1);
        HttpClient httpClient = request -> {
            if (request.getUrl().getPath().endsWith(failingFileName)) {
                return Mono.just(new StatusOnlyResponse(request, statusCode));
            }
            return Mono.never();
        };
        return blobServiceClient(httpClient);
    }

    private static BlobServiceAsyncClient blobServiceClient(HttpClient httpClient)
    {
        return new BlobServiceClientBuilder()
                .endpoint("https://account.blob.core.windows.net")
                .httpClient(httpClient)
                .buildAsyncClient();
    }

    private record Range(URI file, int start, int end)
    {
        public static Range fromRequest(URI file, HttpRequest request)
        {
            String[] range = request.getHeaders().getValue(HttpHeaderName.fromString("x-ms-range")).substring("bytes=".length()).split("-");
            return new Range(file, Integer.parseInt(range[0]), Integer.parseInt(range[1]));
        }

        public int length()
        {
            return end - start + 1;
        }
    }

    private static class RangeResponse
            extends StatusOnlyResponse
    {
        private final Range range;
        private final int fileSize;
        private final Slice body;

        public RangeResponse(HttpRequest request, Range range, int fileSize, Slice body)
        {
            super(request, HTTP_PARTIAL);
            this.range = range;
            this.fileSize = fileSize;
            this.body = body;
        }

        @Override
        public HttpHeaders getHeaders()
        {
            return new HttpHeaders()
                    .set(CONTENT_LENGTH, Integer.toString(range.length()))
                    .set(CONTENT_RANGE, "bytes %s-%s/%s".formatted(range.start(), range.end(), fileSize));
        }

        @Override
        public Flux<ByteBuffer> getBody()
        {
            return Flux.just(body.toByteBuffer());
        }
    }

    private static class StatusOnlyResponse
            extends HttpResponse
    {
        private final int statusCode;

        public StatusOnlyResponse(HttpRequest request, int statusCode)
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
}
