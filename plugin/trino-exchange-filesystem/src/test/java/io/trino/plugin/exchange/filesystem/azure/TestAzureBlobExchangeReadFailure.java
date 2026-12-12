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
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ImmutableMultiset;
import io.airlift.slice.DynamicSliceOutput;
import io.airlift.slice.Slice;
import io.airlift.slice.Slices;
import io.trino.plugin.base.metrics.LongCount;
import io.trino.plugin.exchange.filesystem.ExchangeSourceFile;
import io.trino.plugin.exchange.filesystem.MetricsBuilder;
import io.trino.plugin.exchange.filesystem.azure.AzureBlobFileSystemExchangeStorage.AzureExchangeStorageReader;
import io.trino.spi.exchange.ExchangeId;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import reactor.core.publisher.Sinks;

import java.io.IOException;
import java.net.URI;
import java.nio.ByteBuffer;
import java.nio.charset.Charset;
import java.nio.file.NoSuchFileException;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.CompletionException;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.LinkedBlockingQueue;

import static com.azure.core.http.HttpHeaderName.CONTENT_LENGTH;
import static com.azure.core.http.HttpHeaderName.CONTENT_RANGE;
import static io.airlift.slice.Slices.utf8Slice;
import static io.trino.plugin.exchange.filesystem.MetricsBuilder.SOURCE_FILES_PROCESSED;
import static io.trino.plugin.exchange.filesystem.azure.AzureBlobFileSystemExchangeStorage.toReadFailure;
import static java.net.HttpURLConnection.HTTP_NOT_FOUND;
import static java.net.HttpURLConnection.HTTP_PARTIAL;
import static java.util.concurrent.TimeUnit.SECONDS;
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
    private static final int BUFFER_SIZE = MAX_PAGE_SIZE + BLOCK_SIZE;

    @Test
    public void testReadAheadAcrossBufferBoundaries()
            throws Exception
    {
        Slice first = utf8Slice("abc");
        Slice second = utf8Slice("def");
        Slice splitHeader = utf8Slice("ghijklmn");
        Slice splitPayload = utf8Slice("opqrs");
        Slice last = Slices.EMPTY_SLICE;
        // A 16-byte buffer splits the third header, and the next buffer splits the fourth payload.
        ControlledDownloads downloads = new ControlledDownloads(first, second, splitHeader, splitPayload, last);
        try (AzureExchangeStorageReader reader = downloads.createReader()) {
            downloads.assertRequestedOffsets(0, 4, 8, 12);
            assertThat(reader.read()).isNull();
            downloads.completeBuffer(0);
            reader.isBlocked().get(10, SECONDS);
            assertThat(reader.read()).isEqualTo(first);

            downloads.assertRequestedOffsets(16, 20, 24, 28);
            assertThat(reader.isBlocked()).isDone();
            assertThat(reader.read()).isEqualTo(second);
            assertThat(reader.read()).isNull();
            assertThat(reader.read()).isNull();
            assertThat(reader.isBlocked().isDone()).isFalse();
            // Scheduling buffer 2 would reach EOF and increment this counter synchronously,
            // regardless of when Azure subscribes to the individual range requests.
            assertThat(downloads.filesScheduled()).isEqualTo(new LongCount(0));
            long twoFullBuffersRetainedSize = reader.getRetainedSize();

            downloads.completeBuffer(1);
            reader.isBlocked().get(10, SECONDS);
            assertThat(reader.read()).isEqualTo(splitHeader);
            assertThat(downloads.filesScheduled()).isEqualTo(new LongCount(1));
            downloads.assertRequestedOffsets(32, 36);
            long fullAndTailRetainedSize = reader.getRetainedSize();
            assertThat(fullAndTailRetainedSize).isLessThan(twoFullBuffersRetainedSize);
            assertThat(reader.read()).isNull();
            assertThat(reader.isBlocked().isDone()).isFalse();

            downloads.completeBuffer(2);
            reader.isBlocked().get(10, SECONDS);
            assertThat(reader.read()).isEqualTo(splitPayload);
            assertThat(reader.read()).isEqualTo(last);
            assertThat(reader.isFinished()).isTrue();
            assertThat(reader.read()).isNull();
            assertThat(downloads.requestedOffsets).isEmpty();
            long readerRetainedSize = reader.getRetainedSize();
            assertThat(twoFullBuffersRetainedSize).isEqualTo(readerRetainedSize + retainedBufferSize(16) * 2);
            assertThat(fullAndTailRetainedSize).isEqualTo(readerRetainedSize + retainedBufferSize(16) + retainedBufferSize(7));
        }
    }

    @Test
    public void testReadAheadFailureDoesNotHideActivePages()
            throws Exception
    {
        Slice page = utf8Slice("abcd");
        ControlledDownloads downloads = new ControlledDownloads(page, page, Slices.EMPTY_SLICE);
        try (AzureExchangeStorageReader reader = downloads.createReader()) {
            downloads.completeBuffer(0);
            reader.isBlocked().get(10, SECONDS);
            assertThat(reader.read()).isEqualTo(page);
            downloads.assertRequestedOffsets(0, 4, 8, 12, 16);

            downloads.completeBuffer(1, HTTP_NOT_FOUND);
            assertThat(reader.isBlocked()).isDone();
            assertThat(reader.read()).isEqualTo(page);
            assertThat(reader.isBlocked())
                    .failsWithin(Duration.ofSeconds(10))
                    .withThrowableOfType(ExecutionException.class);
            assertThatThrownBy(reader::read)
                    .isInstanceOf(NoSuchFileException.class)
                    .hasMessage(FILE.toString());
        }
    }

    @Test
    public void testCloseCancelsPendingReadAheadRequests()
            throws Exception
    {
        Slice page = utf8Slice("abcdefgh");
        ControlledDownloads downloads = new ControlledDownloads(page, page);
        AzureExchangeStorageReader reader = downloads.createReader();
        try (reader) {
            readUntilBlockedOnSecondPage(reader, downloads, page);
        }
        downloads.assertCancelledOffsets(16, 20);
        assertThat(reader.isFinished()).isTrue();
        assertThat(reader.isBlocked()).isDone();
        assertThat(reader.read()).isNull();
    }

    @Test
    public void testCloseCancelsPendingRequestAfterReadAheadFailure()
            throws Exception
    {
        Slice page = utf8Slice("abcdefgh");
        ControlledDownloads downloads = new ControlledDownloads(page, page);
        try (AzureExchangeStorageReader reader = downloads.createReader()) {
            readUntilBlockedOnSecondPage(reader, downloads, page);
            downloads.completeRange(16, HTTP_NOT_FOUND);
            assertThat(reader.isBlocked())
                    .failsWithin(Duration.ofSeconds(10))
                    .withThrowableOfType(ExecutionException.class);
            assertThatThrownBy(reader::read).isInstanceOf(NoSuchFileException.class);
        }
        downloads.assertCancelledOffsets(20);
    }

    private static void readUntilBlockedOnSecondPage(AzureExchangeStorageReader reader, ControlledDownloads downloads, Slice firstPage)
            throws Exception
    {
        downloads.completeBuffer(0);
        reader.isBlocked().get(10, SECONDS);
        assertThat(reader.read()).isEqualTo(firstPage);
        downloads.assertRequestedOffsets(0, 4, 8, 12, 16, 20);
        assertThat(reader.read()).isNull();
    }

    @ParameterizedTest
    @ValueSource(ints = {0, 15, 16, 17, 32, 33})
    public void testRangesAtEndOfFile(int fileSize)
            throws Exception
    {
        ImmutableList.Builder<Slice> pages = ImmutableList.builder();
        int remaining = fileSize;
        while (remaining > MAX_PAGE_SIZE) {
            pages.add(utf8Slice("abcd"));
            remaining -= 8;
        }
        if (remaining > 0) {
            pages.add(utf8Slice("mnopqrst".substring(0, remaining - Integer.BYTES)));
        }
        Slice[] expectedPages = pages.build().toArray(Slice[]::new);
        Slice data = serialize(expectedPages);
        assertThat(data.length()).isEqualTo(fileSize);

        ConcurrentLinkedQueue<Range> requests = new ConcurrentLinkedQueue<>();
        try (AzureExchangeStorageReader reader = createReader(Map.of(FILE, data), requests)) {
            for (Slice page : expectedPages) {
                assertThat(readPage(reader)).isEqualTo(page);
            }
            assertThat(reader.isFinished()).isTrue();
            assertThat(reader.read()).isNull();
        }
        ImmutableList.Builder<Range> expected = ImmutableList.builder();
        for (int start = 0; start < fileSize; start += BLOCK_SIZE) {
            expected.add(new Range(FILE, start, Math.min(start + BLOCK_SIZE, fileSize) - 1));
        }
        assertThat(ImmutableMultiset.copyOf(requests)).isEqualTo(ImmutableMultiset.copyOf(expected.build()));
    }

    @Test
    public void testSwitchFilesWhenNextBlockDoesNotFit()
            throws Exception
    {
        Slice first = utf8Slice("abcde");
        Slice second = utf8Slice("fghijk");
        Slice third = utf8Slice("lmnopq");
        // The first file leaves 3 bytes unused, but the second file's first block needs 4 bytes.
        Map<URI, Slice> files = ImmutableMap.of(
                FIRST_FILE, serialize(first, Slices.EMPTY_SLICE),
                LAST_FILE, serialize(second, third));
        ConcurrentLinkedQueue<Range> requests = new ConcurrentLinkedQueue<>();
        try (AzureExchangeStorageReader reader = createReader(files, requests)) {
            assertThat(readPage(reader)).isEqualTo(first);
            assertThat(readPage(reader)).isEqualTo(Slices.EMPTY_SLICE);
            assertThat(readPage(reader)).isEqualTo(second);
            assertThat(readPage(reader)).isEqualTo(third);
            assertThat(reader.isFinished()).isTrue();
        }
        assertThat(requests).containsExactlyInAnyOrder(
                new Range(FIRST_FILE, 0, 3),
                new Range(FIRST_FILE, 4, 7),
                new Range(FIRST_FILE, 8, 11),
                new Range(FIRST_FILE, 12, 12),
                new Range(LAST_FILE, 0, 3),
                new Range(LAST_FILE, 4, 7),
                new Range(LAST_FILE, 8, 11),
                new Range(LAST_FILE, 12, 15),
                new Range(LAST_FILE, 16, 19));
    }

    @ParameterizedTest
    @ValueSource(ints = {1, 2, 3, 4})
    public void testLengthAtBufferBoundary(int headerBytesInFirstBuffer)
            throws Exception
    {
        Slice first = utf8Slice("abc");
        int secondPayloadSize = BUFFER_SIZE - 2 * Integer.BYTES - first.length() - headerBytesInFirstBuffer;
        Slice second = utf8Slice("d".repeat(secondPayloadSize));
        Slice third = utf8Slice("mnop");
        try (AzureExchangeStorageReader reader = createReader(Map.of(FILE, serialize(first, second, third)), new ConcurrentLinkedQueue<>())) {
            assertThat(readPage(reader)).isEqualTo(first);
            assertThat(readPage(reader)).isEqualTo(second);
            assertThat(readPage(reader)).isEqualTo(third);
            assertThat(reader.isFinished()).isTrue();
        }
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

    private static Slice readPage(AzureExchangeStorageReader reader)
            throws Exception
    {
        reader.isBlocked().get(10, SECONDS);
        Slice page = reader.read();
        if (page == null) {
            reader.isBlocked().get(10, SECONDS);
            page = reader.read();
        }
        return page;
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

    private static long retainedBufferSize(int size)
    {
        return Slices.allocate(size).getInput().getRetainedSize();
    }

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

    private static AzureExchangeStorageReader createReader(Map<URI, Slice> files, ConcurrentLinkedQueue<Range> requests)
    {
        BlobServiceAsyncClient client = blobServiceClient(request -> {
            URI file = files.keySet().stream()
                    .filter(uri -> request.getUrl().getPath().endsWith(uri.getPath().substring(uri.getPath().lastIndexOf('/') + 1)))
                    .findFirst()
                    .orElseThrow();
            Range range = Range.fromRequest(file, request);
            requests.add(range);
            return Mono.just(range.response(request, files.get(file)));
        });
        ImmutableList.Builder<ExchangeSourceFile> sourceFiles = ImmutableList.builder();
        files.forEach((file, data) -> sourceFiles.add(new ExchangeSourceFile(file, data.length(), EXCHANGE_ID, 0, 0)));
        return new AzureExchangeStorageReader(client, sourceFiles.build(), new MetricsBuilder(), BLOCK_SIZE, MAX_PAGE_SIZE);
    }

    private static class ControlledDownloads
    {
        private final Slice data;
        private final Map<Integer, Sinks.One<Integer>> responses;
        private final BlockingQueue<Integer> requestedOffsets = new LinkedBlockingQueue<>();
        private final BlockingQueue<Integer> cancelledOffsets = new LinkedBlockingQueue<>();
        private final MetricsBuilder metrics = new MetricsBuilder();

        public ControlledDownloads(Slice... pages)
        {
            data = serialize(pages);
            ImmutableMap.Builder<Integer, Sinks.One<Integer>> responses = ImmutableMap.builder();
            for (int start = 0; start < data.length(); start += BLOCK_SIZE) {
                responses.put(start, Sinks.one());
            }
            this.responses = responses.buildOrThrow();
        }

        public AzureExchangeStorageReader createReader()
        {
            BlobServiceAsyncClient client = blobServiceClient(request -> {
                Range range = Range.fromRequest(FILE, request);
                return responses.get(range.start()).asMono()
                        .doOnSubscribe(_ -> requestedOffsets.add(range.start()))
                        .doOnCancel(() -> cancelledOffsets.add(range.start()))
                        .map(status -> {
                            if (status == HTTP_PARTIAL) {
                                return range.response(request, data);
                            }
                            return new StatusOnlyResponse(request, status);
                        });
            });
            return new AzureExchangeStorageReader(client, ImmutableList.of(new ExchangeSourceFile(FILE, data.length(), EXCHANGE_ID, 0, 0)), metrics, BLOCK_SIZE, MAX_PAGE_SIZE);
        }

        public LongCount filesScheduled()
        {
            return (LongCount) metrics.buildMetrics().getMetrics().get(SOURCE_FILES_PROCESSED);
        }

        public void completeBuffer(int buffer)
        {
            completeBuffer(buffer, HTTP_PARTIAL);
        }

        public void completeBuffer(int buffer, int status)
        {
            for (int start = buffer * BUFFER_SIZE; start < Math.min((buffer + 1) * BUFFER_SIZE, data.length()); start += BLOCK_SIZE) {
                completeRange(start, status);
            }
        }

        public void completeRange(int start, int status)
        {
            responses.get(start).emitValue(status, Sinks.EmitFailureHandler.FAIL_FAST);
        }

        public void assertRequestedOffsets(Integer... expected)
                throws InterruptedException
        {
            assertOffsets(requestedOffsets, "requested range offsets", expected);
        }

        public void assertCancelledOffsets(Integer... expected)
                throws InterruptedException
        {
            assertOffsets(cancelledOffsets, "cancelled range offsets", expected);
        }

        private static void assertOffsets(BlockingQueue<Integer> offsets, String description, Integer... expected)
                throws InterruptedException
        {
            ImmutableList.Builder<Integer> actual = ImmutableList.builder();
            for (int _ : expected) {
                Integer offset = offsets.poll(10, SECONDS);
                assertThat(offset).as(description).isNotNull();
                actual.add(offset);
            }
            assertThat(actual.build()).as(description).containsExactlyInAnyOrder(expected);
        }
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

        public RangeResponse response(HttpRequest request, Slice data)
        {
            return new RangeResponse(request, this, data.length(), data.slice(start, length()));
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
