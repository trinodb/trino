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
package io.trino.plugin.exchange.filesystem.s3;

import com.google.common.collect.ImmutableList;
import io.airlift.slice.DynamicSliceOutput;
import io.airlift.slice.Slice;
import io.trino.plugin.exchange.filesystem.ExchangeSourceFile;
import io.trino.plugin.exchange.filesystem.ExchangeStorageReader;
import io.trino.plugin.exchange.filesystem.MetricsBuilder;
import io.trino.spi.exchange.ExchangeId;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import software.amazon.awssdk.core.async.AsyncResponseTransformer;
import software.amazon.awssdk.core.async.SdkPublisher;
import software.amazon.awssdk.services.s3.S3AsyncClient;
import software.amazon.awssdk.services.s3.model.GetObjectRequest;
import software.amazon.awssdk.services.s3.model.GetObjectResponse;
import software.amazon.awssdk.services.s3.model.NoSuchKeyException;
import software.amazon.awssdk.services.s3.model.S3Exception;

import java.io.IOException;
import java.net.URI;
import java.nio.ByteBuffer;
import java.nio.file.NoSuchFileException;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;

import static io.airlift.slice.Slices.utf8Slice;
import static io.trino.plugin.exchange.filesystem.s3.S3FileSystemExchangeStorage.createBufferedReader;
import static io.trino.plugin.exchange.filesystem.s3.S3FileSystemExchangeStorage.toReadFailure;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

public class TestS3ExchangeReadFailure
{
    private static final URI FILE = URI.create("s3://bucket/exchange/file");
    private static final URI FIRST_FILE = URI.create("s3://bucket/exchange/0_0.data");
    private static final URI LAST_FILE = URI.create("s3://bucket/exchange/1_0.data");
    private static final ExchangeId EXCHANGE_ID = new ExchangeId("exchange");

    @Test
    public void testReaderPrefetchesBeforeBlockingOnSpanningPage()
            throws IOException
    {
        Slice first = utf8Slice("abc");
        Slice second = utf8Slice("defghijk");
        Slice data = new DynamicSliceOutput(32)
                .appendInt(first.length())
                .appendBytes(first)
                .appendInt(second.length())
                .appendBytes(second)
                .slice();
        RangeDownloads downloads = new RangeDownloads();
        try (ExchangeStorageReader reader = downloads.createReader(data.length())) {
            assertThat(downloads.ranges.keySet()).containsExactly("bytes=0-3", "bytes=4-7", "bytes=8-11", "bytes=12-15");
            for (int offset = 0; offset < 16; offset += 4) {
                downloads.ranges.get("bytes=" + offset + "-" + (offset + 3)).complete(data.toByteBuffer(offset, 4));
            }

            assertThat(reader.read()).isEqualTo(first);
            assertThat(downloads.ranges.keySet()).endsWith("bytes=16-18");
            assertThat(reader.isBlocked()).isDone();
            assertThat(reader.read()).isNull();
            assertThat(reader.isBlocked().isDone()).isFalse();

            downloads.ranges.get("bytes=16-18").complete(data.toByteBuffer(16, 3));
            assertThat(reader.read()).isEqualTo(second);
            assertThat(reader.isFinished()).isTrue();
        }
    }

    @ParameterizedTest
    @CsvSource({"3, Incomplete range response", "5, Too many bytes in range response"})
    public void testRejectsWrongRangeBodyLength(int bodyLength, String message)
    {
        RangeDownloads downloads = new RangeDownloads();
        try (ExchangeStorageReader reader = downloads.createReader(8)) {
            downloads.ranges.get("bytes=0-3").complete(ByteBuffer.allocate(bodyLength));
            assertThatThrownBy(reader::read)
                    .isExactlyInstanceOf(IOException.class)
                    .hasRootCauseMessage(message);
        }
    }

    @Test
    public void testReaderMissingLastFileOfBufferFill()
    {
        // Both files fit into a single buffer fill, which consumes all source files before the requests complete
        try (ExchangeStorageReader reader = createReader(s3Client(LAST_FILE, notFound()))) {
            assertThatThrownBy(reader::read)
                    .isInstanceOf(NoSuchFileException.class)
                    .hasMessage(LAST_FILE.toString());
        }
    }

    @Test
    public void testReaderMissingEarlierFileOfBufferFill()
    {
        try (ExchangeStorageReader reader = createReader(s3Client(FIRST_FILE, notFound()))) {
            assertThatThrownBy(reader::read)
                    .isInstanceOf(NoSuchFileException.class)
                    .hasMessage(FIRST_FILE.toString());
        }
    }

    @Test
    public void testReaderOtherFailureStaysGeneric()
    {
        S3Exception failure = (S3Exception) S3Exception.builder().statusCode(503).build();
        try (ExchangeStorageReader reader = createReader(s3Client(LAST_FILE, failure))) {
            assertThatThrownBy(reader::read)
                    .isExactlyInstanceOf(IOException.class)
                    .hasCause(failure);
        }
    }

    @Test
    public void testMissingObject()
    {
        assertThat(toReadFailure(NoSuchKeyException.builder().build(), FILE))
                .isInstanceOf(NoSuchFileException.class)
                .hasMessage(FILE.toString());
        assertThat(toReadFailure(S3Exception.builder().statusCode(404).build(), FILE))
                .isInstanceOf(NoSuchFileException.class);
    }

    @Test
    public void testNestedCauseIsInspected()
    {
        RuntimeException failure = new CompletionException(NoSuchKeyException.builder().build());
        assertThat(toReadFailure(failure, FILE))
                .isInstanceOf(NoSuchFileException.class)
                .hasCause(failure);
    }

    @Test
    public void testOtherFailureStaysGeneric()
    {
        RuntimeException failure = S3Exception.builder().statusCode(503).build();
        assertThat(toReadFailure(failure, FILE))
                .isExactlyInstanceOf(IOException.class)
                .hasCause(failure);
    }

    private static ExchangeStorageReader createReader(S3AsyncClient s3Client)
    {
        List<ExchangeSourceFile> sourceFiles = ImmutableList.of(
                new ExchangeSourceFile(FIRST_FILE, 16, EXCHANGE_ID, 0, 0),
                new ExchangeSourceFile(LAST_FILE, 16, EXCHANGE_ID, 1, 0));
        return createBufferedReader(new S3FileSystemExchangeStorageStats(), _ -> s3Client, 1024, sourceFiles, new MetricsBuilder(), 1024);
    }

    private static NoSuchKeyException notFound()
    {
        return (NoSuchKeyException) NoSuchKeyException.builder().statusCode(404).build();
    }

    /**
     * Fails requests for {@code failingFile}, requests for other files never complete
     */
    private static S3AsyncClient s3Client(URI failingFile, Exception failure)
    {
        String failingKey = failingFile.getPath().substring(1);
        return new TestS3Client()
        {
            @Override
            public <ReturnT> CompletableFuture<ReturnT> getObject(GetObjectRequest request, AsyncResponseTransformer<GetObjectResponse, ReturnT> transformer)
            {
                if (request.key().equals(failingKey)) {
                    return CompletableFuture.failedFuture(failure);
                }
                return new CompletableFuture<>();
            }
        };
    }

    private static class RangeDownloads
            extends TestS3Client
    {
        private final Map<String, CompletableFuture<ByteBuffer>> ranges = new LinkedHashMap<>();

        public ExchangeStorageReader createReader(int fileSize)
        {
            return createBufferedReader(new S3FileSystemExchangeStorageStats(), _ -> this, 4, ImmutableList.of(new ExchangeSourceFile(FILE, fileSize, EXCHANGE_ID, 0, 0)), new MetricsBuilder(), 12);
        }

        @Override
        public <ReturnT> CompletableFuture<ReturnT> getObject(GetObjectRequest request, AsyncResponseTransformer<GetObjectResponse, ReturnT> transformer)
        {
            CompletableFuture<ReturnT> response = transformer.prepare();
            CompletableFuture<ByteBuffer> body = new CompletableFuture<>();
            assertThat(ranges.put(request.range(), body)).isNull();
            return body.thenCompose(bytes -> {
                transformer.onResponse(GetObjectResponse.builder().build());
                transformer.onStream(SdkPublisher.fromIterable(ImmutableList.of(bytes)));
                return response;
            });
        }
    }

    private abstract static class TestS3Client
            implements S3AsyncClient
    {
        @Override
        public String serviceName()
        {
            return SERVICE_NAME;
        }

        @Override
        public void close() {}
    }
}
