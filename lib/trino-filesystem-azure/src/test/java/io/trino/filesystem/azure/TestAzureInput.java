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

import com.azure.core.http.HttpClient;
import com.azure.core.http.HttpHeaderName;
import com.azure.core.http.HttpHeaders;
import com.azure.core.http.HttpRequest;
import io.trino.filesystem.Location;
import io.trino.filesystem.TrinoInput;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import reactor.core.scheduler.Schedulers;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.atomic.AtomicBoolean;

import static com.google.common.util.concurrent.Uninterruptibles.awaitUninterruptibly;
import static io.airlift.concurrent.Threads.daemonThreadsNamed;
import static io.trino.filesystem.azure.TestingAzureFileSystem.createFileSystem;
import static java.util.concurrent.Executors.newCachedThreadPool;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

final class TestAzureInput
{
    private static final HttpHeaderName RANGE_HEADER = HttpHeaderName.fromString("x-ms-range");
    private static final Location LOCATION = Location.of("abfs://container@account.dfs.core.windows.net/file");

    @Test
    @Timeout(30)
    void testInterruptedReadCancelsDownloadAndRefusesLateData()
            throws Exception
    {
        Thread readingThread = Thread.currentThread();
        CountDownLatch readReturned = new CountDownLatch(1);
        AtomicBoolean cancelled = new AtomicBoolean();
        AtomicBoolean deliveredLate = new AtomicBoolean();
        byte[] buffer = new byte[10];
        try (ExecutorService executor = newCachedThreadPool(daemonThreadsNamed("test-azure-input-%s"))) {
            // The second buffer is already on its way when the read is interrupted, and arrives after the read returns
            Flux<ByteBuffer> body = Flux.just(new byte[] {1, 2, 3, 4}, new byte[] {5, 6, 7, 8, 9, 10})
                    .map(bytes -> {
                        if (bytes[0] == 5) {
                            readingThread.interrupt();
                            awaitUninterruptibly(readReturned);
                            deliveredLate.set(true);
                        }
                        return ByteBuffer.wrap(bytes);
                    })
                    .doOnCancel(() -> cancelled.set(true))
                    .subscribeOn(Schedulers.fromExecutor(executor));
            HttpClient httpClient = request -> Mono.just(rangeResponse(request, "bytes 0-9/10", 10, body));

            try (TrinoInput input = createFileSystem(httpClient, executor).newInputFile(LOCATION).newInput()) {
                assertThatThrownBy(() -> input.readFully(0, buffer, 0, buffer.length))
                        .isInstanceOf(IOException.class)
                        .hasStackTraceContaining("InterruptedException");
                assertThat(cancelled).isTrue();
            }
            finally {
                readReturned.countDown();
                assertThat(Thread.interrupted()).isTrue();
            }
        }
        assertThat(deliveredLate).isTrue();
        assertThat(buffer).containsExactly(1, 2, 3, 4, 0, 0, 0, 0, 0, 0);
    }

    @Test
    void testResumedDownloadContinuesAfterReceivedData()
            throws IOException
    {
        List<String> requestedRanges = new CopyOnWriteArrayList<>();
        HttpClient httpClient = request -> {
            requestedRanges.add(request.getHeaders().getValue(RANGE_HEADER));
            if (requestedRanges.size() == 1) {
                return Mono.just(rangeResponse(request, "bytes 0-9/10", 10, Flux.create(sink -> {
                    sink.next(ByteBuffer.wrap(new byte[] {1, 2, 3, 4}));
                    sink.error(new IOException("connection dropped"));
                })));
            }
            return Mono.just(rangeResponse(request, "bytes 4-9/10", 6, Flux.just(ByteBuffer.wrap(new byte[] {5, 6, 7, 8, 9, 10}))));
        };

        byte[] buffer = new byte[10];
        try (ExecutorService executor = newCachedThreadPool(daemonThreadsNamed("test-azure-input-%s"));
                TrinoInput input = createFileSystem(httpClient, executor).newInputFile(LOCATION).newInput()) {
            input.readFully(0, buffer, 0, buffer.length);
        }
        assertThat(requestedRanges).containsExactly("bytes=0-9", "bytes=4-9");
        assertThat(buffer).containsExactly(1, 2, 3, 4, 5, 6, 7, 8, 9, 10);
    }

    @Test
    void testReplyLongerThanRangeFailsWithoutWritingPastRange()
            throws IOException
    {
        byte[] reply = {1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12};
        HttpClient httpClient = request -> Mono.just(rangeResponse(request, "bytes 0-11/12", 12, Flux.just(ByteBuffer.wrap(reply))));

        byte[] buffer = new byte[16];
        try (ExecutorService executor = newCachedThreadPool(daemonThreadsNamed("test-azure-input-%s"));
                TrinoInput input = createFileSystem(httpClient, executor).newInputFile(LOCATION).newInput()) {
            assertThatThrownBy(() -> input.readFully(0, buffer, 2, 10))
                    .isInstanceOf(IOException.class)
                    .hasStackTraceContaining("Received more bytes than requested");
        }
        assertThat(Arrays.copyOfRange(buffer, 12, 16)).containsOnly(0);
    }

    private static TestHttpResponse rangeResponse(HttpRequest request, String contentRange, int contentLength, Flux<ByteBuffer> body)
    {
        HttpHeaders headers = new HttpHeaders()
                .set(HttpHeaderName.CONTENT_LENGTH, String.valueOf(contentLength))
                .set(HttpHeaderName.CONTENT_RANGE, contentRange)
                .set(HttpHeaderName.ETAG, "test");
        return new TestHttpResponse(request, 206, headers)
        {
            @Override
            public Flux<ByteBuffer> getBody()
            {
                return body;
            }
        };
    }
}
