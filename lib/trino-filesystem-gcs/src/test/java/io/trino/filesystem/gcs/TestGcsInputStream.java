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
package io.trino.filesystem.gcs;

import com.google.api.client.http.LowLevelHttpRequest;
import com.google.api.client.http.LowLevelHttpResponse;
import com.google.api.client.testing.http.MockHttpTransport;
import com.google.api.client.testing.http.MockLowLevelHttpRequest;
import com.google.api.client.testing.http.MockLowLevelHttpResponse;
import com.google.cloud.NoCredentials;
import com.google.cloud.ReadChannel;
import com.google.cloud.ServiceOptions;
import com.google.cloud.http.HttpTransportOptions;
import com.google.cloud.storage.Storage;
import com.google.cloud.storage.StorageOptions;
import io.trino.filesystem.Location;
import io.trino.filesystem.TrinoFileSystemException;
import io.trino.filesystem.TrinoInputStream;
import org.junit.jupiter.api.Test;

import java.io.EOFException;
import java.io.FileNotFoundException;
import java.io.IOException;
import java.util.Arrays;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

import static java.lang.Math.min;
import static java.lang.reflect.Proxy.newProxyInstance;
import static java.nio.charset.StandardCharsets.UTF_8;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

final class TestGcsInputStream
{
    private static final GcsLocation LOCATION = new GcsLocation(Location.of("gs://bucket/key"));
    private static final int READ_BLOCK_SIZE = 1024;
    private static final Pattern RANGE_HEADER = Pattern.compile("bytes=(\\d+)-(\\d*)");

    @Test
    void testReadErrors()
            throws Exception
    {
        assertReadError(OptionalLong.empty(), 404, false, FileNotFoundException.class);
        assertReadError(OptionalLong.empty(), 404, true, FileNotFoundException.class);
        assertReadError(OptionalLong.of(10), 404, false, FileNotFoundException.class);
        assertReadError(OptionalLong.empty(), 403, false, TrinoFileSystemException.class);
        assertReadError(OptionalLong.empty(), 400, true, TrinoFileSystemException.class);
        assertReadError(OptionalLong.empty(), 503, false, IOException.class);

        assertZeroLengthOpenError(404, FileNotFoundException.class);
        assertZeroLengthOpenError(403, TrinoFileSystemException.class);

        // Plain IOException from the channel is wrapped with the file location
        IOException channelError = new IOException("checksum mismatch");
        ReadChannel failingReadChannel = (ReadChannel) newProxyInstance(
                TestGcsInputStream.class.getClassLoader(),
                new Class<?>[] {ReadChannel.class},
                (proxy, method, _) -> {
                    if (method.getName().equals("read")) {
                        throw channelError;
                    }
                    if (method.getReturnType() == ReadChannel.class) {
                        return proxy;
                    }
                    return null;
                });
        Storage storage = (Storage) newProxyInstance(
                TestGcsInputStream.class.getClassLoader(),
                new Class<?>[] {Storage.class},
                (_, method, _) -> {
                    if (method.getName().equals("reader")) {
                        return failingReadChannel;
                    }
                    throw new AssertionError("Unexpected storage call: " + method);
                });
        GcsInputFile inputFile = new GcsInputFile(LOCATION, storage, READ_BLOCK_SIZE, OptionalLong.empty(), Optional.empty(), Optional.empty());
        try (TrinoInputStream stream = inputFile.newStream()) {
            assertThatThrownBy(stream::read)
                    .isExactlyInstanceOf(IOException.class)
                    .hasMessage("Error reading file: " + LOCATION)
                    .hasCause(channelError);
        }
    }

    @Test
    void testLazyMetadataErrors()
            throws Exception
    {
        assertLazyMetadataError(404, stream -> stream.seek(1), FileNotFoundException.class);
        assertLazyMetadataError(400, stream -> stream.seek(1), TrinoFileSystemException.class);
        assertLazyMetadataError(403, stream -> stream.skip(1), TrinoFileSystemException.class);
        assertLazyMetadataError(503, stream -> stream.skipNBytes(1), IOException.class);
    }

    @Test
    void testEofSizeReuseAndBackwardSeek()
            throws Exception
    {
        byte[] content = "0123456789".getBytes(UTF_8);
        RequestRecorder recorder = new RequestRecorder(content);
        try (Storage storage = createStorage(recorder)) {
            GcsInputFile inputFile = new GcsInputFile(LOCATION, storage, READ_BLOCK_SIZE, OptionalLong.empty(), Optional.empty(), Optional.empty());
            try (TrinoInputStream stream = inputFile.newStream()) {
                assertThat(stream.skip(0)).isEqualTo(0);
                assertThat(recorder.metadataGetCalls.get()).isEqualTo(0);
                assertThat(recorder.mediaGetCalls.get()).isEqualTo(0);

                byte[] prefix = new byte[4];
                assertThat(stream.readNBytes(prefix, 0, prefix.length)).isEqualTo(4);
                assertThat(prefix).isEqualTo("0123".getBytes(UTF_8));

                // Seeking to current or earlier positions does not fetch metadata
                stream.seek(4);
                stream.seek(2);
                assertThat(recorder.metadataGetCalls.get()).isEqualTo(0);

                assertThat(stream.readAllBytes()).isEqualTo("23456789".getBytes(UTF_8));

                // Subsequent seek/skip/skipNBytes reuse the observed EOF length without fetching metadata
                stream.seek(content.length);
                assertThat(stream.skip(10)).isEqualTo(0);
                assertThatThrownBy(() -> stream.skipNBytes(1))
                        .isInstanceOf(EOFException.class);
            }
        }
        assertThat(recorder.metadataGetCalls.get()).isEqualTo(0);

        RequestRecorder emptyRecorder = new RequestRecorder(new byte[0]);
        try (Storage storage = createStorage(emptyRecorder)) {
            GcsInputFile inputFile = new GcsInputFile(LOCATION, storage, READ_BLOCK_SIZE, OptionalLong.empty(), Optional.empty(), Optional.empty());
            try (TrinoInputStream stream = inputFile.newStream()) {
                assertThat(stream.read()).isEqualTo(-1);
                stream.seek(0);
                assertThat(stream.skip(10)).isEqualTo(0);
            }
        }
        assertThat(emptyRecorder.metadataGetCalls.get()).isEqualTo(0);
        assertThat(emptyRecorder.mediaGetCalls.get()).isEqualTo(1);
    }

    @Test
    void testCachedInputFileLength()
            throws Exception
    {
        RequestRecorder seekRecorder = new RequestRecorder("0123456789".getBytes(UTF_8));
        try (Storage storage = createStorage(seekRecorder)) {
            GcsInputFile inputFile = new GcsInputFile(LOCATION, storage, READ_BLOCK_SIZE, OptionalLong.empty(), Optional.empty(), Optional.empty());
            assertThat(inputFile.length()).isEqualTo(10);
            assertThat(seekRecorder.metadataGetCalls.get()).isEqualTo(1);

            // Seeking uses cached length without issuing a second metadata get
            try (TrinoInputStream stream = inputFile.newStream()) {
                stream.seek(4);
                assertThat(stream.readAllBytes()).isEqualTo("456789".getBytes(UTF_8));
            }
        }
        assertThat(seekRecorder.metadataGetCalls.get()).isEqualTo(1);
        assertThat(seekRecorder.mediaGetCalls.get()).isEqualTo(1);

        RequestRecorder overwriteRecorder = new RequestRecorder("short".getBytes(UTF_8));
        try (Storage storage = createStorage(overwriteRecorder)) {
            GcsInputFile inputFile = new GcsInputFile(LOCATION, storage, READ_BLOCK_SIZE, OptionalLong.empty(), Optional.empty(), Optional.empty());
            assertThat(inputFile.length()).isEqualTo(5);
            assertThat(overwriteRecorder.metadataGetCalls.get()).isEqualTo(1);

            // Overwrite with longer content; newStream() must not cap reads at cached inputFile.length()
            byte[] updated = "much longer content".getBytes(UTF_8);
            overwriteRecorder.content.set(updated);

            try (TrinoInputStream stream = inputFile.newStream()) {
                assertThat(stream.readAllBytes()).isEqualTo(updated);
                stream.seek(updated.length);
            }
        }
        assertThat(overwriteRecorder.metadataGetCalls.get()).isEqualTo(1);
        assertThat(overwriteRecorder.mediaGetCalls.get()).isEqualTo(1);
    }

    private static void assertReadError(OptionalLong predeclaredLength, int statusCode, boolean readAllBytes, Class<? extends Throwable> expectedType)
            throws Exception
    {
        RequestRecorder recorder = new RequestRecorder(null, statusCode);
        try (Storage storage = createStorage(recorder)) {
            GcsInputFile inputFile = new GcsInputFile(LOCATION, storage, READ_BLOCK_SIZE, predeclaredLength, Optional.empty(), Optional.empty());
            assertExpectedError(() -> {
                try (TrinoInputStream stream = inputFile.newStream()) {
                    if (readAllBytes) {
                        stream.readAllBytes();
                    }
                    else {
                        stream.read();
                    }
                }
            }, expectedType);
        }
        assertThat(recorder.metadataGetCalls.get()).isEqualTo(0);
        assertThat(recorder.mediaGetCalls.get()).isEqualTo(1);
    }

    private static void assertZeroLengthOpenError(int statusCode, Class<? extends Throwable> expectedType)
            throws Exception
    {
        RequestRecorder recorder = new RequestRecorder(null, statusCode);
        try (Storage storage = createStorage(recorder)) {
            GcsInputFile inputFile = new GcsInputFile(LOCATION, storage, READ_BLOCK_SIZE, OptionalLong.of(0), Optional.empty(), Optional.empty());
            assertExpectedError(inputFile::newStream, expectedType);
        }
        assertThat(recorder.metadataGetCalls.get()).isEqualTo(1);
        assertThat(recorder.mediaGetCalls.get()).isEqualTo(0);
    }

    private static void assertLazyMetadataError(int statusCode, StreamAction action, Class<? extends Throwable> expectedType)
            throws Exception
    {
        RequestRecorder recorder = new RequestRecorder(null, statusCode);
        try (Storage storage = createStorage(recorder)) {
            GcsInputFile inputFile = new GcsInputFile(LOCATION, storage, READ_BLOCK_SIZE, OptionalLong.empty(), Optional.empty(), Optional.empty());
            try (TrinoInputStream stream = inputFile.newStream()) {
                assertExpectedError(() -> action.run(stream), expectedType);
            }
        }
        assertThat(recorder.metadataGetCalls.get()).isEqualTo(1);
        assertThat(recorder.mediaGetCalls.get()).isEqualTo(0);
    }

    private static void assertExpectedError(ThrowingAction action, Class<? extends Throwable> expectedType)
    {
        var assertion = assertThatThrownBy(action::run);
        if (expectedType == IOException.class) {
            assertion.isExactlyInstanceOf(IOException.class);
        }
        else {
            assertion.isInstanceOf(expectedType);
        }
        assertion.hasMessageContaining(LOCATION.toString());
    }

    @FunctionalInterface
    private interface ThrowingAction
    {
        void run()
                throws Exception;
    }

    @FunctionalInterface
    private interface StreamAction
    {
        void run(TrinoInputStream stream)
                throws Exception;
    }

    private static Storage createStorage(RequestRecorder recorder)
    {
        MockHttpTransport transport = new MockHttpTransport()
        {
            @Override
            public LowLevelHttpRequest buildRequest(String method, String url)
            {
                assertThat(method).isEqualTo("GET");
                boolean isMedia = url.contains("alt=media");
                return new MockLowLevelHttpRequest(url)
                {
                    @Override
                    public LowLevelHttpResponse execute()
                    {
                        if (isMedia) {
                            recorder.mediaGetCalls.incrementAndGet();
                            return recorder.mediaResponse(getFirstHeaderValue("Range"));
                        }
                        recorder.metadataGetCalls.incrementAndGet();
                        return recorder.metadataResponse();
                    }
                };
            }
        };
        return StorageOptions.newBuilder()
                .setProjectId("test")
                .setCredentials(NoCredentials.getInstance())
                .setRetrySettings(ServiceOptions.getNoRetrySettings())
                .setTransportOptions(HttpTransportOptions.newBuilder()
                        .setHttpTransportFactory(() -> transport)
                        .build())
                .build()
                .getService();
    }

    private static final class RequestRecorder
    {
        private final AtomicReference<byte[]> content;
        private final int missingStatusCode;
        private final AtomicInteger metadataGetCalls = new AtomicInteger();
        private final AtomicInteger mediaGetCalls = new AtomicInteger();

        private RequestRecorder(byte[] content)
        {
            this(content, 404);
        }

        private RequestRecorder(byte[] content, int missingStatusCode)
        {
            this.content = new AtomicReference<>(content);
            this.missingStatusCode = missingStatusCode;
        }

        private LowLevelHttpResponse metadataResponse()
        {
            byte[] data = content.get();
            if (data == null) {
                return errorResponse(missingStatusCode);
            }
            return new MockLowLevelHttpResponse()
                    .setStatusCode(200)
                    .setContentType("application/json")
                    .setContent("{\"bucket\":\"bucket\",\"name\":\"key\",\"size\":\"%d\",\"updated\":\"2026-01-01T00:00:00Z\"}".formatted(data.length));
        }

        private LowLevelHttpResponse mediaResponse(String rangeHeader)
        {
            byte[] data = content.get();
            if (data == null) {
                return errorResponse(missingStatusCode);
            }
            if (rangeHeader != null) {
                Matcher matcher = RANGE_HEADER.matcher(rangeHeader);
                if (matcher.matches()) {
                    int start = Integer.parseInt(matcher.group(1));
                    int end = matcher.group(2).isEmpty() ? data.length - 1 : min(Integer.parseInt(matcher.group(2)), data.length - 1);
                    if (start >= data.length) {
                        return new MockLowLevelHttpResponse()
                                .setStatusCode(416)
                                .addHeader("Content-Range", "bytes */" + data.length);
                    }
                    byte[] slice = Arrays.copyOfRange(data, start, end + 1);
                    return new MockLowLevelHttpResponse()
                            .setStatusCode(206)
                            .setContentType("application/octet-stream")
                            .addHeader("Content-Range", "bytes %d-%d/%d".formatted(start, end, data.length))
                            .setContent(slice);
                }
            }
            return new MockLowLevelHttpResponse()
                    .setStatusCode(200)
                    .setContentType("application/octet-stream")
                    .setContent(data);
        }

        private static LowLevelHttpResponse errorResponse(int statusCode)
        {
            return new MockLowLevelHttpResponse()
                    .setStatusCode(statusCode)
                    .setContentType("application/json")
                    .setContent("{\"error\":{\"code\":%d,\"message\":\"error %d\"}}".formatted(statusCode, statusCode));
        }
    }
}
