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
package io.trino.filesystem.s3;

import io.trino.filesystem.Location;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;
import software.amazon.awssdk.core.ResponseInputStream;
import software.amazon.awssdk.http.AbortableInputStream;
import software.amazon.awssdk.services.s3.S3Client;
import software.amazon.awssdk.services.s3.model.GetObjectRequest;
import software.amazon.awssdk.services.s3.model.GetObjectResponse;

import java.io.ByteArrayInputStream;
import java.io.FilterInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.util.ArrayList;
import java.util.List;
import java.util.stream.Stream;

import static java.lang.Math.min;
import static java.lang.Math.toIntExact;
import static org.assertj.core.api.Assertions.assertThat;

final class TestS3InputStream
{
    private static final Location LOCATION = Location.of("s3://bucket/key");
    private static final int FILE_SIZE = 4 * 1024 * 1024;

    @ParameterizedTest
    @MethodSource("fileLengths")
    void testForwardSeekNearEndAbortsLargeRemainder(Long length)
            throws IOException
    {
        byte[] data = createData(FILE_SIZE);
        FakeS3Client client = new FakeS3Client(data);
        try (S3InputStream input = newInputStream(client, length)) {
            assertThat(input.read()).isEqualTo(data[0] & 0xFF);

            input.seek(FILE_SIZE - 100);
            assertThat(input.read()).isEqualTo(data[FILE_SIZE - 100] & 0xFF);
        }

        assertThat(client.ranges()).containsExactly(null, "bytes=4194204-");
        TrackingStream first = client.responses().getFirst();
        assertThat(first.aborted()).isTrue();
        assertThat(first.bytesRead()).isEqualTo(1);
    }

    @ParameterizedTest
    @MethodSource("fileLengths")
    void testBackwardSeekDrainsSmallRemainder(Long length)
            throws IOException
    {
        byte[] data = createData(FILE_SIZE);
        FakeS3Client client = new FakeS3Client(data);
        try (S3InputStream input = newInputStream(client, length)) {
            input.seek(FILE_SIZE - 1000);
            assertThat(input.read()).isEqualTo(data[FILE_SIZE - 1000] & 0xFF);

            input.seek(0);
            assertThat(input.read()).isEqualTo(data[0] & 0xFF);
        }

        assertThat(client.ranges()).containsExactly("bytes=4193304-", null);
        TrackingStream first = client.responses().getFirst();
        assertThat(first.aborted()).isFalse();
        assertThat(first.bytesRead()).isEqualTo(1000);
    }

    private static Stream<Long> fileLengths()
    {
        return Stream.of((long) FILE_SIZE, null);
    }

    @Test
    void testCloseDrainsSmallObjectWithoutKnownLength()
            throws IOException
    {
        int smallSize = 1024;
        byte[] data = createData(smallSize);

        // Reading exact object size without reading past EOF (-1)
        FakeS3Client fullReadClient = new FakeS3Client(data);
        try (S3InputStream input = newInputStream(fullReadClient, null)) {
            byte[] buffer = new byte[smallSize];
            assertThat(input.read(buffer)).isEqualTo(buffer.length);
            assertThat(buffer).isEqualTo(data);
        }

        TrackingStream fullReadStream = fullReadClient.responses().getFirst();
        assertThat(fullReadStream.aborted()).isFalse();
        assertThat(fullReadStream.bytesRead()).isEqualTo(smallSize);

        // Reading most of the object with a small remainder (<= 8 KB)
        FakeS3Client partialReadClient = new FakeS3Client(data);
        try (S3InputStream input = newInputStream(partialReadClient, null)) {
            byte[] buffer = new byte[smallSize - 100];
            assertThat(input.read(buffer)).isEqualTo(buffer.length);
        }

        TrackingStream partialReadStream = partialReadClient.responses().getFirst();
        assertThat(partialReadStream.aborted()).isFalse();
        assertThat(partialReadStream.bytesRead()).isEqualTo(smallSize);
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void testCloseAbortsLargerReplacedObjectOnReopen(boolean declaredLength)
            throws IOException
    {
        byte[] smallData = createData(1024);
        byte[] largeData = createData(FILE_SIZE);
        FakeS3Client client = new FakeS3Client(List.of(smallData, largeData));
        Long length = declaredLength ? (long) smallData.length : null;
        try (S3InputStream input = newInputStream(client, length)) {
            assertThat(input.read()).isEqualTo(smallData[0] & 0xFF);

            input.seek(0);
            assertThat(input.read()).isEqualTo(largeData[0] & 0xFF);
        }

        assertThat(client.ranges()).containsExactly(null, null);
        TrackingStream first = client.responses().getFirst();
        assertThat(first.aborted()).isFalse();
        assertThat(first.bytesRead()).isEqualTo(smallData.length);
        TrackingStream second = client.responses().getLast();
        assertThat(second.aborted()).isTrue();
        assertThat(second.bytesRead()).isEqualTo(1);
    }

    @Test
    void testCloseAbortsLargeRangeRemainderWithoutKnownLength()
            throws IOException
    {
        byte[] data = createData(FILE_SIZE);
        FakeS3Client client = new FakeS3Client(data);
        int start = 3 * 1024 * 1024;
        try (S3InputStream input = newInputStream(client, null)) {
            // A range response's content length counts from the range start, so the total length is start + contentLength
            input.seek(start);
            assertThat(input.read()).isEqualTo(data[start] & 0xFF);
        }

        assertThat(client.ranges()).containsExactly("bytes=" + start + "-");
        TrackingStream stream = client.responses().getFirst();
        assertThat(stream.aborted()).isTrue();
        assertThat(stream.bytesRead()).isEqualTo(1);
    }

    @Test
    void testCloseAbortsWhenResponseContentLengthIsNull()
            throws IOException
    {
        int smallSize = 1024;
        byte[] data = createData(smallSize);
        FakeS3Client client = FakeS3Client.withoutContentLength(data);
        try (S3InputStream input = newInputStream(client, null)) {
            byte[] buffer = new byte[smallSize];
            assertThat(input.read(buffer)).isEqualTo(buffer.length);
        }

        TrackingStream stream = client.responses().getFirst();
        assertThat(stream.aborted()).isTrue();
        assertThat(stream.bytesRead()).isEqualTo(smallSize);
    }

    private static byte[] createData(int size)
    {
        byte[] data = new byte[size];
        for (int i = 0; i < data.length; i++) {
            data[i] = (byte) i;
        }
        return data;
    }

    private static S3InputStream newInputStream(S3Client client, Long length)
    {
        GetObjectRequest request = GetObjectRequest.builder()
                .bucket("bucket")
                .key("key")
                .build();
        return new S3InputStream(LOCATION, client, request, length);
    }

    private static final class FakeS3Client
            implements S3Client
    {
        private final List<byte[]> objects;
        private final boolean includeContentLength;
        private final List<String> ranges = new ArrayList<>();
        private final List<TrackingStream> responses = new ArrayList<>();

        private FakeS3Client(byte[] data)
        {
            this(List.of(data), true);
        }

        private FakeS3Client(List<byte[]> objects)
        {
            this(objects, true);
        }

        private FakeS3Client(List<byte[]> objects, boolean includeContentLength)
        {
            this.objects = List.copyOf(objects);
            this.includeContentLength = includeContentLength;
        }

        public static FakeS3Client withoutContentLength(byte[] data)
        {
            return new FakeS3Client(List.of(data), false);
        }

        public List<String> ranges()
        {
            return ranges;
        }

        public List<TrackingStream> responses()
        {
            return responses;
        }

        @Override
        public ResponseInputStream<GetObjectResponse> getObject(GetObjectRequest request)
        {
            byte[] data = objects.get(min(responses.size(), objects.size() - 1));
            ranges.add(request.range());
            int start = 0;
            if (request.range() != null) {
                assertThat(request.range()).matches("bytes=\\d+-");
                start = toIntExact(Long.parseLong(request.range().substring("bytes=".length(), request.range().length() - 1)));
            }
            TrackingStream stream = new TrackingStream(new ByteArrayInputStream(data, start, data.length - start));
            responses.add(stream);
            GetObjectResponse.Builder responseBuilder = GetObjectResponse.builder();
            if (includeContentLength) {
                responseBuilder.contentLength((long) data.length - start);
            }
            return new ResponseInputStream<>(responseBuilder.build(), AbortableInputStream.create(stream, stream::abort));
        }

        @Override
        public String serviceName()
        {
            return SERVICE_NAME;
        }

        @Override
        public void close() {}
    }

    private static final class TrackingStream
            extends FilterInputStream
    {
        private long bytesRead;
        private boolean aborted;

        private TrackingStream(InputStream in)
        {
            super(in);
        }

        public long bytesRead()
        {
            return bytesRead;
        }

        public boolean aborted()
        {
            return aborted;
        }

        public void abort()
        {
            aborted = true;
        }

        @Override
        public int read()
                throws IOException
        {
            int value = super.read();
            if (value >= 0) {
                bytesRead++;
            }
            return value;
        }

        @Override
        public int read(byte[] bytes, int offset, int length)
                throws IOException
        {
            int n = super.read(bytes, offset, length);
            if (n > 0) {
                bytesRead += n;
            }
            return n;
        }

        @Override
        public int available()
        {
            // a network stream only reports what is buffered locally
            return 0;
        }
    }
}
