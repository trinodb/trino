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
package io.trino.plugin.exchange.filesystem;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import com.google.common.util.concurrent.ListenableFuture;
import com.google.common.util.concurrent.SettableFuture;
import io.airlift.slice.DynamicSliceOutput;
import io.airlift.slice.Slice;
import io.airlift.slice.Slices;
import io.trino.plugin.base.metrics.LongCount;
import io.trino.spi.exchange.ExchangeId;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.net.URI;
import java.nio.file.NoSuchFileException;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.function.Function;

import static com.google.common.collect.ImmutableList.toImmutableList;
import static com.google.common.util.concurrent.Futures.immediateVoidFuture;
import static com.google.common.util.concurrent.Futures.transform;
import static com.google.common.util.concurrent.MoreExecutors.directExecutor;
import static io.airlift.slice.Slices.utf8Slice;
import static io.trino.plugin.exchange.filesystem.MetricsBuilder.SOURCE_FILES_PROCESSED;
import static java.lang.Math.min;
import static java.lang.Math.toIntExact;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

public class TestBufferedExchangeStorageReader
{
    private static final URI FILE = URI.create("memory:///exchange/file");
    private static final URI FIRST_FILE = URI.create("memory:///exchange/0_0.data");
    private static final URI LAST_FILE = URI.create("memory:///exchange/1_0.data");
    private static final ExchangeId EXCHANGE_ID = new ExchangeId("exchange");

    private static final int BLOCK_SIZE = 4;
    private static final int MAX_PAGE_SIZE = 12;
    private static final int BUFFER_SIZE = MAX_PAGE_SIZE + BLOCK_SIZE;

    @Test
    public void testReadAheadAcrossBufferBoundaries()
            throws IOException
    {
        Slice first = utf8Slice("abc");
        Slice second = utf8Slice("def");
        Slice splitHeader = utf8Slice("ghijklmn");
        Slice splitPayload = utf8Slice("opqrs");
        Slice last = Slices.EMPTY_SLICE;
        // A 16-byte buffer splits the third header, and the next buffer splits the fourth payload.
        ControlledDownloads downloads = new ControlledDownloads(first, second, splitHeader, splitPayload, last);
        try (ExchangeStorageReader reader = downloads.createReader()) {
            downloads.assertRequestedOffsets(0, 4, 8, 12);
            assertThat(reader.read()).isNull();
            downloads.completeBuffer(0);
            assertThat(reader.read()).isEqualTo(first);

            downloads.assertRequestedOffsets(0, 4, 8, 12, 16, 20, 24, 28);
            assertThat(reader.isBlocked()).isDone();
            assertThat(reader.read()).isEqualTo(second);
            assertThat(reader.read()).isNull();
            assertThat(reader.read()).isNull();
            assertThat(reader.isBlocked()).isNotDone();
            // The counter increments when the reader schedules buffer 2, the last one.
            assertThat(downloads.filesScheduled()).isEqualTo(new LongCount(0));
            long twoFullBuffersRetainedSize = reader.getRetainedSize();

            downloads.completeBuffer(1);
            assertThat(reader.read()).isEqualTo(splitHeader);
            assertThat(downloads.filesScheduled()).isEqualTo(new LongCount(1));
            downloads.assertRequestedOffsets(0, 4, 8, 12, 16, 20, 24, 28, 32, 36);
            long fullAndTailRetainedSize = reader.getRetainedSize();
            assertThat(fullAndTailRetainedSize).isLessThan(twoFullBuffersRetainedSize);
            assertThat(reader.read()).isNull();
            assertThat(reader.isBlocked()).isNotDone();

            downloads.completeBuffer(2);
            assertThat(reader.read()).isEqualTo(splitPayload);
            assertThat(reader.read()).isEqualTo(last);
            assertThat(reader.isFinished()).isTrue();
            assertThat(reader.read()).isNull();
            downloads.assertRequestedOffsets(0, 4, 8, 12, 16, 20, 24, 28, 32, 36);
            long readerRetainedSize = reader.getRetainedSize();
            assertThat(twoFullBuffersRetainedSize).isEqualTo(readerRetainedSize + retainedBufferSize(16) * 2);
            assertThat(fullAndTailRetainedSize).isEqualTo(readerRetainedSize + retainedBufferSize(16) + retainedBufferSize(7));
        }
    }

    @Test
    public void testReadAheadFailureDoesNotHideActivePages()
            throws IOException
    {
        Slice page = utf8Slice("abcd");
        ControlledDownloads downloads = new ControlledDownloads(page, page, Slices.EMPTY_SLICE);
        try (ExchangeStorageReader reader = downloads.createReader()) {
            downloads.completeBuffer(0);
            assertThat(reader.read()).isEqualTo(page);
            downloads.assertRequestedOffsets(0, 4, 8, 12, 16);

            downloads.failRange(16);
            assertThat(reader.isBlocked()).isDone();
            assertThat(reader.read()).isEqualTo(page);
            assertThat(reader.isBlocked()).isDone();
            assertThatThrownBy(reader::read)
                    .isInstanceOf(NoSuchFileException.class)
                    .hasMessage(FILE.toString());
        }
    }

    @Test
    public void testCloseCancelsPendingReadAheadRequests()
            throws IOException
    {
        Slice page = utf8Slice("abcdefgh");
        ControlledDownloads downloads = new ControlledDownloads(page, page);
        ExchangeStorageReader reader = downloads.createReader();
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
            throws IOException
    {
        Slice page = utf8Slice("abcdefgh");
        ControlledDownloads downloads = new ControlledDownloads(page, page);
        try (ExchangeStorageReader reader = downloads.createReader()) {
            readUntilBlockedOnSecondPage(reader, downloads, page);
            downloads.failRange(16);
            assertThat(reader.isBlocked()).isDone();
            assertThatThrownBy(reader::read).isInstanceOf(NoSuchFileException.class);
        }
        downloads.assertCancelledOffsets(20);
    }

    private static void readUntilBlockedOnSecondPage(ExchangeStorageReader reader, ControlledDownloads downloads, Slice firstPage)
            throws IOException
    {
        downloads.completeBuffer(0);
        assertThat(reader.read()).isEqualTo(firstPage);
        downloads.assertRequestedOffsets(0, 4, 8, 12, 16, 20);
        assertThat(reader.read()).isNull();
    }

    @ParameterizedTest
    @ValueSource(ints = {0, 15, 16, 17, 32, 33})
    public void testRangesAtEndOfFile(int fileSize)
            throws IOException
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

        List<Range> requests = new ArrayList<>();
        try (ExchangeStorageReader reader = createReader(ImmutableMap.of(FILE, data), requests)) {
            for (Slice page : expectedPages) {
                assertThat(reader.read()).isEqualTo(page);
            }
            assertThat(reader.isFinished()).isTrue();
            assertThat(reader.read()).isNull();
        }
        ImmutableList.Builder<Range> expected = ImmutableList.builder();
        for (int start = 0; start < fileSize; start += BLOCK_SIZE) {
            expected.add(new Range(FILE, start, min(BLOCK_SIZE, fileSize - start)));
        }
        assertThat(requests).containsExactlyElementsOf(expected.build());
    }

    @Test
    public void testSwitchFilesWhenNextBlockDoesNotFit()
            throws IOException
    {
        Slice first = utf8Slice("abcde");
        Slice second = utf8Slice("fghijk");
        Slice third = utf8Slice("lmnopq");
        // The first file leaves 3 bytes unused, but the second file's first block needs 4 bytes.
        Map<URI, Slice> files = ImmutableMap.of(
                FIRST_FILE, serialize(first, Slices.EMPTY_SLICE),
                LAST_FILE, serialize(second, third));
        List<Range> requests = new ArrayList<>();
        try (ExchangeStorageReader reader = createReader(files, requests)) {
            assertThat(reader.read()).isEqualTo(first);
            assertThat(reader.read()).isEqualTo(Slices.EMPTY_SLICE);
            assertThat(reader.read()).isEqualTo(second);
            assertThat(reader.read()).isEqualTo(third);
            assertThat(reader.isFinished()).isTrue();
        }
        assertThat(requests).containsExactly(
                new Range(FIRST_FILE, 0, 4),
                new Range(FIRST_FILE, 4, 4),
                new Range(FIRST_FILE, 8, 4),
                new Range(FIRST_FILE, 12, 1),
                new Range(LAST_FILE, 0, 4),
                new Range(LAST_FILE, 4, 4),
                new Range(LAST_FILE, 8, 4),
                new Range(LAST_FILE, 12, 4),
                new Range(LAST_FILE, 16, 4));
    }

    @Test
    public void testRejectsPageLargerThanMaxPageSize()
            throws IOException
    {
        Slice largest = utf8Slice("a".repeat(MAX_PAGE_SIZE - Integer.BYTES));
        try (ExchangeStorageReader reader = createReader(ImmutableMap.of(FILE, serialize(largest)))) {
            assertThat(reader.read()).isEqualTo(largest);
        }
        Slice tooLarge = utf8Slice("a".repeat(MAX_PAGE_SIZE - Integer.BYTES + 1));
        try (ExchangeStorageReader reader = createReader(ImmutableMap.of(FILE, serialize(tooLarge)))) {
            assertThatThrownBy(reader::read)
                    .isExactlyInstanceOf(IOException.class)
                    .hasMessage("Invalid exchange slice size: " + tooLarge.length());
        }
    }

    @ParameterizedTest
    @ValueSource(ints = {BUFFER_SIZE, BUFFER_SIZE + 1})
    public void testRejectsTruncatedPage(int fileSize)
            throws IOException
    {
        Slice first = utf8Slice("abc");
        Slice data = serialize(first, utf8Slice("defghijk")).slice(0, fileSize);
        try (ExchangeStorageReader reader = createReader(ImmutableMap.of(FILE, data))) {
            assertThat(reader.read()).isEqualTo(first);
            assertThatThrownBy(reader::read)
                    .isExactlyInstanceOf(IOException.class)
                    .hasMessage("Unexpected end of exchange data");
        }
    }

    @ParameterizedTest
    @ValueSource(ints = {1, 2, 3, 4})
    public void testLengthAtBufferBoundary(int headerBytesInFirstBuffer)
            throws IOException
    {
        Slice first = utf8Slice("abc");
        int secondPayloadSize = BUFFER_SIZE - 2 * Integer.BYTES - first.length() - headerBytesInFirstBuffer;
        Slice second = utf8Slice("d".repeat(secondPayloadSize));
        Slice third = utf8Slice("mnop");
        try (ExchangeStorageReader reader = createReader(ImmutableMap.of(FILE, serialize(first, second, third)))) {
            assertThat(reader.read()).isEqualTo(first);
            assertThat(reader.read()).isEqualTo(second);
            assertThat(reader.read()).isEqualTo(third);
            assertThat(reader.isFinished()).isTrue();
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

    private static long retainedBufferSize(int size)
    {
        return Slices.allocate(size).getInput().getRetainedSize();
    }

    private static ExchangeStorageReader createReader(Map<URI, Slice> files)
    {
        return createReader(files, new MetricsBuilder(), _ -> immediateVoidFuture());
    }

    private static ExchangeStorageReader createReader(Map<URI, Slice> files, List<Range> requests)
    {
        return createReader(files, new MetricsBuilder(), range -> {
            requests.add(range);
            return immediateVoidFuture();
        });
    }

    private static ExchangeStorageReader createReader(Map<URI, Slice> files, MetricsBuilder metrics, Function<Range, ListenableFuture<Void>> rangeReady)
    {
        return new BufferedExchangeStorageReader(
                file -> (fileOffset, length, buffer, bufferOffset) -> {
                    int start = toIntExact(fileOffset);
                    return transform(rangeReady.apply(new Range(file, start, length)), _ -> {
                        files.get(file).getBytes(start, buffer, bufferOffset, length);
                        return null;
                    }, directExecutor());
                },
                files.entrySet().stream()
                        .map(entry -> new ExchangeSourceFile(entry.getKey(), entry.getValue().length(), EXCHANGE_ID, 0, 0))
                        .collect(toImmutableList()),
                metrics,
                BLOCK_SIZE,
                MAX_PAGE_SIZE);
    }

    private record Range(URI file, int start, int length) {}

    private static class ControlledDownloads
    {
        private final Slice data;
        private final Map<Integer, SettableFuture<Void>> requests = new LinkedHashMap<>();
        private final MetricsBuilder metrics = new MetricsBuilder();

        public ControlledDownloads(Slice... pages)
        {
            data = serialize(pages);
        }

        public ExchangeStorageReader createReader()
        {
            return TestBufferedExchangeStorageReader.createReader(ImmutableMap.of(FILE, data), metrics, range -> {
                SettableFuture<Void> ready = SettableFuture.create();
                assertThat(requests.put(range.start(), ready)).isNull();
                return ready;
            });
        }

        public LongCount filesScheduled()
        {
            return (LongCount) metrics.buildMetrics().getMetrics().get(SOURCE_FILES_PROCESSED);
        }

        public void completeBuffer(int buffer)
        {
            for (int start = buffer * BUFFER_SIZE; start < min((buffer + 1) * BUFFER_SIZE, data.length()); start += BLOCK_SIZE) {
                assertThat(requests.get(start).set(null)).isTrue();
            }
        }

        public void failRange(int start)
        {
            assertThat(requests.get(start).setException(new UncheckedIOException(new NoSuchFileException(FILE.toString())))).isTrue();
        }

        public void assertRequestedOffsets(Integer... expected)
        {
            assertThat(requests.keySet()).containsExactly(expected);
        }

        public void assertCancelledOffsets(Integer... expected)
        {
            assertThat(requests.entrySet().stream()
                    .filter(entry -> entry.getValue().isCancelled())
                    .map(Map.Entry::getKey))
                    .containsExactly(expected);
        }
    }
}
