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
import com.google.common.collect.ImmutableSet;
import com.google.common.util.concurrent.ListenableFuture;
import com.google.common.util.concurrent.SettableFuture;
import io.airlift.slice.Slice;
import io.trino.plugin.exchange.filesystem.FileSystemExchangeSourceHandle.SourceFile;
import io.trino.plugin.exchange.filesystem.local.LocalFileSystemExchangeStorage;
import io.trino.spi.TrinoException;
import io.trino.spi.exchange.ExchangeId;
import io.trino.spi.exchange.ExchangeSourceOutputSelector;
import org.junit.jupiter.api.Test;

import java.net.URI;
import java.nio.file.Path;
import java.util.ArrayDeque;
import java.util.List;
import java.util.Queue;
import java.util.concurrent.CompletableFuture;

import static com.google.common.util.concurrent.Futures.immediateVoidFuture;
import static io.airlift.slice.Slices.utf8Slice;
import static io.trino.spi.StandardErrorCode.EXCHANGE_DATA_UNRECOVERABLE;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

public class TestFileSystemExchangeSource
{
    @Test
    public void testIsBlockedNonCancellable()
    {
        try (FileSystemExchangeSource source = new FileSystemExchangeSource(
                new LocalFileSystemExchangeStorage(),
                new FileSystemExchangeStats(),
                1024,
                2,
                1)) {
            CompletableFuture<Void> first = source.isBlocked();
            CompletableFuture<Void> second = source.isBlocked();
            assertThat(first)
                    .isNotDone()
                    .isNotCancelled();
            assertThat(second)
                    .isNotDone()
                    .isNotCancelled();

            first.cancel(true);
            assertThat(first)
                    .isDone()
                    .isCancelled();
            assertThat(second)
                    .isNotDone()
                    .isNotCancelled();

            CompletableFuture<Void> third = source.isBlocked();
            assertThat(third)
                    .isNotDone()
                    .isNotCancelled();
        }
    }

    @Test
    public void testMissingFileIsUnrecoverable()
    {
        ExchangeId exchangeId = new ExchangeId("exchange");
        Path missingFile = Path.of(System.getProperty("java.io.tmpdir"), "missing-exchange-" + System.nanoTime(), "0_0_0.data");
        try (FileSystemExchangeSource source = new FileSystemExchangeSource(
                new LocalFileSystemExchangeStorage(),
                new FileSystemExchangeStats(),
                1024,
                1,
                1)) {
            source.setOutputSelector(ExchangeSourceOutputSelector.builder(ImmutableSet.of(exchangeId))
                    .include(exchangeId, 0, 0)
                    .setPartitionCount(exchangeId, 1)
                    .setFinal()
                    .build());
            source.addSourceHandles(ImmutableList.of(new FileSystemExchangeSourceHandle(
                    exchangeId,
                    0,
                    ImmutableList.of(new SourceFile(missingFile.toUri().toString(), 16, 0, 0)))));
            source.noMoreSourceHandles();

            assertThatThrownBy(source::read)
                    .isInstanceOfSatisfying(TrinoException.class, exception ->
                            assertThat(exception.getErrorCode()).isEqualTo(EXCHANGE_DATA_UNRECOVERABLE.toErrorCode()))
                    .hasMessage("Exchange source data is gone");
        }
    }

    @Test
    public void testNotBlockedOnlyByFinishedReaders()
    {
        ExchangeId exchangeId = new ExchangeId("exchange");
        Slice firstPage = utf8Slice("first");
        Slice secondPage = utf8Slice("second");
        SettableFuture<Void> secondReaderBlocked = SettableFuture.create();
        TestingExchangeStorage storage = new TestingExchangeStorage(
                new TestingExchangeStorageReader(immediateVoidFuture(), firstPage),
                new TestingExchangeStorageReader(secondReaderBlocked, secondPage));
        try (FileSystemExchangeSource source = new FileSystemExchangeSource(storage, new FileSystemExchangeStats(), 1024, 2, 1)) {
            source.setOutputSelector(ExchangeSourceOutputSelector.builder(ImmutableSet.of(exchangeId))
                    .include(exchangeId, 0, 0)
                    .include(exchangeId, 1, 0)
                    .setPartitionCount(exchangeId, 2)
                    .setFinal()
                    .build());
            source.addSourceHandles(ImmutableList.of(
                    new FileSystemExchangeSourceHandle(exchangeId, 0, ImmutableList.of(new SourceFile("file:///0_0_0.data", 16, 0, 0))),
                    new FileSystemExchangeSourceHandle(exchangeId, 1, ImmutableList.of(new SourceFile("file:///1_0_0.data", 16, 1, 0)))));
            source.noMoreSourceHandles();

            assertThat(source.isBlocked()).isDone();
            assertThat(source.read()).isEqualTo(firstPage);

            // the first reader is finished, and the second one is blocked, so the source must be blocked
            CompletableFuture<Void> blocked = source.isBlocked();
            assertThat(blocked).isNotDone();
            assertThat(source.read()).isNull();

            secondReaderBlocked.set(null);
            assertThat(blocked).isDone();
            assertThat(source.read()).isEqualTo(secondPage);
            assertThat(source.isFinished()).isTrue();
        }
    }

    @Test
    public void testBlockedOnFilesAfterAllReadersFinished()
    {
        ExchangeId exchangeId = new ExchangeId("exchange");
        Slice firstPage = utf8Slice("first");
        Slice secondPage = utf8Slice("second");
        TestingExchangeStorage storage = new TestingExchangeStorage(
                new TestingExchangeStorageReader(immediateVoidFuture(), firstPage),
                new TestingExchangeStorageReader(immediateVoidFuture(), secondPage));
        try (FileSystemExchangeSource source = new FileSystemExchangeSource(storage, new FileSystemExchangeStats(), 1024, 2, 1)) {
            source.setOutputSelector(ExchangeSourceOutputSelector.builder(ImmutableSet.of(exchangeId))
                    .include(exchangeId, 0, 0)
                    .include(exchangeId, 1, 0)
                    .setPartitionCount(exchangeId, 2)
                    .setFinal()
                    .build());
            source.addSourceHandles(ImmutableList.of(
                    new FileSystemExchangeSourceHandle(exchangeId, 0, ImmutableList.of(new SourceFile("file:///0_0_0.data", 16, 0, 0)))));

            assertThat(source.isBlocked()).isDone();
            assertThat(source.read()).isEqualTo(firstPage);

            // all readers are finished, but more source handles may still arrive, so the source must be blocked
            CompletableFuture<Void> blocked = source.isBlocked();
            assertThat(blocked).isNotDone();
            assertThat(source.read()).isNull();
            assertThat(source.isFinished()).isFalse();

            source.addSourceHandles(ImmutableList.of(
                    new FileSystemExchangeSourceHandle(exchangeId, 1, ImmutableList.of(new SourceFile("file:///1_0_0.data", 16, 1, 0)))));
            assertThat(blocked).isDone();
            assertThat(source.read()).isEqualTo(secondPage);

            blocked = source.isBlocked();
            assertThat(blocked).isNotDone();

            source.noMoreSourceHandles();
            assertThat(blocked).isDone();
            assertThat(source.isFinished()).isTrue();
        }
    }

    @Test
    public void testCloseUnblocksSourceBlockedOnFiles()
    {
        ExchangeId exchangeId = new ExchangeId("exchange");
        FileSystemExchangeSource source = new FileSystemExchangeSource(new TestingExchangeStorage(), new FileSystemExchangeStats(), 1024, 2, 1);
        source.setOutputSelector(ExchangeSourceOutputSelector.builder(ImmutableSet.of(exchangeId))
                .include(exchangeId, 0, 0)
                .setPartitionCount(exchangeId, 1)
                .setFinal()
                .build());

        // more source handles may still arrive, so the source must be blocked
        CompletableFuture<Void> blocked = source.isBlocked();
        assertThat(blocked).isNotDone();

        source.close();
        assertThat(blocked).isDone();
        assertThat(source.isFinished()).isTrue();
    }

    private static class TestingExchangeStorage
            implements FileSystemExchangeStorage
    {
        private final Queue<ExchangeStorageReader> readers;

        public TestingExchangeStorage(ExchangeStorageReader... readers)
        {
            this.readers = new ArrayDeque<>(ImmutableList.copyOf(readers));
        }

        @Override
        public void createDirectories(URI dir)
        {
            throw new UnsupportedOperationException();
        }

        @Override
        public ExchangeStorageReader createExchangeStorageReader(List<ExchangeSourceFile> sourceFiles, int maxPageStorageSize, MetricsBuilder metricsBuilder)
        {
            return readers.remove();
        }

        @Override
        public ExchangeStorageWriter createExchangeStorageWriter(URI file)
        {
            throw new UnsupportedOperationException();
        }

        @Override
        public ListenableFuture<Void> createEmptyFile(URI file)
        {
            throw new UnsupportedOperationException();
        }

        @Override
        public ListenableFuture<Void> deleteRecursively(List<URI> directories)
        {
            throw new UnsupportedOperationException();
        }

        @Override
        public ListenableFuture<List<FileStatus>> listFilesRecursively(URI dir)
        {
            throw new UnsupportedOperationException();
        }

        @Override
        public int getWriteBufferSize()
        {
            return 0;
        }

        @Override
        public void close() {}
    }

    private static class TestingExchangeStorageReader
            implements ExchangeStorageReader
    {
        private final ListenableFuture<Void> blocked;
        private Slice page;

        public TestingExchangeStorageReader(ListenableFuture<Void> blocked, Slice page)
        {
            this.blocked = blocked;
            this.page = page;
        }

        @Override
        public synchronized Slice read()
        {
            if (!blocked.isDone()) {
                return null;
            }
            // like the real readers, the reader closes itself once all data is consumed
            Slice result = page;
            page = null;
            return result;
        }

        @Override
        public ListenableFuture<Void> isBlocked()
        {
            if (isFinished()) {
                return immediateVoidFuture();
            }
            return blocked;
        }

        @Override
        public long getRetainedSize()
        {
            return 0;
        }

        @Override
        public synchronized boolean isFinished()
        {
            return page == null;
        }

        @Override
        public synchronized void close()
        {
            page = null;
        }
    }
}
