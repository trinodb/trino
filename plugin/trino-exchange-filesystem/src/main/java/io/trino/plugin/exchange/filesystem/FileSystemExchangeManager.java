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
import com.google.common.collect.Lists;
import com.google.common.util.concurrent.Futures;
import com.google.common.util.concurrent.ListenableFuture;
import com.google.inject.Inject;
import io.airlift.bootstrap.LifeCycleManager;
import io.airlift.log.Logger;
import io.opentelemetry.api.trace.Tracer;
import io.trino.spi.QueryId;
import io.trino.spi.TrinoException;
import io.trino.spi.exchange.Exchange;
import io.trino.spi.exchange.ExchangeContext;
import io.trino.spi.exchange.ExchangeManager;
import io.trino.spi.exchange.ExchangeOrphanCleanup;
import io.trino.spi.exchange.ExchangeSink;
import io.trino.spi.exchange.ExchangeSinkInstanceHandle;
import io.trino.spi.exchange.ExchangeSource;
import jakarta.annotation.PreDestroy;

import java.net.URI;
import java.util.Iterator;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Predicate;

import static com.google.common.collect.ImmutableList.toImmutableList;
import static com.google.common.util.concurrent.Futures.getDone;
import static com.google.common.util.concurrent.Futures.immediateVoidFuture;
import static com.google.common.util.concurrent.MoreExecutors.directExecutor;
import static io.airlift.concurrent.MoreFutures.toCompletableFuture;
import static io.airlift.concurrent.Threads.daemonThreadsNamed;
import static io.trino.plugin.exchange.filesystem.FileSystemExchange.extractQueryId;
import static io.trino.plugin.exchange.filesystem.FileSystemExchangeErrorCode.MAX_OUTPUT_PARTITION_COUNT_EXCEEDED;
import static java.lang.Math.toIntExact;
import static java.lang.String.format;
import static java.util.Objects.requireNonNull;
import static java.util.concurrent.Executors.newCachedThreadPool;

public class FileSystemExchangeManager
        implements ExchangeManager, ExchangeOrphanCleanup
{
    private static final Logger log = Logger.get(FileSystemExchangeManager.class);

    public static final String PATH_SEPARATOR = "/";

    private final LifeCycleManager lifeCycleManager;
    private final FileSystemExchangeStorage exchangeStorage;
    private final FileSystemExchangeStats stats;
    private final Tracer tracer;
    private final List<URI> baseDirectories;
    private final int maxPageStorageSizeInBytes;
    private final int exchangeSinkBufferPoolMinSize;
    private final int exchangeSinkBuffersPerPartition;
    private final long exchangeSinkMaxFileSizeInBytes;
    private final int exchangeSourceConcurrentReaders;
    private final int exchangeSourceMaxFilesPerReader;
    private final int maxOutputPartitionCount;
    private final int exchangeFileListingParallelism;
    private final long exchangeSourceHandleTargetDataSizeInBytes;
    private final ExecutorService executor;

    @Inject
    public FileSystemExchangeManager(
            LifeCycleManager lifeCycleManager,
            FileSystemExchangeStorage exchangeStorage,
            FileSystemExchangeStats stats,
            FileSystemExchangeConfig fileSystemExchangeConfig,
            Tracer tracer)
    {
        this.lifeCycleManager = requireNonNull(lifeCycleManager, "lifeCycleManager is null");
        this.exchangeStorage = requireNonNull(exchangeStorage, "exchangeStorage is null");
        this.stats = requireNonNull(stats, "stats is null");
        this.baseDirectories = ImmutableList.copyOf(requireNonNull(fileSystemExchangeConfig.getBaseDirectories(), "baseDirectories is null"));
        this.maxPageStorageSizeInBytes = toIntExact(fileSystemExchangeConfig.getMaxPageStorageSize().toBytes());
        this.tracer = requireNonNull(tracer, "tracer is null");
        this.exchangeSinkBufferPoolMinSize = fileSystemExchangeConfig.getExchangeSinkBufferPoolMinSize();
        this.exchangeSinkBuffersPerPartition = fileSystemExchangeConfig.getExchangeSinkBuffersPerPartition();
        this.exchangeSinkMaxFileSizeInBytes = fileSystemExchangeConfig.getExchangeSinkMaxFileSize().toBytes();
        this.exchangeSourceConcurrentReaders = fileSystemExchangeConfig.getExchangeSourceConcurrentReaders();
        this.exchangeSourceMaxFilesPerReader = fileSystemExchangeConfig.getExchangeSourceMaxFilesPerReader();
        this.maxOutputPartitionCount = fileSystemExchangeConfig.getMaxOutputPartitionCount();
        this.exchangeFileListingParallelism = fileSystemExchangeConfig.getExchangeFileListingParallelism();
        this.exchangeSourceHandleTargetDataSizeInBytes = fileSystemExchangeConfig.getExchangeSourceHandleTargetDataSize().toBytes();
        this.executor = newCachedThreadPool(daemonThreadsNamed("exchange-source-handles-creation-%s"));
    }

    @PreDestroy
    public void destroy()
    {
        executor.shutdownNow();
    }

    @Override
    public Exchange createExchange(ExchangeContext context, int outputPartitionCount, boolean preserveOrderWithinPartition)
    {
        if (outputPartitionCount > maxOutputPartitionCount) {
            throw new TrinoException(
                    MAX_OUTPUT_PARTITION_COUNT_EXCEEDED,
                    format("Max number of output partitions exceeded for exchange '%s'. Allowed: %s. Requested: %s.", context.getExchangeId(), maxOutputPartitionCount, outputPartitionCount));
        }

        return new FileSystemExchange(
                baseDirectories,
                exchangeStorage,
                stats,
                tracer,
                context,
                outputPartitionCount,
                preserveOrderWithinPartition,
                exchangeFileListingParallelism,
                exchangeSourceHandleTargetDataSizeInBytes,
                executor);
    }

    @Override
    public ExchangeSink createSink(ExchangeSinkInstanceHandle handle)
    {
        FileSystemExchangeSinkInstanceHandle instanceHandle = (FileSystemExchangeSinkInstanceHandle) handle;
        return new FileSystemExchangeSink(
                exchangeStorage,
                stats,
                instanceHandle.getOutputDirectory(),
                instanceHandle.getOutputPartitionCount(),
                instanceHandle.isPreserveOrderWithinPartition(),
                maxPageStorageSizeInBytes,
                exchangeSinkBufferPoolMinSize,
                exchangeSinkBuffersPerPartition,
                exchangeSinkMaxFileSizeInBytes);
    }

    @Override
    public ExchangeSource createSource()
    {
        return new FileSystemExchangeSource(
                exchangeStorage,
                stats,
                maxPageStorageSizeInBytes,
                exchangeSourceConcurrentReaders,
                exchangeSourceMaxFilesPerReader);
    }

    @Override
    public boolean supportsConcurrentReadAndWrite()
    {
        return false;
    }

    @Override
    public void shutdown()
    {
        lifeCycleManager.stop();
    }

    @Override
    public CompletableFuture<Void> deleteOrphanedData(Predicate<QueryId> isOrphaned)
    {
        requireNonNull(isOrphaned, "isOrphaned is null");
        List<ListenableFuture<Void>> futures = baseDirectories.stream()
                .map(baseDirectory -> deleteOrphanedData(baseDirectory, isOrphaned))
                .collect(toImmutableList());
        return toCompletableFuture(Futures.whenAllComplete(futures).call(() -> {
            RuntimeException failure = null;
            for (int i = 0; i < futures.size(); i++) {
                try {
                    getDone(futures.get(i));
                }
                catch (ExecutionException e) {
                    RuntimeException baseDirectoryFailure = new RuntimeException("Failed to delete orphaned exchange data in " + baseDirectories.get(i), e.getCause());
                    if (failure == null) {
                        failure = baseDirectoryFailure;
                    }
                    else {
                        failure.addSuppressed(baseDirectoryFailure);
                    }
                }
            }
            if (failure != null) {
                throw failure;
            }
            return null;
        }, directExecutor()));
    }

    private ListenableFuture<Void> deleteOrphanedData(URI baseDirectory, Predicate<QueryId> isOrphaned)
    {
        return Futures.transformAsync(
                exchangeStorage.listDirectories(baseDirectory),
                directories -> {
                    List<URI> orphanedDirectories = directories.stream()
                            .filter(directory -> extractQueryId(directory).filter(isOrphaned).isPresent())
                            .collect(toImmutableList());
                    if (orphanedDirectories.isEmpty()) {
                        return immediateVoidFuture();
                    }

                    List<List<URI>> batches = Lists.partition(orphanedDirectories, exchangeFileListingParallelism);
                    AtomicInteger deletedCount = new AtomicInteger();
                    AtomicInteger failedBatchCount = new AtomicInteger();
                    AtomicReference<Throwable> failure = new AtomicReference<>();
                    return Futures.transform(
                            deleteInBatches(batches.iterator(), deletedCount, failedBatchCount, failure),
                            _ -> {
                                if (deletedCount.get() > 0) {
                                    log.info("Deleted %s orphaned exchange directories in %s", deletedCount.get(), baseDirectory);
                                }
                                if (failure.get() != null) {
                                    throw new RuntimeException(format("Failed to delete orphaned exchange directories in %s of %s batches", failedBatchCount.get(), batches.size()), failure.get());
                                }
                                return null;
                            },
                            directExecutor());
                },
                directExecutor());
    }

    private ListenableFuture<Void> deleteInBatches(Iterator<List<URI>> batches, AtomicInteger deletedCount, AtomicInteger failedBatchCount, AtomicReference<Throwable> firstFailure)
    {
        if (!batches.hasNext()) {
            return immediateVoidFuture();
        }
        List<URI> batch = batches.next();
        ListenableFuture<Void> deleteFuture = Futures.transform(
                Futures.submitAsync(() -> exchangeStorage.deleteRecursively(batch), directExecutor()),
                _ -> {
                    deletedCount.addAndGet(batch.size());
                    return null;
                },
                directExecutor());
        ListenableFuture<Void> batchFuture = Futures.catching(
                deleteFuture,
                Exception.class,
                e -> {
                    failedBatchCount.incrementAndGet();
                    firstFailure.compareAndSet(null, e);
                    return null;
                },
                directExecutor());
        return Futures.transformAsync(batchFuture, _ -> deleteInBatches(batches, deletedCount, failedBatchCount, firstFailure), executor);
    }
}
