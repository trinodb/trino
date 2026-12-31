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
package io.trino.plugin.iceberg;

import com.google.common.util.concurrent.ListeningExecutorService;
import com.google.inject.Binder;
import com.google.inject.Key;
import com.google.inject.Module;
import com.google.inject.Provides;
import com.google.inject.Singleton;
import io.trino.spi.catalog.CatalogName;

import java.util.concurrent.ExecutorService;

import static com.google.common.util.concurrent.MoreExecutors.listeningDecorator;
import static com.google.common.util.concurrent.MoreExecutors.newDirectExecutorService;
import static io.airlift.bootstrap.ClosingBinder.closingBinder;
import static io.airlift.concurrent.Threads.daemonThreadsNamed;
import static io.airlift.concurrent.Threads.virtualThreadsNamed;
import static io.opentelemetry.context.Context.taskWrapping;
import static java.util.concurrent.Executors.newCachedThreadPool;
import static java.util.concurrent.Executors.newFixedThreadPool;
import static java.util.concurrent.Executors.newThreadPerTaskExecutor;

public class IcebergExecutorModule
        implements Module
{
    @Override
    public void configure(Binder binder)
    {
        closingBinder(binder).registerExecutor(Key.get(ExecutorService.class, ForIcebergMetadata.class));
        closingBinder(binder).registerExecutor(Key.get(ListeningExecutorService.class, ForIcebergSplitSource.class));
        closingBinder(binder).registerExecutor(Key.get(ExecutorService.class, ForIcebergSplitManager.class));
        closingBinder(binder).registerExecutor(Key.get(ExecutorService.class, ForIcebergPlanning.class));
        closingBinder(binder).registerExecutor(Key.get(ExecutorService.class, ForIcebergDeleteLoading.class));
        closingBinder(binder).registerExecutor(Key.get(ExecutorService.class, ForIcebergParquetPrefetch.class));
        closingBinder(binder).registerExecutor(Key.get(ExecutorService.class, ForIcebergWriterClose.class));
        closingBinder(binder).registerExecutor(Key.get(ExecutorService.class, ForIcebergWriterCommit.class));
    }

    @Singleton
    @Provides
    @ForIcebergMetadata
    public ExecutorService createIcebergMetadataExecutor(CatalogName catalogName, IcebergConfig config)
    {
        // Metadata enumeration is blocking object-store/catalog I/O bounded by BoundedExecutor(iceberg.metadata.parallelism),
        // so a virtual-thread-per-task executor caps thread cost while the BoundedExecutor preserves the downstream concurrency limit.
        if (config.isMetadataVirtualThreadsEnabled()) {
            return newThreadPerTaskExecutor(virtualThreadsNamed("iceberg-metadata-" + catalogName + "#v%s"));
        }
        return newCachedThreadPool(daemonThreadsNamed("iceberg-metadata-" + catalogName + "-%s"));
    }

    @Provides
    @Singleton
    @ForIcebergSplitSource
    public ListeningExecutorService createSplitSourceExecutor(CatalogName catalogName)
    {
        return listeningDecorator(taskWrapping(newCachedThreadPool(daemonThreadsNamed("iceberg-split-source-" + catalogName + "-%s"))));
    }

    @Provides
    @Singleton
    @ForIcebergSplitManager
    public ExecutorService createSplitManagerExecutor(CatalogName catalogName, IcebergConfig config)
    {
        if (config.getSplitManagerThreads() == 0) {
            // runs on the caller's thread, so trace context is preserved
            return newDirectExecutorService();
        }
        return taskWrapping(newFixedThreadPool(
                config.getSplitManagerThreads(),
                daemonThreadsNamed("iceberg-split-manager-" + catalogName + "-%s")));
    }

    @Provides
    @Singleton
    @ForIcebergPlanning
    public ExecutorService createPlanningExecutor(CatalogName catalogName, IcebergConfig config)
    {
        if (config.getPlanningThreads() == 0) {
            return newDirectExecutorService();
        }
        return newFixedThreadPool(
                config.getPlanningThreads(),
                daemonThreadsNamed("iceberg-planning-" + catalogName + "-%s"));
    }

    @Provides
    @Singleton
    @ForIcebergFileDelete
    public ExecutorService createFileDeleteExecutor(CatalogName catalogName, IcebergConfig config)
    {
        if (config.getFileDeleteThreads() == 0) {
            return newDirectExecutorService();
        }
        return newFixedThreadPool(
                config.getFileDeleteThreads(),
                daemonThreadsNamed("iceberg-file-delete-" + catalogName + "-%s"));
    }

    @Provides
    @Singleton
    @ForIcebergDeleteLoading
    public ExecutorService createDeleteLoadingExecutor(CatalogName catalogName, IcebergConfig config)
    {
        if (config.getDeleteLoadingParallelism() == 0) {
            return newDirectExecutorService();
        }
        // Delete loading only opens delete files and is primarily I/O bound; parallelism is bounded by BoundedExecutor
        return newThreadPerTaskExecutor(virtualThreadsNamed("iceberg-delete-loading-" + catalogName + "#v%s"));
    }

    @Provides
    @Singleton
    @ForIcebergParquetPrefetch
    public ExecutorService createParquetPrefetchExecutor(CatalogName catalogName)
    {
        // Each task reads one range from storage; parallelism is bounded by ParquetPrefetchLimiter
        return taskWrapping(newThreadPerTaskExecutor(virtualThreadsNamed("iceberg-parquet-prefetch-" + catalogName + "#v%s")));
    }

    @Provides
    @Singleton
    @ForIcebergWriterClose
    public ExecutorService createWriterCloseExecutor(CatalogName catalogName)
    {
        // Writer closing flushes final parts and commits objects to storage; parallelism is bounded by BoundedExecutor
        return newThreadPerTaskExecutor(virtualThreadsNamed("iceberg-writer-close-" + catalogName + "#v%s"));
    }

    @Provides
    @Singleton
    @ForIcebergWriterCommit
    public ExecutorService createWriterCommitExecutor(CatalogName catalogName)
    {
        // Sorted writers that waited for disk space merge and commit here; parallelism is bounded by BoundedExecutor
        return newCachedThreadPool(daemonThreadsNamed("iceberg-writer-commit-" + catalogName + "-%s"));
    }
}
