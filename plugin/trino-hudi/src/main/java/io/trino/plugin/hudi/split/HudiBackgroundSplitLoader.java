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
package io.trino.plugin.hudi.split;

import com.google.common.collect.AbstractIterator;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import com.google.common.util.concurrent.Futures;
import com.google.common.util.concurrent.ListenableFuture;
import io.trino.filesystem.cache.SplitAffinityProvider;
import io.trino.metastore.HiveMetastore;
import io.trino.metastore.Partition;
import io.trino.metastore.Table;
import io.trino.plugin.hive.ConcurrentLazyQueue;
import io.trino.plugin.hive.util.AsyncQueue;
import io.trino.plugin.hudi.HudiTableHandle;
import io.trino.plugin.hudi.partition.HudiPartitionInfo;
import io.trino.plugin.hudi.partition.HudiPartitionInfoLoader;
import io.trino.plugin.hudi.query.HudiDirectoryLister;
import io.trino.spi.TrinoException;
import io.trino.spi.connector.ConnectorSession;
import io.trino.spi.connector.ConnectorSplit;

import java.util.ArrayList;
import java.util.HashSet;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Executor;
import java.util.function.Consumer;

import static com.google.common.collect.Iterators.concat;
import static com.google.common.collect.Iterators.transform;
import static com.google.common.util.concurrent.MoreExecutors.directExecutor;
import static io.airlift.concurrent.MoreFutures.addExceptionCallback;
import static io.trino.plugin.hudi.HudiErrorCode.HUDI_CANNOT_OPEN_SPLIT;
import static io.trino.plugin.hudi.HudiSessionProperties.getSplitGeneratorParallelism;
import static io.trino.plugin.hudi.partition.HiveHudiPartitionInfo.NON_PARTITION;
import static java.lang.Math.min;
import static java.util.Objects.requireNonNull;
import static java.util.Objects.requireNonNullElse;

public class HudiBackgroundSplitLoader
        implements Runnable
{
    private static final int MIN_PARTITION_BATCH_SIZE = 10;
    private static final int MAX_PARTITION_BATCH_SIZE = 100;

    private final HiveMetastore metastore;
    private final Table table;
    private final HudiDirectoryLister hudiDirectoryLister;
    private final AsyncQueue<ConnectorSplit> asyncQueue;
    private final Executor splitGeneratorExecutor;
    private final int splitGeneratorNumThreads;
    private final HudiSplitFactory hudiSplitFactory;
    private final List<String> partitions;
    private final Consumer<Throwable> errorListener;
    private volatile boolean stopped;

    public HudiBackgroundSplitLoader(
            ConnectorSession session,
            HiveMetastore metastore,
            Table table,
            HudiTableHandle tableHandle,
            HudiDirectoryLister hudiDirectoryLister,
            AsyncQueue<ConnectorSplit> asyncQueue,
            Executor splitGeneratorExecutor,
            HudiSplitWeightProvider hudiSplitWeightProvider,
            SplitAffinityProvider splitAffinityProvider,
            List<String> partitions,
            Consumer<Throwable> errorListener)
    {
        this.metastore = requireNonNull(metastore, "metastore is null");
        this.table = requireNonNull(table, "table is null");
        this.hudiDirectoryLister = requireNonNull(hudiDirectoryLister, "hudiDirectoryLister is null");
        this.asyncQueue = requireNonNull(asyncQueue, "asyncQueue is null");
        this.splitGeneratorExecutor = requireNonNull(splitGeneratorExecutor, "splitGeneratorExecutorService is null");
        this.splitGeneratorNumThreads = getSplitGeneratorParallelism(session);
        this.hudiSplitFactory = new HudiSplitFactory(tableHandle, hudiSplitWeightProvider, splitAffinityProvider);
        this.partitions = ImmutableList.copyOf(requireNonNull(partitions, "partitions is null"));
        this.errorListener = requireNonNull(errorListener, "errorListener is null");
    }

    @Override
    public void run()
    {
        if (partitions.isEmpty()) {
            asyncQueue.finish();
            return;
        }

        ConcurrentLazyQueue<HudiPartitionInfo> partitionQueue = new ConcurrentLazyQueue<>(createPartitionIterator());
        int workerCount = min(splitGeneratorNumThreads, partitions.size());
        List<ListenableFuture<Void>> splitGeneratorFutures = new ArrayList<>(workerCount);

        // Start a number of partition split generators to generate the splits in parallel
        for (int i = 0; i < workerCount; i++) {
            HudiPartitionInfoLoader generator = new HudiPartitionInfoLoader(
                    hudiDirectoryLister,
                    hudiSplitFactory,
                    asyncQueue,
                    partitionQueue,
                    () -> stopped);
            ListenableFuture<Void> future = Futures.submit(generator, splitGeneratorExecutor);
            addExceptionCallback(future, throwable -> {
                stop();
                errorListener.accept(throwable);
            });
            splitGeneratorFutures.add(future);
        }

        try {
            // Wait for all split generators to finish
            Futures.whenAllComplete(splitGeneratorFutures)
                    .run(asyncQueue::finish, directExecutor())
                    .get();
        }
        catch (InterruptedException | ExecutionException e) {
            if (e instanceof InterruptedException) {
                Thread.currentThread().interrupt();
            }
            throw new TrinoException(HUDI_CANNOT_OPEN_SPLIT, "Error generating Hudi split", e);
        }
    }

    public void stop()
    {
        stopped = true;
    }

    private Iterator<HudiPartitionInfo> createPartitionIterator()
    {
        Iterator<NamedPartitionInfo> matchingPartitions = new AbstractIterator<>()
        {
            private final Iterator<String> partitionNames = partitions.iterator();
            private final Set<String> seenPartitionNames = new HashSet<>();

            @Override
            protected NamedPartitionInfo computeNext()
            {
                while (partitionNames.hasNext()) {
                    String partitionName = partitionNames.next();
                    if (!seenPartitionNames.add(partitionName)) {
                        continue;
                    }
                    Optional<HudiPartitionInfo> partitionInfo = hudiDirectoryLister.getPartitionInfo(partitionName);
                    if (partitionInfo.isEmpty()) {
                        continue;
                    }
                    HudiPartitionInfo info = partitionInfo.get();
                    if (partitionName.equals(NON_PARTITION) || info.doesMatchPredicates()) {
                        return new NamedPartitionInfo(partitionName, info);
                    }
                }
                return endOfData();
            }
        };

        if (table.getPartitionColumns().isEmpty()) {
            return transform(matchingPartitions, NamedPartitionInfo::partitionInfo);
        }

        Iterator<List<NamedPartitionInfo>> partitionBatches = partitionExponentially(
                matchingPartitions,
                MIN_PARTITION_BATCH_SIZE,
                MAX_PARTITION_BATCH_SIZE);
        return concat(transform(partitionBatches, batch -> loadPartitionBatch(batch).iterator()));
    }

    private List<HudiPartitionInfo> loadPartitionBatch(List<NamedPartitionInfo> batch)
    {
        ImmutableList.Builder<String> partitionNamesToLoadBuilder = ImmutableList.builderWithExpectedSize(batch.size());
        for (NamedPartitionInfo entry : batch) {
            if (!entry.partitionName().equals(NON_PARTITION)) {
                partitionNamesToLoadBuilder.add(entry.partitionName());
            }
        }
        List<String> partitionNamesToLoad = partitionNamesToLoadBuilder.build();

        Map<String, Optional<Partition>> loadedPartitions = ImmutableMap.of();
        if (!partitionNamesToLoad.isEmpty()) {
            loadedPartitions = metastore.getPartitionsByNames(table, partitionNamesToLoad);
        }

        ImmutableList.Builder<HudiPartitionInfo> results = ImmutableList.builderWithExpectedSize(batch.size());
        for (NamedPartitionInfo entry : batch) {
            if (!entry.partitionName().equals(NON_PARTITION)) {
                Optional<Partition> partition = requireNonNullElse(loadedPartitions.get(entry.partitionName()), Optional.empty());
                entry.partitionInfo().loadPartitionInfo(partition);
            }
            results.add(entry.partitionInfo());
        }
        return results.build();
    }

    private static <T> Iterator<List<T>> partitionExponentially(Iterator<T> values, int minBatchSize, int maxBatchSize)
    {
        return new AbstractIterator<>()
        {
            private int currentSize = minBatchSize;

            @Override
            protected List<T> computeNext()
            {
                if (!values.hasNext()) {
                    return endOfData();
                }

                int count = 0;
                ImmutableList.Builder<T> builder = ImmutableList.builderWithExpectedSize(currentSize);
                while (values.hasNext() && count < currentSize) {
                    builder.add(values.next());
                    count++;
                }

                currentSize = min(maxBatchSize, currentSize * 2);
                return builder.build();
            }
        };
    }

    private record NamedPartitionInfo(String partitionName, HudiPartitionInfo partitionInfo) {}
}
