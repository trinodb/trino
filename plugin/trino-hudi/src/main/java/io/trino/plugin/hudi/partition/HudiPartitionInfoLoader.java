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
package io.trino.plugin.hudi.partition;

import io.airlift.concurrent.MoreFutures;
import io.trino.plugin.hive.ConcurrentLazyQueue;
import io.trino.plugin.hive.HivePartitionKey;
import io.trino.plugin.hive.util.AsyncQueue;
import io.trino.plugin.hudi.HudiFileStatus;
import io.trino.plugin.hudi.HudiSplit;
import io.trino.plugin.hudi.query.HudiDirectoryLister;
import io.trino.plugin.hudi.split.HudiSplitFactory;
import io.trino.spi.connector.ConnectorSplit;

import java.util.List;
import java.util.function.BooleanSupplier;

import static java.util.Objects.requireNonNull;

public class HudiPartitionInfoLoader
        implements Runnable
{
    private final HudiDirectoryLister hudiDirectoryLister;
    private final HudiSplitFactory hudiSplitFactory;
    private final AsyncQueue<ConnectorSplit> asyncQueue;
    private final ConcurrentLazyQueue<HudiPartitionInfo> partitionQueue;
    private final BooleanSupplier stopped;

    public HudiPartitionInfoLoader(
            HudiDirectoryLister hudiDirectoryLister,
            HudiSplitFactory hudiSplitFactory,
            AsyncQueue<ConnectorSplit> asyncQueue,
            ConcurrentLazyQueue<HudiPartitionInfo> partitionQueue,
            BooleanSupplier stopped)
    {
        this.hudiDirectoryLister = requireNonNull(hudiDirectoryLister, "hudiDirectoryLister is null");
        this.hudiSplitFactory = requireNonNull(hudiSplitFactory, "hudiSplitFactory is null");
        this.asyncQueue = requireNonNull(asyncQueue, "asyncQueue is null");
        this.partitionQueue = requireNonNull(partitionQueue, "partitionQueue is null");
        this.stopped = requireNonNull(stopped, "stopped is null");
    }

    @Override
    public void run()
    {
        while (!shouldStop()) {
            HudiPartitionInfo partitionInfo = partitionQueue.poll();
            if (partitionInfo == null) {
                return;
            }
            if (shouldStop()) {
                return;
            }
            generateSplitsFromPartition(partitionInfo);
        }
    }

    private void generateSplitsFromPartition(HudiPartitionInfo partitionInfo)
    {
        List<HivePartitionKey> partitionKeys = partitionInfo.getHivePartitionKeys();
        List<HudiFileStatus> partitionFiles = hudiDirectoryLister.listStatus(partitionInfo);
        for (HudiFileStatus fileStatus : partitionFiles) {
            for (HudiSplit split : hudiSplitFactory.createSplits(partitionKeys, fileStatus)) {
                if (shouldStop()) {
                    return;
                }
                MoreFutures.getFutureValue(asyncQueue.offer(split));
            }
        }
    }

    private boolean shouldStop()
    {
        return stopped.getAsBoolean() || asyncQueue.isFinished();
    }
}
