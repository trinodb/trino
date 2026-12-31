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
package io.trino.spiller;

import com.google.common.annotations.VisibleForTesting;
import com.google.common.collect.ImmutableList;
import com.google.common.util.concurrent.ListeningExecutorService;
import com.google.inject.Inject;
import io.airlift.log.Logger;
import io.trino.FeaturesConfig;
import io.trino.execution.TaskManagerConfig;
import io.trino.execution.buffer.CompressionCodec;
import io.trino.execution.buffer.PagesSerdeFactory;
import io.trino.memory.context.LocalMemoryContext;
import io.trino.operator.SpillContext;
import io.trino.spi.block.BlockEncodingSerde;
import io.trino.spi.disk.DiskSpaceManager;
import io.trino.spi.type.Type;
import jakarta.annotation.PostConstruct;
import jakarta.annotation.PreDestroy;

import javax.crypto.SecretKey;

import java.io.IOException;
import java.nio.file.DirectoryStream;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import java.util.Optional;

import static com.google.common.collect.ImmutableMap.toImmutableMap;
import static com.google.common.util.concurrent.MoreExecutors.listeningDecorator;
import static io.airlift.concurrent.Threads.daemonThreadsNamed;
import static io.trino.execution.buffer.PagesSerdes.createSpillingPagesSerdeFactory;
import static io.trino.spiller.FileSingleStreamSpiller.DISK_EXTENT;
import static io.trino.util.Ciphers.createRandomAesEncryptionKey;
import static java.nio.file.Files.delete;
import static java.nio.file.Files.getFileStore;
import static java.nio.file.Files.newDirectoryStream;
import static java.util.Objects.requireNonNull;
import static java.util.concurrent.Executors.newFixedThreadPool;

public class FileSingleStreamSpillerFactory
        implements SingleStreamSpillerFactory
{
    private static final Logger log = Logger.get(FileSingleStreamSpillerFactory.class);

    @VisibleForTesting
    static final String SPILL_FILE_PREFIX = "spill";
    @VisibleForTesting
    static final String SPILL_FILE_SUFFIX = ".bin";
    private static final String SPILL_FILE_GLOB = "spill*.bin";

    private final ListeningExecutorService executor;
    private final PagesSerdeFactory serdeFactory;
    private final Map<Path, SpillDirectory> spillDirectories;
    private final SpillerStats spillerStats;
    private final boolean spillEncryptionEnabled;
    private final int spillFileCount;
    private final SpillPathSelector spillPathSelector;

    @Inject
    public FileSingleStreamSpillerFactory(
            BlockEncodingSerde blockEncodingSerde,
            SpillerStats spillerStats,
            DiskSpaceManager diskSpaceManager,
            FeaturesConfig featuresConfig,
            NodeSpillConfig nodeSpillConfig,
            TaskManagerConfig taskManagerConfig)
    {
        this(listeningDecorator(newFixedThreadPool(
                        featuresConfig.getSpillerThreads(),
                        daemonThreadsNamed("binary-spiller-%s"))),
                requireNonNull(blockEncodingSerde, "blockEncodingSerde is null"),
                spillerStats,
                diskSpaceManager,
                featuresConfig.getSpillerSpillPaths(),
                Math.min(featuresConfig.getSpillerThreads(), taskManagerConfig.getTaskConcurrency()),
                featuresConfig.getSpillMaxUsedSpaceThreshold().toDouble(),
                nodeSpillConfig.getSpillCompressionCodec(),
                nodeSpillConfig.isSpillEncryptionEnabled());
    }

    @VisibleForTesting
    public FileSingleStreamSpillerFactory(
            ListeningExecutorService executor,
            BlockEncodingSerde blockEncodingSerde,
            SpillerStats spillerStats,
            DiskSpaceManager diskSpaceManager,
            List<Path> spillPaths,
            int spillFileCount,
            double maxUsedSpaceThreshold,
            CompressionCodec compressionCodec,
            boolean spillEncryptionEnabled)
    {
        this.serdeFactory = createSpillingPagesSerdeFactory(blockEncodingSerde, compressionCodec);
        this.executor = requireNonNull(executor, "executor is null");
        this.spillerStats = requireNonNull(spillerStats, "spillerStats cannot be null");
        requireNonNull(diskSpaceManager, "diskSpaceManager is null");
        // creates the spill paths, which the accounts need
        this.spillPathSelector = new SpillPathSelector(spillPaths, maxUsedSpaceThreshold, log);
        this.spillDirectories = spillPaths.stream()
                .distinct()
                .collect(toImmutableMap(
                        path -> path,
                        path -> new SpillDirectory(path, diskSpaceManager.createReservationAccount("spill", path, maxUsedSpaceThreshold))));
        this.spillFileCount = spillFileCount;
        this.spillEncryptionEnabled = spillEncryptionEnabled;
    }

    @PostConstruct
    public void cleanupOldSpillFiles()
    {
        spillDirectories.keySet().forEach(FileSingleStreamSpillerFactory::cleanupOldSpillFiles);
    }

    @PreDestroy
    public void destroy()
    {
        executor.shutdownNow();
        spillDirectories.values().forEach(directory -> directory.account().close());
    }

    private static void cleanupOldSpillFiles(Path path)
    {
        try (DirectoryStream<Path> stream = newDirectoryStream(path, SPILL_FILE_GLOB)) {
            stream.forEach(spillFile -> {
                try {
                    log.info("Deleting old spill file: %s", spillFile);
                    delete(spillFile);
                }
                catch (Exception e) {
                    log.warn("Could not cleanup old spill file: %s", spillFile);
                }
            });
        }
        catch (IOException e) {
            log.warn(e, "Error cleaning spill files");
        }
    }

    @Override
    public SingleStreamSpiller create(List<Type> types, SpillContext spillContext, LocalMemoryContext memoryContext, boolean parallelSpill)
    {
        Optional<SecretKey> encryptionKey = spillEncryptionEnabled ? Optional.of(createRandomAesEncryptionKey()) : Optional.empty();
        int spillFileCount = parallelSpill ? this.spillFileCount : 1;
        ImmutableList.Builder<SpillDirectory> directories = ImmutableList.builderWithExpectedSize(spillFileCount);
        for (int i = 0; i < spillFileCount; i++) {
            directories.add(nextSpillDirectory());
        }
        return new FileSingleStreamSpiller(
                serdeFactory,
                encryptionKey,
                executor,
                directories.build(),
                spillerStats,
                spillContext,
                memoryContext,
                spillPathSelector::invalidateHealth);
    }

    private SpillDirectory nextSpillDirectory()
    {
        // paths that fit a whole extent come ahead of paths with less room
        Path path = spillPathSelector.nextSpillPath(
                candidate -> hasAvailableBytes(candidate, DISK_EXTENT.toBytes()),
                candidate -> hasAvailableBytes(candidate, 1));
        return spillDirectories.get(path);
    }

    private boolean hasAvailableBytes(Path path, long bytes)
            throws IOException
    {
        // fails for a path that does not resolve to a file store, which the account reports as having no room
        getFileStore(path);
        return spillDirectories.get(path).getAvailableBytes() >= bytes;
    }

    @VisibleForTesting
    long getSpillPathCacheSize()
    {
        return spillPathSelector.healthCacheSize();
    }
}
