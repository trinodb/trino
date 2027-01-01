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
package io.trino.execution.v2.spill;

import com.google.common.annotations.VisibleForTesting;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ImmutableSet;
import com.google.errorprone.annotations.ThreadSafe;
import com.google.inject.Inject;
import io.airlift.log.Logger;
import io.airlift.units.DataSize;
import io.trino.FeaturesConfig;
import io.trino.disk.DiskDevice;
import io.trino.disk.LocalDiskDevice;
import io.trino.operator.SpillContext;
import io.trino.spi.QueryId;
import io.trino.spi.UncheckedCloseable;
import io.trino.spi.disk.DiskSpaceCacheAccount;
import io.trino.spi.disk.DiskSpaceManager;
import io.trino.spi.disk.DiskSpaceReservationAccount;
import io.trino.spi.disk.ReclaimableDiskCache;
import io.trino.spiller.NodeSpillConfig;
import io.trino.spiller.SpillPathSelector;
import jakarta.annotation.PreDestroy;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.Path;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import static com.google.common.collect.ImmutableList.toImmutableList;
import static com.google.common.math.LongMath.saturatedAdd;
import static io.airlift.units.DataSize.Unit.MEGABYTE;
import static io.trino.plugin.base.util.Closables.closeAllSuppress;
import static java.lang.Math.max;
import static java.lang.Math.min;
import static java.nio.file.Files.getFileStore;
import static java.util.Objects.requireNonNull;

/// The spill paths of a V2 spill storage, and how much more the node's
/// [DiskSpaceManager] lets spill and the block cache write to them.
@ThreadSafe
final class SpillDisks
        implements UncheckedCloseable
{
    private static final Logger log = Logger.get(SpillDisks.class);

    // Room for at least a shared output segment of the default size
    private static final long USEFUL_BYTES = DataSize.of(16, MEGABYTE).toBytes();

    private final SpillPathSelector spillPaths;
    private final DiskSpaceManager diskSpaceManager;
    private final double maxUsedSpaceThreshold;
    private final long maxSpillBytes;
    private final Map<Path, Disk> disksByPath;
    // Paths on the same disk count once.
    private final List<Disk> disks;

    /// Creates the paths that do not exist yet. Without any, the worker has no
    /// local disk for spill.
    @Inject
    public SpillDisks(DiskSpaceManager diskSpaceManager, FeaturesConfig featuresConfig, NodeSpillConfig nodeSpillConfig)
    {
        this(diskSpaceManager,
                LocalDiskDevice::resolve,
                featuresConfig.getSpillerSpillPaths(),
                featuresConfig.getSpillMaxUsedSpaceThreshold().toDouble(),
                nodeSpillConfig.getMaxSpillPerNode());
    }

    /// @param maxUsedSpaceThreshold the share of a disk that may be in use
    /// @param maxSpillPerNode the most that all spill on the disks may take
    @VisibleForTesting
    SpillDisks(DiskSpaceManager diskSpaceManager, DiskDevice.Resolver deviceResolver, List<Path> spillPaths, double maxUsedSpaceThreshold, DataSize maxSpillPerNode)
    {
        this.diskSpaceManager = requireNonNull(diskSpaceManager, "diskSpaceManager is null");
        this.maxUsedSpaceThreshold = maxUsedSpaceThreshold;
        this.maxSpillBytes = maxSpillPerNode.toBytes();
        requireNonNull(deviceResolver, "deviceResolver is null");
        // creates the spill paths, which the accounts need
        this.spillPaths = new SpillPathSelector(spillPaths, log);
        Map<Object, Disk> disksByDevice = new LinkedHashMap<>();
        ImmutableMap.Builder<Path, Disk> disksByPath = ImmutableMap.builder();
        for (Path path : ImmutableSet.copyOf(spillPaths)) {
            disksByPath.put(path, disksByDevice.computeIfAbsent(resolveDevice(deviceResolver, path), _ -> new Disk(path, createAccount(path))));
        }
        this.disksByPath = disksByPath.buildOrThrow();
        this.disks = ImmutableList.copyOf(disksByDevice.values());
    }

    private static Object resolveDevice(DiskDevice.Resolver deviceResolver, Path path)
    {
        try {
            return deviceResolver.resolve(path).key();
        }
        catch (IOException e) {
            throw new UncheckedIOException("Cannot resolve device for " + path, e);
        }
    }

    boolean isEmpty()
    {
        return disks.isEmpty();
    }

    /// How much more spill fits on the disks, counting the space that caches on
    /// them would give back. A disk that is full or cannot be read adds nothing.
    /// May read the disks.
    long headroomBytes()
    {
        long headroomBytes = 0;
        for (Disk disk : disks) {
            headroomBytes = saturatedAdd(headroomBytes, disk.account().getAvailableBytes());
        }
        return headroomBytes;
    }

    /// The next healthy path with room, or throw when there is none. May read the disks.
    Path nextPath()
    {
        long roomiestBytes = disks.stream()
                .mapToLong(disk -> disk.account().getAvailableBytes())
                .max()
                .orElse(0);
        // Runs that open together must not all start on a disk that is nearly full while another one has room for them.
        // Room beyond what the node may spill makes no difference.
        long enoughBytes = max(min(roomiestBytes, maxSpillBytes) / 2, 1);
        return spillPaths.nextSpillPath(
                path -> hasAvailableBytes(path, enoughBytes),
                // The roomiest disk may be unhealthy, and no other disk may have half as much room
                path -> hasAvailableBytes(path, USEFUL_BYTES),
                path -> hasAvailableBytes(path, 1));
    }

    private boolean hasAvailableBytes(Path path, long bytes)
            throws IOException
    {
        // fails for a path that does not resolve to a file store, which the account reports as having no room
        getFileStore(path);
        return disksByPath.get(path).account().getAvailableBytes() >= bytes;
    }

    /// One directory on each disk.
    List<Path> directories()
    {
        return disks.stream()
                .map(Disk::directory)
                .collect(toImmutableList());
    }

    /// Open an account for the part of a cache that is on the disk of `directory`. The caller closes it.
    DiskSpaceCacheAccount openCacheAccount(Path directory, long maxBytes, ReclaimableDiskCache cache)
    {
        return diskSpaceManager.createCacheAccount("tiered-spill-cache", directory, maxBytes, cache);
    }

    /// Open an account for one file in `path`. The caller closes it once the file is deleted.
    DiskSpaceReservationAccount openAccount(Path path)
    {
        // The manager knows the directory of the open account, so it does not look for the device again.
        return createAccount(disksByPath.get(path).directory());
    }

    private DiskSpaceReservationAccount createAccount(Path directory)
    {
        return diskSpaceManager.createReservationAccount("v2-spill", directory, maxUsedSpaceThreshold);
    }

    /// Create an empty file in `directory`. The file owns `spillContext`, which is closed here if there is no file.
    LocalSpillFile createFile(Path directory, QueryId queryId, SpillContext spillContext)
    {
        try {
            return LocalSpillFile.create(spillPaths, directory, queryId, spillContext);
        }
        catch (Throwable failure) {
            closeAllSuppress(failure, spillContext);
            throw failure;
        }
    }

    @PreDestroy
    @Override
    public void close()
    {
        disks.forEach(disk -> disk.account().close());
    }

    /// The account never reserves anything. It tells how much room the disk has.
    private record Disk(Path directory, DiskSpaceReservationAccount account) {}
}
