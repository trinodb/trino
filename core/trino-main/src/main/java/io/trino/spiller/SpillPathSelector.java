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
import com.google.common.cache.CacheBuilder;
import com.google.common.cache.CacheLoader;
import com.google.common.collect.ImmutableList;
import com.google.errorprone.annotations.concurrent.GuardedBy;
import io.airlift.log.Logger;
import io.trino.cache.NonKeyEvictableLoadingCache;
import io.trino.spi.TrinoException;

import java.io.IOException;
import java.nio.file.FileStore;
import java.nio.file.Path;
import java.time.Duration;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static io.trino.FeaturesConfig.SPILLER_SPILL_PATH;
import static io.trino.cache.SafeCaches.buildNonEvictableCacheWithWeakInvalidateAll;
import static io.trino.spi.StandardErrorCode.OUT_OF_SPILL_SPACE;
import static java.nio.file.Files.createDirectories;
import static java.nio.file.Files.createTempFile;
import static java.nio.file.Files.deleteIfExists;
import static java.nio.file.Files.getFileStore;
import static java.nio.file.Files.isExecutable;
import static java.nio.file.Files.isReadable;
import static java.nio.file.Files.isWritable;
import static java.util.Objects.requireNonNull;

/// Picks the spill path for each new spill file, in turn among the paths
/// that have free space and pass a cached health check.
public final class SpillPathSelector
{
    private static final Duration SPILL_PATH_HEALTH_EXPIRY_INTERVAL = Duration.ofMinutes(5);

    private final List<Path> spillPaths;
    private final double maxUsedSpaceThreshold;
    private final Logger log;
    private final NonKeyEvictableLoadingCache<Path, Boolean> spillPathHealthCache;
    @GuardedBy("this")
    private int roundRobinIndex;
    @GuardedBy("this")
    private final Map<Path, IOException> freeSpaceFailures = new HashMap<>();

    /// Health check failures log under the caller's logger, so each spiller keeps its own logger name.
    public SpillPathSelector(List<Path> spillPaths, double maxUsedSpaceThreshold, Logger log)
    {
        requireNonNull(spillPaths, "spillPaths is null");
        this.spillPaths = ImmutableList.copyOf(spillPaths);
        spillPaths.forEach(path -> {
            try {
                createDirectories(path);
            }
            catch (IOException e) {
                throw new IllegalArgumentException("could not create spill path %s; adjust %s config property or filesystem permissions".formatted(path, SPILLER_SPILL_PATH), e);
            }
            if (!isAccessible(path)) {
                throw new IllegalArgumentException("spill path %s is not accessible, it must be +rwx; adjust %s config property or filesystem permissions".formatted(path, SPILLER_SPILL_PATH));
            }
        });
        this.maxUsedSpaceThreshold = maxUsedSpaceThreshold;
        this.log = requireNonNull(log, "log is null");

        this.spillPathHealthCache = buildNonEvictableCacheWithWeakInvalidateAll(
                CacheBuilder.newBuilder()
                        .expireAfterWrite(SPILL_PATH_HEALTH_EXPIRY_INTERVAL),
                CacheLoader.from(path -> isAccessible(path) && isSeeminglyHealthy(path)));
    }

    public Path nextSpillPath()
    {
        return nextSpillPath(this::isBelowUsedSpaceThreshold);
    }

    /// Returns a path that passes the first of the free space checks that any healthy path passes.
    public synchronized Path nextSpillPath(FreeSpaceCheck... freeSpaceChecks)
    {
        int spillPathsCount = spillPaths.size();
        for (FreeSpaceCheck freeSpaceCheck : freeSpaceChecks) {
            for (int i = 0; i < spillPathsCount; ++i) {
                int pathIndex = (roundRobinIndex + i) % spillPathsCount;
                Path path = spillPaths.get(pathIndex);
                if (hasEnoughDiskSpace(path, freeSpaceCheck) && spillPathHealthCache.getUnchecked(path)) {
                    roundRobinIndex = (roundRobinIndex + i + 1) % spillPathsCount;
                    return path;
                }
            }
        }
        if (spillPaths.isEmpty()) {
            throw new TrinoException(OUT_OF_SPILL_SPACE, "No spill paths configured");
        }
        TrinoException exception = new TrinoException(OUT_OF_SPILL_SPACE, "No free or healthy space available for spill");
        freeSpaceFailures.values().forEach(exception::addSuppressed);
        throw exception;
    }

    /// Recheck every path before its next use, after a spill file failed on one of them.
    public void invalidateHealth()
    {
        spillPathHealthCache.invalidateAll();
    }

    @VisibleForTesting
    long healthCacheSize()
    {
        return spillPathHealthCache.size();
    }

    @GuardedBy("this")
    private boolean hasEnoughDiskSpace(Path path, FreeSpaceCheck freeSpaceCheck)
    {
        try {
            boolean hasEnoughDiskSpace = freeSpaceCheck.hasEnoughDiskSpace(path);
            freeSpaceFailures.remove(path);
            return hasEnoughDiskSpace;
        }
        catch (IOException e) {
            if (freeSpaceFailures.put(path, e) == null) {
                log.warn(e, "Cannot determine free space for spill path %s, skipping it until free space can be read", path);
            }
            return false;
        }
    }

    private boolean isBelowUsedSpaceThreshold(Path path)
            throws IOException
    {
        FileStore fileStore = getFileStore(path);
        long usableSpace = fileStore.getUsableSpace();
        long totalSpace = fileStore.getTotalSpace();
        return usableSpace > totalSpace * (1.0 - maxUsedSpaceThreshold);
    }

    private static boolean isAccessible(Path path)
    {
        return isReadable(path) && isWritable(path) && isExecutable(path);
    }

    private boolean isSeeminglyHealthy(Path path)
    {
        try {
            Path healthTemp = createTempFile(path, "spill", "healthcheck");
            return deleteIfExists(healthTemp);
        }
        catch (IOException e) {
            log.warn(e, "Health check failed for spill %s", path);
            return false;
        }
    }

    public interface FreeSpaceCheck
    {
        boolean hasEnoughDiskSpace(Path path)
                throws IOException;
    }
}
