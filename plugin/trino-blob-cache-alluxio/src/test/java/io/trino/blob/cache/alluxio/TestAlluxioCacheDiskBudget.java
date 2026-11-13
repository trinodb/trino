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
package io.trino.blob.cache.alluxio;

import alluxio.client.file.cache.CacheManagerOptions;
import alluxio.client.file.cache.PageStore;
import alluxio.client.file.cache.evictor.CacheEvictor;
import alluxio.client.file.cache.store.PageStoreOptions;
import com.google.common.base.Ticker;
import com.google.common.io.MoreFiles;
import io.airlift.units.DataSize;
import io.trino.filesystem.Location;
import io.trino.filesystem.TrinoFileSystem;
import io.trino.filesystem.TrinoInput;
import io.trino.filesystem.cache.CacheFileSystem;
import io.trino.filesystem.cache.DefaultCacheKeyProvider;
import io.trino.filesystem.memory.MemoryFileSystem;
import io.trino.plugin.base.disk.DiskDevice;
import io.trino.plugin.base.disk.LocalDiskSpaceManager;
import io.trino.plugin.base.disk.TestingDiskDevice;
import io.trino.spi.disk.DiskSpaceCacheAccount;
import io.trino.spi.disk.DiskSpaceManager;
import io.trino.spi.disk.DiskSpaceReservationAccount;
import io.trino.spi.disk.ReclaimableDiskSpace;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;

import java.io.IOException;
import java.io.OutputStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.Collections;
import java.util.stream.Stream;

import static com.google.common.collect.ImmutableList.toImmutableList;
import static com.google.common.collect.Iterables.getOnlyElement;
import static com.google.common.io.RecursiveDeleteOption.ALLOW_INSECURE;
import static com.google.common.util.concurrent.MoreExecutors.newDirectExecutorService;
import static io.opentelemetry.api.trace.TracerProvider.noop;
import static io.trino.blob.cache.alluxio.TestingBlobCache.testingBlobCache;
import static io.trino.testing.assertions.Assert.assertEventually;
import static java.nio.charset.StandardCharsets.UTF_8;
import static java.util.concurrent.TimeUnit.SECONDS;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.junit.jupiter.api.TestInstance.Lifecycle.PER_CLASS;

@TestInstance(PER_CLASS)
public class TestAlluxioCacheDiskBudget
{
    private static final long MEGABYTE = 1024 * 1024;
    private static final long DISK_BYTES = 10 * MEGABYTE;
    private static final long CACHE_MAX_BYTES = 8 * MEGABYTE;
    private static final long PAGE_BYTES = 64 * 1024;
    private static final int FILE_COUNT = 10;
    private static final int FILE_BYTES = (int) MEGABYTE;

    private Path tempDirectory;
    private Path cacheDirectory;
    private LocalDiskSpaceManager diskSpaceManager;
    private AlluxioCache cache;
    private TrinoFileSystem fileSystem;

    @BeforeAll
    void beforeAll()
            throws IOException
    {
        tempDirectory = Files.createTempDirectory("test");
        cacheDirectory = tempDirectory.resolve("cache");
        Files.createDirectory(cacheDirectory);
        DiskDevice device = new TestingDiskDevice(DISK_BYTES);
        diskSpaceManager = new LocalDiskSpaceManager(_ -> device, Ticker.systemTicker());
        cache = createCache(cacheDirectory, diskSpaceManager);
        fileSystem = createFileSystem(cache);
    }

    @AfterAll
    void afterAll()
            throws Exception
    {
        cache.shutdown();
        MoreFiles.deleteRecursively(tempDirectory, ALLOW_INSECURE);
    }

    @Test
    void testCacheYieldsDiskToReservation()
            throws Exception
    {
        readAllFiles(fileSystem);
        assertThat(directoryBytes(cacheDirectory)).isBetween(CACHE_MAX_BYTES - 2 * MEGABYTE, CACHE_MAX_BYTES);

        try (DiskSpaceReservationAccount account = diskSpaceManager.createReservationAccount("reservation", cacheDirectory, 1.0)) {
            assertThat(account.reserve(9 * MEGABYTE).get(30, SECONDS)).isTrue();
            assertThat(directoryBytes(cacheDirectory)).isBetween(MEGABYTE - 2 * PAGE_BYTES, MEGABYTE);

            // new reads evict at put time and stay within the budget left to the cache
            readAllFiles(fileSystem);
            assertThat(directoryBytes(cacheDirectory)).isBetween(MEGABYTE - 2 * PAGE_BYTES, MEGABYTE);
        }

        readAllFiles(fileSystem);
        assertThat(directoryBytes(cacheDirectory)).isBetween(CACHE_MAX_BYTES - 2 * MEGABYTE, CACHE_MAX_BYTES);
    }

    @Test
    void testRestartKeepsCachedPages()
            throws Exception
    {
        Path directory = tempDirectory.resolve("restart");
        Files.createDirectory(directory);
        DiskDevice firstDevice = new TestingDiskDevice(DISK_BYTES);
        AlluxioCache first = createCache(directory, new LocalDiskSpaceManager(_ -> firstDevice, Ticker.systemTicker()));
        try {
            readAllFiles(createFileSystem(first));
        }
        finally {
            first.shutdown();
        }
        long cachedBytes = directoryBytes(directory);
        assertThat(cachedBytes).isBetween(CACHE_MAX_BYTES - 2 * MEGABYTE, CACHE_MAX_BYTES);

        DiskDevice restartedDevice = new TestingDiskDevice(DISK_BYTES, cachedBytes);
        LocalDiskSpaceManager restartedManager = new LocalDiskSpaceManager(_ -> restartedDevice, Ticker.systemTicker());
        AlluxioCache restarted = createCache(directory, restartedManager);
        try (DiskSpaceReservationAccount probe = restartedManager.createReservationAccount("probe", directory, 1.0)) {
            // restored pages stop counting as foreign bytes
            assertEventually(() -> assertThat(probe.getAllowedBytes()).isEqualTo(DISK_BYTES));
            assertThat(directoryBytes(directory)).isEqualTo(cachedBytes);
        }
        finally {
            restarted.shutdown();
        }
    }

    @Test
    void testRestoreKeepsForeignBytes()
            throws Exception
    {
        Path directory = tempDirectory.resolve("scan");
        Files.createDirectory(directory);
        DiskDevice firstDevice = new TestingDiskDevice(DISK_BYTES);
        AlluxioCache first = createCache(directory, new LocalDiskSpaceManager(_ -> firstDevice, Ticker.systemTicker()));
        try {
            readAllFiles(createFileSystem(first));
        }
        finally {
            first.shutdown();
        }
        long cachedBytes = directoryBytes(directory);

        DiskDevice restartedDevice = new TestingDiskDevice(DISK_BYTES, cachedBytes + MEGABYTE);
        LocalDiskSpaceManager restartedManager = new LocalDiskSpaceManager(_ -> restartedDevice, Ticker.systemTicker());
        CacheManagerOptions options = CacheManagerOptions.create(AlluxioConfigurationFactory.create(createConfig(directory)));
        PageStoreOptions pageStoreOptions = getOnlyElement(options.getPageStoreOptions());
        BudgetedPageStoreDir pageStoreDir = new BudgetedPageStoreDir(
                pageStoreOptions,
                PageStore.create(pageStoreOptions),
                CacheEvictor.create(options.getCacheEvictorOptions()),
                restartedManager,
                newDirectExecutorService());
        try (DiskSpaceCacheAccount _ = pageStoreDir.getAccount()) {
            pageStoreDir.scanPages(page -> page.ifPresent(pageStoreDir::putPage));
            assertThat(pageStoreDir.getCachedBytes()).isEqualTo(cachedBytes);
            try (DiskSpaceReservationAccount probe = restartedManager.createReservationAccount("probe", directory, 1.0)) {
                assertThat(probe.getAllowedBytes()).isEqualTo(DISK_BYTES - MEGABYTE);
            }
        }
    }

    @Test
    void testFailedStartClosesAccounts()
            throws IOException
    {
        Path firstDirectory = Files.createDirectory(tempDirectory.resolve("failed-start-first"));
        Path secondDirectory = Files.createDirectory(tempDirectory.resolve("failed-start-second"));
        AlluxioCacheConfig config = createConfig(firstDirectory, secondDirectory);
        FirstAccountDiskSpaceManager firstAccountManager = new FirstAccountDiskSpaceManager(diskSpaceManager);
        assertThatThrownBy(() -> new AlluxioCache(noop().get("test"), config, firstAccountManager))
                .hasMessage("second account refused");
        assertThat(firstAccountManager.closed).isTrue();
    }

    private static AlluxioCache createCache(Path directory, LocalDiskSpaceManager diskSpaceManager)
            throws IOException
    {
        return new AlluxioCache(noop().get("test"), createConfig(directory), diskSpaceManager);
    }

    private static AlluxioCacheConfig createConfig(Path... directories)
    {
        return new AlluxioCacheConfig()
                .setCacheDirectories(Arrays.stream(directories)
                        .map(directory -> directory.toAbsolutePath().toString())
                        .collect(toImmutableList()))
                .setCachePageSize(DataSize.ofBytes(PAGE_BYTES))
                .disableTTL()
                .setMaxCacheSizes(Collections.nCopies(directories.length, DataSize.ofBytes(CACHE_MAX_BYTES)));
    }

    private static TrinoFileSystem createFileSystem(AlluxioCache cache)
            throws IOException
    {
        TrinoFileSystem fileSystem = new CacheFileSystem(new MemoryFileSystem(), testingBlobCache(cache, new AlluxioCacheStats()), new DefaultCacheKeyProvider());
        for (int index = 0; index < FILE_COUNT; index++) {
            try (OutputStream output = fileSystem.newOutputFile(location(index)).create()) {
                output.write(content(index));
            }
        }
        return fileSystem;
    }

    private static void readAllFiles(TrinoFileSystem fileSystem)
            throws IOException
    {
        for (int index = 0; index < FILE_COUNT; index++) {
            try (TrinoInput input = fileSystem.newInputFile(location(index)).newInput()) {
                byte[] buffer = new byte[FILE_BYTES];
                input.readFully(0, buffer, 0, FILE_BYTES);
                assertThat(buffer).isEqualTo(content(index));
            }
        }
    }

    private static long directoryBytes(Path directory)
            throws IOException
    {
        try (Stream<Path> files = Files.walk(directory)) {
            return files.filter(Files::isRegularFile)
                    .mapToLong(file -> file.toFile().length())
                    .sum();
        }
    }

    private static Location location(int index)
    {
        return Location.of("memory:///file-" + index);
    }

    private static byte[] content(int index)
    {
        byte[] content = new byte[FILE_BYTES];
        byte[] seed = ("file-" + index).getBytes(UTF_8);
        for (int offset = 0; offset < content.length; offset++) {
            content[offset] = seed[offset % seed.length];
        }
        return content;
    }

    private static class FirstAccountDiskSpaceManager
            implements DiskSpaceManager
    {
        private final DiskSpaceManager delegate;
        private boolean created;
        private boolean closed;

        private FirstAccountDiskSpaceManager(DiskSpaceManager delegate)
        {
            this.delegate = delegate;
        }

        @Override
        public DiskSpaceReservationAccount createReservationAccount(String name, Path directory, double maxUsedFraction)
        {
            return delegate.createReservationAccount(name, directory, maxUsedFraction);
        }

        @Override
        public DiskSpaceCacheAccount createCacheAccount(String name, Path directory, long maxBytes, double maxUsedFraction, ReclaimableDiskSpace space)
        {
            if (created) {
                throw new IllegalStateException("second account refused");
            }
            created = true;
            DiskSpaceCacheAccount account = delegate.createCacheAccount(name, directory, maxBytes, maxUsedFraction, space);
            return new DiskSpaceCacheAccount()
            {
                @Override
                public long getAllowedBytes()
                {
                    return account.getAllowedBytes();
                }

                @Override
                public void close()
                {
                    closed = true;
                    account.close();
                }
            };
        }
    }
}
