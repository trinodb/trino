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

import alluxio.metrics.MetricKey;
import alluxio.metrics.MetricsSystem;
import com.google.common.collect.ImmutableList;
import com.google.common.io.MoreFiles;
import io.airlift.testing.TestingTicker;
import io.airlift.units.DataSize;
import io.airlift.units.DataSize.Unit;
import io.trino.disk.DiskDevice;
import io.trino.disk.LocalDiskSpaceManager;
import io.trino.disk.TestingDiskDevice;
import io.trino.filesystem.Location;
import io.trino.filesystem.TrinoFileSystem;
import io.trino.filesystem.TrinoInput;
import io.trino.filesystem.cache.CacheFileSystem;
import io.trino.filesystem.cache.DefaultCacheKeyProvider;
import io.trino.filesystem.memory.MemoryFileSystem;
import io.trino.spi.disk.DiskSpaceCacheAccount;
import io.trino.spi.disk.DiskSpaceManager;
import io.trino.spi.disk.DiskSpaceReservationAccount;
import io.trino.spi.disk.ReclaimableDiskCache;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;

import java.io.IOException;
import java.io.OutputStream;
import java.io.UncheckedIOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.stream.IntStream;
import java.util.stream.Stream;

import static com.google.common.collect.ImmutableList.toImmutableList;
import static com.google.common.hash.Hashing.murmur3_32_fixed;
import static com.google.common.io.RecursiveDeleteOption.ALLOW_INSECURE;
import static io.airlift.units.DataSize.Unit.KILOBYTE;
import static io.opentelemetry.api.trace.TracerProvider.noop;
import static io.trino.blob.cache.alluxio.AlluxioCache.cacheIdentifier;
import static io.trino.blob.cache.alluxio.TestingBlobCache.testingBlobCache;
import static io.trino.blob.cache.alluxio.TestingCacheKeyProvider.testingCacheKeyForLocation;
import static io.trino.testing.assertions.Assert.assertEventually;
import static java.lang.Math.floorMod;
import static java.nio.charset.StandardCharsets.UTF_8;
import static java.util.concurrent.TimeUnit.MILLISECONDS;
import static java.util.concurrent.TimeUnit.SECONDS;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.junit.jupiter.api.TestInstance.Lifecycle.PER_CLASS;

@TestInstance(PER_CLASS)
final class TestAlluxioCacheDiskBudget
{
    private static final long MEGABYTE = DataSize.of(1, Unit.MEGABYTE).toBytes();
    private static final long DISK_BYTES = 10 * MEGABYTE;
    private static final long CACHE_MAX_BYTES = 8 * MEGABYTE;
    private static final long PAGE_BYTES = DataSize.of(64, KILOBYTE).toBytes();
    private static final int FILE_COUNT = 10;
    private static final int FILE_BYTES = (int) MEGABYTE;

    private Path tempDirectory;
    private Path cacheDirectory;
    private TestingTicker ticker;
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
        ticker = new TestingTicker();
        diskSpaceManager = new LocalDiskSpaceManager(_ -> device, ticker);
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

        // the reservation reads the size of the writable cache
        advancePastRefreshInterval(ticker);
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
        Path directory = Files.createDirectory(tempDirectory.resolve("restart"));
        TrinoFileSystem sourceFileSystem = createSourceFileSystem();
        int cachedFileCount = FILE_COUNT / 2;
        long cachedBytes = (long) cachedFileCount * FILE_BYTES;
        cacheFiles(directory, sourceFileSystem, cachedFileCount);

        DiskDevice restartedDevice = new TestingDiskDevice(DISK_BYTES, cachedBytes + MEGABYTE);
        TestingTicker restartedTicker = new TestingTicker();
        LocalDiskSpaceManager restartedManager = new LocalDiskSpaceManager(_ -> restartedDevice, restartedTicker);
        AlluxioCache restarted = createCache(directory, restartedManager);
        try (DiskSpaceReservationAccount probe = restartedManager.createReservationAccount("probe", directory, 1.0)) {
            // restored pages stop counting as foreign bytes, which leaves the other foreign bytes
            assertEventually(() -> {
                advancePastRefreshInterval(restartedTicker);
                assertThat(probe.getAvailableBytes()).isEqualTo(DISK_BYTES - MEGABYTE);
            });
            // the restarted cache serves the restored pages
            AlluxioCacheStats restartedStats = new AlluxioCacheStats();
            readFiles(createFileSystem(sourceFileSystem, restarted, restartedStats), cachedFileCount);
            assertThat(restartedStats.getExternalReads().getAllTime().getCount()).isZero();
            assertThat(restartedStats.getCacheReads().getAllTime().getTotal()).isEqualTo((double) cachedFileCount * FILE_BYTES);
            assertThat(directoryBytes(directory)).isEqualTo(cachedBytes);
        }
        finally {
            restarted.shutdown();
        }
    }

    @Test
    void testRestoredPagesStayWhileRefreshIsPending()
            throws Exception
    {
        Path directory = Files.createDirectory(tempDirectory.resolve("restored"));
        TrinoFileSystem sourceFileSystem = createSourceFileSystem();
        int restoredFileCount = FILE_COUNT / 2;
        long restoredBytes = (long) restoredFileCount * FILE_BYTES;
        cacheFiles(directory, sourceFileSystem, restoredFileCount);

        LocalDiskSpaceManager restartedManager = createRestartedManager(directory, restoredBytes);
        HeldRefreshDiskSpaceManager heldRefreshManager = new HeldRefreshDiskSpaceManager(restartedManager);
        AlluxioCache restarted = createCache(directory, heldRefreshManager);
        try {
            assertEventually(() -> assertThat(heldRefreshManager.cacheUsedBytes()).isEqualTo(restoredBytes));
            // reads of the other restored files leave the last one as the least recently used
            int keptFileCount = restoredFileCount - 1;
            AlluxioCacheStats restoredStats = new AlluxioCacheStats();
            readFiles(createFileSystem(sourceFileSystem, restarted, restoredStats), keptFileCount);
            assertThat(restoredStats.getExternalReads().getAllTime().getCount()).isZero();
            assertThat(heldRefreshManager.heldRefreshCount()).isZero();

            // the pages of a new file ask for the refresh and take the place of the least recently used file
            TrinoFileSystem restartedFileSystem = createFileSystem(sourceFileSystem, restarted, new AlluxioCacheStats());
            assertEventually(() -> {
                readFile(restartedFileSystem, restoredFileCount);
                assertThat(heldRefreshManager.heldRefreshCount()).isEqualTo(1);
            });
            AlluxioCacheStats pendingStats = new AlluxioCacheStats();
            readFiles(createFileSystem(sourceFileSystem, restarted, pendingStats), keptFileCount);
            assertThat(pendingStats.getExternalReads().getAllTime().getCount()).isZero();
            assertThat(pendingStats.getCacheReads().getAllTime().getTotal()).isEqualTo((double) keptFileCount * FILE_BYTES);
            assertThat(directoryBytes(directory)).isEqualTo(restoredBytes);

            heldRefreshManager.completeRefreshes();
            try (DiskSpaceReservationAccount account = restartedManager.createReservationAccount("reservation", directory, 1.0)) {
                assertThat(account.reserve(restoredBytes).get(30, SECONDS)).isTrue();
                // new reads stay within the allowance once it counts the restored pages
                readAllFiles(restartedFileSystem);
                assertThat(directoryBytes(directory)).isBetween(MEGABYTE - 2 * PAGE_BYTES, MEGABYTE);
            }
        }
        finally {
            restarted.shutdown();
        }
    }

    @Test
    void testFailedRefreshOfRestoredPagesIsRetried()
            throws Exception
    {
        Path directory = Files.createDirectory(tempDirectory.resolve("retried"));
        int restoredFileCount = FILE_COUNT / 2;
        long restoredBytes = (long) restoredFileCount * FILE_BYTES;
        cacheFiles(directory, createSourceFileSystem(), restoredFileCount);

        HeldRefreshDiskSpaceManager heldRefreshManager = new HeldRefreshDiskSpaceManager(createRestartedManager(directory, restoredBytes));
        AlluxioCache restarted = createCache(directory, heldRefreshManager);
        try {
            TrinoFileSystem restartedFileSystem = createFileSystem(restarted);
            assertEventually(() -> {
                readAllFiles(restartedFileSystem);
                assertThat(heldRefreshManager.heldRefreshCount()).isEqualTo(1);
            });
            heldRefreshManager.failRefreshes(new IOException("device cannot be read"));

            // the restored bytes stay the capacity and the next page asks for another refresh
            readAllFiles(restartedFileSystem);
            assertThat(heldRefreshManager.heldRefreshCount()).isEqualTo(1);
            assertThat(directoryBytes(directory)).isBetween(restoredBytes - 2 * PAGE_BYTES, restoredBytes);

            // the capacity follows the allowance, which has room for one more megabyte
            heldRefreshManager.completeRefreshes();
            readAllFiles(restartedFileSystem);
            assertThat(heldRefreshManager.heldRefreshCount()).isZero();
            assertThat(directoryBytes(directory)).isBetween(restoredBytes + MEGABYTE - 2 * PAGE_BYTES, restoredBytes + MEGABYTE);
        }
        finally {
            restarted.shutdown();
        }
    }

    @Test
    void testCacheWithoutRoomForPageStoresNothing()
            throws Exception
    {
        Path directory = Files.createDirectory(tempDirectory.resolve("full"));
        DiskDevice fullDevice = new TestingDiskDevice(DISK_BYTES, DISK_BYTES);
        HeldRefreshDiskSpaceManager heldRefreshManager = new HeldRefreshDiskSpaceManager(new LocalDiskSpaceManager(_ -> fullDevice, new TestingTicker()));
        AlluxioCache full = createCache(directory, heldRefreshManager);
        try {
            TrinoFileSystem fullFileSystem = createFileSystem(full);
            List<Path> pathsBeforeReads = directoryPaths(directory);
            long evictionErrors = putEvictionErrors();

            // the writable cache asks for a refresh on its first page write
            assertEventually(() -> {
                readAllFiles(fullFileSystem);
                assertThat(heldRefreshManager.heldRefreshCount()).isEqualTo(1);
            });
            heldRefreshManager.completeRefreshes();
            readAllFiles(fullFileSystem);

            // a page write leaves a directory behind after its eviction
            assertThat(directoryPaths(directory)).isEqualTo(pathsBeforeReads);
            assertThat(putEvictionErrors()).isEqualTo(evictionErrors);
        }
        finally {
            full.shutdown();
        }
    }

    @Test
    void testDirectoryWithoutRoomStoresNothingWhileAnotherCaches()
            throws Exception
    {
        assertDirectoryWithoutRoomStoresNothing("without-room-first", true);
        assertDirectoryWithoutRoomStoresNothing("without-room-last", false);
    }

    // Alluxio picks the directory of a file by the murmur3 hash of its cache identifier
    private static List<Location> locationsCachedInDirectory(String name, int directoryIndex, int count)
    {
        return IntStream.iterate(0, index -> index + 1)
                .mapToObj(index -> Location.of("memory:///" + name + "/file-" + index))
                .filter(location -> floorMod(murmur3_32_fixed().hashString(cacheIdentifier(testingCacheKeyForLocation(location, 0)), UTF_8).asInt(), 2) == directoryIndex)
                .limit(count)
                .collect(toImmutableList());
    }

    private static long putEvictionErrors()
    {
        return MetricsSystem.counter(MetricKey.CLIENT_CACHE_PUT_EVICTION_ERRORS.getName()).getCount();
    }

    private void assertDirectoryWithoutRoomStoresNothing(String name, boolean fullDirectoryFirst)
            throws Exception
    {
        Path roomyDirectory = Files.createDirectory(tempDirectory.resolve(name + "-roomy"));
        Path fullDirectory = Files.createDirectory(tempDirectory.resolve(name + "-full"));
        DiskDevice roomyDevice = new TestingDiskDevice(DISK_BYTES);
        DiskDevice fullDevice = new TestingDiskDevice(DISK_BYTES, DISK_BYTES);
        TestingTicker deviceTicker = new TestingTicker();
        LocalDiskSpaceManager twoDeviceManager = new LocalDiskSpaceManager(
                directory -> {
                    if (directory.startsWith(fullDirectory)) {
                        return fullDevice;
                    }
                    return roomyDevice;
                },
                deviceTicker);
        AlluxioCacheConfig config;
        int fullDirectoryIndex;
        if (fullDirectoryFirst) {
            config = createConfig(fullDirectory, roomyDirectory);
            fullDirectoryIndex = 0;
        }
        else {
            config = createConfig(roomyDirectory, fullDirectory);
            fullDirectoryIndex = 1;
        }
        AlluxioCache twoDirectoryCache = new AlluxioCache(noop().get("test"), config, twoDeviceManager);
        long evictionErrors = putEvictionErrors();
        try {
            TrinoFileSystem twoDirectoryFileSystem = new CacheFileSystem(new MemoryFileSystem(), testingBlobCache(twoDirectoryCache, new AlluxioCacheStats()), new TestingCacheKeyProvider(true));
            int filesPerDirectory = 3;
            List<Location> locations = ImmutableList.<Location>builder()
                    .addAll(locationsCachedInDirectory(name, fullDirectoryIndex, filesPerDirectory))
                    .addAll(locationsCachedInDirectory(name, 1 - fullDirectoryIndex, filesPerDirectory))
                    .build();
            byte[] page = new byte[(int) PAGE_BYTES];
            for (Location location : locations) {
                try (OutputStream output = twoDirectoryFileSystem.newOutputFile(location).create()) {
                    output.write(page);
                }
            }
            advancePastRefreshInterval(deviceTicker);
            // Alluxio stores no page until it has restored the cache
            assertEventually(() -> {
                for (Location location : locations) {
                    try (TrinoInput input = twoDirectoryFileSystem.newInputFile(location).newInput()) {
                        input.readFully(0, new byte[page.length], 0, page.length);
                    }
                }
                assertThat(directoryBytes(roomyDirectory)).isEqualTo(filesPerDirectory * PAGE_BYTES);
            });
            assertThat(directoryBytes(fullDirectory)).isZero();
            // a put into a directory without room would fail to evict
            assertThat(putEvictionErrors()).isEqualTo(evictionErrors);
        }
        finally {
            twoDirectoryCache.shutdown();
        }
    }

    @Test
    void testFailedStartClosesAccounts()
            throws IOException
    {
        Path firstDirectory = Files.createDirectory(tempDirectory.resolve("failed-start-first"));
        Path secondDirectory = Files.createDirectory(tempDirectory.resolve("failed-start-second"));
        AlluxioCacheConfig config = createConfig(firstDirectory, secondDirectory);
        FirstAccountDiskSpaceManager firstAccountManager = new FirstAccountDiskSpaceManager(new LocalDiskSpaceManager());
        assertThatThrownBy(() -> new AlluxioCache(noop().get("test"), config, firstAccountManager))
                .hasMessage("second account refused");
        assertThat(firstAccountManager.closed).isTrue();
    }

    private static void advancePastRefreshInterval(TestingTicker ticker)
    {
        ticker.increment(LocalDiskSpaceManager.REFRESH_INTERVAL.toMillis(), MILLISECONDS);
    }

    private static void cacheFiles(Path directory, TrinoFileSystem sourceFileSystem, int fileCount)
            throws Exception
    {
        DiskDevice device = new TestingDiskDevice(DISK_BYTES);
        AlluxioCache cache = createCache(directory, new LocalDiskSpaceManager(_ -> device, new TestingTicker()));
        try {
            TrinoFileSystem fileSystem = createFileSystem(sourceFileSystem, cache, new AlluxioCacheStats());
            // Alluxio stores no page until it has restored the cache
            assertEventually(() -> {
                readFiles(fileSystem, fileCount);
                assertThat(directoryBytes(directory)).isEqualTo((long) fileCount * FILE_BYTES);
            });
        }
        finally {
            cache.shutdown();
        }
    }

    // other disk users leave the cache room for its restored pages and one megabyte
    private static LocalDiskSpaceManager createRestartedManager(Path directory, long restoredBytes)
    {
        TestingDiskDevice device = new TestingDiskDevice(DISK_BYTES, DISK_BYTES - restoredBytes - MEGABYTE);
        device.track(() -> uncheckedDirectoryBytes(directory));
        return new LocalDiskSpaceManager(_ -> device, new TestingTicker());
    }

    private static AlluxioCache createCache(Path directory, DiskSpaceManager diskSpaceManager)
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
        return createFileSystem(createSourceFileSystem(), cache, new AlluxioCacheStats());
    }

    private static TrinoFileSystem createFileSystem(TrinoFileSystem sourceFileSystem, AlluxioCache cache, AlluxioCacheStats stats)
    {
        return new CacheFileSystem(sourceFileSystem, testingBlobCache(cache, stats), new DefaultCacheKeyProvider());
    }

    private static TrinoFileSystem createSourceFileSystem()
            throws IOException
    {
        TrinoFileSystem sourceFileSystem = new MemoryFileSystem();
        for (int index = 0; index < FILE_COUNT; index++) {
            try (OutputStream output = sourceFileSystem.newOutputFile(location(index)).create()) {
                output.write(content(index));
            }
        }
        return sourceFileSystem;
    }

    private static void readAllFiles(TrinoFileSystem fileSystem)
            throws IOException
    {
        readFiles(fileSystem, FILE_COUNT);
    }

    private static void readFiles(TrinoFileSystem fileSystem, int fileCount)
            throws IOException
    {
        for (int index = 0; index < fileCount; index++) {
            readFile(fileSystem, index);
        }
    }

    private static void readFile(TrinoFileSystem fileSystem, int index)
            throws IOException
    {
        try (TrinoInput input = fileSystem.newInputFile(location(index)).newInput()) {
            byte[] buffer = new byte[FILE_BYTES];
            input.readFully(0, buffer, 0, FILE_BYTES);
            assertThat(buffer).isEqualTo(content(index));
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

    private static long uncheckedDirectoryBytes(Path directory)
    {
        try {
            return directoryBytes(directory);
        }
        catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    private static List<Path> directoryPaths(Path directory)
            throws IOException
    {
        try (Stream<Path> paths = Files.walk(directory)) {
            return paths.sorted().collect(toImmutableList());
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

    private static final class HeldRefreshDiskSpaceManager
            implements DiskSpaceManager
    {
        private final DiskSpaceManager delegate;
        private final List<HeldRefresh> heldRefreshes = new CopyOnWriteArrayList<>();
        private volatile ReclaimableDiskCache cache;

        private HeldRefreshDiskSpaceManager(DiskSpaceManager delegate)
        {
            this.delegate = delegate;
        }

        @Override
        public DiskSpaceReservationAccount createReservationAccount(String name, Path directory, double maxUsedFraction)
        {
            return delegate.createReservationAccount(name, directory, maxUsedFraction);
        }

        @Override
        public DiskSpaceCacheAccount createCacheAccount(String name, Path directory, long maxBytes, ReclaimableDiskCache cache)
        {
            this.cache = cache;
            DiskSpaceCacheAccount account = delegate.createCacheAccount(name, directory, maxBytes, cache);
            return new DiskSpaceCacheAccount()
            {
                @Override
                public long getAllowedBytes()
                {
                    return account.getAllowedBytes();
                }

                @Override
                public CompletableFuture<Void> refresh()
                {
                    CompletableFuture<Void> held = new CompletableFuture<>();
                    heldRefreshes.add(new HeldRefresh(account, held));
                    return held;
                }

                @Override
                public void close()
                {
                    account.close();
                }
            };
        }

        private int heldRefreshCount()
        {
            return heldRefreshes.size();
        }

        private long cacheUsedBytes()
        {
            return cache.getUsedBytes();
        }

        private void completeRefreshes()
        {
            for (HeldRefresh refresh : takeRefreshes()) {
                refresh.account().refresh().join();
                refresh.held().complete(null);
            }
        }

        private void failRefreshes(IOException failure)
        {
            for (HeldRefresh refresh : takeRefreshes()) {
                refresh.held().completeExceptionally(failure);
            }
        }

        private List<HeldRefresh> takeRefreshes()
        {
            List<HeldRefresh> refreshes = ImmutableList.copyOf(heldRefreshes);
            heldRefreshes.clear();
            return refreshes;
        }

        private record HeldRefresh(DiskSpaceCacheAccount account, CompletableFuture<Void> held) {}
    }

    private static final class FirstAccountDiskSpaceManager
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
        public DiskSpaceCacheAccount createCacheAccount(String name, Path directory, long maxBytes, ReclaimableDiskCache cache)
        {
            if (created) {
                throw new IllegalStateException("second account refused");
            }
            created = true;
            DiskSpaceCacheAccount account = delegate.createCacheAccount(name, directory, maxBytes, cache);
            return new DiskSpaceCacheAccount()
            {
                @Override
                public long getAllowedBytes()
                {
                    return account.getAllowedBytes();
                }

                @Override
                public CompletableFuture<Void> refresh()
                {
                    return account.refresh();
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
