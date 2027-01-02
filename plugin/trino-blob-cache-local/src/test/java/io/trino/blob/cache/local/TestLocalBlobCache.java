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
package io.trino.blob.cache.local;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import com.google.common.hash.HashCode;
import io.airlift.units.DataSize;
import io.airlift.units.Duration;
import io.opentelemetry.api.OpenTelemetry;
import io.opentelemetry.api.trace.Tracer;
import io.trino.blob.cache.local.LocalBlob.AccessedPages;
import io.trino.blob.cache.local.PageFile.BlobMetadata;
import io.trino.spi.cache.Blob;
import io.trino.spi.cache.BlobCache;
import io.trino.spi.cache.BlobCacheManager;
import io.trino.spi.cache.BlobCacheManagerFactory;
import io.trino.spi.cache.BlobSource;
import io.trino.spi.cache.CacheKey;
import io.trino.spi.cache.CacheManagerContext;
import io.trino.spi.catalog.CatalogName;
import io.trino.spi.disk.DiskSpaceManager;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import javax.management.MalformedObjectNameException;
import javax.management.ObjectName;

import java.io.EOFException;
import java.io.FileNotFoundException;
import java.io.IOException;
import java.nio.channels.ClosedByInterruptException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.attribute.FileTime;
import java.nio.file.attribute.PosixFilePermissions;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Base64;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Future;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.Stream;

import static com.google.common.collect.ImmutableList.toImmutableList;
import static com.google.common.collect.ImmutableSet.toImmutableSet;
import static com.google.common.collect.Iterables.getOnlyElement;
import static com.google.common.util.concurrent.Uninterruptibles.awaitUninterruptibly;
import static io.airlift.tracing.Tracing.noopTracer;
import static io.trino.blob.cache.local.PageProtectionMode.CHECKSUM;
import static io.trino.blob.cache.local.PageProtectionMode.ENCRYPTED;
import static io.trino.blob.cache.local.PageProtectionMode.NONE;
import static io.trino.spi.cache.CacheCapability.CAN_EXCEED_HEAP_SIZE;
import static io.trino.testing.assertions.Assert.assertEqualsIgnoreOrder;
import static io.trino.testing.assertions.Assert.assertEventually;
import static java.lang.management.ManagementFactory.getPlatformMBeanServer;
import static java.nio.charset.StandardCharsets.ISO_8859_1;
import static java.util.concurrent.Executors.newVirtualThreadPerTaskExecutor;
import static java.util.concurrent.TimeUnit.SECONDS;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

final class TestLocalBlobCache
{
    private static final CatalogName CATALOG = new CatalogName("test");
    private static final int PAGE_SIZE = 200_000;

    @TempDir
    private Path directory;

    @Test
    void testAccessedPagesCountEachPageOnce()
    {
        AccessedPages pages = new AccessedPages();
        long[] indexes = {1L << 32, 0, 63, 64, 2047, 2048, 2049, (1L << 32) + 1, Long.MAX_VALUE};
        for (long index : indexes) {
            assertThat(pages.add(index)).isTrue();
            assertThat(pages.add(index)).isFalse();
        }
        for (long index : indexes) {
            assertThat(pages.add(index)).isFalse();
        }
    }

    @Test
    void testReadHugeBlobTail()
            throws IOException
    {
        long lastPageStart = Long.MAX_VALUE - Long.MAX_VALUE % PAGE_SIZE;
        TestingSource source = new TestingSource("huge", 0)
        {
            @Override
            public long length()
            {
                return Long.MAX_VALUE;
            }

            @Override
            public void readFully(long position, byte[] buffer, int offset, int length)
            {
                assertThat(position).isEqualTo(lastPageStart);
                assertThat(length).isEqualTo(Long.MAX_VALUE - lastPageStart);
                buffer[offset + length - 1] = 42;
            }
        };

        try (TestingCache cache = open();
                Blob blob = cache.get(source)) {
            byte[] buffer = new byte[2];
            blob.read(Long.MAX_VALUE - 1, buffer, 0, 1);
            assertThat(storedPages()).containsExactly(cache.path(source, lastPageStart / PAGE_SIZE));
            blob.read(Long.MAX_VALUE - 1, buffer, 1, 1);
            assertThat(buffer).containsExactly(42, 42);
            assertThat(blob.loadedSize()).isEqualTo(Long.MAX_VALUE - lastPageStart);
            assertThat(blob.cachedSize()).isEqualTo(1);
        }
    }

    @Test
    void testReads()
            throws IOException
    {
        try (TestingCache cache = open()) {
            TestingSource source = new TestingSource("blob", 5 * PAGE_SIZE + 123);
            Random random = new Random(1);
            for (int i = 0; i < 1000; i++) {
                int position = random.nextInt(source.content.length + 1);
                cache.assertRead(source, position, random.nextInt(source.content.length - position + 1));
            }
            cache.assertRead(source, 0, source.content.length);
            // Every page was loaded only once
            assertThat(source.loads.stream().mapToInt(Load::length).sum()).isEqualTo(source.content.length);

            try (Blob blob = cache.get(source)) {
                byte[] buffer = new byte[10];
                assertThatThrownBy(() -> blob.read(source.content.length - 9, buffer, 0, 10)).isInstanceOf(EOFException.class);
                assertThatThrownBy(() -> blob.read(source.content.length + 1, buffer, 0, 0)).isInstanceOf(EOFException.class);
                assertThatThrownBy(() -> blob.read(Long.MAX_VALUE, buffer, 0, 10)).isInstanceOf(EOFException.class);
                assertThat(buffer).containsOnly(0);
            }
            cache.assertRead(new TestingSource("empty", 0), 0, 0);
        }
    }

    @Test
    void testAdjacentMissingPagesAreLoadedTogether()
            throws IOException
    {
        try (TestingCache cache = open()) {
            TestingSource source = new TestingSource("blob", 10 * PAGE_SIZE);
            // Loads whole pages
            cache.assertRead(source, 4 * PAGE_SIZE + 10, 10);
            assertThat(source.takeLoads()).containsExactly(new Load(4 * PAGE_SIZE, PAGE_SIZE));
            // Loads around the cached page
            cache.assertRead(source, 2 * PAGE_SIZE + 10, 5 * PAGE_SIZE);
            assertThat(source.takeLoads()).containsExactly(new Load(2 * PAGE_SIZE, 2 * PAGE_SIZE), new Load(5 * PAGE_SIZE, 3 * PAGE_SIZE));
            // The first and last page are partially read, the others go straight to the caller
            cache.assertRead(source, 0, 10 * PAGE_SIZE);
            assertThat(source.takeLoads()).containsExactly(new Load(0, 2 * PAGE_SIZE), new Load(8 * PAGE_SIZE, 2 * PAGE_SIZE));

            // The size of a load is limited
            TestingSource largeSource = new TestingSource("large", 20 * 1024 * 1024);
            cache.assertRead(largeSource, 0, largeSource.content.length);
            assertThat(largeSource.takeLoads()).hasSize(3).allMatch(load -> load.length() <= 8 * 1024 * 1024);
        }
    }

    @Test
    void testMetrics()
            throws IOException
    {
        try (TestingCache cache = open()) {
            cache.awaitInitialized();
            TestingSource source = new TestingSource("blob", 2 * PAGE_SIZE);
            byte[] buffer = new byte[100];
            try (Blob blob = cache.get(source)) {
                blob.read(0, buffer, 0, 100);
                assertThat(blob.cachedSize()).isEqualTo(0);
                assertThat(blob.loadedSize()).isEqualTo(PAGE_SIZE);
                blob.read(100, buffer, 0, 100);
                assertThat(blob.cachedSize()).isEqualTo(100);
                assertThat(blob.loadedSize()).isEqualTo(PAGE_SIZE);
            }
            assertThat(cache.stats.getCacheReads().getAllTime().getTotal()).isEqualTo(100);
            assertThat(cache.stats.getExternalReads().getAllTime().getTotal()).isEqualTo(PAGE_SIZE);
            assertThat(cache.stats.getHitRatio()).isEqualTo(100.0 / (100 + PAGE_SIZE));
            assertThat(cache.cache.getCachedBytes()).isEqualTo(storedBytes()).isGreaterThan(PAGE_SIZE);
        }
    }

    @Test
    void testSourceIsClosed()
            throws IOException
    {
        TestingSource source = new TestingSource("blob", 10);
        try (TestingCache cache = open()) {
            Blob blob = cache.get(source);
            assertThat(source.closes).isEqualTo(0);
            blob.close();
            blob.close();
            assertThat(source.closes).isEqualTo(1);
            assertThatThrownBy(() -> blob.read(0, new byte[1], 0, 1)).hasMessage("Blob is closed: blob");

            // A file that no longer exists must not appear to exist because it is still cached
            cache.assertRead(source, 0, 10);
            TestingSource missing = new TestingSource("blob", 10)
            {
                @Override
                public long length()
                        throws IOException
                {
                    throw new IOException("missing");
                }
            };
            assertThatThrownBy(() -> cache.get(missing)).hasMessage("missing");
            assertThat(missing.closes).isEqualTo(1);
        }

        // A TTL of zero turns off caching
        TestingSource declined = new TestingSource("declined", 10);
        try (TestingCache cache = new TestingCache(config().setCacheTtl(Duration.valueOf("0s")))) {
            assertThat(cache.cache.get(declined.key, declined, cache.salt, cache.stats)).isEmpty();
            assertThat(declined.closes).isEqualTo(1);
        }
    }

    @Test
    void testKeysDoNotCollide()
            throws IOException
    {
        List<CacheKey> keys = ImmutableList.of(
                CacheKey.of("a", "b", "c"),
                CacheKey.of("a|b", "c"),
                CacheKey.of("a", "b|c"),
                CacheKey.of("a", "bc"),
                CacheKey.of("ab", "c"),
                CacheKey.of("abc"),
                CacheKey.of("abc", ""),
                CacheKey.of("", "abc"),
                // Malformed strings that have the same UTF-8 encoding
                CacheKey.of("\uD800"),
                CacheKey.of("\uD801"),
                CacheKey.of("?"));
        try (TestingCache cache = open()) {
            Set<PageId> pages = keys.stream()
                    .map(key -> PageId.firstPage(key, cache.salt.value(), PAGE_SIZE))
                    .collect(toImmutableSet());
            assertThat(pages).hasSize(keys.size());
        }
    }

    @Test
    void testShardsCreatedOnWrite()
            throws IOException
    {
        TestingSource source = new TestingSource("blob", PAGE_SIZE);
        Path data = directory.resolve("v1/data");
        Path page;
        try (TestingCache cache = open()) {
            cache.awaitInitialized();
            page = cache.path(source, 0);
            assertThat(data).isEmptyDirectory();
            assertThat(cache.cache.getDiskStats().getFailedScans()).isZero();

            cache.assertRead(source, 0, PAGE_SIZE);
            assertThat(data.toFile().listFiles()).containsExactly(page.getParent().toFile());
            assertThat(page).isRegularFile();
        }

        try (TestingCache cache = open()) {
            cache.awaitInitialized();
            assertThat(data.toFile().listFiles()).containsExactly(page.getParent().toFile());
            assertThat(cache.cache.getCachedBytes()).isEqualTo(CacheDirectory.charge(Files.size(page)));
            assertThat(cache.cache.getDiskStats().getFailedScans()).isZero();
        }
    }

    @Test
    @Timeout(60)
    void testConcurrentFirstWritesToSameShard()
            throws Exception
    {
        int writers = 16;
        byte[] data = new byte[PAGE_SIZE];
        BlobMetadata metadata = new BlobMetadata(PAGE_SIZE, Instant.now().getEpochSecond(), true);
        try (TestingCache cache = open();
                ExecutorService executor = newVirtualThreadPerTaskExecutor()) {
            cache.awaitInitialized();
            CyclicBarrier barrier = new CyclicBarrier(writers);
            List<Future<Boolean>> writes = new ArrayList<>();
            for (int i = 0; i < writers; i++) {
                // Distinct pages that all race to create shard 000. The high bits of the blob cancel
                // mix(blobLow + index), so every hash is mix(0), which is zero.
                PageId page = new PageId(PageId.mix(i), i, 0);
                writes.add(executor.submit(() -> {
                    barrier.await(10, SECONDS);
                    return cache.cache.directory(page).write(page, metadata, data, 0, data.length);
                }));
            }
            for (Future<Boolean> write : writes) {
                assertThat(write.get(10, SECONDS)).isTrue();
            }
            assertThat(storedPages()).hasSize(writers).extracting(Path::getParent).containsOnly(directory.resolve("v1/data/000"));
            assertThat(cache.cache.getDiskStats().getDuplicateWrites()).isZero();
            assertThat(cache.cache.getDiskStats().getFailedWrites()).isZero();
            assertThat(cache.cache.getCachedBytes()).isEqualTo(storedBytes());
        }
    }

    @Test
    void testUnscannedShardsReserveCacheLimit()
            throws IOException
    {
        // Prevent the sweeper from replacing the initial estimates with measured sizes.
        Path data = Files.createDirectories(directory.resolve("v1/data"));
        Files.createFile(data.resolve("000"));
        Files.createFile(data.resolve("fff"));
        Files.createDirectory(data.resolve("other"));

        try (TestingCache cache = open()) {
            cache.awaitInitialized();
            assertThat(cache.cache.getDiskStats().getFailedScans()).isGreaterThanOrEqualTo(2);
            assertThat(cache.cache.getCachedBytes()).isGreaterThanOrEqualTo(cache.cache.getMaxCachedBytes());
            cache.assertRead(new TestingSource("blob", PAGE_SIZE), 0, PAGE_SIZE);
            assertThat(cache.cache.getDiskStats().getDeclinedWrites()).isEqualTo(1);
        }
    }

    @Test
    void testRestart()
            throws IOException
    {
        List<TestingSource> sources = sources(100);
        try (TestingCache cache = open()) {
            sources.forEach(source -> cache.assertRead(source, 0, PAGE_SIZE));
            assertThat(PosixFilePermissions.toString(Files.getPosixFilePermissions(directory.resolve("v1")))).isEqualTo("rwx------");
        }
        // Left behind by a crash
        Files.write(directory.resolve("v1/tmp/partial"), new byte[100]);
        sources.forEach(TestingSource::takeLoads);

        try (TestingCache cache = open()) {
            assertThat(directory.resolve("v1/tmp/partial")).doesNotExist();
            cache.awaitInitialized();
            assertThat(cache.cache.getCachedBytes()).isEqualTo(storedBytes());
            sources.forEach(source -> cache.assertRead(source, 0, PAGE_SIZE));
            assertThat(sources).allMatch(source -> source.loads.isEmpty());
        }

        // A lower limit applies to the existing pages
        try (TestingCache cache = new TestingCache(config().setMaxCacheSizes(ImmutableList.of(DataSize.ofBytes(30L * PAGE_SIZE))))) {
            assertEventually(() -> assertThat(storedBytes()).isLessThan(30L * PAGE_SIZE));
            cache.awaitInitialized();
            assertEventually(() -> assertThat(cache.cache.getCachedBytes()).isEqualTo(storedBytes()));
            assertThat(cache.cache.getDiskStats().getEvictedPages()).isBetween(70L, 80L);
        }
    }

    @Test
    void testChangedPageSize()
            throws IOException
    {
        // The second page has the same length with either page size, but not the same content
        TestingSource source = new TestingSource("blob", 3 * PAGE_SIZE);
        try (TestingCache cache = new TestingCache(config().setCachePageSize(DataSize.ofBytes(2 * PAGE_SIZE)))) {
            cache.assertRead(source, 0, 3 * PAGE_SIZE);
        }
        long storedBytes = storedBytes();
        source.takeLoads();
        try (TestingCache cache = open()) {
            cache.awaitInitialized();
            // The old pages still use disk space
            assertThat(cache.cache.getCachedBytes()).isEqualTo(storedBytes);
            cache.assertRead(source, PAGE_SIZE, PAGE_SIZE);
            assertThat(source.loads).containsExactly(new Load(PAGE_SIZE, PAGE_SIZE));
        }
    }

    @ParameterizedTest
    @EnumSource(PageProtectionMode.class)
    void testDamagedPages(PageProtectionMode protection)
            throws IOException
    {
        TestingSource source = new TestingSource("blob", 2 * PAGE_SIZE, true);
        try (TestingCache cache = new TestingCache(config().setPageProtection(protection))) {
            cache.assertRead(source, 0, 2 * PAGE_SIZE);
            source.takeLoads();
            Path page = cache.path(source, 0);
            PageId firstPage = PageId.firstPage(source.key, cache.salt.value(), PAGE_SIZE);
            assertThat(cache.cache.directory(firstPage).rememberedLength(firstPage)).isPresent();
            byte[] valid = Files.readAllBytes(page);
            byte[] otherPage = Files.readAllBytes(cache.path(source, 1));

            List<byte[]> damagedContents = new ArrayList<>();
            damagedContents.add(new byte[0]);
            damagedContents.add(Arrays.copyOf(valid, 20));
            damagedContents.add(Arrays.copyOf(valid, 40));
            damagedContents.add(Arrays.copyOf(valid, valid.length - 1));
            damagedContents.add(new byte[valid.length]);
            damagedContents.add(Arrays.copyOf(Arrays.copyOf(valid, 100_000), valid.length));
            damagedContents.add(otherPage);
            // Blocks in the wrong order
            byte[] reordered = valid.clone();
            System.arraycopy(valid, 0, reordered, 4096, 4096);
            System.arraycopy(valid, 4096, reordered, 0, 4096);
            damagedContents.add(reordered);
            List<Integer> damagedPositions = ImmutableList.of(0, 4059, 4060, 4068, 4072, 4079, 4080, 4087, 4088, 4091, 4092, 4095, 4096, 100_000, valid.length - 17, valid.length - 1);
            if (protection == NONE) {
                // Damage to the data itself is not detected
                damagedPositions = ImmutableList.of(4080, 4087, 4088, 4091, 4092, 4095, valid.length - 1);
            }
            for (int position : damagedPositions) {
                byte[] damaged = valid.clone();
                damaged[position] ^= 4;
                damagedContents.add(damaged);
            }

            // The high bits of the length of the blob
            byte[] damagedLength = valid.clone();
            damagedLength[protection == ENCRYPTED ? 4052 : 4080] ^= 0x40;
            // Invalidating the blob would otherwise go through trillions of pages
            Files.write(page, damagedLength);
            assertThat(cache.cache.directory(firstPage).blobLength(firstPage)).isEmpty();
            assertThat(cache.cache.directory(firstPage).rememberedLength(firstPage)).isEmpty();
            assertThat(page).doesNotExist();
            assertThat(cache.cache.getDiskStats().getCorruptPages()).isEqualTo(1);
            cache.assertRead(source, 0, PAGE_SIZE);
            assertThat(source.takeLoads()).containsExactly(new Load(0, PAGE_SIZE));

            for (byte[] damaged : damagedContents) {
                Files.write(page, damaged);
                cache.assertRead(source, 0, PAGE_SIZE);
                assertThat(source.takeLoads()).containsExactly(new Load(0, PAGE_SIZE));
                // The page was replaced
                cache.assertRead(source, 0, PAGE_SIZE);
                assertThat(source.takeLoads()).isEmpty();
            }
            assertThat(cache.cache.getDiskStats().getCorruptPages()).isEqualTo(1 + damagedContents.size());
        }
    }

    @Test
    void testEncryption()
            throws IOException
    {
        LocalBlobCacheConfig config = config().setPageProtection(ENCRYPTED).setEncryptionKey(key(1));
        TestingSource source = new TestingSource("blob", 20 * PAGE_SIZE);
        Arrays.fill(source.content, (byte) 'x');
        Set<String> salts = new HashSet<>();
        // Every write of a page has another salt, and therefore key, also after a restart
        for (int round = 0; round < 2; round++) {
            try (TestingCache cache = new TestingCache(config)) {
                cache.awaitInitialized();
                cache.assertRead(source, 0, source.content.length);
                assertThat(source.takeLoads()).isNotEmpty();
                cache.assertRead(source, 1, source.content.length - 2);
                assertThat(source.takeLoads()).isEmpty();

                assertThat(storedPages()).hasSize(20);
                for (Path page : storedPages()) {
                    byte[] file = Files.readAllBytes(page);
                    assertThat(new String(file, ISO_8859_1)).doesNotContain("xxxxxxxx");
                    assertThat(salts.add(HexFormat.of().formatHex(file, file.length - 16, file.length))).isTrue();
                }
                cache.cache.tryInvalidate(source.key, cache.salt);
                assertThat(storedPages()).isEmpty();
            }
        }
    }

    @Test
    void testRestartWithEncryption()
            throws IOException
    {
        // Changing the key or protection makes the existing pages unreadable, and so does a restart without a configured key
        assertUsedAfterRestart(config().setPageProtection(ENCRYPTED).setEncryptionKey(key(1)), false);
        assertUsedAfterRestart(config().setPageProtection(ENCRYPTED).setEncryptionKey(key(1)), true);
        assertUsedAfterRestart(config().setPageProtection(ENCRYPTED).setEncryptionKey(key(2)), false);
        assertUsedAfterRestart(config().setPageProtection(ENCRYPTED).setEncryptionKey(key(1)), false);
        assertUsedAfterRestart(config().setPageProtection(ENCRYPTED), false);
        assertUsedAfterRestart(config().setPageProtection(ENCRYPTED), false);
        assertUsedAfterRestart(config().setPageProtection(CHECKSUM), false);
        assertUsedAfterRestart(config().setPageProtection(CHECKSUM), true);
        assertUsedAfterRestart(config().setPageProtection(NONE), false);
    }

    private void assertUsedAfterRestart(LocalBlobCacheConfig config, boolean expected)
            throws IOException
    {
        List<TestingSource> sources = sources(20);
        List<Path> expectedPages = expected ? storedPages() : ImmutableList.of();
        try (TestingCache cache = new TestingCache(config)) {
            cache.awaitInitialized();
            assertEqualsIgnoreOrder(storedPages(), expectedPages);
            assertThat(cache.cache.getCachedBytes()).isEqualTo(storedBytes());
            sources.forEach(source -> cache.assertRead(source, 0, PAGE_SIZE));
            assertThat(sources).allMatch(source -> source.takeLoads().isEmpty() == expected);
            sources.forEach(source -> cache.assertRead(source, 0, PAGE_SIZE));
            assertThat(sources).allMatch(source -> source.loads.isEmpty());
            assertThat(cache.cache.getDiskStats().getCorruptPages()).isEqualTo(0);
        }
        // Nothing else remains of other keys either
        try (Stream<Path> catalogs = Files.list(directory.resolve("v1/catalogs"))) {
            assertThat(catalogs).hasSize(1);
        }
    }

    private static String key(int seed)
    {
        byte[] key = new byte[32];
        new Random(seed).nextBytes(key);
        return Base64.getEncoder().encodeToString(key);
    }

    @Test
    void testUnusableDisk()
            throws IOException
    {
        TestingSource source = new TestingSource("blob", 2 * PAGE_SIZE);
        try (TestingCache cache = open()) {
            for (int page = 0; page < 2; page++) {
                // Both pages can be in the same directory
                Files.write(cache.path(source, page).getParent(), new byte[0]);
            }
            try (Blob blob = cache.get(source)) {
                for (int position = 0; position < 2 * PAGE_SIZE; position += 1000) {
                    byte[] buffer = new byte[1000];
                    blob.read(position, buffer, 0, 1000);
                    assertThat(buffer).isEqualTo(Arrays.copyOfRange(source.content, position, position + 1000));
                }
            }
            // Small reads do not load the page over and over again
            assertThat(source.loads).containsExactly(new Load(0, PAGE_SIZE), new Load(PAGE_SIZE, PAGE_SIZE));
            assertThat(cache.cache.getDiskStats().getFailedWrites()).isEqualTo(2);
            assertThat(cache.cache.getDiskStats().getDuplicateWrites()).isZero();
            assertThat(cache.cache.getCachedBytes()).isEqualTo(0);

            // A shard that could not be created is created by a later write
            Files.delete(cache.path(source, 0).getParent());
            cache.assertRead(source, 0, PAGE_SIZE);
            assertThat(cache.path(source, 0)).isRegularFile();
            assertThat(cache.cache.getCachedBytes()).isEqualTo(storedBytes());
        }
    }

    @Test
    void testInterruptedReadDoesNotDamageCache()
            throws IOException
    {
        TestingSource source = new TestingSource("blob", PAGE_SIZE);
        try (TestingCache cache = open()) {
            cache.assertRead(source, 0, PAGE_SIZE);
            source.takeLoads();
            try (Blob blob = cache.get(source)) {
                Thread.currentThread().interrupt();
                assertThatThrownBy(() -> blob.read(0, new byte[10], 0, 10)).isInstanceOf(ClosedByInterruptException.class);
                assertThat(Thread.interrupted()).isTrue();
                blob.read(0, new byte[10], 0, 10);
            }
            assertThat(source.loads).isEmpty();

            // A canceled query does not go on to read from the source either
            TestingSource missing = new TestingSource("missing", PAGE_SIZE);
            try (Blob blob = cache.get(missing)) {
                Thread.currentThread().interrupt();
                assertThatThrownBy(() -> blob.read(0, new byte[10], 0, 10)).isInstanceOf(ClosedByInterruptException.class);
                assertThat(Thread.interrupted()).isTrue();
            }
            assertThat(missing.loads).isEmpty();
        }
    }

    @Test
    void testExpiration()
            throws IOException
    {
        LocalBlobCacheConfig config = config().setCacheTtl(Duration.valueOf("1h"));
        List<TestingSource> sources = sources(10);
        try (TestingCache cache = new TestingCache(config)) {
            cache.awaitInitialized();
            sources.forEach(source -> cache.assertRead(source, 0, PAGE_SIZE));
            Files.setLastModifiedTime(cache.path(sources.getFirst(), 0), FileTime.from(Instant.now().minusSeconds(7200)));
        }
        try (TestingCache cache = new TestingCache(config)) {
            cache.awaitInitialized();
            assertThat(cache.path(sources.getFirst(), 0)).doesNotExist();
            assertThat(cache.cache.getDiskStats().getExpiredPages()).isEqualTo(1);
            assertThat(cache.cache.getCachedBytes()).isEqualTo(storedBytes());
        }

        // Expired pages are not served before they are deleted
        try (TestingCache cache = new TestingCache(config().setCacheTtl(Duration.valueOf("1s")))) {
            TestingSource source = new TestingSource("new", 10);
            cache.assertRead(source, 0, 10);
            assertEventually(() -> {
                source.takeLoads();
                cache.assertRead(source, 0, 10);
                assertThat(source.loads).hasSize(1);
            });
        }
    }

    @Test
    void testInvalidateBlob()
            throws IOException
    {
        try (TestingCache cache = open()) {
            cache.awaitInitialized();
            TestingSource source = new TestingSource("blob", 3 * PAGE_SIZE, true);
            TestingSource other = new TestingSource("other", PAGE_SIZE, true);
            cache.assertRead(source, 0, 3 * PAGE_SIZE);
            cache.assertRead(other, 0, PAGE_SIZE);
            cache.cache.tryInvalidate(source.key, cache.salt);
            assertThat(storedPages()).containsExactly(cache.path(other, 0));
            assertThat(cache.cache.getCachedBytes()).isEqualTo(storedBytes());
            // Not cached
            cache.cache.tryInvalidate(source.key, cache.salt);
            cache.assertRead(source, 0, PAGE_SIZE);
            cache.assertRead(other, 0, PAGE_SIZE);
            assertThat(source.lengthCalls).hasValue(2);
            assertThat(other.lengthCalls).hasValue(1);
        }
    }

    @Test
    void testDropCatalog()
            throws Exception
    {
        TestingSource source = new TestingSource("blob", PAGE_SIZE, true);
        BlobCacheManager manager = createManager();
        assertThat(manager.hasCapability(CAN_EXCEED_HEAP_SIZE)).isTrue();
        BlobCache cache = manager.create(CATALOG, Set.of(CAN_EXCEED_HEAP_SIZE));
        BlobCache otherCache = manager.create(new CatalogName("other"), Set.of(CAN_EXCEED_HEAP_SIZE));
        assertLoads(cache, source, true);
        assertLoads(otherCache, source, true);
        assertLoads(cache, source, false);

        // Running queries can still use a dropped catalog, but share nothing with its replacement
        manager.drop(CATALOG);
        assertLoads(cache, source, true);
        assertLoads(cache, source, false);
        BlobCache replacement = manager.create(CATALOG, Set.of(CAN_EXCEED_HEAP_SIZE));
        assertLoads(replacement, source, true);
        cache.tryInvalidate(CacheKey.of(CATALOG.toString()));
        assertLoads(cache, source, true);
        assertLoads(replacement, source, false);
        assertLoads(otherCache, source, false);
        assertThat(exportedMBeans()).hasSize(3);
        manager.shutdown();
        assertThat(exportedMBeans()).isEmpty();

        // Shutting down does not drop any catalog
        manager = createManager();
        assertLoads(manager.create(CATALOG, Set.of(CAN_EXCEED_HEAP_SIZE)), source, false);
        manager.shutdown();

        // Dropped before its first use after the restart
        manager = createManager();
        manager.drop(CATALOG);
        manager.shutdown();
        manager = createManager();
        assertLoads(manager.create(CATALOG, Set.of(CAN_EXCEED_HEAP_SIZE)), source, true);
        assertLoads(manager.create(new CatalogName("other"), Set.of(CAN_EXCEED_HEAP_SIZE)), source, false);
        manager.shutdown();
    }

    private static Set<ObjectName> exportedMBeans()
            throws MalformedObjectNameException
    {
        return getPlatformMBeanServer().queryNames(new ObjectName("io.trino.blob.cache.local:*"), null);
    }

    private BlobCacheManager createManager()
    {
        BlobCacheManagerFactory factory = getOnlyElement(new LocalBlobCachePlugin().getBlobCacheManagerFactories());
        assertThat(factory.getName()).isEqualTo("local");
        BlobCacheManager manager = factory.create(
                ImmutableMap.of("fs.cache.directories", directory.toString(), "fs.cache.max-sizes", "100MB"),
                new CacheManagerContext()
                {
                    @Override
                    public OpenTelemetry getOpenTelemetry()
                    {
                        return OpenTelemetry.noop();
                    }

                    @Override
                    public Tracer getTracer()
                    {
                        return noopTracer();
                    }
                });
        return manager;
    }

    private static void assertLoads(BlobCache cache, TestingSource source, boolean expected)
            throws IOException
    {
        source.takeLoads();
        source.lengthCalls.set(0);
        try (Blob blob = cache.get(source.key, source).orElseThrow()) {
            byte[] buffer = new byte[source.content.length];
            blob.read(0, buffer, 0, buffer.length);
            assertThat(buffer).isEqualTo(source.content);
        }
        assertThat(!source.takeLoads().isEmpty()).isEqualTo(expected);
        assertThat(source.lengthCalls).hasValue(expected ? 1 : 0);
    }

    @Test
    void testEvictionKeepsPopularPages()
            throws IOException
    {
        List<TestingSource> popular = sources(20);
        LocalBlobCacheConfig config = config().setMaxCacheSizes(ImmutableList.of(DataSize.ofBytes(100L * PAGE_SIZE)));
        try (TestingCache cache = new TestingCache(config)) {
            for (int i = 0; i < 3; i++) {
                popular.forEach(source -> cache.assertRead(source, 0, PAGE_SIZE));
            }
        }
        // Popularity survives a restart
        try (TestingCache cache = new TestingCache(config)) {
            cache.awaitInitialized();
            // Several times the size of the cache
            for (int i = 0; cache.cache.getDiskStats().getEvictedPages() < 300; i++) {
                cache.assertRead(new TestingSource("scan" + i, PAGE_SIZE), 0, PAGE_SIZE);
                cache.awaitEviction();
                if (i % 100 == 99) {
                    popular.forEach(source -> cache.assertRead(source, 0, PAGE_SIZE));
                }
            }

            popular.forEach(TestingSource::takeLoads);
            popular.forEach(source -> cache.assertRead(source, 0, PAGE_SIZE));
            assertThat(popular).allMatch(source -> source.loads.isEmpty());
        }
        assertThat(storedBytes()).isLessThanOrEqualTo(100L * PAGE_SIZE);
    }

    @Test
    void testEvictionReplacesOldWorkingSet()
            throws IOException
    {
        List<TestingSource> sources = sources(140);
        List<TestingSource> oldPages = sources.subList(0, 90);
        List<TestingSource> newPages = sources.subList(90, 140);
        LocalBlobCacheConfig config = config().setMaxCacheSizes(ImmutableList.of(DataSize.ofBytes(100L * PAGE_SIZE)));
        try (TestingCache cache = new TestingCache(config)) {
            for (int i = 0; i < 3; i++) {
                oldPages.forEach(source -> cache.assertRead(source, 0, PAGE_SIZE));
            }
            // There is only room for the new pages once they were read as often as the old ones
            for (int i = 0; i < 10; i++) {
                newPages.forEach(TestingSource::takeLoads);
                for (TestingSource source : newPages) {
                    cache.assertRead(source, 0, PAGE_SIZE);
                    cache.awaitEviction();
                }
            }
            assertThat(newPages).allMatch(source -> source.loads.isEmpty());
        }
    }

    // The space between the high watermark and the limit is smaller than a page
    @Test
    @Timeout(60)
    void testSmallLimit()
            throws IOException
    {
        for (int pages : new int[] {2, 10}) {
            long maxSize = pages * CacheDirectory.charge(PageFile.fileSize(new PositionProtection(), PAGE_SIZE)) - 1;
            LocalBlobCacheConfig config = config()
                    .setCacheDirectories(ImmutableList.of(directory.resolve("limit" + pages).toString()))
                    .setMaxCacheSizes(ImmutableList.of(DataSize.ofBytes(maxSize)));
            try (TestingCache cache = new TestingCache(config)) {
                for (int i = 0; cache.cache.getDiskStats().getEvictedPages() < 2L * pages; i++) {
                    cache.assertRead(new TestingSource("blob" + i, PAGE_SIZE), 0, PAGE_SIZE);
                }
            }
            assertThat(storedBytes(directory.resolve("limit" + pages))).isLessThanOrEqualTo(maxSize);
        }
    }

    // Writes that are slow to store their pages fill the cache. Once they finish, eviction resumes promptly.
    @Test
    @Timeout(60)
    void testEvictionAfterSlowWrites()
            throws Exception
    {
        long maxSize = 20 * CacheDirectory.charge(PageFile.fileSize(new PositionProtection(), PAGE_SIZE));
        DiskStats stats = new DiskStats();
        try (ExecutorService executor = newVirtualThreadPerTaskExecutor();
                SlowWrites protection = new SlowWrites();
                CacheDirectory cache = new CacheDirectory(directory, maxSize, PAGE_SIZE, Duration.valueOf("1d"), protection, stats)) {
            assertEventually(() -> assertThat(cache.isInitialized()).isTrue());
            // The 16 cached pages are within the eviction target of 18, and the 4 slow writes fill the
            // remaining space. The sweeper lists the shards in order, so the slow pages are in earlier
            // shards than any cached page, and a pass that has listed every cached page misses them.
            List<PageId> pages = pages(20).stream()
                    .sorted(Comparator.comparing(cache::path))
                    .collect(toImmutableList());
            List<PageId> slowPages = pages.subList(0, 4);
            List<PageId> cachedPages = pages.subList(4, 20);
            cachedPages.forEach(page -> assertThat(write(cache, page)).isTrue());

            protection.holdWrites();
            List<Future<Boolean>> slowWrites = slowPages.stream()
                    .map(page -> executor.submit(() -> write(cache, page)))
                    .collect(toImmutableList());
            protection.awaitHeldWrites(slowPages.size());
            assertThat(write(cache, new PageId(0, 0, 0))).isFalse();

            // Released once the sweeper found nothing to evict in 8 passes, after which a delay that
            // grows with each fruitless round would have reached 8 seconds
            protection.awaitListedFiles(8 * cachedPages.size());
            protection.finish();
            for (Future<Boolean> slowWrite : slowWrites) {
                assertThat(slowWrite.get()).isTrue();
            }
            // Evicted after the minimum retry delay, not one that grew
            assertEventually(Duration.valueOf("5s"), () -> assertThat(stats.getEvictedPages()).isGreaterThan(0));
        }
    }

    @Test
    void testMultipleDirectories()
            throws IOException
    {
        Path first = directory.resolve("first");
        Path second = directory.resolve("second");
        LocalBlobCacheConfig config = config()
                .setCacheDirectories(ImmutableList.of(first.toString(), second.toString()))
                .setMaxCacheSizes(ImmutableList.of(DataSize.valueOf("100MB"), DataSize.valueOf("300MB")))
                .setCachePageSize(DataSize.ofBytes(PAGE_SIZE / 10));
        TestingSource source = new TestingSource("blob", 100 * PAGE_SIZE);
        try (TestingCache cache = new TestingCache(config)) {
            cache.assertRead(source, 0, source.content.length);
            // Exceeded once in 10 billion runs, as the distribution depends on the random salt
            assertThat(storedPages(first)).hasSizeBetween(160, 340);
            assertThat(storedPages(second)).hasSizeBetween(660, 840);
            cache.cache.tryInvalidate(source.key, cache.salt);
            assertThat(storedPages(first)).isEmpty();
            assertThat(storedPages(second)).isEmpty();
        }
    }

    @Test
    void testDirectoryIsUsedOnce()
            throws IOException
    {
        try (TestingCache _ = open()) {
            assertThatThrownBy(this::open)
                    .isInstanceOf(IllegalStateException.class)
                    .hasMessageStartingWith("Cache directory is already in use by this or another server");
        }
        open().close();
    }

    @Test
    void testConcurrentReadsOfSamePages()
            throws Exception
    {
        int threads = 16;
        try (TestingCache cache = open();
                ExecutorService executor = newVirtualThreadPerTaskExecutor()) {
            cache.awaitInitialized();
            for (int round = 0; round < 20; round++) {
                TestingSource source = new TestingSource("blob" + round, 5 * PAGE_SIZE + 7);
                TestingSource exclusiveSource = new TestingSource("blob" + round, source.content.length)
                {
                    private final AtomicBoolean reading = new AtomicBoolean();

                    @Override
                    public void readFully(long position, byte[] buffer, int offset, int length)
                            throws IOException
                    {
                        assertThat(reading.compareAndSet(false, true)).isTrue();
                        super.readFully(position, buffer, offset, length);
                        reading.set(false);
                    }
                };
                CyclicBarrier barrier = new CyclicBarrier(threads);
                try (Blob sharedBlob = cache.get(exclusiveSource)) {
                    List<Future<?>> futures = new ArrayList<>();
                    for (int thread = 0; thread < threads; thread++) {
                        int seed = thread;
                        futures.add(executor.submit(() -> {
                            barrier.await();
                            Random random = new Random(seed);
                            for (int i = 0; i < 20; i++) {
                                int position = random.nextInt(source.content.length);
                                byte[] buffer = new byte[random.nextInt(source.content.length - position) + 1];
                                sharedBlob.read(position, buffer, 0, buffer.length);
                                assertThat(Arrays.equals(buffer, 0, buffer.length, source.content, position, position + buffer.length)).isTrue();
                                cache.assertRead(source, position, buffer.length);
                            }
                            return null;
                        }));
                    }
                    for (Future<?> future : futures) {
                        future.get();
                    }
                }
            }
            // Only one of several writes of a page is charged
            assertThat(cache.cache.getDiskStats().getDuplicateWrites()).isGreaterThan(0);
            assertThat(cache.cache.getCachedBytes()).isEqualTo(storedBytes());
        }
        assertThat(directory.resolve("v1/tmp")).isEmptyDirectory();
    }

    @Test
    void testConcurrentReadsDuringEviction()
            throws Exception
    {
        List<TestingSource> sources = sources(200);
        try (TestingCache cache = new TestingCache(config().setMaxCacheSizes(ImmutableList.of(DataSize.ofBytes(50L * PAGE_SIZE))));
                ExecutorService executor = newVirtualThreadPerTaskExecutor()) {
            List<Future<?>> futures = new ArrayList<>();
            for (int thread = 0; thread < 16; thread++) {
                int seed = thread;
                futures.add(executor.submit(() -> {
                    Random random = new Random(seed);
                    // Bounded, because readers that run until pages are evicted can starve the page writes that eviction needs
                    for (int i = 0; i < 2_000 && cache.cache.getDiskStats().getEvictedPages() < 100; i++) {
                        TestingSource source = sources.get(random.nextInt(sources.size()));
                        if (random.nextInt(10) == 0) {
                            cache.cache.tryInvalidate(source.key, cache.salt);
                        }
                        cache.assertRead(source, random.nextInt(PAGE_SIZE / 2), PAGE_SIZE / 2);
                    }
                    return null;
                }));
            }
            for (Future<?> future : futures) {
                future.get();
            }
            assertEventually(() -> assertThat(cache.cache.getDiskStats().getEvictedPages()).isGreaterThan(0));
            assertThat(cache.cache.getDiskStats().getCorruptPages()).isEqualTo(0);
            assertThat(cache.cache.getDiskStats().getFailedWrites()).isEqualTo(0);
            assertThat(cache.cache.getDiskStats().getFailedReads()).isEqualTo(0);
        }
        // A sweep that runs at the same time as a write or delete can miscount, but the next one corrects it
        try (TestingCache cache = open()) {
            cache.awaitInitialized();
            assertThat(cache.cache.getCachedBytes()).isEqualTo(storedBytes());
        }
    }

    @Test
    void testRememberLengthSkipsSourceOnWarmHit()
            throws IOException
    {
        TestingSource remembered = new TestingSource("remembered", 2 * PAGE_SIZE, true);
        TestingSource probed = new TestingSource("probed", 2 * PAGE_SIZE, false);
        try (TestingCache cache = open()) {
            // First open asks the source for its length and populates pages
            cache.assertRead(remembered, 0, remembered.content.length);
            assertThat(remembered.lengthCalls).hasValue(1);
            cache.assertRead(probed, 0, probed.content.length);
            assertThat(probed.lengthCalls).hasValue(1);

            // Subsequent opens skip source.length() when canRememberLength() is true,
            // and still call source.length() when canRememberLength() is false (e.g. Delta _delta_log)
            remembered.takeLoads();
            probed.takeLoads();
            for (int i = 0; i < 5; i++) {
                cache.assertRead(remembered, 0, remembered.content.length);
                cache.assertRead(probed, 0, probed.content.length);
            }
            assertThat(remembered.lengthCalls).hasValue(1);
            assertThat(remembered.loads).isEmpty();
            assertThat(probed.lengthCalls).hasValue(6);
            assertThat(probed.loads).isEmpty();
        }

        // The first page carries the length across restarts
        try (TestingCache cache = open()) {
            TestingSource afterRestart = new TestingSource("remembered", 2 * PAGE_SIZE, true);
            cache.assertRead(afterRestart, 0, remembered.content.length);
            cache.assertRead(afterRestart, 0, remembered.content.length);
            assertThat(afterRestart.lengthCalls).hasValue(0);
            assertThat(afterRestart.loads).isEmpty();
        }
    }

    @Test
    void testRememberLengthZeroByteFile()
            throws IOException
    {
        TestingSource empty = new TestingSource("empty", 0, true);
        try (TestingCache cache = open()) {
            cache.assertRead(empty, 0, 0);
            assertThat(empty.lengthCalls).hasValue(1);

            // Empty blobs have no first page
            cache.assertRead(empty, 0, 0);
            assertThat(empty.lengthCalls).hasValue(2);
        }
    }

    @Test
    void testRememberLengthWithoutFirstPage()
            throws IOException
    {
        try (TestingCache cache = open()) {
            // A failed read does not publish the length
            TestingSource missing = new TestingSource("blob", 2 * PAGE_SIZE, true)
            {
                @Override
                public void readFully(long position, byte[] buffer, int offset, int length)
                        throws IOException
                {
                    throw new FileNotFoundException("missing");
                }
            };
            try (Blob blob = cache.get(missing)) {
                assertThatThrownBy(() -> blob.read(PAGE_SIZE, new byte[1], 0, 1))
                        .isInstanceOf(FileNotFoundException.class)
                        .hasMessage("missing");
            }

            TestingSource source = new TestingSource("blob", 2 * PAGE_SIZE, true);
            cache.assertRead(source, PAGE_SIZE, PAGE_SIZE);
            cache.assertRead(source, PAGE_SIZE, PAGE_SIZE);
            assertThat(source.lengthCalls).hasValue(1);
            assertThat(source.takeLoads()).containsExactly(new Load(PAGE_SIZE, PAGE_SIZE));
            assertThat(cache.path(source, 0)).doesNotExist();

            TestingSource probed = new TestingSource("blob", 2 * PAGE_SIZE, false);
            cache.assertRead(probed, PAGE_SIZE, PAGE_SIZE);
            assertThat(probed.lengthCalls).hasValue(1);
            assertThat(probed.takeLoads()).isEmpty();

            // Without page zero, only the length is invalidated
            cache.cache.tryInvalidate(source.key, cache.salt);
            cache.assertRead(source, PAGE_SIZE, PAGE_SIZE);
            assertThat(source.lengthCalls).hasValue(2);
            assertThat(source.takeLoads()).isEmpty();

            cache.cache.tryInvalidate(CacheKey.of(CATALOG.toString()), cache.salt);
            cache.assertRead(source, PAGE_SIZE, PAGE_SIZE);
            assertThat(source.lengthCalls).hasValue(3);
            assertThat(source.takeLoads()).containsExactly(new Load(PAGE_SIZE, PAGE_SIZE));
        }
    }

    @Test
    void testCollidingLengthSlots()
            throws IOException
    {
        try (TestingCache cache = open()) {
            // The catalog salt is random, so colliding names differ between runs
            Map<Integer, String> names = new HashMap<>();
            String firstName = null;
            String secondName = null;
            for (int i = 0; firstName == null; i++) {
                secondName = "blob" + i;
                firstName = names.putIfAbsent(cache.lengthSlot(new TestingSource(secondName, 0)), secondName);
            }
            TestingSource first = new TestingSource(firstName, PAGE_SIZE + 17, true);
            TestingSource second = new TestingSource(secondName, PAGE_SIZE + 31, true);

            cache.assertRead(first, PAGE_SIZE, 17);
            cache.assertRead(second, PAGE_SIZE, 31);
            // The second blob displaced the first
            cache.get(first).close();
            assertThat(first.lengthCalls).hasValue(2);

            // Invalidating the first blob leaves the length of the second in place
            cache.cache.tryInvalidate(first.key, cache.salt);
            cache.assertRead(second, PAGE_SIZE, 31);
            assertThat(second.lengthCalls).hasValue(1);
            cache.assertRead(first, PAGE_SIZE, 17);
            assertThat(first.lengthCalls).hasValue(3);
        }
    }

    @Test
    void testOnlyRememberLengthForEligibleReads()
            throws IOException
    {
        try (TestingCache cache = open()) {
            TestingSource source = new TestingSource("blob", 2 * PAGE_SIZE + 17, true);
            cache.assertRead(source, source.content.length, 0);
            cache.assertRead(source, PAGE_SIZE, 1);
            cache.assertRead(new TestingSource("blob", 2 * PAGE_SIZE + 17, false), 2 * PAGE_SIZE, 1);
            cache.assertRead(source, 2 * PAGE_SIZE, 1);
            assertThat(source.lengthCalls).hasValue(3);
            assertThat(source.takeLoads()).containsExactly(new Load(PAGE_SIZE, PAGE_SIZE));

            // A declared length takes precedence on open and leaves the remembered length in place
            TestingSource declared = new TestingSource("blob", PAGE_SIZE, false);
            try (Blob blob = cache.get(declared)) {
                assertThat(blob.length()).isEqualTo(PAGE_SIZE);
            }
            // Damaging the last page forces a reload, so the length can only come from memory
            Files.write(cache.path(source, 2), new byte[0]);
            cache.assertRead(source, 2 * PAGE_SIZE, 1);
            assertThat(source.lengthCalls).hasValue(3);
            assertThat(source.takeLoads()).containsExactly(new Load(2 * PAGE_SIZE, 17));
        }
    }

    @Test
    void testInvalidationBetweenOpenAndRead()
            throws IOException
    {
        try (TestingCache cache = open()) {
            TestingSource source = new TestingSource("blob", 2 * PAGE_SIZE, true)
            {
                @Override
                public long length()
                        throws IOException
                {
                    long length = super.length();
                    if (lengthCalls.get() == 1) {
                        cache.cache.tryInvalidate(super.key, cache.salt);
                    }
                    return length;
                }
            };
            // The first length lookup spans an invalidation, so its length is not published
            cache.assertRead(source, PAGE_SIZE, 1);
            cache.assertRead(source, PAGE_SIZE, 1);
            assertThat(source.lengthCalls).hasValue(2);

            // A blob opened with a remembered length does not publish it again after an invalidation
            try (Blob blob = cache.get(source)) {
                cache.cache.tryInvalidate(source.key, cache.salt);
                blob.read(PAGE_SIZE, new byte[1], 0, 1);
            }
            assertThat(source.lengthCalls).hasValue(2);

            // Invalidating a blob in another slot does not prevent publishing
            TestingSource other = Stream.iterate(0, i -> i + 1)
                    .map(i -> new TestingSource("other" + i, 0))
                    .filter(candidate -> cache.lengthSlot(candidate) != cache.lengthSlot(source))
                    .findFirst().orElseThrow();
            try (Blob blob = cache.get(source)) {
                assertThat(source.lengthCalls).hasValue(3);
                cache.cache.tryInvalidate(other.key, cache.salt);
                blob.read(PAGE_SIZE, new byte[1], 0, 1);
            }
            cache.assertRead(source, PAGE_SIZE, 1);
            assertThat(source.lengthCalls).hasValue(3);
        }
    }

    @Test
    void testOnlyRememberEligibleFirstPage()
            throws IOException
    {
        try (TestingCache cache = open()) {
            TestingSource source = new TestingSource("blob", 2 * PAGE_SIZE, true);
            cache.assertRead(new TestingSource("blob", PAGE_SIZE, false), 0, PAGE_SIZE);
            cache.assertRead(source, 0, PAGE_SIZE);
            assertThat(source.lengthCalls).hasValue(1);
            cache.assertRead(source, 0, PAGE_SIZE);
            assertThat(source.lengthCalls).hasValue(1);

            TestingSource probed = new TestingSource("blob", 2 * PAGE_SIZE, false);
            cache.assertRead(probed, 0, PAGE_SIZE);
            assertThat(probed.lengthCalls).hasValue(1);
            assertThat(probed.takeLoads()).isEmpty();
        }
    }

    @Test
    void testRememberLengthExpiration()
            throws IOException
    {
        TestingSource source = new TestingSource("expiring", 10, true);
        BlobMetadata metadata = new BlobMetadata(10, Instant.now().minusSeconds(1800).getEpochSecond(), true);
        try (TestingCache cache = new TestingCache(config().setCacheTtl(Duration.valueOf("1h")))) {
            cache.awaitInitialized();
            PageId page = PageId.firstPage(source.key, cache.salt.value(), PAGE_SIZE);
            CacheDirectory directory = cache.cache.directory(page);
            assertThat(directory.write(page, metadata, source.content, 0, 10)).isTrue();

            // Evict the first page between looking up the length and reading the data.
            try (Blob blob = cache.get(source)) {
                directory.delete(page);
                blob.read(0, new byte[10], 0, 10);
            }
            assertThat(source.lengthCalls).hasValue(0);
            assertThat(directory.rememberedLength(page)).contains(metadata);
            assertThat(source.takeLoads()).containsExactly(new Load(0, 10));

            // Only page zero inherits the lookup time.
            TestingSource other = new TestingSource("two-pages", 2 * PAGE_SIZE, true);
            PageId second = PageId.firstPage(other.key, cache.salt.value(), PAGE_SIZE).withIndex(1);
            BlobMetadata older = new BlobMetadata(other.content.length, metadata.timestampSeconds(), true);
            assertThat(cache.cache.directory(second).write(second, older, other.content, PAGE_SIZE, PAGE_SIZE)).isTrue();
            BlobMetadata written = PageFile.readBlobMetadata(new PositionProtection(), cache.path(other, 1), second);
            assertThat(written.canRememberLength()).isFalse();
            assertThat(written.timestampSeconds()).isGreaterThan(metadata.timestampSeconds());
        }

        // Shorten the TTL so the stored timestamp is expired without waiting for the clock.
        try (TestingCache cache = new TestingCache(config().setCacheTtl(Duration.valueOf("10m")))) {
            cache.awaitInitialized();
            PageId page = PageId.firstPage(source.key, cache.salt.value(), PAGE_SIZE);
            CacheDirectory directory = cache.cache.directory(page);
            assertThat(directory.blobLength(page)).hasValue(10);
            try (Blob blob = cache.get(source)) {
                assertThat(blob.length()).isEqualTo(10);
            }
            assertThat(source.lengthCalls).hasValue(1);

            // A blob opened before expiry still has the old lookup time.
            try (Blob blob = new LocalBlob(noopTracer(), cache.cache, source.key, page, source, metadata, 0, cache.stats)) {
                byte[] buffer = new byte[10];
                blob.read(0, buffer, 0, 5);
                blob.read(5, buffer, 5, 5);
                assertThat(buffer).isEqualTo(source.content);
            }
            assertThat(source.takeLoads()).containsExactly(new Load(0, 10));
            assertThat(directory.rememberedLength(page)).isEmpty();
            cache.assertRead(source, 0, 10);
            assertThat(source.lengthCalls).hasValue(2);
            assertThat(source.takeLoads()).isEmpty();

            // A length in the memory table also expires with its original lookup
            TestingSource tail = new TestingSource("tail", 2 * PAGE_SIZE, true);
            PageId tailPage = PageId.firstPage(tail.key, cache.salt.value(), PAGE_SIZE);
            BlobMetadata expiring = new BlobMetadata(tail.content.length, Instant.now().minusSeconds(590).getEpochSecond(), true);
            try (Blob blob = new LocalBlob(noopTracer(), cache.cache, tail.key, tailPage, tail, expiring, 0, cache.stats)) {
                blob.read(PAGE_SIZE, new byte[1], 0, 1);
            }
            cache.get(tail).close();
            assertThat(tail.lengthCalls).hasValue(0);
            assertEventually(() -> assertThat(cache.cache.directory(tailPage).canReuseLength(expiring)).isFalse());
            cache.assertRead(tail, PAGE_SIZE, 1);
            assertThat(tail.lengthCalls).hasValue(1);
            assertThat(tail.takeLoads()).containsExactly(new Load(PAGE_SIZE, PAGE_SIZE));
        }
    }

    private LocalBlobCacheConfig config()
    {
        return new LocalBlobCacheConfig()
                .setCacheDirectories(ImmutableList.of(directory.toString()))
                .setMaxCacheSizes(ImmutableList.of(DataSize.valueOf("100MB")))
                .setCachePageSize(DataSize.ofBytes(PAGE_SIZE));
    }

    private TestingCache open()
            throws IOException
    {
        return new TestingCache(config());
    }

    private static List<TestingSource> sources(int count)
    {
        return Stream.iterate(0, i -> i + 1)
                .limit(count)
                .map(i -> new TestingSource("blob" + i, PAGE_SIZE))
                .collect(toImmutableList());
    }

    private static List<PageId> pages(int count)
    {
        return Stream.iterate(0, i -> i + 1)
                .limit(count)
                .map(i -> PageId.firstPage(CacheKey.of("page" + i), HashCode.fromInt(0), PAGE_SIZE))
                .collect(toImmutableList());
    }

    private static boolean write(CacheDirectory cache, PageId page)
    {
        return cache.write(page, new BlobMetadata(PAGE_SIZE, Instant.now().getEpochSecond(), false), new byte[PAGE_SIZE], 0, PAGE_SIZE);
    }

    private List<Path> storedPages()
    {
        return storedPages(directory);
    }

    private static List<Path> storedPages(Path directory)
    {
        // Only page files, as temporary files come and go while the tree is walked
        try (Stream<Path> files = Files.walk(directory.resolve("v1/data"))) {
            return files.filter(file -> PageId.fromFileName(file.getFileName().toString().replaceFirst("\\..*", "")).isPresent())
                    .collect(toImmutableList());
        }
        catch (IOException e) {
            throw new AssertionError(e);
        }
    }

    private long storedBytes()
    {
        return storedBytes(directory);
    }

    static long storedBytes(Path directory)
    {
        return storedPages(directory).stream()
                .mapToLong(file -> CacheDirectory.charge(file.toFile().length()))
                .sum();
    }

    private static class TestingCache
            implements AutoCloseable
    {
        private final LocalBlobCache cache;
        private final CatalogSalt salt;
        private final LocalBlobCacheStats stats = new LocalBlobCacheStats();

        public TestingCache(LocalBlobCacheConfig config)
                throws IOException
        {
            cache = new LocalBlobCache(noopTracer(), config, DiskSpaceManager.NO_OP);
            salt = cache.catalogSalt(CATALOG);
        }

        public Blob get(TestingSource source)
                throws IOException
        {
            return cache.get(source.key, source, salt, stats).orElseThrow();
        }

        public void assertRead(TestingSource source, int position, int length)
        {
            try (Blob blob = get(source)) {
                assertThat(blob.length()).isEqualTo(source.content.length);
                byte[] buffer = new byte[length + 20];
                blob.read(position, buffer, 10, length);
                assertThat(Arrays.equals(buffer, 10, length + 10, source.content, position, position + length)).isTrue();
                assertThat(Arrays.copyOf(buffer, 10)).containsOnly(0);
                assertThat(Arrays.copyOfRange(buffer, length + 10, length + 20)).containsOnly(0);
            }
            catch (IOException e) {
                throw new AssertionError(e);
            }
        }

        public Path path(TestingSource source, long page)
        {
            return cache.path(PageId.firstPage(source.key, salt.value(), cache.pageSize()).withIndex(page));
        }

        public int lengthSlot(TestingSource source)
        {
            return LocalBlobCache.lengthSlot(PageId.firstPage(source.key, salt.value(), cache.pageSize()));
        }

        public void awaitInitialized()
        {
            assertEventually(() -> assertThat(cache.isInitialized()).isTrue());
        }

        /**
         * Waits for a running eviction. Reads are faster, and most of the pages they load would not be stored.
         */
        public void awaitEviction()
        {
            assertEventually(() -> assertThat(cache.getCachedBytes()).isLessThanOrEqualTo(cache.getMaxCachedBytes() * 95 / 100));
        }

        @Override
        public void close()
        {
            cache.shutdown();
        }
    }

    /**
     * Once holding starts, holds every write after it reserved its space, as a slow disk would, until
     * the writes are allowed to finish. The held writes have not created any file yet, so until then
     * only the sweeper checks the suffix of file names, once for each page file it lists.
     */
    private static class SlowWrites
            implements PageProtection, AutoCloseable
    {
        private final PageProtection delegate = new PositionProtection();
        private final AtomicInteger heldWrites = new AtomicInteger();
        private final AtomicInteger listedFiles = new AtomicInteger();
        private final CountDownLatch finished = new CountDownLatch(1);
        private volatile boolean holding;

        public void holdWrites()
        {
            holding = true;
        }

        public void awaitHeldWrites(int count)
        {
            assertEventually(() -> assertThat(heldWrites.get()).isEqualTo(count));
        }

        public void awaitListedFiles(int count)
        {
            assertEventually(() -> assertThat(listedFiles.get()).isGreaterThanOrEqualTo(count));
        }

        public void finish()
        {
            finished.countDown();
        }

        @Override
        public int sealSize()
        {
            return delegate.sealSize();
        }

        @Override
        public String fileSuffix()
        {
            if (holding) {
                listedFiles.incrementAndGet();
            }
            return delegate.fileSuffix();
        }

        @Override
        public HashCode protectHash(String purpose, HashCode hash)
        {
            return delegate.protectHash(purpose, hash);
        }

        @Override
        public BlockSealer sealer(PageId page)
        {
            if (holding) {
                heldWrites.incrementAndGet();
                awaitUninterruptibly(finished);
            }
            return delegate.sealer(page);
        }

        @Override
        public BlockOpener opener(PageId page)
        {
            return delegate.opener(page);
        }

        @Override
        public void close()
        {
            finish();
        }
    }

    private record Load(long position, int length) {}

    private static class TestingSource
            implements BlobSource
    {
        private final CacheKey key;
        private final byte[] content;
        private final boolean canRememberLength;
        private final List<Load> loads = new ArrayList<>();
        final AtomicInteger lengthCalls = new AtomicInteger();
        private int closes;

        public TestingSource(String name, int length)
        {
            this(name, length, false);
        }

        public TestingSource(String name, int length, boolean canRememberLength)
        {
            key = CacheKey.of(CATALOG.toString(), "data", name);
            content = new byte[length];
            new Random(name.hashCode()).nextBytes(content);
            this.canRememberLength = canRememberLength;
        }

        @Override
        public long length()
                throws IOException
        {
            lengthCalls.incrementAndGet();
            return content.length;
        }

        @Override
        public boolean canRememberLength()
        {
            return canRememberLength;
        }

        @Override
        public void readFully(long position, byte[] buffer, int offset, int length)
                throws IOException
        {
            synchronized (this) {
                loads.add(new Load(position, length));
            }
            System.arraycopy(content, (int) position, buffer, offset, length);
        }

        public synchronized List<Load> takeLoads()
        {
            List<Load> result = ImmutableList.copyOf(loads);
            loads.clear();
            return result;
        }

        @Override
        public synchronized void close()
        {
            closes++;
        }

        @Override
        public String toString()
        {
            return key.components().getLast();
        }
    }
}
