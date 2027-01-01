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

import alluxio.client.file.cache.PageId;
import alluxio.client.file.cache.PageStore;
import alluxio.client.file.cache.store.PageStoreOptions;
import com.google.common.collect.HashMultiset;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMultiset;
import com.google.common.collect.Iterables;
import com.google.common.collect.Multiset;
import io.airlift.slice.Slices;
import io.airlift.units.DataSize;
import io.airlift.units.Duration;
import io.opentelemetry.api.common.Attributes;
import io.opentelemetry.sdk.trace.data.SpanData;
import io.trino.disk.LocalDiskSpaceManager;
import io.trino.filesystem.Location;
import io.trino.filesystem.TrinoFileSystem;
import io.trino.filesystem.TrinoInput;
import io.trino.filesystem.TrinoInputFile;
import io.trino.filesystem.cache.CacheFileSystem;
import io.trino.filesystem.cache.CacheKeyProvider;
import io.trino.filesystem.memory.MemoryFileSystemFactory;
import io.trino.filesystem.tracing.TracingBlobCache;
import io.trino.filesystem.tracing.TracingFileSystemFactory;
import io.trino.spi.cache.BlobCache;
import io.trino.spi.cache.CacheKey;
import io.trino.spi.catalog.CatalogName;
import io.trino.spi.security.ConnectorIdentity;
import io.trino.testing.TestingTelemetry;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;
import org.junit.jupiter.api.TestInstance.Lifecycle;
import org.weakref.jmx.MBeanExporter;
import org.weakref.jmx.testing.TestingMBeanServer;

import java.io.EOFException;
import java.io.FileNotFoundException;
import java.io.IOException;
import java.io.OutputStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.List;
import java.util.Optional;
import java.util.Random;
import java.util.Set;

import static com.google.common.io.MoreFiles.deleteRecursively;
import static com.google.common.io.RecursiveDeleteOption.ALLOW_INSECURE;
import static io.trino.blob.cache.alluxio.TestingBlobCache.testingBlobCache;
import static io.trino.blob.cache.alluxio.TestingCacheKeyProvider.testingCacheKeyForLocation;
import static io.trino.filesystem.tracing.CacheSystemAttributes.CACHE_FILE_LOCATION;
import static io.trino.filesystem.tracing.CacheSystemAttributes.CACHE_FILE_READ_POSITION;
import static io.trino.filesystem.tracing.CacheSystemAttributes.CACHE_FILE_READ_SIZE;
import static io.trino.filesystem.tracing.CacheSystemAttributes.CACHE_FILE_WRITE_POSITION;
import static io.trino.filesystem.tracing.CacheSystemAttributes.CACHE_FILE_WRITE_SIZE;
import static io.trino.filesystem.tracing.CacheSystemAttributes.CACHE_KEY;
import static io.trino.filesystem.tracing.FileSystemAttributes.FILE_LOCATION;
import static io.trino.filesystem.tracing.FileSystemAttributes.FILE_READ_POSITION;
import static io.trino.filesystem.tracing.FileSystemAttributes.FILE_READ_SIZE;
import static io.trino.testing.MultisetAssertions.assertMultisetsEqual;
import static java.util.Objects.requireNonNull;
import static java.util.Objects.requireNonNullElse;
import static java.util.concurrent.TimeUnit.SECONDS;
import static java.util.stream.Collectors.toCollection;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

@TestInstance(Lifecycle.PER_CLASS)
public class TestAlluxioCacheFileSystemAccessOperations
{
    private static final int CACHE_SIZE = 1024;
    private static final int PAGE_SIZE = 128;
    // Alluxio reserves 5% of the cache size for overhead, which leaves room for seven pages rather than eight
    private static final int CACHED_PAGES = 7;
    // Keys each file by its location alone and lets its length be remembered, as Iceberg and
    // Delta Lake do for files they never overwrite
    private static final CacheKeyProvider LOCATION_KEYS = new CacheKeyProvider()
    {
        @Override
        public Optional<CacheKey> getCacheKey(TrinoInputFile inputFile)
        {
            return Optional.of(CacheKeyProvider.locationKey(inputFile.location()));
        }

        @Override
        public boolean canRememberLength(TrinoInputFile inputFile)
        {
            return true;
        }
    };

    private final TestingTelemetry testingTelemetry = TestingTelemetry.create("alluxio-cache");
    private final TestingCacheKeyProvider cacheKeyProvider = new TestingCacheKeyProvider(true);
    private TracingFileSystemFactory tracingFileSystemFactory;
    private AlluxioCache alluxioCache;
    private CacheFileSystem fileSystem;
    private Path tempDirectory;
    private PageStore pageStore;

    @BeforeAll
    public void setUp()
            throws IOException
    {
        tempDirectory = Files.createTempDirectory("test");
        AlluxioCacheConfig configuration = cacheConfiguration("cache")
                .disableTTL();

        tracingFileSystemFactory = new TracingFileSystemFactory(testingTelemetry.getTracer(), new MemoryFileSystemFactory());
        alluxioCache = new AlluxioCache(testingTelemetry.getTracer(), configuration, new LocalDiskSpaceManager());
        fileSystem = cacheFileSystem(alluxioCache, cacheKeyProvider);
        pageStore = PageStore.create(Iterables.getOnlyElement(PageStoreOptions.create(AlluxioConfigurationFactory.create(configuration))));
    }

    @AfterAll
    public void tearDown()
            throws Exception
    {
        // The cache is not Guice managed here, so its @PreDestroy does not run and the page
        // store keeps the cache directory open
        alluxioCache.shutdown();
        alluxioCache = null;
        tracingFileSystemFactory = null;
        fileSystem = null;
        deleteRecursively(tempDirectory, ALLOW_INSECURE);
        tempDirectory = null;
    }

    @AfterEach
    public void nextCacheId()
    {
        cacheKeyProvider.increaseCacheVersion();
    }

    @Test
    public void testCache()
            throws IOException
    {
        Location location = getRootLocation().appendPath("hello");
        byte[] content = "hello world".getBytes(StandardCharsets.UTF_8);
        try (OutputStream output = fileSystem.newOutputFile(location).create()) {
            output.write(content);
        }

        int readTimes = 3;
        assertCacheOperations(0, location, content, readTimes,
                ImmutableMultiset.<CacheOperationSpan>builder()
                        .add(new CacheOperationSpan("InputFile.length", location.toString()))
                        .add(new CacheOperationSpan("InputFile.newInput", location.toString()))
                        .addCopies(new CacheOperationSpan("Alluxio.readCached", location.toString(), 11), readTimes)
                        .addCopies(new CacheOperationSpan("AlluxioCacheManager.get", cacheKey(location, cacheKeyProvider.currentCacheVersion()), 0, 11), readTimes)
                        .add(new CacheOperationSpan("AlluxioCacheManager.put", cacheKey(location, cacheKeyProvider.currentCacheVersion()), 0, 11))
                        .add(new CacheOperationSpan("Alluxio.writeCache", location.toString(), 11))
                        .add(new CacheOperationSpan("Input.readFully", location.toString(), 11))
                        .build());

        byte[] modifiedContent = "modified content".getBytes(StandardCharsets.UTF_8);
        fileSystem.newOutputFile(location).createOrOverwrite(modifiedContent);

        // Clear the cache, as lastModified time might be unchanged
        cacheKeyProvider.increaseCacheVersion();

        readTimes = 7;
        assertCacheOperations(0, location, modifiedContent, readTimes,
                ImmutableMultiset.<CacheOperationSpan>builder()
                        .add(new CacheOperationSpan("InputFile.length", location.toString()))
                        .add(new CacheOperationSpan("InputFile.newInput", location.toString()))
                        .add(new CacheOperationSpan("Input.readFully", location.toString(), 16))
                        .add(new CacheOperationSpan("Alluxio.writeCache", location.toString(), 16))
                        .add(new CacheOperationSpan("AlluxioCacheManager.put", cacheKey(location, cacheKeyProvider.currentCacheVersion()), 0, 16))
                        .addCopies(new CacheOperationSpan("AlluxioCacheManager.get", cacheKey(location, cacheKeyProvider.currentCacheVersion()), 0, 16), readTimes)
                        .addCopies(new CacheOperationSpan("Alluxio.readCached", location.toString(), 16), readTimes)
                        .build());
    }

    @Test
    public void testPartialCacheHits()
            throws IOException
    {
        Location location = getRootLocation().appendPath("partial");
        byte[] content = new byte[2 * PAGE_SIZE];
        for (int i = 0; i < content.length; i++) {
            content[i] = (byte) i;
        }
        try (OutputStream output = fileSystem.newOutputFile(location).create()) {
            output.write(content);
        }

        assertCacheOperations(location, Arrays.copyOf(content, PAGE_SIZE),
                ImmutableMultiset.<CacheOperationSpan>builder()
                        .add(new CacheOperationSpan("InputFile.length", location.toString()))
                        .add(new CacheOperationSpan("InputFile.newInput", location.toString()))
                        .add(new CacheOperationSpan("Alluxio.readCached", "memory:///partial", 0, PAGE_SIZE))
                        .add(new CacheOperationSpan("AlluxioCacheManager.get", cacheKey(location, cacheKeyProvider.currentCacheVersion()), 0, PAGE_SIZE))
                        .add(new CacheOperationSpan("Input.readFully", location.toString(), 0, PAGE_SIZE))
                        .add(new CacheOperationSpan("Alluxio.writeCache", location.toString(), 0, PAGE_SIZE))
                        .add(new CacheOperationSpan("AlluxioCacheManager.put", cacheKey(location, cacheKeyProvider.currentCacheVersion()), 0, PAGE_SIZE))
                        .build());

        assertCacheOperations(location, Arrays.copyOf(content, PAGE_SIZE + 10),
                ImmutableMultiset.<CacheOperationSpan>builder()
                        .add(new CacheOperationSpan("InputFile.newInput", location.toString()))
                        .add(new CacheOperationSpan("Alluxio.readCached", location.toString(), 0, PAGE_SIZE + 10))
                        .add(new CacheOperationSpan("AlluxioCacheManager.get", cacheKey(location, cacheKeyProvider.currentCacheVersion()), 0, PAGE_SIZE))
                        .add(new CacheOperationSpan("AlluxioCacheManager.get", cacheKey(location, cacheKeyProvider.currentCacheVersion()), PAGE_SIZE, 10))
                        .add(new CacheOperationSpan("Input.readFully", location.toString(), PAGE_SIZE, PAGE_SIZE))
                        .add(new CacheOperationSpan("Alluxio.writeCache", location.toString(), PAGE_SIZE, PAGE_SIZE))
                        .add(new CacheOperationSpan("AlluxioCacheManager.put", cacheKey(location, cacheKeyProvider.currentCacheVersion()), PAGE_SIZE, PAGE_SIZE))
                        .build());

        assertCacheOperations(location, Arrays.copyOf(content, PAGE_SIZE + 10),
                ImmutableMultiset.<CacheOperationSpan>builder()
                        .add(new CacheOperationSpan("AlluxioCacheManager.get", cacheKey(location, cacheKeyProvider.currentCacheVersion()), 0, PAGE_SIZE))
                        .add(new CacheOperationSpan("AlluxioCacheManager.get", cacheKey(location, cacheKeyProvider.currentCacheVersion()), PAGE_SIZE, 10))
                        .add(new CacheOperationSpan("Alluxio.readCached", location.toString(), PAGE_SIZE + 10))
                        .build());

        assertCacheOperations(location, content,
                ImmutableMultiset.<CacheOperationSpan>builder()
                        .add(new CacheOperationSpan("AlluxioCacheManager.get", cacheKey(location, cacheKeyProvider.currentCacheVersion()), 0, PAGE_SIZE))
                        .add(new CacheOperationSpan("AlluxioCacheManager.get", cacheKey(location, cacheKeyProvider.currentCacheVersion()), PAGE_SIZE, PAGE_SIZE))
                        .add(new CacheOperationSpan("Alluxio.readCached", location.toString(), 0, PAGE_SIZE * 2))
                        .build());
    }

    @Test
    public void testCachedPagesAfterMiss()
            throws IOException
    {
        Location location = getRootLocation().appendPath("cachedAfterMiss");
        byte[] content = new byte[6 * PAGE_SIZE + 17];
        new Random(1).nextBytes(content);
        fileSystem.newOutputFile(location).createOrOverwrite(content);

        try (TrinoInput input = fileSystem.newInputFile(location).newInput()) {
            input.readFully(PAGE_SIZE, 2 * PAGE_SIZE);
            input.readFully(5 * PAGE_SIZE, PAGE_SIZE + 17);

            List<SpanData> spans = testingTelemetry.captureSpans(() -> {
                byte[] result = new byte[content.length + 2];
                input.readFully(3, result, 5, content.length - 3);
                assertThat(Arrays.copyOfRange(result, 5, result.length)).isEqualTo(Arrays.copyOfRange(content, 3, content.length));
            });
            String cacheKey = cacheKey(location, cacheKeyProvider.currentCacheVersion());
            assertThat(getCacheOperations(spans))
                    .filteredOn(operation -> operation.spanName().equals("Input.readFully") || operation.spanName().equals("AlluxioCacheManager.get"))
                    .containsExactlyInAnyOrder(
                            new CacheOperationSpan("AlluxioCacheManager.get", cacheKey, 3, PAGE_SIZE - 3),
                            new CacheOperationSpan("AlluxioCacheManager.get", cacheKey, PAGE_SIZE, PAGE_SIZE),
                            new CacheOperationSpan("AlluxioCacheManager.get", cacheKey, 2 * PAGE_SIZE, PAGE_SIZE),
                            new CacheOperationSpan("AlluxioCacheManager.get", cacheKey, 3 * PAGE_SIZE, PAGE_SIZE),
                            new CacheOperationSpan("AlluxioCacheManager.get", cacheKey, 4 * PAGE_SIZE, PAGE_SIZE),
                            new CacheOperationSpan("AlluxioCacheManager.get", cacheKey, 5 * PAGE_SIZE, PAGE_SIZE),
                            new CacheOperationSpan("AlluxioCacheManager.get", cacheKey, 6 * PAGE_SIZE, 17),
                            new CacheOperationSpan("Input.readFully", location.toString(), 0, PAGE_SIZE),
                            new CacheOperationSpan("Input.readFully", location.toString(), 3 * PAGE_SIZE, 2 * PAGE_SIZE));
        }
    }

    @Test
    public void testMissDoesNotEvictRestOfRead()
            throws IOException
    {
        Location location = getRootLocation().appendPath("fullCache");
        byte[] content = new byte[CACHED_PAGES * PAGE_SIZE];
        new Random(1).nextBytes(content);
        fileSystem.newOutputFile(location).createOrOverwrite(content);
        Location otherLocation = createFile("evictsOnePage", PAGE_SIZE);

        try (TrinoInput input = fileSystem.newInputFile(location).newInput();
                TrinoInput otherInput = fileSystem.newInputFile(otherLocation).newInput()) {
            input.readFully(0, content.length);
            // Evicts the first page, which is the least recently used
            otherInput.readFully(0, PAGE_SIZE);

            List<SpanData> spans = testingTelemetry.captureSpans(() ->
                    assertThat(input.readFully(0, content.length)).isEqualTo(Slices.wrappedBuffer(content)));
            assertThat(getCacheOperations(spans))
                    .filteredOn(operation -> operation.spanName().equals("Input.readFully"))
                    .containsExactly(new CacheOperationSpan("Input.readFully", location.toString(), 0, PAGE_SIZE));
        }
    }

    @Test
    public void testMultiPageExternalsReads()
            throws IOException
    {
        Location location = getRootLocation().appendPath("multipage");
        byte[] content = new byte[2 * PAGE_SIZE];
        for (int i = 0; i < content.length; i++) {
            content[i] = (byte) i;
        }
        try (OutputStream output = fileSystem.newOutputFile(location).create()) {
            output.write(content);
        }

        assertCacheOperations(location, Arrays.copyOf(content, PAGE_SIZE + 1),
                ImmutableMultiset.<CacheOperationSpan>builder()
                        .add(new CacheOperationSpan("InputFile.length", location.toString()))
                        .add(new CacheOperationSpan("InputFile.newInput", location.toString()))
                        .add(new CacheOperationSpan("AlluxioCacheManager.get", cacheKey(location, cacheKeyProvider.currentCacheVersion()), 0, PAGE_SIZE))
                        .add(new CacheOperationSpan("AlluxioCacheManager.get", cacheKey(location, cacheKeyProvider.currentCacheVersion()), PAGE_SIZE, 1))
                        .add(new CacheOperationSpan("AlluxioCacheManager.put", cacheKey(location, cacheKeyProvider.currentCacheVersion()), 0, PAGE_SIZE))
                        .add(new CacheOperationSpan("AlluxioCacheManager.put", cacheKey(location, cacheKeyProvider.currentCacheVersion()), PAGE_SIZE, PAGE_SIZE))
                        .add(new CacheOperationSpan("Alluxio.readCached", location.toString(), PAGE_SIZE + 1))
                        .add(new CacheOperationSpan("Input.readFully", location.toString(), PAGE_SIZE * 2))
                        .add(new CacheOperationSpan("Alluxio.writeCache", location.toString(), PAGE_SIZE * 2))
                        .build());
        cacheKeyProvider.increaseCacheVersion();
        assertCacheOperations(location, Arrays.copyOf(content, 2 * PAGE_SIZE),
                ImmutableMultiset.<CacheOperationSpan>builder()
                        .add(new CacheOperationSpan("InputFile.length", location.toString()))
                        .add(new CacheOperationSpan("InputFile.newInput", location.toString()))
                        .add(new CacheOperationSpan("AlluxioCacheManager.get", cacheKey(location, cacheKeyProvider.currentCacheVersion()), 0, PAGE_SIZE))
                        .add(new CacheOperationSpan("AlluxioCacheManager.get", cacheKey(location, cacheKeyProvider.currentCacheVersion()), PAGE_SIZE, PAGE_SIZE))
                        .add(new CacheOperationSpan("AlluxioCacheManager.put", cacheKey(location, cacheKeyProvider.currentCacheVersion()), 0, PAGE_SIZE))
                        .add(new CacheOperationSpan("AlluxioCacheManager.put", cacheKey(location, cacheKeyProvider.currentCacheVersion()), PAGE_SIZE, PAGE_SIZE))
                        .add(new CacheOperationSpan("Input.readFully", location.toString(), 2 * PAGE_SIZE))
                        .add(new CacheOperationSpan("Alluxio.readCached", location.toString(), 2 * PAGE_SIZE))
                        .add(new CacheOperationSpan("Alluxio.writeCache", location.toString(), 2 * PAGE_SIZE))
                        .build());
    }

    @Test
    public void testCacheInvalidation()
            throws IOException
    {
        // Fill the cache so the next file evicts every page of the previous one.
        Location aLocation = createFile("a", PAGE_SIZE * CACHED_PAGES);
        Location bLocation = createFile("b", PAGE_SIZE * CACHED_PAGES);
        Location cLocation = createFile("c", PAGE_SIZE * 4);
        Location dLocation = createFile("d", PAGE_SIZE * 3);

        // Only the first lookup of each file asks the source for its length: a read after
        // eviction refetches the pages, but the length is remembered
        assertFirstRead(aLocation, PAGE_SIZE * CACHED_PAGES);
        assertCachedRead(aLocation, PAGE_SIZE * CACHED_PAGES);
        assertFirstRead(bLocation, PAGE_SIZE * CACHED_PAGES);
        assertUnCachedRead(aLocation, PAGE_SIZE * CACHED_PAGES);
        assertCachedRead(aLocation, PAGE_SIZE * CACHED_PAGES);
        assertCachedRead(aLocation, PAGE_SIZE * CACHED_PAGES);
        assertUnCachedRead(bLocation, PAGE_SIZE * CACHED_PAGES);
        assertCachedRead(bLocation, PAGE_SIZE * CACHED_PAGES);

        assertFirstRead(cLocation, PAGE_SIZE * 4);
        assertFirstRead(dLocation, PAGE_SIZE * 3);
        assertCachedRead(cLocation, PAGE_SIZE * 4);
        assertCachedRead(dLocation, PAGE_SIZE * 3);

        assertUnCachedRead(bLocation, PAGE_SIZE * CACHED_PAGES);
        assertCachedRead(bLocation, PAGE_SIZE * CACHED_PAGES);
        assertUnCachedRead(cLocation, PAGE_SIZE * 4);
        assertUnCachedRead(dLocation, PAGE_SIZE * 3);
    }

    // This mimics the behaviour when dealing with concurrent read access to Alluxio cache for new files
    @Test
    public void testCacheWithMissingPage()
            throws Exception
    {
        Location location = getRootLocation().appendPath("missing_page");
        byte[] content = "missing page".getBytes(StandardCharsets.UTF_8);
        try (OutputStream output = fileSystem.newOutputFile(location).create()) {
            output.write(content);
        }

        int readTimes = 3;
        assertCacheOperations(0, location, content, readTimes,
                ImmutableMultiset.<CacheOperationSpan>builder()
                        .add(new CacheOperationSpan("InputFile.length", location.toString()))
                        .add(new CacheOperationSpan("InputFile.newInput", location.toString()))
                        .addCopies(new CacheOperationSpan("Alluxio.readCached", location.toString(), 12), readTimes)
                        .addCopies(new CacheOperationSpan("AlluxioCacheManager.get", cacheKey(location, cacheKeyProvider.currentCacheVersion()), 0, 12), readTimes)
                        .add(new CacheOperationSpan("AlluxioCacheManager.put", cacheKey(location, cacheKeyProvider.currentCacheVersion()), 0, 12))
                        .add(new CacheOperationSpan("Alluxio.writeCache", location.toString(), 12))
                        .add(new CacheOperationSpan("Input.readFully", location.toString(), 12))
                        .build());

        TrinoInputFile inputFile = fileSystem.newInputFile(location);
        String fileId = AlluxioCache.cacheIdentifier(cacheKeyProvider.getCacheKey(inputFile).orElseThrow());

        // Drop this file
        pageStore.delete(new PageId(fileId, 0));

        assertCacheOperations(location, content,
                ImmutableMultiset.<CacheOperationSpan>builder()
                        .add(new CacheOperationSpan("InputFile.newInput", location.toString()))
                        .add(new CacheOperationSpan("Alluxio.readCached", location.toString(), 12))
                        .add(new CacheOperationSpan("AlluxioCacheManager.get", cacheKey(location, cacheKeyProvider.currentCacheVersion()), 12))
                        .add(new CacheOperationSpan("Input.readFully", location.toString(), 12))
                        .add(new CacheOperationSpan("Alluxio.writeCache", location.toString(), 12))
                        .add(new CacheOperationSpan("AlluxioCacheManager.put", cacheKey(location, cacheKeyProvider.currentCacheVersion()), 0, 12))
                        .build());
    }

    // This mimics the behaviour when dealing with concurrent read access to Alluxio cache for new files
    @Test
    public void testCacheWithCorruptedPage()
            throws Exception
    {
        Location location = getRootLocation().appendPath("corrupted_page");
        byte[] content = "corrupted page".getBytes(StandardCharsets.UTF_8);
        try (OutputStream output = fileSystem.newOutputFile(location).create()) {
            output.write(content);
        }

        int readTimes = 3;
        assertCacheOperations(0, location, content, readTimes,
                ImmutableMultiset.<CacheOperationSpan>builder()
                        .add(new CacheOperationSpan("InputFile.length", location.toString()))
                        .add(new CacheOperationSpan("InputFile.newInput", location.toString()))
                        .addCopies(new CacheOperationSpan("Alluxio.readCached", location.toString(), 14), readTimes)
                        .addCopies(new CacheOperationSpan("AlluxioCacheManager.get", cacheKey(location, cacheKeyProvider.currentCacheVersion()), 0, 14), readTimes)
                        .add(new CacheOperationSpan("AlluxioCacheManager.put", cacheKey(location, cacheKeyProvider.currentCacheVersion()), 0, 14))
                        .add(new CacheOperationSpan("Alluxio.writeCache", location.toString(), 14))
                        .add(new CacheOperationSpan("Input.readFully", location.toString(), 14))
                        .build());

        TrinoInputFile inputFile = fileSystem.newInputFile(location);
        String fileId = AlluxioCache.cacheIdentifier(cacheKeyProvider.getCacheKey(inputFile).orElseThrow());

        // Drop this file
        pageStore.put(new PageId(fileId, 0), new byte[0]);

        assertCacheOperations(location, content,
                ImmutableMultiset.<CacheOperationSpan>builder()
                        .add(new CacheOperationSpan("InputFile.newInput", location.toString()))
                        .add(new CacheOperationSpan("Alluxio.readCached", location.toString(), 14))
                        .add(new CacheOperationSpan("AlluxioCacheManager.get", cacheKey(location, cacheKeyProvider.currentCacheVersion()), 14))
                        .add(new CacheOperationSpan("Input.readFully", location.toString(), 14))
                        .add(new CacheOperationSpan("Alluxio.writeCache", location.toString(), 14))
                        .add(new CacheOperationSpan("AlluxioCacheManager.put", cacheKey(location, cacheKeyProvider.currentCacheVersion()), 0, 14))
                        .build());
    }

    @Test
    public void testDeclaredLengthIsNotRemembered()
            throws IOException
    {
        CacheFileSystem locationKeyed = cacheFileSystem(alluxioCache, LOCATION_KEYS);
        Location location = createFile("declared", 2 * PAGE_SIZE);
        try (TrinoInput input = locationKeyed.newInputFile(location, PAGE_SIZE).newInput()) {
            input.readFully(0, PAGE_SIZE);
        }
        try (TrinoInput input = locationKeyed.newInputFile(location, 2 * PAGE_SIZE).newInput()) {
            input.readFully(PAGE_SIZE, PAGE_SIZE);
        }
        assertThat(readAndCountLengthRequests(locationKeyed, location)).isEqualTo(1);
        assertThat(readAndCountLengthRequests(locationKeyed, location)).isEqualTo(0);

        try (TrinoInput input = locationKeyed.newInputFile(location, PAGE_SIZE).newInput()) {
            input.readFully(PAGE_SIZE - 1, 1);
            assertThatThrownBy(() -> input.readFully(PAGE_SIZE, 1)).isInstanceOf(EOFException.class);
        }
    }

    @Test
    public void testWritesForgetRememberedLengths()
            throws IOException
    {
        CacheFileSystem locationKeyed = cacheFileSystem(alluxioCache, LOCATION_KEYS);
        Location overwritten = createFile("overwritten", PAGE_SIZE);
        Location first = createFile("deleted_directory/first", PAGE_SIZE);
        Location second = createFile("deleted_directory/nested/second", PAGE_SIZE);
        Location sibling = createFile("deleted_directory_sibling", PAGE_SIZE);
        for (Location location : List.of(overwritten, first, second, sibling)) {
            assertThat(readAndCountLengthRequests(locationKeyed, location)).isEqualTo(1);
            assertThat(readAndCountLengthRequests(locationKeyed, location)).isEqualTo(0);
        }

        // The key is the location itself, so the overwrite leaves the pages cached, but its
        // length is asked for again
        locationKeyed.newOutputFile(overwritten).createOrOverwrite("b".repeat(PAGE_SIZE).getBytes(StandardCharsets.UTF_8));
        assertThat(readAndCountLengthRequests(locationKeyed, overwritten)).isEqualTo(1);
        assertThat(readAndCountLengthRequests(locationKeyed, overwritten)).isEqualTo(0);

        // Every file under the deleted directory asks for its length again, and finds it gone,
        // while the sibling sharing the directory's name as a prefix keeps its length
        locationKeyed.deleteDirectory(getRootLocation().appendPath("deleted_directory"));
        for (Location deleted : List.of(first, second)) {
            List<SpanData> spans = testingTelemetry.captureSpans(() ->
                    assertThatThrownBy(() -> locationKeyed.newInputFile(deleted).newInput())
                            .isInstanceOf(FileNotFoundException.class));
            assertMultisetsEqual(getCacheOperations(spans), ImmutableMultiset.of(new CacheOperationSpan("InputFile.length", deleted.toString())));
        }
        assertThat(readAndCountLengthRequests(locationKeyed, sibling)).isEqualTo(0);
    }

    @Test
    public void testDroppedCatalogForgetsRememberedLengths()
            throws IOException
    {
        AlluxioBlobCacheManager manager = new AlluxioBlobCacheManager(alluxioCache, new MBeanExporter(new TestingMBeanServer()));
        Location location = createFile("catalog_file", PAGE_SIZE);
        CacheFileSystem dropped = catalogFileSystem(manager, "dropped");
        CacheFileSystem kept = catalogFileSystem(manager, "kept");
        for (CacheFileSystem catalogFileSystem : List.of(dropped, kept)) {
            assertThat(readAndCountLengthRequests(catalogFileSystem, location)).isEqualTo(1);
            assertThat(readAndCountLengthRequests(catalogFileSystem, location)).isEqualTo(0);
        }

        // A catalog created again under the dropped name asks for the length again, while the
        // other catalog keeps its remembered length
        manager.drop(new CatalogName("dropped"));
        CacheFileSystem recreated = catalogFileSystem(manager, "dropped");
        assertThat(readAndCountLengthRequests(recreated, location)).isEqualTo(1);
        assertThat(readAndCountLengthRequests(kept, location)).isEqualTo(0);
    }

    @Test
    public void testFilesDeletedOutsideTrino()
            throws IOException
    {
        CacheFileSystem notRemembering = cacheFileSystem(alluxioCache, new TestingCacheKeyProvider(false));
        Location remembered = createFile("deleted_outside_remembered", PAGE_SIZE);
        Location notRemembered = createFile("deleted_outside_not_remembered", PAGE_SIZE);
        assertThat(readAndCountLengthRequests(fileSystem, remembered)).isEqualTo(1);
        // A file whose key provider does not let its length be remembered is asked for its
        // length on every open
        assertThat(readAndCountLengthRequests(notRemembering, notRemembered)).isEqualTo(1);
        assertThat(readAndCountLengthRequests(notRemembering, notRemembered)).isEqualTo(1);

        // Deleted in storage, as Delta Lake log retention does, without invalidating the cache:
        // the remembered length keeps serving the cached pages, while the other file fails to open
        TrinoFileSystem storage = tracingFileSystemFactory.create(ConnectorIdentity.ofUser("hello"));
        storage.deleteFile(remembered);
        storage.deleteFile(notRemembered);
        assertThat(readAndCountLengthRequests(fileSystem, remembered)).isEqualTo(0);
        assertThatThrownBy(() -> notRemembering.newInputFile(notRemembered).newInput())
                .isInstanceOf(FileNotFoundException.class);
    }

    @Test
    public void testZeroTtlRemembersNoLengths()
            throws Exception
    {
        AlluxioCache zeroTtlCache = new AlluxioCache(testingTelemetry.getTracer(), cacheConfiguration("zero_ttl_cache")
                .setCacheTTL(new Duration(0, SECONDS)), new LocalDiskSpaceManager());
        try {
            CacheFileSystem zeroTtlFileSystem = cacheFileSystem(zeroTtlCache, cacheKeyProvider);
            Location location = createFile("zero_ttl", PAGE_SIZE);
            for (int read = 0; read < 2; read++) {
                assertThat(readAndCountLengthRequests(zeroTtlFileSystem, location)).isEqualTo(1);
            }
        }
        finally {
            zeroTtlCache.shutdown();
        }
    }

    @Test
    public void testCacheHitAfterReadFromNoneZeroPosition()
            throws IOException
    {
        Location location = getRootLocation().appendPath("read_from_non_zero_position");
        byte[] content = "hello world".getBytes(StandardCharsets.UTF_8);
        try (OutputStream output = fileSystem.newOutputFile(location).create()) {
            output.write(content);
        }

        byte[] readContent = "rl".getBytes(StandardCharsets.UTF_8);
        int readTimes = 5;
        assertCacheOperations(8, location, readContent, readTimes,
                ImmutableMultiset.<CacheOperationSpan>builder()
                        .add(new CacheOperationSpan("InputFile.length", location.toString()))
                        .add(new CacheOperationSpan("InputFile.newInput", location.toString()))
                        .addCopies(new CacheOperationSpan("Alluxio.readCached", location.toString(), 8, 2), readTimes)
                        .addCopies(new CacheOperationSpan("AlluxioCacheManager.get", cacheKey(location, cacheKeyProvider.currentCacheVersion()), 8, 2), readTimes)
                        .add(new CacheOperationSpan("Input.readFully", location.toString(), 0, 11))
                        .add(new CacheOperationSpan("AlluxioCacheManager.put", cacheKey(location, cacheKeyProvider.currentCacheVersion()), 0, 11))
                        .add(new CacheOperationSpan("Alluxio.writeCache", location.toString(), 0, 11))
                        .build());
    }

    private AlluxioCacheConfig cacheConfiguration(String cacheDirectory)
            throws IOException
    {
        return new AlluxioCacheConfig()
                .setCacheDirectories(ImmutableList.of(Files.createDirectory(tempDirectory.resolve(cacheDirectory)).toAbsolutePath().toString()))
                .setCachePageSize(DataSize.ofBytes(PAGE_SIZE))
                .setMaxCacheSizes(ImmutableList.of(DataSize.ofBytes(CACHE_SIZE)));
    }

    private CacheFileSystem cacheFileSystem(AlluxioCache cache, CacheKeyProvider keyProvider)
    {
        BlobCache blobCache = new TracingBlobCache(testingTelemetry.getTracer(), testingBlobCache(cache, new AlluxioCacheStats()));
        return new CacheFileSystem(tracingFileSystemFactory.create(ConnectorIdentity.ofUser("hello")), blobCache, keyProvider);
    }

    // Scopes every key under the catalog name, as the engine does for each catalog sharing the cache
    private CacheFileSystem catalogFileSystem(AlluxioBlobCacheManager manager, String catalog)
    {
        BlobCache blobCache = new TracingBlobCache(testingTelemetry.getTracer(), manager.create(new CatalogName(catalog), Set.of()));
        CacheKeyProvider keyProvider = new CacheKeyProvider()
        {
            @Override
            public Optional<CacheKey> getCacheKey(TrinoInputFile inputFile)
            {
                return Optional.of(CacheKey.of(catalog).append(CacheKeyProvider.locationKey(inputFile.location())));
            }

            @Override
            public boolean canRememberLength(TrinoInputFile inputFile)
            {
                return true;
            }
        };
        return new CacheFileSystem(tracingFileSystemFactory.create(ConnectorIdentity.ofUser("hello")), blobCache, keyProvider);
    }

    // Number of length requests sent to the file system for reading the first page of the file
    private long readAndCountLengthRequests(CacheFileSystem fileSystem, Location location)
            throws IOException
    {
        List<SpanData> spans = testingTelemetry.captureSpans(() -> {
            try (TrinoInput input = fileSystem.newInputFile(location).newInput()) {
                input.readFully(0, PAGE_SIZE);
            }
        });
        return getCacheOperations(spans).count(new CacheOperationSpan("InputFile.length", location.toString()));
    }

    private Location createFile(String name, int size)
            throws IOException
    {
        Location location = getRootLocation().appendPath(name);
        try (OutputStream output = fileSystem.newOutputFile(location).create()) {
            output.write("a".repeat(size).getBytes(StandardCharsets.UTF_8));
        }
        return location;
    }

    private Location getRootLocation()
    {
        return Location.of("memory://");
    }

    private void assertCachedRead(Location location, int fileSize)
            throws IOException
    {
        ImmutableMultiset.Builder<CacheOperationSpan> builder = ImmutableMultiset.<CacheOperationSpan>builder()
                .add(new CacheOperationSpan("Alluxio.readCached", location.toString(), 0, fileSize));

        for (int offset = 0; offset < fileSize; offset = offset + PAGE_SIZE) {
            builder.add(new CacheOperationSpan("AlluxioCacheManager.get", cacheKey(location, cacheKeyProvider.currentCacheVersion()), offset, PAGE_SIZE));
        }

        assertCacheOperations(location, builder.build());
    }

    private void assertFirstRead(Location location, int fileSize)
            throws IOException
    {
        assertUnCachedRead(location, fileSize, ImmutableMultiset.of(new CacheOperationSpan("InputFile.length", location.toString())));
    }

    private void assertUnCachedRead(Location location, int fileSize)
            throws IOException
    {
        assertUnCachedRead(location, fileSize, ImmutableMultiset.of());
    }

    private void assertUnCachedRead(Location location, int fileSize, Multiset<CacheOperationSpan> lengthRequests)
            throws IOException
    {
        ImmutableMultiset.Builder<CacheOperationSpan> builder = ImmutableMultiset.<CacheOperationSpan>builder()
                .addAll(lengthRequests)
                .add(new CacheOperationSpan("InputFile.newInput", location.toString()))
                .add(new CacheOperationSpan("Alluxio.readCached", location.toString(), fileSize))
                .add(new CacheOperationSpan("Alluxio.writeCache", location.toString(), fileSize))
                .add(new CacheOperationSpan("Input.readFully", location.toString(), fileSize));

        for (int offset = 0; offset < fileSize; offset = offset + PAGE_SIZE) {
            builder.add(new CacheOperationSpan("AlluxioCacheManager.put", cacheKey(location, cacheKeyProvider.currentCacheVersion()), offset, PAGE_SIZE));
            builder.add(new CacheOperationSpan("AlluxioCacheManager.get", cacheKey(location, cacheKeyProvider.currentCacheVersion()), offset, PAGE_SIZE));
        }

        assertCacheOperations(location, builder.build());
    }

    private void assertCacheOperations(Location location, Multiset<CacheOperationSpan> cacheOperations)
            throws IOException
    {
        List<SpanData> spans = testingTelemetry.captureSpans(() -> {
            TrinoInputFile file = fileSystem.newInputFile(location);
            int length = (int) file.length();
            try (TrinoInput input = file.newInput()) {
                input.readFully(0, length);
            }
        });
        assertMultisetsEqual(getCacheOperations(spans), cacheOperations);
    }

    private void assertCacheOperations(Location location, byte[] content, Multiset<CacheOperationSpan> cacheOperations)
            throws IOException
    {
        assertCacheOperations(0, location, content, 1, cacheOperations);
    }

    private void assertCacheOperations(int position, Location location, byte[] content, int readTimes, Multiset<CacheOperationSpan> cacheOperations)
            throws IOException
    {
        List<SpanData> spans = testingTelemetry.captureSpans(() -> {
            TrinoInputFile file = fileSystem.newInputFile(location);
            int length = content.length;
            try (TrinoInput input = file.newInput()) {
                for (int i = 0; i < readTimes; i++) {
                    assertThat(input.readFully(position, length)).isEqualTo(Slices.wrappedBuffer(content));
                }
            }
        });
        assertMultisetsEqual(getCacheOperations(spans), cacheOperations);
    }

    private Multiset<CacheOperationSpan> getCacheOperations(List<SpanData> spans)
    {
        return spans.stream()
                .filter(span -> span.getName().startsWith("Input.") || span.getName().startsWith("InputFile.") || span.getName().startsWith("Alluxio"))
                .map(CacheOperationSpan::create)
                .collect(toCollection(HashMultiset::create));
    }

    private record CacheOperationSpan(String spanName, String location, long position, long length)
    {
        CacheOperationSpan(String spanName, String location, long length)
        {
            this(spanName, location, 0, length);
        }

        CacheOperationSpan(String spanName, String location)
        {
            this(spanName, location, 0, 0);
        }

        static CacheOperationSpan create(SpanData span)
        {
            // Delegate calls made by the cache itself, which cost a round trip to remote storage
            if (span.getName().startsWith("InputFile.")) {
                return new CacheOperationSpan(span.getName(), getLocation(span));
            }

            Attributes attributes = span.getAttributes();

            long length = switch (span.getName()) {
                case "Alluxio.readCached", "Alluxio.readExternalStream", "AlluxioCacheManager.get" -> attributes.get(CACHE_FILE_READ_SIZE);
                case "Alluxio.writeCache", "AlluxioCacheManager.put" -> attributes.get(CACHE_FILE_WRITE_SIZE);
                case "Input.readFully" -> attributes.get(FILE_READ_SIZE);
                default -> throw new IllegalArgumentException("Unrecognized span " + span.getName() + " [" + span.getAttributes() + "]");
            };

            long position = switch (span.getName()) {
                case "Alluxio.readCached", "Alluxio.readExternalStream", "AlluxioCacheManager.get" -> attributes.get(CACHE_FILE_READ_POSITION);
                case "Alluxio.writeCache", "AlluxioCacheManager.put" -> attributes.get(CACHE_FILE_WRITE_POSITION);
                case "Input.readFully" -> attributes.get(FILE_READ_POSITION);
                default -> throw new IllegalArgumentException("Unrecognized span  " + span.getName() + " [" + span.getAttributes() + "]");
            };

            return new CacheOperationSpan(span.getName(), getLocation(span), position, length);
        }

        @Override
        public String toString()
        {
            return "CacheOperationSpan(\"%s\", \"%s\", %d, %d)".formatted(spanName, location, position, length);
        }
    }

    private static String cacheKey(Location location, int cacheVersion)
    {
        return testingCacheKeyForLocation(location, cacheVersion).toString();
    }

    private static String getLocation(SpanData span)
    {
        if (span.getName().startsWith("Input.") || span.getName().startsWith("InputFile.")) {
            return requireNonNull(span.getAttributes().get(FILE_LOCATION));
        }
        return requireNonNullElse(span.getAttributes().get(CACHE_FILE_LOCATION), span.getAttributes().get(CACHE_KEY));
    }
}
