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
import io.airlift.units.DataSize;
import io.trino.filesystem.AbstractTestTrinoFileSystem;
import io.trino.filesystem.Location;
import io.trino.filesystem.TrinoFileSystem;
import io.trino.filesystem.cache.CacheFileSystem;
import io.trino.filesystem.cache.DefaultCacheKeyProvider;
import io.trino.filesystem.memory.MemoryFileSystem;
import io.trino.spi.cache.Blob;
import io.trino.spi.cache.BlobCache;
import io.trino.spi.cache.BlobSource;
import io.trino.spi.cache.CacheKey;
import io.trino.spi.catalog.CatalogName;
import io.trino.spi.disk.DiskSpaceManager;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Optional;

import static com.google.common.io.MoreFiles.deleteRecursively;
import static com.google.common.io.RecursiveDeleteOption.ALLOW_INSECURE;
import static io.airlift.tracing.Tracing.noopTracer;
import static org.assertj.core.api.Assertions.assertThat;

public class TestLocalCacheFileSystem
        extends AbstractTestTrinoFileSystem
{
    private MemoryFileSystem memoryFileSystem;
    private CacheFileSystem fileSystem;
    private LocalBlobCache cache;
    private Path cacheDirectory;

    @BeforeAll
    void beforeAll()
            throws IOException
    {
        cacheDirectory = Files.createTempDirectory("test");
        cache = new LocalBlobCache(noopTracer(), new LocalBlobCacheConfig()
                .setCacheDirectories(ImmutableList.of(cacheDirectory.toString()))
                // Not aligned with anything, to find mistakes in the page arithmetic
                .setCachePageSize(DataSize.valueOf("32003B"))
                .setMaxCacheSizes(ImmutableList.of(DataSize.valueOf("100MB"))), DiskSpaceManager.NO_OP);
        CatalogSalt salt = cache.catalogSalt(new CatalogName("test"));
        LocalBlobCacheStats stats = new LocalBlobCacheStats();
        memoryFileSystem = new MemoryFileSystem();
        fileSystem = new CacheFileSystem(
                memoryFileSystem,
                new BlobCache()
                {
                    @Override
                    public Optional<Blob> get(CacheKey key, BlobSource source)
                            throws IOException
                    {
                        return cache.get(key, source, salt, stats);
                    }

                    @Override
                    public void tryInvalidate(CacheKey prefix)
                    {
                        cache.tryInvalidate(prefix, salt);
                    }
                },
                new DefaultCacheKeyProvider());
    }

    @AfterAll
    void afterAll()
            throws IOException
    {
        cache.shutdown();
        deleteRecursively(cacheDirectory, ALLOW_INSECURE);
    }

    @Override
    protected boolean isHierarchical()
    {
        return false;
    }

    @Override
    protected TrinoFileSystem getFileSystem()
    {
        return fileSystem;
    }

    @Override
    protected Location getRootLocation()
    {
        return Location.of("memory://");
    }

    @Override
    protected void verifyFileSystemIsEmpty()
    {
        assertThat(memoryFileSystem.isEmpty()).isTrue();
    }
}
