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

import com.google.common.collect.ImmutableList;
import io.airlift.units.DataSize;
import io.trino.filesystem.AbstractTestTrinoFileSystem;
import io.trino.filesystem.Location;
import io.trino.filesystem.TrinoFileSystem;
import io.trino.filesystem.TrinoInput;
import io.trino.filesystem.cache.CacheFileSystem;
import io.trino.filesystem.cache.DefaultCacheKeyProvider;
import io.trino.filesystem.memory.MemoryFileSystem;
import io.trino.plugin.base.disk.LocalDiskSpaceManager;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

import java.io.EOFException;
import java.io.IOException;
import java.io.OutputStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Comparator;
import java.util.Iterator;
import java.util.stream.Stream;

import static io.airlift.tracing.Tracing.noopTracer;
import static io.trino.blob.cache.alluxio.TestingBlobCache.testingBlobCache;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

public class TestAlluxioCacheFileSystem
        extends AbstractTestTrinoFileSystem
{
    private MemoryFileSystem memoryFileSystem;
    private CacheFileSystem fileSystem;
    private AlluxioCache cache;
    private Path tempDirectory;

    @BeforeAll
    void beforeAll()
            throws IOException
    {
        tempDirectory = Files.createTempDirectory("test");
        Path cacheDirectory = tempDirectory.resolve("cache");
        Files.createDirectory(cacheDirectory);
        AlluxioCacheConfig configuration = new AlluxioCacheConfig()
                .setCacheDirectories(ImmutableList.of(cacheDirectory.toAbsolutePath().toString()))
                .setCachePageSize(DataSize.valueOf("32003B"))
                .disableTTL()
                .setMaxCacheSizes(ImmutableList.of(DataSize.valueOf("100MB")));
        memoryFileSystem = new IncompleteStreamMemoryFileSystem();
        cache = new AlluxioCache(noopTracer(), configuration, new LocalDiskSpaceManager());
        fileSystem = new CacheFileSystem(memoryFileSystem, testingBlobCache(cache, new AlluxioCacheStats()), new DefaultCacheKeyProvider());
    }

    @AfterAll
    void afterAll()
            throws IOException
    {
        cleanupFiles(tempDirectory);
        Files.delete(tempDirectory);
    }

    private void cleanupFiles(Path directory)
            throws IOException
    {
        // tests will leave directories
        try (Stream<Path> walk = Files.walk(directory)) {
            Iterator<Path> iterator = walk.sorted(Comparator.reverseOrder()).iterator();
            while (iterator.hasNext()) {
                Path path = iterator.next();
                if (!path.equals(directory)) {
                    Files.delete(path);
                }
            }
        }
    }

    @Test
    void testReadFullyPastEndOfFile()
            throws IOException
    {
        Location location = getRootLocation().appendPath("testReadFullyPastEndOfFile");
        byte[] content = new byte[64];
        try (OutputStream output = fileSystem.newOutputFile(location).create()) {
            output.write(content);
        }
        // cold-cache positioned read starting beyond the file length takes the external read path
        try (TrinoInput input = fileSystem.newInputFile(location).newInput()) {
            assertThatThrownBy(() -> input.readFully(content.length + 16, new byte[16], 0, 16))
                    .isInstanceOf(EOFException.class);
        }
        fileSystem.deleteFile(location);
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
