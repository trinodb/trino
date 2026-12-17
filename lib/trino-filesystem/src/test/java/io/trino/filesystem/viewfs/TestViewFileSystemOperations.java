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
package io.trino.filesystem.viewfs;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ImmutableSet;
import io.opentelemetry.api.OpenTelemetry;
import io.trino.filesystem.FileEntry;
import io.trino.filesystem.FileIterator;
import io.trino.filesystem.FileMayHaveAlreadyExistedException;
import io.trino.filesystem.ForwardingTrinoFileSystem;
import io.trino.filesystem.Location;
import io.trino.filesystem.TrinoFileSystem;
import io.trino.filesystem.TrinoFileSystemException;
import io.trino.filesystem.TrinoFileSystemFactory;
import io.trino.filesystem.TrinoInput;
import io.trino.filesystem.TrinoInputFile;
import io.trino.filesystem.TrinoInputStream;
import io.trino.filesystem.TrinoOutputFile;
import io.trino.filesystem.TrinoOutputStream;
import io.trino.filesystem.cache.CacheFileSystemFactory;
import io.trino.filesystem.cache.DefaultCacheKeyProvider;
import io.trino.filesystem.local.LocalFileSystemFactory;
import io.trino.filesystem.memory.MemoryFileSystem;
import io.trino.filesystem.memory.MemoryFileSystemFactory;
import io.trino.filesystem.switching.SwitchingFileSystemFactory;
import io.trino.filesystem.viewfs.ViewFsConfiguration.ParseResult;
import io.trino.memory.context.AggregatedMemoryContext;
import io.trino.plugin.base.metrics.LongCount;
import io.trino.spi.cache.Blob;
import io.trino.spi.cache.BlobCache;
import io.trino.spi.cache.BlobSource;
import io.trino.spi.cache.CacheKey;
import io.trino.spi.metrics.Metrics;
import io.trino.spi.security.ConnectorIdentity;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.io.FileNotFoundException;
import java.io.IOException;
import java.nio.file.FileAlreadyExistsException;
import java.nio.file.Files;
import java.nio.file.NoSuchFileException;
import java.nio.file.Path;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;

import static com.google.common.io.MoreFiles.deleteRecursively;
import static com.google.common.io.RecursiveDeleteOption.ALLOW_INSECURE;
import static java.lang.Math.toIntExact;
import static java.nio.charset.StandardCharsets.UTF_8;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

final class TestViewFileSystemOperations
{
    private Path tempDirectory;

    @BeforeEach
    void setUp()
            throws IOException
    {
        tempDirectory = Files.createTempDirectory("viewfs-ops");
    }

    @AfterEach
    void tearDown()
            throws IOException
    {
        deleteRecursively(tempDirectory, ALLOW_INSECURE);
    }

    @Test
    void testVirtualLocationsPreservedOnInputAndOutputFiles()
            throws IOException
    {
        MemoryFileSystem memory = new MemoryFileSystem();
        ViewFsConfiguration config = parse(ImmutableMap.of(
                "fs.hdfs.impl", ViewFsConfiguration.VIEWFS_DISTRIBUTED_CLASS,
                "fs.viewfs.mounttable.nn.link./s3", "memory:///bucket/prefix"));
        TrinoFileSystem fs = new ViewFileSystem(config, memory);

        Location virtual = Location.of("hdfs://nn:9000/s3/table/file.txt");
        TrinoOutputFile outputFile = fs.newOutputFile(virtual);
        assertThat(outputFile.location()).isEqualTo(virtual);
        outputFile.createOrOverwrite("hello".getBytes(UTF_8));

        // Stored under resolved physical location
        assertThat(memory.newInputFile(Location.of("memory:///bucket/prefix/table/file.txt")).exists()).isTrue();

        TrinoInputFile inputFile = fs.newInputFile(virtual);
        assertThat(inputFile.location()).isEqualTo(virtual);
        assertThat(inputFile.exists()).isTrue();
        try (var stream = inputFile.newStream()) {
            assertThat(new String(stream.readAllBytes(), UTF_8)).isEqualTo("hello");
        }
    }

    @Test
    void testNestedMountsShadowingAndLexicalMergeOrder()
            throws IOException
    {
        MemoryFileSystem memory = new MemoryFileSystem();
        // Outer mount has files including a stale file under /data/s3/ that must be shadowed by the nested mount
        write(memory, "memory:///outer/a.txt", "outer-a");
        write(memory, "memory:///outer/s3/stale.txt", "stale");
        write(memory, "memory:///outer/z.txt", "outer-z");
        // Nested mount at /data/s3 has the live files
        write(memory, "memory:///inner/b.txt", "inner-b");
        write(memory, "memory:///inner/sub/c.txt", "inner-c");

        ViewFsConfiguration config = parse(ImmutableMap.of(
                "fs.viewfs.mounttable.cluster.link./data", "memory:///outer",
                "fs.viewfs.mounttable.cluster.link./data/s3", "memory:///inner"));
        TrinoFileSystem fs = new ViewFileSystem(config, memory);

        // Full listing from /data merges in lexical order and excludes shadowed outer /s3/stale.txt
        assertThat(listFileLocations(fs.listFiles(Location.of("viewfs://cluster/data"))))
                .containsExactly(
                        "viewfs://cluster/data/a.txt",
                        "viewfs://cluster/data/s3/b.txt",
                        "viewfs://cluster/data/s3/sub/c.txt",
                        "viewfs://cluster/data/z.txt");

        // listFilesStartingFrom across composite mounts
        assertThat(listFileLocations(fs.listFilesStartingFrom(Location.of("viewfs://cluster/data"), "s3/c")))
                .containsExactly(
                        "viewfs://cluster/data/s3/sub/c.txt",
                        "viewfs://cluster/data/z.txt");
        assertThat(listFileLocations(fs.listFilesStartingFrom(Location.of("viewfs://cluster/data"), "t")))
                .containsExactly("viewfs://cluster/data/z.txt");

        // listFiles from root internal directory
        assertThat(listFileLocations(fs.listFiles(Location.of("viewfs://cluster/"))))
                .containsExactly(
                        "viewfs://cluster/data/a.txt",
                        "viewfs://cluster/data/s3/b.txt",
                        "viewfs://cluster/data/s3/sub/c.txt",
                        "viewfs://cluster/data/z.txt");

        // listDirectories includes nested child mount
        assertThat(fs.listDirectories(Location.of("viewfs://cluster/")))
                .containsExactly(Location.of("viewfs://cluster/data/"));
        assertThat(fs.listDirectories(Location.of("viewfs://cluster/data")))
                .containsExactly(Location.of("viewfs://cluster/data/s3/"));
    }

    @Test
    void testTagsPreservedThroughRewriting()
            throws IOException
    {
        MemoryFileSystem memory = new MemoryFileSystem();
        write(memory, "memory:///bucket/file.csv", "data");
        TrinoFileSystem taggedMemory = new ForwardingTrinoFileSystem(memory)
        {
            @Override
            public FileIterator listFiles(Location location)
                    throws IOException
            {
                FileIterator inner = super.listFiles(location);
                return new FileIterator()
                {
                    @Override
                    public boolean hasNext()
                            throws IOException
                    {
                        return inner.hasNext();
                    }

                    @Override
                    public FileEntry next()
                            throws IOException
                    {
                        FileEntry entry = inner.next();
                        return new FileEntry(entry.location(), entry.length(), entry.lastModified(), entry.blocks(), ImmutableSet.of("s3:glacier"));
                    }
                };
            }
        };

        ViewFsConfiguration config = parse(ImmutableMap.of(
                "fs.viewfs.mounttable.cluster.link./s3", "memory:///bucket"));
        TrinoFileSystem fs = new ViewFileSystem(config, taggedMemory);

        FileIterator iterator = fs.listFiles(Location.of("viewfs://cluster/s3"));
        assertThat(iterator.hasNext()).isTrue();
        FileEntry entry = iterator.next();
        assertThat(entry.location()).isEqualTo(Location.of("viewfs://cluster/s3/file.csv"));
        assertThat(entry.tags()).containsExactly("s3:glacier");
    }

    @Test
    void testDirectoryExistsAndCreateAndDeleteProtections()
            throws IOException
    {
        LocalFileSystemFactory localFactory = new LocalFileSystemFactory(tempDirectory);
        MemoryFileSystemFactory memoryFactory = new MemoryFileSystemFactory();
        TrinoFileSystem switching = new SwitchingFileSystemFactory(location -> switch (location.scheme().orElseThrow()) {
            case "local" -> localFactory;
            case "memory" -> memoryFactory;
            default -> throw new IllegalArgumentException("Unexpected scheme: " + location);
        }).create(ConnectorIdentity.ofUser("test"));

        ViewFsConfiguration config = parse(ImmutableMap.of(
                "fs.viewfs.mounttable.cluster.link./a/local", "local:///local_dir",
                "fs.viewfs.mounttable.cluster.link./a/memory", "memory:///mem_dir"));
        TrinoFileSystem fs = new ViewFileSystem(config, switching);

        // Internal directories exist
        assertThat(fs.directoryExists(Location.of("viewfs://cluster/"))).contains(true);
        assertThat(fs.directoryExists(Location.of("viewfs://cluster/a"))).contains(true);
        // Unmounted path without fallback does not exist
        assertThat(fs.directoryExists(Location.of("viewfs://cluster/unmounted"))).contains(false);
        // Hierarchical mount reports false for missing dir
        assertThat(fs.directoryExists(Location.of("viewfs://cluster/a/local/missing"))).contains(false);
        // Non-hierarchical mount reports empty for missing dir
        assertThat(fs.directoryExists(Location.of("viewfs://cluster/a/memory/missing"))).isEmpty();

        // Creating directory on internal dir is a no-op; outside mounts throws
        fs.createDirectory(Location.of("viewfs://cluster/a"));
        assertThatThrownBy(() -> fs.createDirectory(Location.of("viewfs://cluster/unmounted/dir")))
                .isInstanceOf(IOException.class);

        // Cannot delete internal dirs or mount points
        assertThatThrownBy(() -> fs.deleteDirectory(Location.of("viewfs://cluster/")))
                .isInstanceOf(IOException.class);
        assertThatThrownBy(() -> fs.deleteDirectory(Location.of("viewfs://cluster/a")))
                .isInstanceOf(IOException.class);
        assertThatThrownBy(() -> fs.deleteDirectory(Location.of("viewfs://cluster/a/local")))
                .isInstanceOf(IOException.class);
        // Deleting unmounted dir is a no-op
        fs.deleteDirectory(Location.of("viewfs://cluster/unmounted"));

        // Deleting a subdirectory inside a mount works
        fs.createDirectory(Location.of("viewfs://cluster/a/local/sub"));
        assertThat(fs.directoryExists(Location.of("viewfs://cluster/a/local/sub"))).contains(true);
        fs.deleteDirectory(Location.of("viewfs://cluster/a/local/sub"));
        assertThat(fs.directoryExists(Location.of("viewfs://cluster/a/local/sub"))).contains(false);
    }

    @Test
    void testCreateTemporaryDirectoryForObjectStoreAndHierarchicalMounts()
            throws IOException
    {
        LocalFileSystemFactory localFactory = new LocalFileSystemFactory(tempDirectory);
        MemoryFileSystemFactory memoryFactory = new MemoryFileSystemFactory();
        TrinoFileSystem switching = new SwitchingFileSystemFactory(location -> switch (location.scheme().orElseThrow()) {
            case "local" -> localFactory;
            case "memory" -> memoryFactory;
            default -> throw new IllegalArgumentException("Unexpected scheme: " + location);
        }).create(ConnectorIdentity.ofUser("test"));

        ViewFsConfiguration config = parse(ImmutableMap.of(
                "fs.hdfs.impl", ViewFsConfiguration.VIEWFS_DISTRIBUTED_CLASS,
                "fs.viewfs.mounttable.nn.link./tmp/s3_data", "memory:///bucket/s3_data",
                "fs.viewfs.mounttable.nn.linkFallback", "local:///hdfs_root"));
        TrinoFileSystem fs = new ViewFileSystem(config, switching);

        // 1. Target on object storage mount returns empty (direct write, no staging)
        assertThat(fs.createTemporaryDirectory(
                Location.of("hdfs://nn:9000/tmp/s3_data/table"),
                "/tmp/presto-user",
                ".hive-staging")).isEmpty();

        // 2. Target on hierarchical fallback + absolute prefix on same fallback stages in absolute prefix
        Location hdfsTable = Location.of("hdfs://nn:9000/warehouse/existing_table");
        fs.createDirectory(hdfsTable);
        Optional<Location> sameMountStaging = fs.createTemporaryDirectory(hdfsTable, "/tmp/presto-user", ".hive-staging");
        assertThat(sameMountStaging).isPresent();
        assertThat(sameMountStaging.get().toString()).startsWith("hdfs://nn:9000/tmp/presto-user/");
        assertThat(fs.directoryExists(sameMountStaging.get())).contains(true);

        // 3. Target on existing hierarchical fallback + absolute prefix on incompatible S3 mount falls back to relativePrefix
        Optional<Location> crossMountExisting = fs.createTemporaryDirectory(hdfsTable, "/tmp/s3_data/staging", ".hive-staging");
        assertThat(crossMountExisting).isPresent();
        assertThat(crossMountExisting.get().toString()).startsWith("hdfs://nn:9000/warehouse/existing_table/.hive-staging/");
        assertThat(fs.directoryExists(crossMountExisting.get())).contains(true);
        // Nothing created on object storage
        assertThat(memoryFactory.create(ConnectorIdentity.ofUser("test")).listFiles(Location.of("memory:///")).hasNext()).isFalse();

        // 4. Target on non-existent hierarchical dir (managed CTAS) + incompatible staging prefix returns empty
        //    so the target directory is not created prematurely before commit rename
        Location newCtasTable = Location.of("hdfs://nn:9000/warehouse/new_ctas_table");
        assertThat(fs.createTemporaryDirectory(newCtasTable, "/tmp/s3_data/staging", ".hive-staging")).isEmpty();
        assertThat(fs.directoryExists(newCtasTable)).contains(false);
    }

    @Test
    void testDeleteFilesBatchesPerBackendAndRenameRestrictions()
            throws IOException
    {
        MemoryFileSystem memory = new MemoryFileSystem();
        List<Collection<Location>> deleteBatches = new ArrayList<>();
        TrinoFileSystem recording = new ForwardingTrinoFileSystem(memory)
        {
            @Override
            public void deleteFiles(Collection<Location> locations)
                    throws IOException
            {
                deleteBatches.add(ImmutableList.copyOf(locations));
                super.deleteFiles(locations);
            }
        };

        ViewFsConfiguration config = parse(ImmutableMap.of(
                "fs.viewfs.mounttable.cluster.link./m1", "memory:///p1",
                "fs.viewfs.mounttable.cluster.link./m2", "memory:///p2"));
        TrinoFileSystem fs = new ViewFileSystem(config, recording);

        write(memory, "memory:///p1/a.txt", "a");
        write(memory, "memory:///p2/b.txt", "b");

        fs.deleteFiles(List.of(
                Location.of("viewfs://cluster/m1/a.txt"),
                Location.of("viewfs://cluster/m2/b.txt"),
                Location.of("viewfs://cluster/unmounted/c.txt")));

        assertThat(deleteBatches).singleElement().satisfies(batch ->
                assertThat(batch).containsExactly(
                        Location.of("memory:///p1/a.txt"),
                        Location.of("memory:///p2/b.txt")));
        assertThat(memory.isEmpty()).isTrue();

        // Cross-mount rename rejected under default SAME_MOUNTPOINT
        write(memory, "memory:///p1/src.txt", "src");
        assertThatThrownBy(() -> fs.renameFile(
                Location.of("viewfs://cluster/m1/src.txt"),
                Location.of("viewfs://cluster/m2/dst.txt")))
                .isInstanceOf(IOException.class)
                .hasMessageContaining("Renames across mount points are not supported");
    }

    @Test
    void testViewFileSystemAboveCacheSharesEntriesAndInvalidatesAcrossAliases()
            throws IOException
    {
        MemoryFileSystemFactory memoryFactory = new MemoryFileSystemFactory();
        TrinoFileSystem rawMemory = memoryFactory.create(ConnectorIdentity.ofUser("test"));
        write(rawMemory, "memory:///bucket/file.txt", "v1");

        CountingBlobCache cache = new CountingBlobCache();
        TrinoFileSystemFactory cachedFactory = new CacheFileSystemFactory(
                OpenTelemetry.noop().getTracer("test"),
                memoryFactory,
                cache,
                new DefaultCacheKeyProvider());

        ViewFsConfiguration config = parse(ImmutableMap.of(
                "fs.viewfs.mounttable.cluster.link./s3", "memory:///bucket"));
        TrinoFileSystem fs = new ViewFileSystemFactory(config, cachedFactory).create(ConnectorIdentity.ofUser("test"));

        // Read via virtual ViewFS path -> populates cache under physical key
        assertThat(readAll(fs.newInputFile(Location.of("viewfs://cluster/s3/file.txt")))).isEqualTo("v1");
        assertThat(cache.misses.get()).isEqualTo(1);
        assertThat(cache.hits.get()).isEqualTo(0);

        // Read via direct physical path -> cache HIT (shared canonical key!)
        assertThat(readAll(fs.newInputFile(Location.of("memory:///bucket/file.txt")))).isEqualTo("v1");
        assertThat(cache.hits.get()).isEqualTo(1);

        // Overwrite via ViewFS -> invalidates canonical physical key so direct read sees v2
        fs.newOutputFile(Location.of("viewfs://cluster/s3/file.txt")).createOrOverwrite("v2-updated".getBytes(UTF_8));
        assertThat(readAll(fs.newInputFile(Location.of("memory:///bucket/file.txt")))).isEqualTo("v2-updated");
    }

    @Test
    void testFullConnectorIdentityPreserved()
    {
        List<ConnectorIdentity> seen = new ArrayList<>();
        TrinoFileSystemFactory recordingFactory = identity -> {
            seen.add(identity);
            return new MemoryFileSystem();
        };
        ViewFsConfiguration config = parse(ImmutableMap.of(
                "fs.viewfs.mounttable.cluster.link./s3", "memory:///bucket"));
        TrinoFileSystemFactory viewFactory = new ViewFileSystemFactory(config, recordingFactory);

        ConnectorIdentity identity = ConnectorIdentity.forUser("alice")
                .withGroups(Set.of("analysts", "admins"))
                .withExtraCredentials(Map.of("aws-token", "secret"))
                .build();
        viewFactory.create(identity);

        assertThat(seen).singleElement().isEqualTo(identity);
    }

    @Test
    void testPlainDirectoryBetweenNestedMounts()
            throws IOException
    {
        LocalFileSystemFactory localFactory = new LocalFileSystemFactory(tempDirectory);
        MemoryFileSystemFactory memoryFactory = new MemoryFileSystemFactory();
        TrinoFileSystem switching = new SwitchingFileSystemFactory(location -> switch (location.scheme().orElseThrow()) {
            case "local" -> localFactory;
            case "memory" -> memoryFactory;
            default -> throw new IllegalArgumentException("Unexpected scheme: " + location);
        }).create(ConnectorIdentity.ofUser("test"));

        // /a -> local:///outer, /a/b/c -> memory:///inner; /a/b is a plain directory between nested mounts
        ViewFsConfiguration config = parse(ImmutableMap.of(
                "fs.viewfs.mounttable.cluster.link./a", "local:///outer",
                "fs.viewfs.mounttable.cluster.link./a/b/c", "memory:///inner"));
        TrinoFileSystem fs = new ViewFileSystem(config, switching);

        // Even before /outer/b exists physically, directoryExists(/a/b) and directoryExists(/a) are true due to child mounts
        assertThat(fs.directoryExists(Location.of("viewfs://cluster/a"))).contains(true);
        assertThat(fs.directoryExists(Location.of("viewfs://cluster/a/b"))).contains(true);

        // createDirectory(/a/b) creates the physical directory under the parent mount
        fs.createDirectory(Location.of("viewfs://cluster/a/b"));
        assertThat(switching.directoryExists(Location.of("local:///outer/b"))).contains(true);

        // Populate parent mount under /outer/b (including shadowed /outer/b/c/stale.txt) and child mount /inner
        write(switching, "local:///outer/b/parent.txt", "parent");
        write(switching, "local:///outer/b/c/stale.txt", "stale");
        write(switching, "local:///outer/b/dir/nested.txt", "nested");
        write(switching, "memory:///inner/child.txt", "child");

        assertThat(listFileLocations(fs.listFiles(Location.of("viewfs://cluster/a/b"))))
                .containsExactly(
                        "viewfs://cluster/a/b/c/child.txt",
                        "viewfs://cluster/a/b/dir/nested.txt",
                        "viewfs://cluster/a/b/parent.txt");
        assertThat(fs.listDirectories(Location.of("viewfs://cluster/a/b")))
                .containsExactlyInAnyOrder(
                        Location.of("viewfs://cluster/a/b/c/"),
                        Location.of("viewfs://cluster/a/b/dir/"));

        // Deleting /a/b as directory or file must fail because it contains nested mount /a/b/c
        assertThatThrownBy(() -> fs.deleteDirectory(Location.of("viewfs://cluster/a/b")))
                .isInstanceOf(IOException.class)
                .hasMessageContaining("nested mount");
        assertThatThrownBy(() -> fs.deleteFile(Location.of("viewfs://cluster/a/b")))
                .isInstanceOf(IOException.class)
                .hasMessageContaining("nested mount");
    }

    @Test
    void testUnmountedAndInvalidTableFileHandles()
            throws IOException
    {
        MemoryFileSystem memory = new MemoryFileSystem();
        ViewFsConfiguration config = parse(ImmutableMap.of(
                "fs.hdfs.impl", ViewFsConfiguration.VIEWFS_DISTRIBUTED_CLASS,
                "fs.viewfs.mounttable.cluster.link./a/b", "memory:///mounted",
                "fs.viewfs.mounttable.broken.linkFallBack", "memory:///fallback"));
        TrinoFileSystem fs = new ViewFileSystem(config, memory);

        // Unmounted path: exists() is false, open/length/lastModified throw FileNotFoundException
        TrinoInputFile unmounted = fs.newInputFile(Location.of("viewfs://cluster/unmounted/file.txt"));
        assertThat(unmounted.location()).isEqualTo(Location.of("viewfs://cluster/unmounted/file.txt"));
        assertThat(unmounted.exists()).isFalse();
        assertThatThrownBy(unmounted::newInput).isInstanceOf(FileNotFoundException.class);
        assertThatThrownBy(unmounted::newStream).isInstanceOf(FileNotFoundException.class);
        assertThatThrownBy(unmounted::length).isInstanceOf(FileNotFoundException.class);
        assertThatThrownBy(unmounted::lastModified).isInstanceOf(FileNotFoundException.class);

        // Internal directory: exists() is false, open throws FileNotFoundException
        TrinoInputFile internalDir = fs.newInputFile(Location.of("viewfs://cluster/a"));
        assertThat(internalDir.exists()).isFalse();
        assertThatThrownBy(internalDir::newInput).isInstanceOf(FileNotFoundException.class);

        // Output file outside mounts fails with IOException on create, not IllegalArgumentException on newOutputFile
        TrinoOutputFile unmountedOut = fs.newOutputFile(Location.of("viewfs://cluster/unmounted/file.txt"));
        assertThat(unmountedOut.location()).isEqualTo(Location.of("viewfs://cluster/unmounted/file.txt"));
        assertThatThrownBy(() -> unmountedOut.createOrOverwrite("x".getBytes(UTF_8)))
                .isInstanceOf(IOException.class)
                .hasMessageContaining("not inside any ViewFS mount point");

        // Broken table (typo linkFallBack) reports the invalid property when accessed
        TrinoInputFile broken = fs.newInputFile(Location.of("hdfs://broken:9000/any/file.txt"));
        assertThatThrownBy(broken::exists)
                .isInstanceOf(IOException.class)
                .hasMessageContaining("fs.viewfs.mounttable.broken.linkFallBack");
    }

    @Test
    void testInputMetricsAndExceptionTypesPreserved()
            throws IOException
    {
        MemoryFileSystem memory = new MemoryFileSystem();
        write(memory, "memory:///bucket/file.txt", "hello");
        Metrics expectedMetrics = new Metrics(ImmutableMap.of("test.reads", new LongCount(7)));

        TrinoFileSystem customDelegate = new ForwardingTrinoFileSystem(memory)
        {
            @Override
            public TrinoInputFile newInputFile(Location location)
            {
                TrinoInputFile inner = super.newInputFile(location);
                return new TrinoInputFile()
                {
                    @Override
                    public TrinoInput newInput()
                            throws IOException
                    {
                        TrinoInput innerInput = inner.newInput();
                        return new TrinoInput()
                        {
                            @Override
                            public void readFully(long position, byte[] buffer, int bufferOffset, int length)
                                    throws IOException
                            {
                                if (position == 999) {
                                    throw new TrinoFileSystemException("transient failure");
                                }
                                if (position == 888) {
                                    throw new NoSuchFileException(location.toString());
                                }
                                innerInput.readFully(position, buffer, bufferOffset, length);
                            }

                            @Override
                            public int readTail(byte[] buffer, int bufferOffset, int bufferLength)
                                    throws IOException
                            {
                                return innerInput.readTail(buffer, bufferOffset, bufferLength);
                            }

                            @Override
                            public Metrics getMetrics()
                            {
                                return expectedMetrics;
                            }

                            @Override
                            public void close()
                                    throws IOException
                            {
                                innerInput.close();
                            }
                        };
                    }

                    @Override
                    public TrinoInputStream newStream()
                            throws IOException
                    {
                        return inner.newStream();
                    }

                    @Override
                    public long length()
                            throws IOException
                    {
                        return inner.length();
                    }

                    @Override
                    public Instant lastModified()
                            throws IOException
                    {
                        return inner.lastModified();
                    }

                    @Override
                    public boolean exists()
                            throws IOException
                    {
                        return inner.exists();
                    }

                    @Override
                    public Location location()
                    {
                        return inner.location();
                    }
                };
            }

            @Override
            public TrinoOutputFile newOutputFile(Location location)
            {
                TrinoOutputFile inner = super.newOutputFile(location);
                return new TrinoOutputFile()
                {
                    @Override
                    public TrinoOutputStream create(AggregatedMemoryContext memoryContext)
                    {
                        return new TrinoOutputStream()
                        {
                            @Override
                            public void write(int b) {}

                            @Override
                            public void abort() {}

                            @Override
                            public void close()
                                    throws IOException
                            {
                                throw new FileMayHaveAlreadyExistedException("ambiguous close", new IOException("cause"));
                            }
                        };
                    }

                    @Override
                    public void createOrOverwrite(byte[] data)
                            throws IOException
                    {
                        inner.createOrOverwrite(data);
                    }

                    @Override
                    public void createExclusive(byte[] data)
                            throws IOException
                    {
                        inner.createExclusive(data);
                    }

                    @Override
                    public Location location()
                    {
                        return inner.location();
                    }
                };
            }

            @Override
            public void renameFile(Location source, Location target)
                    throws IOException
            {
                if (target.path().endsWith("exists.txt")) {
                    throw new FileAlreadyExistsException(target.toString());
                }
                if (source.path().endsWith("missing.txt")) {
                    throw new FileNotFoundException(source.toString());
                }
                super.renameFile(source, target);
            }
        };

        ViewFsConfiguration config = parse(ImmutableMap.of(
                "fs.hdfs.impl", ViewFsConfiguration.VIEWFS_DISTRIBUTED_CLASS,
                "fs.viewfs.mounttable.nn.link./s3", "memory:///bucket"));
        TrinoFileSystem fs = new ViewFileSystem(config, customDelegate);

        // Input metrics forwarded and TrinoFileSystemException / NoSuchFileException preserved
        try (TrinoInput input = fs.newInputFile(Location.of("hdfs://nn:9000/s3/file.txt")).newInput()) {
            assertThat(input.getMetrics()).isEqualTo(expectedMetrics);
            assertThatThrownBy(() -> input.readFully(999, new byte[1], 0, 1))
                    .isInstanceOf(TrinoFileSystemException.class);
            assertThatThrownBy(() -> input.readFully(888, new byte[1], 0, 1))
                    .isInstanceOf(NoSuchFileException.class);
        }

        // FileMayHaveAlreadyExistedException preserved on output close
        assertThatThrownBy(() -> fs.newOutputFile(Location.of("hdfs://nn:9000/s3/out.txt")).create().close())
                .isInstanceOf(FileMayHaveAlreadyExistedException.class);

        // FileAlreadyExistsException & FileNotFoundException preserved on rename, and port vs no-port rename works when ports are ignored
        assertThatThrownBy(() -> fs.renameFile(
                Location.of("hdfs://nn:9000/s3/file.txt"),
                Location.of("hdfs://nn/s3/exists.txt")))
                .isInstanceOf(FileAlreadyExistsException.class);
        assertThatThrownBy(() -> fs.renameFile(
                Location.of("hdfs://nn:9000/s3/missing.txt"),
                Location.of("hdfs://nn/s3/new.txt")))
                .isInstanceOf(FileNotFoundException.class);
        fs.renameFile(
                Location.of("hdfs://nn:9000/s3/file.txt"),
                Location.of("hdfs://nn/s3/renamed.txt"));
        assertThat(memory.newInputFile(Location.of("memory:///bucket/renamed.txt")).exists()).isTrue();
    }

    @Test
    void testDirectoryTargetMountsAndMissingTableRootDirectoryExists()
            throws IOException
    {
        MemoryFileSystem memory = new MemoryFileSystem();
        ViewFsConfiguration config = parse(ImmutableMap.of(
                "fs.hdfs.impl", ViewFsConfiguration.VIEWFS_DISTRIBUTED_CLASS,
                "fs.viewfs.mounttable.cluster.link./root_target", "memory:///",
                "fs.viewfs.mounttable.cluster.link./slash_target", "memory:///prefix/",
                "fs.viewfs.mounttable.broken.linkFallBack", "memory:///fallback"));
        TrinoFileSystem fs = new ViewFileSystem(config, memory);

        // Authority-only or trailing-slash mount targets must not throw IllegalStateException on file operations
        TrinoInputFile rootTargetIn = fs.newInputFile(Location.of("viewfs://cluster/root_target"));
        assertThat(rootTargetIn.exists()).isFalse();
        assertThatThrownBy(rootTargetIn::newInput).isInstanceOf(FileNotFoundException.class);

        TrinoInputFile slashTargetIn = fs.newInputFile(Location.of("viewfs://cluster/slash_target"));
        assertThat(slashTargetIn.exists()).isFalse();
        assertThatThrownBy(slashTargetIn::newInput).isInstanceOf(FileNotFoundException.class);

        assertThatThrownBy(() -> fs.newOutputFile(Location.of("viewfs://cluster/root_target")).createOrOverwrite("x".getBytes(UTF_8)))
                .isInstanceOf(IOException.class)
                .hasMessageContaining("directory, not a file");
        assertThatThrownBy(() -> fs.deleteFile(Location.of("viewfs://cluster/slash_target")))
                .isInstanceOf(IOException.class);

        // directoryExists on root of missing or broken mount tables must throw IOException
        assertThatThrownBy(() -> fs.directoryExists(Location.of("viewfs://unknown/")))
                .isInstanceOf(IOException.class);
        assertThatThrownBy(() -> fs.directoryExists(Location.of("hdfs://broken:9000/")))
                .isInstanceOf(IOException.class)
                .hasMessageContaining("fs.viewfs.mounttable.broken.linkFallBack");
    }

    @Test
    void testRepeatedSlashesRoundTripAndSafeDelete()
            throws IOException
    {
        MemoryFileSystem memory = new MemoryFileSystem();
        write(memory, "memory:///prefix/data/file.txt", "normal");
        write(memory, "memory:///prefix/data//file.txt", "double-slash");
        write(memory, "memory:///prefix//root_double.txt", "boundary-double-slash");

        ViewFsConfiguration config = parse(ImmutableMap.of(
                "fs.viewfs.mounttable.cluster.link./mount", "memory:///prefix"));
        TrinoFileSystem fs = new ViewFileSystem(config, memory);

        // Listing returns exact virtual paths that round-trip through newInputFile().exists()
        List<String> listed = listFileLocations(fs.listFiles(Location.of("viewfs://cluster/mount")));
        assertThat(listed).containsExactly(
                "viewfs://cluster/mount//root_double.txt",
                "viewfs://cluster/mount/data//file.txt",
                "viewfs://cluster/mount/data/file.txt");
        for (String location : listed) {
            assertThat(fs.newInputFile(Location.of(location)).exists()).as(location).isTrue();
        }

        // Listing mount/data// directly returns mount/data//file.txt (not mount/data///file.txt)
        List<String> listedDoubleSlashDir = listFileLocations(fs.listFiles(Location.of("viewfs://cluster/mount/data//")));
        assertThat(listedDoubleSlashDir).containsExactly("viewfs://cluster/mount/data//file.txt");
        assertThat(fs.newInputFile(Location.of(listedDoubleSlashDir.getFirst())).exists()).isTrue();

        // Deleting viewfs://cluster/mount/data// must NOT widen to delete data/file.txt
        fs.deleteDirectory(Location.of("viewfs://cluster/mount/data//"));
        assertThat(fs.newInputFile(Location.of("viewfs://cluster/mount/data//file.txt")).exists()).isFalse();
        assertThat(fs.newInputFile(Location.of("viewfs://cluster/mount/data/file.txt")).exists()).isTrue();

        // Repeated slashes directly at a bucket-root mount (target with empty path) round-trip cleanly
        MemoryFileSystem rootMemory = new MemoryFileSystem();
        write(rootMemory, "memory:///normal.txt", "normal");
        write(rootMemory, "memory:////double.txt", "double");
        ViewFsConfiguration rootConfig = parse(ImmutableMap.of(
                "fs.viewfs.mounttable.cluster.link./rootmount", "memory:///"));
        TrinoFileSystem rootFs = new ViewFileSystem(rootConfig, rootMemory);

        List<String> rootDoubleSlash = listFileLocations(rootFs.listFiles(Location.of("viewfs://cluster/rootmount//")));
        assertThat(rootDoubleSlash).containsExactly("viewfs://cluster/rootmount//double.txt");
        assertThat(rootFs.newInputFile(Location.of(rootDoubleSlash.getFirst())).exists()).isTrue();
    }

    @Test
    void testCompositeListingFiltersIntermediateDirShadowAndRegexOverrides()
            throws IOException
    {
        MemoryFileSystem memory = new MemoryFileSystem();
        // Outer /a has a physical blob literally named "b" (same name as intermediate virtual dir /a/b)
        // and an inner double-slash key "b//c/stale.txt" that resolves to the nested mount /a/b/c
        write(memory, "memory:///outer/b", "shadowed-by-virtual-dir");
        write(memory, "memory:///outer/b/visible.txt", "visible");
        write(memory, "memory:///outer/b//c/stale.txt", "stale-double-slash");
        write(memory, "memory:///inner/c.txt", "inner");
        // Fallback has a stale file under /tenant/acme that is overridden by regex
        write(memory, "memory:///fallback/tenant/acme/stale.txt", "stale");
        write(memory, "memory:///fallback/plain/keep.txt", "keep");
        // Overlapping regex mounts: /reg/sub takes precedence over ^/reg
        write(memory, "memory:///reg_a/keep.txt", "keep");
        write(memory, "memory:///reg_a/sub/shadowed.txt", "shadowed");
        write(memory, "memory:///reg_b/live.txt", "live");

        ViewFsConfiguration config = parse(ImmutableMap.of(
                "fs.viewfs.mounttable.cluster.link./a", "memory:///outer",
                "fs.viewfs.mounttable.cluster.link./a/b/c", "memory:///inner",
                "fs.viewfs.mounttable.cluster.linkRegex.^/tenant/(\\w+)", "memory:///tenants/$1",
                "fs.viewfs.mounttable.cluster.linkRegex./reg/sub", "memory:///reg_b",
                "fs.viewfs.mounttable.cluster.linkRegex.^/reg", "memory:///reg_a",
                "fs.viewfs.mounttable.cluster.linkFallback", "memory:///fallback"));
        TrinoFileSystem fs = new ViewFileSystem(config, memory);

        // /a/b is a virtual directory (not reopenable as a file), so outer blob "b" and "b//c/stale.txt" must be excluded
        assertThat(listFileLocations(fs.listFiles(Location.of("viewfs://cluster/a"))))
                .containsExactly(
                        "viewfs://cluster/a/b/c/c.txt",
                        "viewfs://cluster/a/b/visible.txt");
        // Listing lower-priority regex ^/reg filters out sub/shadowed.txt overridden by higher-priority regex /reg/sub
        assertThat(listFileLocations(fs.listFiles(Location.of("viewfs://cluster/reg"))))
                .containsExactly("viewfs://cluster/reg/keep.txt");
        // Fallback listing excludes /tenant/acme/stale.txt overridden by linkRegex
        assertThat(listFileLocations(fs.listFiles(Location.of("viewfs://cluster/tenant"))))
                .isEmpty();
        assertThat(listFileLocations(fs.listFiles(Location.of("viewfs://cluster/plain"))))
                .containsExactly("viewfs://cluster/plain/keep.txt");
    }

    @Test
    void testStagingInternalDirectoryFallbackAndNestedStagingGuard()
            throws IOException
    {
        LocalFileSystemFactory localFactory = new LocalFileSystemFactory(tempDirectory);
        MemoryFileSystemFactory memoryFactory = new MemoryFileSystemFactory();
        TrinoFileSystem switching = new SwitchingFileSystemFactory(location -> switch (location.scheme().orElseThrow()) {
            case "local" -> localFactory;
            case "memory" -> memoryFactory;
            default -> throw new IllegalArgumentException("Unexpected scheme: " + location);
        }).create(ConnectorIdentity.ofUser("test"));

        ViewFsConfiguration config = parse(ImmutableMap.of(
                "fs.hdfs.impl", ViewFsConfiguration.VIEWFS_DISTRIBUTED_CLASS,
                "fs.viewfs.rename.strategy", "SAME_FILESYSTEM_ACROSS_MOUNTPOINT",
                "fs.viewfs.mounttable.nn.link./tmp/viewfs/s3_data", "memory:///bucket/s3_data",
                "fs.viewfs.mounttable.nn.link./warehouse/guarded/.hive-staging", "local:///other_staging",
                "fs.viewfs.mounttable.nn.linkFallback", "local:///hdfs_root"));
        TrinoFileSystem fs = new ViewFileSystem(config, switching);

        // temporaryPrefix="/tmp" resolves to InternalDirectory (because /tmp/viewfs/s3_data is mounted underneath),
        // with a rename-compatible linkFallback -> absolute staging succeeds under /tmp
        Location newCtasTable = Location.of("hdfs://nn:9000/warehouse/new_table");
        Optional<Location> staged = fs.createTemporaryDirectory(newCtasTable, "/tmp", ".hive-staging");
        assertThat(staged).isPresent();
        assertThat(staged.get().toString()).startsWith("hdfs://nn:9000/tmp/");

        // Even under SAME_FILESYSTEM_ACROSS_MOUNTPOINT, if relative staging (.hive-staging) is redirected by a
        // nested mount to a different physical directory, return empty
        Location guardedTable = Location.of("hdfs://nn:9000/warehouse/guarded");
        fs.createDirectory(guardedTable);
        assertThat(fs.createTemporaryDirectory(guardedTable, "/tmp/viewfs/s3_data/staging", ".hive-staging"))
                .isEmpty();
    }

    private static ViewFsConfiguration parse(Map<String, String> properties)
    {
        return ((ParseResult.Supported) ViewFsConfiguration.parse(properties)).configuration();
    }

    private static void write(TrinoFileSystem fs, String location, String content)
            throws IOException
    {
        fs.newOutputFile(Location.of(location)).createOrOverwrite(content.getBytes(UTF_8));
    }

    private static String readAll(TrinoInputFile inputFile)
            throws IOException
    {
        try (var stream = inputFile.newStream()) {
            return new String(stream.readAllBytes(), UTF_8);
        }
    }

    private static List<String> listFileLocations(FileIterator iterator)
            throws IOException
    {
        List<String> locations = new ArrayList<>();
        while (iterator.hasNext()) {
            locations.add(iterator.next().location().toString());
        }
        return locations;
    }

    private static final class CountingBlobCache
            implements BlobCache
    {
        private final Map<CacheKey, byte[]> entries = new ConcurrentHashMap<>();
        private final AtomicInteger hits = new AtomicInteger();
        private final AtomicInteger misses = new AtomicInteger();

        @Override
        public Optional<Blob> get(CacheKey key, BlobSource source)
                throws IOException
        {
            byte[] cached = entries.get(key);
            if (cached != null) {
                hits.incrementAndGet();
                source.close();
                return Optional.of(arrayBlob(cached, true));
            }
            misses.incrementAndGet();
            int size = toIntExact(source.length());
            byte[] data = new byte[size];
            source.readFully(0, data, 0, size);
            source.close();
            entries.put(key, data);
            return Optional.of(arrayBlob(data, false));
        }

        @Override
        public void tryInvalidate(CacheKey keyPrefix)
        {
            entries.keySet().removeIf(key -> key.toString().startsWith(keyPrefix.toString()));
        }

        private static Blob arrayBlob(byte[] data, boolean cached)
        {
            return new Blob()
            {
                @Override
                public long length()
                {
                    return data.length;
                }

                @Override
                public void read(long position, byte[] buffer, int offset, int length)
                {
                    System.arraycopy(data, toIntExact(position), buffer, offset, length);
                }

                @Override
                public long cachedSize()
                {
                    return cached ? data.length : 0;
                }

                @Override
                public long loadedSize()
                {
                    return cached ? 0 : data.length;
                }

                @Override
                public void close() {}
            };
        }
    }
}
