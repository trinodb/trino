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
package io.trino.filesystem.manager;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ImmutableSet;
import io.airlift.units.Duration;
import io.trino.filesystem.FileEntry;
import io.trino.filesystem.FileEntry.Block;
import io.trino.filesystem.FileIterator;
import io.trino.filesystem.FileMayHaveAlreadyExistedException;
import io.trino.filesystem.Location;
import io.trino.filesystem.TrinoFileSystem;
import io.trino.filesystem.TrinoFileSystemException;
import io.trino.filesystem.TrinoInput;
import io.trino.filesystem.TrinoInputFile;
import io.trino.filesystem.TrinoInputStream;
import io.trino.filesystem.TrinoOutputFile;
import io.trino.filesystem.TrinoOutputStream;
import io.trino.filesystem.UriLocation;
import io.trino.filesystem.encryption.EncryptionKey;
import io.trino.filesystem.local.LocalFileSystemFactory;
import io.trino.filesystem.manager.ViewFsFileSystemFactory.ResolvedLocation;
import io.trino.memory.context.AggregatedMemoryContext;
import io.trino.spi.metrics.Count;
import io.trino.spi.metrics.Metrics;
import io.trino.spi.security.ConnectorIdentity;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.EOFException;
import java.io.FileNotFoundException;
import java.io.IOException;
import java.io.InterruptedIOException;
import java.net.URI;
import java.nio.file.AccessDeniedException;
import java.nio.file.FileAlreadyExistsException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.Map.Entry;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.TimeUnit;

import static java.nio.charset.StandardCharsets.UTF_8;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

final class TestViewFsFileSystem
{
    private static final ConnectorIdentity IDENTITY = ConnectorIdentity.ofUser("test");

    @Test
    void testResolve(@TempDir Path directory)
    {
        ViewFsFileSystemFactory factory = new ViewFsFileSystemFactory(
                TestViewFsFileSystem::resolve,
                ImmutableMap.of("local", new LocalFileSystemFactory(directory)),
                _ -> new RecordingFileSystem(Metrics.EMPTY));

        assertThat(factory.resolve(Location.of("viewfs://cluster/data/file")))
                .contains(new ResolvedLocation(Location.of("viewfs://cluster/data"), Location.of("local:///target/file")));
        assertThat(factory.resolve(Location.of("viewfs://cluster/hdfs/file"))).isEmpty();
        assertThat(factory.resolve(Location.of("viewfs://cluster/other/file"))).isEmpty();
    }

    @Test
    void testFileSystem(@TempDir Path directory)
            throws IOException
    {
        Files.createDirectory(directory.resolve("target"));
        RecordingFileSystem fallback = new RecordingFileSystem(Metrics.EMPTY);
        TrinoFileSystem fileSystem = new ViewFsFileSystemFactory(
                TestViewFsFileSystem::resolve,
                ImmutableMap.of("local", new LocalFileSystemFactory(directory)),
                _ -> fallback)
                .create(IDENTITY);

        fileSystem.createDirectory(Location.of("viewfs://cluster/data/created_dir"));
        assertThat(directory.resolve("target/created_dir")).isDirectory();

        Location fileA = Location.of("viewfs://cluster/data/table/a_file");
        Location fileB = Location.of("viewfs://cluster/data/table/b_file");
        TrinoOutputFile outputFile = fileSystem.newOutputFile(fileA);
        assertThat(outputFile.location()).isEqualTo(fileA);
        assertThat(outputFile.toString()).isEqualTo(fileA.toString());
        outputFile.createOrOverwrite("data".getBytes(UTF_8));
        fileSystem.newOutputFile(fileB).createOrOverwrite("more".getBytes(UTF_8));
        assertThat(directory.resolve("target/table/a_file")).hasContent("data");

        TrinoInputFile inputFile = fileSystem.newInputFile(fileA);
        assertThat(inputFile.location()).isEqualTo(fileA);
        assertThat(inputFile.toString()).isEqualTo(fileA.toString());
        assertThat(inputFile.length()).isEqualTo(4);
        assertThat(inputFile.exists()).isTrue();
        assertThat(fileSystem.newInputFile(fileA, 4).location()).isEqualTo(fileA);

        assertThat(fileSystem.directoryExists(Location.of("viewfs://cluster/data/table"))).contains(true);
        assertThat(listFiles(fileSystem, Location.of("viewfs://cluster/data"))).containsExactlyInAnyOrder(fileA, fileB);
        assertThat(listFiles(fileSystem, Location.of("viewfs://cluster/data/"))).containsExactlyInAnyOrder(fileA, fileB);
        assertThat(listFiles(fileSystem, Location.of("viewfs://cluster/data/table"))).containsExactlyInAnyOrder(fileA, fileB);
        assertThat(listFilesStartingFrom(fileSystem, Location.of("viewfs://cluster/data/table"), "b_file")).containsExactly(fileB);
        assertThat(fileSystem.listDirectories(Location.of("viewfs://cluster/data")))
                .containsExactlyInAnyOrder(Location.of("viewfs://cluster/data/table/"), Location.of("viewfs://cluster/data/created_dir/"));

        // temporary directory is created relative to target within the mount
        Optional<Location> temporaryDirectory = fileSystem.createTemporaryDirectory(Location.of("viewfs://cluster/data/table"), "/tmp/staging", ".staging");
        assertThat(temporaryDirectory).isPresent();
        assertThat(temporaryDirectory.orElseThrow().toString()).startsWith("viewfs://cluster/data/table/.staging/");
        assertThatThrownBy(() -> fileSystem.createTemporaryDirectory(Location.of("viewfs://cluster/data/table"), "/tmp/staging", "../escape"))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("Invalid relative prefix");

        // delete single file
        fileSystem.deleteFile(fileB);
        assertThat(fileSystem.newInputFile(fileB).exists()).isFalse();

        // rename file within the same mount
        Location renamedFile = Location.of("viewfs://cluster/data/table/renamed");
        fileSystem.renameFile(fileA, renamedFile);
        assertThat(fileSystem.newInputFile(fileA).exists()).isFalse();
        assertThat(fileSystem.newInputFile(renamedFile).exists()).isTrue();

        // rename directory within the same mount
        fileSystem.renameDirectory(Location.of("viewfs://cluster/data/table"), Location.of("viewfs://cluster/data/table_renamed"));
        assertThat(fileSystem.directoryExists(Location.of("viewfs://cluster/data/table"))).contains(false);
        assertThat(fileSystem.newInputFile(Location.of("viewfs://cluster/data/table_renamed/renamed")).exists()).isTrue();

        // deleteFiles splits mounted native files and unmounted fallback files
        Location fallbackFile = Location.of("viewfs://cluster/other/fallback_file");
        fileSystem.deleteFiles(ImmutableList.of(Location.of("viewfs://cluster/data/table_renamed/renamed"), fallbackFile));
        assertThat(fileSystem.newInputFile(Location.of("viewfs://cluster/data/table_renamed/renamed")).exists()).isFalse();
        assertThat(fallback.lastCall).isEqualTo("deleteFiles:[" + fallbackFile + "]");

        // delete directory
        fileSystem.deleteDirectory(Location.of("viewfs://cluster/data/table_renamed"));
        assertThat(fileSystem.directoryExists(Location.of("viewfs://cluster/data/table_renamed"))).contains(false);
    }

    @Test
    void testMountRootAndCrossMountGuards(@TempDir Path directory)
            throws IOException
    {
        Files.createDirectories(directory.resolve("target/dir"));
        Files.createDirectories(directory.resolve("other/dir"));
        Files.writeString(directory.resolve("target/dir/file"), "data");

        RecordingFileSystem fallback = new RecordingFileSystem(Metrics.EMPTY);
        TrinoFileSystem fileSystem = new ViewFsFileSystemFactory(
                TestViewFsFileSystem::resolve,
                ImmutableMap.of("local", new LocalFileSystemFactory(directory)),
                _ -> fallback)
                .create(IDENTITY);

        // mount root mutations are rejected
        Location mountRoot = Location.of("viewfs://cluster/data");
        assertThatThrownBy(() -> fileSystem.newInputFile(mountRoot))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("mount point");
        assertThatThrownBy(() -> fileSystem.newOutputFile(mountRoot))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("mount point");
        assertThatThrownBy(() -> fileSystem.deleteFile(mountRoot))
                .isInstanceOf(IOException.class)
                .hasMessageContaining("mount point");
        assertThatThrownBy(() -> fileSystem.deleteFiles(List.of(mountRoot)))
                .isInstanceOf(IOException.class)
                .hasMessageContaining("mount point");

        for (Location directoryMountRoot : List.of(Location.of("viewfs://cluster/data/"), Location.of("viewfs://root/"))) {
            assertThatThrownBy(() -> fileSystem.newInputFile(directoryMountRoot))
                    .isInstanceOf(IllegalStateException.class)
                    .hasMessageContaining(directoryMountRoot.toString());
            assertThatThrownBy(() -> fileSystem.newOutputFile(directoryMountRoot))
                    .isInstanceOf(IllegalStateException.class)
                    .hasMessageContaining(directoryMountRoot.toString());
            assertThatThrownBy(() -> fileSystem.deleteFile(directoryMountRoot))
                    .isInstanceOf(IllegalStateException.class)
                    .hasMessageContaining(directoryMountRoot.toString());
            assertThatThrownBy(() -> fileSystem.deleteFiles(List.of(directoryMountRoot)))
                    .isInstanceOf(IllegalStateException.class)
                    .hasMessageContaining(directoryMountRoot.toString());
        }

        for (Location anyMountRoot : List.of(mountRoot, Location.of("viewfs://cluster/data/"), Location.of("viewfs://root/"))) {
            assertThatThrownBy(() -> fileSystem.deleteDirectory(anyMountRoot))
                    .isInstanceOf(IOException.class)
                    .hasMessageContaining("mount point");
            assertThatThrownBy(() -> fileSystem.renameDirectory(anyMountRoot, Location.of("viewfs://cluster/data/moved")))
                    .isInstanceOf(IOException.class)
                    .hasMessageContaining("mount point");
        }

        // mount root target in rename is rejected
        assertThatThrownBy(() -> fileSystem.renameDirectory(Location.of("viewfs://cluster/data/dir"), Location.of("viewfs://cluster/data")))
                .isInstanceOf(IOException.class)
                .hasMessageContaining("mount point");

        // cross-mount renames (between two native mounts, or between native mount and unmounted path in either direction) are rejected
        assertThatThrownBy(() -> fileSystem.renameFile(Location.of("viewfs://cluster/data/dir/file"), Location.of("viewfs://cluster/other_mount/dir/file")))
                .isInstanceOf(IOException.class)
                .hasMessageContaining("across ViewFS mount points");
        assertThatThrownBy(() -> fileSystem.renameDirectory(Location.of("viewfs://cluster/data/dir"), Location.of("viewfs://cluster/other_mount/dir2")))
                .isInstanceOf(IOException.class)
                .hasMessageContaining("across ViewFS mount points");
        assertThatThrownBy(() -> fileSystem.renameFile(Location.of("viewfs://cluster/data/dir/file"), Location.of("viewfs://cluster/hdfs/file")))
                .isInstanceOf(IOException.class)
                .hasMessageContaining("across ViewFS mount points");
        assertThatThrownBy(() -> fileSystem.renameFile(Location.of("viewfs://cluster/hdfs/file"), Location.of("viewfs://cluster/data/dir/file")))
                .isInstanceOf(IOException.class)
                .hasMessageContaining("across ViewFS mount points");

        // unmounted-to-unmounted rename delegates to fallback
        fileSystem.renameFile(Location.of("viewfs://cluster/hdfs/a"), Location.of("viewfs://cluster/hdfs/b"));
        assertThat(fallback.lastCall).isEqualTo("renameFile:viewfs://cluster/hdfs/a->viewfs://cluster/hdfs/b");

        // original file is untouched
        assertThat(directory.resolve("target/dir/file")).hasContent("data");
    }

    @Test
    void testForwardingAndReverseTranslation()
            throws IOException
    {
        Instant lastModified = Instant.parse("2026-01-02T03:04:05Z");
        EncryptionKey key = EncryptionKey.randomAes256();
        Duration ttl = new Duration(5, TimeUnit.MINUTES);
        Metrics nativeMetrics = new Metrics(ImmutableMap.of("native_calls", new TestMetric(7)));
        Metrics fallbackMetrics = new Metrics(ImmutableMap.of("fallback_calls", new TestMetric(3)));

        RecordingFileSystem delegate = new RecordingFileSystem(nativeMetrics);
        RecordingFileSystem fallback = new RecordingFileSystem(fallbackMetrics);
        ViewFsFileSystem fileSystem = new ViewFsFileSystem(
                location -> {
                    String value = location.toString();
                    if (value.startsWith("viewfs://cluster/az")) {
                        String rest = value.substring("viewfs://cluster/az".length());
                        return Optional.of(new ResolvedLocation(
                                Location.of("viewfs://cluster/az"),
                                Location.of("abfs://container@account.dfs.core.windows.net/prefix" + (rest.isEmpty() ? "/" : rest))));
                    }
                    if (value.startsWith("viewfs://cluster/bucket")) {
                        String rest = value.substring("viewfs://cluster/bucket".length());
                        return Optional.of(new ResolvedLocation(
                                Location.of("viewfs://cluster/bucket"),
                                Location.of("s3a://my-bucket" + (rest.isEmpty() ? "/" : rest))));
                    }
                    return Optional.empty();
                },
                delegate,
                fallback);

        Location file = Location.of("viewfs://cluster/az/table/file");
        Location expectedTarget = Location.of("abfs://container@account.dfs.core.windows.net/prefix/table/file");

        assertThat(fileSystem.newInputFile(file, 42, lastModified).location()).isEqualTo(file);
        assertThat(delegate.lastCall).isEqualTo("newInputFile:" + expectedTarget + ":42:" + lastModified);

        assertThat(fileSystem.newEncryptedInputFile(file, key).location()).isEqualTo(file);
        assertThat(delegate.lastCall).isEqualTo("newEncryptedInputFile:" + expectedTarget + ":" + key);

        assertThat(fileSystem.newEncryptedInputFile(file, 42, key).location()).isEqualTo(file);
        assertThat(delegate.lastCall).isEqualTo("newEncryptedInputFile:" + expectedTarget + ":42:" + key);

        assertThat(fileSystem.newEncryptedInputFile(file, 42, lastModified, key).location()).isEqualTo(file);
        assertThat(delegate.lastCall).isEqualTo("newEncryptedInputFile:" + expectedTarget + ":42:" + lastModified + ":" + key);

        assertThat(fileSystem.newEncryptedOutputFile(file, key).location()).isEqualTo(file);
        assertThat(delegate.lastCall).isEqualTo("newEncryptedOutputFile:" + expectedTarget + ":" + key);

        assertThat(fileSystem.preSignedUri(file, ttl)).isPresent();
        assertThat(delegate.lastCall).isEqualTo("preSignedUri:" + expectedTarget + ":" + ttl);

        assertThat(fileSystem.encryptedPreSignedUri(file, ttl, key)).isPresent();
        assertThat(delegate.lastCall).isEqualTo("encryptedPreSignedUri:" + expectedTarget + ":" + ttl + ":" + key);

        assertThat(fileSystem.getMetrics()).isEqualTo(nativeMetrics.mergeWith(fallbackMetrics));

        // Azure-style canonicalized authority in listing preserves FileEntry metadata and maps back to virtual locations
        List<Block> blocks = List.of(new Block(List.of("host1"), 0, 128));
        Set<String> tags = ImmutableSet.of("hot");
        delegate.listedEntries = List.of(
                new FileEntry(Location.of("abfss://container@ACCOUNT.dfs.core.windows.net/prefix/table/part-0.parquet"), 128, lastModified, Optional.of(blocks), tags));
        List<FileEntry> entries = listFileEntries(fileSystem, Location.of("viewfs://cluster/az/table"));
        assertThat(entries).containsExactly(
                new FileEntry(Location.of("viewfs://cluster/az/table/part-0.parquet"), 128, lastModified, Optional.of(blocks), tags));

        // Azure-style canonicalized authority in listDirectories maps back to virtual locations
        delegate.listedDirectories = ImmutableSet.of(
                Location.of("abfss://container@ACCOUNT.dfs.core.windows.net/prefix/table/p=1/"));
        assertThat(fileSystem.listDirectories(Location.of("viewfs://cluster/az/table")))
                .containsExactly(Location.of("viewfs://cluster/az/table/p=1/"));

        // Bucket-root target maps back to the virtual location
        delegate.listedEntries = List.of(
                new FileEntry(Location.of("s3a://my-bucket/file.parquet"), 10, lastModified, Optional.empty()));
        assertThat(listFiles(fileSystem, Location.of("viewfs://cluster/bucket")))
                .containsExactly(Location.of("viewfs://cluster/bucket/file.parquet"));

        // Unmounted locations delegate to fallback without modifying the location
        Location unmounted = Location.of("viewfs://cluster/other/file");
        assertThat(fileSystem.newInputFile(unmounted).location()).isEqualTo(unmounted);
        assertThat(fallback.lastCall).isEqualTo("newInputFile:" + unmounted);
    }

    @Test
    void testExceptionWrappingPreservesTypes()
    {
        Location file = Location.of("viewfs://cluster/data/table/file");
        Location targetFile = Location.of("s3://bucket/table/file");
        RecordingFileSystem delegate = new RecordingFileSystem(Metrics.EMPTY);
        ViewFsFileSystem fileSystem = new ViewFsFileSystem(
                _ -> Optional.of(new ResolvedLocation(Location.of("viewfs://cluster/data"), targetFile)),
                delegate,
                new RecordingFileSystem(Metrics.EMPTY));

        for (IOException cause : List.of(
                new FileNotFoundException("missing: " + targetFile),
                new FileAlreadyExistsException(targetFile.toString()),
                new AccessDeniedException(targetFile.toString()),
                new EOFException("eof: " + targetFile),
                new InterruptedIOException("interrupted"),
                new FileMayHaveAlreadyExistedException("ambiguous", new RuntimeException("boom")),
                new TrinoFileSystemException("fatal"))) {
            delegate.deleteFailure = cause;
            assertThatThrownBy(() -> fileSystem.deleteFile(file))
                    .isExactlyInstanceOf(cause.getClass())
                    .hasMessageContaining(file.toString())
                    .hasCause(cause);
        }

        InterruptedIOException interrupted = new InterruptedIOException("partial");
        interrupted.bytesTransferred = 42;
        delegate.deleteFailure = interrupted;
        assertThatThrownBy(() -> fileSystem.deleteFile(file))
                .isExactlyInstanceOf(InterruptedIOException.class)
                .hasMessageContaining(file.toString())
                .extracting(e -> ((InterruptedIOException) e).bytesTransferred)
                .isEqualTo(42);
    }

    private static List<Location> listFiles(TrinoFileSystem fileSystem, Location location)
            throws IOException
    {
        return listFileEntries(fileSystem, location).stream()
                .map(FileEntry::location)
                .toList();
    }

    private static List<Location> listFilesStartingFrom(TrinoFileSystem fileSystem, Location location, String startingFrom)
            throws IOException
    {
        List<Location> results = new ArrayList<>();
        FileIterator iterator = fileSystem.listFilesStartingFrom(location, startingFrom);
        while (iterator.hasNext()) {
            results.add(iterator.next().location());
        }
        return results;
    }

    private static List<FileEntry> listFileEntries(TrinoFileSystem fileSystem, Location location)
            throws IOException
    {
        List<FileEntry> results = new ArrayList<>();
        FileIterator iterator = fileSystem.listFiles(location);
        while (iterator.hasNext()) {
            results.add(iterator.next());
        }
        return results;
    }

    private static Optional<Entry<Location, Location>> resolve(Location location)
    {
        String value = location.toString();
        if (value.equals("viewfs://cluster/data") || value.startsWith("viewfs://cluster/data/")) {
            String rest = value.substring("viewfs://cluster/data".length());
            return Optional.of(Map.entry(
                    Location.of("viewfs://cluster/data"),
                    Location.of("local:///target" + (rest.isEmpty() ? "/" : rest))));
        }
        if (value.equals("viewfs://cluster/other_mount") || value.startsWith("viewfs://cluster/other_mount/")) {
            String rest = value.substring("viewfs://cluster/other_mount".length());
            return Optional.of(Map.entry(
                    Location.of("viewfs://cluster/other_mount"),
                    Location.of("local:///other" + (rest.isEmpty() ? "/" : rest))));
        }
        if (value.startsWith("viewfs://root/")) {
            return Optional.of(Map.entry(
                    Location.of("viewfs://root/"),
                    Location.of("local:///target/" + value.substring("viewfs://root/".length()))));
        }
        if (value.startsWith("viewfs://cluster/hdfs/")) {
            return Optional.of(Map.entry(
                    Location.of("viewfs://cluster/hdfs"),
                    Location.of("hdfs://namenode:9000/" + value.substring("viewfs://cluster/hdfs/".length()))));
        }
        return Optional.empty();
    }

    private static final class RecordingFileSystem
            implements TrinoFileSystem
    {
        private final Metrics metrics;
        private String lastCall;
        private List<FileEntry> listedEntries = List.of();
        private Set<Location> listedDirectories = ImmutableSet.of();
        private IOException deleteFailure;

        private RecordingFileSystem(Metrics metrics)
        {
            this.metrics = metrics;
        }

        @Override
        public TrinoInputFile newInputFile(Location location)
        {
            lastCall = "newInputFile:" + location;
            return stubInputFile(location);
        }

        @Override
        public TrinoInputFile newInputFile(Location location, long length)
        {
            lastCall = "newInputFile:" + location + ":" + length;
            return stubInputFile(location);
        }

        @Override
        public TrinoInputFile newInputFile(Location location, long length, Instant lastModified)
        {
            lastCall = "newInputFile:" + location + ":" + length + ":" + lastModified;
            return stubInputFile(location);
        }

        @Override
        public TrinoOutputFile newOutputFile(Location location)
        {
            lastCall = "newOutputFile:" + location;
            return stubOutputFile(location);
        }

        @Override
        public TrinoInputFile newEncryptedInputFile(Location location, EncryptionKey key)
        {
            lastCall = "newEncryptedInputFile:" + location + ":" + key;
            return stubInputFile(location);
        }

        @Override
        public TrinoInputFile newEncryptedInputFile(Location location, long length, EncryptionKey key)
        {
            lastCall = "newEncryptedInputFile:" + location + ":" + length + ":" + key;
            return stubInputFile(location);
        }

        @Override
        public TrinoInputFile newEncryptedInputFile(Location location, long length, Instant lastModified, EncryptionKey key)
        {
            lastCall = "newEncryptedInputFile:" + location + ":" + length + ":" + lastModified + ":" + key;
            return stubInputFile(location);
        }

        @Override
        public TrinoOutputFile newEncryptedOutputFile(Location location, EncryptionKey key)
        {
            lastCall = "newEncryptedOutputFile:" + location + ":" + key;
            return stubOutputFile(location);
        }

        @Override
        public void deleteFile(Location location)
                throws IOException
        {
            lastCall = "deleteFile:" + location;
            if (deleteFailure != null) {
                throw deleteFailure;
            }
        }

        @Override
        public void deleteFiles(Collection<Location> locations)
        {
            lastCall = "deleteFiles:" + locations;
        }

        @Override
        public void deleteDirectory(Location location)
        {
            lastCall = "deleteDirectory:" + location;
        }

        @Override
        public void renameFile(Location source, Location target)
        {
            lastCall = "renameFile:" + source + "->" + target;
        }

        @Override
        public FileIterator listFiles(Location location)
        {
            var iterator = listedEntries.iterator();
            return new FileIterator()
            {
                @Override
                public boolean hasNext()
                {
                    return iterator.hasNext();
                }

                @Override
                public FileEntry next()
                {
                    return iterator.next();
                }
            };
        }

        @Override
        public Optional<Boolean> directoryExists(Location location)
        {
            return Optional.of(true);
        }

        @Override
        public void createDirectory(Location location)
        {
            lastCall = "createDirectory:" + location;
        }

        @Override
        public void renameDirectory(Location source, Location target)
        {
            lastCall = "renameDirectory:" + source + "->" + target;
        }

        @Override
        public Set<Location> listDirectories(Location location)
        {
            return listedDirectories;
        }

        @Override
        public Optional<Location> createTemporaryDirectory(Location targetPath, String temporaryPrefix, String relativePrefix)
        {
            return Optional.empty();
        }

        @Override
        public Optional<UriLocation> preSignedUri(Location location, Duration ttl)
        {
            lastCall = "preSignedUri:" + location + ":" + ttl;
            return Optional.of(new UriLocation(URI.create("https://example.test/signed"), Map.of()));
        }

        @Override
        public Optional<UriLocation> encryptedPreSignedUri(Location location, Duration ttl, EncryptionKey key)
        {
            lastCall = "encryptedPreSignedUri:" + location + ":" + ttl + ":" + key;
            return Optional.of(new UriLocation(URI.create("https://example.test/signed-encrypted"), Map.of()));
        }

        @Override
        public Metrics getMetrics()
        {
            return metrics;
        }

        private static TrinoInputFile stubInputFile(Location location)
        {
            return new TrinoInputFile()
            {
                @Override
                public TrinoInput newInput()
                {
                    throw new UnsupportedOperationException();
                }

                @Override
                public TrinoInputStream newStream()
                {
                    throw new UnsupportedOperationException();
                }

                @Override
                public long length()
                {
                    return 0;
                }

                @Override
                public Instant lastModified()
                {
                    return Instant.EPOCH;
                }

                @Override
                public boolean exists()
                {
                    return true;
                }

                @Override
                public Location location()
                {
                    return location;
                }
            };
        }

        private static TrinoOutputFile stubOutputFile(Location location)
        {
            return new TrinoOutputFile()
            {
                @Override
                public void createOrOverwrite(byte[] data)
                {
                    throw new UnsupportedOperationException();
                }

                @Override
                public void createExclusive(byte[] data)
                {
                    throw new UnsupportedOperationException();
                }

                @Override
                public TrinoOutputStream create(AggregatedMemoryContext memoryContext)
                {
                    throw new UnsupportedOperationException();
                }

                @Override
                public Location location()
                {
                    return location;
                }
            };
        }
    }

    private record TestMetric(long total)
            implements Count<TestMetric>
    {
        @Override
        public long getTotal()
        {
            return total;
        }

        @Override
        public TestMetric mergeWith(TestMetric other)
        {
            return new TestMetric(total + other.total);
        }
    }
}
