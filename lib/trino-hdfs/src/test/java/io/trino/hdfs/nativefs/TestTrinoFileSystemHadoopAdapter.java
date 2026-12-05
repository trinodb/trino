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
package io.trino.hdfs.nativefs;

import com.google.common.collect.ImmutableSet;
import io.trino.filesystem.ForwardingTrinoFileSystem;
import io.trino.filesystem.Location;
import io.trino.filesystem.TrinoFileSystem;
import io.trino.filesystem.TrinoFileSystemFactory;
import io.trino.filesystem.TrinoInput;
import io.trino.filesystem.TrinoInputFile;
import io.trino.filesystem.TrinoInputStream;
import io.trino.filesystem.TrinoOutputFile;
import io.trino.filesystem.TrinoOutputStream;
import io.trino.filesystem.memory.MemoryFileSystemFactory;
import io.trino.memory.context.AggregatedMemoryContext;
import io.trino.spi.security.ConnectorIdentity;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.FSDataInputStream;
import org.apache.hadoop.fs.FSDataOutputStream;
import org.apache.hadoop.fs.FileAlreadyExistsException;
import org.apache.hadoop.fs.FileStatus;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.LocatedFileStatus;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.fs.RemoteIterator;
import org.apache.hadoop.security.UserGroupInformation;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.parallel.ResourceLock;

import java.io.EOFException;
import java.io.FileNotFoundException;
import java.io.IOException;
import java.net.URI;
import java.security.PrivilegedExceptionAction;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CopyOnWriteArrayList;

import static io.trino.filesystem.Locations.areDirectoryLocationsEquivalent;
import static java.nio.charset.StandardCharsets.UTF_8;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

// The native file systems are registered for the class loader, so tests registering them must not run concurrently
@ResourceLock("native-file-system-registry")
final class TestTrinoFileSystemHadoopAdapter
{
    private TrinoFileSystem nativeFileSystem;
    private Configuration configuration;
    private FileSystem fileSystem;

    @BeforeEach
    void setUp()
            throws IOException
    {
        MemoryFileSystemFactory factory = new MemoryFileSystemFactory();
        nativeFileSystem = factory.create(ConnectorIdentity.ofUser("test"));
        NativeFileSystemRegistry.register(Map.of("memory", factory));

        configuration = new Configuration(false);
        new NativeFileSystemConfigurationInitializer().initializeConfiguration(configuration);

        fileSystem = new TrinoFileSystemHadoopAdapter();
        fileSystem.initialize(URI.create("memory:///"), configuration);
    }

    @Test
    void testConfigurationInitializer()
    {
        assertThat(configuration.get("fs.memory.impl")).isEqualTo(TrinoFileSystemHadoopAdapter.class.getName());
        // Only schemes with a registered native file system are overridden
        assertThat(configuration.get("fs.unregistered.impl")).isNull();
    }

    @Test
    void testConfigurationInitializerKeepsConfiguredFileSystem()
    {
        Configuration config = new Configuration(false);
        // A Hadoop file system the user provided is kept
        config.set("fs.memory.impl", "org.apache.hadoop.fs.RawLocalFileSystem");
        new NativeFileSystemConfigurationInitializer().initializeConfiguration(config);
        assertThat(config.get("fs.memory.impl")).isEqualTo("org.apache.hadoop.fs.RawLocalFileSystem");

        // A Hadoop file system that is not available, such as the S3A default, is replaced
        config.set("fs.memory.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem");
        new NativeFileSystemConfigurationInitializer().initializeConfiguration(config);
        assertThat(config.get("fs.memory.impl")).isEqualTo(TrinoFileSystemHadoopAdapter.class.getName());
    }

    @Test
    void testInitializeWithUnregisteredScheme()
    {
        assertThatThrownBy(() -> new TrinoFileSystemHadoopAdapter().initialize(URI.create("unregistered://bucket/"), configuration))
                .isInstanceOf(IOException.class)
                .hasMessageContaining("No native file system registered for scheme: unregistered");
    }

    @Test
    void testNativeFileSystemIdentity()
            throws Exception
    {
        // The native file system is created for the short name of the Hadoop user, without groups or extra credentials,
        // so S3 security mapping is evaluated for the Hadoop user
        MemoryFileSystemFactory memory = new MemoryFileSystemFactory();
        List<ConnectorIdentity> identities = new CopyOnWriteArrayList<>();
        TrinoFileSystemFactory recordingFactory = identity -> {
            identities.add(identity);
            return memory.create(identity);
        };
        UserGroupInformation user = UserGroupInformation.createUserForTesting("alice", new String[] {"admins"});
        user.doAs((PrivilegedExceptionAction<FileSystem>) () -> adapter(URI.create("memory:///"), recordingFactory));

        assertThat(identities).singleElement().satisfies(identity -> {
            assertThat(identity.getUser()).isEqualTo("alice");
            assertThat(identity.getGroups()).isEmpty();
            assertThat(identity.getExtraCredentials()).isEmpty();
        });
    }

    @Test
    void testOpen()
            throws IOException
    {
        writeNative("memory:///data/file.txt", "hello world");

        try (FSDataInputStream input = fileSystem.open(new Path("memory:///data/file.txt"))) {
            assertThat(new String(input.readAllBytes(), UTF_8)).isEqualTo("hello world");
        }
        try (FSDataInputStream input = fileSystem.open(new Path("memory:///data/file.txt"))) {
            input.seek(6);
            assertThat(input.getPos()).isEqualTo(6);
            assertThat(new String(input.readAllBytes(), UTF_8)).isEqualTo("world");
            // positioned reads do not move the stream position
            byte[] buffer = new byte[5];
            input.readFully(0, buffer);
            assertThat(new String(buffer, UTF_8)).isEqualTo("hello");
            assertThat(input.getPos()).isEqualTo(11);
        }
    }

    @Test
    void testOpenMissingFile()
    {
        assertThatThrownBy(() -> {
            try (FSDataInputStream input = fileSystem.open(new Path("memory:///data/missing.txt"))) {
                input.read();
            }
        }).isInstanceOf(FileNotFoundException.class);
    }

    @Test
    void testGetFileStatus()
            throws IOException
    {
        writeNative("memory:///data/file.txt", "hello");

        FileStatus file = fileSystem.getFileStatus(new Path("memory:///data/file.txt"));
        assertThat(file.isFile()).isTrue();
        assertThat(file.getLen()).isEqualTo(5);
        assertThat(file.getPath().getName()).isEqualTo("file.txt");

        FileStatus directory = fileSystem.getFileStatus(new Path("memory:///data"));
        assertThat(directory.isDirectory()).isTrue();

        assertThat(fileSystem.getFileStatus(new Path("memory:///")).isDirectory()).isTrue();

        assertThatThrownBy(() -> fileSystem.getFileStatus(new Path("memory:///missing")))
                .isInstanceOf(FileNotFoundException.class);
    }

    @Test
    void testListStatus()
            throws IOException
    {
        writeNative("memory:///data/a.txt", "a");
        writeNative("memory:///data/b.txt", "bb");
        writeNative("memory:///data/sub/c.txt", "ccc");

        // direct children only: files and subdirectories, but not files in subdirectories
        FileStatus[] statuses = fileSystem.listStatus(new Path("memory:///data"));
        assertThat(Arrays.stream(statuses).filter(FileStatus::isFile).map(status -> status.getPath().getName()))
                .containsExactlyInAnyOrder("a.txt", "b.txt");
        assertThat(Arrays.stream(statuses).filter(FileStatus::isDirectory).map(status -> status.getPath().getName()))
                .containsExactly("sub");

        // listing a file returns the file itself
        assertThat(fileSystem.listStatus(new Path("memory:///data/b.txt")))
                .singleElement()
                .satisfies(status -> assertThat(status.getLen()).isEqualTo(2));

        // Object stores cannot distinguish a missing directory from an empty one, such as a "dir/" marker
        assertThat(fileSystem.listStatus(new Path("memory:///missing"))).isEmpty();
    }

    @Test
    void testDirectoryMarker()
            throws IOException
    {
        // Object stores keep an empty directory as a "dir/" marker object, which native file systems do not report
        // as a file nor as an existing directory, but list as a directory of the parent. The memory file system
        // cannot store marker objects, so add the marker to the listing of the parent.
        MemoryFileSystemFactory memory = new MemoryFileSystemFactory();
        TrinoFileSystemFactory markerFactory = identity -> new ForwardingTrinoFileSystem(memory.create(identity))
        {
            @Override
            public Set<Location> listDirectories(Location location)
                    throws IOException
            {
                if (areDirectoryLocationsEquivalent(location, Location.of("memory:///data"))) {
                    return ImmutableSet.of(Location.of("memory:///data/empty/"));
                }
                return super.listDirectories(location);
            }
        };
        FileSystem markerFileSystem = adapter(URI.create("memory:///"), markerFactory);

        assertThat(markerFileSystem.getFileStatus(new Path("memory:///data/empty")).isDirectory()).isTrue();
        assertThat(markerFileSystem.listStatus(new Path("memory:///data/empty"))).isEmpty();
        assertThatThrownBy(() -> markerFileSystem.getFileStatus(new Path("memory:///data/missing")))
                .isInstanceOf(FileNotFoundException.class);
    }

    @Test
    void testEscapedCharacters()
            throws IOException
    {
        // Hive escapes partition values, for example ':' as %3A, and the location must not be escaped again.
        // Locations with an authority, such as s3a://bucket/, are formatted differently by Hadoop, so record
        // the locations the native file system receives for an s3a:// location.
        MemoryFileSystemFactory memory = new MemoryFileSystemFactory();
        TrinoFileSystem nativeMemory = memory.create(ConnectorIdentity.ofUser("test"));
        List<String> locations = new CopyOnWriteArrayList<>();
        TrinoFileSystemFactory recordingFactory = _ -> new ForwardingTrinoFileSystem(nativeMemory)
        {
            @Override
            public TrinoInputFile newInputFile(Location location)
            {
                locations.add(location.toString());
                return super.newInputFile(Location.of("memory:///" + location.path()));
            }
        };
        nativeMemory.newOutputFile(Location.of("memory:///t/ts=2020-01-01 10%3A00%3A00/file.txt")).createOrOverwrite("content".getBytes(UTF_8));

        FileSystem s3aFileSystem = adapter(URI.create("s3a://bucket/"), recordingFactory);

        try (FSDataInputStream input = s3aFileSystem.open(new Path("s3a://bucket/t/ts=2020-01-01 10%3A00%3A00/file.txt"))) {
            assertThat(new String(input.readAllBytes(), UTF_8)).isEqualTo("content");
        }
        assertThat(locations).containsOnly("s3a://bucket/t/ts=2020-01-01 10%3A00%3A00/file.txt");
    }

    @Test
    void testPositionedRead()
            throws IOException
    {
        writeNative("memory:///data/file.txt", "hello world");
        // Record the calls into the native input file, its input and its stream
        List<String> calls = new CopyOnWriteArrayList<>();
        TrinoFileSystemFactory recordingFactory = _ -> new ForwardingTrinoFileSystem(nativeFileSystem)
        {
            @Override
            public TrinoInputFile newInputFile(Location location)
            {
                return new RecordingInputFile(super.newInputFile(location), calls);
            }
        };
        FileSystem recordingFileSystem = adapter(URI.create("memory:///"), recordingFactory);

        try (FSDataInputStream input = recordingFileSystem.open(new Path("memory:///data/file.txt"))) {
            calls.clear();
            byte[] buffer = new byte[5];
            assertThat(input.read(6, buffer, 0, 5)).isEqualTo(5);
            assertThat(new String(buffer, UTF_8)).isEqualTo("world");
            input.readFully(0, buffer);
            assertThat(new String(buffer, UTF_8)).isEqualTo("hello");

            // Positioned reads are served by the input with a read of the exact range, and do not seek the stream
            assertThat(calls).containsExactly(
                    "TrinoInputFile.length",
                    "TrinoInputFile.newInput",
                    "TrinoInput.readFully(6, 5)",
                    "TrinoInput.readFully(0, 5)");

            // reads at most the remaining bytes, and -1 at the end of the file
            byte[] tail = new byte[10];
            assertThat(input.read(9, tail, 0, 10)).isEqualTo(2);
            assertThat(new String(tail, 0, 2, UTF_8)).isEqualTo("ld");
            assertThat(input.read(11, tail, 0, 10)).isEqualTo(-1);
            // zero-length reads return 0, also at the end of the file, and do not reach the native file system
            int callCount = calls.size();
            assertThat(input.read(11, tail, 0, 0)).isEqualTo(0);
            input.readFully(11, tail, 0, 0);
            assertThat(calls).hasSize(callCount);
            assertThatThrownBy(() -> input.readFully(9, new byte[10]))
                    .isInstanceOf(EOFException.class);

            // positioned reads do not move the stream position
            assertThat(input.getPos()).isEqualTo(0);
            assertThat(new String(input.readAllBytes(), UTF_8)).isEqualTo("hello world");
        }
        assertThat(calls).doesNotContain("TrinoInputStream.seek");
    }

    @Test
    void testListFilesRecursive()
            throws IOException
    {
        writeNative("memory:///data/a.txt", "a");
        writeNative("memory:///data/sub/c.txt", "ccc");

        assertThat(listFiles(fileSystem, new Path("memory:///data")))
                .containsExactlyInAnyOrder("a.txt", "c.txt");
    }

    @Test
    void testCreate()
            throws IOException
    {
        Path path = new Path("memory:///data/created.txt");
        try (FSDataOutputStream output = fileSystem.create(path, false)) {
            output.write("first".getBytes(UTF_8));
        }
        assertThat(readNative("memory:///data/created.txt")).isEqualTo("first");

        assertThatThrownBy(() -> fileSystem.create(path, false))
                .isInstanceOf(FileAlreadyExistsException.class)
                .hasMessageContaining("File already exists");

        try (FSDataOutputStream output = fileSystem.create(path, true)) {
            output.write("second".getBytes(UTF_8));
            // The existing file is replaced only when the new file is complete
            assertThat(readNative("memory:///data/created.txt")).isEqualTo("first");
        }
        assertThat(readNative("memory:///data/created.txt")).isEqualTo("second");

        // overwrite also creates a missing file
        try (FSDataOutputStream output = fileSystem.create(new Path("memory:///data/overwritten.txt"), true)) {
            output.write("third".getBytes(UTF_8));
        }
        assertThat(readNative("memory:///data/overwritten.txt")).isEqualTo("third");
    }

    @Test
    void testCreateOverwriteAfterClose()
            throws IOException
    {
        FSDataOutputStream output = fileSystem.create(new Path("memory:///data/closed.txt"), true);
        output.write("content".getBytes(UTF_8));
        output.close();
        // A repeated close has no effect, and writes after close are rejected
        output.close();
        assertThatThrownBy(() -> output.write('x'))
                .isInstanceOf(IOException.class)
                .hasMessageContaining("Stream is closed");
        assertThat(readNative("memory:///data/closed.txt")).isEqualTo("content");
    }

    @Test
    void testCreateOverwriteFailure()
            throws IOException
    {
        // The native file system fails to write the file
        MemoryFileSystemFactory memory = new MemoryFileSystemFactory();
        TrinoFileSystem delegate = memory.create(ConnectorIdentity.ofUser("test"));
        delegate.newOutputFile(Location.of("memory:///data/file.txt")).createOrOverwrite("first".getBytes(UTF_8));
        TrinoFileSystemFactory failingFactory = _ -> new ForwardingTrinoFileSystem(delegate)
        {
            @Override
            public TrinoOutputFile newOutputFile(Location location)
            {
                TrinoOutputFile outputFile = super.newOutputFile(location);
                return new TrinoOutputFile()
                {
                    @Override
                    public TrinoOutputStream create(AggregatedMemoryContext memoryContext)
                            throws IOException
                    {
                        return outputFile.create(memoryContext);
                    }

                    @Override
                    public void createOrOverwrite(byte[] data)
                            throws IOException
                    {
                        throw new IOException("upload failed");
                    }

                    @Override
                    public Location location()
                    {
                        return outputFile.location();
                    }
                };
            }
        };
        FileSystem failingFileSystem = adapter(URI.create("memory:///"), failingFactory);

        FSDataOutputStream output = failingFileSystem.create(new Path("memory:///data/file.txt"), true);
        output.write("second".getBytes(UTF_8));
        assertThatThrownBy(output::close)
                .isInstanceOf(IOException.class)
                .hasMessageContaining("upload failed");
        // A repeated close reports the failure, as the file was not written
        assertThatThrownBy(output::close)
                .isInstanceOf(IOException.class)
                .hasMessageContaining("Overwrite of memory:///data/file.txt failed")
                .hasRootCauseMessage("upload failed");
        // The existing file is kept
        try (var input = delegate.newInputFile(Location.of("memory:///data/file.txt")).newStream()) {
            assertThat(new String(input.readAllBytes(), UTF_8)).isEqualTo("first");
        }
    }

    @Test
    void testAppend()
    {
        assertThatThrownBy(() -> fileSystem.append(new Path("memory:///data/file.txt")))
                .isInstanceOf(IOException.class)
                .hasMessageContaining("Append is not supported");
    }

    @Test
    void testRename()
            throws IOException
    {
        writeNative("memory:///data/source.txt", "content");

        assertThat(fileSystem.rename(new Path("memory:///data/source.txt"), new Path("memory:///data/target.txt"))).isTrue();

        assertThat(nativeFileSystem.newInputFile(Location.of("memory:///data/source.txt")).exists()).isFalse();
        assertThat(readNative("memory:///data/target.txt")).isEqualTo("content");

        // Hadoop contract: renaming a missing path returns false
        assertThat(fileSystem.rename(new Path("memory:///data/missing.txt"), new Path("memory:///data/other.txt"))).isFalse();
    }

    @Test
    void testDelete()
            throws IOException
    {
        writeNative("memory:///data/a.txt", "a");
        writeNative("memory:///data/sub/b.txt", "b");

        assertThat(fileSystem.delete(new Path("memory:///data/a.txt"), false)).isTrue();
        assertThat(nativeFileSystem.newInputFile(Location.of("memory:///data/a.txt")).exists()).isFalse();

        assertThatThrownBy(() -> fileSystem.delete(new Path("memory:///data"), false))
                .isInstanceOf(IOException.class)
                .hasMessageContaining("Directory is not empty");

        assertThat(fileSystem.delete(new Path("memory:///data"), true)).isTrue();
        assertThat(nativeFileSystem.newInputFile(Location.of("memory:///data/sub/b.txt")).exists()).isFalse();

        // Hadoop contract: deleting a missing path returns false
        assertThat(fileSystem.delete(new Path("memory:///data"), true)).isFalse();
        assertThat(fileSystem.delete(new Path("memory:///missing.txt"), false)).isFalse();

        assertThatThrownBy(() -> fileSystem.delete(new Path("memory:///"), true))
                .isInstanceOf(IOException.class)
                .hasMessageContaining("Cannot delete the root of the file system");
    }

    @Test
    void testViewFsMountLink()
            throws IOException
    {
        // ViewFS resolves the mount link target by scheme, using fs.memory.impl set by the initializer
        writeNative("memory:///mounted/a.txt", "a");
        writeNative("memory:///mounted/sub/b.txt", "bb");

        Configuration viewFsConfiguration = new Configuration(configuration);
        viewFsConfiguration.set("fs.viewfs.impl", "org.apache.hadoop.fs.viewfs.ViewFileSystem");
        viewFsConfiguration.set("fs.viewfs.mounttable.cluster.link./data", "memory:///mounted");

        FileSystem viewFs = FileSystem.newInstance(URI.create("viewfs://cluster/"), viewFsConfiguration);
        Path data = new Path("viewfs://cluster/data");

        assertThat(Arrays.stream(viewFs.listStatus(data)).map(status -> status.getPath().getName()))
                .containsExactlyInAnyOrder("a.txt", "sub");
        assertThat(listFiles(viewFs, data)).containsExactlyInAnyOrder("a.txt", "b.txt");

        try (FSDataInputStream input = viewFs.open(new Path("viewfs://cluster/data/sub/b.txt"))) {
            assertThat(new String(input.readAllBytes(), UTF_8)).isEqualTo("bb");
        }
    }

    private static FileSystem adapter(URI uri, TrinoFileSystemFactory factory)
            throws IOException
    {
        NativeFileSystemRegistry.register(Map.of(uri.getScheme(), factory));
        Configuration configuration = new Configuration(false);
        new NativeFileSystemConfigurationInitializer().initializeConfiguration(configuration);
        FileSystem fileSystem = new TrinoFileSystemHadoopAdapter();
        fileSystem.initialize(uri, configuration);
        return fileSystem;
    }

    private static List<String> listFiles(FileSystem fileSystem, Path path)
            throws IOException
    {
        List<String> names = new ArrayList<>();
        RemoteIterator<LocatedFileStatus> files = fileSystem.listFiles(path, true);
        while (files.hasNext()) {
            names.add(files.next().getPath().getName());
        }
        return names;
    }

    private void writeNative(String location, String content)
            throws IOException
    {
        nativeFileSystem.newOutputFile(Location.of(location)).createOrOverwrite(content.getBytes(UTF_8));
    }

    private String readNative(String location)
            throws IOException
    {
        try (var input = nativeFileSystem.newInputFile(Location.of(location)).newStream()) {
            return new String(input.readAllBytes(), UTF_8);
        }
    }

    private static final class RecordingInputFile
            implements TrinoInputFile
    {
        private final TrinoInputFile delegate;
        private final List<String> calls;

        private RecordingInputFile(TrinoInputFile delegate, List<String> calls)
        {
            this.delegate = delegate;
            this.calls = calls;
        }

        @Override
        public TrinoInput newInput()
                throws IOException
        {
            calls.add("TrinoInputFile.newInput");
            return new RecordingInput(delegate.newInput(), calls);
        }

        @Override
        public TrinoInputStream newStream()
                throws IOException
        {
            calls.add("TrinoInputFile.newStream");
            return new RecordingInputStream(delegate.newStream(), calls);
        }

        @Override
        public long length()
                throws IOException
        {
            calls.add("TrinoInputFile.length");
            return delegate.length();
        }

        @Override
        public Instant lastModified()
                throws IOException
        {
            calls.add("TrinoInputFile.lastModified");
            return delegate.lastModified();
        }

        @Override
        public boolean exists()
                throws IOException
        {
            calls.add("TrinoInputFile.exists");
            return delegate.exists();
        }

        @Override
        public Location location()
        {
            return delegate.location();
        }
    }

    private static final class RecordingInput
            implements TrinoInput
    {
        private final TrinoInput delegate;
        private final List<String> calls;

        private RecordingInput(TrinoInput delegate, List<String> calls)
        {
            this.delegate = delegate;
            this.calls = calls;
        }

        @Override
        public void readFully(long position, byte[] buffer, int bufferOffset, int length)
                throws IOException
        {
            calls.add("TrinoInput.readFully(%s, %s)".formatted(position, length));
            delegate.readFully(position, buffer, bufferOffset, length);
        }

        @Override
        public int readTail(byte[] buffer, int bufferOffset, int maxLength)
                throws IOException
        {
            calls.add("TrinoInput.readTail");
            return delegate.readTail(buffer, bufferOffset, maxLength);
        }

        @Override
        public void close()
                throws IOException
        {
            delegate.close();
        }
    }

    private static final class RecordingInputStream
            extends TrinoInputStream
    {
        private final TrinoInputStream delegate;
        private final List<String> calls;

        private RecordingInputStream(TrinoInputStream delegate, List<String> calls)
        {
            this.delegate = delegate;
            this.calls = calls;
        }

        @Override
        public long getPosition()
                throws IOException
        {
            return delegate.getPosition();
        }

        @Override
        public void seek(long position)
                throws IOException
        {
            calls.add("TrinoInputStream.seek");
            delegate.seek(position);
        }

        @Override
        public int read()
                throws IOException
        {
            return delegate.read();
        }

        @Override
        public int read(byte[] buffer, int offset, int length)
                throws IOException
        {
            return delegate.read(buffer, offset, length);
        }

        @Override
        public void close()
                throws IOException
        {
            delegate.close();
        }
    }
}
