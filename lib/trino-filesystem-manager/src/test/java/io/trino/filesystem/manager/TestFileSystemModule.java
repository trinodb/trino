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

import com.google.common.collect.ImmutableMap;
import io.opentelemetry.api.OpenTelemetry;
import io.trino.filesystem.FileIterator;
import io.trino.filesystem.Location;
import io.trino.filesystem.TrinoFileSystem;
import io.trino.filesystem.TrinoFileSystemFactory;
import io.trino.filesystem.TrinoInputFile;
import io.trino.filesystem.TrinoInputStream;
import io.trino.filesystem.TrinoOutputFile;
import io.trino.filesystem.local.LocalFileSystemFactory;
import io.trino.filesystem.memory.MemoryFileSystemFactory;
import io.trino.spi.TrinoException;
import io.trino.spi.security.ConnectorIdentity;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.file.Path;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;

import static io.trino.spi.StandardErrorCode.NOT_SUPPORTED;
import static java.nio.charset.StandardCharsets.UTF_8;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class TestFileSystemModule
{
    @Test
    void testUnsupportedLocationScheme()
    {
        LocalFileSystemFactory factory = new LocalFileSystemFactory(Path.of("/"));
        TrinoFileSystem fileSystem = FileSystemModule.createFileSystemFactory(
                        new FileSystemConfig(),
                        Optional.empty(),
                        ImmutableMap.of("s3", factory, "gs", factory),
                        Optional.empty(),
                        Optional.empty(),
                        OpenTelemetry.noop().getTracer("test"))
                .create(ConnectorIdentity.ofUser("test"));

        assertThatThrownBy(() -> fileSystem.newInputFile(Location.of("dbfs:/warehouse/table/_delta_log/_last_checkpoint")))
                .isInstanceOfSatisfying(TrinoException.class, e -> assertThat(e.getErrorCode()).isEqualTo(NOT_SUPPORTED.toErrorCode()))
                .hasMessage("Unsupported file system scheme dbfs for location: dbfs:/warehouse/table/_delta_log/_last_checkpoint. Supported schemes: [s3, gs]");
    }

    @Test
    void testViewFsRouting(@TempDir Path directory)
            throws IOException
    {
        MemoryFileSystemFactory memoryFactory = new MemoryFileSystemFactory();
        memoryFactory.create(ConnectorIdentity.ofUser("test"))
                .newOutputFile(Location.of("memory:///bucket/file.txt"))
                .createOrOverwrite("from-native".getBytes(UTF_8));

        List<Location> hdfsLocations = new ArrayList<>();
        TrinoFileSystemFactory hdfsFactory = _ -> new RecordingHdfsFileSystem(hdfsLocations);
        LocalFileSystemFactory localFactory = new LocalFileSystemFactory(directory);
        Map<String, TrinoFileSystemFactory> factories = ImmutableMap.of(
                "memory", memoryFactory,
                "local", localFactory,
                "file", localFactory);
        TrinoFileSystemFactory wrappedHdfsFactory = FileSystemModule.wrapWithViewFs(
                hdfsFactory,
                location -> {
                    String value = location.toString();
                    if (value.startsWith("viewfs://cluster/native/")) {
                        return Optional.of(Map.entry(
                                Location.of("viewfs://cluster/native"),
                                Location.of("memory:///bucket/" + value.substring("viewfs://cluster/native/".length()))));
                    }
                    if (value.startsWith("viewfs://cluster/file_link/")) {
                        return Optional.of(Map.entry(
                                Location.of("viewfs://cluster/file_link"),
                                Location.of("file:///tmp/" + value.substring("viewfs://cluster/file_link/".length()))));
                    }
                    if (value.startsWith("viewfs://cluster/unconfigured/")) {
                        return Optional.of(Map.entry(
                                Location.of("viewfs://cluster/unconfigured"),
                                Location.of("s3a://bucket/" + value.substring("viewfs://cluster/unconfigured/".length()))));
                    }
                    return Optional.empty();
                },
                factories);

        TrinoFileSystem fileSystem = FileSystemModule.createFileSystemFactory(
                        new FileSystemConfig(),
                        factories,
                        Optional.of(wrappedHdfsFactory),
                        Optional.empty(),
                        Optional.empty(),
                        OpenTelemetry.noop().getTracer("test"))
                .create(ConnectorIdentity.ofUser("test"));

        // mount link to enabled native scheme routes through ViewFsFileSystem
        Location mounted = Location.of("viewfs://cluster/native/file.txt");
        assertThat(fileSystem.newInputFile(mounted).location()).isEqualTo(mounted);
        try (TrinoInputStream input = fileSystem.newInputFile(mounted).newStream()) {
            assertThat(new String(input.readAllBytes(), UTF_8)).isEqualTo("from-native");
        }
        assertThat(hdfsLocations).isEmpty();

        // non-mounted path routes to HDFS factory
        Location hdfsPath = Location.of("viewfs://cluster/hdfs_file.txt");
        assertThat(fileSystem.directoryExists(hdfsPath)).contains(false);

        // file:// mount link stays on HDFS even when local/file native factory is enabled
        Location fileLinkPath = Location.of("viewfs://cluster/file_link/data.txt");
        assertThat(fileSystem.directoryExists(fileLinkPath)).contains(false);

        // mount link targeting a scheme not in factories falls back to HDFS factory
        Location unconfiguredSchemePath = Location.of("viewfs://cluster/unconfigured/file.txt");
        assertThat(fileSystem.directoryExists(unconfiguredSchemePath)).contains(false);

        assertThat(hdfsLocations).containsExactly(hdfsPath, fileLinkPath, unconfiguredSchemePath);
    }

    private record RecordingHdfsFileSystem(List<Location> locations)
            implements TrinoFileSystem
    {
        @Override
        public TrinoInputFile newInputFile(Location location)
        {
            throw new UnsupportedOperationException();
        }

        @Override
        public TrinoInputFile newInputFile(Location location, long length)
        {
            throw new UnsupportedOperationException();
        }

        @Override
        public TrinoInputFile newInputFile(Location location, long length, Instant lastModified)
        {
            throw new UnsupportedOperationException();
        }

        @Override
        public TrinoOutputFile newOutputFile(Location location)
        {
            throw new UnsupportedOperationException();
        }

        @Override
        public void deleteFile(Location location)
        {
            throw new UnsupportedOperationException();
        }

        @Override
        public void deleteFiles(Collection<Location> locations)
        {
            throw new UnsupportedOperationException();
        }

        @Override
        public void deleteDirectory(Location location)
        {
            throw new UnsupportedOperationException();
        }

        @Override
        public void renameFile(Location source, Location target)
        {
            throw new UnsupportedOperationException();
        }

        @Override
        public FileIterator listFiles(Location location)
        {
            throw new UnsupportedOperationException();
        }

        @Override
        public Optional<Boolean> directoryExists(Location location)
        {
            locations.add(location);
            return Optional.of(false);
        }

        @Override
        public void createDirectory(Location location)
        {
            throw new UnsupportedOperationException();
        }

        @Override
        public void renameDirectory(Location source, Location target)
        {
            throw new UnsupportedOperationException();
        }

        @Override
        public Set<Location> listDirectories(Location location)
        {
            throw new UnsupportedOperationException();
        }

        @Override
        public Optional<Location> createTemporaryDirectory(Location targetPath, String temporaryPrefix, String relativePrefix)
        {
            throw new UnsupportedOperationException();
        }
    }
}
