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
package io.trino.filesystem.hdfs;

import com.google.common.collect.ImmutableMap;
import io.trino.filesystem.Location;
import io.trino.filesystem.TrinoFileSystem;
import io.trino.filesystem.TrinoFileSystemFactory;
import io.trino.filesystem.TrinoInputStream;
import io.trino.filesystem.memory.MemoryFileSystemFactory;
import io.trino.spi.security.ConnectorIdentity;
import io.trino.testing.TestingConnectorContext;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.parallel.ResourceLock;

import java.io.IOException;
import java.util.UUID;

import static java.nio.charset.StandardCharsets.UTF_8;
import static org.assertj.core.api.Assertions.assertThat;

// Registers native file systems for the class loader, see TestTrinoFileSystemHadoopAdapter
@ResourceLock("native-file-system-registry")
class TestHdfsFileSystemManager
{
    @Test
    void testManager()
            throws IOException
    {
        HdfsFileSystemManager manager = new HdfsFileSystemManager(
                ImmutableMap.<String, String>builder()
                        .put("unused-property", "ignored")
                        .put("hive.dfs.verify-checksum", "false")
                        .put("hive.s3.region", "us-west-1")
                        .buildOrThrow(),
                "test",
                new TestingConnectorContext());

        assertThat(manager.configure().keySet()).containsExactly("hive.dfs.verify-checksum");

        TrinoFileSystemFactory factory = manager.create(ImmutableMap.of());
        TrinoFileSystem fileSystem = factory.create(ConnectorIdentity.ofUser("test"));

        Location location = Location.of("/tmp/" + UUID.randomUUID());
        assertThat(fileSystem.newInputFile(location).exists()).isFalse();

        manager.stop();
    }

    @Test
    void testNativeFileSystems()
            throws IOException
    {
        MemoryFileSystemFactory memoryFactory = new MemoryFileSystemFactory();
        TrinoFileSystem memory = memoryFactory.create(ConnectorIdentity.ofUser("test"));
        memory.newOutputFile(Location.of("memory:///data/file.txt")).createOrOverwrite("content".getBytes(UTF_8));

        HdfsFileSystemManager manager = new HdfsFileSystemManager(ImmutableMap.of(), "test", new TestingConnectorContext());
        manager.configure();
        TrinoFileSystem fileSystem = manager.create(ImmutableMap.of("memory", memoryFactory)).create(ConnectorIdentity.ofUser("test"));
        try {
            // The HDFS file system serves the location with the native file system passed to the manager
            try (TrinoInputStream input = fileSystem.newInputFile(Location.of("memory:///data/file.txt")).newStream()) {
                assertThat(new String(input.readAllBytes(), UTF_8)).isEqualTo("content");
            }
        }
        finally {
            manager.stop();
        }
    }
}
