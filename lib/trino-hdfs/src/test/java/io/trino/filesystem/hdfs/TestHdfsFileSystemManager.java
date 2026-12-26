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
import io.trino.spi.security.ConnectorIdentity;
import io.trino.testing.TestingConnectorContext;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Map;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;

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

        TrinoFileSystemFactory factory = manager.create();
        TrinoFileSystem fileSystem = factory.create(ConnectorIdentity.ofUser("test"));

        Location location = Location.of("/tmp/" + UUID.randomUUID());
        assertThat(fileSystem.newInputFile(location).exists()).isFalse();

        manager.stop();
    }

    @Test
    void testViewFsResolver(@TempDir Path directory)
            throws IOException
    {
        Path coreSite = directory.resolve("core-site.xml");
        Files.writeString(
                coreSite,
                """
                <configuration>
                    <property>
                        <name>fs.viewfs.mounttable.cluster.link./data</name>
                        <value>s3a://bucket/data</value>
                    </property>
                </configuration>
                """);

        HdfsFileSystemManager manager = new HdfsFileSystemManager(
                ImmutableMap.of("hive.config.resources", coreSite.toString()),
                "test",
                new TestingConnectorContext());
        manager.create();
        try {
            assertThat(manager.viewFsResolver().apply(Location.of("viewfs://cluster/data/file")))
                    .contains(Map.entry(Location.of("viewfs://cluster/data"), Location.of("s3a://bucket/data/file")));
            assertThat(manager.viewFsResolver().apply(Location.of("viewfs://cluster/other/file"))).isEmpty();
        }
        finally {
            manager.stop();
        }
    }
}
