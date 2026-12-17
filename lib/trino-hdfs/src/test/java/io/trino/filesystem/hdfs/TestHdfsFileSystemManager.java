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
import io.trino.hdfs.ViewFsConfigurationInitializer;
import io.trino.spi.security.ConnectorIdentity;
import io.trino.testing.TestingConnectorContext;
import org.apache.hadoop.conf.Configuration;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Map;
import java.util.Set;
import java.util.UUID;

import static com.google.common.io.MoreFiles.deleteRecursively;
import static com.google.common.io.RecursiveDeleteOption.ALLOW_INSECURE;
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
    void testViewFsPropertiesExtractionWithVariableSubstitution()
            throws IOException
    {
        Path tempDir = Files.createTempDirectory("hdfs-viewfs-config");
        try {
            Path coreSite = tempDir.resolve("core-site.xml");
            Files.writeString(coreSite,
                    """
                    <?xml version="1.0"?>
                    <configuration>
                        <property><name>custom.bucket</name><value>my-bucket</value></property>
                        <property><name>fs.hdfs.impl</name><value>org.apache.hadoop.hdfs.ViewDistributedFileSystem</value></property>
                        <property><name>fs.viewfs.overload.scheme.target.hdfs.impl</name><value>org.apache.hadoop.hdfs.DistributedFileSystem</value></property>
                        <property><name>fs.viewfs.mounttable.cluster.link./data</name><value>s3a://${custom.bucket}/data</value></property>
                    </configuration>
                    """);

            HdfsFileSystemManager manager = new HdfsFileSystemManager(
                    ImmutableMap.of("hive.config.resources", coreSite.toString()),
                    "test",
                    new TestingConnectorContext());
            manager.configure();
            manager.create();

            Map<String, String> viewFsProperties = manager.getViewFsProperties();
            assertThat(viewFsProperties)
                    .containsEntry("fs.hdfs.impl", "org.apache.hadoop.hdfs.ViewDistributedFileSystem")
                    .containsEntry("fs.viewfs.overload.scheme.target.hdfs.impl", "org.apache.hadoop.hdfs.DistributedFileSystem")
                    .containsEntry("fs.viewfs.mounttable.cluster.link./data", "s3a://my-bucket/data")
                    .doesNotContainKey("custom.bucket");

            manager.setUnwrappedViewFsSchemes(Set.of("hdfs"));
            manager.stop();
        }
        finally {
            deleteRecursively(tempDir, ALLOW_INSECURE);
        }
    }

    @Test
    void testViewFsConfigurationInitializerUnwrapsOverloadedSchemes()
    {
        ViewFsConfigurationInitializer initializer = new ViewFsConfigurationInitializer();
        initializer.setUnwrappedSchemes(Set.of("hdfs", "custom"));

        Configuration config = new Configuration(false);
        config.set("fs.hdfs.impl", "org.apache.hadoop.hdfs.ViewDistributedFileSystem");
        config.set("fs.viewfs.overload.scheme.target.hdfs.impl", "org.apache.hadoop.hdfs.DistributedFileSystem");
        config.set("fs.custom.impl", "org.apache.hadoop.fs.viewfs.ViewFileSystemOverloadScheme");

        initializer.initializeConfiguration(config);

        assertThat(config.get("fs.hdfs.impl")).isEqualTo("org.apache.hadoop.hdfs.DistributedFileSystem");
        assertThat(config.get("fs.custom.impl")).isNull();
    }
}
