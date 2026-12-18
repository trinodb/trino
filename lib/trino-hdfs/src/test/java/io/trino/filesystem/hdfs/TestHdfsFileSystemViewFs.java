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

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ImmutableSet;
import io.trino.filesystem.Location;
import io.trino.filesystem.TrinoFileSystem;
import io.trino.filesystem.memory.MemoryFileSystemFactory;
import io.trino.hdfs.DynamicHdfsConfiguration;
import io.trino.hdfs.HdfsConfig;
import io.trino.hdfs.HdfsConfigurationInitializer;
import io.trino.hdfs.HdfsEnvironment;
import io.trino.hdfs.TrinoHdfsFileSystemStats;
import io.trino.hdfs.authentication.NoHdfsAuthentication;
import io.trino.hdfs.nativefs.NativeFileSystemConfigurationInitializer;
import io.trino.hdfs.nativefs.NativeFileSystemRegistry;
import io.trino.spi.security.ConnectorIdentity;
import org.apache.hadoop.hdfs.ViewDistributedFileSystem;
import org.apache.hadoop.hdfs.protocol.EncryptionZone;
import org.apache.hadoop.security.AccessControlException;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.parallel.ResourceLock;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Map;
import java.util.Optional;

import static com.google.common.io.MoreFiles.deleteRecursively;
import static com.google.common.io.RecursiveDeleteOption.ALLOW_INSECURE;
import static io.trino.testing.TestingNames.randomNameSuffix;
import static java.util.stream.Collectors.joining;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

// Registers native file systems for the class loader, see TestTrinoFileSystemHadoopAdapter
@ResourceLock("native-file-system-registry")
final class TestHdfsFileSystemViewFs
{
    private Path tempDirectory;
    private String mountTable;

    @BeforeEach
    void setUp()
            throws IOException
    {
        NativeFileSystemRegistry.register(ImmutableMap.of("memory", new MemoryFileSystemFactory()));
        tempDirectory = Files.createTempDirectory("viewfs");
        // Hadoop caches file systems by scheme and authority, so use a new mount table in each test
        mountTable = "cluster" + randomNameSuffix();
    }

    @AfterEach
    void tearDown()
            throws IOException
    {
        deleteRecursively(tempDirectory, ALLOW_INSECURE);
    }

    @Test
    void testHierarchicalCheckForEachMountLink()
            throws IOException
    {
        // One ViewFS file system serves a mount link to a hierarchical file system, and one to object storage
        TrinoFileSystem fileSystem = fileSystem(ImmutableMap.of(
                "fs.viewfs.impl", "org.apache.hadoop.fs.viewfs.ViewFileSystem",
                "fs.viewfs.mounttable.%s.link./local".formatted(mountTable), localDirectory("local"),
                "fs.viewfs.mounttable.%s.link./memory".formatted(mountTable), "memory:///data"));

        // A hierarchical file system reports a missing directory as missing
        assertThat(fileSystem.directoryExists(Location.of("viewfs://%s/local/missing".formatted(mountTable)))).contains(false);
        // Object storage cannot tell, even though the same ViewFS file system already found a hierarchical mount link
        assertThat(fileSystem.directoryExists(Location.of("viewfs://%s/memory/missing".formatted(mountTable)))).isEmpty();
    }

    @Test
    void testHierarchicalCheckForNestedMountLinks()
            throws IOException
    {
        // The nested mount link to object storage serves the paths below it, and its parent mount link the other paths
        TrinoFileSystem fileSystem = fileSystem(ImmutableMap.of(
                "fs.viewfs.impl", "org.apache.hadoop.fs.viewfs.ViewFileSystem",
                "fs.viewfs.mounttable.nested.mount.point.supported", "true",
                "fs.viewfs.mounttable.%s.link./data".formatted(mountTable), localDirectory("data"),
                "fs.viewfs.mounttable.%s.link./data/memory".formatted(mountTable), "memory:///nested"));

        assertThat(fileSystem.directoryExists(Location.of("viewfs://%s/data/missing".formatted(mountTable)))).contains(false);
        assertThat(fileSystem.directoryExists(Location.of("viewfs://%s/data/memory/missing".formatted(mountTable)))).isEmpty();
    }

    @Test
    void testTemporaryDirectoryOnViewFsOverloadScheme()
            throws IOException
    {
        // hdfs:// overloaded with ViewFileSystemOverloadScheme, the form shown in the Hadoop documentation,
        // which reports the hdfs scheme also for mount links to object storage
        TrinoFileSystem fileSystem = fileSystem(ImmutableMap.of(
                "fs.hdfs.impl", "org.apache.hadoop.fs.viewfs.ViewFileSystemOverloadScheme",
                "fs.viewfs.overload.scheme.target.hdfs.impl", "org.apache.hadoop.hdfs.DistributedFileSystem",
                "fs.viewfs.mounttable.%s.link./local".formatted(mountTable), localDirectory("local"),
                "fs.viewfs.mounttable.%s.link./memory".formatted(mountTable), "memory:///data"));

        // Files cannot be renamed on object storage, so staging fails as with ViewDistributedFileSystem
        Location objectStorageTarget = Location.of("hdfs://%s/memory/table".formatted(mountTable));
        assertThatThrownBy(() -> fileSystem.createTemporaryDirectory(objectStorageTarget, "/tmp/staging", ".hive-staging"))
                .isInstanceOf(IOException.class)
                .hasMessageContaining("Temporary staging directory is not supported for hdfs://%s/memory/table".formatted(mountTable))
                .hasMessageContaining("Set hive.temporary-staging-directory-enabled=false");

        // A mount link to a hierarchical file system stages in a temporary directory under the target
        Location hierarchicalTarget = Location.of("hdfs://%s/local/table".formatted(mountTable));
        Optional<Location> temporaryDirectory = fileSystem.createTemporaryDirectory(hierarchicalTarget, "/tmp/staging", ".hive-staging");
        assertThat(temporaryDirectory).hasValueSatisfying(location -> {
            assertThat(location.toString()).startsWith(hierarchicalTarget.appendPath(".hive-staging/").toString());
            String relativePath = location.toString().substring("hdfs://%s/local/".formatted(mountTable).length());
            assertThat(tempDirectory.resolve("local").resolve(relativePath)).isDirectory();
        });
    }

    @Test
    void testHierarchicalCheckWithRegexMountLinks()
            throws IOException
    {
        // ViewFS does not list regex mount links, and resolves them before the other mount links
        TrinoFileSystem fileSystem = fileSystem(ImmutableMap.of(
                "fs.viewfs.impl", "org.apache.hadoop.fs.viewfs.ViewFileSystem",
                "fs.viewfs.mounttable.%s.linkFallback".formatted(mountTable), localDirectory("fallback"),
                "fs.viewfs.mounttable.%s.linkRegex.^/memory".formatted(mountTable), "memory:///data"));

        // The regex mount link to object storage does not decide for the fallback
        assertThat(fileSystem.directoryExists(Location.of("viewfs://%s/memory/missing".formatted(mountTable)))).isEmpty();
        assertThat(fileSystem.directoryExists(Location.of("viewfs://%s/missing".formatted(mountTable)))).contains(false);
        fileSystem.createDirectory(Location.of("viewfs://%s/created".formatted(mountTable)));
        assertThat(tempDirectory.resolve("fallback/created")).isDirectory();

        // nor the fallback for the regex mount link
        assertThat(fileSystem.directoryExists(Location.of("viewfs://%s/memory/missing".formatted(mountTable)))).isEmpty();
    }

    @Test
    void testTemporaryDirectoryWithoutReadAccessToStagingRoot()
            throws IOException
    {
        // The NameNode requires read access to an existing path to report its encryption zone, which creating the
        // temporary directory does not, for example in a shared sticky directory
        TrinoFileSystem fileSystem = fileSystem(ImmutableMap.of(
                "fs.hdfs.impl", UnreadableStagingRootFileSystem.class.getName(),
                "fs.viewfs.overload.scheme.target.hdfs.impl", "org.apache.hadoop.hdfs.DistributedFileSystem",
                "fs.viewfs.mounttable.%s.link./local".formatted(mountTable), localDirectory("local")));

        Location target = Location.of("hdfs://%s/local/table".formatted(mountTable));
        Optional<Location> temporaryDirectory = fileSystem.createTemporaryDirectory(target, "/local/" + UnreadableStagingRootFileSystem.STAGING_ROOT, ".hive-staging");
        assertThat(temporaryDirectory).hasValueSatisfying(location -> assertThat(location.toString())
                .startsWith("hdfs://%s/local/%s/".formatted(mountTable, UnreadableStagingRootFileSystem.STAGING_ROOT)));
        assertThat(tempDirectory.resolve("local").resolve(UnreadableStagingRootFileSystem.STAGING_ROOT)).isDirectory();
    }

    public static class UnreadableStagingRootFileSystem
            extends ViewDistributedFileSystem
    {
        static final String STAGING_ROOT = "staging";

        @Override
        public EncryptionZone getEZForPath(org.apache.hadoop.fs.Path path)
                throws IOException
        {
            if (path.getName().equals(STAGING_ROOT)) {
                throw new AccessControlException("Permission denied: user=test, access=READ, inode=" + path);
            }
            // Not in an encryption zone
            return null;
        }
    }

    private String localDirectory(String name)
            throws IOException
    {
        return Files.createDirectory(tempDirectory.resolve(name)).toUri().toString();
    }

    private TrinoFileSystem fileSystem(Map<String, String> coreSiteProperties)
            throws IOException
    {
        Path coreSite = tempDirectory.resolve("core-site.xml");
        Files.writeString(coreSite,
                """
                <?xml version="1.0"?>
                <configuration>
                %s
                </configuration>
                """.formatted(coreSiteProperties.entrySet().stream()
                        .map(property -> "    <property><name>%s</name><value>%s</value></property>".formatted(property.getKey(), property.getValue()))
                        .collect(joining("\n"))));

        HdfsConfig hdfsConfig = new HdfsConfig().setResourceConfigFiles(ImmutableList.of(coreSite.toString()));
        HdfsConfigurationInitializer initializer = new HdfsConfigurationInitializer(hdfsConfig, ImmutableSet.of(new NativeFileSystemConfigurationInitializer()));
        HdfsEnvironment environment = new HdfsEnvironment(new DynamicHdfsConfiguration(initializer, ImmutableSet.of()), hdfsConfig, new NoHdfsAuthentication());
        return new HdfsFileSystemFactory(environment, new TrinoHdfsFileSystemStats()).create(ConnectorIdentity.ofUser("test"));
    }
}
