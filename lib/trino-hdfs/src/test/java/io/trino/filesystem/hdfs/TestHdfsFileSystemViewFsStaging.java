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

import com.google.common.collect.ImmutableSet;
import io.trino.filesystem.Location;
import io.trino.hdfs.DynamicHdfsConfiguration;
import io.trino.hdfs.HdfsConfig;
import io.trino.hdfs.HdfsConfigurationInitializer;
import io.trino.hdfs.HdfsContext;
import io.trino.hdfs.HdfsEnvironment;
import io.trino.hdfs.TrinoHdfsFileSystemStats;
import io.trino.hdfs.authentication.NoHdfsAuthentication;
import io.trino.spi.security.ConnectorIdentity;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.FileStatus;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.LocalFileSystem;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.fs.permission.FsPermission;
import org.apache.hadoop.fs.viewfs.ViewFileSystem;
import org.apache.hadoop.fs.viewfs.ViewFileSystem.MountPoint;
import org.apache.hadoop.hdfs.ViewDistributedFileSystem;
import org.apache.hadoop.hdfs.protocol.EncryptionZone;
import org.gaul.modernizer_maven_annotations.SuppressModernizer;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.net.URI;
import java.nio.file.Files;
import java.util.Map;
import java.util.Optional;

import static org.assertj.core.api.Assertions.assertThat;

final class TestHdfsFileSystemViewFsStaging
{
    @Test
    void testMountPointFor()
            throws IOException
    {
        MountPoint[] rootMount = mountPoints(Map.of("fs.viewfs.mounttable.cluster.linkMergeSlash", "hdfs://nn/root"));
        MountPoint[] nestedMounts = mountPoints(Map.of(
                "fs.viewfs.mounttable.cluster.link./data", "hdfs://nn/data",
                "fs.viewfs.mounttable.cluster.link./data/nested", "s3a://bucket/nested"));
        MountPoint[] outerOnly = mountPoints(Map.of("fs.viewfs.mounttable.cluster.link./data", "hdfs://nn/data"));

        assertThat(HdfsFileSystem.mountPointFor(null, new Path("/data/file"))).isEmpty();
        assertThat(HdfsFileSystem.mountPointFor(new MountPoint[0], new Path("/data/file"))).isEmpty();

        // selects the longest matching mount point rather than the first in array order
        assertThat(HdfsFileSystem.mountPointFor(nestedMounts, new Path("hdfs://nn:9000/data/nested/table")))
                .contains(new Path("/data/nested"));
        assertThat(HdfsFileSystem.mountPointFor(nestedMounts, new Path("hdfs://nn:9000/data/other")))
                .contains(new Path("/data"));
        assertThat(HdfsFileSystem.mountPointFor(rootMount, new Path("hdfs://nn:9000/data2/file")))
                .contains(new Path("/"));
        assertThat(HdfsFileSystem.mountPointFor(outerOnly, new Path("hdfs://nn:9000/data2/file")))
                .isEmpty();
    }

    @Test
    void testCreateTemporaryDirectoryOnViewDistributedFileSystem(@TempDir java.nio.file.Path tempDir)
            throws IOException
    {
        java.nio.file.Path backingRoot = Files.createDirectory(tempDir.resolve("backing"));
        java.nio.file.Path existingTable = Files.createDirectories(backingRoot.resolve("warehouse/existing_table"));

        HdfsConfigurationInitializer initializer = new HdfsConfigurationInitializer(
                new HdfsConfig(),
                ImmutableSet.of(config -> {
                    config.set("fs.viewdfs-test.impl", StubViewDistributedFileSystem.class.getName());
                    config.set("fs.viewdfs-test.impl.disable.cache", "true");
                    config.set("test.backing.root", backingRoot.toString());
                }));
        HdfsEnvironment environment = new HdfsEnvironment(
                new DynamicHdfsConfiguration(initializer, ImmutableSet.of()),
                new HdfsConfig(),
                new NoHdfsAuthentication());
        HdfsFileSystem fileSystem = new HdfsFileSystem(environment, new HdfsContext(ConnectorIdentity.ofUser("test")), new TrinoHdfsFileSystemStats());

        // Same mount (both on fallback): uses temporaryPrefix even when target does not exist yet
        Optional<Location> sameMount = fileSystem.createTemporaryDirectory(
                Location.of("viewdfs-test://cluster/warehouse/new_table"),
                "/tmp/staging",
                ".hive-staging");
        assertThat(sameMount).isPresent();
        assertThat(sameMount.orElseThrow().toString()).startsWith("viewdfs-test://cluster/tmp/staging/");
        assertThat(backingRoot.resolve("warehouse/new_table")).doesNotExist();

        // Cross-mount (staging is on s3_mount) with existing target: falls back to relative staging
        Optional<Location> crossMountExisting = fileSystem.createTemporaryDirectory(
                Location.of("viewdfs-test://cluster/warehouse/existing_table"),
                "/s3_mount/staging",
                ".hive-staging");
        assertThat(crossMountExisting).isPresent();
        assertThat(crossMountExisting.orElseThrow().toString()).startsWith("viewdfs-test://cluster/warehouse/existing_table/.hive-staging/");
        assertThat(existingTable.resolve(".hive-staging")).isDirectory();

        // Cross-mount with non-existent target: returns empty to avoid creating the table directory prematurely
        Optional<Location> crossMountMissing = fileSystem.createTemporaryDirectory(
                Location.of("viewdfs-test://cluster/warehouse/missing_table"),
                "/s3_mount/staging",
                ".hive-staging");
        assertThat(crossMountMissing).isEmpty();
        assertThat(backingRoot.resolve("warehouse/missing_table")).doesNotExist();
    }

    public static final class StubViewDistributedFileSystem
            extends ViewDistributedFileSystem
    {
        private URI uri;
        private java.nio.file.Path backingRoot;
        private LocalFileSystem local;

        @Override
        public void initialize(URI name, Configuration conf)
                throws IOException
        {
            setConf(conf);
            this.uri = URI.create(name.getScheme() + "://" + name.getAuthority());
            this.backingRoot = java.nio.file.Path.of(conf.get("test.backing.root"));
            this.local = FileSystem.getLocal(conf);
        }

        @Override
        public URI getUri()
        {
            return uri;
        }

        @Override
        public String getScheme()
        {
            return uri.getScheme();
        }

        @Override
        public MountPoint[] getMountPoints()
        {
            try {
                return mountPoints(Map.of("fs.viewfs.mounttable.cluster.link./s3_mount", "s3a://bucket/s3_mount"));
            }
            catch (IOException e) {
                throw new UncheckedIOException(e);
            }
        }

        @Override
        public EncryptionZone getEZForPath(Path path)
        {
            return null;
        }

        @Override
        public FileStatus getFileStatus(Path path)
                throws IOException
        {
            return local.getFileStatus(toLocal(path));
        }

        @Override
        public FileStatus[] listStatus(Path path)
                throws IOException
        {
            return local.listStatus(toLocal(path));
        }

        @Override
        public boolean exists(Path path)
                throws IOException
        {
            return local.exists(toLocal(path));
        }

        @Override
        public boolean mkdirs(Path path, FsPermission permission)
                throws IOException
        {
            return local.mkdirs(toLocal(path), permission);
        }

        @Override
        public void setPermission(Path path, FsPermission permission)
                throws IOException
        {
            local.setPermission(toLocal(path), permission);
        }

        private Path toLocal(Path path)
        {
            String relative = path.toUri().getPath();
            if (relative.startsWith("/")) {
                relative = relative.substring(1);
            }
            return new Path(backingRoot.resolve(relative).toUri());
        }
    }

    @SuppressModernizer // the file system is created here and not shared, so it must be closed
    private static MountPoint[] mountPoints(Map<String, String> properties)
            throws IOException
    {
        Configuration configuration = new Configuration(false);
        properties.forEach(configuration::set);
        try (ViewFileSystem viewFileSystem = new ViewFileSystem()) {
            viewFileSystem.initialize(URI.create("viewfs://cluster/"), configuration);
            return viewFileSystem.getMountPoints();
        }
    }
}
