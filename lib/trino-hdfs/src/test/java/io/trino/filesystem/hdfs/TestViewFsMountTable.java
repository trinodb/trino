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
import com.google.common.collect.ImmutableSet;
import io.trino.filesystem.Location;
import io.trino.hdfs.HdfsConfig;
import io.trino.hdfs.HdfsConfigurationInitializer;
import io.trino.hdfs.authentication.HadoopAuthentication;
import io.trino.hdfs.authentication.SimpleHadoopAuthentication;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.fs.viewfs.ViewFileSystem;
import org.apache.hadoop.fs.viewfs.ViewFileSystemOverloadScheme;
import org.apache.hadoop.hdfs.DistributedFileSystem;
import org.apache.hadoop.hdfs.ViewDistributedFileSystem;
import org.apache.hadoop.security.UserGroupInformation;
import org.gaul.modernizer_maven_annotations.SuppressModernizer;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.net.URI;
import java.nio.file.Files;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;

final class TestViewFsMountTable
{
    private static final Map<String, String> VIEWFS_CONFIG = ImmutableMap.of(
            "fs.viewfs.mounttable.cluster.link./s3_data", "s3a://bucket/s3_data",
            "fs.viewfs.mounttable.cluster.link./bucket_root", "s3a://bucket/",
            "fs.viewfs.mounttable.cluster.link./bucket_no_slash", "s3a://bucket",
            "fs.viewfs.mounttable.cluster.link./nested/path", "gs://bucket/prefix/",
            "fs.viewfs.mounttable.cluster.link./encoded", "s3a://bucket/my%20data",
            "fs.viewfs.mounttable.cluster.linkFallback", "hdfs://namenode:9000/");

    @Test
    void testResolveViewFsScheme()
    {
        ViewFsMountTable mountTable = mountTable(VIEWFS_CONFIG);

        assertResolved(mountTable, "viewfs://cluster/s3_data", "viewfs://cluster/s3_data", "s3a://bucket/s3_data/");
        assertResolved(mountTable, "viewfs://cluster/s3_data/", "viewfs://cluster/s3_data", "s3a://bucket/s3_data/");
        assertResolved(mountTable, "viewfs://cluster/s3_data/table/file", "viewfs://cluster/s3_data", "s3a://bucket/s3_data/table/file");
        assertResolved(mountTable, "viewfs://cluster/s3_data/table/", "viewfs://cluster/s3_data", "s3a://bucket/s3_data/table/");
        assertResolved(mountTable, "viewfs://cluster/bucket_root", "viewfs://cluster/bucket_root", "s3a://bucket/");
        assertResolved(mountTable, "viewfs://cluster/bucket_root/file", "viewfs://cluster/bucket_root", "s3a://bucket/file");
        assertResolved(mountTable, "viewfs://cluster/bucket_no_slash", "viewfs://cluster/bucket_no_slash", "s3a://bucket/");
        assertResolved(mountTable, "viewfs://cluster/bucket_no_slash/file", "viewfs://cluster/bucket_no_slash", "s3a://bucket/file");
        assertResolved(mountTable, "viewfs://cluster/nested/path/file", "viewfs://cluster/nested/path", "gs://bucket/prefix/file");
        assertResolved(mountTable, "viewfs://cluster/encoded/file", "viewfs://cluster/encoded", "s3a://bucket/my data/file");

        // non-matching paths and mount table fallbacks stay on Hadoop
        assertNotResolved(mountTable, "viewfs://cluster/");
        assertNotResolved(mountTable, "viewfs://cluster/s3_data_other/file");
        assertNotResolved(mountTable, "viewfs://cluster/other/file");
        assertNotResolved(mountTable, "viewfs://cluster/nested/file");

        // non-canonical paths defer to Hadoop
        assertNotResolved(mountTable, "viewfs://cluster/s3_data//");
        assertNotResolved(mountTable, "viewfs://cluster/s3_data//file");
        assertNotResolved(mountTable, "viewfs://cluster/s3_data/a//b");
        assertNotResolved(mountTable, "viewfs://cluster/s3_data/./file");
        assertNotResolved(mountTable, "viewfs://cluster/s3_data/../other/file");

        // unknown cluster and non-ViewFS schemes defer to Hadoop without throwing
        assertNotResolved(mountTable, "viewfs://unknown/s3_data/file");
        assertNotResolved(mountTable, "viewfs://unknown/s3_data/file");
        assertNotResolved(mountTable, "hdfs://namenode:9000/s3_data/file");
        assertNotResolved(mountTable, "s3a://bucket/s3_data/file");
    }

    @Test
    void testNonCanonicalTargetsSkipped()
    {
        ViewFsMountTable mountTable = mountTable(ImmutableMap.of(
                "fs.viewfs.mounttable.cluster.link./dotdot", "s3a://bucket/a/../b",
                "fs.viewfs.mounttable.cluster.link./dot", "s3a://bucket/a/./b",
                "fs.viewfs.mounttable.cluster.link./double_slash", "s3a://bucket/a//b",
                "fs.viewfs.mounttable.cluster.link./valid", "s3a://bucket/valid"));

        assertNotResolved(mountTable, "viewfs://cluster/dotdot/file");
        assertNotResolved(mountTable, "viewfs://cluster/dot/file");
        assertNotResolved(mountTable, "viewfs://cluster/double_slash/file");
        assertResolved(mountTable, "viewfs://cluster/valid/file", "viewfs://cluster/valid", "s3a://bucket/valid/file");
    }

    @Test
    void testFailureCachingBackoff(@TempDir java.nio.file.Path directory)
    {
        AtomicInteger authCalls = new AtomicInteger();
        UserGroupInformation serviceUser = UserGroupInformation.createUserForTesting("trino-service", new String[] {"trino"});
        HadoopAuthentication trackingAuth = () -> {
            authCalls.incrementAndGet();
            return serviceUser;
        };

        // missing external mount table fails to load; subsequent calls hit the backoff cache
        ViewFsMountTable mountTable = mountTable(
                ImmutableMap.of(
                        "fs.hdfs.impl", ViewDistributedFileSystem.class.getName(),
                        "fs.viewfs.overload.scheme.target.hdfs.impl", DistributedFileSystem.class.getName(),
                        "fs.viewfs.mounttable.path", directory.resolve("missing").toUri().toString()),
                trackingAuth);

        assertNotResolved(mountTable, "hdfs://cluster:9000/data/file");
        assertNotResolved(mountTable, "hdfs://cluster:9000/data/file");
        assertThat(authCalls).hasValue(1);
    }

    @Test
    void testDefaultAuthority()
    {
        ViewFsMountTable mountTable = mountTable(ImmutableMap.<String, String>builder()
                .putAll(VIEWFS_CONFIG)
                .put("fs.defaultFS", "viewfs://cluster/")
                .buildOrThrow());

        assertResolved(mountTable, "viewfs:///s3_data/file", "viewfs:///s3_data", "s3a://bucket/s3_data/file");
        assertResolved(mountTable, "/s3_data/file", "/s3_data", "s3a://bucket/s3_data/file");
    }

    @Test
    void testOverloadScheme()
    {
        for (Class<?> fileSystem : List.of(ViewDistributedFileSystem.class, ViewFileSystemOverloadScheme.class)) {
            ViewFsMountTable mountTable = mountTable(ImmutableMap.of(
                    "fs.defaultFS", "hdfs://unreachable-nn:9000",
                    "fs.hdfs.impl", fileSystem.getName(),
                    "fs.viewfs.overload.scheme.target.hdfs.impl", DistributedFileSystem.class.getName(),
                    "fs.viewfs.mounttable.unreachable-nn.link./tmp/viewfs/s3_data", "s3a://bucket/s3_data",
                    "fs.viewfs.mounttable.unreachable-nn.linkFallback", "hdfs://unreachable-nn:9000/"));

            assertResolved(mountTable, "hdfs://unreachable-nn:9000/tmp/viewfs/s3_data/table/file", "hdfs://unreachable-nn:9000/tmp/viewfs/s3_data", "s3a://bucket/s3_data/table/file");
            assertResolved(mountTable, "hdfs://unreachable-nn/tmp/viewfs/s3_data/table/file", "hdfs://unreachable-nn/tmp/viewfs/s3_data", "s3a://bucket/s3_data/table/file");
            assertResolved(mountTable, "hdfs:///tmp/viewfs/s3_data/table/file", "hdfs:///tmp/viewfs/s3_data", "s3a://bucket/s3_data/table/file");
            assertResolved(mountTable, "/tmp/viewfs/s3_data/table/file", "/tmp/viewfs/s3_data", "s3a://bucket/s3_data/table/file");
            assertNotResolved(mountTable, "hdfs://unreachable-nn:9000/user/hive/file");

            // no mount table for the authority
            assertNotResolved(mountTable, "hdfs://other-nn:9000/tmp/viewfs/s3_data/file");
        }

        // underscore authority (URI.getHost() is null, URI.getPort() == -1) still matches
        ViewFsMountTable underscoreTable = mountTable(ImmutableMap.of(
                "fs.hdfs.impl", ViewDistributedFileSystem.class.getName(),
                "fs.viewfs.overload.scheme.target.hdfs.impl", DistributedFileSystem.class.getName(),
                "fs.viewfs.mounttable.my_cluster.link./data", "s3a://bucket/data"));
        assertResolved(underscoreTable, "hdfs://my_cluster/data/file", "hdfs://my_cluster/data", "s3a://bucket/data/file");
    }

    @Test
    void testExternalMountTableFile(@TempDir java.nio.file.Path directory)
            throws IOException
    {
        java.nio.file.Path mountTableFile = directory.resolve("mount-table.1.xml");
        Files.writeString(
                mountTableFile,
                """
                <configuration>
                    <property>
                        <name>fs.viewfs.mounttable.cluster.link./ext_s3</name>
                        <value>s3a://bucket/ext</value>
                    </property>
                </configuration>
                """);

        AtomicInteger authCalls = new AtomicInteger();
        UserGroupInformation serviceUser = UserGroupInformation.createUserForTesting("trino-service", new String[] {"trino"});
        HadoopAuthentication trackingAuth = () -> {
            authCalls.incrementAndGet();
            return serviceUser;
        };

        ViewFsMountTable inlineTable = mountTable(VIEWFS_CONFIG, trackingAuth);
        assertResolved(inlineTable, "viewfs://cluster/s3_data/file", "viewfs://cluster/s3_data", "s3a://bucket/s3_data/file");
        assertThat(authCalls).hasValue(0);

        ViewFsMountTable mountTable = mountTable(
                ImmutableMap.of(
                        "fs.hdfs.impl", ViewDistributedFileSystem.class.getName(),
                        "fs.viewfs.overload.scheme.target.hdfs.impl", DistributedFileSystem.class.getName(),
                        "fs.viewfs.mounttable.path", directory.toUri().toString()),
                trackingAuth);

        assertResolved(mountTable, "hdfs://cluster:9000/ext_s3/table/file", "hdfs://cluster:9000/ext_s3", "s3a://bucket/ext/table/file");
        assertThat(authCalls).hasValue(1);
    }

    @Test
    void testNestedLinks()
    {
        ViewFsMountTable mountTable = mountTable(ImmutableMap.of(
                "fs.viewfs.mounttable.cluster.link./data", "s3a://bucket/data",
                "fs.viewfs.mounttable.cluster.link./data/nested/table", "gs://bucket/table",
                "fs.viewfs.mounttable.cluster.link./other", "s3a://bucket/other"));

        // nested links defer to Hadoop; unrelated links still resolve
        assertNotResolved(mountTable, "viewfs://cluster/data/nested/file");
        assertNotResolved(mountTable, "viewfs://cluster/data/file");
        assertNotResolved(mountTable, "viewfs://cluster/data/nested/table/file");
        assertResolved(mountTable, "viewfs://cluster/other/file", "viewfs://cluster/other", "s3a://bucket/other/file");
    }

    @Test
    void testLinkMergeSlash()
    {
        ViewFsMountTable mountTable = mountTable(ImmutableMap.of("fs.viewfs.mounttable.cluster.linkMergeSlash", "s3a://bucket/"));

        assertResolved(mountTable, "viewfs://cluster/", "viewfs://cluster/", "s3a://bucket/");
        assertResolved(mountTable, "viewfs://cluster/data/file", "viewfs://cluster/", "s3a://bucket/data/file");
        assertNotResolved(mountTable, "viewfs://cluster//");
        assertNotResolved(mountTable, "viewfs://cluster//file");
    }

    @Test
    void testMultiTargetLinksSkipped()
    {
        ViewFsMountTable mountTable = mountTable(ImmutableMap.of(
                "fs.viewfs.mounttable.merged.linkMerge./merged", "s3a://bucket1/a,s3a://bucket2/b",
                "fs.viewfs.mounttable.nfly.linkNfly.minReplication=2./nfly", "s3a://bucket1/a,s3a://bucket2/b",
                "fs.viewfs.mounttable.cluster.link./single", "s3a://bucket/single"));

        assertNotResolved(mountTable, "viewfs://merged/merged/file");
        assertNotResolved(mountTable, "viewfs://nfly/nfly/file");
        assertResolved(mountTable, "viewfs://cluster/single/file", "viewfs://cluster/single", "s3a://bucket/single/file");
    }

    @Test
    void testRegexLinkIsolatedPerTable()
    {
        ViewFsMountTable mountTable = mountTable(ImmutableMap.<String, String>builder()
                .putAll(VIEWFS_CONFIG)
                .put("fs.viewfs.mounttable.cluster.linkRegex.^/s3_data/(?<table>\\w+)", "hdfs://namenode:9000/${table}")
                .put("fs.viewfs.mounttable.other.link./s3_data", "s3a://bucket/other_s3")
                .buildOrThrow());

        assertNotResolved(mountTable, "viewfs://cluster/s3_data/table/file");
        assertResolved(mountTable, "viewfs://other/s3_data/table/file", "viewfs://other/s3_data", "s3a://bucket/other_s3/table/file");
    }

    @Test
    @SuppressModernizer // the file system is created here and not shared, so it must be closed
    void testMatchesHadoop(@TempDir java.nio.file.Path directory)
            throws IOException
    {
        Map<String, String> config = ImmutableMap.of(
                "fs.viewfs.mounttable.cluster.link./data", directory.resolve("data").toUri().toString(),
                "fs.viewfs.mounttable.cluster.link./other/data", directory.resolve("other").toUri().toString());
        Files.createDirectories(directory.resolve("data/a/b"));
        Files.createDirectories(directory.resolve("other/c"));
        ViewFsMountTable mountTable = mountTable(config);

        Configuration configuration = new Configuration(false);
        config.forEach(configuration::set);
        try (ViewFileSystem viewFileSystem = new ViewFileSystem()) {
            viewFileSystem.initialize(URI.create("viewfs://cluster/"), configuration);
            for (String path : List.of("data", "data/a", "data/a/b/", "other/data", "other/data/c")) {
                Path expected = viewFileSystem.resolvePath(new Path("viewfs://cluster/" + path));
                Location actual = mountTable.resolve(Location.of("viewfs://cluster/" + path)).orElseThrow().getValue();
                assertThat(new Path(actual.toString()).toUri().getPath()).isEqualTo(expected.toUri().getPath());
            }
        }
    }

    private static void assertResolved(ViewFsMountTable mountTable, String location, String expectedMountRoot, String expectedTarget)
    {
        assertThat(mountTable.resolve(Location.of(location)))
                .isEqualTo(Optional.of(Map.entry(Location.of(expectedMountRoot), Location.of(expectedTarget))));
    }

    private static void assertNotResolved(ViewFsMountTable mountTable, String location)
    {
        assertThat(mountTable.resolve(Location.of(location))).isEmpty();
    }

    private static ViewFsMountTable mountTable(Map<String, String> properties)
    {
        return mountTable(properties, new SimpleHadoopAuthentication());
    }

    private static ViewFsMountTable mountTable(Map<String, String> properties, HadoopAuthentication hadoopAuthentication)
    {
        return new ViewFsMountTable(
                hadoopAuthentication,
                new HdfsConfigurationInitializer(
                        new HdfsConfig(),
                        ImmutableSet.of(config -> properties.forEach(config::set))));
    }
}
