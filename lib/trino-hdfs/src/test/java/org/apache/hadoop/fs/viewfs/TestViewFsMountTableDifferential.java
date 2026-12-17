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
package org.apache.hadoop.fs.viewfs;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import io.trino.filesystem.Location;
import io.trino.filesystem.viewfs.ViewFsConfiguration;
import io.trino.filesystem.viewfs.ViewFsConfiguration.MountTableEntry;
import io.trino.filesystem.viewfs.ViewFsConfiguration.ParseResult;
import io.trino.filesystem.viewfs.ViewFsMountTable;
import io.trino.filesystem.viewfs.ViewFsMountTable.InternalDirectory;
import io.trino.filesystem.viewfs.ViewFsMountTable.NotInMountPoint;
import io.trino.filesystem.viewfs.ViewFsMountTable.ResolveResult;
import io.trino.filesystem.viewfs.ViewFsMountTable.ResolvedLink;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.Path;
import org.junit.jupiter.api.Test;

import java.io.FileNotFoundException;
import java.io.IOException;
import java.net.URI;
import java.net.URISyntaxException;
import java.util.List;
import java.util.Map;
import java.util.function.Function;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Differential test comparing Trino's native {@link ViewFsMountTable#resolve(String)}
 * directly against Hadoop's {@link InodeTree#resolve(String, boolean)}.
 */
final class TestViewFsMountTableDifferential
{
    private static final String CLUSTER = "cluster";
    private static final URI VIEWFS_URI = URI.create("viewfs://" + CLUSTER + "/");

    @Test
    void testBasicAndFallbackParity()
            throws Exception
    {
        Map<String, String> props = ImmutableMap.of(
                "fs.viewfs.mounttable.cluster.link./tmp/viewfs/s3_data", "s3a://bucket/s3_data",
                "fs.viewfs.mounttable.cluster.link./warehouse/iceberg", "gs://gcs-bucket/iceberg",
                "fs.viewfs.mounttable.cluster.link./encoded", "s3a://bucket/data%20set",
                "fs.viewfs.mounttable.cluster.linkFallback", "hdfs://nn:9000/");

        List<String> paths = ImmutableList.of(
                "/",
                "/tmp",
                "/tmp/viewfs",
                "/tmp/viewfs/s3_data",
                "/tmp/viewfs/s3_data/table/file.parquet",
                "/tmp/viewfs//s3_data/table/file.parquet",
                "/tmp/viewfs/s3_data_other/file.txt",
                "/tmp/other/file.txt",
                "/warehouse",
                "/warehouse/iceberg",
                "/warehouse/iceberg/db/t/0001.parquet",
                "/encoded",
                "/encoded/file.parquet",
                "/unmapped/path/file.csv");

        assertParity(props, paths);
    }

    @Test
    void testNoFallbackUnmountedParity()
            throws Exception
    {
        Map<String, String> props = ImmutableMap.of(
                "fs.viewfs.mounttable.cluster.link./a/b", "s3a://bucket/ab");

        List<String> paths = ImmutableList.of(
                "/",
                "/a",
                "/a/b",
                "/a/b/file.txt",
                "/a/c",
                "/a/c/file.txt",
                "/missing",
                "/missing/file.txt");

        assertParity(props, paths);
    }

    @Test
    void testNestedMountsParity()
            throws Exception
    {
        Map<String, String> props = ImmutableMap.of(
                "fs.viewfs.mounttable.cluster.link./a", "hdfs://nn:9000/a",
                "fs.viewfs.mounttable.cluster.link./a/c", "s3a://bucket/c",
                "fs.viewfs.mounttable.cluster.link./a/c/e", "gs://gcs-bucket/e",
                "fs.viewfs.mounttable.cluster.linkFallback", "hdfs://nn:9000/fallback");

        List<String> paths = ImmutableList.of(
                "/",
                "/a",
                "/a/file.txt",
                "/a/other/file.txt",
                "/a/c",
                "/a//c",
                "/a/c/file.txt",
                "/a/c_sibling/file.txt",
                "/a/c/d/file.txt",
                "/a/c/e",
                "/a/c/e/file.txt",
                "/outside/file.txt");

        assertParity(props, paths);
    }

    @Test
    void testIntermediateDirectoryBetweenNestedMounts()
            throws Exception
    {
        // With /a -> hdfs://nn:9000/a and /a/b/c -> s3a://bucket/c, Hadoop resolves /a/b to hdfs://nn:9000/a/b
        // (and /a/b/c to s3a://bucket/c). Note that Hadoop 3.4.3 InodeTree.resolve has a bug on /a/b/file.txt
        // where it passes loop index i instead of lastDirLinkIndex + 1 and drops "b"; Trino intentionally
        // preserves "b" so /a/b/file.txt resolves to hdfs://nn:9000/a/b/file.txt.
        Map<String, String> props = ImmutableMap.of(
                "fs.viewfs.mounttable.cluster.link./a", "hdfs://nn:9000/a",
                "fs.viewfs.mounttable.cluster.link./a/b/c", "s3a://bucket/c",
                "fs.viewfs.mounttable.cluster.linkFallback", "hdfs://nn:9000/fallback");

        assertParity(props, ImmutableList.of(
                "/",
                "/a",
                "/a/file.txt",
                "/a/b",
                "/a/b/c",
                "/a/b//c",
                "/a/b/c/file.txt",
                "/outside/file.txt"));

        // Explicitly pin Trino's intended resolution for /a/b/file.txt (where Hadoop 3.4.3 drops "b")
        ViewFsConfiguration trinoConfig = ((ParseResult.Supported) ViewFsConfiguration.parse(props)).configuration();
        ViewFsMountTable trinoTable = ((MountTableEntry.Valid) trinoConfig.match(Location.of(VIEWFS_URI.toString()))
                .orElseThrow()
                .entry()
                .orElseThrow())
                .mountTable();
        assertThat(((ResolvedLink) trinoTable.resolve("/a/b/file.txt")).targetLocation())
                .isEqualTo(Location.of("hdfs://nn:9000/a/b/file.txt"));
    }

    @Test
    void testLinkMergeSlashAndRegexPrecedenceParity()
            throws Exception
    {
        Map<String, String> mergeSlashProps = ImmutableMap.of(
                "fs.viewfs.mounttable.cluster.linkMergeSlash", "s3a://bucket/root",
                "fs.viewfs.mounttable.cluster.linkRegex.^/user/(\\w+)", "s3a://users/$1");

        List<String> mergeSlashPaths = ImmutableList.of(
                "/",
                "/user",
                "/user/alice",
                "/user/alice/data.parquet",
                "/other/file.txt");

        assertParity(mergeSlashProps, mergeSlashPaths);
    }

    @Test
    void testRegexMountLinksParity()
            throws Exception
    {
        Map<String, String> props = ImmutableMap.<String, String>builder()
                .put("fs.viewfs.mounttable.cluster.linkRegex.^/tenant/(?<tenant>\\w+)", "s3a://bucket-${tenant}/data")
                .put("fs.viewfs.mounttable.cluster.linkRegex.^/user/(\\w+)", "s3a://users/$1")
                .put("fs.viewfs.mounttable.cluster.linkRegex./seg/(\\w+)", "s3a://seg/$1")
                // Overlapping patterns intentionally inserted in reverse lexicographic order
                .put("fs.viewfs.mounttable.cluster.linkRegex.^/overlap/(\\w+)/sub", "s3a://more-specific/$1")
                .put("fs.viewfs.mounttable.cluster.linkRegex.^/overlap/(\\w+)", "s3a://less-specific/$1")
                .put("fs.viewfs.mounttable.cluster.link./static", "gs://static-bucket/root")
                .put("fs.viewfs.mounttable.cluster.linkFallback", "hdfs://nn:9000/")
                .buildOrThrow();

        List<String> paths = ImmutableList.of(
                "/",
                "/tenant/acme",
                "/tenant/acme/table/f.csv",
                "/user/bob/file.parquet",
                "/user//bob/file.parquet",
                "/seg/first/seg/second/file.txt",
                "/overlap/foo/sub/file.txt",
                "/static",
                "/static/file.txt",
                "/fallback/dir/file.txt");

        assertParity(props, paths);
    }

    private static void assertParity(Map<String, String> properties, List<String> paths)
            throws Exception
    {
        Configuration hadoopConfig = new Configuration(false);
        properties.forEach(hadoopConfig::set);
        UriInodeTree hadoopTree = new UriInodeTree(hadoopConfig, CLUSTER, VIEWFS_URI);

        ParseResult parsed = ViewFsConfiguration.parse(properties);
        assertThat(parsed).isInstanceOf(ParseResult.Supported.class);
        ViewFsConfiguration trinoConfig = ((ParseResult.Supported) parsed).configuration();
        ViewFsMountTable trinoTable = ((MountTableEntry.Valid) trinoConfig.match(Location.of(VIEWFS_URI.toString()))
                .orElseThrow()
                .entry()
                .orElseThrow())
                .mountTable();

        for (String path : paths) {
            ResolveResult trinoResult = trinoTable.resolve(path);
            // Hadoop ViewFileSystem normalizes Path instances before calling InodeTree.resolve
            String hadoopPath = new Path(path).toUri().getPath();
            InodeTree.ResolveResult<URI> hadoopResult;
            try {
                hadoopResult = hadoopTree.resolve(hadoopPath, true);
            }
            catch (FileNotFoundException e) {
                assertThat(trinoResult)
                        .as("Path %s threw FileNotFoundException in Hadoop", path)
                        .isInstanceOf(NotInMountPoint.class);
                continue;
            }

            if (hadoopResult.isInternalDir()) {
                // Hadoop InodeTree returns ResultKind.INTERNAL_DIR for "/" even on linkMergeSlash,
                // carrying the root target URI in targetFileSystem.
                if (!hadoopTree.isRootInternalDir()) {
                    assertThat(trinoResult)
                            .as("Path %s on linkMergeSlash root", path)
                            .isInstanceOf(ResolvedLink.class);
                    Location expected = combineHadoopTarget(hadoopResult.targetFileSystem, new Path("/"));
                    assertThat(((ResolvedLink) trinoResult).targetLocation())
                            .as("Target for %s", path)
                            .isEqualTo(expected);
                }
                else {
                    assertThat(trinoResult)
                            .as("Path %s should resolve to InternalDirectory", path)
                            .isInstanceOf(InternalDirectory.class);
                }
            }
            else {
                assertThat(trinoResult)
                        .as("Path %s should resolve to ResolvedLink", path)
                        .isInstanceOf(ResolvedLink.class);
                Location expected = combineHadoopTarget(hadoopResult.targetFileSystem, hadoopResult.remainingPath);
                assertThat(((ResolvedLink) trinoResult).targetLocation())
                        .as("Target for %s", path)
                        .isEqualTo(expected);
            }
        }
    }

    private static Location combineHadoopTarget(URI targetFs, Path remainingPath)
    {
        // Compute expected target independently using Hadoop's URI.getPath() + Path semantics
        String basePath = targetFs.getPath();
        if (basePath == null || basePath.isEmpty()) {
            basePath = "/";
        }
        String remainder = remainingPath.toUri().getPath();
        while (remainder.startsWith("/")) {
            remainder = remainder.substring(1);
        }
        String fullPath;
        if (remainder.isEmpty()) {
            fullPath = basePath;
        }
        else if (basePath.endsWith("/")) {
            fullPath = basePath + remainder;
        }
        else {
            fullPath = basePath + "/" + remainder;
        }
        String authority = targetFs.getAuthority();
        if (authority != null) {
            return Location.of(targetFs.getScheme() + "://" + authority + fullPath);
        }
        return Location.of(targetFs.getScheme() + "://" + fullPath);
    }

    private static final class UriInodeTree
            extends InodeTree<URI>
    {
        private UriInodeTree(Configuration config, String viewName, URI uri)
                throws URISyntaxException, IOException
        {
            super(config, viewName, uri, false);
        }

        @Override
        protected Function<URI, URI> initAndGetTargetFs()
        {
            return Function.identity();
        }

        @Override
        protected URI getTargetFileSystem(INodeDir<URI> dir)
        {
            return null;
        }

        @Override
        protected URI getTargetFileSystem(String settings, URI[] mergeFsURIList)
        {
            throw new UnsupportedOperationException();
        }
    }
}
