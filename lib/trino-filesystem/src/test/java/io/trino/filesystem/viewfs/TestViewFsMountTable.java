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
package io.trino.filesystem.viewfs;

import com.google.common.collect.ImmutableMap;
import io.trino.filesystem.Location;
import io.trino.filesystem.viewfs.ViewFsConfiguration.MountTableEntry;
import io.trino.filesystem.viewfs.ViewFsConfiguration.MountTableMatch;
import io.trino.filesystem.viewfs.ViewFsConfiguration.ParseResult;
import io.trino.filesystem.viewfs.ViewFsMountTable.InternalDirectory;
import io.trino.filesystem.viewfs.ViewFsMountTable.LinkType;
import io.trino.filesystem.viewfs.ViewFsMountTable.NotInMountPoint;
import io.trino.filesystem.viewfs.ViewFsMountTable.ResolvedLink;
import org.junit.jupiter.api.Test;

import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

final class TestViewFsMountTable
{
    @Test
    void testEmptyConfigReturnsNone()
    {
        assertThat(ViewFsConfiguration.parse(ImmutableMap.of())).isInstanceOf(ParseResult.None.class);
        assertThat(ViewFsConfiguration.parse(ImmutableMap.of("fs.hdfs.impl", "org.apache.hadoop.hdfs.DistributedFileSystem")))
                .isInstanceOf(ParseResult.None.class);
    }

    @Test
    void testBasicMountLinksAndFallback()
    {
        ViewFsConfiguration config = parseSupported(ImmutableMap.of(
                "fs.hdfs.impl", ViewFsConfiguration.VIEWFS_DISTRIBUTED_CLASS,
                "fs.viewfs.mounttable.hadoop-master.link./tmp/viewfs/s3_data", "s3a://viewfs-bucket/s3_data",
                "fs.viewfs.mounttable.hadoop-master.linkFallback", "hdfs://hadoop-master:9000/",
                "fs.viewfs.mounttable.cluster.link./s3_data", "s3a://viewfs-bucket/s3_data"));

        assertThat(config.overloadedSchemes()).containsExactly("hdfs");

        // Overload scheme ignores port by default
        MountTableMatch hdfsS3 = config.match(Location.of("hdfs://hadoop-master:9000/tmp/viewfs/s3_data/t/data.csv")).orElseThrow();
        ResolvedLink resolved = (ResolvedLink) requireTable(hdfsS3).resolve(hdfsS3.effectiveLocation().path());
        assertThat(resolved.targetLocation()).isEqualTo(Location.of("s3a://viewfs-bucket/s3_data/t/data.csv"));
        assertThat(resolved.mountLink().type()).isEqualTo(LinkType.SINGLE);

        // Fallback link
        MountTableMatch hdfsFallback = config.match(Location.of("hdfs://hadoop-master:9000/warehouse/t")).orElseThrow();
        ResolvedLink fallbackResolved = (ResolvedLink) requireTable(hdfsFallback).resolve(hdfsFallback.effectiveLocation().path());
        assertThat(fallbackResolved.targetLocation()).isEqualTo(Location.of("hdfs://hadoop-master:9000/warehouse/t"));
        assertThat(fallbackResolved.mountLink().type()).isEqualTo(LinkType.FALLBACK);

        // Internal directory with fallback
        MountTableMatch internalMatch = config.match(Location.of("hdfs://hadoop-master:9000/tmp/viewfs")).orElseThrow();
        InternalDirectory internalDir = (InternalDirectory) requireTable(internalMatch).resolve(internalMatch.effectiveLocation().path());
        assertThat(internalDir.node().children()).containsOnlyKeys("s3_data");
        assertThat(internalDir.fallbackTarget()).contains(Location.of("hdfs://hadoop-master:9000/tmp/viewfs"));

        // Unmatched host on overload scheme passes through (auto-fallback)
        assertThat(config.match(Location.of("hdfs://other-cluster:9000/warehouse/t"))).isEmpty();

        // viewfs:// scheme
        MountTableMatch viewFsMatch = config.match(Location.of("viewfs://cluster/s3_data/table/f.csv")).orElseThrow();
        ResolvedLink viewFsResolved = (ResolvedLink) requireTable(viewFsMatch).resolve(viewFsMatch.effectiveLocation().path());
        assertThat(viewFsResolved.targetLocation()).isEqualTo(Location.of("s3a://viewfs-bucket/s3_data/table/f.csv"));

        // Unmounted path on viewfs:// without fallback
        assertThat(requireTable(viewFsMatch).resolve("missing/file.txt")).isInstanceOf(NotInMountPoint.class);

        // Native s3a:// passes through
        assertThat(config.match(Location.of("s3a://viewfs-bucket/s3_data/t"))).isEmpty();
    }

    @Test
    void testPortHandlingAndDefaultMountTable()
    {
        ViewFsConfiguration config = parseSupported(ImmutableMap.of(
                "fs.viewfs.mounttable.default.name.key", "main",
                "fs.viewfs.mounttable.main.link./a", "s3a://bucket/a",
                "fs.viewfs.mounttable.cluster:8020.link./b", "s3a://bucket/b"));

        // Empty authority uses default.name.key
        MountTableMatch emptyAuthority = config.match(Location.of("viewfs:///a/file.txt")).orElseThrow();
        assertThat(emptyAuthority.mountTableName()).isEqualTo("main");
        assertThat(emptyAuthority.entry()).isPresent();

        // viewfs:// retains port by default
        MountTableMatch withPort = config.match(Location.of("viewfs://cluster:8020/b/file.txt")).orElseThrow();
        assertThat(withPort.mountTableName()).isEqualTo("cluster:8020");
        assertThat(withPort.entry()).isPresent();

        // Explicit ignore.port=true strips port for viewfs://
        ViewFsConfiguration ignorePortConfig = parseSupported(ImmutableMap.of(
                "fs.viewfs.ignore.port.in.mount.table.name", "true",
                "fs.viewfs.mounttable.cluster.link./b", "s3a://bucket/b"));
        MountTableMatch strippedPort = ignorePortConfig.match(Location.of("viewfs://cluster:8020/b/file.txt")).orElseThrow();
        assertThat(strippedPort.mountTableName()).isEqualTo("cluster");
        assertThat(strippedPort.entry()).isPresent();

        // Explicit ignore.port=false keeps port on overload scheme
        ViewFsConfiguration keepPortOverload = parseSupported(ImmutableMap.of(
                "fs.hdfs.impl", ViewFsConfiguration.VIEWFS_OVERLOAD_SCHEME_CLASS,
                "fs.viewfs.ignore.port.in.mount.table.name", "false",
                "fs.viewfs.mounttable.nn:9000.link./data", "s3a://bucket/data"));
        assertThat(keepPortOverload.match(Location.of("hdfs://nn:9000/data/f"))).isPresent();
        assertThat(keepPortOverload.match(Location.of("hdfs://nn/data/f"))).isEmpty();
    }

    @Test
    void testAuthorityOnlyTargetsAndSpecialCharacters()
    {
        ViewFsConfiguration config = parseSupported(ImmutableMap.of(
                "fs.viewfs.mounttable.cluster.link./data/bucket", "s3a://my-bucket",
                "fs.viewfs.mounttable.cluster.linkFallback", "hdfs://nn:9000"));

        ViewFsMountTable table = tableFor(config, "cluster");
        ResolvedLink bucket = (ResolvedLink) table.resolve("data/bucket/t/ts=2020-01-01 10%3A00%3A00/file #1?.txt");
        assertThat(bucket.targetLocation()).isEqualTo(Location.of("s3a://my-bucket/t/ts=2020-01-01 10%3A00%3A00/file #1?.txt"));

        // Double slashes inside mount path are collapsed during lookup; double slashes in remainder (including right after link) are preserved
        ResolvedLink doubleSlashInMount = (ResolvedLink) table.resolve("data//bucket/f.txt");
        assertThat(doubleSlashInMount.targetLocation()).isEqualTo(Location.of("s3a://my-bucket/f.txt"));
        ResolvedLink doubleSlashAtBoundary = (ResolvedLink) table.resolve("data/bucket//f.txt");
        assertThat(doubleSlashAtBoundary.targetLocation()).isEqualTo(Location.of("s3a://my-bucket//f.txt"));
        ResolvedLink doubleSlashInRemainder = (ResolvedLink) table.resolve("data/bucket/a//b");
        assertThat(doubleSlashInRemainder.targetLocation()).isEqualTo(Location.of("s3a://my-bucket/a//b"));
        // Repeated trailing slashes preserved
        ResolvedLink trailingDoubleSlash = (ResolvedLink) table.resolve("data/bucket/dir//");
        assertThat(trailingDoubleSlash.targetLocation()).isEqualTo(Location.of("s3a://my-bucket/dir//"));

        // Percent-encoded target URI decoded like Hadoop ChRootedFileSystem while caller path stays literal
        ViewFsConfiguration encodedTarget = parseSupported(ImmutableMap.of(
                "fs.viewfs.mounttable.cluster.link./enc", "s3a://my-bucket/data%20set"));
        ResolvedLink encodedResolved = (ResolvedLink) tableFor(encodedTarget, "cluster").resolve("enc/ts=10%3A00/f.txt");
        assertThat(encodedResolved.targetLocation()).isEqualTo(Location.of("s3a://my-bucket/data set/ts=10%3A00/f.txt"));

        ResolvedLink fallback = (ResolvedLink) table.resolve("other/path");
        assertThat(fallback.targetLocation()).isEqualTo(Location.of("hdfs://nn:9000/other/path"));
    }

    @Test
    void testNestedMountPoints()
    {
        ViewFsConfiguration config = parseSupported(ImmutableMap.of(
                "fs.viewfs.mounttable.cluster.link./data", "hdfs://nn:9000/data",
                "fs.viewfs.mounttable.cluster.link./data/sub/s3", "s3a://bucket/s3"));

        ViewFsMountTable table = tableFor(config, "cluster");

        ResolvedLink outer = (ResolvedLink) table.resolve("data/file.txt");
        assertThat(outer.targetLocation()).isEqualTo(Location.of("hdfs://nn:9000/data/file.txt"));
        assertThat(outer.hasChildMounts()).isFalse();

        ResolvedLink outerRoot = (ResolvedLink) table.resolve("data");
        assertThat(outerRoot.targetLocation()).isEqualTo(Location.of("hdfs://nn:9000/data"));
        assertThat(outerRoot.hasChildMounts()).isTrue();

        // Plain directory between two nested mounts resolves to the parent link while preserving child mount awareness
        ResolvedLink intermediateDir = (ResolvedLink) table.resolve("data/sub");
        assertThat(intermediateDir.targetLocation()).isEqualTo(Location.of("hdfs://nn:9000/data/sub"));
        assertThat(intermediateDir.remainingPath()).isEqualTo("sub");
        assertThat(intermediateDir.hasChildMounts()).isTrue();
        assertThat(intermediateDir.matchedNode().orElseThrow().children()).containsOnlyKeys("s3");

        ResolvedLink inner = (ResolvedLink) table.resolve("data/sub/s3/file.txt");
        assertThat(inner.targetLocation()).isEqualTo(Location.of("s3a://bucket/s3/file.txt"));
        assertThat(inner.hasChildMounts()).isFalse();

        // Prefix segment boundary: /data/sub/s3_other stays on /data, NOT /data/sub/s3
        ResolvedLink sibling = (ResolvedLink) table.resolve("data/sub/s3_other/file.txt");
        assertThat(sibling.targetLocation()).isEqualTo(Location.of("hdfs://nn:9000/data/sub/s3_other/file.txt"));

        // Nested mounts recorded as table error when disabled
        ViewFsConfiguration disallowed = parseSupported(ImmutableMap.of(
                "fs.viewfs.mounttable.nested.mount.point.supported", "false",
                "fs.viewfs.mounttable.cluster.link./data", "hdfs://nn:9000/data",
                "fs.viewfs.mounttable.cluster.link./data/s3", "s3a://bucket/s3"));
        assertThat(disallowed.mountTableErrors())
                .containsKey("cluster")
                .extractingByKey("cluster")
                .asString()
                .contains("Nested mount point");
    }

    @Test
    void testLinkMergeSlashAndRegex()
    {
        ViewFsConfiguration mergeSlash = parseSupported(ImmutableMap.of(
                "fs.viewfs.mounttable.cluster.linkMergeSlash", "s3a://bucket/root"));
        ResolvedLink rootResolved = (ResolvedLink) tableFor(mergeSlash, "cluster").resolve("a/b.txt");
        assertThat(rootResolved.targetLocation()).isEqualTo(Location.of("s3a://bucket/root/a/b.txt"));
        assertThat(rootResolved.mountLink().type()).isEqualTo(LinkType.MERGE_SLASH);

        // linkMergeSlash takes precedence over regex links, matching Hadoop InodeTree
        ViewFsConfiguration mergeSlashWithRegex = parseSupported(ImmutableMap.of(
                "fs.viewfs.mounttable.cluster.linkMergeSlash", "s3a://bucket/root",
                "fs.viewfs.mounttable.cluster.linkRegex.^/a", "s3a://other/a"));
        ResolvedLink mergeSlashPrecedence = (ResolvedLink) tableFor(mergeSlashWithRegex, "cluster").resolve("a/b.txt");
        assertThat(mergeSlashPrecedence.targetLocation()).isEqualTo(Location.of("s3a://bucket/root/a/b.txt"));

        // Mutual exclusion with link recorded as table error
        ViewFsConfiguration invalidMergeSlash = parseSupported(ImmutableMap.of(
                "fs.viewfs.mounttable.cluster.linkMergeSlash", "s3a://bucket/root",
                "fs.viewfs.mounttable.cluster.link./a", "s3a://bucket/a"));
        assertThat(invalidMergeSlash.mountTableErrors())
                .containsKey("cluster")
                .extractingByKey("cluster")
                .asString()
                .contains("linkMergeSlash");

        // linkRegex with positional, named, multi-digit capture groups, and overlapping patterns sorted lexicographically
        ViewFsConfiguration regexConfig = parseSupported(ImmutableMap.<String, String>builder()
                .put("fs.viewfs.mounttable.cluster.linkRegex.^/tenant/(?<tenant>\\w+)", "s3a://bucket-${tenant}/data")
                .put("fs.viewfs.mounttable.cluster.linkRegex.^/user/(\\w+)", "s3a://users/$1")
                .put("fs.viewfs.mounttable.cluster.linkRegex./seg/(\\w+)", "s3a://seg/$1")
                .put("fs.viewfs.mounttable.cluster.linkRegex.^/overlap/(\\w+)", "s3a://second/$1")
                .put("fs.viewfs.mounttable.cluster.linkRegex.^/overlap/(\\w+)/sub", "s3a://first/$1")
                .put("fs.viewfs.mounttable.cluster.linkRegex.^/ten/(a)(b)(c)(d)(e)(f)(g)(h)(i)(j)", "s3a://ten/$1-$10")
                .put("fs.viewfs.mounttable.cluster.linkFallback", "hdfs://nn:9000/")
                .buildOrThrow());
        ViewFsMountTable regexTable = tableFor(regexConfig, "cluster");

        // Root path "/" is never regex-matched
        assertThat(regexTable.resolve("")).isInstanceOf(InternalDirectory.class);

        ResolvedLink tenant = (ResolvedLink) regexTable.resolve("tenant/acme/t/file.csv");
        assertThat(tenant.targetLocation()).isEqualTo(Location.of("s3a://bucket-acme/data/t/file.csv"));

        // Repeated slashes collapsed before regex matching
        ResolvedLink user = (ResolvedLink) regexTable.resolve("user//alice/data.parquet");
        assertThat(user.targetLocation()).isEqualTo(Location.of("s3a://users/alice/data.parquet"));

        // Multiple find() matches use the last match, matching Hadoop RegexMountPoint
        ResolvedLink multiMatch = (ResolvedLink) regexTable.resolve("seg/first/seg/second/file.txt");
        assertThat(multiMatch.targetLocation()).isEqualTo(Location.of("s3a://seg/first/file.txt"));
        assertThat(multiMatch.remainingPath()).isEqualTo("file.txt");

        // Overlapping regex links sorted lexicographically ("^/overlap/(\w+)" < "^/overlap/(\w+)/sub")
        ResolvedLink overlap = (ResolvedLink) regexTable.resolve("overlap/foo/sub/file.txt");
        assertThat(overlap.targetLocation()).isEqualTo(Location.of("s3a://second/foo/sub/file.txt"));

        // $1 and $10 do not collide
        ResolvedLink tenGroups = (ResolvedLink) regexTable.resolve("ten/abcdefghij/file.txt");
        assertThat(tenGroups.targetLocation()).isEqualTo(Location.of("s3a://ten/a-j/file.txt"));

        ResolvedLink other = (ResolvedLink) regexTable.resolve("warehouse/t");
        assertThat(other.targetLocation()).isEqualTo(Location.of("hdfs://nn:9000/warehouse/t"));
    }

    @Test
    void testPathTraversalNormalization()
    {
        ViewFsMountTable table = ViewFsMountTable.builder("cluster")
                .addLink("/s3", Location.of("s3a://bucket/s3"))
                .addLink("/hdfs", Location.of("hdfs://nn:9000/hdfs"))
                .build();

        // ".." normalized before mount resolution so /s3/../hdfs/file resolves to /hdfs, not s3a://bucket/s3/../hdfs
        ResolvedLink resolved = (ResolvedLink) table.resolve("s3/../hdfs/./file.txt");
        assertThat(resolved.targetLocation()).isEqualTo(Location.of("hdfs://nn:9000/hdfs/file.txt"));

        // Traversing above root is rejected
        assertThatThrownBy(() -> table.resolve("s3/../../secret"))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("traverses above root");
    }

    @Test
    void testSchemeLessAndAuthorityLessDefaultFsResolution()
    {
        // Legacy/unparseable fs.defaultFS values must not break non-ViewFS catalogs
        assertThat(ViewFsConfiguration.parse(ImmutableMap.of("fs.defaultFS", "local"))).isInstanceOf(ParseResult.None.class);
        assertThat(ViewFsConfiguration.parse(ImmutableMap.of("fs.defaultFS", "nn:9000"))).isInstanceOf(ParseResult.None.class);
        assertThat(ViewFsConfiguration.parse(ImmutableMap.of("fs.defaultFS", "hdfs://nn:${port}"))).isInstanceOf(ParseResult.None.class);

        ViewFsConfiguration viewFsDefault = parseSupported(ImmutableMap.of(
                "fs.defaultFS", "viewfs://cluster",
                "fs.viewfs.mounttable.cluster.link./data", "s3a://bucket/data"));

        MountTableMatch schemeLess = viewFsDefault.match(Location.of("/data/file.txt")).orElseThrow();
        assertThat(schemeLess.effectiveLocation()).isEqualTo(Location.of("viewfs://cluster/data/file.txt"));
        ResolvedLink resolved = (ResolvedLink) requireTable(schemeLess).resolve(schemeLess.effectiveLocation().path());
        assertThat(resolved.targetLocation()).isEqualTo(Location.of("s3a://bucket/data/file.txt"));

        MountTableMatch authorityLessViewFs = viewFsDefault.match(Location.of("viewfs:///data/file.txt")).orElseThrow();
        assertThat(authorityLessViewFs.mountTableName()).isEqualTo("cluster");

        // Authority-less hdfs:/// inherits authority from matching fs.defaultFS=hdfs://nn:9000
        ViewFsConfiguration hdfsDefault = parseSupported(ImmutableMap.of(
                "fs.defaultFS", "hdfs://nn:9000",
                "fs.hdfs.impl", ViewFsConfiguration.VIEWFS_DISTRIBUTED_CLASS,
                "fs.viewfs.mounttable.nn.link./data", "s3a://bucket/data"));
        MountTableMatch authorityLessHdfs = hdfsDefault.match(Location.of("hdfs:///data/file.txt")).orElseThrow();
        assertThat(authorityLessHdfs.mountTableName()).isEqualTo("nn");
        assertThat(((ResolvedLink) requireTable(authorityLessHdfs).resolve(authorityLessHdfs.effectiveLocation().path())).targetLocation())
                .isEqualTo(Location.of("s3a://bucket/data/file.txt"));
    }

    @Test
    void testDirectiveParsingEdgeCases()
    {
        // Paths ending in .homedir / .linkFallback or regex containing .link. must not be misclassified
        ViewFsConfiguration config = parseSupported(ImmutableMap.of(
                "fs.viewfs.mounttable.cluster.link./data.homedir", "s3a://bucket/homedir",
                "fs.viewfs.mounttable.cluster.link./data.linkFallback", "s3a://bucket/fallback",
                "fs.viewfs.mounttable.cluster.linkRegex.^/a.link.b", "s3a://bucket/regex"));
        ViewFsMountTable table = tableFor(config, "cluster");
        assertThat(((ResolvedLink) table.resolve("data.homedir/f.txt")).targetLocation())
                .isEqualTo(Location.of("s3a://bucket/homedir/f.txt"));
        assertThat(((ResolvedLink) table.resolve("data.linkFallback/f.txt")).targetLocation())
                .isEqualTo(Location.of("s3a://bucket/fallback/f.txt"));
        assertThat(((ResolvedLink) table.resolve("aXlinkXb/f.txt")).targetLocation())
                .isEqualTo(Location.of("s3a://bucket/regex/f.txt"));

        // Relative mount paths and scheme-less targets are rejected
        ViewFsConfiguration invalid = parseSupported(ImmutableMap.of(
                "fs.viewfs.mounttable.rel.link.relative/path", "s3a://bucket/rel",
                "fs.viewfs.mounttable.noscheme.link./data", "/local/path"));
        assertThat(invalid.mountTableErrors().get("rel")).contains("must be absolute");
        assertThat(invalid.mountTableErrors().get("noscheme")).contains("must have a scheme");
    }

    @Test
    void testUnsupportedAndInvalidTablesIsolatedPerCluster()
    {
        // Global unsupported settings disable native ViewFS
        assertThat(ViewFsConfiguration.parse(ImmutableMap.of(
                "fs.viewfs.mounttable.path", "hdfs://nn:9000/etc/mount-table.xml")))
                .isInstanceOf(ParseResult.Unsupported.class);

        assertThat(ViewFsConfiguration.parse(ImmutableMap.of(
                "fs.viewfs.mounttable.config.loader.impl", "com.example.CustomLoader")))
                .isInstanceOf(ParseResult.Unsupported.class);

        // When every configured table uses unsupported features, fall back to Hadoop ViewFS
        assertThat(ViewFsConfiguration.parse(ImmutableMap.of(
                "fs.viewfs.mounttable.cluster.linkNfly./a", "hdfs://nn1/a,hdfs://nn2/a")))
                .isInstanceOf(ParseResult.Unsupported.class);

        assertThat(ViewFsConfiguration.parse(ImmutableMap.of(
                "fs.viewfs.mounttable.cluster.linkMerge./a", "hdfs://nn1/a,hdfs://nn2/a")))
                .isInstanceOf(ParseResult.Unsupported.class);

        assertThat(ViewFsConfiguration.parse(ImmutableMap.of(
                "fs.viewfs.mounttable.cluster.linkRegex.replaceresolveddstpath:a:b#.^/x", "s3a://bucket/x")))
                .isInstanceOf(ParseResult.Unsupported.class);

        // With an overloaded scheme active, any unsupported table falls back to Hadoop ViewFS to avoid unwrapping fs.hdfs.impl
        assertThat(ViewFsConfiguration.parse(ImmutableMap.of(
                "fs.hdfs.impl", ViewFsConfiguration.VIEWFS_DISTRIBUTED_CLASS,
                "fs.viewfs.mounttable.good.link./s3", "s3a://bucket/s3",
                "fs.viewfs.mounttable.nfly.linkNfly./ha", "hdfs://nn1/ha,hdfs://nn2/ha")))
                .isInstanceOf(ParseResult.Unsupported.class);

        // Without overloaded schemes, unsupported viewfs:// tables pass through to Hadoop ViewFS while valid viewfs:// tables run natively
        ViewFsConfiguration mixedViewFs = parseSupported(ImmutableMap.of(
                "fs.viewfs.mounttable.good.link./s3", "s3a://bucket/s3",
                "fs.viewfs.mounttable.nfly.linkNfly./ha", "hdfs://nn1/ha,hdfs://nn2/ha",
                "fs.viewfs.mounttable.typo.linkFallBack", "hdfs://typo:9000/",
                "fs.viewfs.mounttable.badroot.link./", "s3a://bucket/root"));

        assertThat(mixedViewFs.match(Location.of("viewfs://good/s3/f.txt")).orElseThrow().entry().orElseThrow())
                .isInstanceOf(MountTableEntry.Valid.class);
        assertThat(mixedViewFs.match(Location.of("viewfs://nfly/ha/f.txt"))).isEmpty();
        assertThat(mixedViewFs.match(Location.of("viewfs://typo/any/f.txt")).orElseThrow().entry().orElseThrow())
                .isInstanceOf(MountTableEntry.Error.class);
        assertThat(mixedViewFs.mountTableErrors().get("typo")).contains("fs.viewfs.mounttable.typo.linkFallBack");
        assertThat(mixedViewFs.mountTableErrors().get("badroot")).contains("fs.viewfs.mounttable.badroot.link./");

        // Invalid tables on an overloaded scheme are rejected rather than falling through to plain HDFS
        ViewFsConfiguration invalidOverload = parseSupported(ImmutableMap.of(
                "fs.hdfs.impl", ViewFsConfiguration.VIEWFS_DISTRIBUTED_CLASS,
                "fs.viewfs.mounttable.good.link./s3", "s3a://bucket/s3",
                "fs.viewfs.mounttable.typo.linkFallBack", "hdfs://typo:9000/"));
        assertThat(invalidOverload.match(Location.of("hdfs://typo:9000/any/f.txt")).orElseThrow().entry().orElseThrow())
                .isInstanceOf(MountTableEntry.Error.class);
    }

    @Test
    void testRenameStrategies()
    {
        ViewFsMountTable sameMount = ViewFsMountTable.builder("c")
                .addLink("/a", Location.of("hdfs://nn:9000/dir"))
                .addLink("/b", Location.of("hdfs://nn:9000/dir"))
                .addLink("/c", Location.of("hdfs://nn:9000/other"))
                .setRenameStrategy(ViewFsRenameStrategy.SAME_MOUNTPOINT)
                .build();
        ResolvedLink a = (ResolvedLink) sameMount.resolve("a/f");
        ResolvedLink b = (ResolvedLink) sameMount.resolve("b/f");
        ResolvedLink c = (ResolvedLink) sameMount.resolve("c/f");
        assertThat(sameMount.areRenameCompatible(a.mountLink(), a.mountLink())).isTrue();
        assertThat(sameMount.areRenameCompatible(a.mountLink(), b.mountLink())).isFalse();
        assertThat(sameMount.areRenameCompatible(a.mountLink(), c.mountLink())).isFalse();

        ViewFsMountTable sameTarget = ViewFsMountTable.builder("c")
                .addLink("/a", Location.of("hdfs://nn:9000/dir"))
                .addLink("/b", Location.of("hdfs://nn:9000/dir"))
                .addLink("/c", Location.of("hdfs://nn:9000/other"))
                .setRenameStrategy(ViewFsRenameStrategy.SAME_TARGET_URI_ACROSS_MOUNTPOINT)
                .build();
        a = (ResolvedLink) sameTarget.resolve("a/f");
        b = (ResolvedLink) sameTarget.resolve("b/f");
        c = (ResolvedLink) sameTarget.resolve("c/f");
        assertThat(sameTarget.areRenameCompatible(a.mountLink(), b.mountLink())).isTrue();
        assertThat(sameTarget.areRenameCompatible(a.mountLink(), c.mountLink())).isFalse();

        ViewFsMountTable sameFs = ViewFsMountTable.builder("c")
                .addLink("/a", Location.of("hdfs://nn:9000/dir"))
                .addLink("/c", Location.of("hdfs://nn:9000/other"))
                .addLink("/s3", Location.of("s3a://bucket/dir"))
                .setRenameStrategy(ViewFsRenameStrategy.SAME_FILESYSTEM_ACROSS_MOUNTPOINT)
                .build();
        a = (ResolvedLink) sameFs.resolve("a/f");
        c = (ResolvedLink) sameFs.resolve("c/f");
        ResolvedLink s3 = (ResolvedLink) sameFs.resolve("s3/f");
        assertThat(sameFs.areRenameCompatible(a.mountLink(), c.mountLink())).isTrue();
        assertThat(sameFs.areRenameCompatible(a.mountLink(), s3.mountLink())).isFalse();
    }

    private static ViewFsMountTable requireTable(MountTableMatch match)
    {
        return ((MountTableEntry.Valid) match.entry().orElseThrow()).mountTable();
    }

    private static ViewFsMountTable tableFor(ViewFsConfiguration config, String tableName)
    {
        return requireTable(config.match(Location.of("viewfs://" + tableName + "/")).orElseThrow());
    }

    private static ViewFsConfiguration parseSupported(Map<String, String> properties)
    {
        ParseResult result = ViewFsConfiguration.parse(properties);
        assertThat(result).isInstanceOf(ParseResult.Supported.class);
        return ((ParseResult.Supported) result).configuration();
    }
}
