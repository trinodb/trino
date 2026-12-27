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
package io.trino.plugin.hive;

import io.trino.filesystem.TrinoFileSystem;
import io.trino.filesystem.local.LocalFileSystem;
import io.trino.filesystem.memory.MemoryFileSystem;
import org.junit.jupiter.api.Test;

import java.nio.file.Path;

import static io.trino.spi.StandardErrorCode.NOT_SUPPORTED;
import static io.trino.testing.assertions.TrinoExceptionAssert.assertTrinoExceptionThrownBy;
import static org.assertj.core.api.Assertions.assertThat;

final class TestSortedWriteStagingDirectory
{
    private final TrinoFileSystem fileSystem = new MemoryFileSystem();

    @Test
    void testPathWithoutScheme()
    {
        assertLocalDirectory(create("/tmp/presto-${USER}", "alice"), "file:///tmp/presto-alice", "/tmp/presto-alice");
    }

    @Test
    void testLocalScheme()
    {
        assertLocalDirectory(create("file:///tmp/${USER}", "alice"), "file:///tmp/alice", "/tmp/alice");
        assertLocalDirectory(create("local:///tmp/${USER}", "alice"), "local:///tmp/alice", "/tmp/alice");
    }

    @Test
    void testRemoteScheme()
    {
        SortedWriteStagingDirectory directory = create("s3://bucket/tmp/${USER}", "alice");

        assertThat(directory.fileSystem()).isSameAs(fileSystem);
        assertThat(directory.location().toString()).isEqualTo("s3://bucket/tmp/alice");
        assertThat(directory.localPath()).isEmpty();
    }

    @Test
    void testUserAddingPathElements()
    {
        assertLocalDirectory(create("/tmp/presto-${USER}", "a/b"), "file:///tmp/presto-a/b", "/tmp/presto-a/b");
        assertLocalDirectory(create("/tmp/${USER}/staging", "a/b"), "file:///tmp/a/b/staging", "/tmp/a/b/staging");
    }

    @Test
    void testUserWithParentDirectoryElement()
    {
        assertRejected("/tmp/presto-${USER}", "a/../../b");
        assertRejected("/tmp/presto-${USER}", "a/..");
        assertRejected("/tmp/${USER}", "../x");
        assertRejected("/tmp/${USER}", "../x/y");
        assertRejected("/tmp/.${USER}", ".");
        assertRejected("/tmp/${USER}/scratch/../sorted", "a/..");
    }

    @Test
    void testConfiguredParentDirectoryElement()
    {
        assertLocalDirectory(create("/tmp/${USER}/scratch/../sorted", "alice"), "file:///tmp/alice/sorted", "/tmp/alice/sorted");
        assertLocalDirectory(create("/tmp/scratch/../${USER}", "alice"), "file:///tmp/alice", "/tmp/alice");
    }

    @Test
    void testLocalPathWithHost()
    {
        assertRejected("local://tmp/staging", "alice");
        assertRejected("file://tmp/${USER}", "alice");
    }

    @Test
    void testLocalPathWithUserInfo()
    {
        assertRejected("file://bob@/tmp/staging", "alice");
        assertRejected("local://bob@/tmp/${USER}", "alice");
    }

    @Test
    void testDotsInsidePathElement()
    {
        assertLocalDirectory(create("/tmp/presto-${USER}", ".."), "file:///tmp/presto-..", "/tmp/presto-..");
    }

    @Test
    void testUserRemovingPathElements()
    {
        assertRejected("/tmp/${USER}", ".");
        assertRejected("/tmp/${USER}", "..");
        assertRejected("/tmp/${USER}", "");
        assertRejected("/tmp/${USER}/staging", ".");
    }

    private SortedWriteStagingDirectory create(String configuredPath, String user)
    {
        return SortedWriteStagingDirectory.create(configuredPath, user, fileSystem);
    }

    private void assertRejected(String configuredPath, String user)
    {
        assertTrinoExceptionThrownBy(() -> create(configuredPath, user))
                .hasErrorCode(NOT_SUPPORTED);
    }

    private static void assertLocalDirectory(SortedWriteStagingDirectory directory, String location, String localPath)
    {
        assertThat(directory.fileSystem()).isInstanceOf(LocalFileSystem.class);
        assertThat(directory.location().toString()).isEqualTo(location);
        assertThat(directory.localPath()).contains(Path.of(localPath));
    }
}
