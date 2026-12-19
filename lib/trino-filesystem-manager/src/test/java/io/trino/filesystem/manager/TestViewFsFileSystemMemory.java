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
import com.google.common.io.Closer;
import io.trino.filesystem.AbstractTestTrinoFileSystem;
import io.trino.filesystem.Location;
import io.trino.filesystem.TrinoFileSystem;
import io.trino.filesystem.memory.MemoryFileSystem;
import io.trino.spi.security.ConnectorIdentity;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.util.Map;
import java.util.Map.Entry;
import java.util.Optional;

import static com.google.common.reflect.Reflection.newProxy;
import static org.assertj.core.api.Assertions.assertThat;

public class TestViewFsFileSystemMemory
        extends AbstractTestTrinoFileSystem
{
    private static final String MOUNT_ROOT = "viewfs://cluster/mount";

    private MemoryFileSystem delegate;
    private TrinoFileSystem fileSystem;

    @BeforeAll
    void beforeAll()
    {
        delegate = new MemoryFileSystem();
        fileSystem = new ViewFsFileSystemFactory(
                TestViewFsFileSystemMemory::resolve,
                ImmutableMap.of("memory", _ -> delegate),
                _ -> newProxy(TrinoFileSystem.class, (_, method, _) -> {
                    throw new AssertionError("Unexpected fallback call: " + method.getName());
                }))
                .create(ConnectorIdentity.ofUser("test"));
    }

    @Override
    protected boolean isHierarchical()
    {
        return false;
    }

    @Override
    protected TrinoFileSystem getFileSystem()
    {
        return fileSystem;
    }

    @Override
    protected Location getRootLocation()
    {
        return Location.of(MOUNT_ROOT + "/root/");
    }

    @Override
    protected void verifyFileSystemIsEmpty()
    {
        assertThat(delegate.isEmpty()).isTrue();
    }

    @Test
    @Override
    public void testDirectoryExists()
            throws IOException
    {
        // The test root is a prefix under the mount point, so an empty root returns empty on a blob store
        assertThat(getFileSystem().directoryExists(Location.of(MOUNT_ROOT + "/"))).contains(true);
        assertThat(getFileSystem().directoryExists(getRootLocation())).isEmpty();
        try (Closer closer = Closer.create()) {
            createBlob(closer, "dir/file.csv");
            assertThat(getFileSystem().directoryExists(getRootLocation())).contains(true);
            assertThat(getFileSystem().directoryExists(createLocation("dir"))).contains(true);
            assertThat(getFileSystem().directoryExists(createLocation("missing"))).isEmpty();
            assertThat(getFileSystem().directoryExists(createLocation("dir/file.csv"))).isEmpty();
        }
    }

    private static Optional<Entry<Location, Location>> resolve(Location location)
    {
        String value = location.toString();
        if (value.equals(MOUNT_ROOT)) {
            return Optional.of(Map.entry(Location.of(MOUNT_ROOT), Location.of("memory:///")));
        }
        if (value.startsWith(MOUNT_ROOT + "/")) {
            String rest = value.substring(MOUNT_ROOT.length());
            return Optional.of(Map.entry(Location.of(MOUNT_ROOT), Location.of("memory://" + rest)));
        }
        return Optional.empty();
    }
}
