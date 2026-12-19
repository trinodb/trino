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
import io.trino.filesystem.AbstractTestTrinoFileSystem;
import io.trino.filesystem.Location;
import io.trino.filesystem.TrinoFileSystem;
import io.trino.filesystem.local.LocalFileSystemFactory;
import io.trino.spi.security.ConnectorIdentity;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Comparator;
import java.util.Iterator;
import java.util.Map;
import java.util.Map.Entry;
import java.util.Optional;
import java.util.stream.Stream;

import static com.google.common.reflect.Reflection.newProxy;
import static java.nio.charset.StandardCharsets.UTF_8;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

public class TestViewFsFileSystemLocal
        extends AbstractTestTrinoFileSystem
{
    private static final String MOUNT_ROOT = "viewfs://cluster/mount";

    private Path tempDirectory;
    private Path rootDirectory;
    private TrinoFileSystem fileSystem;

    @BeforeAll
    void beforeAll()
            throws IOException
    {
        tempDirectory = Files.createTempDirectory("test-viewfs");
        rootDirectory = tempDirectory.resolve("root");
        Files.createDirectory(rootDirectory);
        fileSystem = new ViewFsFileSystemFactory(
                TestViewFsFileSystemLocal::resolve,
                ImmutableMap.of("local", new LocalFileSystemFactory(tempDirectory)),
                _ -> newProxy(TrinoFileSystem.class, (_, method, _) -> {
                    throw new AssertionError("Unexpected fallback call: " + method.getName());
                }))
                .create(ConnectorIdentity.ofUser("test"));
    }

    @AfterEach
    void afterEach()
            throws IOException
    {
        cleanupFiles();
    }

    @AfterAll
    void afterAll()
            throws IOException
    {
        Files.deleteIfExists(rootDirectory);
        Files.delete(tempDirectory);
    }

    @Override
    protected boolean isHierarchical()
    {
        return true;
    }

    @Override
    protected boolean supportsCreateExclusive()
    {
        return false;
    }

    @Override
    protected boolean supportsIncompleteWriteNoClobber()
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
        try (Stream<Path> entries = Files.list(rootDirectory)) {
            assertThat(entries.findFirst()).isEmpty();
        }
        catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    @Override
    protected void testPathHierarchical()
            throws IOException
    {
        // The test root is a subdirectory under the mount point, so verify traversal outside the mount root
        Location outsideMount = Location.of(MOUNT_ROOT + "/../file");
        assertThatThrownBy(() -> getFileSystem().newOutputFile(outsideMount).createOrOverwrite("test".getBytes(UTF_8)))
                .isInstanceOfAny(IOException.class, IllegalArgumentException.class)
                .hasMessageContaining(outsideMount.toString());

        try (TempBlob absolute = new TempBlob(createLocation("b"))) {
            try (TempBlob alias = new TempBlob(createLocation("a/../b"))) {
                absolute.createOrOverwrite(TEST_BLOB_CONTENT_PREFIX + absolute.location().toString());
                assertThat(alias.exists()).isTrue();
                assertThat(absolute.exists()).isTrue();

                assertThat(alias.read()).isEqualTo(TEST_BLOB_CONTENT_PREFIX + absolute.location().toString());

                assertThat(listPath("")).containsExactly(absolute.location());

                getFileSystem().deleteFile(alias.location());
                assertThat(alias.exists()).isFalse();
                assertThat(absolute.exists()).isFalse();
            }
        }
    }

    private void cleanupFiles()
            throws IOException
    {
        try (Stream<Path> walk = Files.walk(tempDirectory)) {
            Iterator<Path> iterator = walk.sorted(Comparator.reverseOrder()).iterator();
            while (iterator.hasNext()) {
                Path path = iterator.next();
                if (!path.equals(tempDirectory)) {
                    Files.delete(path);
                }
            }
        }
        Files.createDirectory(rootDirectory);
    }

    private static Optional<Entry<Location, Location>> resolve(Location location)
    {
        String value = location.toString();
        if (value.equals(MOUNT_ROOT)) {
            return Optional.of(Map.entry(Location.of(MOUNT_ROOT), Location.of("local:///")));
        }
        if (value.startsWith(MOUNT_ROOT + "/")) {
            String rest = value.substring(MOUNT_ROOT.length());
            return Optional.of(Map.entry(Location.of(MOUNT_ROOT), Location.of("local://" + rest)));
        }
        return Optional.empty();
    }
}
