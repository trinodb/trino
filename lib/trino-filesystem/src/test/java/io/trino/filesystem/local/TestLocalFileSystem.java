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
package io.trino.filesystem.local;

import com.google.common.collect.ImmutableList;
import com.google.common.io.Closer;
import io.trino.filesystem.AbstractTestTrinoFileSystem;
import io.trino.filesystem.FileIterator;
import io.trino.filesystem.Location;
import io.trino.filesystem.TrinoFileSystem;
import io.trino.filesystem.TrinoInputStream;
import io.trino.filesystem.TrinoOutputStream;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.io.OutputStream;
import java.io.UncheckedIOException;
import java.nio.file.FileAlreadyExistsException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Comparator;
import java.util.Iterator;
import java.util.List;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Future;
import java.util.stream.Stream;

import static java.nio.charset.StandardCharsets.US_ASCII;
import static java.util.concurrent.Executors.newSingleThreadExecutor;
import static java.util.function.Predicate.not;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

public class TestLocalFileSystem
        extends AbstractTestTrinoFileSystem
{
    private LocalFileSystem fileSystem;
    private Path tempDirectory;

    @BeforeAll
    void beforeAll()
            throws IOException
    {
        tempDirectory = Files.createTempDirectory("test");
        fileSystem = new LocalFileSystem(tempDirectory);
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
        Files.delete(tempDirectory);
    }

    private void cleanupFiles()
            throws IOException
    {
        // tests will leave directories
        try (Stream<Path> walk = Files.walk(tempDirectory)) {
            Iterator<Path> iterator = walk.sorted(Comparator.reverseOrder()).iterator();
            while (iterator.hasNext()) {
                Path path = iterator.next();
                if (!path.equals(tempDirectory)) {
                    Files.delete(path);
                }
            }
        }
    }

    @Override
    protected boolean isHierarchical()
    {
        return true;
    }

    @Override
    protected TrinoFileSystem getFileSystem()
    {
        return fileSystem;
    }

    @Override
    protected Location getRootLocation()
    {
        return Location.of("local://");
    }

    @Override
    protected void verifyFileSystemIsEmpty()
    {
        try {
            try (Stream<Path> entries = Files.list(tempDirectory)) {
                assertThat(entries.filter(not(tempDirectory::equals)).findFirst()).isEmpty();
            }
        }
        catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    @Test
    void testListFilesStartingFromConsecutiveSlashesInLocation()
            throws IOException
    {
        // LocalFileSystem (Java NIO) canonicalizes runs of slashes; verifies
        // EmulatedListFilesStartingFromIterator falls back to the slash-collapsed prefix.
        try (Closer closer = Closer.create()) {
            Location file1 = createBlob(closer, "level0/level1-file1");
            Location file2 = createBlob(closer, "level0/level1-file2");

            Location doubledSlash = createLocation("level0").appendSuffix("//");
            ImmutableList.Builder<Location> builder = ImmutableList.builder();
            FileIterator iterator = getFileSystem().listFilesStartingFrom(doubledSlash, "level1-file1");
            while (iterator.hasNext()) {
                builder.add(iterator.next().location());
            }
            assertThat(builder.build()).containsExactlyInAnyOrder(file1, file2);
        }
    }

    @Test
    void testListFilesKeepsLocationForm()
            throws IOException
    {
        try (Closer closer = Closer.create()) {
            createBlob(closer, "level0/file");

            for (String prefix : List.of("local:///", "local:/", "file:///", "file:/")) {
                for (String directory : List.of("", "level0", "level0/")) {
                    FileIterator iterator = getFileSystem().listFiles(Location.of(prefix + directory));
                    assertThat(iterator.next().location()).isEqualTo(Location.of(prefix + "level0/file"));
                    assertThat(iterator.hasNext()).isFalse();
                }
            }
        }
    }

    @Test
    void testFailedWriteIsNotPublished()
            throws IOException
    {
        Path path = tempDirectory.resolve("file");
        Path tempPath = tempDirectory.resolve("file.tmp");
        OutputStream stream = Files.newOutputStream(tempPath);
        LocalOutputStream output = new LocalOutputStream(Location.of("local:///file"), tempPath, path, stream);
        // Make the next write fail
        stream.close();
        assertThatThrownBy(() -> output.write(new byte[10_000])).isInstanceOf(IOException.class);
        output.close();
        assertThat(path).doesNotExist();
        assertThat(tempPath).doesNotExist();
    }

    @Test
    void testCreateDoesNotReplaceFileCreatedBeforeClose()
            throws IOException
    {
        try (TempBlob tempBlob = randomBlobLocation("outputFile")) {
            TrinoOutputStream output = tempBlob.outputFile().create();
            output.write("late".getBytes(US_ASCII));
            tempBlob.outputFile().createOrOverwrite("first".getBytes(US_ASCII));

            assertThatThrownBy(output::close)
                    .isInstanceOf(FileAlreadyExistsException.class)
                    .hasMessageContaining(tempBlob.location().toString());
            assertThat(tempBlob.read()).isEqualTo("first");

            // The temporary file is removed
            FileIterator iterator = getFileSystem().listFiles(getRootLocation());
            assertThat(iterator.next().location()).isEqualTo(tempBlob.location());
            assertThat(iterator.hasNext()).isFalse();
        }
    }

    @Test
    void testCreateOrOverwriteIsAtomic()
            throws Exception
    {
        ExecutorService executor = newSingleThreadExecutor();
        try (TempBlob tempBlob = randomBlobLocation("outputFile")) {
            byte[] content = "a".repeat(1024 * 1024).getBytes(US_ASCII);
            tempBlob.outputFile().createOrOverwrite(content);
            Future<?> writes = executor.submit(() -> {
                for (int i = 0; i < 100; i++) {
                    tempBlob.outputFile().createOrOverwrite(content);
                }
                return null;
            });
            int reads = 0;
            int shortReads = 0;
            while (!writes.isDone()) {
                try (TrinoInputStream input = tempBlob.inputFile().newStream()) {
                    reads++;
                    if (input.readAllBytes().length != content.length) {
                        shortReads++;
                    }
                }
            }
            writes.get();
            assertThat(reads).isPositive();
            assertThat(shortReads).isZero();
        }
        finally {
            executor.shutdownNow();
        }
    }

    @Test
    void testCreateExclusiveRemovesTemporaryFiles()
            throws IOException
    {
        try (TempBlob tempBlob = randomBlobLocation("outputFile")) {
            tempBlob.outputFile().createExclusive("first".getBytes(US_ASCII));
            assertThatThrownBy(() -> tempBlob.outputFile().createExclusive("second".getBytes(US_ASCII)))
                    .isInstanceOf(FileAlreadyExistsException.class);
            assertThat(tempBlob.read()).isEqualTo("first");

            // The temporary files are removed
            FileIterator iterator = getFileSystem().listFiles(getRootLocation());
            assertThat(iterator.next().location()).isEqualTo(tempBlob.location());
            assertThat(iterator.hasNext()).isFalse();
        }
    }

    @Test
    void testPathsOutOfBounds()
    {
        assertThatThrownBy(() -> getFileSystem().newInputFile(createLocation("../file")))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining(createLocation("../file").toString());
        assertThatThrownBy(() -> getFileSystem().newInputFile(createLocation("../file"), 22))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining(createLocation("../file").toString());
        assertThatThrownBy(() -> getFileSystem().newOutputFile(createLocation("../file")))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining(createLocation("../file").toString());
        assertThatThrownBy(() -> getFileSystem().deleteFile(createLocation("../file")))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining(createLocation("../file").toString());
        assertThatThrownBy(() -> getFileSystem().listFiles(createLocation("../file")))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining(createLocation("../file").toString());
        assertThatThrownBy(() -> getFileSystem().renameFile(createLocation("../file"), createLocation("target")))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining(createLocation("../file").toString());
        assertThatThrownBy(() -> getFileSystem().renameFile(createLocation("source"), createLocation("../file")))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining(createLocation("../file").toString());
    }
}
