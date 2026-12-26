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

import io.trino.filesystem.Location;
import io.trino.filesystem.TrinoOutputFile;
import io.trino.filesystem.TrinoOutputStream;
import io.trino.memory.context.AggregatedMemoryContext;

import java.io.File;
import java.io.IOException;
import java.io.OutputStream;
import java.nio.file.FileAlreadyExistsException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.nio.file.StandardOpenOption;

import static io.trino.filesystem.local.LocalUtils.handleException;
import static java.util.Objects.requireNonNull;
import static java.util.UUID.randomUUID;

public class LocalOutputFile
        implements TrinoOutputFile
{
    private final Location location;
    private final Path path;

    public LocalOutputFile(Location location, Path path)
    {
        this.location = requireNonNull(location, "location is null");
        this.path = requireNonNull(path, "path is null");
    }

    public LocalOutputFile(File file)
    {
        this(Location.of(file.toURI().toString()), file.toPath());
    }

    @Override
    public TrinoOutputStream create(AggregatedMemoryContext memoryContext)
            throws IOException
    {
        try {
            Files.createDirectories(path.getParent());
            if (Files.exists(path)) {
                throw new FileAlreadyExistsException(path.toString());
            }
            // The stream moves the complete file into place on close. The name has no leading dot, because
            // Delta Lake VACUUM skips hidden files and would never remove a file left behind by a crash.
            Path tempPath = path.resolveSibling("%s.%s.tmp".formatted(path.getFileName(), randomUUID()));
            OutputStream stream = Files.newOutputStream(tempPath, StandardOpenOption.CREATE_NEW, StandardOpenOption.WRITE);
            return new LocalOutputStream(location, tempPath, path, stream);
        }
        catch (IOException e) {
            throw handleException(location, e);
        }
    }

    @Override
    public void createOrOverwrite(byte[] data)
            throws IOException
    {
        try {
            Files.createDirectories(path.getParent());
            // Moving a complete file into place means that readers never see a partly written file
            Path tempPath = path.resolveSibling(".tmp.%s.%s".formatted(path.getFileName(), randomUUID()));
            try {
                Files.write(tempPath, data, StandardOpenOption.CREATE_NEW, StandardOpenOption.WRITE);
                Files.move(tempPath, path, StandardCopyOption.ATOMIC_MOVE);
            }
            finally {
                try {
                    Files.deleteIfExists(tempPath);
                }
                catch (IOException _) {
                    // A leftover temporary file is never read
                }
            }
        }
        catch (IOException e) {
            throw handleException(location, e);
        }
    }

    @Override
    public void createExclusive(byte[] data)
            throws IOException
    {
        try {
            Files.createDirectories(path.getParent());
            // A link to a complete file makes the content visible all at once, and fails if the target exists
            Path tempPath = path.resolveSibling(".tmp.%s.%s".formatted(path.getFileName(), randomUUID()));
            try {
                Files.write(tempPath, data, StandardOpenOption.CREATE_NEW, StandardOpenOption.WRITE);
                Files.createLink(path, tempPath);
            }
            finally {
                try {
                    Files.deleteIfExists(tempPath);
                }
                catch (IOException _) {
                    // A leftover temporary file is never read
                }
            }
        }
        catch (IOException e) {
            throw handleException(location, e);
        }
    }

    @Override
    public Location location()
    {
        return location;
    }

    @Override
    public String toString()
    {
        return location.toString();
    }
}
