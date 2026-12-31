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
package io.trino.execution.v2.spill;

import com.google.common.io.Closer;
import io.airlift.log.Logger;
import io.trino.operator.SpillContext;
import io.trino.plugin.base.util.UncheckedCloser;
import io.trino.spi.QueryId;
import io.trino.spi.TrinoException;
import io.trino.spiller.SpillPathSelector;

import java.io.EOFException;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.file.Files;
import java.nio.file.OpenOption;
import java.nio.file.Path;

import static io.trino.spi.StandardErrorCode.GENERIC_INTERNAL_ERROR;
import static java.util.Objects.requireNonNull;

/// A local spill file, with the charge for its bytes. Every failure names the
/// file, and has the spill paths checked again before their next use.
final class LocalSpillFile
{
    private static final Logger log = Logger.get(LocalSpillFile.class);

    // Matches stock's spill file glob, so its startup cleanup also removes runs left by a crash.
    private static final String FILE_PREFIX = "spill-v2-";
    private static final String FILE_SUFFIX = ".bin";

    private final SpillPathSelector spillPaths;
    private final Path path;
    private final SpillContext spillContext;

    private LocalSpillFile(SpillPathSelector spillPaths, Path path, SpillContext spillContext)
    {
        this.spillPaths = spillPaths;
        this.path = path;
        this.spillContext = spillContext;
    }

    /// Create an empty file in `directory`, one of the spill paths. It closes
    /// `spillContext` when it is deleted, so the context must be its own.
    static LocalSpillFile create(SpillPathSelector spillPaths, Path directory, QueryId queryId, SpillContext spillContext)
    {
        requireNonNull(queryId, "queryId is null");
        requireNonNull(spillContext, "spillContext is null");
        try {
            return new LocalSpillFile(spillPaths, Files.createTempFile(directory, FILE_PREFIX + queryId + "-", FILE_SUFFIX), spillContext);
        }
        catch (IOException e) {
            throw spillFailure(spillPaths, "Failed to create spill file in", directory, e);
        }
    }

    Path path()
    {
        return path;
    }

    void charge(long bytes)
    {
        spillContext.updateBytes(bytes);
    }

    FileChannel open(OpenOption... options)
    {
        try {
            return FileChannel.open(path, options);
        }
        catch (IOException e) {
            throw spillFailure("Failed to open spill file", e);
        }
    }

    void write(FileChannel channel, ByteBuffer source)
    {
        try {
            channel.write(source);
        }
        catch (IOException e) {
            throw spillFailure("Failed to spill pages to", e);
        }
    }

    /// Read some of the bytes at `position`, which is before `endOffset`, the
    /// end of the range being read. Return how many.
    int read(FileChannel channel, long position, long endOffset, ByteBuffer destination)
    {
        try {
            int read = channel.read(destination, position);
            if (read < 0) {
                throw new EOFException("Spill file ended at %s before range end %s".formatted(position, endOffset));
            }
            return read;
        }
        catch (IOException e) {
            throw spillFailure("Failed to read spilled pages from", e);
        }
    }

    void readFully(FileChannel channel, long position, ByteBuffer destination)
    {
        long endOffset = position + destination.remaining();
        while (destination.hasRemaining()) {
            position += read(channel, position, endOffset, destination);
        }
    }

    void close(FileChannel channel)
    {
        try {
            channel.close();
        }
        catch (IOException e) {
            throw spillFailure("Failed to close spill file", e);
        }
    }

    /// Close the channel that was writing the file, and delete the file.
    void abort(FileChannel channel)
    {
        try (Closer closer = Closer.create()) {
            closer.register(this::delete);
            closer.register(channel);
        }
        catch (IOException e) {
            throw spillFailure("Failed to abort spill run", e);
        }
    }

    /// Any thread may delete the file. Closing the charge can lead far, so hold
    /// no lock.
    void delete()
    {
        // Release the spill space even when the file cannot be deleted.
        try (UncheckedCloser closer = UncheckedCloser.create()) {
            closer.register(spillContext);
            closer.register(this::deleteFile);
        }
    }

    /// Delete the file for someone who did not ask for it, and so should not fail.
    void deleteQuietly()
    {
        try {
            delete();
        }
        catch (RuntimeException e) {
            log.warn(e, "Failed to delete spill file %s", path);
        }
    }

    private void deleteFile()
    {
        try {
            Files.deleteIfExists(path);
        }
        catch (IOException e) {
            throw spillFailure("Failed to delete spill file", e);
        }
    }

    private TrinoException spillFailure(String message, IOException cause)
    {
        return spillFailure(spillPaths, message, path, cause);
    }

    private static TrinoException spillFailure(SpillPathSelector spillPaths, String message, Path path, IOException cause)
    {
        spillPaths.invalidateHealth();
        return new TrinoException(GENERIC_INTERNAL_ERROR, message + " " + path, cause);
    }
}
