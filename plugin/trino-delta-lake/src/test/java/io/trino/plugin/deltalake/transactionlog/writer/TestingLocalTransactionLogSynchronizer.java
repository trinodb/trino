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
package io.trino.plugin.deltalake.transactionlog.writer;

import io.trino.filesystem.Location;
import io.trino.filesystem.TrinoFileSystem;
import io.trino.filesystem.local.LocalFileSystem;
import io.trino.plugin.deltalake.DeltaLakeFileSystemFactory;
import io.trino.plugin.deltalake.DeltaLakeTableCredentials;
import io.trino.spi.connector.ConnectorSession;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.FileAlreadyExistsException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicReference;

import static io.trino.plugin.base.util.Closables.closeAllSuppress;
import static java.nio.file.StandardCopyOption.ATOMIC_MOVE;
import static java.nio.file.StandardOpenOption.CREATE_NEW;
import static java.util.Objects.requireNonNull;
import static java.util.UUID.randomUUID;

public class TestingLocalTransactionLogSynchronizer
        implements TransactionLogSynchronizer
{
    private final DeltaLakeFileSystemFactory fileSystemFactory;
    private final AtomicReference<Runnable> beforeNextWrite = new AtomicReference<>();
    private final AtomicReference<RuntimeException> failureAfterNextWrite = new AtomicReference<>();

    public TestingLocalTransactionLogSynchronizer(DeltaLakeFileSystemFactory fileSystemFactory)
    {
        this.fileSystemFactory = requireNonNull(fileSystemFactory, "fileSystemFactory is null");
    }

    /**
     * Runs the action before the next write, for example to commit a concurrent change.
     * An action that throws fails the write without writing its entry.
     */
    public void beforeNextWrite(Runnable action)
    {
        beforeNextWrite.set(requireNonNull(action, "action is null"));
    }

    /**
     * Fails the next write after its entry is written, as when the storage applies a write but the response is lost.
     */
    public void failAfterNextWrite(RuntimeException failure)
    {
        failureAfterNextWrite.set(requireNonNull(failure, "failure is null"));
    }

    public void clearInjectedActions()
    {
        beforeNextWrite.set(null);
        failureAfterNextWrite.set(null);
    }

    @Override
    public void write(ConnectorSession session, Optional<DeltaLakeTableCredentials> tableCredentials, String clusterId, Location newLogEntryPath, byte[] entryContents)
    {
        Runnable action = beforeNextWrite.getAndSet(null);
        if (action != null) {
            action.run();
        }
        writeEntry(session, tableCredentials, newLogEntryPath, entryContents);
        RuntimeException failure = failureAfterNextWrite.getAndSet(null);
        if (failure != null) {
            throw failure;
        }
    }

    private void writeEntry(ConnectorSession session, Optional<DeltaLakeTableCredentials> tableCredentials, Location newLogEntryPath, byte[] entryContents)
    {
        try {
            TrinoFileSystem fileSystem = fileSystemFactory.create(session, tableCredentials);
            Path targetPath = ((LocalFileSystem) fileSystem).toFilePath(newLogEntryPath);
            Files.createDirectories(targetPath.getParent());
            Path tmpPath = targetPath.resolveSibling(".tmp.%s.%s".formatted(targetPath.getFileName().toString(), randomUUID()));
            Files.write(tmpPath, entryContents, CREATE_NEW);
            try {
                // It's important that file is renamed atomically (hence the ATOMIC_MOVE option), as
                // reads do not synchronize with the log writer in any way.
                // Files.move with ATOMIC_MOVE is not guaranteed to be exclusive.
                // In fact, it can be seen to overwrite the target file if it already exists.
                // In-memory synchronization should be sufficient for tests,
                // assuming single TestingDeltaLakePlugin instance is used.
                synchronized (this) {
                    if (Files.exists(targetPath)) {
                        throw new FileAlreadyExistsException(targetPath.toString());
                    }
                    Files.move(tmpPath, targetPath, ATOMIC_MOVE);
                }
            }
            catch (Throwable t) {
                closeAllSuppress(t, () -> Files.deleteIfExists(tmpPath));
                throw t;
            }
        }
        catch (FileAlreadyExistsException e) {
            throw new TransactionConflictException("Conflict detected while writing Transaction Log entry " + newLogEntryPath, e);
        }
        catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    @Override
    public boolean isUnsafe()
    {
        return false;
    }
}
