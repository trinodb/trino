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
package io.trino.plugin.deltalake;

import io.trino.filesystem.Location;
import io.trino.filesystem.TrinoFileSystem;
import io.trino.filesystem.TrinoFileSystemFactory;
import io.trino.filesystem.TrinoOutputFile;
import io.trino.filesystem.TrinoOutputStream;
import io.trino.filesystem.local.LocalFileSystem;
import io.trino.memory.context.AggregatedMemoryContext;
import io.trino.spi.security.ConnectorIdentity;

import java.io.IOException;
import java.nio.file.Path;
import java.util.concurrent.atomic.AtomicReference;

import static java.util.Objects.requireNonNull;

/**
 * A local file system that can run an action before, or fail after, the next exclusive create of a transaction log entry.
 */
public class TestingDeltaLakeLocalFileSystemFactory
        implements TrinoFileSystemFactory
{
    private final TrinoFileSystem fileSystem;
    private final AtomicReference<Runnable> beforeNextWrite = new AtomicReference<>();
    private final AtomicReference<RuntimeException> failureAfterNextWrite = new AtomicReference<>();

    public TestingDeltaLakeLocalFileSystemFactory(Path rootPath)
    {
        fileSystem = new LocalFileSystem(rootPath)
        {
            @Override
            public TrinoOutputFile newOutputFile(Location location)
            {
                TrinoOutputFile outputFile = super.newOutputFile(location);
                if (!location.path().contains("/_delta_log/")) {
                    return outputFile;
                }
                return new TransactionLogOutputFile(outputFile);
            }
        };
    }

    @Override
    public TrinoFileSystem create(ConnectorIdentity identity)
    {
        return fileSystem;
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

    private class TransactionLogOutputFile
            implements TrinoOutputFile
    {
        private final TrinoOutputFile delegate;

        private TransactionLogOutputFile(TrinoOutputFile delegate)
        {
            this.delegate = requireNonNull(delegate, "delegate is null");
        }

        @Override
        public void createExclusive(byte[] data)
                throws IOException
        {
            Runnable action = beforeNextWrite.getAndSet(null);
            if (action != null) {
                action.run();
            }
            delegate.createExclusive(data);
            RuntimeException failure = failureAfterNextWrite.getAndSet(null);
            if (failure != null) {
                throw failure;
            }
        }

        @Override
        public void createOrOverwrite(byte[] data)
                throws IOException
        {
            delegate.createOrOverwrite(data);
        }

        @Override
        public TrinoOutputStream create(AggregatedMemoryContext memoryContext)
                throws IOException
        {
            return delegate.create(memoryContext);
        }

        @Override
        public Location location()
        {
            return delegate.location();
        }
    }
}
