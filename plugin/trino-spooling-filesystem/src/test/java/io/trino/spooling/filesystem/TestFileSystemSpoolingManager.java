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
package io.trino.spooling.filesystem;

import io.trino.filesystem.Location;
import io.trino.filesystem.TrinoOutputFile;
import io.trino.filesystem.memory.MemoryFileSystem;
import io.trino.spi.QueryId;
import io.trino.spi.spool.SpoolingContext;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.io.OutputStream;
import java.util.Collection;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicInteger;

import static java.nio.charset.StandardCharsets.UTF_8;
import static org.assertj.core.api.Assertions.assertThat;

class TestFileSystemSpoolingManager
{
    private static final Location ROOT = Location.of("s3://test-bucket/segments/");

    @Test
    void testAcknowledgeDisabledDoesNotDelete()
            throws Exception
    {
        RecordingMemoryFileSystem fileSystem = new RecordingMemoryFileSystem();
        FileSystemSpoolingConfig config = new FileSystemSpoolingConfig()
                .setLocation(ROOT.toString())
                .setEncryptionEnabled(false);

        FileSystemSpoolingManager manager = new FileSystemSpoolingManager(
                config,
                _ -> fileSystem,
                new SimpleFileSystemLayout(),
                new TestingNode("node1"),
                Optional.empty());

        FileSystemSpooledSegmentHandle handle = writeSegment(manager, "q_disabled");
        manager.acknowledge(handle);

        assertThat(fileSystem.deleteFileCalls.get()).isZero();
        assertThat(fileSystem.deleteFilesCalls.get()).isZero();
        assertThat(fileSystem.isEmpty()).isFalse();
    }

    @Test
    void testAcknowledgeDelegatesToSegmentDeleter()
            throws Exception
    {
        RecordingMemoryFileSystem fileSystem = new RecordingMemoryFileSystem();
        FileSystemSpoolingConfig config = new FileSystemSpoolingConfig()
                .setLocation(ROOT.toString())
                .setEncryptionEnabled(false);
        AsyncSegmentDeleter deleter = new AsyncSegmentDeleter(fileSystem, 10, 64, 1);
        deleter.start();
        try {
            FileSystemSpoolingManager manager = new FileSystemSpoolingManager(
                    config,
                    _ -> fileSystem,
                    new SimpleFileSystemLayout(),
                    new TestingNode("node1"),
                    Optional.of(deleter));

            FileSystemSpooledSegmentHandle handle = writeSegment(manager, "q_enabled");
            manager.acknowledge(handle);
        }
        finally {
            deleter.shutdown();
        }

        assertThat(fileSystem.isEmpty()).isTrue();
        assertThat(fileSystem.deleteFileCalls.get()).isZero();
        assertThat(fileSystem.deleteFilesCalls.get()).isEqualTo(1);
    }

    private static FileSystemSpooledSegmentHandle writeSegment(FileSystemSpoolingManager manager, String queryId)
            throws IOException
    {
        SpoolingContext context = new SpoolingContext("json", QueryId.valueOf(queryId), 0, 0);
        FileSystemSpooledSegmentHandle handle = manager.create(context);
        try (OutputStream out = manager.createOutputStream(handle)) {
            out.write("payload".getBytes(UTF_8));
        }
        return handle;
    }

    private static class RecordingMemoryFileSystem
            extends MemoryFileSystem
    {
        final AtomicInteger deleteFileCalls = new AtomicInteger();
        final AtomicInteger deleteFilesCalls = new AtomicInteger();

        private static Location toMemory(Location location)
        {
            return Location.of("memory:///" + location.path());
        }

        @Override
        public TrinoOutputFile newOutputFile(Location location)
        {
            return super.newOutputFile(toMemory(location));
        }

        @Override
        public void deleteFile(Location location)
                throws IOException
        {
            deleteFileCalls.incrementAndGet();
            super.deleteFile(toMemory(location));
        }

        @Override
        public void deleteFiles(Collection<Location> locations)
                throws IOException
        {
            deleteFilesCalls.incrementAndGet();
            for (Location location : locations) {
                super.deleteFile(toMemory(location));
            }
        }
    }
}
