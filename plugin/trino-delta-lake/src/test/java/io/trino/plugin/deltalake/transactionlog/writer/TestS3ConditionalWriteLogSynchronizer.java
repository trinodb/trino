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

import io.trino.filesystem.FileMayHaveAlreadyExistedException;
import io.trino.filesystem.ForwardingTrinoFileSystem;
import io.trino.filesystem.Location;
import io.trino.filesystem.TrinoFileSystem;
import io.trino.filesystem.TrinoOutputFile;
import io.trino.filesystem.TrinoOutputStream;
import io.trino.filesystem.memory.MemoryFileSystem;
import io.trino.memory.context.AggregatedMemoryContext;
import io.trino.plugin.deltalake.DefaultDeltaLakeFileSystemFactory;
import io.trino.plugin.deltalake.NoOpTableCredentialsProvider;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.nio.file.FileAlreadyExistsException;
import java.util.List;
import java.util.Optional;

import static io.trino.testing.TestingConnectorSession.SESSION;
import static java.nio.charset.StandardCharsets.UTF_8;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

final class TestS3ConditionalWriteLogSynchronizer
{
    private static final Location LOG_ENTRY = Location.of("memory:///table/_delta_log/00000000000000000001.json");
    private static final String CONTENTS = "{\"commitInfo\":{\"queryId\":\"" + SESSION.getQueryId() + "\"}}\n";

    @Test
    void testRetryFindsOwnEntry()
            throws IOException
    {
        TrinoFileSystem fileSystem = new AmbiguousCreateFileSystem();
        fileSystem.newOutputFile(LOG_ENTRY).createOrOverwrite(CONTENTS.getBytes(UTF_8));
        write(fileSystem);
    }

    @Test
    void testRetryFindsEntryOfAnotherWriter()
            throws IOException
    {
        List<String> otherEntries = List.of(
                // Empty
                "",
                // Shorter than our entry
                "{}\n",
                // Same length as our entry, but different bytes
                CONTENTS.replace("commitInfo", "otherInfo_"),
                // Starts with our entry
                CONTENTS + "{}\n",
                // Ends with our entry, so it would match if only the length of our entry was read
                "{}\n" + CONTENTS);
        for (String otherContents : otherEntries) {
            TrinoFileSystem fileSystem = new AmbiguousCreateFileSystem();
            fileSystem.newOutputFile(LOG_ENTRY).createOrOverwrite(otherContents.getBytes(UTF_8));
            assertThatThrownBy(() -> write(fileSystem))
                    .isInstanceOf(TransactionConflictException.class)
                    .hasMessageStartingWith("Conflict detected");
        }
    }

    private static void write(TrinoFileSystem fileSystem)
    {
        new S3ConditionalWriteLogSynchronizer(new DefaultDeltaLakeFileSystemFactory(_ -> fileSystem, new NoOpTableCredentialsProvider()))
                .write(SESSION, Optional.empty(), "cluster", LOG_ENTRY, CONTENTS.getBytes(UTF_8));
    }

    /**
     * Reports an existing file as one that may have already existed, the way S3 does after the client retried the request.
     */
    private static class AmbiguousCreateFileSystem
            extends ForwardingTrinoFileSystem
    {
        private AmbiguousCreateFileSystem()
        {
            super(new MemoryFileSystem());
        }

        @Override
        public TrinoOutputFile newOutputFile(Location location)
        {
            TrinoOutputFile outputFile = super.newOutputFile(location);
            return new TrinoOutputFile()
            {
                @Override
                public void createOrOverwrite(byte[] data)
                        throws IOException
                {
                    outputFile.createOrOverwrite(data);
                }

                @Override
                public void createExclusive(byte[] data)
                        throws IOException
                {
                    try {
                        outputFile.createExclusive(data);
                    }
                    catch (FileAlreadyExistsException e) {
                        throw new FileMayHaveAlreadyExistedException("File may have already existed", e);
                    }
                }

                @Override
                public TrinoOutputStream create(AggregatedMemoryContext memoryContext)
                        throws IOException
                {
                    return outputFile.create(memoryContext);
                }

                @Override
                public Location location()
                {
                    return outputFile.location();
                }
            };
        }
    }
}
