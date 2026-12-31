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

import io.airlift.log.Logger;
import io.airlift.slice.Slice;
import io.airlift.slice.Slices;
import io.trino.filesystem.Location;
import io.trino.filesystem.TrinoFileSystem;
import io.trino.filesystem.TrinoInput;

import java.io.FileNotFoundException;
import java.io.IOException;

final class TransactionLogEntryVerifier
{
    private static final Logger log = Logger.get(TransactionLogEntryVerifier.class);

    private TransactionLogEntryVerifier() {}

    /**
     * Checks whether a transaction log entry was stored although writing it was reported as failed.
     * This happens when the response of the storage is lost. A client that retries the request then
     * finds the entry it stored itself.
     *
     * @return true if the entry was stored by the current transaction, false if there is no entry
     * @throws TransactionConflictException if the entry was stored by another transaction
     * @throws TransactionCommitStateUnknownException if the entry cannot be read
     */
    static boolean isEntryStored(TrinoFileSystem fileSystem, Location logEntryPath, byte[] entryContents, IOException writeFailure)
    {
        Slice storedContents;
        try (TrinoInput input = fileSystem.newInputFile(logEntryPath).newInput()) {
            // One more byte than expected is enough to notice a longer entry
            storedContents = input.readTail(entryContents.length + 1);
        }
        catch (FileNotFoundException _) {
            return false;
        }
        catch (IOException | RuntimeException e) {
            writeFailure.addSuppressed(e);
            throw new TransactionCommitStateUnknownException(logEntryPath, writeFailure);
        }

        // The contents include the query ID, so they are unique per query
        if (!storedContents.equals(Slices.wrappedBuffer(entryContents))) {
            throw new TransactionConflictException("Conflict detected while writing Transaction Log entry %s".formatted(logEntryPath), writeFailure);
        }

        // This should be a rare situation. Since we're masking a potential problem, log so that it surfaces if it becomes frequent.
        log.warn(
                writeFailure,
                """
                Writing Transaction Log entry %s was reported as failed, but the entry was stored. \
                This may happen in rare cases when network retries are involved. \
                If this happens frequently, consider inspecting network infrastructure between Trino and the storage.""",
                logEntryPath);
        return true;
    }
}
