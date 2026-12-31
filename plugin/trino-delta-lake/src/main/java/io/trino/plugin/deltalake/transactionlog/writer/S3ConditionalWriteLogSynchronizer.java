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

import com.google.inject.Inject;
import io.trino.filesystem.Location;
import io.trino.filesystem.TrinoFileSystem;
import io.trino.plugin.deltalake.DeltaLakeFileSystemFactory;
import io.trino.plugin.deltalake.DeltaLakeTableCredentials;
import io.trino.spi.connector.ConnectorSession;

import java.io.IOException;
import java.util.Optional;

import static com.google.common.base.Preconditions.checkArgument;
import static io.trino.plugin.deltalake.transactionlog.writer.TransactionLogEntryVerifier.isEntryStored;
import static java.nio.charset.StandardCharsets.UTF_8;
import static java.util.Objects.requireNonNull;

public class S3ConditionalWriteLogSynchronizer
        implements TransactionLogSynchronizer
{
    private final DeltaLakeFileSystemFactory fileSystemFactory;

    @Inject
    S3ConditionalWriteLogSynchronizer(DeltaLakeFileSystemFactory fileSystemFactory)
    {
        this.fileSystemFactory = requireNonNull(fileSystemFactory, "fileSystemFactory is null");
    }

    @Override
    public void write(ConnectorSession session, Optional<DeltaLakeTableCredentials> tableCredentials, String clusterId, Location newLogEntryPath, byte[] entryContents)
    {
        // This is key to ensuring that two different queries/clusters can never write the same transaction log entry contents.
        // Contents-based checks are used to recover when S3 write succeeds on the server, but is retried on the client and the fails.
        String contentsAsString = new String(entryContents, UTF_8);
        checkArgument(contentsAsString.contains(session.getQueryId()), "Committed transaction log contents must contain the query ID: [%s]", contentsAsString);

        TrinoFileSystem fileSystem = fileSystemFactory.create(session, tableCredentials);
        try {
            fileSystem.newOutputFile(newLogEntryPath).createExclusive(entryContents);
        }
        catch (IOException e) {
            // The object might have been created by this call, for example by a previous attempt of AWS SDK's implicit retries,
            // or when a proxy sent the request again. This is workaround for AWS SDK limitation: https://github.com/aws/aws-sdk-java-v2/issues/6580
            if (!isEntryStored(fileSystem, newLogEntryPath, entryContents, e)) {
                throw new TransactionCommitStateUnknownException(newLogEntryPath, e);
            }
        }
    }

    @Override
    public boolean isUnsafe()
    {
        return false;
    }
}
