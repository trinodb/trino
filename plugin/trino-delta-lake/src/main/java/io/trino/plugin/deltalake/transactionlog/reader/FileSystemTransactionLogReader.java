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
package io.trino.plugin.deltalake.transactionlog.reader;

import io.airlift.units.DataSize;
import io.trino.filesystem.TrinoFileSystem;
import io.trino.plugin.deltalake.DeltaLakeFileSystemFactory;
import io.trino.plugin.deltalake.DeltaLakeTableCredentials;
import io.trino.plugin.deltalake.transactionlog.TransactionLogCommits;
import io.trino.plugin.deltalake.transactionlog.checkpoint.TransactionLogTail;
import io.trino.spi.connector.ConnectorSession;

import java.io.IOException;
import java.util.Optional;
import java.util.concurrent.Executor;

import static java.util.Objects.requireNonNull;

public class FileSystemTransactionLogReader
        implements TransactionLogReader
{
    private final String tableLocation;
    private final Optional<DeltaLakeTableCredentials> tableCredentials;
    private final DeltaLakeFileSystemFactory fileSystemFactory;
    private final Optional<Executor> parallelReadExecutor;

    // With an executor, the commits are found with one listing and read on it in parallel
    public FileSystemTransactionLogReader(String tableLocation, Optional<DeltaLakeTableCredentials> tableCredentials, DeltaLakeFileSystemFactory fileSystemFactory, Optional<Executor> parallelReadExecutor)
    {
        this.tableLocation = requireNonNull(tableLocation, "tableLocation is null");
        this.tableCredentials = requireNonNull(tableCredentials, "tableCredentials is null");
        this.fileSystemFactory = requireNonNull(fileSystemFactory, "fileSystemFactory is null");
        this.parallelReadExecutor = requireNonNull(parallelReadExecutor, "parallelReadExecutor is null");
    }

    @Override
    public TransactionLogTail loadNewTail(
            ConnectorSession session,
            Optional<Long> startVersion,
            Optional<Long> endVersion,
            DataSize transactionLogMaxCachedFileSize,
            Optional<TransactionLogCommits> commits)
            throws IOException
    {
        TrinoFileSystem fileSystem = fileSystemFactory.create(session, tableCredentials);
        if (parallelReadExecutor.isEmpty()) {
            return TransactionLogTail.loadNewTail(fileSystem, tableLocation, startVersion, endVersion, transactionLogMaxCachedFileSize);
        }
        Optional<TransactionLogCommits> listedCommits = commits.filter(listing -> listing.contains(startVersion, endVersion));
        if (listedCommits.isPresent()) {
            return TransactionLogTail.loadNewTailFromCommits(fileSystem, tableLocation, listedCommits.get(), startVersion, endVersion, transactionLogMaxCachedFileSize, parallelReadExecutor.get());
        }
        return TransactionLogTail.loadNewTailWithListing(fileSystem, tableLocation, startVersion, endVersion, transactionLogMaxCachedFileSize, parallelReadExecutor.get());
    }
}
