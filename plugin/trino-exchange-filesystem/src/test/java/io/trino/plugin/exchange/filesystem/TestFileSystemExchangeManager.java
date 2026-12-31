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
package io.trino.plugin.exchange.filesystem;

import com.google.common.collect.ImmutableList;
import com.google.common.util.concurrent.ListenableFuture;
import io.airlift.bootstrap.LifeCycleManager;
import io.trino.plugin.exchange.filesystem.local.LocalFileSystemExchangeStorage;
import io.trino.spi.QueryId;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.net.URI;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Optional;

import static com.google.common.util.concurrent.Futures.immediateFailedFuture;
import static io.airlift.concurrent.MoreFutures.getFutureValue;
import static io.airlift.tracing.Tracing.noopTracer;
import static io.trino.plugin.exchange.filesystem.FileSystemExchange.extractQueryId;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

final class TestFileSystemExchangeManager
{
    @Test
    void testDeleteOrphanedDataContinuesAfterFailure(@TempDir Path baseDirectory)
            throws Exception
    {
        QueryId failingQueryId = QueryId.valueOf("failing_query");
        QueryId activeQueryId = QueryId.valueOf("active_query");
        Path failingDirectory = createExchangeDirectory(baseDirectory, "aaaaaa.failing_query.exchange.0");
        Path firstOrphanedDirectory = createExchangeDirectory(baseDirectory, "bbbbbb.orphaned_query_1.exchange.0");
        Path secondOrphanedDirectory = createExchangeDirectory(baseDirectory, "cccccc.orphaned_query_2.exchange.0");
        Path activeDirectory = createExchangeDirectory(baseDirectory, "dddddd.active_query.exchange.0");

        FileSystemExchangeStorage storage = new LocalFileSystemExchangeStorage()
        {
            @Override
            public ListenableFuture<Void> deleteRecursively(List<URI> directories)
            {
                if (directories.stream().anyMatch(directory -> extractQueryId(directory).equals(Optional.of(failingQueryId)))) {
                    return immediateFailedFuture(new IOException("delete failed"));
                }
                return super.deleteRecursively(directories);
            }
        };
        FileSystemExchangeManager exchangeManager = new FileSystemExchangeManager(
                new LifeCycleManager("exchange-manager", ImmutableList.of(), null),
                storage,
                new FileSystemExchangeStats(),
                new FileSystemExchangeConfig()
                        .setBaseDirectories(baseDirectory.toUri().toString())
                        .setExchangeFileListingParallelism(1),
                noopTracer());
        try {
            assertThatThrownBy(() -> getFutureValue(exchangeManager.deleteOrphanedData(queryId -> !queryId.equals(activeQueryId))))
                    .hasMessageStartingWith("Failed to delete orphaned exchange data in ")
                    .cause()
                    .hasMessage("Failed to delete orphaned exchange directories in 1 of 3 batches")
                    .cause()
                    .isInstanceOf(IOException.class)
                    .hasMessage("delete failed");
        }
        finally {
            exchangeManager.destroy();
        }

        assertThat(failingDirectory).exists();
        assertThat(firstOrphanedDirectory).doesNotExist();
        assertThat(secondOrphanedDirectory).doesNotExist();
        assertThat(activeDirectory).exists();
    }

    private static Path createExchangeDirectory(Path baseDirectory, String directoryName)
            throws IOException
    {
        Path directory = baseDirectory.resolve(directoryName);
        Files.createDirectories(directory.resolve("0"));
        Files.writeString(directory.resolve("0").resolve("0_0.data"), "data");
        return directory;
    }
}
