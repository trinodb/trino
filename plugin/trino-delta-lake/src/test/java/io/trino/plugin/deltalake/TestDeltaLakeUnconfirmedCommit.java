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

import com.google.common.collect.ImmutableList;
import com.google.inject.multibindings.MapBinder;
import io.trino.Session;
import io.trino.filesystem.FileEntry;
import io.trino.filesystem.FileIterator;
import io.trino.filesystem.ForwardingTrinoFileSystem;
import io.trino.filesystem.Location;
import io.trino.filesystem.TrinoFileSystem;
import io.trino.filesystem.TrinoFileSystemFactory;
import io.trino.filesystem.TrinoInputFile;
import io.trino.filesystem.TrinoOutputFile;
import io.trino.filesystem.TrinoOutputStream;
import io.trino.filesystem.memory.MemoryFileSystem;
import io.trino.memory.context.AggregatedMemoryContext;
import io.trino.plugin.deltalake.transactionlog.writer.AzureTransactionLogSynchronizer;
import io.trino.plugin.deltalake.transactionlog.writer.GcsTransactionLogSynchronizer;
import io.trino.plugin.deltalake.transactionlog.writer.S3ConditionalWriteLogSynchronizer;
import io.trino.plugin.deltalake.transactionlog.writer.S3LockBasedTransactionLogSynchronizer;
import io.trino.plugin.deltalake.transactionlog.writer.TransactionLogSynchronizer;
import io.trino.spi.Plugin;
import io.trino.spi.connector.Connector;
import io.trino.spi.connector.ConnectorContext;
import io.trino.spi.connector.ConnectorFactory;
import io.trino.spi.security.ConnectorIdentity;
import io.trino.testing.AbstractTestQueryFramework;
import io.trino.testing.DistributedQueryRunner;
import io.trino.testing.QueryRunner;
import io.trino.testing.services.junit.SequentialMethods;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;

import java.io.IOException;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.regex.Pattern;

import static com.google.inject.multibindings.MapBinder.newMapBinder;
import static io.trino.plugin.base.util.Closables.closeAllSuppress;
import static io.trino.plugin.deltalake.DeltaLakeConnectorFactory.createConnector;
import static io.trino.plugin.deltalake.DeltaLakeErrorCode.DELTA_LAKE_BAD_WRITE;
import static io.trino.plugin.deltalake.DeltaLakeErrorCode.DELTA_LAKE_COMMIT_STATE_UNKNOWN;
import static io.trino.testing.TestingNames.randomNameSuffix;
import static io.trino.testing.TestingSession.testSessionBuilder;
import static java.nio.charset.StandardCharsets.UTF_8;
import static java.util.Locale.ENGLISH;
import static java.util.Objects.requireNonNull;
import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.TestInstance.Lifecycle.PER_CLASS;

/**
 * Verifies the outcome of a commit when the storage does not confirm the write of the transaction log entry.
 */
@TestInstance(PER_CLASS)
@SequentialMethods // the commit fault is shared
final class TestDeltaLakeUnconfirmedCommit
        extends AbstractTestQueryFramework
{
    private static final List<Statement> STATEMENTS = ImmutableList.of(
            new Statement("INSERT INTO %s VALUES (3, 'c')", "VALUES (1, 'a'), (2, 'b'), (3, 'c')"),
            new Statement("UPDATE %s SET y = 'x' WHERE x = 1", "VALUES (1, 'x'), (2, 'b')"),
            new Statement("DELETE FROM %s WHERE true", "SELECT 1, 'a' WHERE false"),
            new Statement("ALTER TABLE %s EXECUTE optimize", "VALUES (1, 'a'), (2, 'b')"),
            new Statement("CREATE OR REPLACE TABLE %s AS SELECT 9 x, CAST('r' AS varchar) y", "VALUES (9, 'r')"));

    private final CommitFaultFileSystem fileSystem = new CommitFaultFileSystem();

    @Override
    protected QueryRunner createQueryRunner()
            throws Exception
    {
        QueryRunner queryRunner = DistributedQueryRunner.builder(testSessionBuilder().build())
                .setWorkerCount(0)
                .build();
        try {
            queryRunner.installPlugin(new CommitFaultPlugin(fileSystem));
            for (Storage storage : Storage.values()) {
                queryRunner.createCatalog(storage.catalogName(), "delta_lake", Map.of(
                        "hive.metastore", "file",
                        "hive.metastore.catalog.dir", "memory:///" + storage.catalogName(),
                        "delta.enable-non-concurrent-writes", "true"));
                queryRunner.execute("CREATE SCHEMA " + storage.catalogName() + ".test_schema");
            }
        }
        catch (Throwable e) {
            closeAllSuppress(e, queryRunner);
            throw e;
        }
        return queryRunner;
    }

    @Test
    void testEntryStored()
            throws Exception
    {
        for (Storage storage : Storage.values()) {
            for (CommitFault fault : List.of(CommitFault.RETRY_AFTER_LOST_RESPONSE, CommitFault.LOST_RESPONSE)) {
                for (Statement statement : STATEMENTS) {
                    Session session = session(storage);
                    String tableName = createTable(session);
                    executeWithFault(session, statement.sql().formatted(tableName), fault);
                    assertTable(session, tableName, statement.expectedRows(), 4);
                }
            }
        }
    }

    @Test
    void testEntryStoredButUnreadable()
            throws Exception
    {
        // The query fails, but must not delete the files the table already uses
        assertThat(DELTA_LAKE_COMMIT_STATE_UNKNOWN.toErrorCode().isFatal()).isTrue();
        for (Storage storage : Storage.values()) {
            for (Statement statement : STATEMENTS) {
                Session session = session(storage);
                String tableName = createTable(session);
                fileSystem.injectFault(CommitFault.LOST_RESPONSE_AND_UNREADABLE);
                assertThat(query(session, statement.sql().formatted(tableName)))
                        .failure().hasErrorCode(DELTA_LAKE_COMMIT_STATE_UNKNOWN);
                fileSystem.clearFault();
                assertTable(session, tableName, statement.expectedRows(), 4);
            }
        }
    }

    @Test
    void testEntryNotStored()
            throws Exception
    {
        for (Storage storage : List.of(Storage.S3, Storage.S3_LOCK, Storage.GCS)) {
            assertCommitStateUnknown(storage, CommitFault.NOT_STORED);
        }

        // The entry can no longer appear once the temporary file is deleted, so the commit is retried
        Session session = session(Storage.AZURE);
        String tableName = createTable(session);
        executeWithFault(session, "INSERT INTO " + tableName + " VALUES (3, 'c')", CommitFault.NOT_STORED);
        assertTable(session, tableName, "VALUES (1, 'a'), (2, 'b'), (3, 'c')", 4);

        assertCommitStateUnknown(Storage.AZURE, CommitFault.NOT_STORED_AND_TEMPORARY_FILE_NOT_DELETED);
    }

    private void assertCommitStateUnknown(Storage storage, CommitFault fault)
            throws Exception
    {
        Session session = session(storage);
        String tableName = createTable(session);
        int dataFiles = countDataFiles(storage, tableName);
        fileSystem.injectFault(fault);
        assertThat(query(session, "INSERT INTO " + tableName + " VALUES (3, 'c')"))
                .failure().hasErrorCode(DELTA_LAKE_COMMIT_STATE_UNKNOWN);
        fileSystem.clearFault();
        assertTable(session, tableName, "VALUES (1, 'a'), (2, 'b')", 3);
        // The write may still complete later
        assertThat(countDataFiles(storage, tableName)).isEqualTo(dataFiles + 1);
    }

    @Test
    void testEntryStoredByAnotherWriter()
            throws Exception
    {
        for (Storage storage : List.of(Storage.S3, Storage.GCS, Storage.AZURE)) {
            Session session = session(storage);

            String tableName = createTable(session);
            executeWithFault(session, "INSERT INTO " + tableName + " VALUES (3, 'c')", CommitFault.ANOTHER_WRITER);
            assertTable(session, tableName, "VALUES (1, 'a'), (2, 'b'), (3, 'c')", 5);

            tableName = createTable(session);
            int dataFiles = countDataFiles(storage, tableName);
            fileSystem.injectFault(CommitFault.ANOTHER_WRITER_CHANGING_PROTOCOL);
            assertThat(query(session, "INSERT INTO " + tableName + " VALUES (3, 'c')"))
                    .failure().hasErrorCode(DELTA_LAKE_BAD_WRITE)
                    .hasStackTraceContaining("Protocol changed by concurrent write operation");
            fileSystem.clearFault();
            assertTable(session, tableName, "VALUES (1, 'a'), (2, 'b')", 4);
            assertThat(countDataFiles(storage, tableName)).isEqualTo(dataFiles);
        }
    }

    private static Session session(Storage storage)
    {
        return testSessionBuilder()
                .setCatalog(storage.catalogName())
                .setSchema("test_schema")
                .build();
    }

    private String createTable(Session session)
    {
        fileSystem.reset(); // a failed test may have left a fault
        String tableName = "test_unconfirmed_commit_" + randomNameSuffix();
        assertUpdate(session, "CREATE TABLE " + tableName + " (x integer, y varchar)");
        assertUpdate(session, "INSERT INTO " + tableName + " VALUES (1, 'a')", 1);
        assertUpdate(session, "INSERT INTO " + tableName + " VALUES (2, 'b')", 1);
        return tableName;
    }

    private void executeWithFault(Session session, String sql, CommitFault fault)
    {
        fileSystem.injectFault(fault);
        getQueryRunner().execute(session, sql);
        fileSystem.clearFault();
    }

    private void assertTable(Session session, String tableName, String expectedRows, long expectedCommits)
    {
        assertThat(query(session, "SELECT x, CAST(y AS varchar) FROM " + tableName))
                .skippingTypesCheck()
                .matches(expectedRows);
        assertThat(computeScalar(session, "SELECT count(*) FROM \"" + tableName + "$history\"")).isEqualTo(expectedCommits);
    }

    private int countDataFiles(Storage storage, String tableName)
            throws IOException
    {
        int count = 0;
        FileIterator files = fileSystem.listFiles(Location.of("memory:///" + storage.catalogName() + "/test_schema/"));
        while (files.hasNext()) {
            FileEntry file = files.next();
            if (file.location().path().contains(tableName) && !file.location().path().contains("/_delta_log/") && !file.location().path().contains("/.trinoSchema/")) {
                count++;
            }
        }
        return count;
    }

    private record Statement(String sql, String expectedRows) {}

    private enum Storage
    {
        S3(S3ConditionalWriteLogSynchronizer.class),
        S3_LOCK(S3LockBasedTransactionLogSynchronizer.class),
        GCS(GcsTransactionLogSynchronizer.class),
        AZURE(AzureTransactionLogSynchronizer.class);

        private final Class<? extends TransactionLogSynchronizer> synchronizer;

        Storage(Class<? extends TransactionLogSynchronizer> synchronizer)
        {
            this.synchronizer = synchronizer;
        }

        public String catalogName()
        {
            return name().toLowerCase(ENGLISH);
        }
    }

    private enum CommitFault
    {
        /**
         * The entry is stored, the response is lost, and the storage client retries the request.
         */
        RETRY_AFTER_LOST_RESPONSE,
        /**
         * The entry is stored, but the storage client reports a failure.
         */
        LOST_RESPONSE,
        LOST_RESPONSE_AND_UNREADABLE,
        NOT_STORED,
        NOT_STORED_AND_TEMPORARY_FILE_NOT_DELETED,
        ANOTHER_WRITER,
        ANOTHER_WRITER_CHANGING_PROTOCOL,
    }

    private record CommitFaultPlugin(TrinoFileSystem fileSystem)
            implements Plugin
    {
        private CommitFaultPlugin
        {
            requireNonNull(fileSystem, "fileSystem is null");
        }

        @Override
        public Iterable<ConnectorFactory> getConnectorFactories()
        {
            return ImmutableList.of(new ConnectorFactory()
            {
                @Override
                public String getName()
                {
                    return "delta_lake";
                }

                @Override
                public Connector create(String catalogName, Map<String, String> config, ConnectorContext context)
                {
                    return createConnector(catalogName, config, context, Optional.empty(), binder -> {
                        newMapBinder(binder, String.class, TrinoFileSystemFactory.class)
                                .addBinding("memory").toInstance(new TrinoFileSystemFactory()
                                {
                                    @Override
                                    public TrinoFileSystem create(ConnectorIdentity identity)
                                    {
                                        return fileSystem;
                                    }
                                });
                        MapBinder<String, TransactionLogSynchronizer> synchronizers = newMapBinder(binder, String.class, TransactionLogSynchronizer.class);
                        synchronizers.addBinding("memory").to(Storage.valueOf(catalogName.toUpperCase(ENGLISH)).synchronizer);
                    });
                }
            });
        }
    }

    private static class CommitFaultFileSystem
            extends ForwardingTrinoFileSystem
    {
        private static final Pattern LOG_ENTRY = Pattern.compile(".*/_delta_log/\\d{20}\\.json");

        private static final String OTHER_COMMIT =
                """
                {"commitInfo":{"version":3,"timestamp":1,"userId":"other","userName":"other","operation":"WRITE","operationParameters":{"queryId":"other"},"clusterId":"other","readVersion":2,"isolationLevel":"WriteSerializable","isBlindAppend":true}}
                """;
        private static final String OTHER_PROTOCOL =
                """
                {"protocol":{"minReaderVersion":1,"minWriterVersion":2}}
                """;

        private volatile Optional<CommitFault> pendingFault = Optional.empty();
        private volatile boolean unreadable;
        private volatile boolean undeletable;

        public CommitFaultFileSystem()
        {
            super(new MemoryFileSystem());
        }

        public void injectFault(CommitFault fault)
        {
            reset();
            pendingFault = Optional.of(fault);
        }

        public void clearFault()
        {
            assertThat(pendingFault).as("fault was not triggered").isEmpty();
            reset();
        }

        public void reset()
        {
            pendingFault = Optional.empty();
            unreadable = false;
            undeletable = false;
        }

        @Override
        public TrinoInputFile newInputFile(Location location)
        {
            if (unreadable && isLogEntry(location)) {
                throw new RuntimeException("Injected read failure");
            }
            return super.newInputFile(location);
        }

        @Override
        public void deleteFile(Location location)
                throws IOException
        {
            if (undeletable) {
                throw new IOException("Injected delete failure");
            }
            super.deleteFile(location);
        }

        @Override
        public void renameFile(Location source, Location target)
                throws IOException
        {
            commit(target, () -> super.renameFile(source, target));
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
                    commit(location, () -> outputFile.createOrOverwrite(data));
                }

                @Override
                public void createExclusive(byte[] data)
                        throws IOException
                {
                    commit(location, () -> outputFile.createExclusive(data));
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
                    return location;
                }
            };
        }

        private void commit(Location location, IoRunnable write)
                throws IOException
        {
            if (pendingFault.isEmpty() || !isLogEntry(location)) {
                write.run();
                return;
            }
            CommitFault fault = pendingFault.orElseThrow();
            pendingFault = Optional.empty();
            switch (fault) {
                case RETRY_AFTER_LOST_RESPONSE -> {
                    write.run();
                    write.run();
                }
                case LOST_RESPONSE -> {
                    write.run();
                    throw new IOException("Injected lost response");
                }
                case LOST_RESPONSE_AND_UNREADABLE -> {
                    write.run();
                    unreadable = true;
                    throw new IOException("Injected lost response");
                }
                case NOT_STORED -> throw new IOException("Injected write failure");
                case NOT_STORED_AND_TEMPORARY_FILE_NOT_DELETED -> {
                    undeletable = true;
                    throw new IOException("Injected write failure");
                }
                case ANOTHER_WRITER -> {
                    super.newOutputFile(location).createExclusive(OTHER_COMMIT.getBytes(UTF_8));
                    write.run();
                }
                case ANOTHER_WRITER_CHANGING_PROTOCOL -> {
                    super.newOutputFile(location).createExclusive((OTHER_COMMIT + OTHER_PROTOCOL).getBytes(UTF_8));
                    write.run();
                }
            }
        }

        private static boolean isLogEntry(Location location)
        {
            return LOG_ENTRY.matcher(location.toString()).matches();
        }
    }

    private interface IoRunnable
    {
        void run()
                throws IOException;
    }
}
