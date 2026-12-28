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
import com.google.common.collect.ImmutableMap;
import io.trino.Session;
import io.trino.execution.QueryInfo;
import io.trino.filesystem.FileIterator;
import io.trino.filesystem.ForwardingTrinoFileSystem;
import io.trino.filesystem.Location;
import io.trino.filesystem.TrinoFileSystem;
import io.trino.filesystem.TrinoFileSystemFactory;
import io.trino.filesystem.TrinoInputFile;
import io.trino.filesystem.TrinoOutputFile;
import io.trino.filesystem.memory.MemoryFileSystem;
import io.trino.plugin.deltalake.transactionlog.writer.S3ConditionalWriteLogSynchronizer;
import io.trino.plugin.deltalake.transactionlog.writer.TransactionLogSynchronizer;
import io.trino.spi.Plugin;
import io.trino.spi.connector.Connector;
import io.trino.spi.connector.ConnectorContext;
import io.trino.spi.connector.ConnectorFactory;
import io.trino.testing.AbstractTestQueryFramework;
import io.trino.testing.DistributedQueryRunner;
import io.trino.testing.QueryRunner;
import io.trino.testing.QueryRunner.MaterializedResultWithPlan;
import io.trino.testing.services.junit.SequentialMethods;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import java.util.regex.Pattern;

import static com.google.inject.multibindings.MapBinder.newMapBinder;
import static io.trino.plugin.base.util.Closables.closeAllSuppress;
import static io.trino.plugin.deltalake.DeltaLakeConnectorFactory.createConnector;
import static io.trino.testing.TestingNames.randomNameSuffix;
import static io.trino.testing.TestingSession.testSessionBuilder;
import static java.nio.file.Files.createTempDirectory;
import static java.util.Objects.requireNonNull;
import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.TestInstance.Lifecycle.PER_CLASS;

/**
 * Task retries re-run the finish step of a write after a failure inside the connector's commit.
 */
@TestInstance(PER_CLASS)
@SequentialMethods // the failure injection state is shared by all tests
final class TestDeltaLakeFinishRetry
        extends AbstractTestQueryFramework
{
    private static final Pattern LOG_ENTRY = Pattern.compile(".*/_delta_log/\\d{20}\\.json");
    private static final Pattern TRANSACTION_LOG = Pattern.compile(".*/_delta_log/?");
    private static final Pattern CHECKPOINT = Pattern.compile(".*/_delta_log/\\d{20}\\.checkpoint\\.parquet");
    private static final Pattern STATISTICS_FILE = Pattern.compile(".*/_trino_meta/extended_stats\\.json");

    private final FlakyFileSystem fileSystem = new FlakyFileSystem();

    @Override
    protected QueryRunner createQueryRunner()
            throws Exception
    {
        QueryRunner queryRunner = DistributedQueryRunner.builder(testSessionBuilder().setCatalog("delta").setSchema("test_schema").build())
                .setExtraProperties(ImmutableMap.<String, String>builder()
                        .put("retry-policy", "TASK")
                        .put("retry-initial-delay", "0s")
                        .put("fault-tolerant-execution-task-memory", "1GB")
                        .buildOrThrow())
                .withExchange("filesystem", ImmutableMap.of("exchange.base-directories", createTempDirectory("delta_finish_retry_exchange").toString()))
                .build();
        try {
            queryRunner.installPlugin(new FlakyFileSystemPlugin(fileSystem));
            queryRunner.createCatalog("delta", "delta_lake", ImmutableMap.<String, String>builder()
                    .put("hive.metastore", "file")
                    .put("hive.metastore.catalog.dir", "memory:///")
                    .put("delta.enable-non-concurrent-writes", "true")
                    .put("delta.table-statistics.cache-ttl", "0s")
                    .buildOrThrow());
            queryRunner.execute("CREATE SCHEMA test_schema");
        }
        catch (Throwable e) {
            closeAllSuppress(e, queryRunner);
            throw e;
        }
        return queryRunner;
    }

    @Test
    void testInsertRetriedAfterCommitFailure()
    {
        String tableName = createTable("");
        assertRetried("INSERT INTO " + tableName + " VALUES 4, 5");
        assertTable(tableName, "VALUES 1, 2, 3, 4, 5", 4);
    }

    @Test
    void testUpdateRetriedAfterCommitFailure()
    {
        String tableName = createTable("WITH (change_data_feed_enabled = true)");
        assertRetried("UPDATE " + tableName + " SET x = x + 10 WHERE x = 2");
        assertTable(tableName, "VALUES 1, 12, 3", 4);
        assertThat(query("SELECT x, _change_type FROM TABLE(system.table_changes(schema_name => 'test_schema', table_name => '" + tableName + "', since_version => 2))"))
                .skippingTypesCheck()
                .matches("VALUES (2, 'update_preimage'), (12, 'update_postimage')");
    }

    @Test
    void testDeleteRetriedAfterCommitFailure()
    {
        String tableName = createTable("WITH (deletion_vectors_enabled = true)");
        assertRetried("DELETE FROM " + tableName + " WHERE x = 2");
        assertTable(tableName, "VALUES 1, 3", 4);
    }

    @Test
    void testOptimizeRetriedAfterCommitFailure()
    {
        String tableName = createTable("");
        assertRetried("ALTER TABLE " + tableName + " EXECUTE optimize");
        assertTable(tableName, "VALUES 1, 2, 3", 4);
    }

    @Test
    void testCreateTableAsSelectRetriedAfterCommitFailure()
    {
        String tableName = "test_finish_retry_" + randomNameSuffix();
        assertRetried("CREATE TABLE " + tableName + " AS SELECT * FROM (VALUES 7, 8) t(x)");
        assertTable(tableName, "VALUES 7, 8", 1);
    }

    @Test
    void testCreateOrReplaceTableAsSelectRetriedAfterCommitFailure()
    {
        String tableName = createTable("");
        assertRetried("CREATE OR REPLACE TABLE " + tableName + " AS SELECT * FROM (VALUES 7, 8) t(x)");
        assertTable(tableName, "VALUES 7, 8", 4);
    }

    @Test
    void testInsertRetriedAfterStatisticsReadFailure()
    {
        String tableName = createTable("");
        // The first attempt has committed, so the second one must not commit again
        fileSystem.failStatisticsReadAfterCommit();
        assertRecovered("INSERT INTO " + tableName + " VALUES 4, 5");
        assertTable(tableName, "VALUES 1, 2, 3, 4, 5", 4);
        assertThat(query("SHOW STATS FOR " + tableName))
                .result()
                .projected("column_name", "distinct_values_count")
                .skippingTypesCheck()
                .matches("VALUES ('x', 5e0), (null, null)");

        fileSystem.failStatisticsReadAfterCommit();
        assertRecovered("INSERT INTO " + tableName + " SELECT x + 10 FROM " + tableName);
        assertTable(tableName, "VALUES 1, 2, 3, 4, 5, 11, 12, 13, 14, 15", 5);
    }

    @Test
    void testCreateTableAsSelectRetriedAfterStatisticsReadFailure()
    {
        String tableName = "test_finish_retry_" + randomNameSuffix();
        fileSystem.failStatisticsReadAfterCommit();
        assertRecovered("CREATE TABLE " + tableName + " AS SELECT * FROM (VALUES 7, 8) t(x)");
        assertTable(tableName, "VALUES 7, 8", 1);
    }

    @Test
    void testCreateTableAsSelectRetriedAfterFailedCleanup()
    {
        String tableName = "test_finish_retry_" + randomNameSuffix();
        fileSystem.failStatisticsReadAfterCommit();
        fileSystem.failDirectoryDelete();
        // The first attempt has committed but the table is not in the metastore, so a retry must not report success without creating it
        assertUpdate("CREATE TABLE " + tableName + " AS SELECT * FROM (VALUES 7, 8) t(x)", 2);
        fileSystem.assertFailed();
        assertTable(tableName, "VALUES 7, 8", 1);
    }

    @Test
    void testCreateOrReplaceTableAsSelectRetriedAfterStatisticsReadFailure()
    {
        String tableName = createTable("");
        fileSystem.failStatisticsReadAfterCommit();
        // The first attempt has committed, so the second one finds a conflict
        assertQueryFails("CREATE OR REPLACE TABLE " + tableName + " AS SELECT * FROM (VALUES 7, 8) t(x)", "Failed to write Delta Lake transaction log entry");
        fileSystem.assertFailed();
        assertTable(tableName, "VALUES 7, 8", 4);
    }

    @Test
    void testMergeRetriedAfterCheckpointError()
    {
        String tableName = createTable("WITH (checkpoint_interval = 1)");
        fileSystem.failCheckpoint();
        assertRecovered("MERGE INTO " + tableName + " t USING (VALUES 2, 4) s(x) ON t.x = s.x WHEN MATCHED THEN DELETE WHEN NOT MATCHED THEN INSERT VALUES (s.x)");
        assertTable(tableName, "VALUES 1, 3, 4", 4);
    }

    @Test
    void testOptimizeRetriedAfterCheckpointError()
    {
        String tableName = createTable("");
        fileSystem.failCheckpoint();
        assertQueryFails("ALTER TABLE " + tableName + " EXECUTE optimize", "OPTIMIZE has already been committed");
        fileSystem.assertFailed();
        assertTable(tableName, "VALUES 1, 2, 3", 4);
    }

    @Test
    void testFilesDeletedWithoutRetries()
            throws Exception
    {
        Session noRetries = Session.builder(getSession())
                .setSystemProperty("retry_policy", "NONE")
                .build();
        String tableName = createTable("");
        int dataFiles = countDataFiles(tableName);
        fileSystem.failCommit();
        assertQueryFails(noRetries, "INSERT INTO " + tableName + " VALUES 4, 5", "Failed to write Delta Lake transaction log entry");
        fileSystem.assertFailed();
        assertTable(tableName, "VALUES 1, 2, 3", 3);
        assertThat(countDataFiles(tableName)).isEqualTo(dataFiles);
    }

    private String createTable(String properties)
    {
        String tableName = "test_finish_retry_" + randomNameSuffix();
        assertUpdate("CREATE TABLE " + tableName + " (x integer) " + properties);
        assertUpdate("INSERT INTO " + tableName + " VALUES 1, 2", 2);
        assertUpdate("INSERT INTO " + tableName + " VALUES 3", 1);
        return tableName;
    }

    // Fails the first write of a transaction log entry and expects the query to recover through a task retry
    private void assertRetried(String sql)
    {
        fileSystem.failCommit();
        assertRecovered(sql);
    }

    private void assertRecovered(String sql)
    {
        MaterializedResultWithPlan result = getDistributedQueryRunner().executeWithPlan(getSession(), sql);
        fileSystem.assertFailed();
        QueryInfo queryInfo = getDistributedQueryRunner().getCoordinator().getFullQueryInfo(result.queryId());
        assertThat(queryInfo.getQueryStats().getFailedTasks()).isEqualTo(1);
    }

    private void assertTable(String tableName, String expectedRows, long expectedCommits)
    {
        assertThat(query("SELECT x FROM " + tableName)).matches(expectedRows);
        assertThat(computeScalar("SELECT count(*) FROM \"" + tableName + "$history\"")).isEqualTo(expectedCommits);
    }

    private int countDataFiles(String tableName)
            throws IOException
    {
        int count = 0;
        FileIterator files = fileSystem.listFiles(Location.of("memory:///test_schema/"));
        while (files.hasNext()) {
            String path = files.next().location().path();
            if (path.contains(tableName) && !path.contains("/_") && !path.contains("/.")) {
                count++;
            }
        }
        return count;
    }

    private record FlakyFileSystemPlugin(TrinoFileSystem fileSystem)
            implements Plugin
    {
        private FlakyFileSystemPlugin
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
                                .addBinding("memory").toInstance(_ -> fileSystem);
                        newMapBinder(binder, String.class, TransactionLogSynchronizer.class)
                                .addBinding("memory").to(S3ConditionalWriteLogSynchronizer.class);
                    });
                }
            });
        }
    }

    private static class FlakyFileSystem
            extends ForwardingTrinoFileSystem
    {
        // Next file whose read or write fails, cleared once it has failed
        private final AtomicReference<Pattern> readToFail = new AtomicReference<>();
        private final AtomicReference<Pattern> writeToFail = new AtomicReference<>();
        // Next file whose read fails once a transaction log entry is written
        private final AtomicReference<Pattern> readToFailAfterCommit = new AtomicReference<>();
        private final AtomicReference<Pattern> directoryDeleteToFail = new AtomicReference<>();
        private final AtomicBoolean checkpointToFail = new AtomicBoolean();

        public FlakyFileSystem()
        {
            super(new MemoryFileSystem());
        }

        public void failCommit()
        {
            writeToFail.set(LOG_ENTRY);
        }

        public void failStatisticsReadAfterCommit()
        {
            // Planning reads the statistics too
            readToFailAfterCommit.set(STATISTICS_FILE);
        }

        public void failCheckpoint()
        {
            checkpointToFail.set(true);
        }

        public void failDirectoryDelete()
        {
            directoryDeleteToFail.set(TRANSACTION_LOG);
        }

        public void assertFailed()
        {
            assertThat(checkpointToFail.getAndSet(false)).isFalse();
            assertThat(directoryDeleteToFail.getAndSet(null)).isNull();
            assertThat(readToFailAfterCommit.getAndSet(null)).isNull();
            assertThat(readToFail.getAndSet(null)).isNull();
            assertThat(writeToFail.getAndSet(null)).isNull();
        }

        @Override
        public void deleteDirectory(Location location)
                throws IOException
        {
            failOnce(directoryDeleteToFail, location);
            super.deleteDirectory(location);
        }

        @Override
        public TrinoInputFile newInputFile(Location location)
        {
            failOnce(readToFail, location);
            return super.newInputFile(location);
        }

        @Override
        public TrinoOutputFile newOutputFile(Location location)
        {
            failOnce(writeToFail, location);
            if (CHECKPOINT.matcher(location.toString()).matches() && checkpointToFail.compareAndSet(true, false)) {
                // The connector ignores exceptions from writing a checkpoint
                throw new AssertionError("Simulated error for " + location);
            }
            if (LOG_ENTRY.matcher(location.toString()).matches()) {
                readToFail.set(readToFailAfterCommit.getAndSet(null));
            }
            return super.newOutputFile(location);
        }

        private static void failOnce(AtomicReference<Pattern> fileToFail, Location location)
        {
            Pattern file = fileToFail.get();
            if (file != null && file.matcher(location.toString()).matches() && fileToFail.compareAndSet(file, null)) {
                throw new UncheckedIOException(new IOException("Simulated failure for " + location));
            }
        }
    }
}
