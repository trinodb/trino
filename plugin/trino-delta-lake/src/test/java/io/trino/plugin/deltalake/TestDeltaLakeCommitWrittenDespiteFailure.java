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
import com.google.common.collect.ImmutableSet;
import io.trino.filesystem.FileIterator;
import io.trino.filesystem.Location;
import io.trino.filesystem.TrinoFileSystem;
import io.trino.filesystem.TrinoFileSystemFactory;
import io.trino.plugin.deltalake.transactionlog.writer.TestingLocalTransactionLogSynchronizer;
import io.trino.plugin.deltalake.transactionlog.writer.TransactionConflictException;
import io.trino.plugin.deltalake.transactionlog.writer.TransactionLogSynchronizerManager;
import io.trino.spi.security.ConnectorIdentity;
import io.trino.testing.AbstractTestQueryFramework;
import io.trino.testing.QueryRunner;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.parallel.Execution;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.util.List;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.Set;
import java.util.function.Supplier;

import static io.trino.plugin.deltalake.TestingDeltaLakeUtils.getConnectorService;
import static io.trino.plugin.deltalake.transactionlog.TransactionLogUtil.getTransactionLogDir;
import static io.trino.plugin.deltalake.transactionlog.TransactionLogUtil.getTransactionLogJsonEntryPath;
import static io.trino.testing.TestingNames.randomNameSuffix;
import static java.nio.charset.StandardCharsets.UTF_8;
import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.parallel.ExecutionMode.SAME_THREAD;

/**
 * A transaction log write can land even though the writer sees it fail, for example when the response is lost.
 * The operation must then finish as committed, without committing again or removing the data files the commit references.
 * When the entry has not landed, the outcome is unknown, so the operation fails but keeps its data files, as the write may still land.
 */
@Execution(SAME_THREAD) // The injected failures apply to the next write of any query
final class TestDeltaLakeCommitWrittenDespiteFailure
        extends AbstractTestQueryFramework
{
    private static final List<Supplier<RuntimeException>> FAILURES = ImmutableList.of(
            // Retried, so the next attempt's conflict check finds the commit.
            // CREATE OR REPLACE TABLE ... AS is not retried, so there the failure handling finds it
            () -> new TransactionConflictException("Transaction log entry written, but reported as a conflict"),
            // Not retried, so the failure handling finds the commit
            () -> new UncheckedIOException(new IOException("Transaction log entry written, but the response was lost")));

    @Override
    protected QueryRunner createQueryRunner()
            throws Exception
    {
        return DeltaLakeQueryRunner.builder().build();
    }

    @AfterEach
    void clearInjectedActions()
    {
        synchronizer().clearInjectedActions();
    }

    @Test
    void testInsert()
    {
        assertCommittedOnce("INSERT INTO %s VALUES (3, 'c')", OptionalLong.of(1), "VALUES (1, 'a'), (2, 'b'), (3, 'c')");
    }

    @Test
    void testUpdate()
    {
        assertCommittedOnce("UPDATE %s SET value = 'updated' WHERE id = 1", OptionalLong.of(1), "VALUES (1, 'updated'), (2, 'b')");
    }

    @Test
    void testMetadataDelete()
    {
        assertCommittedOnce("DELETE FROM %s", OptionalLong.of(2), "SELECT * WHERE false");
    }

    @Test
    void testOptimize()
    {
        assertCommittedOnce("ALTER TABLE %s EXECUTE optimize", OptionalLong.empty(), "VALUES (1, 'a'), (2, 'b')");
    }

    @Test
    void testCreateOrReplaceTableAsSelect()
    {
        assertCommittedOnce("CREATE OR REPLACE TABLE %s AS SELECT * FROM (VALUES (3, 'c')) t(id, value)", OptionalLong.of(1), "VALUES (3, 'c')");
    }

    @Test
    void testInsertLandingOnRetry()
    {
        assertCommittedOnce(Optional.of("INSERT INTO %s VALUES (4, 'd')"), "INSERT INTO %s VALUES (3, 'c')", OptionalLong.of(1), "VALUES (1, 'a'), (2, 'b'), (3, 'c'), (4, 'd')");
    }

    @Test
    void testConcurrentCommitAtTargetVersionConflicts()
            throws IOException
    {
        String tableName = createTable();
        long version = latestVersion(tableName);
        Location tableLocation = tableLocation(tableName);
        Set<Location> dataFiles = listDataFiles(tableLocation);

        synchronizer().beforeNextWrite(() -> getQueryRunner().execute("COMMENT ON TABLE " + tableName + " IS 'concurrent'"));
        assertQueryFails("INSERT INTO " + tableName + " VALUES (3, 'c')", "Failed to write Delta Lake transaction log entry");

        assertThat(latestVersion(tableName)).isEqualTo(version + 1);
        assertQuery("SELECT * FROM " + tableName, "VALUES (1, 'a'), (2, 'b')");
        assertQuery("SELECT comment FROM system.metadata.table_comments WHERE schema_name = CURRENT_SCHEMA AND table_name = '" + tableName + "'", "VALUES 'concurrent'");
        assertThat(listDataFiles(tableLocation))
                .as("data files after losing the target version to another writer")
                .isEqualTo(dataFiles);
        assertUpdate("DROP TABLE " + tableName);
    }

    @Test
    void testCreateOrReplaceTableAsSelectConflictRemovesDataFiles()
            throws IOException
    {
        String tableName = createTable();
        long version = latestVersion(tableName);
        Location tableLocation = tableLocation(tableName);
        Set<Location> dataFiles = listDataFiles(tableLocation);

        synchronizer().beforeNextWrite(() -> {
            throw new TransactionConflictException("Transaction log entry not written, reported as a conflict");
        });
        assertQueryFails("CREATE OR REPLACE TABLE " + tableName + " AS SELECT * FROM (VALUES (3, 'c')) t(id, value)", "Failed to write Delta Lake transaction log entry");

        assertThat(latestVersion(tableName)).isEqualTo(version);
        assertQuery("SELECT * FROM " + tableName, "VALUES (1, 'a'), (2, 'b')");
        assertThat(listDataFiles(tableLocation))
                .as("data files after a write reported as a conflict")
                .isEqualTo(dataFiles);
        assertUpdate("DROP TABLE " + tableName);
    }

    @Test
    void testMalformedEntryAtTargetVersionKeepsDataFiles()
            throws IOException
    {
        String tableName = createTable();
        long version = latestVersion(tableName);
        Location tableLocation = tableLocation(tableName);
        Set<Location> dataFiles = listDataFiles(tableLocation);
        Location entry = getTransactionLogJsonEntryPath(getTransactionLogDir(tableLocation.toString()), version + 1);

        synchronizer().beforeNextWrite(() -> {
            try {
                fileSystem().newOutputFile(entry).createOrOverwrite("{\"commitInfo\":{".getBytes(UTF_8));
            }
            catch (IOException e) {
                throw new UncheckedIOException(e);
            }
        });
        assertQueryFails("INSERT INTO " + tableName + " VALUES (3, 'c')", "Failed to write Delta Lake transaction log entry");

        assertThat(listDataFiles(tableLocation))
                .as("data files after a write whose target version holds a malformed entry")
                .containsAll(dataFiles)
                .hasSizeGreaterThan(dataFiles.size());
        // Remove the malformed entry so the table can be read and dropped
        fileSystem().deleteFile(entry);
        assertThat(latestVersion(tableName)).isEqualTo(version);
        assertQuery("SELECT * FROM " + tableName, "VALUES (1, 'a'), (2, 'b')");
        assertUpdate("DROP TABLE " + tableName);
    }

    @Test
    void testWriteWithUnknownOutcomeKeepsDataFiles()
            throws IOException
    {
        String tableName = createTable();
        long version = latestVersion(tableName);
        Location tableLocation = tableLocation(tableName);
        Set<Location> dataFiles = listDataFiles(tableLocation);

        synchronizer().beforeNextWrite(() -> {
            throw new UncheckedIOException(new IOException("Transaction log entry write timed out"));
        });
        assertQueryFails("INSERT INTO " + tableName + " VALUES (3, 'c')", "Failed to write Delta Lake transaction log entry");

        assertThat(latestVersion(tableName)).isEqualTo(version);
        assertQuery("SELECT * FROM " + tableName, "VALUES (1, 'a'), (2, 'b')");
        assertThat(listDataFiles(tableLocation))
                .as("data files after a write whose outcome is unknown")
                .containsAll(dataFiles)
                .hasSizeGreaterThan(dataFiles.size());
        assertUpdate("DROP TABLE " + tableName);
    }

    private void assertCommittedOnce(String statementFormat, OptionalLong updateCount, String expectedRows)
    {
        assertCommittedOnce(Optional.empty(), statementFormat, updateCount, expectedRows);
    }

    /**
     * @param concurrentStatementFormat a statement that commits at the version the first attempt targets, so the write that lands but fails is the second attempt's
     */
    private void assertCommittedOnce(Optional<String> concurrentStatementFormat, String statementFormat, OptionalLong updateCount, String expectedRows)
    {
        for (Supplier<RuntimeException> failureSupplier : FAILURES) {
            String tableName = createTable();
            long version = latestVersion(tableName);

            RuntimeException failure = failureSupplier.get();
            long landedVersion;
            if (concurrentStatementFormat.isPresent()) {
                String concurrentStatement = concurrentStatementFormat.get().formatted(tableName);
                synchronizer().beforeNextWrite(() -> {
                    getQueryRunner().execute(concurrentStatement);
                    synchronizer().failAfterNextWrite(failure);
                });
                landedVersion = version + 2;
            }
            else {
                synchronizer().failAfterNextWrite(failure);
                landedVersion = version + 1;
            }
            String statement = statementFormat.formatted(tableName);
            if (updateCount.isPresent()) {
                assertUpdate(statement, updateCount.orElseThrow());
            }
            else {
                assertUpdate(statement);
            }

            assertThat(latestVersion(tableName))
                    .as("latest version after a write that landed but failed with %s", failure)
                    .isEqualTo(landedVersion);
            assertQuery("SELECT * FROM " + tableName, expectedRows);
            assertUpdate("DROP TABLE " + tableName);
        }
    }

    /**
     * Creates a table holding two rows in two data files.
     */
    private String createTable()
    {
        String tableName = "test_commit_written_despite_failure_" + randomNameSuffix();
        assertUpdate("CREATE TABLE " + tableName + " AS SELECT * FROM (VALUES (1, 'a')) t(id, value)", 1);
        assertUpdate("INSERT INTO " + tableName + " VALUES (2, 'b')", 1);
        return tableName;
    }

    private long latestVersion(String tableName)
    {
        return (long) computeScalar("SELECT max(version) FROM \"" + tableName + "$history\"");
    }

    private Location tableLocation(String tableName)
    {
        return Location.of((String) computeScalar("SELECT DISTINCT regexp_replace(\"$path\", '/[^/]*$', '') FROM " + tableName));
    }

    private Set<Location> listDataFiles(Location tableLocation)
            throws IOException
    {
        ImmutableSet.Builder<Location> dataFiles = ImmutableSet.builder();
        FileIterator files = fileSystem().listFiles(tableLocation);
        while (files.hasNext()) {
            Location file = files.next().location();
            if (!file.path().contains("/_delta_log/")) {
                dataFiles.add(file);
            }
        }
        return dataFiles.build();
    }

    private TrinoFileSystem fileSystem()
    {
        return getConnectorService(getQueryRunner(), TrinoFileSystemFactory.class)
                .create(ConnectorIdentity.ofUser("test"));
    }

    private TestingLocalTransactionLogSynchronizer synchronizer()
    {
        return (TestingLocalTransactionLogSynchronizer) getConnectorService(getQueryRunner(), TransactionLogSynchronizerManager.class)
                .getSynchronizer("local:///");
    }
}
