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
import io.airlift.concurrent.MoreFutures;
import io.trino.filesystem.TrinoFileSystem;
import io.trino.filesystem.TrinoFileSystemFactory;
import io.trino.plugin.deltalake.transactionlog.writer.TransactionFailedException;
import io.trino.spi.security.ConnectorIdentity;
import io.trino.testing.AbstractTestQueryFramework;
import io.trino.testing.QueryRunner;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.Callable;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Future;
import java.util.stream.IntStream;

import static com.google.common.collect.ImmutableList.toImmutableList;
import static com.google.common.collect.ImmutableSet.toImmutableSet;
import static io.trino.plugin.deltalake.DeltaLakeMetadata.checkForConcurrentOptimizeConflicts;
import static io.trino.plugin.deltalake.TestingDeltaLakeUtils.getConnectorService;
import static io.trino.testing.TestingNames.randomNameSuffix;
import static java.util.concurrent.Executors.newFixedThreadPool;
import static java.util.concurrent.TimeUnit.SECONDS;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

public class TestDeltaLakeOptimizeFileLevelConflicts
        extends AbstractTestQueryFramework
{
    @Override
    protected QueryRunner createQueryRunner()
            throws Exception
    {
        return DeltaLakeQueryRunner.builder().build();
    }

    @Test
    public void testConcurrentBlindInsertDoesNotConflict()
    {
        try (TestTable table = createPartitionedTable()) {
            assertUpdate("INSERT INTO " + table.name + " VALUES (3, 10)", 1);
            assertNoConflict(table, getActiveFiles(table.name));
        }
    }

    @Test
    public void testConcurrentNonBlindInsertDoesNotConflict()
    {
        try (TestTable table = createPartitionedTable()) {
            // Reads the whole table, so it is not a blind append, and the default conflict detection rejects it
            assertUpdate("INSERT INTO " + table.name + " SELECT a + 100, part FROM " + table.name, 4);
            assertNoConflict(table, getActiveFiles(table.name));
        }
    }

    @Test
    public void testConcurrentRemoveOfScannedFileConflicts()
    {
        try (TestTable table = createPartitionedTable()) {
            Set<String> scannedFiles = getActiveFiles(table.name, "part = 10");
            // Rewrites the file of partition 10 containing a = 1
            assertUpdate("DELETE FROM " + table.name + " WHERE a = 1", 1);
            assertConflict(table, scannedFiles);
        }
    }

    @Test
    public void testConcurrentRemoveOfScannedFileWithEscapedPartitionValueConflicts()
    {
        String tableName = "test_optimize_conflicts_escaped_" + randomNameSuffix();
        assertUpdate("CREATE TABLE " + tableName + " (a INT, part VARCHAR) WITH (partitioned_by = ARRAY['part'])");
        assertUpdate("INSERT INTO " + tableName + " VALUES (1, 'a b%c')", 1);
        assertUpdate("INSERT INTO " + tableName + " VALUES (2, 'a b%c')", 1);
        try (TestTable table = new TestTable(tableName)) {
            Set<String> scannedFiles = getActiveFiles(table.name);
            assertUpdate("DELETE FROM " + table.name + " WHERE a = 1", 1);
            assertConflict(table, scannedFiles);
        }
    }

    @Test
    public void testConcurrentRemoveOfUnrelatedFileDoesNotConflict()
    {
        try (TestTable table = createPartitionedTable()) {
            Set<String> scannedFiles = getActiveFiles(table.name, "part = 10");
            assertUpdate("DELETE FROM " + table.name + " WHERE part = 20", 2);
            assertNoConflict(table, scannedFiles);
        }
    }

    @Test
    public void testConcurrentDeletionVectorUpdateOfScannedFileConflicts()
    {
        String tableName = "test_optimize_conflicts_dv_" + randomNameSuffix();
        assertUpdate("CREATE TABLE " + tableName + " (a INT) WITH (deletion_vectors_enabled = true)");
        assertUpdate("INSERT INTO " + tableName + " VALUES 1, 2", 2);
        assertUpdate("INSERT INTO " + tableName + " VALUES 3, 4", 2);
        try (TestTable table = new TestTable(tableName)) {
            Set<String> scannedFiles = getActiveFiles(table.name);
            // Removes and re-adds the same path with a deletion vector
            assertUpdate("DELETE FROM " + table.name + " WHERE a = 1", 1);
            assertThat(getActiveFiles(table.name)).isEqualTo(scannedFiles);
            assertConflict(table, scannedFiles);
        }
    }

    @Test
    public void testConcurrentMetadataChangeConflicts()
    {
        try (TestTable table = createPartitionedTable()) {
            assertUpdate("ALTER TABLE " + table.name + " ADD COLUMN b INT");
            assertThatThrownBy(() -> checkConflicts(table, getActiveFiles(table.name)))
                    .isInstanceOf(TransactionFailedException.class)
                    .hasMessageContaining("Metadata changed by concurrent write operation");
        }
    }

    @Test
    public void testFullTableOptimizeWithConcurrentNonBlindInserts()
            throws Exception
    {
        int threads = 3;
        CyclicBarrier barrier = new CyclicBarrier(threads);
        ExecutorService executor = newFixedThreadPool(threads);
        try (TestTable table = createPartitionedTable()) {
            // A single file, so OPTIMIZE leaves partition 30 alone and never conflicts with the INSERTs reading it
            assertUpdate("INSERT INTO " + table.name + " VALUES (21, 30)", 1);
            Set<String> beforeOptimizeFiles = getActiveFiles(table.name, "part IN (10, 20)");
            // Non-blind INSERTs read partition 30 while OPTIMIZE rewrites partitions 10 and 20
            executor.invokeAll(ImmutableList.<Callable<Void>>builder()
                            .add(() -> {
                                barrier.await(10, SECONDS);
                                getQueryRunner().execute("ALTER TABLE " + table.name + " EXECUTE OPTIMIZE");
                                return null;
                            })
                            .add(() -> {
                                barrier.await(10, SECONDS);
                                getQueryRunner().execute("INSERT INTO " + table.name + " SELECT a + 100, 40 FROM " + table.name + " WHERE part = 30");
                                return null;
                            })
                            .add(() -> {
                                barrier.await(10, SECONDS);
                                getQueryRunner().execute("INSERT INTO " + table.name + " SELECT a + 200, 50 FROM " + table.name + " WHERE part = 30");
                                return null;
                            })
                            .build())
                    .forEach(MoreFutures::getDone);

            assertThat(getActiveFiles(table.name)).doesNotContainAnyElementsOf(beforeOptimizeFiles);
            assertThat(query("SELECT a, part FROM " + table.name))
                    .matches("VALUES (1, 10), (2, 10), (11, 20), (12, 20), (21, 30), (121, 40), (221, 50)");
            assertQuery("SELECT count(*) FROM \"" + table.name + "$history\" WHERE operation = 'OPTIMIZE'", "VALUES 1");
        }
        finally {
            executor.shutdownNow();
            assertThat(executor.awaitTermination(10, SECONDS)).isTrue();
        }
    }

    @Test
    public void testConcurrentOptimizeOfSameFiles()
            throws Exception
    {
        int threads = 3;
        CyclicBarrier barrier = new CyclicBarrier(threads);
        ExecutorService executor = newFixedThreadPool(threads);
        try (TestTable table = createPartitionedTable()) {
            List<Future<Boolean>> futures = IntStream.range(0, threads)
                    .mapToObj(_ -> executor.submit(() -> {
                        barrier.await(10, SECONDS);
                        try {
                            getQueryRunner().execute("ALTER TABLE " + table.name + " EXECUTE OPTIMIZE");
                            return true;
                        }
                        catch (RuntimeException e) {
                            return false;
                        }
                    }))
                    .collect(toImmutableList());
            long successes = futures.stream()
                    .map(MoreFutures::getFutureValue)
                    .filter(success -> success)
                    .count();
            assertThat(successes).isGreaterThanOrEqualTo(1);
            assertThat(query("SELECT a, part FROM " + table.name)).matches("VALUES (1, 10), (2, 10), (11, 20), (12, 20)");
        }
        finally {
            executor.shutdownNow();
            assertThat(executor.awaitTermination(10, SECONDS)).isTrue();
        }
    }

    /**
     * Two files in each of partitions 10 and 20.
     */
    private TestTable createPartitionedTable()
    {
        String tableName = "test_optimize_conflicts_" + randomNameSuffix();
        assertUpdate("CREATE TABLE " + tableName + " (a INT, part INT) WITH (partitioned_by = ARRAY['part'])");
        assertUpdate("INSERT INTO " + tableName + " VALUES (1, 10), (11, 20)", 2);
        assertUpdate("INSERT INTO " + tableName + " VALUES (2, 10), (12, 20)", 2);
        return new TestTable(tableName);
    }

    private void assertNoConflict(TestTable table, Set<String> scannedFiles)
    {
        checkConflicts(table, scannedFiles);
    }

    private void assertConflict(TestTable table, Set<String> scannedFiles)
    {
        assertThatThrownBy(() -> checkConflicts(table, scannedFiles))
                .isInstanceOf(TransactionFailedException.class)
                .hasMessage("Conflicting concurrent writes found. Data files rewritten by OPTIMIZE were removed by another concurrent write operation.");
    }

    private void checkConflicts(TestTable table, Set<String> scannedFiles)
    {
        long currentVersion = getCurrentVersion(table.name);
        assertThat(currentVersion).isGreaterThan(table.readVersion);
        Set<DeltaLakeScannedDataFile> scannedDataFiles = scannedFiles.stream()
                .map(path -> new DeltaLakeScannedDataFile(path, ImmutableMap.of(), Optional.empty()))
                .collect(toImmutableSet());
        checkForConcurrentOptimizeConflicts(fileSystem(), table.location, scannedDataFiles, table.readVersion, currentVersion, _ -> false);
    }

    private TrinoFileSystem fileSystem()
    {
        return getConnectorService(getQueryRunner(), TrinoFileSystemFactory.class)
                .create(ConnectorIdentity.ofUser("test"));
    }

    private long getCurrentVersion(String tableName)
    {
        return (long) computeScalar("SELECT max(version) FROM \"" + tableName + "$history\"");
    }

    private Set<String> getActiveFiles(String tableName)
    {
        return getActiveFiles(tableName, "true");
    }

    private Set<String> getActiveFiles(String tableName, String predicate)
    {
        return computeActual("SELECT DISTINCT \"$path\" FROM " + tableName + " WHERE " + predicate).getOnlyColumnAsSet().stream()
                .map(String.class::cast)
                .collect(toImmutableSet());
    }

    /**
     * Captures the table version that a concurrent OPTIMIZE would have read, before the test makes its concurrent commits.
     */
    private final class TestTable
            implements AutoCloseable
    {
        private final String name;
        private final String location;
        private final long readVersion;

        private TestTable(String name)
        {
            this.name = name;
            this.location = ((String) computeScalar("SELECT \"$path\" FROM " + name + " LIMIT 1")).replaceFirst("/(part=[^/]+/)?[^/]+$", "");
            this.readVersion = getCurrentVersion(name);
        }

        @Override
        public void close()
        {
            assertUpdate("DROP TABLE " + name);
        }
    }
}
