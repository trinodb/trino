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

import com.google.common.collect.ImmutableMap;
import io.trino.Session;
import io.trino.testing.AbstractTestQueryFramework;
import io.trino.testing.DistributedQueryRunner;
import io.trino.testing.QueryRunner;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.parallel.Execution;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Map;

import static com.google.common.io.MoreFiles.deleteRecursively;
import static com.google.common.io.RecursiveDeleteOption.ALLOW_INSECURE;
import static io.airlift.testing.Closeables.closeAllSuppress;
import static io.trino.testing.TestingNames.randomNameSuffix;
import static io.trino.testing.TestingSession.testSessionBuilder;
import static org.junit.jupiter.api.parallel.ExecutionMode.SAME_THREAD;

@Execution(SAME_THREAD)
final class TestDeltaLakeTransactionLogCache
        extends AbstractTestQueryFramework
{
    private static final String EXTERNAL_DATA_DIR_NAME = "delta_external_data";

    private Path externalDataDirectory;

    @Override
    protected QueryRunner createQueryRunner()
            throws Exception
    {
        Session session = testSessionBuilder()
                .setCatalog("delta")
                .setSchema("default")
                .build();

        QueryRunner queryRunner = DistributedQueryRunner.builder(session).build();
        try {
            Path baseDataDir = queryRunner.getCoordinator().getBaseDataDir();
            externalDataDirectory = baseDataDir.resolve(EXTERNAL_DATA_DIR_NAME);
            Files.createDirectories(externalDataDirectory);

            queryRunner.installPlugin(new TestingDeltaLakePlugin(baseDataDir));
            Map<String, String> catalogProperties = ImmutableMap.<String, String>builder()
                    .put("hive.metastore", "file")
                    .put("hive.metastore.catalog.dir", "local:///delta_metastore")
                    .buildOrThrow();

            queryRunner.createCatalog("delta", "delta_lake", catalogProperties);
            queryRunner.createCatalog("delta_external", "delta_lake", catalogProperties);

            queryRunner.execute("CREATE SCHEMA delta.default");
            return queryRunner;
        }
        catch (Throwable e) {
            closeAllSuppress(e, queryRunner);
            throw e;
        }
    }

    @Test
    void testRefreshTheFilesCacheWhenTableIsRecreated()
            throws Exception
    {
        String tableName = "test_dl_cached_table_files_refresh_" + randomNameSuffix();
        Path tableDirectory = externalDataDirectory.resolve(tableName);
        String tableLocation = "local:///%s/%s".formatted(EXTERNAL_DATA_DIR_NAME, tableName);
        // Disable delta.load_metadata_from_checksum_file. When it is enabled, the stale cache
        // issue from https://github.com/trinodb/trino/issues/13737 does not reproduce.
        Session withoutChecksumFiles = Session.builder(getSession())
                .setCatalogSessionProperty("delta", "load_metadata_from_checksum_file", "false")
                .build();

        assertUpdate("CREATE TABLE delta.default.%s (col INT) WITH (location = '%s')".formatted(tableName, tableLocation));
        try {
            assertUpdate("INSERT INTO delta.default." + tableName + " VALUES 1", 1);
            assertQuery(withoutChecksumFiles, "SELECT * FROM delta.default." + tableName, "VALUES 1");

            // Recreate the table through a separate catalog to avoid updating delta's active files cache
            assertUpdate("DROP TABLE delta_external.default." + tableName);
            deleteRecursively(tableDirectory, ALLOW_INSECURE);

            assertUpdate("CREATE TABLE delta_external.default.%s (col INT) WITH (location = '%s')".formatted(tableName, tableLocation));
            assertUpdate("INSERT INTO delta_external.default." + tableName + " VALUES 2", 1);

            // TODO https://github.com/trinodb/trino/issues/13737 Fix failure when active files cache is stale
            assertQueryFails(withoutChecksumFiles, "SELECT * FROM delta.default." + tableName, ".*Error opening Hive split.*");

            // Flushing cache resolves the query failure
            assertUpdate("CALL delta.system.flush_metadata_cache(schema_name => 'default', table_name => '" + tableName + "')");
            assertQuery(withoutChecksumFiles, "SELECT * FROM delta.default." + tableName, "VALUES 2");
        }
        finally {
            assertUpdate("DROP TABLE IF EXISTS delta.default." + tableName);
        }
    }

    @Test
    void testAllDataFilesAreLoadedWhenTransactionLogFileAfterTheCachedTableVersionIsMissing()
            throws Exception
    {
        String tableName = "test_dl_cached_table_files_accuracy_" + randomNameSuffix();
        Path tableDirectory = externalDataDirectory.resolve(tableName);
        String tableLocation = "local:///%s/%s".formatted(EXTERNAL_DATA_DIR_NAME, tableName);

        assertUpdate("CREATE TABLE delta.default.%s (col INT) WITH (location = '%s', checkpoint_interval = 10)".formatted(tableName, tableLocation));
        try {
            assertUpdate("INSERT INTO delta.default." + tableName + " VALUES 1", 1);
            assertQuery("SELECT * FROM delta.default." + tableName, "VALUES 1");

            // Perform multiple changes through a separate catalog to avoid updating delta's active files cache
            assertUpdate("DELETE FROM delta_external.default." + tableName, 1);
            // Perform more than 10 commits so a checkpoint is created
            for (int value = 2; value < 13; value++) {
                assertUpdate("INSERT INTO delta_external.default." + tableName + " VALUES " + value, 1);
            }

            // Delete early transaction log JSON files that can be discarded once checkpointed
            Path deltaLogDir = tableDirectory.resolve("_delta_log");
            for (int version = 0; version <= 5; version++) {
                Files.delete(deltaLogDir.resolve("%020d.json".formatted(version)));
            }

            assertQuery("SELECT * FROM delta_external.default." + tableName, "VALUES 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12");
            assertQuery("SELECT * FROM delta.default." + tableName, "VALUES 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12");
        }
        finally {
            assertUpdate("DROP TABLE IF EXISTS delta.default." + tableName);
        }
    }
}
