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
package io.trino.plugin.hive;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import io.trino.filesystem.Location;
import io.trino.testing.AbstractTestQueryFramework;
import io.trino.testing.MaterializedResult;
import io.trino.testing.QueryRunner;
import org.intellij.lang.annotations.Language;
import org.junit.jupiter.api.Test;

import java.io.File;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.UUID;

import static io.trino.testing.QueryAssertions.assertEqualsIgnoreOrder;
import static io.trino.testing.TestingNames.randomNameSuffix;
import static io.trino.tpch.TpchTable.CUSTOMER;
import static io.trino.tpch.TpchTable.ORDERS;
import static java.lang.String.format;
import static java.nio.file.Files.createTempDirectory;
import static org.assertj.core.api.Assertions.assertThat;

public class TestHiveCreateExternalTable
        extends AbstractTestQueryFramework
{
    @Override
    protected QueryRunner createQueryRunner()
            throws Exception
    {
        return HiveQueryRunner.builder()
                .setHiveProperties(ImmutableMap.of("hive.non-managed-table-writes-enabled", "true"))
                .addHiveProperty("fs.hadoop.enabled", "true")
                .setInitialTables(ImmutableList.of(ORDERS, CUSTOMER))
                .build();
    }

    @Test
    public void testCreateExternalTableWithData()
    {
        Location tempDir = Location.of("local:///temp_" + UUID.randomUUID());
        @Language("SQL") String createTableSql = format(
                "" +
                        "CREATE TABLE test_create_external " +
                        "WITH (external_location = '%s') AS " +
                        "SELECT * FROM tpch.tiny.nation",
                tempDir);

        assertUpdate(createTableSql, 25);

        MaterializedResult expected = computeActual("SELECT * FROM tpch.tiny.nation");
        MaterializedResult actual = computeActual("SELECT * FROM test_create_external");
        assertEqualsIgnoreOrder(actual.getMaterializedRows(), expected.getMaterializedRows());

        MaterializedResult result = computeActual("SELECT DISTINCT regexp_replace(\"$path\", '/[^/]*$', '/') FROM test_create_external");
        String tablePath = (String) result.getOnlyValue();
        assertThat(tablePath).startsWith(tempDir.toString());

        assertQueryFails("DELETE FROM test_create_external", "Cannot delete from non-managed Hive table");
        assertQuery("SELECT count(*) FROM test_create_external", "VALUES 25");

        assertUpdate("DROP TABLE test_create_external");
    }

    @Test
    public void testCreateExternalTableAsWithExistingDirectory()
            throws IOException
    {
        Path tempDir = createTempDirectory(null);

        @Language("SQL") String createTableSql = format(
                "" +
                        "CREATE TABLE test_create_external_exists " +
                        "WITH (external_location = '%s') AS " +
                        "SELECT * FROM tpch.tiny.nation",
                tempDir.toUri().toASCIIString());

        assertQueryFails(createTableSql, "Target directory for table '.*' already exists:.*");
    }

    @Test
    public void testCreateExternalTableOnNonExistingPath()
    {
        Location tempDir = Location.of("local:///temp_" + UUID.randomUUID());
        String tableName = "test_create_external_non_exists_" + randomNameSuffix();

        @Language("SQL") String createTableSql = format(
                """
                CREATE TABLE %s.%s.%s (
                   col1 varchar,
                   col2 varchar
                )
                WITH (
                   external_location = '%s',
                   format = 'TEXTFILE'
                )\
                """,
                getSession().getCatalog().get(),
                getSession().getSchema().get(),
                tableName,
                tempDir);

        assertUpdate(createTableSql);
        String actual = (String) computeScalar("SHOW CREATE TABLE " + tableName);
        assertThat(actual).isEqualTo(createTableSql);
        assertUpdate("DROP TABLE " + tableName);
    }

    @Test
    public void testCreateExternalTableAsSelectWithMissingSchemaDirectory()
            throws IOException
    {
        Path schemaDir = createTempDirectory("missing_schema_dir_");
        String schemaName = "schema_missing_dir_" + randomNameSuffix();
        String tableName = "ext_table_missing_schema_dir_" + randomNameSuffix();
        Location externalLocation = Location.of("local:///temp_" + UUID.randomUUID());

        assertUpdate("CREATE SCHEMA %s WITH (location = '%s')".formatted(schemaName, schemaDir.toUri().toASCIIString()));
        try {
            // Delete the schema directory on disk so getTableDefaultLocation would fail if called for an external_location CTAS (#4069)
            Files.delete(schemaDir);
            assertUpdate(
                    "CREATE TABLE %s.%s WITH (external_location = '%s') AS SELECT 1 AS col1, 'a' AS col2"
                            .formatted(schemaName, tableName, externalLocation),
                    1);
            assertQuery("SELECT col1, col2 FROM %s.%s".formatted(schemaName, tableName), "VALUES (1, 'a')");
        }
        finally {
            assertUpdate("DROP TABLE IF EXISTS %s.%s".formatted(schemaName, tableName));
            assertUpdate("DROP SCHEMA IF EXISTS " + schemaName);
        }
    }

    @Test
    public void testCreateExternalTableOnExistingPathToFile()
            throws Exception
    {
        File tempFile = Files.createTempFile("temp", ".tmp").toFile();
        tempFile.deleteOnExit();
        String tableName = "test_create_external_on_file_" + randomNameSuffix();

        @Language("SQL") String createTableSql = format(
                """
                CREATE TABLE %s.%s.%s (
                    col1 varchar,
                    col2 varchar
                )WITH (
                    external_location = '%s',
                    format = 'TEXTFILE')
                """,
                getSession().getCatalog().get(),
                getSession().getSchema().get(),
                tableName,
                tempFile.toPath().toUri().toASCIIString());

        assertQueryFails(createTableSql, ".*Destination exists and is not a directory.*");
    }
}
