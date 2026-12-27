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
package io.trino.plugin.iceberg;

import io.trino.filesystem.Location;
import io.trino.filesystem.TrinoFileSystem;
import io.trino.testing.AbstractTestQueryFramework;
import io.trino.testing.QueryRunner;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

import java.io.IOException;

import static io.trino.plugin.iceberg.IcebergTestUtils.getFileSystemFactory;
import static io.trino.testing.TestingConnectorSession.SESSION;
import static io.trino.testing.TestingNames.randomNameSuffix;
import static org.assertj.core.api.Assertions.assertThat;

final class TestIcebergDropTableWithoutPurge
        extends AbstractTestQueryFramework
{
    private TrinoFileSystem fileSystem;

    @Override
    protected QueryRunner createQueryRunner()
            throws Exception
    {
        return IcebergQueryRunner.builder()
                .addIcebergProperty("iceberg.purge-data-on-drop-table.enabled", "false")
                .addIcebergProperty("iceberg.register-table-procedure.enabled", "true")
                .addIcebergProperty("iceberg.materialized-views.hide-storage-table", "false")
                .build();
    }

    @BeforeAll
    void initFileSystem()
    {
        fileSystem = getFileSystemFactory(getDistributedQueryRunner()).create(SESSION);
    }

    @Test
    void testDropTable()
    {
        String tableName = "test_drop_table_" + randomNameSuffix();
        assertUpdate("CREATE TABLE " + tableName + " AS SELECT 1 x", 1);
        assertUpdate("INSERT INTO " + tableName + " VALUES 2", 1);
        String tableLocation = getTableLocation(tableName);

        assertUpdate("DROP TABLE " + tableName);
        assertThat(getQueryRunner().tableExists(getSession(), tableName)).isFalse();

        // Registering the table again requires both the data and the metadata files
        assertUpdate("CALL system.register_table(CURRENT_SCHEMA, '%s', '%s')".formatted(tableName, tableLocation));
        assertQuery("TABLE " + tableName, "VALUES 1, 2");

        assertUpdate("DROP TABLE " + tableName);
    }

    @Test
    void testDropCorruptedTable()
            throws IOException
    {
        String tableName = "test_drop_corrupted_table_" + randomNameSuffix();
        assertUpdate("CREATE TABLE " + tableName + " AS SELECT 1 x", 1);
        Location tableLocation = Location.of(getTableLocation(tableName));

        // Break the table by deleting all metadata files
        fileSystem.deleteDirectory(tableLocation.appendPath("metadata"));
        assertQueryFails("TABLE " + tableName, "Metadata not found in metadata location for table .*");

        assertUpdate("DROP TABLE " + tableName);
        assertThat(getQueryRunner().tableExists(getSession(), tableName)).isFalse();
        assertThat(fileSystem.listFiles(tableLocation.appendPath("data")).hasNext()).isTrue();
    }

    @Test
    void testDropSchemaCascade()
    {
        String schemaName = "test_drop_schema_cascade_" + randomNameSuffix();
        String tableName = "test_table_" + randomNameSuffix();
        assertUpdate("CREATE SCHEMA " + schemaName);
        assertUpdate("CREATE TABLE " + schemaName + "." + tableName + " AS SELECT 1 x", 1);
        String tableLocation = getTableLocation(schemaName + "." + tableName);

        assertUpdate("DROP SCHEMA " + schemaName + " CASCADE");

        assertUpdate("CALL system.register_table(CURRENT_SCHEMA, '%s', '%s')".formatted(tableName, tableLocation));
        assertQuery("TABLE " + tableName, "VALUES 1");

        assertUpdate("DROP TABLE " + tableName);
    }

    @Test
    void testDropMaterializedView()
            throws IOException
    {
        String schemaName = "test_drop_materialized_view_" + randomNameSuffix();
        assertUpdate("CREATE SCHEMA " + schemaName);
        assertUpdate("CREATE MATERIALIZED VIEW " + schemaName + ".test_view AS SELECT 1 x");
        assertUpdate("REFRESH MATERIALIZED VIEW " + schemaName + ".test_view", 1);
        String storageTableName = (String) computeScalar("SELECT table_name FROM information_schema.tables WHERE table_schema = '" + schemaName + "' AND starts_with(table_name, 'st_')");
        Location storageLocation = Location.of(getTableLocation(schemaName + "." + storageTableName));
        assertThat(fileSystem.listFiles(storageLocation).hasNext()).isTrue();

        // Storage of a materialized view is managed by the connector, so its files are always deleted
        assertUpdate("DROP MATERIALIZED VIEW " + schemaName + ".test_view");
        assertThat(fileSystem.listFiles(storageLocation).hasNext()).isFalse();

        assertUpdate("DROP SCHEMA " + schemaName);
    }

    private String getTableLocation(String tableName)
    {
        return (String) computeScalar("SELECT DISTINCT regexp_replace(\"$path\", '/[^/]*/[^/]*$', '') FROM " + tableName);
    }
}
