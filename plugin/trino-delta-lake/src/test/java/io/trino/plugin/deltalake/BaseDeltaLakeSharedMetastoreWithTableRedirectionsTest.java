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

import io.trino.Session;
import io.trino.testing.AbstractTestQueryFramework;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;
import org.junit.jupiter.api.parallel.Execution;

import static io.trino.testing.TestingNames.randomNameSuffix;
import static io.trino.testing.TestingSession.testSessionBuilder;
import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.TestInstance.Lifecycle.PER_CLASS;
import static org.junit.jupiter.api.parallel.ExecutionMode.SAME_THREAD;

@TestInstance(PER_CLASS)
@Execution(SAME_THREAD) // Tests share a schema and assert exact table/column listings
public abstract class BaseDeltaLakeSharedMetastoreWithTableRedirectionsTest
        extends AbstractTestQueryFramework
{
    protected final String schema = "test_shared_schema_" + randomNameSuffix();

    protected abstract String getExpectedHiveCreateSchema(String catalogName);

    protected abstract String getExpectedDeltaLakeCreateSchema(String catalogName);

    @Test
    public void testReadInformationSchema()
    {
        assertThat(query("SELECT table_schema FROM hive_with_redirections.information_schema.tables WHERE table_name = 'hive_table' AND table_schema='" + schema + "'"))
                .skippingTypesCheck()
                .containsAll("VALUES '" + schema + "'");
        assertThat(query("SELECT table_schema FROM hive_with_redirections.information_schema.tables WHERE table_name = 'delta_table' AND table_schema='" + schema + "'"))
                .skippingTypesCheck()
                .containsAll("VALUES '" + schema + "'");
        assertThat(query("SELECT table_schema FROM delta_with_redirections.information_schema.tables WHERE table_name = 'hive_table' AND table_schema='" + schema + "'"))
                .skippingTypesCheck()
                .containsAll("VALUES '" + schema + "'");
        assertThat(query("SELECT table_schema FROM delta_with_redirections.information_schema.tables WHERE table_name = 'delta_table' AND table_schema='" + schema + "'"))
                .skippingTypesCheck()
                .containsAll("VALUES '" + schema + "'");

        assertQuery("SELECT table_name, column_name from hive_with_redirections.information_schema.columns WHERE table_schema = '" + schema + "'",
                "VALUES" +
                        "('hive_table', 'a_integer'), " +
                        "('delta_table', 'a_varchar')");
        assertQuery("SELECT table_name, column_name from delta_with_redirections.information_schema.columns WHERE table_schema = '" + schema + "'",
                "VALUES" +
                        "('hive_table', 'a_integer'), " +
                        "('delta_table', 'a_varchar')");
        assertQuery("SELECT table_cat, table_name, column_name FROM system.jdbc.columns WHERE table_cat = 'hive_with_redirections' AND table_schem = '" + schema + "'",
                "VALUES" +
                        "('hive_with_redirections', 'hive_table', 'a_integer'), " +
                        "('hive_with_redirections', 'delta_table', 'a_varchar')");
        assertQuery("SELECT table_cat, table_name, column_name FROM system.jdbc.columns WHERE table_cat = 'delta_with_redirections' AND table_schem = '" + schema + "'",
                "VALUES" +
                        "('delta_with_redirections', 'hive_table', 'a_integer'), " +
                        "('delta_with_redirections', 'delta_table', 'a_varchar')");
    }

    @Test
    public void testSelect()
    {
        assertThat(query("SELECT * FROM hive_with_redirections." + schema + ".hive_table")).matches("VALUES 1, 2, 3");
        assertThat(query("SELECT * FROM hive_with_redirections." + schema + ".delta_table")).matches("VALUES CAST('a' AS varchar), CAST('b' AS varchar), CAST('c' AS varchar)");
        assertThat(query("SELECT * FROM delta_with_redirections." + schema + ".hive_table")).matches("VALUES 1, 2, 3");
        assertThat(query("SELECT * FROM delta_with_redirections." + schema + ".delta_table")).matches("VALUES CAST('a' AS varchar), CAST('b' AS varchar), CAST('c' AS varchar)");
    }

    @Test
    public void testRedirectToNonexistentCatalogFailure()
    {
        Session invalidDeltaTarget = Session.builder(getSession())
                .setCatalogSessionProperty("hive_with_redirections", "delta_lake_catalog_name", "nonexistent_delta")
                .build();
        assertQueryFails(
                invalidDeltaTarget,
                "SELECT * FROM hive_with_redirections." + schema + ".delta_table",
                "Table 'hive_with_redirections\\." + schema + "\\.delta_table' redirected to 'nonexistent_delta\\." + schema + "\\.delta_table', but the target catalog 'nonexistent_delta' does not exist");

        Session invalidHiveTarget = Session.builder(getSession())
                .setCatalogSessionProperty("delta_with_redirections", "hive_catalog_name", "nonexistent_hive")
                .build();
        assertQueryFails(
                invalidHiveTarget,
                "SELECT * FROM delta_with_redirections." + schema + ".hive_table",
                "Table 'delta_with_redirections\\." + schema + "\\.hive_table' redirected to 'nonexistent_hive\\." + schema + "\\.hive_table', but the target catalog 'nonexistent_hive' does not exist");
    }

    @Test
    public void testRedirectWithDefaultSchemaInSession()
    {
        Session hiveSession = testSessionBuilder()
                .setCatalog("hive_with_redirections")
                .setSchema(schema)
                .build();
        assertThat(query(hiveSession, "SELECT * FROM delta_table")).matches("VALUES CAST('a' AS varchar), CAST('b' AS varchar), CAST('c' AS varchar)");

        Session deltaSession = testSessionBuilder()
                .setCatalog("delta_with_redirections")
                .setSchema(schema)
                .build();
        assertThat(query(deltaSession, "SELECT * FROM hive_table")).matches("VALUES 1, 2, 3");
    }

    @Test
    public void testShowTables()
    {
        assertThat(query("SHOW TABLES FROM hive_with_redirections." + schema)).matches("VALUES CAST('hive_table' AS varchar), CAST('delta_table' AS varchar)");
        assertThat(query("SHOW TABLES FROM delta_with_redirections." + schema)).matches("VALUES CAST('hive_table' AS varchar), CAST('delta_table' AS varchar)");
    }

    @Test
    public void testShowSchemas()
    {
        assertThat(query("SHOW SCHEMAS FROM hive_with_redirections"))
                .skippingTypesCheck()
                .containsAll("VALUES '" + schema + "'");
        assertThat(query("SHOW SCHEMAS FROM delta_with_redirections"))
                .skippingTypesCheck()
                .containsAll("VALUES '" + schema + "'");

        String showCreateHiveWithRedirectionsSchema = (String) computeActual("SHOW CREATE SCHEMA hive_with_redirections." + schema).getOnlyValue();
        assertThat(showCreateHiveWithRedirectionsSchema).isEqualTo(getExpectedHiveCreateSchema("hive_with_redirections"));
        String showCreateDeltaLakeWithRedirectionsSchema = (String) computeActual("SHOW CREATE SCHEMA delta_with_redirections." + schema).getOnlyValue();
        assertThat(showCreateDeltaLakeWithRedirectionsSchema).isEqualTo(getExpectedDeltaLakeCreateSchema("delta_with_redirections"));
    }

    @Test
    public void testDescribeAndShowCreateTable()
    {
        assertThat(computeActual("DESCRIBE hive_with_redirections." + schema + ".delta_table"))
                .isEqualTo(computeActual("DESCRIBE delta_with_redirections." + schema + ".delta_table"));
        assertThat(computeActual("DESCRIBE delta_with_redirections." + schema + ".hive_table"))
                .isEqualTo(computeActual("DESCRIBE hive_with_redirections." + schema + ".hive_table"));

        assertThat(computeScalar("SHOW CREATE TABLE hive_with_redirections." + schema + ".delta_table"))
                .isEqualTo(computeScalar("SHOW CREATE TABLE delta_with_redirections." + schema + ".delta_table"));
        assertThat(computeScalar("SHOW CREATE TABLE delta_with_redirections." + schema + ".hive_table"))
                .isEqualTo(computeScalar("SHOW CREATE TABLE hive_with_redirections." + schema + ".hive_table"));
    }

    @Test
    public void testRedirectDmlAndDdl()
    {
        String deltaTable = "redirect_delta_" + randomNameSuffix();
        String hiveTable = "redirect_hive_" + randomNameSuffix();
        try {
            assertUpdate("CREATE TABLE delta_with_redirections." + schema + "." + deltaTable + " (a int) WITH (column_mapping_mode = 'name')");
            assertUpdate("INSERT INTO hive_with_redirections." + schema + "." + deltaTable + " VALUES 1", 1);
            assertQuery("SELECT * FROM delta_with_redirections." + schema + "." + deltaTable, "VALUES 1");

            assertUpdate("ALTER TABLE hive_with_redirections." + schema + "." + deltaTable + " ADD COLUMN b varchar");
            assertUpdate("ALTER TABLE hive_with_redirections." + schema + "." + deltaTable + " RENAME COLUMN b TO c");
            assertUpdate("COMMENT ON TABLE hive_with_redirections." + schema + "." + deltaTable + " IS 'delta comment'");
            assertUpdate("COMMENT ON COLUMN hive_with_redirections." + schema + "." + deltaTable + ".c IS 'col comment'");
            assertThat(computeScalar("SELECT comment FROM system.metadata.table_comments WHERE catalog_name = 'delta_with_redirections' AND schema_name = '" + schema + "' AND table_name = '" + deltaTable + "'"))
                    .isEqualTo("delta comment");
            assertThat(computeScalar("SELECT comment FROM delta_with_redirections.information_schema.columns WHERE table_schema = '" + schema + "' AND table_name = '" + deltaTable + "' AND column_name = 'c'"))
                    .isEqualTo("col comment");
            assertUpdate("ALTER TABLE hive_with_redirections." + schema + "." + deltaTable + " DROP COLUMN c");
            assertQuery(
                    "SELECT column_name FROM delta_with_redirections.information_schema.columns WHERE table_schema = '" + schema + "' AND table_name = '" + deltaTable + "'",
                    "VALUES 'a'");

            assertUpdate("CREATE TABLE hive_with_redirections." + schema + "." + hiveTable + " (a int, p int) WITH (format = 'PARQUET', partitioned_by = ARRAY['p'])");
            assertUpdate("INSERT INTO delta_with_redirections." + schema + "." + hiveTable + " VALUES (1, 10)", 1);
            assertQuery("SELECT * FROM hive_with_redirections." + schema + "." + hiveTable, "VALUES (1, 10)");
            assertQuery("SELECT * FROM delta_with_redirections." + schema + ".\"" + hiveTable + "$partitions\"", "VALUES 10");

            assertUpdate("ALTER TABLE delta_with_redirections." + schema + "." + hiveTable + " ADD COLUMN b varchar");
            assertUpdate("ALTER TABLE delta_with_redirections." + schema + "." + hiveTable + " RENAME COLUMN b TO c");
            assertUpdate("COMMENT ON TABLE delta_with_redirections." + schema + "." + hiveTable + " IS 'hive comment'");
            assertUpdate("COMMENT ON COLUMN delta_with_redirections." + schema + "." + hiveTable + ".c IS 'hive col comment'");
            assertThat(computeScalar("SELECT comment FROM system.metadata.table_comments WHERE catalog_name = 'hive_with_redirections' AND schema_name = '" + schema + "' AND table_name = '" + hiveTable + "'"))
                    .isEqualTo("hive comment");
            assertThat(computeScalar("SELECT comment FROM hive_with_redirections.information_schema.columns WHERE table_schema = '" + schema + "' AND table_name = '" + hiveTable + "' AND column_name = 'c'"))
                    .isEqualTo("hive col comment");
            assertUpdate("ALTER TABLE delta_with_redirections." + schema + "." + hiveTable + " DROP COLUMN c");
            assertQuery(
                    "SELECT column_name FROM hive_with_redirections.information_schema.columns WHERE table_schema = '" + schema + "' AND table_name = '" + hiveTable + "'",
                    "VALUES 'a', 'p'");
        }
        finally {
            assertUpdate("DROP TABLE IF EXISTS delta_with_redirections." + schema + "." + deltaTable);
            assertUpdate("DROP TABLE IF EXISTS hive_with_redirections." + schema + "." + hiveTable);
        }
    }

    @Test
    public void testPropertiesTable()
    {
        assertThat(query("SELECT * FROM delta_with_redirections." + schema + ".\"delta_table$properties\""))
                .matches("SELECT * FROM hive_with_redirections." + schema + ".\"delta_table$properties\"");
    }

    @Test
    public void testPartitionsTable()
    {
        assertThat(query("SELECT * FROM delta_with_redirections." + schema + ".\"delta_table$partitions\""))
                .matches("SELECT * FROM hive_with_redirections." + schema + ".\"delta_table$partitions\"");
        // hive_table is unpartitioned, so Hive does not expose a $partitions system table for it
        assertQueryFails(
                "SELECT * FROM delta_with_redirections." + schema + ".\"hive_table$partitions\"",
                "Table 'delta_with_redirections\\." + schema + "\\.\"hive_table\\$partitions\"' redirected to 'hive_with_redirections\\." + schema + "\\.\"hive_table\\$partitions\"', but the target table 'hive_with_redirections\\." + schema + "\\.\"hive_table\\$partitions\"' does not exist");
    }
}
