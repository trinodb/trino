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

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import io.trino.Session;
import io.trino.plugin.hive.HivePlugin;
import io.trino.plugin.tpch.TpchPlugin;
import io.trino.testing.DistributedQueryRunner;
import io.trino.testing.QueryRunner;
import io.trino.tpch.TpchTable;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;
import org.junit.jupiter.api.parallel.Execution;

import java.nio.file.Files;
import java.nio.file.Path;

import static io.trino.plugin.iceberg.IcebergQueryRunner.ICEBERG_CATALOG;
import static io.trino.plugin.tpch.TpchMetadata.TINY_SCHEMA_NAME;
import static io.trino.testing.QueryAssertions.copyTpchTables;
import static io.trino.testing.TestingNames.randomNameSuffix;
import static io.trino.testing.TestingSession.testSessionBuilder;
import static java.lang.String.format;
import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.TestInstance.Lifecycle.PER_CLASS;
import static org.junit.jupiter.api.parallel.ExecutionMode.SAME_THREAD;

@TestInstance(PER_CLASS)
@Execution(SAME_THREAD) // Uses file metastore sharing location between catalogs
public class TestSharedHiveMetastore
        extends BaseSharedMetastoreTest
{
    private static final String HIVE_CATALOG = "hive";
    private Path dataDirectory;

    @Override
    protected QueryRunner createQueryRunner()
            throws Exception
    {
        Session icebergSession = testSessionBuilder()
                .setCatalog(ICEBERG_CATALOG)
                .setSchema(tpchSchema)
                .build();
        Session hiveSession = testSessionBuilder()
                .setCatalog(HIVE_CATALOG)
                .setSchema(tpchSchema)
                .build();

        QueryRunner queryRunner = DistributedQueryRunner.builder(icebergSession).build();

        queryRunner.installPlugin(new TpchPlugin());
        queryRunner.createCatalog("tpch", "tpch");

        this.dataDirectory = queryRunner.getCoordinator().getBaseDataDir().resolve("iceberg_data");

        queryRunner.installPlugin(new IcebergPlugin());
        queryRunner.createCatalog(
                ICEBERG_CATALOG,
                "iceberg",
                ImmutableMap.of(
                        "iceberg.catalog.type", "TESTING_FILE_METASTORE",
                        "hive.metastore.catalog.dir", dataDirectory.toString(),
                        "fs.hadoop.enabled", "true"));
        queryRunner.createCatalog(
                "iceberg_with_redirections",
                "iceberg",
                ImmutableMap.of(
                        "iceberg.catalog.type", "TESTING_FILE_METASTORE",
                        // Intentionally sharing the file metastore directory with Hive
                        "hive.metastore.catalog.dir", dataDirectory.toString(),
                        "iceberg.hive-catalog-name", "hive",
                        "fs.hadoop.enabled", "true"));

        queryRunner.installPlugin(new HivePlugin());
        queryRunner.createCatalog(
                HIVE_CATALOG,
                "hive",
                ImmutableMap.of(
                        "hive.metastore", "file",
                        // Intentionally sharing the file metastore directory with Iceberg
                        "hive.metastore.catalog.dir", dataDirectory.toString(),
                        "fs.hadoop.enabled", "true"));
        queryRunner.createCatalog(
                "hive_with_redirections",
                "hive",
                ImmutableMap.of(
                        "hive.iceberg-catalog-name", "iceberg",
                        "hive.metastore", "file",
                        // Intentionally sharing the file metastore directory with Iceberg
                        "hive.metastore.catalog.dir", dataDirectory.toString(),
                        "fs.hadoop.enabled", "true"));

        queryRunner.execute("CREATE SCHEMA " + tpchSchema);
        copyTpchTables(queryRunner, "tpch", TINY_SCHEMA_NAME, icebergSession, ImmutableList.of(TpchTable.NATION));
        copyTpchTables(queryRunner, "tpch", TINY_SCHEMA_NAME, hiveSession, ImmutableList.of(TpchTable.REGION));
        queryRunner.execute("CREATE SCHEMA " + testSchema);

        return queryRunner;
    }

    @AfterAll
    public void cleanup()
    {
        assertQuerySucceeds("DROP TABLE IF EXISTS hive." + tpchSchema + ".region");
        assertQuerySucceeds("DROP TABLE IF EXISTS iceberg." + tpchSchema + ".nation");
        assertQuerySucceeds("DROP SCHEMA IF EXISTS hive." + tpchSchema);
        assertQuerySucceeds("DROP SCHEMA IF EXISTS hive." + testSchema);
    }

    @Test
    void testDropSchemaFiles()
            throws Exception
    {
        String schemaWithoutLocation = "schema_without_location_" + randomNameSuffix();
        Path defaultSchemaDir = dataDirectory.resolve(schemaWithoutLocation);
        assertUpdate("CREATE SCHEMA iceberg." + schemaWithoutLocation);
        assertThat(defaultSchemaDir).exists();
        assertUpdate("DROP SCHEMA iceberg." + schemaWithoutLocation);
        assertThat(defaultSchemaDir).doesNotExist();

        String schemaWithSubdirFile = "schema_with_nonempty_subdir_" + randomNameSuffix();
        Path nonEmptySubdirSchemaDir = dataDirectory.resolve(schemaWithSubdirFile);
        Path externalSubdirFile = nonEmptySubdirSchemaDir.resolve("subdir").resolve("external-file");
        Files.createDirectories(externalSubdirFile.getParent());
        Files.writeString(externalSubdirFile, "");
        assertUpdate("CREATE SCHEMA iceberg." + schemaWithSubdirFile);
        assertThat(externalSubdirFile).exists();
        assertUpdate("DROP SCHEMA iceberg." + schemaWithSubdirFile);
        assertThat(nonEmptySubdirSchemaDir).exists();
        assertThat(externalSubdirFile).exists();

        String schemaWithDefaultExternalFile = "schema_with_files_in_default_location_" + randomNameSuffix();
        Path defaultExternalDir = dataDirectory.resolve(schemaWithDefaultExternalFile);
        Path defaultExternalFile = defaultExternalDir.resolve("external-file");
        Files.createDirectories(defaultExternalDir);
        Files.writeString(defaultExternalFile, "");
        assertUpdate("CREATE SCHEMA iceberg." + schemaWithDefaultExternalFile);
        assertThat(defaultExternalFile).exists();
        assertUpdate("DROP SCHEMA iceberg." + schemaWithDefaultExternalFile);
        assertThat(defaultExternalDir).exists();
        assertThat(defaultExternalFile).exists();
    }

    @Test
    void testIcebergHiveViewsCompatibility()
    {
        String schema = "views_compat_" + randomNameSuffix();
        String hiveTable = "hive_table";
        String icebergTable = "iceberg_table";
        String hiveViewQualifiedHive = "hive_view_qualified_hive";
        String hiveViewUnqualifiedHive = "hive_view_unqualified_hive";
        String hiveViewQualifiedIceberg = "hive_view_qualified_iceberg";
        String hiveViewUnqualifiedIceberg = "hive_view_unqualified_iceberg";
        String icebergViewQualifiedHive = "iceberg_view_qualified_hive";
        String icebergViewUnqualifiedHive = "iceberg_view_unqualified_hive";
        String icebergViewQualifiedIceberg = "iceberg_view_qualified_iceberg";
        String icebergViewUnqualifiedIceberg = "iceberg_view_unqualified_iceberg";

        assertUpdate("CREATE SCHEMA iceberg." + schema);
        try {
            assertUpdate("CREATE TABLE hive." + schema + "." + hiveTable + " AS SELECT 1 bee", 1);
            assertUpdate("CREATE TABLE iceberg." + schema + "." + icebergTable + " AS SELECT 2 snow", 1);

            Session hiveSession = testSessionBuilder()
                    .setCatalog("hive")
                    .setSchema(schema)
                    .build();
            assertUpdate(hiveSession, "CREATE VIEW hive." + schema + "." + hiveViewQualifiedHive + " AS SELECT * FROM hive." + schema + "." + hiveTable);
            assertUpdate(hiveSession, "CREATE VIEW hive." + schema + "." + hiveViewUnqualifiedHive + " AS SELECT * FROM " + hiveTable);
            assertUpdate(hiveSession, "CREATE VIEW hive." + schema + "." + hiveViewQualifiedIceberg + " AS SELECT * FROM iceberg." + schema + "." + icebergTable);
            assertQueryFails(
                    hiveSession,
                    "CREATE VIEW hive." + schema + "." + hiveViewUnqualifiedIceberg + " AS SELECT * FROM " + icebergTable,
                    "Cannot query Iceberg table '" + schema + "\\." + icebergTable + "'");

            Session icebergSession = testSessionBuilder()
                    .setCatalog("iceberg")
                    .setSchema(schema)
                    .build();
            assertUpdate(icebergSession, "CREATE VIEW iceberg." + schema + "." + icebergViewQualifiedHive + " AS SELECT * FROM hive." + schema + "." + hiveTable);
            assertQueryFails(
                    icebergSession,
                    "CREATE VIEW iceberg." + schema + "." + icebergViewUnqualifiedHive + " AS SELECT * FROM " + hiveTable,
                    "Not an Iceberg table: " + schema + "\\." + hiveTable);
            assertUpdate(icebergSession, "CREATE VIEW iceberg." + schema + "." + icebergViewQualifiedIceberg + " AS SELECT * FROM iceberg." + schema + "." + icebergTable);
            assertUpdate(icebergSession, "CREATE VIEW iceberg." + schema + "." + icebergViewUnqualifiedIceberg + " AS SELECT * FROM " + icebergTable);

            assertThat(query("SHOW TABLES FROM hive." + schema)).result().onlyColumnAsSet()
                    .containsExactlyInAnyOrder(hiveTable, icebergTable, hiveViewQualifiedHive, hiveViewUnqualifiedHive, hiveViewQualifiedIceberg, icebergViewQualifiedHive, icebergViewQualifiedIceberg, icebergViewUnqualifiedIceberg);
            assertThat(query("SHOW TABLES FROM iceberg." + schema)).result().onlyColumnAsSet()
                    .containsExactlyInAnyOrder(hiveTable, icebergTable, hiveViewQualifiedHive, hiveViewUnqualifiedHive, hiveViewQualifiedIceberg, icebergViewQualifiedHive, icebergViewQualifiedIceberg, icebergViewUnqualifiedIceberg);

            assertQuery("SELECT * FROM hive." + schema + "." + hiveViewQualifiedHive, "VALUES 1");
            assertQuery("SELECT * FROM hive." + schema + "." + hiveViewUnqualifiedHive, "VALUES 1");
            assertQuery("SELECT * FROM hive." + schema + "." + hiveViewQualifiedIceberg, "VALUES 2");
            assertQuery("SELECT * FROM hive." + schema + "." + icebergViewQualifiedHive, "VALUES 1");
            assertQuery("SELECT * FROM hive." + schema + "." + icebergViewQualifiedIceberg, "VALUES 2");
            assertQuery("SELECT * FROM hive." + schema + "." + icebergViewUnqualifiedIceberg, "VALUES 2");

            assertQuery("SELECT * FROM iceberg." + schema + "." + hiveViewQualifiedHive, "VALUES 1");
            assertQuery("SELECT * FROM iceberg." + schema + "." + hiveViewUnqualifiedHive, "VALUES 1");
            assertQuery("SELECT * FROM iceberg." + schema + "." + hiveViewQualifiedIceberg, "VALUES 2");
            assertQuery("SELECT * FROM iceberg." + schema + "." + icebergViewQualifiedHive, "VALUES 1");
            assertQuery("SELECT * FROM iceberg." + schema + "." + icebergViewQualifiedIceberg, "VALUES 2");
            assertQuery("SELECT * FROM iceberg." + schema + "." + icebergViewUnqualifiedIceberg, "VALUES 2");
        }
        finally {
            assertUpdate("DROP VIEW IF EXISTS hive." + schema + "." + hiveViewQualifiedHive);
            assertUpdate("DROP VIEW IF EXISTS hive." + schema + "." + hiveViewUnqualifiedHive);
            assertUpdate("DROP VIEW IF EXISTS hive." + schema + "." + hiveViewQualifiedIceberg);
            assertUpdate("DROP VIEW IF EXISTS iceberg." + schema + "." + icebergViewQualifiedHive);
            assertUpdate("DROP VIEW IF EXISTS iceberg." + schema + "." + icebergViewQualifiedIceberg);
            assertUpdate("DROP VIEW IF EXISTS iceberg." + schema + "." + icebergViewUnqualifiedIceberg);
            assertUpdate("DROP TABLE IF EXISTS hive." + schema + "." + hiveTable);
            assertUpdate("DROP TABLE IF EXISTS iceberg." + schema + "." + icebergTable);
            assertUpdate("DROP SCHEMA IF EXISTS iceberg." + schema);
        }
    }

    @Test
    void testRedirectDmlDdlAndMetadata()
    {
        String schema = "redirect_meta_" + randomNameSuffix();
        String icebergTable = "redirect_iceberg";
        String hiveTable = "redirect_hive";
        String icebergMv = "redirect_iceberg_mv";
        String icebergView = "redirect_iceberg_view";
        String hiveView = "redirect_hive_view";

        assertUpdate("CREATE SCHEMA iceberg." + schema);
        try {
            Session invalidIcebergTarget = Session.builder(getSession())
                    .setCatalogSessionProperty("hive_with_redirections", "iceberg_catalog_name", "nonexistent_iceberg")
                    .build();
            assertQueryFails(
                    invalidIcebergTarget,
                    "SELECT * FROM hive_with_redirections." + tpchSchema + ".nation",
                    "Table 'hive_with_redirections\\." + tpchSchema + "\\.nation' redirected to 'nonexistent_iceberg\\." + tpchSchema + "\\.nation', but the target catalog 'nonexistent_iceberg' does not exist");

            Session invalidHiveTarget = Session.builder(getSession())
                    .setCatalogSessionProperty("iceberg_with_redirections", "hive_catalog_name", "nonexistent_hive")
                    .build();
            assertQueryFails(
                    invalidHiveTarget,
                    "SELECT * FROM iceberg_with_redirections." + tpchSchema + ".region",
                    "Table 'iceberg_with_redirections\\." + tpchSchema + "\\.region' redirected to 'nonexistent_hive\\." + tpchSchema + "\\.region', but the target catalog 'nonexistent_hive' does not exist");

            Session hiveRedirectSession = testSessionBuilder()
                    .setCatalog("hive_with_redirections")
                    .setSchema(tpchSchema)
                    .build();
            assertQuery(hiveRedirectSession, "SELECT * FROM nation", "SELECT * FROM nation");

            Session icebergRedirectSession = testSessionBuilder()
                    .setCatalog("iceberg_with_redirections")
                    .setSchema(tpchSchema)
                    .build();
            assertQuery(icebergRedirectSession, "SELECT * FROM region", "SELECT * FROM region");

            // Hive -> Iceberg DML, DDL, metadata
            assertUpdate("CREATE TABLE iceberg." + schema + "." + icebergTable + " (a int)");
            assertUpdate("INSERT INTO hive_with_redirections." + schema + "." + icebergTable + " VALUES 1", 1);
            assertQuery("SELECT * FROM iceberg." + schema + "." + icebergTable, "VALUES 1");
            assertUpdate("ALTER TABLE hive_with_redirections." + schema + "." + icebergTable + " ADD COLUMN b varchar");
            assertUpdate("ALTER TABLE hive_with_redirections." + schema + "." + icebergTable + " RENAME COLUMN b TO c");
            assertUpdate("COMMENT ON TABLE hive_with_redirections." + schema + "." + icebergTable + " IS 'iceberg comment'");
            assertUpdate("COMMENT ON COLUMN hive_with_redirections." + schema + "." + icebergTable + ".c IS 'iceberg col comment'");
            assertThat(computeActual("DESCRIBE hive_with_redirections." + schema + "." + icebergTable))
                    .isEqualTo(computeActual("DESCRIBE iceberg." + schema + "." + icebergTable));
            assertThat(computeScalar("SHOW CREATE TABLE hive_with_redirections." + schema + "." + icebergTable))
                    .isEqualTo(computeScalar("SHOW CREATE TABLE iceberg." + schema + "." + icebergTable));
            assertUpdate("ALTER TABLE hive_with_redirections." + schema + "." + icebergTable + " DROP COLUMN c");

            // Iceberg -> Hive DML, DDL, metadata, $partitions
            assertUpdate("CREATE TABLE hive." + schema + "." + hiveTable + " (a int, p int) WITH (format = 'PARQUET', partitioned_by = ARRAY['p'])");
            assertUpdate("INSERT INTO iceberg_with_redirections." + schema + "." + hiveTable + " VALUES (1, 10)", 1);
            assertQuery("SELECT * FROM hive." + schema + "." + hiveTable, "VALUES (1, 10)");
            assertQuery("SELECT * FROM iceberg_with_redirections." + schema + ".\"" + hiveTable + "$partitions\"", "VALUES 10");
            assertUpdate("ALTER TABLE iceberg_with_redirections." + schema + "." + hiveTable + " ADD COLUMN b varchar");
            assertUpdate("ALTER TABLE iceberg_with_redirections." + schema + "." + hiveTable + " RENAME COLUMN b TO c");
            assertUpdate("COMMENT ON TABLE iceberg_with_redirections." + schema + "." + hiveTable + " IS 'hive comment'");
            assertUpdate("COMMENT ON COLUMN iceberg_with_redirections." + schema + "." + hiveTable + ".c IS 'hive col comment'");
            assertThat(computeActual("DESCRIBE iceberg_with_redirections." + schema + "." + hiveTable))
                    .isEqualTo(computeActual("DESCRIBE hive." + schema + "." + hiveTable));
            assertThat(computeScalar("SHOW CREATE TABLE iceberg_with_redirections." + schema + "." + hiveTable))
                    .isEqualTo(computeScalar("SHOW CREATE TABLE hive." + schema + "." + hiveTable));
            assertUpdate("ALTER TABLE iceberg_with_redirections." + schema + "." + hiveTable + " DROP COLUMN c");

            // Exact metadata listing of tables, views, and materialized views across redirected catalogs
            assertUpdate("CREATE MATERIALIZED VIEW iceberg_with_redirections." + schema + "." + icebergMv + " AS SELECT a FROM iceberg." + schema + "." + icebergTable);
            assertUpdate("CREATE VIEW iceberg." + schema + "." + icebergView + " AS SELECT a FROM iceberg." + schema + "." + icebergTable);
            assertUpdate("CREATE VIEW hive." + schema + "." + hiveView + " AS SELECT a FROM hive." + schema + "." + hiveTable);
            assertThat(query("SHOW TABLES FROM iceberg_with_redirections." + schema)).result().onlyColumnAsSet()
                    .containsExactlyInAnyOrder(icebergTable, hiveTable, icebergMv, icebergView, hiveView);
            assertQuery(
                    "SELECT table_name, column_name FROM iceberg_with_redirections.information_schema.columns WHERE table_schema = '" + schema + "'",
                    "VALUES ('" + icebergTable + "', 'a'), ('" + hiveTable + "', 'a'), ('" + hiveTable + "', 'p'), ('" + icebergMv + "', 'a'), ('" + icebergView + "', 'a'), ('" + hiveView + "', 'a')");
        }
        finally {
            assertUpdate("DROP VIEW IF EXISTS hive." + schema + "." + hiveView);
            assertUpdate("DROP VIEW IF EXISTS iceberg." + schema + "." + icebergView);
            assertUpdate("DROP MATERIALIZED VIEW IF EXISTS iceberg_with_redirections." + schema + "." + icebergMv);
            assertUpdate("DROP TABLE IF EXISTS hive." + schema + "." + hiveTable);
            assertUpdate("DROP TABLE IF EXISTS iceberg." + schema + "." + icebergTable);
            assertUpdate("DROP SCHEMA IF EXISTS iceberg." + schema);
        }
    }

    @Override
    protected String getExpectedHiveCreateSchema(String catalogName)
    {
        return format(
                """
                CREATE SCHEMA %s.%s
                WITH (
                   location = '%s/%s'
                )""",
                catalogName,
                tpchSchema,
                dataDirectory,
                tpchSchema);
    }

    @Override
    protected String getExpectedIcebergCreateSchema(String catalogName)
    {
        String expectedIcebergCreateSchema =
                """
                CREATE SCHEMA %s.%s
                AUTHORIZATION USER user
                WITH (
                   location = '%s/%s'
                )\
                """;
        return format(expectedIcebergCreateSchema, catalogName, tpchSchema, dataDirectory, tpchSchema);
    }
}
