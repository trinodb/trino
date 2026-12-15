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
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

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
    void testDropEmptySchemaDefaultLocation()
    {
        String schemaWithoutLocation = "schema_without_location_" + randomNameSuffix();
        Path defaultSchemaDir = dataDirectory.resolve(schemaWithoutLocation);
        assertUpdate("CREATE SCHEMA iceberg." + schemaWithoutLocation);
        assertThat(defaultSchemaDir).exists();
        assertUpdate("DROP SCHEMA iceberg." + schemaWithoutLocation);
        assertThat(defaultSchemaDir).doesNotExist();
    }

    @ParameterizedTest
    @ValueSource(strings = {"external-file", "subdir/external-file"})
    void testDropSchemaPreservesExternalFilesInDefaultLocation(String relativePath)
            throws Exception
    {
        String schemaName = "schema_with_files_in_default_location_" + randomNameSuffix();
        Path defaultSchemaDir = dataDirectory.resolve(schemaName);
        Path externalFile = defaultSchemaDir.resolve(relativePath);
        Files.createDirectories(externalFile.getParent());
        Files.writeString(externalFile, "");

        assertUpdate("CREATE SCHEMA iceberg." + schemaName);
        assertThat(externalFile).exists();
        assertUpdate("DROP SCHEMA iceberg." + schemaName);
        assertThat(defaultSchemaDir).exists();
        assertThat(externalFile).exists();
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
    void testRedirectInvalidTargetCatalogs()
    {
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
    }

    @Test
    void testRedirectSelectBetweenCatalogs()
    {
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
    }

    @Test
    void testHiveToIcebergRedirectDmlAndDdl()
    {
        String schema = "redirect_hive_to_iceberg_" + randomNameSuffix();
        String icebergTable = "redirect_iceberg";
        assertUpdate("CREATE SCHEMA iceberg." + schema);
        try {
            assertUpdate("CREATE TABLE iceberg." + schema + "." + icebergTable + " (a int)");
            assertUpdate("INSERT INTO hive_with_redirections." + schema + "." + icebergTable + " VALUES 1", 1);
            assertQuery("SELECT * FROM iceberg." + schema + "." + icebergTable, "VALUES 1");

            assertUpdate("ALTER TABLE hive_with_redirections." + schema + "." + icebergTable + " ADD COLUMN b varchar");
            assertUpdate("ALTER TABLE hive_with_redirections." + schema + "." + icebergTable + " RENAME COLUMN b TO c");
            assertUpdate("COMMENT ON TABLE hive_with_redirections." + schema + "." + icebergTable + " IS 'iceberg comment'");
            assertUpdate("COMMENT ON COLUMN hive_with_redirections." + schema + "." + icebergTable + ".c IS 'iceberg col comment'");

            String expectedDescribe = "VALUES ('a', 'integer', '', ''), ('c', 'varchar', '', 'iceberg col comment')";
            assertQuery("DESCRIBE hive_with_redirections." + schema + "." + icebergTable, expectedDescribe);
            assertQuery("DESCRIBE iceberg." + schema + "." + icebergTable, expectedDescribe);
            assertThat((String) computeScalar("SHOW CREATE TABLE hive_with_redirections." + schema + "." + icebergTable))
                    .isEqualTo(computeScalar("SHOW CREATE TABLE iceberg." + schema + "." + icebergTable))
                    .contains("c varchar COMMENT 'iceberg col comment'")
                    .contains("COMMENT 'iceberg comment'");

            assertUpdate("ALTER TABLE hive_with_redirections." + schema + "." + icebergTable + " DROP COLUMN c");
            assertQuery("DESCRIBE iceberg." + schema + "." + icebergTable, "VALUES ('a', 'integer', '', '')");

            // UPDATE, DELETE, MERGE, SHOW STATS via Hive -> Iceberg redirection
            assertUpdate("INSERT INTO hive_with_redirections." + schema + "." + icebergTable + " VALUES 2, 3", 2);
            assertUpdate("UPDATE hive_with_redirections." + schema + "." + icebergTable + " SET a = 20 WHERE a = 2", 1);
            assertUpdate("DELETE FROM hive_with_redirections." + schema + "." + icebergTable + " WHERE a = 3", 1);
            assertUpdate("MERGE INTO hive_with_redirections." + schema + "." + icebergTable + " t USING (VALUES 1, 4) s(a) ON t.a = s.a " +
                    "WHEN MATCHED THEN UPDATE SET a = 10 WHEN NOT MATCHED THEN INSERT VALUES (s.a)", 2);
            assertQuery("SELECT * FROM iceberg." + schema + "." + icebergTable, "VALUES 10, 20, 4");
            assertThat(computeActual("SHOW STATS FOR hive_with_redirections." + schema + "." + icebergTable))
                    .isEqualTo(computeActual("SHOW STATS FOR iceberg." + schema + "." + icebergTable));

            // ALTER TABLE RENAME on redirected table (cross-catalog rejected; unqualified/schema/target-catalog succeed)
            String renamed1 = icebergTable + "_r1";
            String renamed2 = icebergTable + "_r2";
            String renamed3 = icebergTable + "_r3";
            assertQueryFails(
                    "ALTER TABLE hive_with_redirections." + schema + "." + icebergTable + " RENAME TO hive_with_redirections." + schema + "." + renamed1,
                    ".*Table rename across catalogs is not supported");
            Session redirectSession = testSessionBuilder().setCatalog("hive_with_redirections").setSchema(schema).build();
            assertUpdate(redirectSession, "ALTER TABLE " + icebergTable + " RENAME TO " + renamed1);
            assertUpdate(redirectSession, "ALTER TABLE " + renamed1 + " RENAME TO " + schema + "." + renamed2);
            assertUpdate(redirectSession, "ALTER TABLE " + renamed2 + " RENAME TO iceberg." + schema + "." + renamed3);
            assertQuery("SELECT * FROM iceberg." + schema + "." + renamed3, "VALUES 10, 20, 4");
            assertUpdate("DROP TABLE hive_with_redirections." + schema + "." + renamed3);
        }
        finally {
            assertUpdate("DROP TABLE IF EXISTS iceberg." + schema + "." + icebergTable);
            assertUpdate("DROP TABLE IF EXISTS iceberg." + schema + "." + icebergTable + "_r1");
            assertUpdate("DROP TABLE IF EXISTS iceberg." + schema + "." + icebergTable + "_r2");
            assertUpdate("DROP TABLE IF EXISTS iceberg." + schema + "." + icebergTable + "_r3");
            assertUpdate("DROP SCHEMA IF EXISTS iceberg." + schema);
        }
    }

    @Test
    void testIcebergToHiveRedirectDmlAndDdl()
    {
        String schema = "redirect_iceberg_to_hive_" + randomNameSuffix();
        String hiveTable = "redirect_hive";
        String unpartitionedHiveTable = "redirect_hive_unpart";
        assertUpdate("CREATE SCHEMA iceberg." + schema);
        try {
            assertUpdate("CREATE TABLE hive." + schema + "." + hiveTable + " (a int, p int) WITH (format = 'PARQUET', partitioned_by = ARRAY['p'])");
            assertUpdate("CREATE TABLE hive." + schema + "." + unpartitionedHiveTable + " (a int) WITH (format = 'PARQUET')");
            assertUpdate("INSERT INTO iceberg_with_redirections." + schema + "." + hiveTable + " VALUES (1, 10), (2, 20)", 2);
            assertQuery("SELECT * FROM hive." + schema + "." + hiveTable, "VALUES (1, 10), (2, 20)");
            assertQuery("SELECT * FROM iceberg_with_redirections." + schema + ".\"" + hiveTable + "$partitions\"", "VALUES 10, 20");
            assertThat(computeActual("SHOW STATS FOR iceberg_with_redirections." + schema + "." + hiveTable))
                    .isEqualTo(computeActual("SHOW STATS FOR hive." + schema + "." + hiveTable));

            // Partition DELETE, unsupported UPDATE on non-transactional Hive table, CREATE OR REPLACE namesake rejection, and system table errors
            assertUpdate("DELETE FROM iceberg_with_redirections." + schema + "." + hiveTable + " WHERE p = 20");
            assertQuery("SELECT * FROM hive." + schema + "." + hiveTable, "VALUES (1, 10)");
            assertQueryFails(
                    "UPDATE iceberg_with_redirections." + schema + "." + hiveTable + " SET a = 99 WHERE p = 10",
                    "Modifying Hive table rows is only supported for transactional tables");
            assertQueryFails(
                    "CREATE OR REPLACE TABLE iceberg_with_redirections." + schema + "." + hiveTable + " (a int)",
                    ".*already exists.*");
            assertQueryFails(
                    "SELECT * FROM iceberg_with_redirections." + schema + ".\"" + unpartitionedHiveTable + "$partitions\"",
                    "Table 'iceberg_with_redirections\\." + schema + "\\.\"" + unpartitionedHiveTable + "\\$partitions\"' redirected to 'hive\\." + schema + "\\.\"" + unpartitionedHiveTable + "\\$partitions\"', but the target table .* does not exist");
            assertQueryFails(
                    "SELECT * FROM iceberg_with_redirections." + schema + ".\"" + hiveTable + "$invalid\"",
                    ".*does not exist.*");

            assertUpdate("ALTER TABLE iceberg_with_redirections." + schema + "." + hiveTable + " ADD COLUMN b varchar");
            assertUpdate("ALTER TABLE iceberg_with_redirections." + schema + "." + hiveTable + " RENAME COLUMN b TO c");
            assertUpdate("COMMENT ON TABLE iceberg_with_redirections." + schema + "." + hiveTable + " IS 'hive comment'");
            assertUpdate("COMMENT ON COLUMN iceberg_with_redirections." + schema + "." + hiveTable + ".c IS 'hive col comment'");

            String expectedDescribe = "VALUES ('a', 'integer', '', ''), ('c', 'varchar', '', 'hive col comment'), ('p', 'integer', 'partition key', '')";
            assertQuery("DESCRIBE iceberg_with_redirections." + schema + "." + hiveTable, expectedDescribe);
            assertQuery("DESCRIBE hive." + schema + "." + hiveTable, expectedDescribe);
            assertThat((String) computeScalar("SHOW CREATE TABLE iceberg_with_redirections." + schema + "." + hiveTable))
                    .isEqualTo(computeScalar("SHOW CREATE TABLE hive." + schema + "." + hiveTable))
                    .contains("c varchar COMMENT 'hive col comment'")
                    .contains("COMMENT 'hive comment'");

            assertUpdate("ALTER TABLE iceberg_with_redirections." + schema + "." + hiveTable + " DROP COLUMN c");
            assertQuery("DESCRIBE hive." + schema + "." + hiveTable, "VALUES ('a', 'integer', '', ''), ('p', 'integer', 'partition key', '')");

            // ALTER TABLE RENAME and DROP TABLE through Iceberg -> Hive redirection
            String renamed1 = hiveTable + "_r1";
            String renamed2 = hiveTable + "_r2";
            String renamed3 = hiveTable + "_r3";
            assertQueryFails(
                    "ALTER TABLE iceberg_with_redirections." + schema + "." + hiveTable + " RENAME TO iceberg_with_redirections." + schema + "." + renamed1,
                    ".*Table rename across catalogs is not supported");
            Session redirectSession = testSessionBuilder().setCatalog("iceberg_with_redirections").setSchema(schema).build();
            assertUpdate(redirectSession, "ALTER TABLE " + hiveTable + " RENAME TO " + renamed1);
            assertUpdate(redirectSession, "ALTER TABLE " + renamed1 + " RENAME TO " + schema + "." + renamed2);
            assertUpdate(redirectSession, "ALTER TABLE " + renamed2 + " RENAME TO hive." + schema + "." + renamed3);
            assertQuery("SELECT * FROM hive." + schema + "." + renamed3, "VALUES (1, 10)");
            assertUpdate("DROP TABLE iceberg_with_redirections." + schema + "." + renamed3);
            assertQueryFails("SELECT * FROM hive." + schema + "." + renamed3, ".*does not exist.*");
        }
        finally {
            assertUpdate("DROP TABLE IF EXISTS hive." + schema + "." + unpartitionedHiveTable);
            assertUpdate("DROP TABLE IF EXISTS hive." + schema + "." + hiveTable);
            assertUpdate("DROP TABLE IF EXISTS hive." + schema + "." + hiveTable + "_r1");
            assertUpdate("DROP TABLE IF EXISTS hive." + schema + "." + hiveTable + "_r2");
            assertUpdate("DROP TABLE IF EXISTS hive." + schema + "." + hiveTable + "_r3");
            assertUpdate("DROP SCHEMA IF EXISTS iceberg." + schema);
        }
    }

    @Test
    void testRedirectCatalogMetadataListing()
    {
        String schema = "redirect_meta_" + randomNameSuffix();
        String icebergTable = "redirect_iceberg";
        String hiveTable = "redirect_hive";
        String icebergMaterializedView = "redirect_iceberg_mv";
        String icebergView = "redirect_iceberg_view";
        String hiveView = "redirect_hive_view";

        assertUpdate("CREATE SCHEMA iceberg." + schema);
        try {
            assertUpdate("CREATE TABLE iceberg." + schema + "." + icebergTable + " (a int)");
            assertUpdate("CREATE TABLE hive." + schema + "." + hiveTable + " (a int, p int) WITH (format = 'PARQUET', partitioned_by = ARRAY['p'])");

            // Exact metadata listing of tables, views, and materialized views in iceberg_with_redirections
            assertUpdate("CREATE MATERIALIZED VIEW iceberg_with_redirections." + schema + "." + icebergMaterializedView + " AS SELECT a FROM iceberg." + schema + "." + icebergTable);
            assertUpdate("CREATE VIEW iceberg." + schema + "." + icebergView + " AS SELECT a FROM iceberg." + schema + "." + icebergTable);
            assertUpdate("CREATE VIEW hive." + schema + "." + hiveView + " AS SELECT a FROM hive." + schema + "." + hiveTable);
            assertThat(query("SHOW TABLES FROM iceberg_with_redirections." + schema)).result().onlyColumnAsSet()
                    .containsExactlyInAnyOrder(icebergTable, hiveTable, icebergMaterializedView, icebergView, hiveView);
            assertQuery(
                    "SELECT table_name, column_name FROM iceberg_with_redirections.information_schema.columns WHERE table_schema = '" + schema + "'",
                    "VALUES ('" + icebergTable + "', 'a'), ('" + hiveTable + "', 'a'), ('" + hiveTable + "', 'p'), ('" + icebergMaterializedView + "', 'a'), ('" + icebergView + "', 'a'), ('" + hiveView + "', 'a')");
        }
        finally {
            assertUpdate("DROP VIEW IF EXISTS hive." + schema + "." + hiveView);
            assertUpdate("DROP VIEW IF EXISTS iceberg." + schema + "." + icebergView);
            assertUpdate("DROP MATERIALIZED VIEW IF EXISTS iceberg_with_redirections." + schema + "." + icebergMaterializedView);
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
