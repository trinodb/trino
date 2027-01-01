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
import io.trino.plugin.hive.TestingHivePlugin;
import io.trino.plugin.hive.containers.Hive3FlociDataLake;
import io.trino.plugin.hive.containers.HiveFlociDataLake;
import io.trino.plugin.tpch.TpchPlugin;
import io.trino.testing.DistributedQueryRunner;
import io.trino.testing.QueryRunner;
import io.trino.tpch.TpchTable;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.Disabled;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;
import org.junit.jupiter.api.parallel.Execution;

import java.nio.file.Path;
import java.util.Map;

import static io.trino.plugin.iceberg.IcebergQueryRunner.ICEBERG_CATALOG;
import static io.trino.plugin.tpch.TpchMetadata.TINY_SCHEMA_NAME;
import static io.trino.testing.QueryAssertions.copyTpchTables;
import static io.trino.testing.TestingNames.randomNameSuffix;
import static io.trino.testing.TestingSession.testSessionBuilder;
import static io.trino.testing.containers.Floci.FLOCI_ACCESS_KEY;
import static io.trino.testing.containers.Floci.FLOCI_REGION;
import static io.trino.testing.containers.Floci.FLOCI_SECRET_KEY;
import static java.lang.String.format;
import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.TestInstance.Lifecycle.PER_CLASS;
import static org.junit.jupiter.api.parallel.ExecutionMode.CONCURRENT;

@TestInstance(PER_CLASS)
@Execution(CONCURRENT)
public class TestSharedHiveThriftMetastore
        extends BaseSharedMetastoreTest
{
    private static final String HIVE_CATALOG = "hive";
    private static final String CACHING_CATALOG = "iceberg_with_metastore_cache";

    private String bucketName;

    @Override
    protected QueryRunner createQueryRunner()
            throws Exception
    {
        bucketName = "test-iceberg-shared-metastore" + randomNameSuffix();
        HiveFlociDataLake hiveFlociDataLake = closeAfterClass(new Hive3FlociDataLake(bucketName));
        hiveFlociDataLake.start();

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

        Path dataDirectory = queryRunner.getCoordinator().getBaseDataDir().resolve("iceberg_data");
        dataDirectory.toFile().deleteOnExit();

        queryRunner.installPlugin(new IcebergPlugin());
        Map<String, String> icebergProperties = ImmutableMap.<String, String>builder()
                .put("iceberg.catalog.type", "HIVE_METASTORE")
                .put("hive.metastore.uri", hiveFlociDataLake.getHiveHadoop().getHiveMetastoreEndpoint().toString())
                .put("hive.metastore.thrift.client.read-timeout", "1m") // read timed out sometimes happens with the default timeout
                .put("fs.s3.enabled", "true")
                .put("s3.aws-access-key", FLOCI_ACCESS_KEY)
                .put("s3.aws-secret-key", FLOCI_SECRET_KEY)
                .put("s3.endpoint", hiveFlociDataLake.floci().endpoint().toString())
                .put("s3.region", FLOCI_REGION)
                .put("s3.path-style-access", "true")
                .put("s3.streaming.part-size", "5MB") // minimize memory usage
                .put("s3.max-connections", "2") // verify no leaks
                .put("iceberg.register-table-procedure.enabled", "true")
                .put("iceberg.writer-sort-buffer-size", "1MB")
                .buildOrThrow();
        queryRunner.createCatalog(ICEBERG_CATALOG, "iceberg", icebergProperties);
        queryRunner.createCatalog(
                "iceberg_with_redirections",
                "iceberg",
                ImmutableMap.<String, String>builder()
                        .putAll(icebergProperties)
                        .put("iceberg.hive-catalog-name", "hive")
                        .buildOrThrow());
        // Acts as another cluster that caches tables for longer than any test runs
        queryRunner.createCatalog(
                CACHING_CATALOG,
                "iceberg",
                ImmutableMap.<String, String>builder()
                        .putAll(icebergProperties)
                        .put("hive.metastore-cache-ttl", "1h")
                        .put("iceberg.metadata-cache.enabled", "false") // notice when metadata files are deleted
                        .buildOrThrow());

        queryRunner.installPlugin(new TestingHivePlugin(dataDirectory));
        Map<String, String> hiveProperties = ImmutableMap.<String, String>builder()
                .put("hive.metastore", "thrift")
                .put("hive.metastore.uri", hiveFlociDataLake.getHiveHadoop().getHiveMetastoreEndpoint().toString())
                .put("fs.s3.enabled", "true")
                .put("s3.aws-access-key", FLOCI_ACCESS_KEY)
                .put("s3.aws-secret-key", FLOCI_SECRET_KEY)
                .put("s3.endpoint", hiveFlociDataLake.floci().endpoint().toString())
                .put("s3.region", FLOCI_REGION)
                .put("s3.path-style-access", "true")
                .put("s3.streaming.part-size", "5MB")
                .put("hive.max-partitions-per-scan", "1000")
                .put("hive.max-partitions-for-eager-load", "1000")
                .put("hive.security", "allow-all")
                .buildOrThrow();
        queryRunner.createCatalog(HIVE_CATALOG, "hive", hiveProperties);
        queryRunner.createCatalog(
                "hive_with_redirections",
                "hive",
                ImmutableMap.<String, String>builder()
                        .putAll(hiveProperties).put("hive.iceberg-catalog-name", "iceberg")
                        .buildOrThrow());

        queryRunner.execute("CREATE SCHEMA " + tpchSchema + " WITH (location = 's3://" + bucketName + "/" + tpchSchema + "')");
        copyTpchTables(queryRunner, "tpch", TINY_SCHEMA_NAME, icebergSession, ImmutableList.of(TpchTable.NATION));
        copyTpchTables(queryRunner, "tpch", TINY_SCHEMA_NAME, hiveSession, ImmutableList.of(TpchTable.REGION));
        queryRunner.execute("CREATE SCHEMA " + testSchema + " WITH (location = 's3://" + bucketName + "/" + testSchema + "')");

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

    @Override
    protected String getExpectedHiveCreateSchema(String catalogName)
    {
        return """
               CREATE SCHEMA %s.%s
               WITH (
                  location = 's3://%s/%s'
               )"""
                .formatted(catalogName, tpchSchema, bucketName, tpchSchema);
    }

    @Override
    protected String getExpectedIcebergCreateSchema(String catalogName)
    {
        String expectedIcebergCreateSchema =
                """
                CREATE SCHEMA %s.%s
                AUTHORIZATION USER user
                WITH (
                   location = 's3://%s/%s'
                )\
                """;
        return format(expectedIcebergCreateSchema, catalogName, tpchSchema, bucketName, tpchSchema);
    }

    @Override
    @Test
    @Disabled("view names with $ are not supported")
    public void testRedirectedIcebergViewWithTableSuffix() {}

    @Test
    void testInsertIntoOutdatedTable()
    {
        String name = "test_write_outdated_" + randomNameSuffix();
        String table = "iceberg." + testSchema + "." + name;
        String cachedTable = CACHING_CATALOG + "." + testSchema + "." + name;
        assertUpdate("CREATE TABLE " + table + " AS SELECT 1 x", 1);
        assertQuery("SELECT * FROM " + cachedTable, "VALUES 1");
        assertUpdate("INSERT INTO " + table + " VALUES 2", 1);
        // Queries that only read accept data as old as the cache
        assertQuery("SELECT * FROM " + cachedTable, "VALUES 1");

        assertQueryFails("INSERT INTO " + cachedTable + " SELECT max(x) + 1 FROM " + cachedTable, ".* has changed since the query read it, run the query again");
        assertUpdate("INSERT INTO " + cachedTable + " SELECT max(x) + 1 FROM " + cachedTable, 1);
        assertQuery("SELECT * FROM " + table, "VALUES 1, 2, 3");
        assertQuery("SELECT * FROM " + cachedTable, "VALUES 1, 2, 3");

        assertUpdate("DROP TABLE " + table);
    }

    @Test
    void testInsertIntoOutdatedTableAfterRecreate()
    {
        String name = "test_recreate_outdated_" + randomNameSuffix();
        String table = "iceberg." + testSchema + "." + name;
        String cachedTable = CACHING_CATALOG + "." + testSchema + "." + name;
        assertUpdate("CREATE TABLE " + table + " AS SELECT 1 x", 1);
        assertQuery("SELECT * FROM " + cachedTable, "VALUES 1");
        assertUpdate("DROP TABLE " + table);
        assertUpdate("CREATE TABLE " + table + " AS SELECT 2 x", 1);

        assertUpdate("INSERT INTO " + cachedTable + " VALUES 3", 1);
        assertQuery("SELECT * FROM " + table, "VALUES 2, 3");

        assertUpdate("DROP TABLE " + table);
    }

    @Test
    void testDropOutdatedTableAfterRename()
    {
        String name = "test_drop_outdated_" + randomNameSuffix();
        String table = "iceberg." + testSchema + "." + name;
        String renamedTable = table + "_renamed";
        String cachedTable = CACHING_CATALOG + "." + testSchema + "." + name;
        assertUpdate("CREATE TABLE " + table + " AS SELECT 1 x", 1);
        assertQuery("SELECT * FROM " + cachedTable, "VALUES 1");
        assertUpdate("ALTER TABLE " + table + " RENAME TO " + renamedTable);
        assertUpdate("CREATE TABLE " + table + " AS SELECT 2 x", 1);

        assertUpdate("DROP TABLE " + cachedTable);
        assertQuery("SELECT * FROM " + renamedTable, "VALUES 1");
        assertQueryFails("SELECT * FROM " + table, ".*Table .* does not exist");

        assertUpdate("DROP TABLE " + renamedTable);
    }

    @Test
    void testCommentOnOutdatedView()
    {
        for (String type : ImmutableList.of("VIEW", "MATERIALIZED VIEW")) {
            for (String target : ImmutableList.of(type + " %s", "COLUMN %s.x")) {
                String name = "test_comment_outdated_" + randomNameSuffix();
                String view = "iceberg." + testSchema + "." + name;
                String cachedView = CACHING_CATALOG + "." + testSchema + "." + name;
                assertUpdate("CREATE " + type + " " + view + " AS SELECT 1 x");
                assertQuery("SELECT * FROM " + cachedView, "VALUES 1");
                assertUpdate("CREATE OR REPLACE " + type + " " + view + " AS SELECT 2 x");

                assertUpdate("COMMENT ON " + target.formatted(cachedView) + " IS 'comment'");
                assertQuery("SELECT * FROM " + view, "VALUES 2");

                assertUpdate("DROP " + type + " " + view);
            }
        }
    }

    @Test
    void testOutdatedMaterializedView()
    {
        String name = "test_refresh_outdated_" + randomNameSuffix();
        String view = "iceberg." + testSchema + "." + name;
        String cachedView = CACHING_CATALOG + "." + testSchema + "." + name;
        assertUpdate("CREATE MATERIALIZED VIEW " + view + " AS SELECT 1 x");
        assertQuery("SELECT * FROM " + cachedView, "VALUES 1");
        assertUpdate("COMMENT ON MATERIALIZED VIEW " + view + " IS 'comment'");
        assertUpdate("REFRESH MATERIALIZED VIEW " + cachedView, 1);
        assertThat((String) computeScalar("SHOW CREATE MATERIALIZED VIEW " + view)).contains("COMMENT 'comment'");

        assertQuery("SELECT * FROM " + cachedView, "VALUES 1");
        assertUpdate("CREATE OR REPLACE MATERIALIZED VIEW " + view + " AS SELECT 2 x");

        // The query to store was planned from the outdated definition
        assertQueryFails("REFRESH MATERIALIZED VIEW " + cachedView, ".* has changed since the query read it, run the query again");
        assertUpdate("REFRESH MATERIALIZED VIEW " + cachedView, 1);
        assertQuery("SELECT * FROM " + view, "VALUES 2");

        assertQuery("SELECT * FROM " + cachedView, "VALUES 2");
        assertUpdate("DROP MATERIALIZED VIEW " + view);
        assertUpdate("CREATE MATERIALIZED VIEW " + view + " AS SELECT 3 x");
        // The first query can still use the outdated definition
        assertQuerySucceeds("SELECT * FROM " + cachedView);
        assertQuery("SELECT * FROM " + cachedView, "VALUES 3");

        assertUpdate("DROP MATERIALIZED VIEW " + view);
    }

    @Test
    void testDropOutdatedViewReplacedByTable()
    {
        String name = "test_drop_outdated_view_" + randomNameSuffix();
        String table = "iceberg." + testSchema + "." + name;
        String cachedView = CACHING_CATALOG + "." + testSchema + "." + name;
        assertUpdate("CREATE VIEW " + table + " AS SELECT 1 x");
        assertQuery("SELECT * FROM " + cachedView, "VALUES 1");
        assertUpdate("DROP VIEW " + table);
        assertUpdate("CREATE TABLE " + table + " AS SELECT 2 x", 1);

        assertQueryFails("DROP VIEW " + cachedView, ".*View .* not found");
        assertQuery("SELECT * FROM " + table, "VALUES 2");

        assertUpdate("DROP TABLE " + table);
    }
}
