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

import io.trino.Session;
import io.trino.metastore.Column;
import io.trino.metastore.HiveMetastore;
import io.trino.metastore.HiveMetastoreFactory;
import io.trino.metastore.HiveType;
import io.trino.metastore.StorageFormat;
import io.trino.metastore.Table;
import io.trino.spi.Plugin;
import io.trino.spi.security.Identity;
import io.trino.testing.AbstractTestQueryFramework;
import io.trino.testing.DistributedQueryRunner;
import io.trino.testing.QueryRunner;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.parallel.Execution;

import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;

import static com.google.common.base.Verify.verify;
import static io.airlift.testing.Closeables.closeAllSuppress;
import static io.trino.plugin.hive.TableType.VIRTUAL_VIEW;
import static io.trino.plugin.hive.TestingHiveUtils.getConnectorService;
import static io.trino.plugin.hive.metastore.MetastoreUtil.buildInitialPrivilegeSet;
import static io.trino.testing.TestingNames.randomNameSuffix;
import static io.trino.testing.TestingSession.testSessionBuilder;
import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.parallel.ExecutionMode.SAME_THREAD;

@Execution(SAME_THREAD) // Multiple catalogs share a FileHiveMetastore directory on disk
public class TestHiveViews
        extends AbstractTestQueryFramework
{
    @Override
    protected QueryRunner createQueryRunner()
            throws Exception
    {
        DistributedQueryRunner queryRunner = DistributedQueryRunner.builder(testSessionBuilder().build()).build();
        try {
            Path localFilesystemRoot = queryRunner.getCoordinator().getBaseDataDir().resolve("hive_data");
            verify(localFilesystemRoot.toFile().mkdirs());

            queryRunner.installPlugin(new TestingHivePlugin(localFilesystemRoot));
            queryRunner.installPlugin(new Plugin()
            {
                @Override
                public Set<Class<?>> getFunctions()
                {
                    return Set.of(CanonicalizeHiveTimezoneId.class);
                }
            });

            String metastoreDir = "local:///hive-metastore";
            queryRunner.createCatalog(
                    "hive",
                    "hive",
                    Map.of(
                            "hive.metastore.catalog.dir", metastoreDir,
                            "hive.hive-views.enabled", "true"));
            queryRunner.execute("CREATE SCHEMA hive.default");

            // extra catalog with NANOSECOND timestamp precision
            queryRunner.createCatalog(
                    "hive_timestamp_nanos",
                    "hive",
                    Map.of(
                            "hive.metastore.catalog.dir", metastoreDir,
                            "hive.timestamp-precision", "NANOSECONDS",
                            "hive.hive-views.enabled", "true"));

            // extra catalog with legacy Hive view translation enabled
            queryRunner.createCatalog(
                    "hive_legacy_views",
                    "hive",
                    Map.of(
                            "hive.metastore.catalog.dir", metastoreDir,
                            "hive.hive-views.enabled", "true",
                            "hive.hive-views.legacy-translation", "true"));

            // catalogs with sql-standard security to test definer vs run-as-invoker Hive view semantics;
            // metastore-cache-ttl=0s ensures grants executed on one catalog are immediately visible to the others
            queryRunner.createCatalog(
                    "hive_security_definer",
                    "hive",
                    Map.of(
                            "hive.metastore.catalog.dir", metastoreDir,
                            "hive.metastore-cache-ttl", "0s",
                            "hive.security", "sql-standard",
                            "hive.hive-views.enabled", "true"));
            queryRunner.createCatalog(
                    "hive_security_invoker",
                    "hive",
                    Map.of(
                            "hive.metastore.catalog.dir", metastoreDir,
                            "hive.metastore-cache-ttl", "0s",
                            "hive.security", "sql-standard",
                            "hive.hive-views.enabled", "true",
                            "hive.hive-views.run-as-invoker", "true"));
            queryRunner.createCatalog(
                    "hive_legacy_security_invoker",
                    "hive",
                    Map.of(
                            "hive.metastore.catalog.dir", metastoreDir,
                            "hive.metastore-cache-ttl", "0s",
                            "hive.security", "sql-standard",
                            "hive.hive-views.enabled", "true",
                            "hive.hive-views.legacy-translation", "true",
                            "hive.hive-views.run-as-invoker", "true"));

            return queryRunner;
        }
        catch (Throwable e) {
            closeAllSuppress(e, queryRunner);
            throw e;
        }
    }

    @Test
    public void testViewTimestampPrecision()
    {
        Session defaultSession = getSession();
        Session millisSession = Session.builder(defaultSession)
                .setCatalogSessionProperty("hive", "timestamp_precision", "MILLISECONDS")
                .setCatalogSessionProperty("hive_timestamp_nanos", "timestamp_precision", "MILLISECONDS")
                .build();
        Session nanosSessions = Session.builder(defaultSession)
                .setCatalogSessionProperty("hive", "timestamp_precision", "NANOSECONDS")
                .setCatalogSessionProperty("hive_timestamp_nanos", "timestamp_precision", "NANOSECONDS")
                .build();

        String tableName = "ts_hive_table_" + randomNameSuffix();
        assertUpdate(
                withTimestampPrecision(defaultSession, "hive", HiveTimestampPrecision.NANOSECONDS),
                "CREATE TABLE hive.default." + tableName + " AS SELECT TIMESTAMP '1990-01-02 12:13:14.123456789' ts",
                1);

        // Presto view created with config property set to MILLIS and session property not set
        String prestoViewNameDefault = "presto_view_ts_default_" + randomNameSuffix();
        assertUpdate(defaultSession, "CREATE VIEW hive.default." + prestoViewNameDefault + " AS SELECT * FROM hive.default." + tableName);

        assertThat(query(defaultSession, "SELECT ts FROM hive.default." + prestoViewNameDefault)).matches("VALUES TIMESTAMP '1990-01-02 12:13:14.123'");
        assertThat(query(defaultSession, "SELECT ts FROM hive_timestamp_nanos.default." + prestoViewNameDefault)).matches("VALUES TIMESTAMP '1990-01-02 12:13:14.123'");
        assertThat(query(millisSession, "SELECT ts FROM hive.default." + prestoViewNameDefault)).matches("VALUES TIMESTAMP '1990-01-02 12:13:14.123'");
        assertThat(query(millisSession, "SELECT ts FROM hive_timestamp_nanos.default." + prestoViewNameDefault)).matches("VALUES TIMESTAMP '1990-01-02 12:13:14.123'");
        assertThat(query(nanosSessions, "SELECT ts FROM hive.default." + prestoViewNameDefault)).matches("VALUES TIMESTAMP '1990-01-02 12:13:14.123'");
        assertThat(query(nanosSessions, "SELECT ts FROM hive_timestamp_nanos.default." + prestoViewNameDefault)).matches("VALUES TIMESTAMP '1990-01-02 12:13:14.123'");

        // Presto view created with config property set to MILLIS and session property set to NANOS
        String prestoViewNameNanos = "presto_view_ts_nanos_" + randomNameSuffix();
        assertUpdate(nanosSessions, "CREATE VIEW hive.default." + prestoViewNameNanos + " AS SELECT * FROM hive.default." + tableName);

        assertThat(query(defaultSession, "SELECT ts FROM hive.default." + prestoViewNameNanos)).matches("VALUES TIMESTAMP '1990-01-02 12:13:14.123000000'");
        assertThat(query(defaultSession, "SELECT ts FROM hive_timestamp_nanos.default." + prestoViewNameNanos)).matches("VALUES TIMESTAMP '1990-01-02 12:13:14.123000000'");
        assertThat(query(millisSession, "SELECT ts FROM hive.default." + prestoViewNameNanos)).matches("VALUES TIMESTAMP '1990-01-02 12:13:14.123000000'");
        assertThat(query(millisSession, "SELECT ts FROM hive_timestamp_nanos.default." + prestoViewNameNanos)).matches("VALUES TIMESTAMP '1990-01-02 12:13:14.123000000'");
        assertThat(query(nanosSessions, "SELECT ts FROM hive.default." + prestoViewNameNanos)).matches("VALUES TIMESTAMP '1990-01-02 12:13:14.123000000'");
        assertThat(query(nanosSessions, "SELECT ts FROM hive_timestamp_nanos.default." + prestoViewNameNanos)).matches("VALUES TIMESTAMP '1990-01-02 12:13:14.123000000'");

        // Hive view reflects the reading catalog's timestamp precision
        String hiveViewName = "hive_view_ts_" + randomNameSuffix();
        createHiveView(hiveViewName, List.of(column("ts", HiveType.HIVE_TIMESTAMP)), "SELECT `ts` FROM `default`.`" + tableName + "`");
        try {
            assertQuery("SELECT CAST(ts AS varchar) FROM hive.default." + hiveViewName, "VALUES '1990-01-02 12:13:14.123'");
            assertQuery("SELECT CAST(ts AS varchar) FROM hive_timestamp_nanos.default." + hiveViewName, "VALUES '1990-01-02 12:13:14.123456789'");
        }
        finally {
            dropHiveView("default", hiveViewName);
            assertUpdate("DROP VIEW IF EXISTS hive.default." + prestoViewNameDefault);
            assertUpdate("DROP VIEW IF EXISTS hive.default." + prestoViewNameNanos);
            assertUpdate("DROP TABLE IF EXISTS hive.default." + tableName);
        }
    }

    @Test
    public void testCoralHiveViewsBasicAndExpressions()
    {
        String table = "coral_view_base_" + randomNameSuffix();
        String basicView = "coral_view_basic_" + randomNameSuffix();
        String cteView = "coral_view_cte_" + randomNameSuffix();
        String complexView = "coral_view_complex_" + randomNameSuffix();
        String arrayIndexView = "coral_view_array_index_" + randomNameSuffix();
        String explodeView = "coral_view_explode_" + randomNameSuffix();
        String pmodView = "coral_view_pmod_" + randomNameSuffix();
        String currentUserView = "coral_view_user_" + randomNameSuffix();
        String unionView = "coral_view_union_" + randomNameSuffix();
        String unsupportedView = "coral_view_unsupported_" + randomNameSuffix();

        assertUpdate("CREATE TABLE hive.default.%s AS SELECT * FROM (VALUES (1, 'a', ARRAY[10, 20]), (2, 'b', ARRAY[30, 40])) t(id, name, nums)".formatted(table), 2);
        try {
            createHiveView(
                    basicView,
                    List.of(column("id", HiveType.HIVE_INT), column("name", HiveType.HIVE_STRING)),
                    "SELECT id, name FROM `default`.`" + table + "`");
            createHiveView(
                    cteView,
                    List.of(column("id", HiveType.HIVE_INT)),
                    "WITH q1 AS (SELECT id FROM `default`.`" + table + "`), q2 AS (SELECT id FROM q1 WHERE id > 1) SELECT id FROM q2");
            createHiveView(
                    complexView,
                    List.of(column("arr_elem", HiveType.HIVE_INT), column("m_val", HiveType.HIVE_STRING)),
                    "SELECT array(100, 200)[1] AS arr_elem, map('k', 'v')['k'] AS m_val");
            createHiveView(
                    arrayIndexView,
                    List.of(column("elem", HiveType.HIVE_INT)),
                    "SELECT nums[id - 1] AS elem FROM `default`.`" + table + "`");
            createHiveView(
                    explodeView,
                    List.of(column("id", HiveType.HIVE_INT), column("num", HiveType.HIVE_INT)),
                    "SELECT id, num FROM `default`.`" + table + "` LATERAL VIEW explode(nums) t AS num");
            createHiveView(
                    pmodView,
                    List.of(column("r", HiveType.HIVE_INT)),
                    "SELECT pmod(-7, 3) AS r");
            createHiveView(
                    currentUserView,
                    List.of(column("u", HiveType.HIVE_STRING)),
                    "SELECT current_user() AS u");
            createHiveView(
                    unionView,
                    List.of(column("id", HiveType.HIVE_INT)),
                    "SELECT id FROM `default`.`" + table + "` UNION ALL SELECT 3 AS id");
            createHiveView(
                    unsupportedView,
                    List.of(column("x", HiveType.HIVE_STRING)),
                    "SELECT reflect('java.lang.String', 'valueOf', 1) AS x");

            assertQuery("SELECT * FROM hive.default." + basicView, "VALUES (1, 'a'), (2, 'b')");
            assertQuery("SELECT * FROM hive.default." + cteView, "VALUES 2");
            assertQuery("SELECT * FROM hive.default." + complexView, "VALUES (200, 'v')");
            assertQuery("SELECT * FROM hive.default." + arrayIndexView, "VALUES 10, 40");
            assertQuery("SELECT * FROM hive.default." + explodeView, "VALUES (1, 10), (1, 20), (2, 30), (2, 40)");
            assertQuery("SELECT * FROM hive.default." + pmodView, "VALUES 2");
            assertQuery("SELECT * FROM hive.default." + currentUserView, "VALUES 'user'");
            assertQuery("SELECT * FROM hive.default." + unionView, "VALUES 1, 2, 3");
            assertThat(computeScalar("SHOW CREATE VIEW hive.default." + basicView)).isEqualTo(
                    """
                    CREATE VIEW hive.default.%s SECURITY DEFINER AS
                    SELECT
                      "%s"."id" "id"
                    , "%s"."name" "name"
                    FROM
                      "default"."%s" "%s"
                    """.formatted(basicView, table, table, table, table).stripTrailing());
            assertQueryFails("SELECT * FROM hive.default." + unsupportedView, ".*Failed to translate Hive view.*");
        }
        finally {
            for (String view : List.of(basicView, cteView, complexView, arrayIndexView, explodeView, pmodView, currentUserView, unionView, unsupportedView)) {
                dropHiveView("default", view);
            }
            assertUpdate("DROP TABLE IF EXISTS hive.default." + table);
        }
    }

    @Test
    public void testCoralHiveViewCharVarcharUnion()
    {
        String table = "union_char_varchar_" + randomNameSuffix();
        String view = "union_char_varchar_view_" + randomNameSuffix();

        assertUpdate("CREATE TABLE hive.default.%s (a_char char(1), a_varchar varchar(1024))".formatted(table));
        assertUpdate("INSERT INTO hive.default.%s VALUES ('a', 'Trino'), (NULL, NULL)".formatted(table), 2);
        createHiveView(
                view,
                List.of(column("col", HiveType.HIVE_STRING)),
                "SELECT `a_char` AS `col` FROM `default`.`%s` UNION ALL SELECT `a_varchar` AS `col` FROM `default`.`%s`".formatted(table, table));
        try {
            assertQuery("SELECT * FROM hive.default." + view, "VALUES 'a', 'Trino', NULL, NULL");
        }
        finally {
            dropHiveView("default", view);
            assertUpdate("DROP TABLE IF EXISTS hive.default." + table);
        }
    }

    @Test
    public void testCoralHiveViewNestedFieldWithReservedNames()
    {
        String table = "nested_reserved_src_" + randomNameSuffix();
        String view = "nested_reserved_view_" + randomNameSuffix();

        assertUpdate("CREATE TABLE hive.default.%s (nested_lower ROW(\"from\" bigint), nested_upper ROW(\"FROM\" bigint), nested_quote ROW(\"do...from\" bigint))".formatted(table));
        assertUpdate("INSERT INTO hive.default.%s VALUES (ROW(1), ROW(2), ROW(3))".formatted(table), 1);
        createHiveView(
                view,
                List.of(
                        column("nested_lower", HiveType.valueOf("struct<from:bigint>")),
                        column("nested_upper", HiveType.valueOf("struct<from:bigint>")),
                        column("nested_quote", HiveType.valueOf("struct<do...from:bigint>"))),
                "SELECT `nested_lower`, `nested_upper`, `nested_quote` FROM `default`.`" + table + "`");
        try {
            assertQuery(
                    "SELECT nested_lower.\"from\", nested_upper.\"from\", nested_quote.\"do...from\" FROM hive.default." + view,
                    "VALUES (1, 2, 3)");
        }
        finally {
            dropHiveView("default", view);
            assertUpdate("DROP TABLE IF EXISTS hive.default." + table);
        }
    }

    @Test
    public void testUntranslatableHiveViewInMetadataListings()
    {
        String schema = "failing_views_" + randomNameSuffix();
        String baseTable = "base_table_" + randomNameSuffix();
        String droppedTable = "dropped_table_" + randomNameSuffix();
        String validView = "valid_view";
        String failingView = "failing_view";

        assertUpdate("CREATE SCHEMA hive." + schema);
        try {
            assertUpdate("CREATE TABLE hive.%s.%s (id int)".formatted(schema, baseTable));
            assertUpdate("CREATE TABLE hive.%s.%s (col0 bigint)".formatted(schema, droppedTable));
            createHiveView(schema, validView, List.of(column("id", HiveType.HIVE_INT)), List.of(), "SELECT id FROM `%s`.`%s`".formatted(schema, baseTable));
            createHiveView(schema, failingView, List.of(column("col0", HiveType.HIVE_LONG)), List.of(), "SELECT col0 FROM `%s`.`%s`".formatted(schema, droppedTable));
            assertUpdate("DROP TABLE hive.%s.%s".formatted(schema, droppedTable));

            assertQueryFails("SELECT * FROM hive.%s.%s".formatted(schema, failingView), ".*Failed to translate Hive view.*");

            assertQuery(
                    "SELECT table_name FROM hive.information_schema.views WHERE table_schema = '%s'".formatted(schema),
                    "VALUES '%s'".formatted(validView));
            assertQuery(
                    "SELECT table_name FROM hive.information_schema.views WHERE table_schema = '%s' AND table_name = '%s'".formatted(schema, validView),
                    "VALUES '%s'".formatted(validView));
            assertQueryReturnsEmptyResult(
                    "SELECT table_name FROM hive.information_schema.views WHERE table_schema = '%s' AND table_name = '%s'".formatted(schema, failingView));
            assertQuery(
                    "SELECT table_name, column_name FROM hive.information_schema.columns WHERE table_schema = '%s'".formatted(schema),
                    "VALUES ('%s', 'id'), ('%s', 'id'), ('%s', 'col0')".formatted(baseTable, validView, failingView));
            assertQuery(
                    "SELECT table_name, column_name FROM hive.information_schema.columns WHERE table_schema = '%s' AND table_name IN ('%s', '%s')".formatted(schema, validView, failingView),
                    "VALUES ('%s', 'id')".formatted(validView));
            assertQueryReturnsEmptyResult(
                    "SELECT * FROM hive.information_schema.columns WHERE table_schema = '%s' AND table_name = '%s'".formatted(schema, failingView));

            assertQuery(
                    "SELECT table_name FROM system.jdbc.tables WHERE table_cat = 'hive' AND table_schem = '%s' AND table_type = 'VIEW'".formatted(schema),
                    "VALUES '%s', '%s'".formatted(validView, failingView));
            assertQuery(
                    "SELECT table_name FROM system.jdbc.tables WHERE table_cat = 'hive' AND table_schem = '%s' AND table_name = '%s'".formatted(schema, validView),
                    "VALUES '%s'".formatted(validView));
            assertQueryFails(
                    "SELECT table_name FROM system.jdbc.tables WHERE table_cat = 'hive' AND table_schem = '%s' AND table_name = '%s'".formatted(schema, failingView),
                    ".*Failed to translate Hive view '%s\\.%s'.*".formatted(schema, failingView));
            assertQuery(
                    "SELECT table_name, column_name FROM system.jdbc.columns WHERE table_cat = 'hive' AND table_schem = '%s' AND table_name IN ('%s', '%s')".formatted(schema, validView, failingView),
                    "VALUES ('%s', 'id'), ('%s', 'col0')".formatted(validView, failingView));
            assertQueryReturnsEmptyResult(
                    "SELECT * FROM system.jdbc.columns WHERE table_cat = 'hive' AND table_schem = '%s' AND table_name = '%s'".formatted(schema, failingView));
        }
        finally {
            dropHiveView(schema, validView);
            dropHiveView(schema, failingView);
            assertUpdate("DROP TABLE IF EXISTS hive.%s.%s".formatted(schema, baseTable));
            assertUpdate("DROP TABLE IF EXISTS hive.%s.%s".formatted(schema, droppedTable));
            assertUpdate("DROP SCHEMA IF EXISTS hive." + schema);
        }
    }

    @Test
    public void testLegacyHiveViews()
    {
        String table = "legacy_view_base_" + randomNameSuffix();
        String basicView = "legacy_view_basic_" + randomNameSuffix();
        String cteView = "legacy_view_cte_" + randomNameSuffix();
        String unionView = "legacy_view_union_" + randomNameSuffix();
        String currentUserView = "legacy_view_user_" + randomNameSuffix();
        String unsupportedView = "legacy_view_unsupported_" + randomNameSuffix();

        assertUpdate("CREATE TABLE hive.default.%s AS SELECT * FROM (VALUES (1, 'a'), (2, 'b')) t(id, name)".formatted(table), 2);
        try {
            createHiveView(
                    basicView,
                    List.of(column("id", HiveType.HIVE_INT), column("name", HiveType.HIVE_STRING)),
                    "SELECT `id`, `name` FROM `default`.`" + table + "`");
            createHiveView(
                    cteView,
                    List.of(column("id", HiveType.HIVE_INT)),
                    "WITH q1 AS (SELECT `id` FROM `default`.`" + table + "`) SELECT `id` FROM q1 WHERE `id` > 1");
            createHiveView(
                    unionView,
                    List.of(column("id", HiveType.HIVE_INT)),
                    "SELECT `id` FROM `default`.`" + table + "` UNION ALL SELECT 3 AS `id`");
            createHiveView(
                    currentUserView,
                    List.of(column("u", HiveType.HIVE_STRING)),
                    "SELECT current_user() AS u");
            createHiveView(
                    unsupportedView,
                    List.of(column("x", HiveType.HIVE_STRING)),
                    "SELECT reflect('java.lang.String', 'valueOf', 1) AS x");

            assertQuery("SELECT * FROM hive_legacy_views.default." + basicView, "VALUES (1, 'a'), (2, 'b')");
            assertQuery("SELECT * FROM hive_legacy_views.default." + cteView, "VALUES 2");
            assertQuery("SELECT * FROM hive_legacy_views.default." + unionView, "VALUES 1, 2, 3");
            assertQueryFails("SELECT * FROM hive_legacy_views.default." + currentUserView, ".*Failed parsing stored view.*");
            assertThat(computeScalar("SHOW CREATE VIEW hive_legacy_views.default." + basicView)).isEqualTo(
                    """
                    CREATE VIEW hive_legacy_views.default.%s SECURITY DEFINER AS
                    SELECT
                      "id"
                    , "name"
                    FROM
                      "default"."%s"
                    """.formatted(basicView, table).stripTrailing());
            assertQueryFails("SELECT * FROM hive_legacy_views.default." + unsupportedView, ".*Function 'reflect' not registered.*");
        }
        finally {
            for (String view : List.of(basicView, cteView, unionView, currentUserView, unsupportedView)) {
                dropHiveView("default", view);
            }
            assertUpdate("DROP TABLE IF EXISTS hive.default." + table);
        }
    }

    @Test
    public void testLegacyPartitionedHiveView()
    {
        String table = "legacy_part_table_" + randomNameSuffix();
        String view = "legacy_part_view_" + randomNameSuffix();

        assertUpdate("CREATE TABLE hive.default.%s (some_id varchar(25), ds varchar(25)) WITH (partitioned_by = ARRAY['ds'])".formatted(table));
        assertUpdate("INSERT INTO hive.default.%s VALUES ('1', '2022-09-17')".formatted(table), 1);
        createHiveView(
                "default",
                view,
                List.of(column("some_id", HiveType.HIVE_STRING)),
                List.of(column("ds", HiveType.HIVE_STRING)),
                "SELECT `some_id`, `ds` FROM `default`.`" + table + "`");
        try {
            assertQuery("SELECT some_id, ds FROM hive_legacy_views.default." + view, "VALUES ('1', '2022-09-17')");
        }
        finally {
            dropHiveView("default", view);
            assertUpdate("DROP TABLE IF EXISTS hive.default." + table);
        }
    }

    @Test
    public void testHiveViewsRunAsInvoker()
    {
        Session owner = getSession();
        Session invoker = Session.builder(getSession())
                .setIdentity(Identity.ofUser("bob"))
                .build();

        String table = "invoker_view_base_" + randomNameSuffix();
        String tableView = "invoker_view_table_" + randomNameSuffix();
        String currentUserView = "invoker_view_user_" + randomNameSuffix();

        assertUpdate(owner, "CREATE TABLE hive_security_definer.default.%s AS SELECT 1 AS id, 'a' AS name".formatted(table), 1);
        try {
            createHiveView(
                    tableView,
                    List.of(column("id", HiveType.HIVE_INT), column("name", HiveType.HIVE_STRING)),
                    "SELECT `id`, `name` FROM `default`.`" + table + "`");
            createHiveView(
                    currentUserView,
                    List.of(column("u", HiveType.HIVE_STRING)),
                    "SELECT current_user() AS u");

            assertUpdate(owner, "GRANT SELECT ON hive_security_definer.default." + tableView + " TO USER bob");
            assertUpdate(owner, "GRANT SELECT ON hive_security_definer.default." + currentUserView + " TO USER bob");

            // Definer mode uses view owner's privileges while current_user() evaluates to the session user
            assertQuery(invoker, "SELECT * FROM hive_security_definer.default." + tableView, "VALUES (1, 'a')");
            assertQuery(invoker, "SELECT * FROM hive_security_definer.default." + currentUserView, "VALUES 'bob'");

            // Run-as-invoker mode checks invoker's privileges on the underlying table
            assertQuery(owner, "SELECT * FROM hive_security_invoker.default." + tableView, "VALUES (1, 'a')");
            assertQuery(owner, "SELECT * FROM hive_legacy_security_invoker.default." + tableView, "VALUES (1, 'a')");
            assertQuery(invoker, "SELECT * FROM hive_security_invoker.default." + currentUserView, "VALUES 'bob'");
            assertQueryFails(invoker, "SELECT * FROM hive_security_invoker.default." + tableView, "Access Denied: Cannot select from table default\\." + table);
            assertQueryFails(invoker, "SELECT * FROM hive_legacy_security_invoker.default." + tableView, "Access Denied: Cannot select from table default\\." + table);

            // Granting SELECT on the underlying table allows invoker access in both Coral and legacy translators
            assertUpdate(owner, "GRANT SELECT ON hive_security_definer.default." + table + " TO USER bob");
            assertQuery(invoker, "SELECT * FROM hive_security_invoker.default." + tableView, "VALUES (1, 'a')");
            assertQuery(invoker, "SELECT * FROM hive_legacy_security_invoker.default." + tableView, "VALUES (1, 'a')");
        }
        finally {
            dropHiveView("default", tableView);
            dropHiveView("default", currentUserView);
            assertUpdate(owner, "DROP TABLE IF EXISTS hive_security_definer.default." + table);
        }
    }

    @Test
    public void testCoralFromUtcTimestampAndCornerCases()
    {
        String typesTable = "from_utc_types_" + randomNameSuffix();
        String typesView = "from_utc_types_view_" + randomNameSuffix();
        String cornerTable = "from_utc_corner_" + randomNameSuffix();
        String cornerView = "from_utc_corner_view_" + randomNameSuffix();
        String invalidTzView = "from_utc_invalid_tz_view_" + randomNameSuffix();

        assertUpdate(
                "CREATE TABLE hive.default." + typesTable + " (" +
                        "source_tinyint tinyint, " +
                        "source_smallint smallint, " +
                        "source_integer int, " +
                        "source_bigint bigint, " +
                        "source_float real, " +
                        "source_double double, " +
                        "source_decimal_three decimal(10,3), " +
                        "source_decimal_zero decimal(10,0), " +
                        "source_timestamp timestamp(3), " +
                        "source_date date)");
        assertUpdate(
                "INSERT INTO hive.default." + typesTable + " VALUES (" +
                        "TINYINT '123', SMALLINT '10123', 259200123, 2592000123, " +
                        "REAL '2592000.0', DOUBLE '2592000.123', DECIMAL '2592000.123', DECIMAL '2592000', " +
                        "TIMESTAMP '1970-01-30 16:00:00.000', DATE '1970-01-30')",
                1);
        assertUpdate(
                "CREATE TABLE hive.default." + cornerTable + " AS SELECT * FROM (VALUES " +
                        "CAST(-5000000000001 AS BIGINT), CAST(-1000000000001 AS BIGINT), CAST(-1 AS BIGINT), CAST(1 AS BIGINT), CAST(5000000000001 AS BIGINT)" +
                        ") t(source_bigint)",
                5);
        try {
            createHiveView(
                    typesView,
                    List.of(
                            column("ts_tinyint", HiveType.HIVE_STRING),
                            column("ts_tinyint_short_tz", HiveType.HIVE_STRING),
                            column("ts_smallint", HiveType.HIVE_STRING),
                            column("ts_integer", HiveType.HIVE_STRING),
                            column("ts_bigint", HiveType.HIVE_STRING),
                            column("ts_float", HiveType.HIVE_STRING),
                            column("ts_double", HiveType.HIVE_STRING),
                            column("ts_decimal_three", HiveType.HIVE_STRING),
                            column("ts_decimal_zero", HiveType.HIVE_STRING),
                            column("ts_timestamp", HiveType.HIVE_STRING),
                            column("ts_date", HiveType.HIVE_STRING)),
                    "SELECT " +
                            "CAST(from_utc_timestamp(source_tinyint, 'America/Los_Angeles') AS STRING) ts_tinyint, " +
                            "CAST(from_utc_timestamp(source_tinyint, 'PST') AS STRING) ts_tinyint_short_tz, " +
                            "CAST(from_utc_timestamp(source_smallint, 'America/Los_Angeles') AS STRING) ts_smallint, " +
                            "CAST(from_utc_timestamp(source_integer, 'America/Los_Angeles') AS STRING) ts_integer, " +
                            "CAST(from_utc_timestamp(source_bigint, 'America/Los_Angeles') AS STRING) ts_bigint, " +
                            "CAST(from_utc_timestamp(source_float, 'America/Los_Angeles') AS STRING) ts_float, " +
                            "CAST(from_utc_timestamp(source_double, 'America/Los_Angeles') AS STRING) ts_double, " +
                            "CAST(from_utc_timestamp(source_decimal_three, 'America/Los_Angeles') AS STRING) ts_decimal_three, " +
                            "CAST(from_utc_timestamp(source_decimal_zero, 'America/Los_Angeles') AS STRING) ts_decimal_zero, " +
                            "CAST(from_utc_timestamp(source_timestamp, 'America/Los_Angeles') AS STRING) ts_timestamp, " +
                            "CAST(from_utc_timestamp(source_date, 'America/Los_Angeles') AS STRING) ts_date " +
                            "FROM `default`.`" + typesTable + "`");
            createHiveView(
                    cornerView,
                    List.of(column("ts_bigint", HiveType.HIVE_STRING)),
                    "SELECT CAST(from_utc_timestamp(source_bigint, 'America/Los_Angeles') AS STRING) ts_bigint FROM `default`.`" + cornerTable + "`");
            createHiveView(
                    invalidTzView,
                    List.of(column("ts_timestamp", HiveType.HIVE_STRING)),
                    "SELECT CAST(from_utc_timestamp(source_timestamp, 'Matrix/Zion') AS STRING) ts_timestamp FROM `default`.`" + typesTable + "`");

            assertQuery(
                    "SELECT * FROM hive.default." + typesView,
                    "VALUES (" +
                            "'1969-12-31 16:00:00.123', '1969-12-31 16:00:00.123', '1969-12-31 16:00:10.123', " +
                            "'1970-01-03 16:00:00.123', '1970-01-30 16:00:00.123', '1970-01-30 16:00:00.000', " +
                            "'1970-01-30 16:00:00.123', '1970-01-30 16:00:00.123', '1970-01-30 16:00:00.000', " +
                            "'1970-01-30 08:00:00.000', '1970-01-29 16:00:00.000')");
            assertQuery(
                    "SELECT * FROM hive.default." + cornerView,
                    "VALUES '1811-07-23 07:13:41.999', '1938-04-24 14:13:19.999', '1969-12-31 15:59:59.999', '1969-12-31 16:00:00.001', '2128-06-11 01:53:20.001'");
            assertQueryFails(
                    "SELECT * FROM hive.default." + invalidTzView,
                    ".*'Matrix/Zion' is not a valid time zone.*");
        }
        finally {
            for (String view : List.of(typesView, cornerView, invalidTzView)) {
                dropHiveView("default", view);
            }
            assertUpdate("DROP TABLE IF EXISTS hive.default." + typesTable);
            assertUpdate("DROP TABLE IF EXISTS hive.default." + cornerTable);
        }
    }

    @Test
    public void testCoralCastTimestampAsDecimal()
    {
        String table = "cast_ts_decimal_" + randomNameSuffix();
        String view = "cast_ts_decimal_view_" + randomNameSuffix();
        assertUpdate("CREATE TABLE hive.default." + table + " (a_timestamp timestamp(3))");
        assertUpdate("INSERT INTO hive.default." + table + " VALUES (TIMESTAMP '1990-01-02 12:13:14.123')", 1);
        createHiveView(
                view,
                List.of(column("a_cast_timestamp", HiveType.valueOf("decimal(10,0)"))),
                "SELECT CAST(a_timestamp AS DECIMAL(10,0)) a_cast_timestamp FROM `default`.`" + table + "`");
        try {
            assertThat(query("SELECT * FROM hive.default." + view)).matches("VALUES CAST(631282394 AS DECIMAL(10,0))");
        }
        finally {
            dropHiveView("default", view);
            assertUpdate("DROP TABLE IF EXISTS hive.default." + table);
        }
    }

    @Test
    public void testCoralLateralViewExplodeStructsAndJsonTuple()
    {
        String structsTable = "page_ads_structs_" + randomNameSuffix();
        String explodeView = "hive_lateral_structs_" + randomNameSuffix();
        String outerExplodeView = "hive_lateral_structs_outer_" + randomNameSuffix();
        String jsonTable = "json_tuple_table_" + randomNameSuffix();
        String jsonView = "json_tuple_view_" + randomNameSuffix();

        assertUpdate("CREATE TABLE hive.default." + structsTable + " (pageid varchar, adid_list array(row(a integer, b integer)))");
        assertUpdate(
                "INSERT INTO hive.default." + structsTable + " VALUES " +
                        "('two', ARRAY[ROW(11, 12), ROW(13, 14)]), " +
                        "('nothing', NULL), " +
                        "('zero', ARRAY[]), " +
                        "('one', ARRAY[ROW(42, 43)])",
                4);
        assertUpdate(
                "CREATE TABLE hive.default." + jsonTable + " AS " +
                        "SELECT 3 id, CAST('{\"user_id\": 1000, \"first.name\": \"Mateusz\", \"Last Name\": \"Gajewski\", \".NET\": true, \"aNull\": null}' AS varchar) jsonstr",
                1);
        try {
            createHiveView(
                    explodeView,
                    List.of(column("pageid", HiveType.HIVE_STRING), column("adid", HiveType.valueOf("struct<a:int,b:int>"))),
                    "SELECT pageid, adid FROM `default`.`" + structsTable + "` LATERAL VIEW explode(adid_list) adTable AS adid");
            createHiveView(
                    outerExplodeView,
                    List.of(column("pageid", HiveType.HIVE_STRING), column("adid", HiveType.valueOf("struct<a:int,b:int>"))),
                    "SELECT pageid, adid FROM `default`.`" + structsTable + "` LATERAL VIEW OUTER explode(adid_list) adTable AS adid");
            createHiveView(
                    jsonView,
                    List.of(
                            column("id", HiveType.HIVE_INT),
                            column("a", HiveType.HIVE_STRING),
                            column("b", HiveType.HIVE_STRING),
                            column("c", HiveType.HIVE_STRING),
                            column("d", HiveType.HIVE_STRING),
                            column("e", HiveType.HIVE_STRING),
                            column("f", HiveType.HIVE_STRING)),
                    "SELECT `t`.`id`, `x`.`a`, `x`.`b`, `x`.`c`, `x`.`d`, `x`.`e`, `x`.`f` FROM `default`.`" + jsonTable + "` AS `t` " +
                            "LATERAL VIEW json_tuple(`t`.`jsonstr`, \"first.name\", \"Last Name\", '.NET', \"user_id\", \"aNull\", \"nonexistentField\") `x` AS `a`, `b`, `c`, `d`, `e`, `f`");

            assertQuery(
                    "SELECT pageid, adid.a, adid.b FROM hive.default." + explodeView,
                    "VALUES ('two', 11, 12), ('two', 13, 14), ('one', 42, 43)");
            assertQuery(
                    "SELECT pageid, adid.a, adid.b FROM hive.default." + outerExplodeView,
                    "VALUES ('two', 11, 12), ('two', 13, 14), ('one', 42, 43), ('nothing', NULL, NULL), ('zero', NULL, NULL)");
            assertQuery(
                    "SELECT * FROM hive.default." + jsonView,
                    "VALUES (3, 'Mateusz', 'Gajewski', 'true', '1000', CAST(NULL AS varchar), CAST(NULL AS varchar))");
        }
        finally {
            for (String view : List.of(explodeView, outerExplodeView, jsonView)) {
                dropHiveView("default", view);
            }
            assertUpdate("DROP TABLE IF EXISTS hive.default." + structsTable);
            assertUpdate("DROP TABLE IF EXISTS hive.default." + jsonTable);
        }
    }

    @Test
    public void testCoralSyntaxEdgeCasesAndMetadata()
    {
        String tableA = "namesake_a_" + randomNameSuffix();
        String tableB = "namesake_b_" + randomNameSuffix();
        String digitTable = "7_table_with_number_" + randomNameSuffix();
        String paramTable = "param_types_" + randomNameSuffix();
        String richBase = "rich_base_" + randomNameSuffix();
        String richJoin = "rich_join_" + randomNameSuffix();

        String aliasCaseView = "namesake_case_view_" + randomNameSuffix();
        String digitView = "digit_ident_view_" + randomNameSuffix();
        String outerParenView = "outer_paren_view_" + randomNameSuffix();
        String nestedGroupByView = "nested_groupby_view_" + randomNameSuffix();
        String richSyntaxView = "rich_syntax_view_" + randomNameSuffix();
        String paramView = "param_types_view_" + randomNameSuffix();
        String staleUnnamedView = "stale_unnamed_view_" + randomNameSuffix();

        assertUpdate("CREATE TABLE hive.default." + tableA + " (some_id varchar)");
        assertUpdate("INSERT INTO hive.default." + tableA + " VALUES ('hive')", 1);
        assertUpdate("CREATE TABLE hive.default." + tableB + " (some_id varchar)");
        assertUpdate("INSERT INTO hive.default." + tableB + " VALUES (' hive ')", 1);
        assertUpdate("CREATE TABLE hive.default.\"" + digitTable + "\" AS SELECT VARCHAR 'abc' x", 1);
        assertUpdate("CREATE TABLE hive.default." + paramTable + " (a decimal(20,4), b bigint, c varchar(20))");
        assertUpdate("INSERT INTO hive.default." + paramTable + " VALUES (DECIMAL '1.2345', 42, 'bar')", 1);
        assertUpdate("CREATE TABLE hive.default." + richBase + " AS SELECT * FROM (VALUES (0, 'ALGERIA', 0), (1, 'ARGENTINA', 1), (2, 'BRAZIL', 1), (17, 'PERU', 1)) t(n_nationkey, n_name, n_regionkey)", 4);
        assertUpdate("CREATE TABLE hive.default." + richJoin + " AS SELECT * FROM (VALUES (1, 1500, DATE '1996-01-02'), (2, 2000, DATE '1996-12-01')) t(o_orderkey, o_custkey, o_orderdate)", 2);

        try {
            createHiveView(
                    aliasCaseView,
                    List.of(column("some_id", HiveType.HIVE_STRING)),
                    "SELECT a.some_id FROM `default`.`" + tableA + "` a " +
                            "LEFT JOIN (SELECT trim(SOME_ID) AS SOME_ID FROM `default`.`" + tableB + "`) b " +
                            "ON a.some_id = b.some_id WHERE a.some_id != ''");
            createHiveView(
                    digitView,
                    List.of(column("x", HiveType.HIVE_STRING)),
                    "SELECT * FROM `default`.`" + digitTable + "`");
            createHiveView(
                    outerParenView,
                    List.of(column("col", HiveType.HIVE_STRING)),
                    "(SELECT 'parentheses' AS col FROM `default`.`" + tableA + "` LIMIT 1)");
            createHiveView(
                    nestedGroupByView,
                    List.of(column("n_regionkey", HiveType.HIVE_INT), column("count", HiveType.HIVE_LONG)),
                    "SELECT n_regionkey, count(1) count FROM (SELECT n_regionkey FROM `default`.`" + richBase + "` GROUP BY n_regionkey) t GROUP BY n_regionkey");
            createHiveView(
                    richSyntaxView,
                    List.of(
                            column("n_nationkey", HiveType.HIVE_INT),
                            column("n_name", HiveType.HIVE_STRING),
                            column("n_regionkey", HiveType.HIVE_INT),
                            column("region_between_1_2", HiveType.HIVE_BOOLEAN),
                            column("starts_with_a", HiveType.HIVE_INT),
                            column("not_peru", HiveType.HIVE_INT),
                            column("contains_n", HiveType.HIVE_INT),
                            column("is_something", HiveType.HIVE_STRING),
                            column("coalesced_name", HiveType.HIVE_STRING),
                            column("rounded_tan", HiveType.HIVE_DOUBLE),
                            column("the_orderdate", HiveType.HIVE_DATE),
                            column("arithmetic", HiveType.HIVE_INT)),
                    "SELECT " +
                            "`n_nationkey`, n_name, `n_regionkey` AS `n_regionkey`, " +
                            "n_regionkey BETWEEN 1 AND 2 AS region_between_1_2, " +
                            "IF(`n`.`n_name` IN ('ALGERIA', 'ARGENTINA'), 1, 0) AS `starts_with_a`, " +
                            "IF(`n`.`n_name` != 'PERU', 1, 0) `not_peru`, " +
                            "IF(`n`.`n_name` LIKE '%N%', 1, 0) `CONTAINS_N`, " +
                            "CASE WHEN n_name = \"BRAZIL\" THEN 'is BRAZIL' WHEN n_name = \"ALGERIA\" THEN 'is ALGERIA' ELSE \"\" END is_something, " +
                            "COALESCE(IF(n_name LIKE 'A%', NULL, n_name), 'A%') AS coalesced_name, " +
                            "round(tan(n_nationkey), 3) AS rounded_tan, " +
                            "o_orderdate AS the_orderdate, " +
                            "`n`.`n_nationkey` + `n_nationkey` + n.n_nationkey + n_nationkey + 10000 - -1 AS arithmetic--inline comment\n" +
                            "FROM `default`.`" + richBase + "` AS `n` " +
                            "LEFT JOIN (SELECT * FROM `default`.`" + richJoin + "` WHERE o_custkey > 1000) `o` ON `o`.`o_orderkey` = `n`.`n_nationkey`");
            createHiveView(
                    paramView,
                    List.of(
                            column("a", HiveType.valueOf("decimal(20,4)")),
                            column("b", HiveType.HIVE_LONG),
                            column("c", HiveType.valueOf("varchar(20)"))),
                    "SELECT * FROM `default`.`" + paramTable + "`");
            createHiveView(
                    staleUnnamedView,
                    List.of(column("_c0", HiveType.HIVE_INT)),
                    "SELECT length(some_id) FROM `default`.`" + tableA + "`");

            assertQuery("SELECT * FROM hive.default." + aliasCaseView, "VALUES 'hive'");
            assertQuery("SELECT * FROM hive.default." + digitView, "VALUES 'abc'");
            assertQuery("SELECT * FROM hive.default." + outerParenView, "VALUES 'parentheses'");
            assertQuery("SELECT * FROM hive.default." + nestedGroupByView, "VALUES (0, 1), (1, 1)");
            assertQuery(
                    "SELECT n_nationkey, n_name, region_between_1_2, starts_with_a, not_peru, contains_n, is_something, coalesced_name, rounded_tan, the_orderdate, arithmetic " +
                            "FROM hive.default." + richSyntaxView,
                    "VALUES " +
                            "(0, 'ALGERIA', false, 1, 1, 0, 'is ALGERIA', 'A%', 0.0, CAST(NULL AS date), 10001), " +
                            "(1, 'ARGENTINA', true, 1, 1, 1, '', 'A%', 1.557, DATE '1996-01-02', 10005), " +
                            "(2, 'BRAZIL', true, 0, 1, 0, 'is BRAZIL', 'BRAZIL', -2.185, DATE '1996-12-01', 10009), " +
                            "(17, 'PERU', true, 0, 0, 0, '', 'PERU', 3.494, CAST(NULL AS date), 10069)");
            assertThat(query("SELECT * FROM hive.default." + paramView)).matches("VALUES (CAST(1.2345 AS DECIMAL(20,4)), BIGINT '42', VARCHAR 'bar')");
            assertQuery(
                    "SELECT column_name, data_type FROM hive.information_schema.columns WHERE table_schema = 'default' AND table_name = '" + paramView + "'",
                    "VALUES ('a', 'decimal(20,4)'), ('b', 'bigint'), ('c', 'varchar')");
            assertQuery(
                    "SELECT table_type FROM hive.information_schema.tables WHERE table_schema = 'default' AND table_name = '" + paramView + "'",
                    "VALUES 'VIEW'");
            assertThat((String) computeScalar("SHOW CREATE VIEW hive_timestamp_nanos.default." + paramView))
                    .startsWith("CREATE VIEW hive_timestamp_nanos.default." + paramView + " SECURITY DEFINER AS");
            assertQueryFails(
                    "SELECT COUNT(*) FROM hive.default." + staleUnnamedView,
                    ".*View 'hive\\.default\\." + staleUnnamedView + "' is stale or in invalid state: a column of type bigint projected from query view at position 0 has no name");
        }
        finally {
            for (String view : List.of(aliasCaseView, digitView, outerParenView, nestedGroupByView, richSyntaxView, paramView, staleUnnamedView)) {
                dropHiveView("default", view);
            }
            for (String table : List.of(tableA, tableB, paramTable, richBase, richJoin)) {
                assertUpdate("DROP TABLE IF EXISTS hive.default." + table);
            }
            assertUpdate("DROP TABLE IF EXISTS hive.default.\"" + digitTable + "\"");
        }
    }

    private void createHiveView(String viewName, List<Column> columns, String hiveSql)
    {
        createHiveView("default", viewName, columns, List.of(), hiveSql);
    }

    private void createHiveView(String schemaName, String viewName, List<Column> columns, List<Column> partitionColumns, String hiveSql)
    {
        HiveMetastore metastore = getConnectorService(getDistributedQueryRunner(), HiveMetastoreFactory.class)
                .createMetastore(Optional.empty());
        metastore.createTable(
                Table.builder()
                        .setDatabaseName(schemaName)
                        .setTableName(viewName)
                        .setOwner(Optional.of("user"))
                        .setTableType(VIRTUAL_VIEW.name())
                        .setDataColumns(columns)
                        .setPartitionColumns(partitionColumns)
                        .setViewOriginalText(Optional.of(hiveSql))
                        .setViewExpandedText(Optional.of(hiveSql))
                        .withStorage(storage -> storage
                                .setStorageFormat(StorageFormat.VIEW_STORAGE_FORMAT)
                                .setLocation(""))
                        .build(),
                buildInitialPrivilegeSet("user"));
    }

    private void dropHiveView(String schemaName, String viewName)
    {
        HiveMetastore metastore = getConnectorService(getDistributedQueryRunner(), HiveMetastoreFactory.class)
                .createMetastore(Optional.empty());
        if (metastore.getTable(schemaName, viewName).isPresent()) {
            metastore.dropTable(schemaName, viewName, false);
        }
    }

    private static Column column(String name, HiveType type)
    {
        return new Column(name, type, Optional.empty(), Map.of());
    }

    private Session withTimestampPrecision(Session session, String inCatalog, HiveTimestampPrecision precision)
    {
        return Session.builder(session)
                .setCatalogSessionProperty(inCatalog, "timestamp_precision", precision.name())
                .build();
    }
}
