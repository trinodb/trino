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

import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ImmutableSet;
import io.trino.Session;
import io.trino.metastore.Column;
import io.trino.metastore.HiveMetastore;
import io.trino.metastore.HiveMetastoreFactory;
import io.trino.metastore.HiveType;
import io.trino.metastore.PrincipalPrivileges;
import io.trino.metastore.Storage;
import io.trino.metastore.StorageFormat;
import io.trino.metastore.Table;
import io.trino.testing.AbstractTestQueryFramework;
import io.trino.testing.DistributedQueryRunner;
import io.trino.testing.QueryRunner;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.parallel.Execution;

import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalLong;

import static com.google.common.base.Verify.verify;
import static io.trino.plugin.hive.TableType.VIRTUAL_VIEW;
import static io.trino.plugin.hive.TestingHiveUtils.getConnectorService;
import static io.trino.testing.TestingNames.randomNameSuffix;
import static io.trino.testing.TestingSession.testSessionBuilder;
import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.parallel.ExecutionMode.SAME_THREAD;

@Execution(SAME_THREAD) // Two catalogs use FileHiveMetastore, which operates on disk in non-thread safe manner
public class TestHiveViews
        extends AbstractTestQueryFramework
{
    @Override
    protected QueryRunner createQueryRunner()
            throws Exception
    {
        DistributedQueryRunner queryRunner = DistributedQueryRunner.builder(testSessionBuilder().build()).build();

        Path localFilesystemRoot = queryRunner.getCoordinator().getBaseDataDir().resolve("hive_data");
        verify(localFilesystemRoot.toFile().mkdirs());

        queryRunner.installPlugin(new TestingHivePlugin(localFilesystemRoot));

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
                        "hive.timestamp-precision", "NANOSECONDS"));

        // extra catalog with legacy Hive view translation enabled
        queryRunner.createCatalog(
                "hive_legacy_views",
                "hive",
                Map.of(
                        "hive.metastore.catalog.dir", metastoreDir,
                        "hive.hive-views.enabled", "true",
                        "hive.hive-views.legacy-translation", "true"));

        return queryRunner;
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

        // Hive views tests covered in TestHiveViews.testTimestampHiveView and TestHiveViesLegacy.testTimestampHiveView
        String tableName = "ts_hive_table_" + randomNameSuffix();
        assertUpdate(
                withTimestampPrecision(defaultSession, "hive", HiveTimestampPrecision.NANOSECONDS),
                "CREATE TABLE hive.default." + tableName + " AS SELECT TIMESTAMP '1990-01-02 12:13:14.123456789' ts",
                1);

        // Presto view created with config property set to MILLIS and session property not set
        String prestoViewNameDefault = "presto_view_ts_default_" + randomNameSuffix();
        assertUpdate(defaultSession, "CREATE VIEW hive.default." + prestoViewNameDefault + " AS SELECT *  FROM hive.default." + tableName);

        assertThat(query(defaultSession, "SELECT ts FROM hive.default." + prestoViewNameDefault)).matches("VALUES TIMESTAMP '1990-01-02 12:13:14.123'");

        assertThat(query(defaultSession, "SELECT ts  FROM hive_timestamp_nanos.default." + prestoViewNameDefault)).matches("VALUES TIMESTAMP '1990-01-02 12:13:14.123'");

        assertThat(query(millisSession, "SELECT ts FROM hive.default." + prestoViewNameDefault)).matches("VALUES TIMESTAMP '1990-01-02 12:13:14.123'");
        assertThat(query(millisSession, "SELECT ts FROM hive_timestamp_nanos.default." + prestoViewNameDefault)).matches("VALUES TIMESTAMP '1990-01-02 12:13:14.123'");

        assertThat(query(nanosSessions, "SELECT ts FROM hive.default." + prestoViewNameDefault)).matches("VALUES TIMESTAMP '1990-01-02 12:13:14.123'");

        assertThat(query(nanosSessions, "SELECT ts FROM hive_timestamp_nanos.default." + prestoViewNameDefault)).matches("VALUES TIMESTAMP '1990-01-02 12:13:14.123'");

        // Presto view created with config property set to MILLIS and session property set to NANOS
        String prestoViewNameNanos = "presto_view_ts_nanos_" + randomNameSuffix();
        assertUpdate(nanosSessions, "CREATE VIEW hive.default." + prestoViewNameNanos + " AS SELECT *  FROM hive.default." + tableName);

        assertThat(query(defaultSession, "SELECT ts FROM hive.default." + prestoViewNameNanos)).matches("VALUES TIMESTAMP '1990-01-02 12:13:14.123000000'");

        assertThat(query(defaultSession, "SELECT ts FROM hive_timestamp_nanos.default." + prestoViewNameNanos)).matches("VALUES TIMESTAMP '1990-01-02 12:13:14.123000000'");

        assertThat(query(millisSession, "SELECT ts FROM hive.default." + prestoViewNameNanos)).matches("VALUES TIMESTAMP '1990-01-02 12:13:14.123000000'");

        assertThat(query(millisSession, "SELECT ts FROM hive_timestamp_nanos.default." + prestoViewNameNanos)).matches("VALUES TIMESTAMP '1990-01-02 12:13:14.123000000'");

        assertThat(query(nanosSessions, "SELECT ts FROM hive.default." + prestoViewNameNanos)).matches("VALUES TIMESTAMP '1990-01-02 12:13:14.123000000'");

        assertThat(query(nanosSessions, "SELECT ts FROM hive_timestamp_nanos.default." + prestoViewNameNanos)).matches("VALUES TIMESTAMP '1990-01-02 12:13:14.123000000'");
    }

    @Test
    public void testCoralHiveViews()
    {
        String table = "coral_view_base_" + randomNameSuffix();
        String basicView = "coral_view_basic_" + randomNameSuffix();
        String cteView = "coral_view_cte_" + randomNameSuffix();
        String complexView = "coral_view_complex_" + randomNameSuffix();
        String explodeView = "coral_view_explode_" + randomNameSuffix();
        String pmodView = "coral_view_pmod_" + randomNameSuffix();
        String currentUserView = "coral_view_user_" + randomNameSuffix();
        String unionView = "coral_view_union_" + randomNameSuffix();
        String unsupportedView = "coral_view_unsupported_" + randomNameSuffix();

        assertUpdate("CREATE TABLE hive.default.%s AS SELECT * FROM (VALUES (1, 'a', ARRAY[10, 20]), (2, 'b', ARRAY[30])) t(id, name, nums)".formatted(table), 2);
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
            assertQuery("SELECT * FROM hive.default." + explodeView, "VALUES (1, 10), (1, 20), (2, 30)");
            assertQuery("SELECT * FROM hive.default." + pmodView, "VALUES 2");
            assertQuery("SELECT * FROM hive.default." + currentUserView, "VALUES 'user'");
            assertQuery("SELECT * FROM hive.default." + unionView, "VALUES 1, 2, 3");
            assertThat(computeScalar("SHOW CREATE VIEW hive.default." + basicView).toString())
                    .contains("CREATE VIEW hive.default." + basicView);
            assertThat(computeActual("SELECT table_name FROM hive.information_schema.views WHERE table_schema = 'default'").getOnlyColumnAsSet())
                    .contains(basicView);
            assertQueryFails("SELECT * FROM hive.default." + unsupportedView, ".*Failed to translate Hive view.*");
        }
        finally {
            for (String view : List.of(basicView, cteView, complexView, explodeView, pmodView, currentUserView, unionView, unsupportedView)) {
                dropHiveView(view);
            }
            assertUpdate("DROP TABLE IF EXISTS hive.default." + table);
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
                    "SELECT CURRENT_USER AS u");
            createHiveView(
                    unsupportedView,
                    List.of(column("x", HiveType.HIVE_STRING)),
                    "SELECT reflect('java.lang.String', 'valueOf', 1) AS x");

            assertQuery("SELECT * FROM hive_legacy_views.default." + basicView, "VALUES (1, 'a'), (2, 'b')");
            assertQuery("SELECT * FROM hive_legacy_views.default." + cteView, "VALUES 2");
            assertQuery("SELECT * FROM hive_legacy_views.default." + unionView, "VALUES 1, 2, 3");
            assertQuery("SELECT * FROM hive_legacy_views.default." + currentUserView, "VALUES 'user'");
            assertThat(computeScalar("SHOW CREATE VIEW hive_legacy_views.default." + basicView).toString())
                    .contains("CREATE VIEW hive_legacy_views.default." + basicView);
            assertQueryFails("SELECT * FROM hive_legacy_views.default." + unsupportedView, ".*Function 'reflect' not registered.*");
        }
        finally {
            for (String view : List.of(basicView, cteView, unionView, currentUserView, unsupportedView)) {
                dropHiveView(view);
            }
            assertUpdate("DROP TABLE IF EXISTS hive.default." + table);
        }
    }

    private void createHiveView(String viewName, List<Column> columns, String hiveSql)
    {
        HiveMetastore metastore = getConnectorService(getDistributedQueryRunner(), HiveMetastoreFactory.class)
                .createMetastore(Optional.empty());
        metastore.createTable(
                new Table(
                        "default",
                        viewName,
                        Optional.of("user"),
                        VIRTUAL_VIEW.name(),
                        new Storage(
                                StorageFormat.VIEW_STORAGE_FORMAT,
                                Optional.of(""),
                                Optional.empty(),
                                false,
                                ImmutableMap.of()),
                        columns,
                        List.of(),
                        ImmutableMap.of(),
                        Optional.of(hiveSql),
                        Optional.of(hiveSql),
                        OptionalLong.empty()),
                PrincipalPrivileges.fromHivePrivilegeInfos(ImmutableSet.of()));
    }

    private void dropHiveView(String viewName)
    {
        HiveMetastore metastore = getConnectorService(getDistributedQueryRunner(), HiveMetastoreFactory.class)
                .createMetastore(Optional.empty());
        if (metastore.getTable("default", viewName).isPresent()) {
            metastore.dropTable("default", viewName, false);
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
