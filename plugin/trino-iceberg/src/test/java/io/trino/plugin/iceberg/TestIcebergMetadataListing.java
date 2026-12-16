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

import com.google.common.collect.ImmutableMap;
import io.trino.Session;
import io.trino.metastore.HiveMetastore;
import io.trino.metastore.HiveMetastoreFactory;
import io.trino.plugin.hive.HivePlugin;
import io.trino.spi.security.Identity;
import io.trino.spi.security.SelectedRole;
import io.trino.testing.AbstractTestQueryFramework;
import io.trino.testing.DistributedQueryRunner;
import io.trino.testing.QueryRunner;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;
import org.junit.jupiter.api.parallel.Execution;

import java.io.File;
import java.util.Optional;

import static com.google.common.base.Verify.verify;
import static io.trino.plugin.hive.TestingHiveUtils.getConnectorService;
import static io.trino.plugin.hive.metastore.MetastoreInvocations.filterInvocations;
import static io.trino.plugin.hive.metastore.MetastoreMethod.GET_TABLE;
import static io.trino.plugin.hive.metastore.MetastoreMethod.GET_TABLES;
import static io.trino.spi.security.SelectedRole.Type.ROLE;
import static io.trino.testing.TestingSession.testSessionBuilder;
import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.TestInstance.Lifecycle.PER_CLASS;
import static org.junit.jupiter.api.parallel.ExecutionMode.SAME_THREAD;

@TestInstance(PER_CLASS)
@Execution(SAME_THREAD) // Uses file metastore sharing location between catalogs
public class TestIcebergMetadataListing
        extends AbstractTestQueryFramework
{
    private HiveMetastore metastore;

    @Override
    protected QueryRunner createQueryRunner()
            throws Exception
    {
        Session session = testSessionBuilder()
                .setIdentity(Identity.forUser("hive")
                        .withConnectorRole("hive", new SelectedRole(ROLE, Optional.of("admin")))
                        .build())
                .build();
        QueryRunner queryRunner = DistributedQueryRunner.builder(session).build();

        File dataDirectory = queryRunner.getCoordinator().getBaseDataDir().resolve("iceberg_data").toFile();
        verify(dataDirectory.mkdirs());

        queryRunner.installPlugin(new IcebergPlugin());
        queryRunner.createCatalog("iceberg", "iceberg", ImmutableMap.of(
                "iceberg.catalog.type", "TESTING_FILE_METASTORE",
                // Intentionally sharing the file metastore directory with Hive
                "hive.metastore.catalog.dir", dataDirectory.getPath(),
                "fs.hadoop.enabled", "true"));
        queryRunner.installPlugin(new HivePlugin());
        queryRunner.createCatalog("hive", "hive", ImmutableMap.of(
                "hive.security", "sql-standard",
                "hive.metastore", "file",
                // Intentionally sharing the file metastore directory with Iceberg
                "hive.metastore.catalog.dir", dataDirectory.getPath(),
                "fs.hadoop.enabled", "true"));

        metastore = getConnectorService(queryRunner, HiveMetastoreFactory.class)
                .createMetastore(Optional.empty());

        return queryRunner;
    }

    @BeforeAll
    public void setUp()
    {
        assertQuerySucceeds("CREATE SCHEMA hive.test_schema");
        assertQuerySucceeds("CREATE TABLE iceberg.test_schema.iceberg_table1 (_string VARCHAR, _integer INTEGER)");
        assertQuerySucceeds("CREATE TABLE iceberg.test_schema.iceberg_table2 (_double DOUBLE) WITH (partitioning = ARRAY['_double'])");
        assertQuerySucceeds("CREATE MATERIALIZED VIEW iceberg.test_schema.iceberg_materialized_view AS " +
                "SELECT * FROM iceberg.test_schema.iceberg_table1");
        assertQuerySucceeds("CREATE VIEW iceberg.test_schema.iceberg_view AS SELECT * FROM iceberg.test_schema.iceberg_table1");

        assertQuerySucceeds("CREATE TABLE hive.test_schema.hive_table (_double DOUBLE)");
        assertQuerySucceeds("CREATE VIEW hive.test_schema.hive_view AS SELECT * FROM hive.test_schema.hive_table");
    }

    @AfterAll
    public void tearDown()
    {
        assertQuerySucceeds("DROP TABLE IF EXISTS hive.test_schema.hive_table");
        assertQuerySucceeds("DROP VIEW IF EXISTS hive.test_schema.hive_view");
        assertQuerySucceeds("DROP VIEW IF EXISTS iceberg.test_schema.iceberg_view");
        assertQuerySucceeds("DROP MATERIALIZED VIEW IF EXISTS iceberg.test_schema.iceberg_materialized_view");
        assertQuerySucceeds("DROP TABLE IF EXISTS iceberg.test_schema.iceberg_table2");
        assertQuerySucceeds("DROP TABLE IF EXISTS iceberg.test_schema.iceberg_table1");
        assertQuerySucceeds("DROP SCHEMA IF EXISTS hive.test_schema");
    }

    @Test
    public void testTableListing()
    {
        assertThat(metastore.getTables("test_schema"))
                .extracting(table -> table.tableName().getTableName())
                .containsExactlyInAnyOrder(
                        "iceberg_table1",
                        "iceberg_table2",
                        "iceberg_materialized_view",
                        "iceberg_view",
                        "hive_table",
                        "hive_view");

        assertQuery(
                "SHOW TABLES FROM iceberg.test_schema",
                "VALUES " +
                        "'iceberg_table1', " +
                        "'iceberg_table2', " +
                        "'iceberg_materialized_view', " +
                        "'iceberg_view', " +
                        "'hive_table', " +
                        "'hive_view'");
    }

    @Test
    public void testListingTablesByNameInSharedMetastore()
    {
        assertQuery(
                """
                SELECT table_name FROM hive.information_schema.tables
                WHERE table_schema = 'test_schema' AND table_name IN ('hive_table', 'iceberg_table1')
                """,
                "VALUES 'hive_table', 'iceberg_table1'");
        // Selecting table_type lists relation types instead of table names, which must list the same names
        assertQuery(
                """
                SELECT table_name, table_type FROM hive.information_schema.tables
                WHERE table_schema = 'test_schema' AND table_name IN ('hive_table', 'iceberg_table1')
                """,
                "VALUES ('hive_table', 'BASE TABLE'), ('iceberg_table1', 'BASE TABLE')");
    }

    @Test
    public void testListingMaterializedViewByNameInSharedMetastore()
    {
        assertQuery(
                """
                SELECT table_name FROM hive.information_schema.tables
                WHERE table_schema = 'test_schema' AND table_name = 'iceberg_materialized_view'
                """,
                "VALUES 'iceberg_materialized_view'");
        assertQuery(
                """
                SELECT table_name, table_type FROM hive.information_schema.tables
                WHERE table_schema = 'test_schema' AND table_name = 'iceberg_materialized_view'
                """,
                "VALUES ('iceberg_materialized_view', 'BASE TABLE')");
    }

    @Test
    public void testListingMissingTableDoesNotRepeatMetastoreLookup()
    {
        assertQueryReturnsEmptyResult(
                """
                SELECT table_name FROM hive.information_schema.tables
                WHERE table_schema = 'test_schema' AND table_name = 'missing_table'
                """);
        assertThat(filterInvocations(getQueryRunner().getSpans()))
                .containsOnlyOnce(GET_TABLE)
                .doesNotContain(GET_TABLES);

        assertQueryReturnsEmptyResult(
                """
                SELECT table_name, table_type FROM hive.information_schema.tables
                WHERE table_schema = 'test_schema' AND table_name = 'missing_table'
                """);
        assertThat(filterInvocations(getQueryRunner().getSpans()))
                .containsOnlyOnce(GET_TABLE)
                .doesNotContain(GET_TABLES);
    }

    @Test
    public void testTableColumnListing()
    {
        // Verify information_schema.columns does not include columns from non-Iceberg tables
        assertQuery(
                "SELECT table_name, column_name FROM iceberg.information_schema.columns WHERE table_schema = 'test_schema'",
                "VALUES " +
                        "('iceberg_table1', '_string'), " +
                        "('iceberg_table1', '_integer'), " +
                        "('iceberg_table2', '_double'), " +
                        "('iceberg_materialized_view', '_string'), " +
                        "('iceberg_materialized_view', '_integer'), " +
                        "('iceberg_view', '_string'), " +
                        "('iceberg_view', '_integer'), " +
                        "('hive_view', '_double')");
    }

    @Test
    public void testTableDescribing()
    {
        assertQuery("DESCRIBE iceberg.test_schema.iceberg_table1", "VALUES ('_string', 'varchar', '', ''), ('_integer', 'integer', '', '')");
    }

    @Test
    public void testTableValidation()
    {
        assertQuerySucceeds("SELECT * FROM iceberg.test_schema.iceberg_table1");
        assertQueryFails("SELECT * FROM iceberg.test_schema.hive_table", "Not an Iceberg table: test_schema.hive_table");
    }
}
