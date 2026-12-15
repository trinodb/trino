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
package io.trino.plugin.hudi;

import com.google.common.collect.ImmutableMap;
import io.trino.Session;
import io.trino.filesystem.Location;
import io.trino.metastore.Column;
import io.trino.metastore.HiveMetastore;
import io.trino.metastore.HiveMetastoreFactory;
import io.trino.metastore.Partition;
import io.trino.metastore.PartitionStatistics;
import io.trino.metastore.PartitionWithStatistics;
import io.trino.metastore.PrincipalPrivileges;
import io.trino.metastore.StorageFormat;
import io.trino.metastore.Table;
import io.trino.plugin.hive.HivePlugin;
import io.trino.plugin.hudi.testing.ResourceHudiTablesInitializer;
import io.trino.spi.predicate.TupleDomain;
import io.trino.testing.AbstractTestQueryFramework;
import io.trino.testing.DistributedQueryRunner;
import io.trino.testing.MaterializedResult;
import io.trino.testing.QueryRunner;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.parallel.Execution;

import java.nio.file.Path;
import java.util.List;
import java.util.Optional;

import static com.google.common.base.Verify.verify;
import static io.airlift.testing.Closeables.closeAllSuppress;
import static io.trino.hive.formats.HiveClassNames.HUDI_PARQUET_REALTIME_INPUT_FORMAT;
import static io.trino.hive.formats.HiveClassNames.MAPRED_PARQUET_OUTPUT_FORMAT_CLASS;
import static io.trino.hive.formats.HiveClassNames.PARQUET_HIVE_SERDE_CLASS;
import static io.trino.testing.TestingSession.testSessionBuilder;
import static io.trino.testing.assertions.Assert.assertEqualsIgnoreOrder;
import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.parallel.ExecutionMode.SAME_THREAD;

@Execution(SAME_THREAD) // Uses file metastore sharing location between catalogs
final class TestHudiSharedMetastoreWithTableRedirections
        extends AbstractTestQueryFramework
{
    @Override
    protected QueryRunner createQueryRunner()
            throws Exception
    {
        Session hudiSession = testSessionBuilder()
                .setCatalog("hudi")
                .setSchema("default")
                .build();

        QueryRunner queryRunner = DistributedQueryRunner.builder(hudiSession).build();
        try {
            Path metastoreDirectory = queryRunner.getCoordinator().getBaseDataDir().resolve("hudi_metastore");
            verify(metastoreDirectory.toFile().mkdirs());
            Path dataDirectory = queryRunner.getCoordinator().getBaseDataDir().resolve("hudi_data");

            queryRunner.installPlugin(new HudiPlugin());
            queryRunner.createCatalog(
                    "hudi",
                    "hudi",
                    ImmutableMap.of(
                            "hive.metastore", "file",
                            "hive.metastore.catalog.dir", metastoreDirectory.toString(),
                            "fs.hadoop.enabled", "true"));

            queryRunner.installPlugin(new HivePlugin());
            queryRunner.createCatalog(
                    "hive",
                    "hive",
                    ImmutableMap.of(
                            "hive.metastore", "file",
                            "hive.metastore.catalog.dir", metastoreDirectory.toString(),
                            "fs.hadoop.enabled", "true",
                            "hive.hudi-catalog-name", "hudi"));

            queryRunner.execute("CREATE SCHEMA hive.default");
            queryRunner.execute("CREATE SCHEMA hive.nondefaultschema");

            ResourceHudiTablesInitializer tablesInitializer = new ResourceHudiTablesInitializer();
            tablesInitializer.initializeTables(queryRunner, Location.of(dataDirectory.toString()), "default");
            tablesInitializer.initializeTables(queryRunner, Location.of(dataDirectory.toString()), "nondefaultschema");

            return queryRunner;
        }
        catch (Throwable e) {
            closeAllSuppress(e, queryRunner);
            throw e;
        }
    }

    @Test
    void testRedirect()
    {
        for (String tableName : List.of("hudi_non_part_cow", "hudi_cow_pt_tbl", "stock_ticks_cow", "stock_ticks_mor")) {
            assertEqualsIgnoreOrder(
                    computeActual("TABLE hive.default." + tableName),
                    computeActual("TABLE hudi.default." + tableName));
        }
    }

    @Test
    void testRedirectRealtimeInputFormat()
    {
        // Copy stock_ticks_mor in the file metastore with HUDI_PARQUET_REALTIME_INPUT_FORMAT to test Hive->Hudi redirection for _rt tables
        HiveMetastore metastore = ((HudiConnector) getDistributedQueryRunner().getCoordinator().getConnector("hudi")).getInjector()
                .getInstance(HiveMetastoreFactory.class)
                .createMetastore(Optional.empty());
        Table morTable = metastore.getTable("default", "stock_ticks_mor").orElseThrow();
        StorageFormat realtimeFormat = StorageFormat.create(
                PARQUET_HIVE_SERDE_CLASS,
                HUDI_PARQUET_REALTIME_INPUT_FORMAT,
                MAPRED_PARQUET_OUTPUT_FORMAT_CLASS);
        Table realtimeTable = Table.builder(morTable)
                .setTableName("stock_ticks_mor_rt")
                .withStorage(storage -> storage.setStorageFormat(realtimeFormat))
                .build();
        List<String> partitionNames = metastore.getPartitionNamesByFilter(
                        "default",
                        "stock_ticks_mor",
                        morTable.getPartitionColumns().stream().map(Column::getName).toList(),
                        TupleDomain.all())
                .orElseThrow();
        List<PartitionWithStatistics> realtimePartitions = metastore.getPartitionsByNames(morTable, partitionNames).entrySet().stream()
                .map(entry -> new PartitionWithStatistics(
                        Partition.builder(entry.getValue().orElseThrow())
                                .setTableName("stock_ticks_mor_rt")
                                .build(),
                        entry.getKey(),
                        PartitionStatistics.empty()))
                .toList();
        try {
            metastore.createTable(realtimeTable, PrincipalPrivileges.NO_PRIVILEGES);
            metastore.addPartitions("default", "stock_ticks_mor_rt", realtimePartitions);

            MaterializedResult hiveResult = computeActual("TABLE hive.default.stock_ticks_mor_rt");
            assertThat(hiveResult).isNotEmpty();
            assertEqualsIgnoreOrder(hiveResult, computeActual("TABLE hudi.default.stock_ticks_mor_rt"));
        }
        finally {
            if (metastore.getTable("default", "stock_ticks_mor_rt").isPresent()) {
                metastore.dropTable("default", "stock_ticks_mor_rt", false);
            }
        }
    }

    @Test
    void testRedirectWithNonDefaultSchema()
    {
        assertEqualsIgnoreOrder(
                computeActual("TABLE hive.nondefaultschema.hudi_non_part_cow"),
                computeActual("TABLE hudi.nondefaultschema.hudi_non_part_cow"));
        assertThat(computeActual("SELECT DISTINCT \"$path\" FROM hive.nondefaultschema.hudi_non_part_cow").getOnlyColumnAsSet())
                .isEqualTo(computeActual("SELECT DISTINCT \"$path\" FROM hudi.nondefaultschema.hudi_non_part_cow").getOnlyColumnAsSet())
                .isNotEqualTo(computeActual("SELECT DISTINCT \"$path\" FROM hudi.default.hudi_non_part_cow").getOnlyColumnAsSet());
    }

    @Test
    void testRedirectToNonexistentCatalog()
    {
        assertEqualsIgnoreOrder(
                computeActual("TABLE hive.default.hudi_non_part_cow"),
                computeActual("TABLE hudi.default.hudi_non_part_cow"));

        Session invalidTargetSession = Session.builder(getSession())
                .setCatalogSessionProperty("hive", "hudi_catalog_name", "someweirdcatalog")
                .build();
        assertQueryFails(
                invalidTargetSession,
                "TABLE hive.default.hudi_non_part_cow",
                "Table 'hive.default.hudi_non_part_cow' redirected to 'someweirdcatalog.default.hudi_non_part_cow', but the target catalog 'someweirdcatalog' does not exist");
    }

    @Test
    void testRedirectWithDefaultSchemaInSession()
    {
        assertEqualsIgnoreOrder(
                computeActual(getSession(), "TABLE hudi_non_part_cow"),
                computeActual("TABLE hive.default.hudi_non_part_cow"));

        Session hiveSession = Session.builder(getSession())
                .setCatalog("hive")
                .build();
        assertEqualsIgnoreOrder(
                computeActual(hiveSession, "TABLE hudi_non_part_cow"),
                computeActual("TABLE hudi.default.hudi_non_part_cow"));
    }

    @Test
    void testRedirectPartitionedTable()
    {
        assertQuery(
                "SELECT _hoodie_record_key, _hoodie_partition_path, id, name, ts, dt, hh FROM hive.default.hudi_cow_pt_tbl ORDER BY id",
                "VALUES ('id:1', 'dt=2021-12-09/hh=10', 1, 'a1', 1000, '2021-12-09', '10'), ('id:2', 'dt=2021-12-09/hh=11', 2, 'a2', 1000, '2021-12-09', '11')");
    }

    @Test
    void testTimelineTableRedirect()
    {
        assertQuery(
                "SELECT timestamp, action, state FROM hive.default.\"hudi_cow_pt_tbl$timeline\"",
                "VALUES ('20220906063435640', 'commit', 'COMPLETED'), ('20220906063456550', 'commit', 'COMPLETED')");
        assertQueryFails(
                "SELECT * FROM hive.default.\"non_existing$timeline\"",
                ".*Table 'hive.default.\"non_existing\\$timeline\"' does not exist");
    }

    @Test
    void testDescribe()
    {
        assertThat(computeActual("DESCRIBE hive.default.hudi_cow_pt_tbl"))
                .isEqualTo(computeActual("DESCRIBE hudi.default.hudi_cow_pt_tbl"));
    }

    @Test
    void testUnsupportedWriteAndPrivilegeOperations()
    {
        assertQueryFails(
                "INSERT INTO hive.default.hudi_non_part_cow VALUES ('c', 's', 'k', 'p', 'f', BIGINT '3', 'a3', BIGINT '60', '2022', '01')",
                "This connector does not support inserts");
        assertQueryFails(
                "DELETE FROM hive.default.hudi_non_part_cow WHERE id = 1",
                "This connector does not support modifying table rows");
        assertQueryFails(
                "UPDATE hive.default.hudi_non_part_cow SET name = 'updated' WHERE id = 2",
                "This connector does not support modifying table rows");
        assertQueryFails(
                """
                MERGE INTO hive.default.hudi_non_part_cow t
                USING hive.default.hudi_cow_pt_tbl s ON t.id = s.id
                WHEN NOT MATCHED THEN INSERT (id, name, ts, dt, hh) VALUES (s.id, s.name, s.ts, s.dt, s.hh)
                """,
                "This connector does not support modifying table rows");
        assertQueryFails(
                "DROP TABLE hive.default.hudi_non_part_cow",
                "This connector does not support dropping tables");
        assertQueryFails(
                "SHOW GRANTS ON hive.default.hudi_non_part_cow",
                ".*Table hive.default.hudi_non_part_cow is redirected to hudi.default.hudi_non_part_cow and SHOW GRANTS is not supported with table redirections");
        assertQueryFails(
                "GRANT SELECT ON hive.default.hudi_non_part_cow TO ROLE PUBLIC",
                ".*Table hive.default.hudi_non_part_cow is redirected to hudi.default.hudi_non_part_cow and GRANT is not supported with table redirections");
        assertQueryFails(
                "REVOKE SELECT ON hive.default.hudi_non_part_cow FROM ROLE PUBLIC",
                ".*Table hive.default.hudi_non_part_cow is redirected to hudi.default.hudi_non_part_cow and REVOKE is not supported with table redirections");
        assertQueryFails(
                "ALTER TABLE hive.default.hudi_non_part_cow SET AUTHORIZATION ROLE PUBLIC",
                ".*Table hive.default.hudi_non_part_cow is redirected to hudi.default.hudi_non_part_cow and SET TABLE AUTHORIZATION is not supported with table redirections");
        assertQueryFails(
                "DENY DELETE ON hive.default.hudi_non_part_cow TO ROLE PUBLIC",
                ".*Table hive.default.hudi_non_part_cow is redirected to hudi.default.hudi_non_part_cow and DENY is not supported with table redirections");
    }
}
