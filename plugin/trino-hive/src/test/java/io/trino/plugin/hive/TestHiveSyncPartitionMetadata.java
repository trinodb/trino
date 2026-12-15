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
import io.trino.filesystem.Location;
import io.trino.filesystem.TrinoFileSystem;
import io.trino.metastore.HiveMetastore;
import io.trino.metastore.HiveMetastoreFactory;
import io.trino.testing.AbstractTestQueryFramework;
import io.trino.testing.QueryRunner;
import org.junit.jupiter.api.Test;

import java.util.Optional;
import java.util.UUID;

import static io.trino.plugin.hive.TestingHiveUtils.getConnectorService;
import static io.trino.plugin.hive.TestingHiveUtils.getTrinoFileSystem;
import static io.trino.plugin.hive.TestingHiveUtils.readFirstVisibleFile;
import static io.trino.plugin.hive.TestingHiveUtils.writeFile;
import static io.trino.testing.TestingNames.randomNameSuffix;
import static java.nio.charset.StandardCharsets.UTF_8;

final class TestHiveSyncPartitionMetadata
        extends AbstractTestQueryFramework
{
    @Override
    protected QueryRunner createQueryRunner()
            throws Exception
    {
        return HiveQueryRunner.builder()
                .addHiveProperty("hive.allow-register-partition-procedure", "true")
                .build();
    }

    @Test
    void testIgnoreAbsentPartitions()
            throws Exception
    {
        TrinoFileSystem fileSystem = getTrinoFileSystem(getQueryRunner());
        String schema = getSession().getSchema().orElseThrow();
        Session ignoreAbsentSession = Session.builder(getSession())
                .setCatalogSessionProperty("hive", "ignore_absent_partitions", "true")
                .build();
        Session failOnAbsentSession = Session.builder(getSession())
                .setCatalogSessionProperty("hive", "ignore_absent_partitions", "false")
                .build();

        Location tempDir = Location.of("local:///temp_absent_" + UUID.randomUUID());
        Location partitionedDir = tempDir.appendPath("partitioned");
        Location existingPartition = tempDir.appendPath("part_key=1");
        Location absentPartition = tempDir.appendPath("part_key=9999");
        Location unpartitionedDir = tempDir.appendPath("unpartitioned");
        fileSystem.createDirectory(partitionedDir);
        writeFile(fileSystem, existingPartition.appendPath("data.txt"), "10\n20\n30\n".getBytes(UTF_8));
        fileSystem.createDirectory(absentPartition);
        fileSystem.createDirectory(unpartitionedDir);

        String partitionedTable = "test_ignore_absent_partitions_" + randomNameSuffix();
        String unpartitionedTable = "test_unpartitioned_absent_" + randomNameSuffix();
        try {
            assertUpdate(
                    """
                    CREATE TABLE %s (id bigint, part_key bigint)
                    WITH (format = 'TEXTFILE', external_location = '%s', partitioned_by = ARRAY['part_key'])
                    """.formatted(partitionedTable, partitionedDir));
            assertUpdate("CALL system.register_partition('%s', '%s', ARRAY['part_key'], ARRAY['1'], '%s')".formatted(schema, partitionedTable, existingPartition));
            assertUpdate("CALL system.register_partition('%s', '%s', ARRAY['part_key'], ARRAY['9999'], '%s')".formatted(schema, partitionedTable, absentPartition));

            fileSystem.deleteDirectory(absentPartition);

            assertQueryFails(failOnAbsentSession, "SELECT count(*) FROM " + partitionedTable, "Partition location does not exist: .*");
            assertQuery(ignoreAbsentSession, "SELECT count(*) FROM " + partitionedTable, "VALUES 3");

            assertUpdate("CREATE TABLE %s (col integer) WITH (external_location = '%s')".formatted(unpartitionedTable, unpartitionedDir));
            fileSystem.deleteDirectory(unpartitionedDir);

            assertQueryFails(failOnAbsentSession, "SELECT count(*) FROM " + unpartitionedTable, "Partition location does not exist: .*");
            assertQueryFails(ignoreAbsentSession, "SELECT count(*) FROM " + unpartitionedTable, "Partition location does not exist: .*");
        }
        finally {
            assertUpdate("DROP TABLE IF EXISTS " + partitionedTable);
            assertUpdate("DROP TABLE IF EXISTS " + unpartitionedTable);
            fileSystem.deleteDirectory(tempDir);
        }
    }

    @Test
    void testSyncPartitionMetadataAddDropFull()
            throws Exception
    {
        TrinoFileSystem fileSystem = getTrinoFileSystem(getQueryRunner());
        String schema = getSession().getSchema().orElseThrow();
        Location tempDir = Location.of("local:///temp_sync_add_drop_" + UUID.randomUUID());
        Location tableDir = tempDir.appendPath("table");
        String tableName = "test_sync_add_drop_" + randomNameSuffix();
        try {
            byte[] orcBytes = createSingleRowOrcFile(fileSystem, schema);
            writeFile(fileSystem, tableDir.appendPath("col_x=a/col_y=1/data.orc"), orcBytes);
            writeFile(fileSystem, tableDir.appendPath("col_x=b/col_y=2/data.orc"), orcBytes);

            assertUpdate(
                    "CREATE TABLE %s (payload bigint, col_x varchar, col_y varchar) WITH (external_location = '%s', format = 'ORC', partitioned_by = ARRAY['col_x', 'col_y'])"
                            .formatted(tableName, tableDir));
            assertUpdate("CALL system.sync_partition_metadata('%s', '%s', 'ADD')".formatted(schema, tableName));
            assertQuery("SELECT col_x, col_y FROM \"%s$partitions\"".formatted(tableName), "VALUES ('a', '1'), ('b', '2')");

            // Delete registered partition col_x=b/col_y=2 and create new/mixed-case/invalid directories on disk
            fileSystem.deleteDirectory(tableDir.appendPath("col_x=b/col_y=2"));
            writeFile(fileSystem, tableDir.appendPath("col_x=f/col_y=9/data.orc"), orcBytes);
            writeFile(fileSystem, tableDir.appendPath("COL_X=g/col_y=10/data.orc"), orcBytes);
            fileSystem.createDirectory(tableDir.appendPath("col_x=d"));
            fileSystem.createDirectory(tableDir.appendPath("col_y=3/col_x=h"));
            fileSystem.createDirectory(tableDir.appendPath("col_y=3"));
            fileSystem.createDirectory(tableDir.appendPath("xyz"));

            // ADD adds valid lowercase partition, keeps missing registered partition, ignores mixed-case and invalid dirs
            assertUpdate("CALL system.sync_partition_metadata('%s', '%s', 'ADD')".formatted(schema, tableName));
            assertQuery("SELECT col_x, col_y FROM \"%s$partitions\"".formatted(tableName), "VALUES ('a', '1'), ('b', '2'), ('f', '9')");
            assertQueryFails("SELECT payload, col_x, col_y FROM " + tableName, "Partition location does not exist: .*col_x=b/col_y=2");

            // DROP removes missing registered partition while keeping valid partitions
            assertUpdate("CALL system.sync_partition_metadata('%s', '%s', 'DROP')".formatted(schema, tableName));
            assertQuery("SELECT col_x, col_y FROM \"%s$partitions\"".formatted(tableName), "VALUES ('a', '1'), ('f', '9')");
            assertQuery("SELECT payload, col_x, col_y FROM " + tableName, "VALUES (1, 'a', '1'), (1, 'f', '9')");

            // FULL with case_sensitive=false adds mixed-case partitions and drops newly missing partition
            fileSystem.deleteDirectory(tableDir.appendPath("col_x=f/col_y=9"));
            writeFile(fileSystem, tableDir.appendPath("COL_X=UPPER/COL_Y=12/data.orc"), orcBytes);
            assertUpdate("CALL system.sync_partition_metadata('%s', '%s', 'FULL', false)".formatted(schema, tableName));
            assertQuery("SELECT col_x, col_y FROM \"%s$partitions\"".formatted(tableName), "VALUES ('a', '1'), ('g', '10'), ('UPPER', '12')");
            assertQuery("SELECT payload, col_x, col_y FROM " + tableName, "VALUES (1, 'a', '1'), (1, 'g', '10'), (1, 'UPPER', '12')");
        }
        finally {
            assertUpdate("DROP TABLE IF EXISTS " + tableName);
            fileSystem.deleteDirectory(tempDir);
        }
    }

    @Test
    void testSyncPartitionMetadataNonCanonicalExternalPartition()
            throws Exception
    {
        TrinoFileSystem fileSystem = getTrinoFileSystem(getQueryRunner());
        String schema = getSession().getSchema().orElseThrow();
        Location tempDir = Location.of("local:///temp_sync_ext_" + UUID.randomUUID());
        Location tableDir = tempDir.appendPath("table");
        Location externalPartitionDir = tempDir.appendPath("unconventional_partition");
        String tableName = "test_sync_ext_part_" + randomNameSuffix();
        try {
            byte[] orcBytes = createSingleRowOrcFile(fileSystem, schema);
            writeFile(fileSystem, tableDir.appendPath("col_x=a/col_y=1/data.orc"), orcBytes);
            writeFile(fileSystem, externalPartitionDir.appendPath("data.orc"), orcBytes);

            assertUpdate(
                    "CREATE TABLE %s (payload bigint, col_x varchar, col_y varchar) WITH (external_location = '%s', format = 'ORC', partitioned_by = ARRAY['col_x', 'col_y'])"
                            .formatted(tableName, tableDir));
            assertUpdate("CALL system.sync_partition_metadata('%s', '%s', 'ADD')".formatted(schema, tableName));
            assertUpdate("CALL system.register_partition('%s', '%s', ARRAY['col_x', 'col_y'], ARRAY['ext', '99'], '%s')".formatted(schema, tableName, externalPartitionDir));

            // With case_sensitive=false, a registered partition outside the table root is kept by sync_partition_metadata
            assertUpdate("CALL system.sync_partition_metadata('%s', '%s', 'FULL', false)".formatted(schema, tableName));
            assertQuery("SELECT col_x, col_y FROM \"%s$partitions\"".formatted(tableName), "VALUES ('a', '1'), ('ext', '99')");

            // With default case_sensitive=true, a registered partition outside the table root is dropped by FULL sync
            assertUpdate("CALL system.sync_partition_metadata('%s', '%s', 'FULL')".formatted(schema, tableName));
            assertQuery("SELECT col_x, col_y FROM \"%s$partitions\"".formatted(tableName), "VALUES ('a', '1')");

            assertUpdate("CALL system.register_partition('%s', '%s', ARRAY['col_x', 'col_y'], ARRAY['ext', '99'], '%s')".formatted(schema, tableName, externalPartitionDir));
            assertUpdate("CALL system.unregister_partition('%s', '%s', ARRAY['col_x', 'col_y'], ARRAY['ext', '99'])".formatted(schema, tableName));
            assertQuery("SELECT col_x, col_y FROM \"%s$partitions\"".formatted(tableName), "VALUES ('a', '1')");
        }
        finally {
            assertUpdate("DROP TABLE IF EXISTS " + tableName);
            fileSystem.deleteDirectory(tempDir);
        }
    }

    @Test
    void testSyncPartitionMetadataUrlEncodedPartitions()
            throws Exception
    {
        TrinoFileSystem fileSystem = getTrinoFileSystem(getQueryRunner());
        String schema = getSession().getSchema().orElseThrow();
        Location tempDir = Location.of("local:///temp_sync_url_" + UUID.randomUUID());
        Location urlEncodedDir = tempDir.appendPath("url_encoded");
        String tableName = "test_sync_url_encoded_" + randomNameSuffix();
        try {
            byte[] orcBytes = createSingleRowOrcFile(fileSystem, schema);
            writeFile(fileSystem, urlEncodedDir.appendPath("col_date=2022-01-17/col_time=20%3A00%3A12/data.orc"), orcBytes);
            writeFile(fileSystem, urlEncodedDir.appendPath("col_date=2022-01-18/col_time=10%3A40%3A16/data.orc"), orcBytes);

            assertUpdate(
                    "CREATE TABLE %s (payload bigint, col_date varchar, col_time varchar) WITH (external_location = '%s', format = 'ORC', partitioned_by = ARRAY['col_date', 'col_time'])"
                            .formatted(tableName, urlEncodedDir));
            assertUpdate("CALL system.sync_partition_metadata('%s', '%s', 'ADD')".formatted(schema, tableName));
            assertQuery("SELECT col_date, col_time FROM \"%s$partitions\"".formatted(tableName), "VALUES ('2022-01-17', '20:00:12'), ('2022-01-18', '10:40:16')");

            fileSystem.deleteDirectory(urlEncodedDir.appendPath("col_date=2022-01-17/col_time=20%3A00%3A12"));
            assertUpdate("CALL system.sync_partition_metadata('%s', '%s', 'DROP')".formatted(schema, tableName));
            assertQuery("SELECT col_date, col_time FROM \"%s$partitions\"".formatted(tableName), "VALUES ('2022-01-18', '10:40:16')");
        }
        finally {
            assertUpdate("DROP TABLE IF EXISTS " + tableName);
            fileSystem.deleteDirectory(tempDir);
        }
    }

    @Test
    void testSyncPartitionMetadataValidation()
    {
        String schema = getSession().getSchema().orElseThrow();
        String partitionedTable = "test_sync_val_part_" + randomNameSuffix();
        String unpartitionedTable = "test_sync_val_unpart_" + randomNameSuffix();
        try {
            assertUpdate("CREATE TABLE %s (payload bigint, part varchar) WITH (partitioned_by = ARRAY['part'])".formatted(partitionedTable));
            assertUpdate("CREATE TABLE %s (val int)".formatted(unpartitionedTable));

            assertQueryFails(
                    "CALL system.sync_partition_metadata('%s', '%s', 'INVALID')".formatted(schema, partitionedTable),
                    "Invalid partition metadata sync mode: INVALID");
            assertQueryFails("CALL system.sync_partition_metadata(NULL, 'page_views', 'ADD')", "schema_name cannot be null");
            assertQueryFails("CALL system.sync_partition_metadata('web', NULL, 'ADD')", "table_name cannot be null");
            assertQueryFails("CALL system.sync_partition_metadata('web', 'page_views', NULL)", "mode cannot be null");
            assertQueryFails(
                    "CALL system.sync_partition_metadata('%s', '%s', 'ADD')".formatted(schema, unpartitionedTable),
                    "Table is not partitioned: .*");
        }
        finally {
            assertUpdate("DROP TABLE IF EXISTS " + unpartitionedTable);
            assertUpdate("DROP TABLE IF EXISTS " + partitionedTable);
        }
    }

    private byte[] createSingleRowOrcFile(TrinoFileSystem fileSystem, String schema)
            throws Exception
    {
        HiveMetastore metastore = getConnectorService(getDistributedQueryRunner(), HiveMetastoreFactory.class)
                .createMetastore(Optional.empty());
        String sourceTable = "test_sync_orc_src_" + randomNameSuffix();
        assertUpdate("CREATE TABLE %s (payload bigint) WITH (format = 'ORC')".formatted(sourceTable));
        try {
            assertUpdate("INSERT INTO %s VALUES (1)".formatted(sourceTable), 1);
            Location sourceDir = Location.of(metastore.getTable(schema, sourceTable).orElseThrow().getStorage().getLocation());
            return readFirstVisibleFile(fileSystem, sourceDir);
        }
        finally {
            assertUpdate("DROP TABLE IF EXISTS " + sourceTable);
        }
    }
}
