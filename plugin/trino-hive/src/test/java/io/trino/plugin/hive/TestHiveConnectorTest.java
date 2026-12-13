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
import com.google.common.io.Resources;
import io.trino.Session;
import io.trino.filesystem.Location;
import io.trino.filesystem.TrinoFileSystem;
import io.trino.filesystem.TrinoFileSystemFactory;
import io.trino.metastore.Column;
import io.trino.metastore.Database;
import io.trino.metastore.HiveMetastore;
import io.trino.metastore.HiveMetastoreFactory;
import io.trino.metastore.HiveType;
import io.trino.metastore.PrincipalPrivileges;
import io.trino.metastore.Storage;
import io.trino.metastore.StorageFormat;
import io.trino.metastore.Table;
import io.trino.spi.security.ConnectorIdentity;
import io.trino.spi.security.PrincipalType;
import io.trino.testing.QueryRunner;
import org.junit.jupiter.api.Test;

import java.io.OutputStream;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.UUID;

import static io.trino.plugin.hive.TestingHiveUtils.getConnectorService;
import static io.trino.testing.TestingNames.randomNameSuffix;
import static java.lang.String.format;
import static java.nio.charset.StandardCharsets.UTF_8;
import static org.assertj.core.api.Assertions.assertThat;

public class TestHiveConnectorTest
        extends BaseHiveConnectorTest
{
    @Override
    protected QueryRunner createQueryRunner()
            throws Exception
    {
        return createHiveQueryRunner(HiveQueryRunner.builder());
    }

    @Test
    public void testPredicatePushdownWithLambdaExpression()
    {
        String table = "test_predicate_pushdown_" + randomNameSuffix();

        assertUpdate(
                """
                CREATE TABLE %s (v, k)
                WITH (partitioned_by = ARRAY['k'])
                AS (VALUES ('value', 'key'))
                """.formatted(table),
                1);

        try {
            assertQuery(
                    """
                    SELECT *
                    FROM %s
                    WHERE k = 'key' AND regexp_replace(v, '(.*)', x -> x[1]) IS NOT NULL
                    """.formatted(table),
                    "VALUES ('value', 'key')");
        }
        finally {
            assertUpdate("DROP TABLE " + table);
        }
    }

    @Test
    public void testAvroSchemaLiteral()
    {
        String table = "test_avro_schema_literal_" + randomNameSuffix();
        String schemaLiteral =
                """
                {
                  "namespace": "io.trino.test",
                  "name": "avro_literal_table",
                  "type": "record",
                  "fields": [
                    { "name": "string_col", "type": "string" },
                    { "name": "int_col", "type": "int" }
                  ]
                }
                """;

        assertUpdate("CREATE TABLE %s (string_col varchar, int_col int) WITH (format = 'AVRO', avro_schema_literal = '%s')".formatted(table, schemaLiteral));
        try {
            assertUpdate("INSERT INTO %s VALUES ('some text', 123042)".formatted(table), 1);
            assertQuery("SELECT string_col, int_col FROM " + table, "VALUES ('some text', 123042)");
        }
        finally {
            assertUpdate("DROP TABLE " + table);
        }
    }

    @Test
    public void testAvroInvalidUnionDefaults()
            throws Exception
    {
        String table = "test_avro_invalid_union_default_" + randomNameSuffix();
        TrinoFileSystem fileSystem = getConnectorService(getQueryRunner(), TrinoFileSystemFactory.class)
                .create(ConnectorIdentity.ofUser("test"));
        Location tempDir = Location.of("local:///temp_" + UUID.randomUUID());
        Location tableDir = tempDir.appendPath("data");
        Location schemaLocation = tempDir.appendPath("invalid_default.avsc");
        fileSystem.createDirectory(tableDir);
        try {
            try (OutputStream out = fileSystem.newOutputFile(tableDir.appendPath("data.avro")).create()) {
                Resources.copy(Resources.getResource("avro/invalid_default.avro"), out);
            }
            try (OutputStream out = fileSystem.newOutputFile(schemaLocation).create()) {
                Resources.copy(Resources.getResource("avro/invalid_default.avsc"), out);
            }

            assertUpdate(
                    """
                    CREATE TABLE %s (valid varchar, invalid varchar)
                    WITH (
                        format = 'AVRO',
                        avro_schema_url = '%s',
                        external_location = '%s'
                    )
                    """.formatted(table, schemaLocation, tableDir));
            try {
                assertQuery(
                        "SELECT valid, invalid FROM " + table,
                        "VALUES ('valid', 'invalid'), (NULL, NULL)");
            }
            finally {
                assertUpdate("DROP TABLE " + table);
            }
        }
        finally {
            fileSystem.deleteDirectory(tempDir);
        }
    }

    @Test
    public void testHiveSystemSchemasFilteredOut()
    {
        HiveMetastore metastore = getConnectorService(getDistributedQueryRunner(), HiveMetastoreFactory.class)
                .createMetastore(Optional.empty());
        String tableName = "test_sys_filter_" + randomNameSuffix();

        metastore.createDatabase(Database.builder()
                .setDatabaseName("sys")
                .setOwnerName(Optional.of("public"))
                .setOwnerType(Optional.of(PrincipalType.ROLE))
                .build());
        metastore.createTable(
                new Table(
                        "sys",
                        "version",
                        Optional.of("hive"),
                        "MANAGED_TABLE",
                        new Storage(
                                HiveStorageFormat.ORC.toStorageFormat(),
                                Optional.of("local:///hive/sys/version"),
                                Optional.empty(),
                                false,
                                ImmutableMap.of()),
                        List.of(new Column("ver_id", HiveType.HIVE_LONG, Optional.empty(), Map.of())),
                        List.of(),
                        ImmutableMap.of(),
                        Optional.empty(),
                        Optional.empty(),
                        OptionalLong.empty()),
                PrincipalPrivileges.fromHivePrivilegeInfos(ImmutableSet.of()));

        metastore.createDatabase(Database.builder()
                .setDatabaseName("information_schema")
                .setOwnerName(Optional.of("public"))
                .setOwnerType(Optional.of(PrincipalType.ROLE))
                .build());
        metastore.createTable(
                new Table(
                        "information_schema",
                        "column_privileges",
                        Optional.of("hive"),
                        "MANAGED_TABLE",
                        new Storage(
                                HiveStorageFormat.ORC.toStorageFormat(),
                                Optional.of("local:///hive/information_schema/column_privileges"),
                                Optional.empty(),
                                false,
                                ImmutableMap.of()),
                        List.of(new Column("is_updatable", HiveType.HIVE_STRING, Optional.empty(), Map.of())),
                        List.of(),
                        ImmutableMap.of(),
                        Optional.empty(),
                        Optional.empty(),
                        OptionalLong.empty()),
                PrincipalPrivileges.fromHivePrivilegeInfos(ImmutableSet.of()));

        assertUpdate("CREATE TABLE %s (a bigint)".formatted(tableName));
        try {
            assertThat(computeActual("SHOW SCHEMAS").getOnlyColumnAsSet())
                    .contains("information_schema", getSession().getSchema().orElseThrow())
                    .doesNotContain("sys");
            assertQueryFails("SHOW TABLES FROM sys", ".*Schema 'sys' does not exist");
            assertQueryFails("DESCRIBE sys.version", ".*Schema 'sys' does not exist");
            assertQueryFails("SELECT * FROM sys.version", ".*Schema 'sys' does not exist");
            assertQueryReturnsEmptyResult("SELECT table_name FROM information_schema.tables WHERE table_schema = 'sys'");
            assertQueryReturnsEmptyResult("SELECT column_name FROM information_schema.columns WHERE table_schema = 'sys'");

            assertThat(computeActual("SHOW TABLES FROM information_schema").getOnlyColumnAsSet())
                    .contains("tables", "columns")
                    .doesNotContain("column_privileges");
            assertQueryFails("DESCRIBE information_schema.column_privileges", ".*Table 'hive.information_schema.column_privileges' does not exist");
            assertQueryFails("SELECT * FROM information_schema.column_privileges", ".*Table 'hive.information_schema.column_privileges' does not exist");
            assertQueryReturnsEmptyResult("SELECT table_name FROM information_schema.tables WHERE table_schema = 'information_schema' AND table_name = 'column_privileges'");
            assertQueryReturnsEmptyResult("SELECT column_name FROM information_schema.columns WHERE table_schema = 'information_schema' AND table_name = 'column_privileges'");
        }
        finally {
            assertUpdate("DROP TABLE " + tableName);
            metastore.dropTable("sys", "version", false);
            metastore.dropDatabase("sys", false);
            metastore.dropTable("information_schema", "column_privileges", false);
            metastore.dropDatabase("information_schema", false);
        }
    }

    @Test
    public void testIgnoreAbsentPartitions()
            throws Exception
    {
        TrinoFileSystem fileSystem = getConnectorService(getQueryRunner(), TrinoFileSystemFactory.class)
                .create(ConnectorIdentity.ofUser("test"));
        String schema = getSession().getSchema().orElseThrow();
        Session ignoreAbsentSession = Session.builder(getSession())
                .setCatalogSessionProperty("hive", "ignore_absent_partitions", "true")
                .build();
        Session failOnAbsentSession = Session.builder(getSession())
                .setCatalogSessionProperty("hive", "ignore_absent_partitions", "false")
                .build();

        Location tempDir = Location.of("local:///temp_absent_" + UUID.randomUUID());
        Location partitionedDir = tempDir.appendPath("partitioned");
        Location existingPartition = tempDir.appendPath("p_regionkey=1");
        Location absentPartition = tempDir.appendPath("p_regionkey=9999");
        Location unpartitionedDir = tempDir.appendPath("unpartitioned");
        fileSystem.createDirectory(partitionedDir);
        fileSystem.createDirectory(existingPartition);
        try (OutputStream out = fileSystem.newOutputFile(existingPartition.appendPath("data.txt")).create()) {
            out.write("10\n20\n30\n".getBytes(UTF_8));
        }
        fileSystem.createDirectory(absentPartition);
        fileSystem.createDirectory(unpartitionedDir);

        String partitionedTable = "test_ignore_absent_partitions_" + randomNameSuffix();
        String unpartitionedTable = "test_unpartitioned_absent_" + randomNameSuffix();
        try {
            assertUpdate(
                    """
                    CREATE TABLE %s (n_nationkey bigint, p_regionkey bigint)
                    WITH (format = 'TEXTFILE', external_location = '%s', partitioned_by = ARRAY['p_regionkey'])
                    """.formatted(partitionedTable, partitionedDir));
            assertUpdate("CALL system.register_partition('%s', '%s', ARRAY['p_regionkey'], ARRAY['1'], '%s')".formatted(
                    schema,
                    partitionedTable,
                    existingPartition));
            assertUpdate("CALL system.register_partition('%s', '%s', ARRAY['p_regionkey'], ARRAY['9999'], '%s')".formatted(
                    schema,
                    partitionedTable,
                    absentPartition));

            fileSystem.deleteDirectory(absentPartition);

            assertQueryFails(failOnAbsentSession, "SELECT count(*) FROM " + partitionedTable, "Partition location does not exist: .*");
            assertQuery(ignoreAbsentSession, "SELECT count(*) FROM " + partitionedTable, "VALUES 3");

            assertUpdate("CREATE TABLE %s (col integer) WITH (external_location = '%s')".formatted(
                    unpartitionedTable,
                    unpartitionedDir));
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
    public void testRegisterAndUnregisterPartitionValidation()
            throws Exception
    {
        TrinoFileSystem fileSystem = getConnectorService(getQueryRunner(), TrinoFileSystemFactory.class)
                .create(ConnectorIdentity.ofUser("test"));
        String schema = getSession().getSchema().orElseThrow();
        Location tempDir = Location.of("local:///temp_register_validation_" + UUID.randomUUID());
        Location tableDir = tempDir.appendPath("table");
        Location firstPartition = tableDir.appendPath("part=first");
        fileSystem.createDirectory(firstPartition);

        String tableName = "test_register_validation_" + randomNameSuffix();
        String unpartitionedTable = "test_unpartitioned_for_register_" + randomNameSuffix();
        String viewName = "test_view_for_register_" + randomNameSuffix();
        try {
            assertUpdate(format(
                    "CREATE TABLE %s (dummy_col int, part varchar) WITH (partitioned_by = ARRAY['part'])",
                    tableName));
            assertUpdate(format("INSERT INTO %s VALUES (1, 'first')", tableName), 1);

            assertQueryFails(
                    format("CALL system.unregister_partition('%s', 'missing_table_%s', ARRAY['part'], ARRAY['first'])", schema, randomNameSuffix()),
                    "Table '.*' not found");
            assertQueryFails(
                    format("CALL system.register_partition('%s', 'missing_table_%s', ARRAY['part'], ARRAY['first'], '%s')", schema, randomNameSuffix(), firstPartition),
                    "Table '.*' not found");
            assertQueryFails(
                    format("CALL system.unregister_partition('%s', '%s', ARRAY['wrong_col'], ARRAY['first'])", schema, tableName),
                    "Provided partition column names do not match actual partition column names: \\[part\\]");
            assertQueryFails(
                    format("CALL system.register_partition('%s', '%s', ARRAY['wrong_col'], ARRAY['first'], '%s')", schema, tableName, firstPartition),
                    "Provided partition column names do not match actual partition column names: \\[part\\]");
            assertQueryFails(
                    format("CALL system.register_partition('%s', '%s', ARRAY['part'], ARRAY['first'], '%s')", schema, tableName, firstPartition),
                    "Partition \\[part=first\\] is already registered with location .*");
            assertQueryFails(
                    format("CALL system.register_partition('%s', '%s', ARRAY['part'], ARRAY['missing'], '%s/non_existing')", schema, tableName, firstPartition),
                    "Partition location does not exist: .*");

            assertUpdate("CREATE TABLE " + unpartitionedTable + " (val int)");
            assertUpdate("CREATE VIEW " + viewName + " AS SELECT dummy_col, part FROM " + tableName);

            assertQueryFails(
                    format("CALL system.unregister_partition('%s', '%s', ARRAY['part'], ARRAY['first'])", schema, unpartitionedTable),
                    "Table is not partitioned: .*");
            assertQueryFails(
                    format("CALL system.register_partition('%s', '%s', ARRAY['part'], ARRAY['first'], '%s')", schema, unpartitionedTable, firstPartition),
                    "Table is not partitioned: .*");
            assertQueryFails(
                    format("CALL system.unregister_partition('%s', '%s', ARRAY['part'], ARRAY['first'])", schema, viewName),
                    "Table is a view: .*");
            assertQueryFails(
                    format("CALL system.register_partition('%s', '%s', ARRAY['part'], ARRAY['first'], '%s')", schema, viewName, firstPartition),
                    "Table is a view: .*");
        }
        finally {
            assertUpdate("DROP VIEW IF EXISTS " + viewName);
            assertUpdate("DROP TABLE IF EXISTS " + unpartitionedTable);
            assertUpdate("DROP TABLE IF EXISTS " + tableName);
            fileSystem.deleteDirectory(tempDir);
        }
    }

    @Test
    public void testSymlinkTextInputFormat()
            throws Exception
    {
        HiveMetastore metastore = getConnectorService(getDistributedQueryRunner(), HiveMetastoreFactory.class)
                .createMetastore(Optional.empty());
        TrinoFileSystem fileSystem = getConnectorService(getQueryRunner(), TrinoFileSystemFactory.class)
                .create(ConnectorIdentity.ofUser("test"));
        String schema = getSession().getSchema().orElseThrow();
        Location tempDir = Location.of("local:///temp_symlink_" + UUID.randomUUID());

        String textSymlinkTable = "test_symlink_text_" + randomNameSuffix();
        String parquetSourceTable = "test_symlink_parquet_src_" + randomNameSuffix();
        String parquetSymlinkTable = "test_symlink_parquet_" + randomNameSuffix();
        try {
            // Unpartitioned TEXTFILE symlink table pointing to two files, ignoring hidden _SUCCESS file
            Location dataDir = tempDir.appendPath("text_data");
            Location symlinkDir = tempDir.appendPath("text_symlink");
            fileSystem.createDirectory(dataDir);
            fileSystem.createDirectory(symlinkDir);
            Location file1 = dataDir.appendPath("part1.txt");
            Location file2 = dataDir.appendPath("part2.txt");
            try (OutputStream out = fileSystem.newOutputFile(file1).create()) {
                out.write("1\u0001alpha\n2\u0001beta\n".getBytes(UTF_8));
            }
            try (OutputStream out = fileSystem.newOutputFile(file2).create()) {
                out.write("3\u0001gamma\n".getBytes(UTF_8));
            }
            try (OutputStream out = fileSystem.newOutputFile(symlinkDir.appendPath("manifest.txt")).create()) {
                out.write((file1 + "\n" + file2 + "\n").getBytes(UTF_8));
            }
            try (OutputStream out = fileSystem.newOutputFile(symlinkDir.appendPath("_SUCCESS")).create()) {
                out.write("invalid_location_must_be_ignored\n".getBytes(UTF_8));
            }

            StorageFormat textSymlinkFormat = StorageFormat.create(
                    HiveStorageFormat.TEXTFILE.getSerde(),
                    "org.apache.hadoop.hive.ql.io.SymlinkTextInputFormat",
                    HiveStorageFormat.TEXTFILE.getOutputFormat());
            metastore.createTable(
                    new Table(
                            schema,
                            textSymlinkTable,
                            Optional.of("hive"),
                            "EXTERNAL_TABLE",
                            new Storage(textSymlinkFormat, Optional.of(symlinkDir.toString()), Optional.empty(), false, ImmutableMap.of()),
                            List.of(
                                    new Column("id", HiveType.HIVE_INT, Optional.empty(), Map.of()),
                                    new Column("val", HiveType.HIVE_STRING, Optional.empty(), Map.of())),
                            List.of(),
                            ImmutableMap.of("EXTERNAL", "TRUE"),
                            Optional.empty(),
                            Optional.empty(),
                            OptionalLong.empty()),
                    PrincipalPrivileges.fromHivePrivilegeInfos(ImmutableSet.of()));

            assertQuery("SELECT id, val FROM " + textSymlinkTable, "VALUES (1, 'alpha'), (2, 'beta'), (3, 'gamma')");

            // Parquet symlink table pointing to a Trino-written Parquet file
            Location parquetSymlinkDir = tempDir.appendPath("parquet_symlink");
            fileSystem.createDirectory(parquetSymlinkDir);
            assertUpdate(format("CREATE TABLE %s (id int, val varchar) WITH (format = 'PARQUET')", parquetSourceTable));
            assertUpdate(format("INSERT INTO %s VALUES (10, 'ten'), (20, 'twenty')", parquetSourceTable), 2);
            Location parquetDir = Location.of(metastore.getTable(schema, parquetSourceTable).orElseThrow().getStorage().getLocation());
            Location parquetFile = null;
            var parquetFiles = fileSystem.listFiles(parquetDir);
            while (parquetFiles.hasNext()) {
                Location candidate = parquetFiles.next().location();
                if (!candidate.fileName().startsWith(".") && !candidate.fileName().startsWith("_")) {
                    parquetFile = candidate;
                    break;
                }
            }
            assertThat(parquetFile).isNotNull();
            try (OutputStream out = fileSystem.newOutputFile(parquetSymlinkDir.appendPath("manifest")).create()) {
                out.write((parquetFile + "\n").getBytes(UTF_8));
            }

            StorageFormat parquetSymlinkFormat = StorageFormat.create(
                    HiveStorageFormat.PARQUET.getSerde(),
                    "org.apache.hadoop.hive.ql.io.SymlinkTextInputFormat",
                    HiveStorageFormat.PARQUET.getOutputFormat());
            metastore.createTable(
                    new Table(
                            schema,
                            parquetSymlinkTable,
                            Optional.of("hive"),
                            "EXTERNAL_TABLE",
                            new Storage(parquetSymlinkFormat, Optional.of(parquetSymlinkDir.toString()), Optional.empty(), false, ImmutableMap.of()),
                            List.of(
                                    new Column("id", HiveType.HIVE_INT, Optional.empty(), Map.of()),
                                    new Column("val", HiveType.HIVE_STRING, Optional.empty(), Map.of())),
                            List.of(),
                            ImmutableMap.of("EXTERNAL", "TRUE"),
                            Optional.empty(),
                            Optional.empty(),
                            OptionalLong.empty()),
                    PrincipalPrivileges.fromHivePrivilegeInfos(ImmutableSet.of()));

            assertQuery("SELECT id, val FROM " + parquetSymlinkTable, "VALUES (10, 'ten'), (20, 'twenty')");
        }
        finally {
            assertUpdate("DROP TABLE IF EXISTS " + parquetSymlinkTable);
            assertUpdate("DROP TABLE IF EXISTS " + parquetSourceTable);
            assertUpdate("DROP TABLE IF EXISTS " + textSymlinkTable);
            fileSystem.deleteDirectory(tempDir);
        }
    }

    @Test
    public void testQueryDeltaLakeTableRejected()
    {
        HiveMetastore metastore = getConnectorService(getDistributedQueryRunner(), HiveMetastoreFactory.class)
                .createMetastore(Optional.empty());
        String schema = getSession().getSchema().orElseThrow();
        String tableName = "test_delta_table_rejected_" + randomNameSuffix();
        metastore.createTable(
                new Table(
                        schema,
                        tableName,
                        Optional.of("hive"),
                        "MANAGED_TABLE",
                        new Storage(
                                HiveStorageFormat.PARQUET.toStorageFormat(),
                                Optional.of("local:///hive/" + schema + "/" + tableName),
                                Optional.empty(),
                                false,
                                ImmutableMap.of()),
                        List.of(new Column("id", HiveType.HIVE_INT, Optional.empty(), Map.of())),
                        List.of(),
                        ImmutableMap.of("spark.sql.sources.provider", "DELTA"),
                        Optional.empty(),
                        Optional.empty(),
                        OptionalLong.empty()),
                PrincipalPrivileges.fromHivePrivilegeInfos(ImmutableSet.of()));
        try {
            assertQueryFails(
                    "SELECT * FROM " + tableName,
                    format("Cannot query Delta Lake table '%s\\.%s'", schema, tableName));
        }
        finally {
            metastore.dropTable(schema, tableName, false);
        }
    }
}
