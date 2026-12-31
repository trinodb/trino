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
import com.google.common.io.Resources;
import io.trino.Session;
import io.trino.filesystem.Location;
import io.trino.filesystem.TrinoFileSystem;
import io.trino.metastore.Column;
import io.trino.metastore.HiveBucketProperty;
import io.trino.metastore.HiveMetastore;
import io.trino.metastore.HiveMetastoreFactory;
import io.trino.metastore.HiveType;
import io.trino.metastore.Table;
import io.trino.plugin.hive.util.HiveBucketing.BucketingVersion;
import io.trino.testing.QueryRunner;
import io.trino.testing.sql.TestTable;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;

import static io.trino.metastore.PrincipalPrivileges.NO_PRIVILEGES;
import static io.trino.plugin.hive.TestingHiveUtils.getConnectorService;
import static io.trino.plugin.hive.TestingHiveUtils.readFirstVisibleFile;
import static io.trino.plugin.hive.TestingHiveUtils.writeFile;
import static io.trino.plugin.hive.util.HiveUtil.SPARK_TABLE_PROVIDER_KEY;
import static io.trino.testing.TestingNames.randomNameSuffix;
import static java.nio.charset.StandardCharsets.UTF_8;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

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
    public void testRegisterAndUnregisterPartitionValidation()
    {
        String schema = getSession().getSchema().orElseThrow();
        String location = "local:///non_existing_partition_" + randomNameSuffix();
        String tableName = "test_register_validation_" + randomNameSuffix();
        String unpartitionedTable = "test_unpartitioned_for_register_" + randomNameSuffix();
        String viewName = "test_view_for_register_" + randomNameSuffix();
        try {
            assertUpdate("CREATE TABLE %s (val int, part varchar) WITH (partitioned_by = ARRAY['part'])".formatted(tableName));
            assertUpdate("INSERT INTO %s VALUES (1, 'first')".formatted(tableName), 1);

            assertQueryFails(
                    "CALL system.unregister_partition('%s', 'missing_table_%s', ARRAY['part'], ARRAY['first'])".formatted(schema, randomNameSuffix()),
                    "Table '.*' not found");
            assertQueryFails(
                    "CALL system.register_partition('%s', 'missing_table_%s', ARRAY['part'], ARRAY['first'], '%s')".formatted(schema, randomNameSuffix(), location),
                    "Table '.*' not found");
            assertQueryFails(
                    "CALL system.unregister_partition('%s', '%s', ARRAY['wrong_col'], ARRAY['first'])".formatted(schema, tableName),
                    "Provided partition column names do not match actual partition column names: \\[part\\]");
            assertQueryFails(
                    "CALL system.register_partition('%s', '%s', ARRAY['wrong_col'], ARRAY['first'], '%s')".formatted(schema, tableName, location),
                    "Provided partition column names do not match actual partition column names: \\[part\\]");
            assertQueryFails(
                    "CALL system.register_partition('%s', '%s', ARRAY['part'], ARRAY['first'], '%s')".formatted(schema, tableName, location),
                    "Partition \\[part=first\\] is already registered with location .*");
            assertQueryFails(
                    "CALL system.register_partition('%s', '%s', ARRAY['part'], ARRAY['missing'], '%s')".formatted(schema, tableName, location),
                    "Partition location does not exist: .*");

            assertUpdate("CREATE TABLE " + unpartitionedTable + " (val int)");
            assertUpdate("CREATE VIEW " + viewName + " AS SELECT val, part FROM " + tableName);

            assertQueryFails(
                    "CALL system.unregister_partition('%s', '%s', ARRAY['part'], ARRAY['first'])".formatted(schema, unpartitionedTable),
                    "Table is not partitioned: .*");
            assertQueryFails(
                    "CALL system.register_partition('%s', '%s', ARRAY['part'], ARRAY['first'], '%s')".formatted(schema, unpartitionedTable, location),
                    "Table is not partitioned: .*");
            assertQueryFails(
                    "CALL system.unregister_partition('%s', '%s', ARRAY['part'], ARRAY['first'])".formatted(schema, viewName),
                    "Table is a view: .*");
            assertQueryFails(
                    "CALL system.register_partition('%s', '%s', ARRAY['part'], ARRAY['first'], '%s')".formatted(schema, viewName, location),
                    "Table is a view: .*");
        }
        finally {
            assertUpdate("DROP VIEW IF EXISTS " + viewName);
            assertUpdate("DROP TABLE IF EXISTS " + unpartitionedTable);
            assertUpdate("DROP TABLE IF EXISTS " + tableName);
        }
    }

    @Test
    public void testAvroSchemaLiteral()
    {
        HiveMetastore metastore = getConnectorService(getDistributedQueryRunner(), HiveMetastoreFactory.class)
                .createMetastore(Optional.empty());
        String schema = getSession().getSchema().orElseThrow();
        String sourceTable = "test_avro_schema_literal_src_" + randomNameSuffix();
        String table = "test_avro_schema_literal_" + randomNameSuffix();
        String likeTable = "test_avro_schema_literal_like_" + randomNameSuffix();

        // Writer schema has only string_col; reader avro_schema_literal adds int_col with default 42
        String schemaLiteral =
                """
                {
                  "namespace": "io.trino.test",
                  "name": "avro_literal_table",
                  "type": "record",
                  "fields": [
                    { "name": "string_col", "type": "string" },
                    { "name": "int_col", "type": "int", "default": 42 }
                  ]
                }
                """;
        try {
            assertUpdate("CREATE TABLE %s (string_col varchar) WITH (format = 'AVRO')".formatted(sourceTable));
            assertUpdate("INSERT INTO %s VALUES ('some text')".formatted(sourceTable), 1);
            String dataDir = metastore.getTable(schema, sourceTable).orElseThrow().getStorage().getLocation();

            assertUpdate("CREATE TABLE %s (string_col varchar, int_col int) WITH (format = 'AVRO', external_location = '%s', avro_schema_literal = '%s')"
                    .formatted(table, dataDir, schemaLiteral));
            // Default value 42 proves avro_schema_literal is actually applied when reading the file
            assertQuery("SELECT string_col, int_col FROM " + table, "VALUES ('some text', 42)");

            assertUpdate("CREATE TABLE %s (LIKE %s INCLUDING PROPERTIES)".formatted(likeTable, table));
            assertQuery("SELECT string_col, int_col FROM " + likeTable, "VALUES ('some text', 42)");

            // Incompatible schema evolution (string -> int) must fail when reading
            String incompatibleTable = "test_avro_incompatible_" + randomNameSuffix();
            String incompatibleSchema =
                    """
                    {
                      "namespace": "io.trino.test",
                      "name": "incompatible_schema",
                      "type": "record",
                      "fields": [
                        { "name": "string_col", "type": "int" }
                      ]
                    }
                    """;
            try {
                assertUpdate("CREATE TABLE %s (string_col int) WITH (format = 'AVRO', external_location = '%s', avro_schema_literal = '%s')"
                        .formatted(incompatibleTable, dataDir, incompatibleSchema));
                assertThatThrownBy(() -> computeActual("SELECT string_col FROM " + incompatibleTable))
                        .hasStackTraceContaining("Found string, expecting int");
            }
            finally {
                assertUpdate("DROP TABLE IF EXISTS " + incompatibleTable);
            }
        }
        finally {
            assertUpdate("DROP TABLE IF EXISTS " + likeTable);
            assertUpdate("DROP TABLE IF EXISTS " + table);
            assertUpdate("DROP TABLE IF EXISTS " + sourceTable);
        }
    }

    @Test
    public void testCsvCustomTableProperties()
            throws Exception
    {
        String insertTable = "test_csv_insert_custom_" + randomNameSuffix();
        String ctasTable = "test_csv_ctas_custom_" + randomNameSuffix();
        String partInsertTable = "test_csv_part_insert_custom_" + randomNameSuffix();
        String partCtasTable = "test_csv_part_ctas_custom_" + randomNameSuffix();
        String multiCharTable = "test_csv_multichar_" + randomNameSuffix();
        HiveMetastore metastore = getConnectorService(getDistributedQueryRunner(), HiveMetastoreFactory.class)
                .createMetastore(Optional.empty());
        String schema = getSession().getSchema().orElseThrow();
        TrinoFileSystem fileSystem = getTrinoFileSystem();
        try {
            Session uncompressedSession = Session.builder(getSession())
                    .setCatalogSessionProperty("hive", "compression_codec", "NONE")
                    .build();
            assertUpdate(
                    "CREATE TABLE %s (name varchar, comment varchar) WITH (format = 'CSV', csv_escape = 'e', csv_separator = 's', csv_quote = 'q')"
                            .formatted(insertTable));
            assertUpdate(uncompressedSession, "INSERT INTO %s SELECT name, comment FROM tpch.tiny.nation".formatted(insertTable), 25);
            assertQuery("SELECT max(name), max(comment) FROM " + insertTable, "SELECT max(name), max(comment) FROM nation");

            // Verify custom separator/quote actually serialized to disk across all written files
            String dataDir = metastore.getTable(schema, insertTable).orElseThrow().getStorage().getLocation();
            assertThat(readAllVisibleFilesAsUtf8(fileSystem, Location.of(dataDir))).contains("qALGERIAqsq");

            assertUpdate(
                    """
                    CREATE TABLE %s WITH (format = 'CSV', csv_escape = 'e', csv_separator = 's', csv_quote = 'q') AS
                    SELECT CAST(nationkey AS varchar) AS nationkey, CAST(name AS varchar) AS name, CAST(comment AS varchar) AS comment
                    FROM tpch.tiny.nation
                    """.formatted(ctasTable),
                    25);
            assertQuery("SELECT max(name), max(comment) FROM " + ctasTable, "SELECT max(name), max(comment) FROM nation");

            assertUpdate(
                    """
                    CREATE TABLE %s (name varchar, comment varchar, regionkey bigint)
                    WITH (format = 'CSV', csv_escape = 'e', csv_separator = 's', csv_quote = 'q', partitioned_by = ARRAY['regionkey'])
                    """.formatted(partInsertTable));
            assertUpdate("INSERT INTO %s SELECT name, comment, regionkey FROM tpch.tiny.nation".formatted(partInsertTable), 25);
            assertQuery("SELECT max(name), max(comment), max(regionkey) FROM " + partInsertTable, "SELECT max(name), max(comment), max(regionkey) FROM nation");

            assertUpdate(
                    """
                    CREATE TABLE %s WITH (format = 'CSV', partitioned_by = ARRAY['regionkey'], csv_escape = 'e', csv_separator = 's', csv_quote = 'q') AS
                    SELECT CAST(nationkey AS varchar) AS nationkey, CAST(name AS varchar) AS name, regionkey
                    FROM tpch.tiny.nation
                    """.formatted(partCtasTable),
                    25);
            assertQuery("SELECT max(name), max(regionkey) FROM " + partCtasTable, "SELECT max(name), max(regionkey) FROM nation");

            // Multi-char OpenCSVSerde properties (legacy Hive tables): Trino reads and writes using the first character
            assertUpdate("CREATE TABLE %s (a varchar, b varchar, c varchar) WITH (format = 'CSV')".formatted(multiCharTable));
            Table baseMultiChar = metastore.getTable(schema, multiCharTable).orElseThrow();
            metastore.replaceTable(
                    schema,
                    multiCharTable,
                    Table.builder(baseMultiChar)
                            .withStorage(storage -> storage
                                    .setSerdeParameters(Map.of("escapeChar", "ee", "separatorChar", "ss", "quoteChar", "qq")))
                            .build(),
                    NO_PRIVILEGES,
                    Map.of());
            assertUpdate(uncompressedSession, "INSERT INTO %s VALUES ('1', 'a', 'A'), ('2', 'b_q_s_e', 'B'), ('3', 'c', 'C')".formatted(multiCharTable), 3);
            assertQuery("SELECT a, b, c FROM " + multiCharTable, "VALUES ('1', 'a', 'A'), ('2', 'b_q_s_e', 'B'), ('3', 'c', 'C')");
            String rawMultiCharCsv = readAllVisibleFilesAsUtf8(fileSystem, Location.of(baseMultiChar.getStorage().getLocation()));
            assertThat(rawMultiCharCsv)
                    .contains("q1qsqaqsqAq")
                    .contains("qb_eq_s_eeq");
        }
        finally {
            for (String t : List.of(insertTable, ctasTable, partInsertTable, partCtasTable, multiCharTable)) {
                assertUpdate("DROP TABLE IF EXISTS " + t);
            }
        }
    }

    private static String readAllVisibleFilesAsUtf8(TrinoFileSystem fileSystem, Location directory)
            throws Exception
    {
        StringBuilder content = new StringBuilder();
        for (Location file : TestingHiveUtils.listVisibleFiles(fileSystem, directory)) {
            try (var in = fileSystem.newInputFile(file).newStream()) {
                content.append(new String(in.readAllBytes(), UTF_8));
            }
        }
        return content.toString();
    }

    @Test
    public void testAvroInvalidUnionDefaults()
            throws Exception
    {
        String table = "test_avro_invalid_union_default_" + randomNameSuffix();
        TrinoFileSystem fileSystem = getTrinoFileSystem();
        Location tempDir = Location.of("local:///temp_" + UUID.randomUUID());
        Location tableDir = tempDir.appendPath("data");
        Location schemaLocation = tempDir.appendPath("invalid_default.avsc");
        fileSystem.createDirectory(tableDir);
        try {
            writeFile(fileSystem, tableDir.appendPath("data.avro"), Resources.toByteArray(Resources.getResource("avro/invalid_default.avro")));
            writeFile(fileSystem, schemaLocation, Resources.toByteArray(Resources.getResource("avro/invalid_default.avsc")));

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
                assertQuery("SELECT valid, invalid FROM " + table, "VALUES ('valid', 'invalid'), (NULL, NULL)");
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
    public void testQueryDeltaLakeTableRejected()
    {
        HiveMetastore metastore = getConnectorService(getDistributedQueryRunner(), HiveMetastoreFactory.class)
                .createMetastore(Optional.empty());
        String schema = getSession().getSchema().orElseThrow();
        String tableName = "test_delta_table_rejected_" + randomNameSuffix();
        metastore.createTable(
                Table.builder()
                        .setDatabaseName(schema)
                        .setTableName(tableName)
                        .setOwner(Optional.of("hive"))
                        .setTableType("MANAGED_TABLE")
                        .setDataColumns(List.of(new Column("id", HiveType.HIVE_INT, Optional.empty(), Map.of())))
                        .setParameters(ImmutableMap.of(SPARK_TABLE_PROVIDER_KEY, "DELTA"))
                        .withStorage(storage -> storage
                                .setStorageFormat(HiveStorageFormat.PARQUET.toStorageFormat())
                                .setLocation("local:///hive/" + schema + "/" + tableName))
                        .build(),
                NO_PRIVILEGES);
        try {
            assertQueryFails("SELECT * FROM " + tableName, "Cannot query Delta Lake table '%s\\.%s'".formatted(schema, tableName));
        }
        finally {
            metastore.dropTable(schema, tableName, false);
        }
    }

    @Test
    public void testReadPartitionWithFewerBucketsThanTable()
    {
        HiveMetastore metastore = getConnectorService(getDistributedQueryRunner(), HiveMetastoreFactory.class)
                .createMetastore(Optional.empty());
        String schema = getSession().getSchema().orElseThrow();

        try (TestTable table = newTrinoTable(
                "test_fewer_partition_buckets",
                "(v bigint, k bigint, p varchar) WITH (partitioned_by = ARRAY['p'], bucketed_by = ARRAY['k'], bucket_count = 2)")) {
            assertUpdate("INSERT INTO " + table.getName() + " VALUES (10, 1, 'a'), (20, 2, 'a'), (30, 3, 'a'), (40, 4, 'a')", 4);

            Table metastoreTable = metastore.getTable(schema, table.getName()).orElseThrow();
            HiveBucketProperty bucketProperty = metastoreTable.getStorage().getBucketProperty().orElseThrow();
            metastore.replaceTable(
                    schema,
                    table.getName(),
                    Table.builder(metastoreTable)
                            .withStorage(storage -> storage.setBucketProperty(Optional.of(
                                    new HiveBucketProperty(bucketProperty.bucketedBy(), 4, bucketProperty.sortedBy()))))
                            .build(),
                    NO_PRIVILEGES,
                    Map.of());

            assertQuery("SELECT count(*) FROM " + table.getName(), "VALUES 4");
            assertQuery("SELECT v FROM " + table.getName(), "VALUES 10, 20, 30, 40");
        }
    }

    @Test
    public void testBucketingWithUnsupportedDataTypes()
            throws Exception
    {
        HiveMetastore metastore = getConnectorService(getDistributedQueryRunner(), HiveMetastoreFactory.class)
                .createMetastore(Optional.empty());
        TrinoFileSystem fileSystem = getTrinoFileSystem();
        String schema = getSession().getSchema().orElseThrow();

        String sourceTable = "test_unsupported_bucket_src_" + randomNameSuffix();
        assertUpdate(
                """
                CREATE TABLE %s (
                    n_integer int,
                    n_decimal decimal(9, 2),
                    n_timestamp timestamp(3),
                    n_char char(10),
                    n_binary varbinary,
                    n_struct ROW(field1 int, field2 varchar))
                WITH (format = 'ORC')
                """.formatted(sourceTable));
        assertUpdate(
                """
                INSERT INTO %s VALUES (
                    1,
                    DECIMAL '1.00',
                    TIMESTAMP '2015-01-01 00:01:00.150',
                    CHAR 'char value',
                    X'00010203',
                    ROW(1, 'Field2'))
                """.formatted(sourceTable),
                1);

        Location tempDir = Location.of("local:///temp_unsupported_bucket_" + UUID.randomUUID());
        try {
            Location sourceDir = Location.of(metastore.getTable(schema, sourceTable).orElseThrow().getStorage().getLocation());
            byte[] orcBytes = readFirstVisibleFile(fileSystem, sourceDir);

            List<Column> columns = List.of(
                    new Column("n_integer", HiveType.HIVE_INT, Optional.empty(), Map.of()),
                    new Column("n_decimal", HiveType.valueOf("decimal(9,2)"), Optional.empty(), Map.of()),
                    new Column("n_timestamp", HiveType.HIVE_TIMESTAMP, Optional.empty(), Map.of()),
                    new Column("n_char", HiveType.valueOf("char(10)"), Optional.empty(), Map.of()),
                    new Column("n_binary", HiveType.HIVE_BINARY, Optional.empty(), Map.of()),
                    new Column("n_struct", HiveType.valueOf("struct<field1:int,field2:string>"), Optional.empty(), Map.of()),
                    new Column("n_union", HiveType.valueOf("uniontype<int,string>"), Optional.empty(), Map.of()));

            List<Optional<BucketingVersion>> bucketingVersions = List.of(
                    Optional.empty(),
                    Optional.of(BucketingVersion.BUCKETING_V1),
                    Optional.of(BucketingVersion.BUCKETING_V2));
            for (Optional<BucketingVersion> version : bucketingVersions) {
                int expectedBucketingVersion = version.orElse(BucketingVersion.BUCKETING_V1).getVersion();
                for (String bucketColumn : List.of("n_decimal", "n_timestamp", "n_char", "n_binary", "n_struct", "n_union")) {
                    String tableName = "test_unsupported_bucket_" + bucketColumn + "_" + randomNameSuffix();
                    Location tableLocation = tempDir.appendPath(tableName);
                    writeFile(fileSystem, tableLocation.appendPath("000000_0"), orcBytes);

                    ImmutableMap.Builder<String, String> parameters = ImmutableMap.<String, String>builder()
                            .put("EXTERNAL", "TRUE");
                    version.ifPresent(v -> parameters.put("bucketing_version", Integer.toString(v.getVersion())));

                    metastore.createTable(
                            Table.builder()
                                    .setDatabaseName(schema)
                                    .setTableName(tableName)
                                    .setOwner(Optional.of("hive"))
                                    .setTableType("EXTERNAL_TABLE")
                                    .setDataColumns(columns)
                                    .setParameters(parameters.buildOrThrow())
                                    .withStorage(storage -> storage
                                            .setStorageFormat(HiveStorageFormat.ORC.toStorageFormat())
                                            .setLocation(tableLocation.toString())
                                            .setBucketProperty(new HiveBucketProperty(List.of(bucketColumn), 2, List.of())))
                                    .build(),
                            NO_PRIVILEGES);
                    try {
                        // Treated as unbucketed for reads ($bucket is absent), SHOW CREATE TABLE still reports bucketing, and writes/LIKE are rejected
                        assertThat(computeActual("SELECT n_integer, n_decimal, n_char FROM " + tableName).getRowCount()).isEqualTo(1);
                        assertThat((String) computeScalar("SHOW CREATE TABLE " + tableName))
                                .contains("bucketed_by = ARRAY['%s']".formatted(bucketColumn))
                                .contains("bucket_count = 2")
                                .contains("bucketing_version = " + expectedBucketingVersion);
                        assertQueryFails("SELECT \"$bucket\" FROM " + tableName, ".*Column '\\$bucket' cannot be resolved");
                        assertQueryFails("INSERT INTO %s (n_integer) VALUES (2)".formatted(tableName), "Cannot write to a table bucketed on an unsupported type");
                        assertQueryFails(
                                "CREATE TABLE ctas_%s WITH (bucketed_by = ARRAY['%s'], bucket_count = 2) AS SELECT * FROM %s".formatted(tableName, bucketColumn, tableName),
                                "Cannot create a table bucketed on an unsupported type");
                        assertQueryFails(
                                "CREATE TABLE like_%s (LIKE %s INCLUDING PROPERTIES)".formatted(tableName, tableName),
                                "Cannot create a table bucketed on an unsupported type");
                    }
                    finally {
                        assertUpdate("DROP TABLE IF EXISTS " + tableName);
                    }
                }
            }
        }
        finally {
            assertUpdate("DROP TABLE IF EXISTS " + sourceTable);
            fileSystem.deleteDirectory(tempDir);
        }
    }

    @Test
    public void testSkipHeaderAndFooterTextFile()
            throws Exception
    {
        TrinoFileSystem fileSystem = getTrinoFileSystem();
        Location tempDir = Location.of("local:///temp_skip_footer_" + UUID.randomUUID());
        Location tableDir = tempDir.appendPath("data");
        writeFile(fileSystem, tableDir.appendPath("data.txt"), "header\n1\n2\nfooter\n");

        String tableName = "test_skip_header_footer_" + randomNameSuffix();
        try {
            assertUpdate(
                    """
                    CREATE TABLE %s (col varchar)
                    WITH (
                        format = 'TEXTFILE',
                        external_location = '%s',
                        skip_header_line_count = 1,
                        skip_footer_line_count = 1
                    )
                    """.formatted(tableName, tableDir));
            assertQuery("SELECT col FROM " + tableName, "VALUES '1', '2'");

            assertQueryFails(
                    "CREATE TABLE ctas_skip_footer_%s WITH (format = 'TEXTFILE', skip_footer_line_count = 1) AS SELECT 'a' AS col".formatted(randomNameSuffix()),
                    "Creating Hive table with data with value of skip\\.footer\\.line\\.count property greater than 0 is not supported");
            assertQueryFails(
                    "CREATE TABLE ctas_skip_header_%s WITH (format = 'TEXTFILE', skip_header_line_count = 2) AS SELECT 'a' AS col".formatted(randomNameSuffix()),
                    "Creating Hive table with data with value of skip\\.header\\.line\\.count property greater than 1 is not supported");
        }
        finally {
            assertUpdate("DROP TABLE IF EXISTS " + tableName);
            fileSystem.deleteDirectory(tempDir);
        }
    }
}
