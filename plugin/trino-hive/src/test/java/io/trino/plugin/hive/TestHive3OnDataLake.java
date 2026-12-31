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
import io.trino.Session;
import io.trino.plugin.base.util.UncheckedCloser;
import io.trino.plugin.hive.containers.Hive3FlociDataLake;
import io.trino.plugin.hive.containers.HiveHadoop;
import io.trino.plugin.hive.s3.S3HiveQueryRunner;
import io.trino.spi.security.Identity;
import io.trino.spi.security.SelectedRole;
import io.trino.testing.QueryRunner;
import org.intellij.lang.annotations.Language;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.util.Map;
import java.util.Optional;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

import static com.google.common.base.Verify.verify;
import static io.trino.spi.security.SelectedRole.Type.ALL;
import static io.trino.spi.security.SelectedRole.Type.NONE;
import static io.trino.spi.security.SelectedRole.Type.ROLE;
import static io.trino.testing.TestingNames.randomNameSuffix;
import static io.trino.testing.containers.Floci.FLOCI_ACCESS_KEY;
import static io.trino.testing.containers.Floci.FLOCI_REGION;
import static io.trino.testing.containers.Floci.FLOCI_SECRET_KEY;
import static java.lang.String.format;
import static java.nio.charset.StandardCharsets.UTF_8;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.junit.jupiter.api.TestInstance.Lifecycle.PER_CLASS;

@TestInstance(PER_CLASS)
class TestHive3OnDataLake
        extends BaseTestHiveOnDataLake
{
    private static final String BUCKET_NAME = "test-hive-insert-overwrite-" + randomNameSuffix();
    private static final String SQL_STANDARD_CATALOG = "hive_sql_standard";

    public TestHive3OnDataLake()
    {
        super(BUCKET_NAME, new Hive3FlociDataLake(BUCKET_NAME, HiveHadoop.HIVE3_IMAGE));
    }

    @Override
    protected QueryRunner createQueryRunner()
            throws Exception
    {
        QueryRunner queryRunner = super.createQueryRunner();
        queryRunner.createCatalog(
                SQL_STANDARD_CATALOG,
                "hive",
                ImmutableMap.<String, String>builder()
                        .put("fs.s3.enabled", "true")
                        .put("s3.endpoint", hiveFlociDataLake.floci().endpoint().toString())
                        .put("s3.region", FLOCI_REGION)
                        .put("s3.aws-access-key", FLOCI_ACCESS_KEY)
                        .put("s3.aws-secret-key", FLOCI_SECRET_KEY)
                        .put("s3.path-style-access", "true")
                        .put("hive.security", "sql-standard")
                        .put("hive.metastore-cache-ttl", "0s")
                        .buildOrThrow());
        return queryRunner;
    }

    @Test
    public void testAcidTableMultipleDereferencesOfSameColumn()
    {
        Session session = Session.builder(getQueryRunner().getDefaultSession())
                .setCatalogSessionProperty("hive", "insert_existing_partitions_behavior", "APPEND")
                .build();
        String testTable = getFullyQualifiedTestTableName("test_acid_dereferences_" + randomNameSuffix());
        assertUpdate("CREATE TABLE " + testTable + " (id bigint, row_column row(nested_a varchar, nested_b varchar, nested_c varchar), flat_column varchar) WITH (format = 'ORC', transactional = true)");
        try {
            assertUpdate(session, "INSERT INTO " + testTable + " VALUES (1, ROW('a1', 'b1', 'c1'), 'flat1'), (2, ROW('a2', 'b2', 'c2'), 'flat2')", 2);

            assertQuery("SELECT row_column.nested_a, row_column.nested_b, flat_column FROM " + testTable, "VALUES ('a1', 'b1', 'flat1'), ('a2', 'b2', 'flat2')");
            assertQuery("SELECT row_column.nested_a, flat_column FROM " + testTable + " WHERE row_column.nested_b = 'b2'", "VALUES ('a2', 'flat2')");
        }
        finally {
            assertUpdate("DROP TABLE " + testTable);
        }
    }

    @Test
    void testInsertIntoCompressedInsertOnlyTextTable()
    {
        Session session = Session.builder(getQueryRunner().getDefaultSession())
                .setCatalogSessionProperty("hive", "insert_existing_partitions_behavior", "APPEND")
                .setCatalogSessionProperty("hive", "compression_codec", "GZIP")
                .build();
        String tableName = "test_insert_only_text_" + randomNameSuffix();
        String hiveTableName = getHiveTestTableName(tableName);
        String testTable = getFullyQualifiedTestTableName(tableName);
        hiveFlociDataLake.runOnHive("CREATE TABLE " + hiveTableName + " (id int, name string) STORED AS TEXTFILE TBLPROPERTIES ('transactional'='true', 'transactional_properties'='insert_only')");
        try {
            assertUpdate(session, "INSERT INTO " + testTable + " VALUES (1, 'a'), (2, 'b')", 2);

            assertQuery("SELECT id, name FROM " + testTable, "VALUES (1, 'a'), (2, 'b')");
            assertThat(hiveFlociDataLake.runOnHive("SELECT id, name FROM " + hiveTableName))
                    .containsPattern("[ |]+1[ |]+a[ |]+")
                    .containsPattern("[ |]+2[ |]+b[ |]+");
        }
        finally {
            hiveFlociDataLake.runOnHive("DROP TABLE " + hiveTableName);
        }
    }

    @Test
    public void testCreateEmptyPartitionOnTransactionalTable()
    {
        Session session = Session.builder(getQueryRunner().getDefaultSession())
                .setCatalogSessionProperty("hive", "insert_existing_partitions_behavior", "APPEND")
                .build();
        String tableName = "test_create_empty_partition_acid_" + randomNameSuffix();
        String testTable = getFullyQualifiedTestTableName(tableName);
        assertUpdate("CREATE TABLE " + testTable + " (id bigint, part varchar) WITH (format = 'ORC', transactional = true, partitioned_by = ARRAY['part'])");
        try {
            getQueryRunner().execute(session, "CALL system.create_empty_partition('" + HIVE_TEST_SCHEMA + "', '" + tableName + "', ARRAY['part'], ARRAY['a'])");
            assertQuery("SELECT part FROM " + getFullyQualifiedTestTableName("\"" + tableName + "$partitions\""), "VALUES 'a'");
        }
        finally {
            assertUpdate("DROP TABLE " + testTable);
        }
    }

    @Test
    void testDmlFailsInExplicitTransaction()
    {
        Session session = Session.builder(getQueryRunner().getDefaultSession())
                .setCatalogSessionProperty("hive", "insert_existing_partitions_behavior", "APPEND")
                .build();
        String tableName = "test_acid_explicit_tx_" + randomNameSuffix();
        String testTable = getFullyQualifiedTestTableName(tableName);
        assertUpdate("CREATE TABLE " + testTable + " (col integer) WITH (format = 'ORC', transactional = true)");
        try {
            assertThatThrownBy(() -> newTransaction().execute(session, txSession -> {
                assertUpdate(txSession, "INSERT INTO " + testTable + " VALUES (1)");
            }))
                    .hasMessageContaining("Inserting into Hive transactional tables is not supported in explicit transactions (use autocommit mode)");
            assertThatThrownBy(() -> newTransaction().execute(session, txSession -> {
                assertUpdate(txSession, "UPDATE " + testTable + " SET col = 2");
            }))
                    .hasMessageContaining("Merging into Hive transactional tables is not supported in explicit transactions (use autocommit mode)");
            assertThatThrownBy(() -> newTransaction().execute(session, txSession -> {
                assertUpdate(txSession, "DELETE FROM " + testTable + " WHERE col = 1");
            }))
                    .hasMessageContaining("Merging into Hive transactional tables is not supported in explicit transactions (use autocommit mode)");
        }
        finally {
            assertUpdate("DROP TABLE " + testTable);
        }
    }

    @Test
    void testAcidTableColumnNameConflict()
    {
        Session session = Session.builder(getQueryRunner().getDefaultSession())
                .setCatalogSessionProperty("hive", "insert_existing_partitions_behavior", "APPEND")
                .build();
        String tableName = "test_acid_col_conflict_" + randomNameSuffix();
        String hiveTableName = getHiveTestTableName(tableName);
        String testTable = getFullyQualifiedTestTableName(tableName);
        hiveFlociDataLake.runOnHive(
                "CREATE TABLE " + hiveTableName + " (`operation` INTEGER, `originalTransaction` INTEGER, `bucket` INTEGER, `rowId` INTEGER, `row` INTEGER, `currentTransaction` INTEGER, fcol INTEGER, partcol INTEGER) " +
                        "STORED AS ORC TBLPROPERTIES ('transactional'='true')");
        try {
            assertUpdate(session, "INSERT INTO " + testTable + " VALUES (1, 2, 3, 4, 5, 6, 7, 8)", 1);
            assertQuery("SELECT * FROM " + testTable, "VALUES (1, 2, 3, 4, 5, 6, 7, 8)");
        }
        finally {
            assertUpdate("DROP TABLE " + testTable);
        }
    }

    @Test
    void testLoadDataIntoFullAcidTable()
    {
        // Run sequentially, as concurrent LOAD DATA may lose Hadoop staging files
        testLoadDataIntoFullAcidTable(false, "delta_");
        testLoadDataIntoFullAcidTable(true, "base_");
    }

    private void testLoadDataIntoFullAcidTable(boolean overwrite, String directoryPrefix)
    {
        Session session = Session.builder(getQueryRunner().getDefaultSession())
                .setCatalogSessionProperty("hive", "insert_existing_partitions_behavior", "APPEND")
                .build();
        String stageTableName = "test_load_data_stage_" + randomNameSuffix();
        String hiveStageTable = getHiveTestTableName(stageTableName);
        String stageLocation = "s3a://%s/%s/%s".formatted(bucketName, HIVE_TEST_SCHEMA, stageTableName);
        String tableName = "test_load_data_acid_" + randomNameSuffix();
        String hiveTable = getHiveTestTableName(tableName);
        String testTable = getFullyQualifiedTestTableName(tableName);

        try (UncheckedCloser closer = UncheckedCloser.create()) {
            hiveFlociDataLake.runOnHive("CREATE EXTERNAL TABLE " + hiveStageTable + " (k int, v string) STORED AS ORC LOCATION '" + stageLocation + "'");
            closer.register(() -> hiveFlociDataLake.runOnHive("DROP TABLE " + hiveStageTable));
            hiveFlociDataLake.runOnHive("CREATE TABLE " + hiveTable + " (k int, v string) STORED AS ORC TBLPROPERTIES ('transactional'='true')");
            closer.register(() -> hiveFlociDataLake.runOnHive("DROP TABLE " + hiveTable));

            // LOAD DATA names the files 000000_0 and 000001_0
            hiveFlociDataLake.runOnHive("INSERT INTO " + hiveStageTable + " VALUES (3, 'three'), (4, 'four')");
            hiveFlociDataLake.runOnHive("INSERT INTO " + hiveStageTable + " VALUES (1, 'one'), (2, 'two'), (5, 'five')");
            hiveFlociDataLake.runOnHive("LOAD DATA INPATH '" + stageLocation + "' " + (overwrite ? "OVERWRITE " : "") + "INTO TABLE " + hiveTable);

            assertThat((String) computeScalar("SELECT DISTINCT \"$path\" FROM " + testTable + " WHERE k IN (1, 2, 5)")).matches(".*/" + directoryPrefix + "[^/]+/000001_0");
            assertThat((String) computeScalar("SELECT DISTINCT \"$path\" FROM " + testTable + " WHERE k IN (3, 4)")).matches(".*/" + directoryPrefix + "[^/]+/000000_0");
            assertQuery("SELECT k, v FROM " + testTable, "VALUES (1, 'one'), (2, 'two'), (3, 'three'), (4, 'four'), (5, 'five')");

            // Delete deltas written by Hive refer to synthetic row IDs of the original format file
            hiveFlociDataLake.runOnHive("DELETE FROM " + hiveTable + " WHERE k = 1");
            hiveFlociDataLake.runOnHive("UPDATE " + hiveTable + " SET v = 'updated' WHERE k = 2");
            assertQuery("SELECT k, v FROM " + testTable, "VALUES (2, 'updated'), (3, 'three'), (4, 'four'), (5, 'five')");

            // Delete rows from both files to verify the bucket of synthetic row IDs written by Trino
            assertUpdate(session, "DELETE FROM " + testTable + " WHERE k IN (3, 5)", 2);
            assertQuery("SELECT k, v FROM " + testTable, "VALUES (2, 'updated'), (4, 'four')");
            assertThat(hiveFlociDataLake.runOnHive("SELECT k, v, count(*) OVER () FROM " + hiveTable))
                    .containsPattern("[ |]+2[ |]+updated[ |]+2[ |]+")
                    .containsPattern("[ |]+4[ |]+four[ |]+2[ |]+");
        }
    }

    @Test
    void testLoadDataCopyFileIntoFullAcidTable()
    {
        String stageTableName = "test_load_data_copy_stage_" + randomNameSuffix();
        String hiveStageTable = getHiveTestTableName(stageTableName);
        String stageLocation = "s3a://%s/%s/%s".formatted(bucketName, HIVE_TEST_SCHEMA, stageTableName);
        String tableName = "test_load_data_copy_acid_" + randomNameSuffix();
        String hiveTable = getHiveTestTableName(tableName);
        String testTable = getFullyQualifiedTestTableName(tableName);

        try (UncheckedCloser closer = UncheckedCloser.create()) {
            hiveFlociDataLake.runOnHive("CREATE EXTERNAL TABLE " + hiveStageTable + " (k int) STORED AS ORC LOCATION '" + stageLocation + "'");
            closer.register(() -> hiveFlociDataLake.runOnHive("DROP TABLE " + hiveStageTable));
            hiveFlociDataLake.runOnHive("CREATE TABLE " + hiveTable + " (k int) STORED AS ORC TBLPROPERTIES ('transactional'='true')");
            closer.register(() -> hiveFlociDataLake.runOnHive("DROP TABLE " + hiveTable));

            hiveFlociDataLake.runOnHive("INSERT INTO " + hiveStageTable + " VALUES (3), (4)");
            hiveFlociDataLake.runOnHive("INSERT INTO " + hiveStageTable + " VALUES (1), (2)");
            hiveFlociDataLake.runOnHive("LOAD DATA INPATH '" + stageLocation + "' INTO TABLE " + hiveTable);

            // Move 000001_0 to bucket 0, so its synthetic row IDs start after the rows of 000000_0
            String key = hiveFlociDataLake.floci().listObjects(bucketName, HIVE_TEST_SCHEMA + "/" + tableName + "/").stream()
                    .filter(name -> name.endsWith("/000001_0"))
                    .findFirst()
                    .orElseThrow();
            hiveFlociDataLake.floci().copyObject(bucketName, key, bucketName, key.replace("/000001_0", "/000000_0_copy_1"));
            hiveFlociDataLake.floci().deleteObject(bucketName, key);

            assertThat((String) computeScalar("SELECT \"$path\" FROM " + testTable + " WHERE k = 1")).endsWith("/000000_0_copy_1");
            hiveFlociDataLake.runOnHive("DELETE FROM " + hiveTable + " WHERE k = 1");
            assertQuery("SELECT k FROM " + testTable, "VALUES 2, 3, 4");
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void testDeleteFromLoadDataFilesInPartition(boolean parallelWrites)
    {
        Session session = Session.builder(getQueryRunner().getDefaultSession())
                .setCatalogSessionProperty("hive", "insert_existing_partitions_behavior", "APPEND")
                .setCatalogSessionProperty("hive", "parallel_partitioned_bucketed_writes", Boolean.toString(parallelWrites))
                .build();
        String stageTableName = "test_load_data_partition_stage_" + randomNameSuffix();
        String hiveStageTable = getHiveTestTableName(stageTableName);
        String stageLocation = "s3a://%s/%s/%s".formatted(bucketName, HIVE_TEST_SCHEMA, stageTableName);
        String tableName = "test_load_data_partition_acid_" + randomNameSuffix();
        String hiveTable = getHiveTestTableName(tableName);
        String testTable = getFullyQualifiedTestTableName(tableName);

        try (UncheckedCloser closer = UncheckedCloser.create()) {
            hiveFlociDataLake.runOnHive("CREATE EXTERNAL TABLE " + hiveStageTable + " (k int) STORED AS ORC LOCATION '" + stageLocation + "'");
            closer.register(() -> hiveFlociDataLake.runOnHive("DROP TABLE " + hiveStageTable));
            hiveFlociDataLake.runOnHive("CREATE TABLE " + hiveTable + " (k int) PARTITIONED BY (p int) STORED AS ORC TBLPROPERTIES ('transactional'='true')");
            closer.register(() -> hiveFlociDataLake.runOnHive("DROP TABLE " + hiveTable));

            hiveFlociDataLake.runOnHive("INSERT INTO " + hiveStageTable + " VALUES (3), (4)");
            hiveFlociDataLake.runOnHive("INSERT INTO " + hiveStageTable + " VALUES (1), (2)");
            hiveFlociDataLake.runOnHive("LOAD DATA INPATH '" + stageLocation + "' INTO TABLE " + hiveTable + " PARTITION (p = 7)");

            assertQuery("SELECT k, regexp_extract(\"$path\", '[^/]+$') FROM " + testTable + " WHERE k IN (1, 3)", "VALUES (1, '000001_0'), (3, '000000_0')");
            assertUpdate(session, "DELETE FROM " + testTable + " WHERE k IN (1, 3)", 2);
            assertQuery("SELECT k FROM " + testTable, "VALUES 2, 4");
            assertThat(hiveFlociDataLake.runOnHive("SELECT k, count(*) OVER () FROM " + hiveTable))
                    .containsPattern("[ |]+2[ |]+2[ |]+")
                    .containsPattern("[ |]+4[ |]+2[ |]+");
        }
    }

    @Test
    public void testTableLocationTopOfTheBucket()
    {
        String topBucketName = "test-bucket-" + randomNameSuffix();
        hiveFlociDataLake.floci().createBucket(topBucketName);
        hiveFlociDataLake.floci().putObject(topBucketName, "We are\nawesome at\nmultiple slashes.".getBytes(UTF_8), "a_file");

        // without trailing slash
        assertQueryFails(
                """
                CREATE TABLE %s (a varchar) WITH (
                    format='TEXTFILE',
                    external_location='%s'
                )
                """.formatted(getFullyQualifiedTestTableName("test_table_top_of_bucket_" + randomNameSuffix()), "s3://" + topBucketName),
                "External location is not a valid file system URI: s3://" + topBucketName);

        // with trailing slash
        String location = "s3://%s/".formatted(topBucketName);
        String tableName = getFullyQualifiedTestTableName("test_table_top_of_bucket_%s".formatted(randomNameSuffix()));
        String create = "CREATE TABLE %s (a varchar) WITH (format='TEXTFILE', external_location='%s')".formatted(tableName, location);

        assertUpdate(create);
        try {
            // Verify location was not normalized along the way. Glue would not do that.
            assertThat(getDeclaredTableLocation(tableName))
                    .isEqualTo(location);

            assertThat(query("TABLE " + tableName))
                    .matches("VALUES VARCHAR 'We are', 'awesome at', 'multiple slashes.'");

            Session appendSession = Session.builder(getQueryRunner().getDefaultSession())
                    .setCatalogSessionProperty("hive", "insert_existing_partitions_behavior", "APPEND")
                    .build();
            assertUpdate(appendSession, "INSERT INTO " + tableName + " VALUES 'Aren''t we?'", 1);

            assertThat(query("TABLE " + tableName))
                    .matches("VALUES VARCHAR 'We are', 'awesome at', 'multiple slashes.', 'Aren''t we?'");
        }
        finally {
            assertUpdate("DROP TABLE " + tableName);
        }
    }

    private String getDeclaredTableLocation(String tableName)
    {
        Pattern locationPattern = Pattern.compile(".*external_location = '(.*?)'.*", Pattern.DOTALL);
        Object result = computeScalar("SHOW CREATE TABLE " + tableName);
        Matcher matcher = locationPattern.matcher((String) result);
        if (matcher.find()) {
            String location = matcher.group(1);
            verify(!matcher.find(), "Unexpected second match");
            return location;
        }
        throw new IllegalStateException("Location not found in: " + result);
    }

    @Test
    public void testPathContainsSpecialCharacter()
    {
        String tableShortName = "test_path_special_character" + randomNameSuffix();
        String tableName = getFullyQualifiedTestTableName(tableShortName);
        String location = "s3://%s/%s/".formatted(bucketName, tableShortName);
        assertUpdate(format(
                "CREATE TABLE %s (id bigint, part varchar) WITH (partitioned_by = ARRAY['part'], external_location='%s')",
                tableName,
                location));
        try {
            String values = "(1, 'with-hyphen')," +
                    "(2, 'with.dot')," +
                    "(3, 'with:colon')," +
                    "(4, 'with/slash')," +
                    "(5, 'with\\\\backslashes')," +
                    "(6, 'with\\backslash')," +
                    "(7, 'with=equal')," +
                    "(8, 'with?question')," +
                    "(9, 'with!exclamation')," +
                    "(10, 'with%percent')," +
                    "(11, 'with%%percents')," +
                    "(12, 'with space')";
            assertUpdate("INSERT INTO " + tableName + " VALUES " + values, 12);
            assertQuery("SELECT * FROM " + tableName, "VALUES " + values);
        }
        finally {
            assertUpdate("DROP TABLE " + tableName);
        }
    }

    @Test
    void testAcidOrcColumnEvolution()
    {
        Session session = Session.builder(getQueryRunner().getDefaultSession())
                .setCatalogSessionProperty("hive", "insert_existing_partitions_behavior", "APPEND")
                .build();
        String renameTableName = "test_acid_orc_rename_" + randomNameSuffix();
        String renameTable = getFullyQualifiedTestTableName(renameTableName);
        assertUpdate("CREATE TABLE " + renameTable + " (id bigint, old_name varchar, age integer, old_state varchar) WITH (format = 'ORC', transactional = true)");
        try {
            assertUpdate(session, "INSERT INTO " + renameTable + " VALUES (111, 'Katy', 57, 'CA'), (222, 'Joe', 72, 'WA')", 2);
            assertUpdate("ALTER TABLE " + renameTable + " RENAME COLUMN old_name TO new_name");
            assertQuery("SELECT age FROM " + renameTable + " WHERE new_name = 'Katy'", "VALUES 57");

            assertUpdate(session, "INSERT INTO " + renameTable + " VALUES (333, 'Joan', 23, 'OR')", 1);
            assertQuery("SELECT age FROM " + renameTable + " WHERE new_name != 'Joe'", "VALUES 57, 23");

            assertUpdate("ALTER TABLE " + renameTable + " RENAME COLUMN new_name TO newer_name");
            assertQuery("SELECT age FROM " + renameTable + " WHERE newer_name = 'Katy'", "VALUES 57");

            assertUpdate("ALTER TABLE " + renameTable + " RENAME COLUMN newer_name TO old_name");
            assertQuery("SELECT * FROM " + renameTable, "VALUES (111, 'Katy', 57, 'CA'), (222, 'Joe', 72, 'WA'), (333, 'Joan', 23, 'OR')");

            // Column swap via three renames
            assertUpdate("ALTER TABLE " + renameTable + " RENAME COLUMN old_name TO tmp_name");
            assertUpdate("ALTER TABLE " + renameTable + " RENAME COLUMN old_state TO old_name");
            assertUpdate("ALTER TABLE " + renameTable + " RENAME COLUMN tmp_name TO old_state");
            assertQuery("SELECT old_state, old_name FROM " + renameTable + " WHERE id = 111", "VALUES ('Katy', 'CA')");
        }
        finally {
            assertUpdate("DROP TABLE " + renameTable);
        }

        // Drop and add column of same type in ORC transactional table
        String dropAddTableName = "test_acid_orc_drop_add_" + randomNameSuffix();
        String dropAddTable = getFullyQualifiedTestTableName(dropAddTableName);
        assertUpdate("CREATE TABLE " + dropAddTable + " (id bigint, old_name varchar, age integer, old_state varchar) WITH (format = 'ORC', transactional = true)");
        try {
            assertUpdate(session, "INSERT INTO " + dropAddTable + " VALUES (111, 'Katy', 57, 'CA'), (222, 'Joe', 72, 'WA')", 2);
            assertUpdate("ALTER TABLE " + dropAddTable + " DROP COLUMN old_state");
            assertQuery("SELECT id, old_name, age FROM " + dropAddTable + " WHERE id = 111", "VALUES (111, 'Katy', 57)");
            assertUpdate(session, "INSERT INTO " + dropAddTable + " VALUES (333, 'Kelly', 45)", 1);
            assertUpdate("ALTER TABLE " + dropAddTable + " ADD COLUMN new_state varchar");
            assertQuery("SELECT id, new_state FROM " + dropAddTable + " WHERE id IN (111, 333)", "VALUES (111, 'CA'), (333, NULL)");
        }
        finally {
            assertUpdate("DROP TABLE " + dropAddTable);
        }

        // Hive-initiated type widening on an ACID ORC table
        String typeChangeTableName = "test_acid_orc_type_change_" + randomNameSuffix();
        String hiveTypeChangeTable = getHiveTestTableName(typeChangeTableName);
        String trinoTypeChangeTable = getFullyQualifiedTestTableName(typeChangeTableName);
        assertUpdate("CREATE TABLE " + trinoTypeChangeTable + " (id integer, name varchar, age tinyint) WITH (format = 'ORC', transactional = true)");
        try {
            assertUpdate(session, "INSERT INTO " + trinoTypeChangeTable + " VALUES (111, 'Katy', TINYINT '57'), (222, 'Joe', TINYINT '72')", 2);
            hiveFlociDataLake.runOnHive("ALTER TABLE " + hiveTypeChangeTable + " CHANGE COLUMN age age INT");
            assertUpdate("CALL system.flush_metadata_cache(schema_name => '" + HIVE_TEST_SCHEMA + "', table_name => '" + typeChangeTableName + "')");
            assertQuery("SELECT DISTINCT typeof(age) FROM " + trinoTypeChangeTable, "VALUES 'integer'");
            assertUpdate(session, "INSERT INTO " + trinoTypeChangeTable + " VALUES (333, 'Sam', 1000)", 1);
            assertThat(query("SELECT id, name, age FROM " + trinoTypeChangeTable))
                    .matches("VALUES (111, VARCHAR 'Katy', 57), (222, VARCHAR 'Joe', 72), (333, VARCHAR 'Sam', 1000)");
        }
        finally {
            assertUpdate("DROP TABLE " + trinoTypeChangeTable);
        }
    }

    @Test
    void testAcidTableAsDmlSource()
    {
        Session session = Session.builder(getQueryRunner().getDefaultSession())
                .setCatalogSessionProperty("hive", "insert_existing_partitions_behavior", "APPEND")
                .build();
        String sourceTableName = "test_acid_dml_source_" + randomNameSuffix();
        String targetTableName = "test_acid_dml_target_" + randomNameSuffix();
        String sourceTable = getFullyQualifiedTestTableName(sourceTableName);
        String targetTable = getFullyQualifiedTestTableName(targetTableName);
        String hiveTargetTable = getHiveTestTableName(targetTableName);

        assertUpdate("CREATE TABLE " + sourceTable + " (id integer, val integer, part varchar) WITH (format = 'ORC', transactional = true, partitioned_by = ARRAY['part'], bucketed_by = ARRAY['id'], bucket_count = 2)");
        hiveFlociDataLake.runOnHive(
                "CREATE TABLE " + hiveTargetTable + " (id int, val int) PARTITIONED BY (part string) " +
                        "CLUSTERED BY (id) INTO 3 BUCKETS STORED AS ORC TBLPROPERTIES ('transactional'='true')");
        try {
            assertUpdate(session, "INSERT INTO " + sourceTable + " VALUES (1, 100, 'p1'), (2, 200, 'p2'), (3, 300, 'p1')", 3);
            assertUpdate(session, "INSERT INTO " + targetTable + " VALUES (1, 10, 'p1'), (2, 20, 'p2'), (4, 40, 'p2')", 3);

            // UPDATE using an ACID table in both predicate and assignment subqueries
            assertUpdate(
                    session,
                    "UPDATE " + targetTable + " SET val = (SELECT max(s.val) FROM " + sourceTable + " s WHERE s.id = " + targetTable + ".id) " +
                            "WHERE id IN (SELECT s.id FROM " + sourceTable + " s WHERE s.part = 'p1')",
                    1);
            assertQuery("SELECT id, val, part FROM " + targetTable, "VALUES (1, 100, 'p1'), (2, 20, 'p2'), (4, 40, 'p2')");

            // MERGE from a partitioned, bucketed ACID source into an ACID target with a different bucket count
            assertUpdate(
                    session,
                    "MERGE INTO " + targetTable + " t USING " + sourceTable + " s ON t.id = s.id " +
                            "WHEN MATCHED AND s.id = 2 THEN UPDATE SET val = s.val " +
                            "WHEN NOT MATCHED THEN INSERT (id, val, part) VALUES (s.id, s.val, s.part)",
                    2);
            assertQuery("SELECT id, val, part FROM " + targetTable, "VALUES (1, 100, 'p1'), (2, 200, 'p2'), (3, 300, 'p1'), (4, 40, 'p2')");
        }
        finally {
            assertUpdate("DROP TABLE IF EXISTS " + sourceTable);
            assertUpdate("DROP TABLE IF EXISTS " + targetTable);
        }
    }

    @Test
    void testAcidDeleteWholePartitionRetainsPartition()
    {
        Session session = Session.builder(getQueryRunner().getDefaultSession())
                .setCatalogSessionProperty("hive", "insert_existing_partitions_behavior", "APPEND")
                .build();
        String tableName = "test_acid_delete_whole_part_" + randomNameSuffix();
        String testTable = getFullyQualifiedTestTableName(tableName);
        String hiveTable = getHiveTestTableName(tableName);

        assertUpdate("CREATE TABLE " + testTable + " (id integer, part varchar) WITH (format = 'ORC', transactional = true, partitioned_by = ARRAY['part'])");
        try {
            assertUpdate(session, "INSERT INTO " + testTable + " VALUES (1, 'p1'), (2, 'p1'), (3, 'p2')", 3);
            assertUpdate(session, "DELETE FROM " + testTable + " WHERE part = 'p1'", 2);

            assertQuery("SELECT id, part FROM " + testTable, "VALUES (3, 'p2')");
            // Metadata delete on an ACID table keeps the partition entry while Hive also sees 0 rows in p1
            assertQuery("SELECT part FROM " + getFullyQualifiedTestTableName("\"" + tableName + "$partitions\""), "VALUES 'p1', 'p2'");
            assertThat(hiveFlociDataLake.runOnHive("SELECT count(*) FROM " + hiveTable + " WHERE part = 'p1'"))
                    .containsPattern("[ |]+0[ |]+");
            assertThat(hiveFlociDataLake.runOnHive("SELECT count(*) FROM " + hiveTable))
                    .containsPattern("[ |]+1[ |]+");
        }
        finally {
            assertUpdate("DROP TABLE IF EXISTS " + testTable);
        }
    }

    @Test
    void testAcidDeleteAndUpdateInTableWithDigitPrefixedName()
    {
        Session session = Session.builder(getQueryRunner().getDefaultSession())
                .setCatalogSessionProperty("hive", "insert_existing_partitions_behavior", "APPEND")
                .build();
        // The table directory is named like a pre-ACID original file
        String testTable = getFullyQualifiedTestTableName("\"1_test_acid_digit_name_" + randomNameSuffix() + "\"");

        // CREATE TABLE AS writes original files and INSERT writes a delta
        assertUpdate("CREATE TABLE " + testTable + " WITH (format = 'ORC', transactional = true) AS SELECT * FROM (VALUES (1, 10), (2, 20), (5, 50)) t(id, val)", 3);
        try {
            assertUpdate(session, "INSERT INTO " + testTable + " VALUES (3, 30), (4, 40), (6, 60)", 3);
            assertUpdate(session, "DELETE FROM " + testTable + " WHERE id IN (2, 4)", 2);
            assertUpdate(session, "UPDATE " + testTable + " SET val = val + 1 WHERE id IN (1, 3)", 2);
            assertUpdate(session, "MERGE INTO " + testTable + " t USING (VALUES (5, 51), (6, 61)) s(id, val) ON t.id = s.id WHEN MATCHED THEN UPDATE SET val = s.val", 2);

            assertQuery("SELECT id, val FROM " + testTable, "VALUES (1, 11), (3, 31), (5, 51), (6, 61)");
        }
        finally {
            assertUpdate("DROP TABLE IF EXISTS " + testTable);
        }
    }

    @Test
    void testAcidTableWithHiddenLookingName()
    {
        Session session = Session.builder(getQueryRunner().getDefaultSession())
                .setCatalogSessionProperty("hive", "insert_existing_partitions_behavior", "APPEND")
                .build();
        String tableName = "_test_acid_hidden_name_" + randomNameSuffix();
        String testTable = getFullyQualifiedTestTableName(tableName);

        assertUpdate("CREATE TABLE " + testTable + " (id integer, val integer) WITH (format = 'ORC', transactional = true)");
        try {
            assertUpdate(session, "INSERT INTO " + testTable + " VALUES (1, 10), (2, 20), (3, 30)", 3);
            assertQuery("SELECT id, val FROM " + testTable, "VALUES (1, 10), (2, 20), (3, 30)");

            assertUpdate(session, "DELETE FROM " + testTable + " WHERE id = 2", 1);
            assertQuery("SELECT id, val FROM " + testTable, "VALUES (1, 10), (3, 30)");
        }
        finally {
            assertUpdate("DROP TABLE IF EXISTS " + testTable);
        }
    }

    @Test
    void testDeleteFromOriginalFilesInUnbucketedTable()
    {
        Session session = Session.builder(getQueryRunner().getDefaultSession())
                .setCatalogSessionProperty("hive", "insert_existing_partitions_behavior", "APPEND")
                .build();
        String tableName = "test_delete_original_files_" + randomNameSuffix();
        String hiveTable = getHiveTestTableName(tableName);
        String testTable = getFullyQualifiedTestTableName(tableName);

        hiveFlociDataLake.runOnHive("CREATE TABLE " + hiveTable + " (k int) STORED AS ORC TBLPROPERTIES ('transactional'='false')");
        try {
            // Hive fails to gather statistics of the non-transactional table
            hiveFlociDataLake.runOnHive("SET hive.stats.autogather=false; INSERT INTO " + hiveTable + " VALUES (3), (4)");
            hiveFlociDataLake.runOnHive("SET hive.stats.autogather=false; INSERT INTO " + hiveTable + " VALUES (1), (2)");
            // Move the second file to bucket 1, so both files have the same synthetic row IDs except for the bucket
            String key = hiveFlociDataLake.floci().listObjects(bucketName, HIVE_TEST_SCHEMA + "/" + tableName + "/").stream()
                    .filter(name -> name.endsWith("/000000_0_copy_1"))
                    .findFirst()
                    .orElseThrow();
            hiveFlociDataLake.floci().copyObject(bucketName, key, bucketName, key.replace("/000000_0_copy_1", "/000001_0"));
            hiveFlociDataLake.floci().deleteObject(bucketName, key);
            hiveFlociDataLake.runOnHive("ALTER TABLE " + hiveTable + " SET TBLPROPERTIES ('transactional'='true')");
            assertThat((String) computeScalar("SELECT \"$path\" FROM " + testTable + " WHERE k = 1")).endsWith("/000001_0");

            hiveFlociDataLake.runOnHive("DELETE FROM " + hiveTable + " WHERE k = 1");
            assertQuery("SELECT k FROM " + testTable, "VALUES 2, 3, 4");

            assertUpdate(session, "DELETE FROM " + testTable + " WHERE k = 2", 1);
            assertQuery("SELECT k FROM " + testTable, "VALUES 3, 4");
            assertThat(hiveFlociDataLake.runOnHive("SELECT k, count(*) OVER () FROM " + hiveTable))
                    .containsPattern("[ |]+3[ |]+2[ |]+")
                    .containsPattern("[ |]+4[ |]+2[ |]+");
        }
        finally {
            hiveFlociDataLake.runOnHive("DROP TABLE " + hiveTable);
        }
    }

    @Test
    void testSqlStandardAdminDdlAndOwnerPrivilegesOnRealHms()
    {
        Session adminRoleNone = sqlStandardSession("hive", new SelectedRole(NONE, Optional.empty()));
        Session adminRoleAll = sqlStandardSession("hive", new SelectedRole(ALL, Optional.empty()));
        Session adminRoleAdmin = sqlStandardSession("hive", new SelectedRole(ROLE, Optional.of("admin")));
        Session alice = sqlStandardSession("alice", new SelectedRole(ALL, Optional.empty()));
        Session bob = sqlStandardSession("bob", new SelectedRole(ALL, Optional.empty()));

        String adminSchema = "sql_std_admin_schema_" + randomNameSuffix();
        String aliceSchema = "sql_std_alice_schema_" + randomNameSuffix();
        String aliceTable = "alice_table_" + randomNameSuffix();
        String renamedTable = "renamed_table_" + randomNameSuffix();
        String aliceView = "alice_view_" + randomNameSuffix();

        try {
            // CREATE SCHEMA requires SET ROLE admin (denied under NONE and ALL)
            assertQueryFails(adminRoleNone, "CREATE SCHEMA " + SQL_STANDARD_CATALOG + "." + adminSchema, "Access Denied: Cannot create schema.*");
            assertQueryFails(adminRoleAll, "CREATE SCHEMA " + SQL_STANDARD_CATALOG + "." + adminSchema, "Access Denied: Cannot create schema.*");
            assertUpdate(adminRoleAdmin, "CREATE SCHEMA " + SQL_STANDARD_CATALOG + "." + adminSchema + " WITH (location = 's3a://" + bucketName + "/" + adminSchema + "')");

            // Admin can drop/alter/rename another user's table ONLY under SET ROLE admin
            assertUpdate(adminRoleAdmin, "CREATE SCHEMA " + SQL_STANDARD_CATALOG + "." + aliceSchema + " AUTHORIZATION USER alice WITH (location = 's3a://" + bucketName + "/" + aliceSchema + "')");
            assertUpdate(alice, "CREATE TABLE " + SQL_STANDARD_CATALOG + "." + aliceSchema + "." + aliceTable + " (a integer)");
            assertUpdate(alice, "CREATE VIEW " + SQL_STANDARD_CATALOG + "." + aliceSchema + "." + aliceView + " AS SELECT a FROM " + SQL_STANDARD_CATALOG + "." + aliceSchema + "." + aliceTable);

            // Owner has SELECT/INSERT/UPDATE/DELETE and revoking SELECT leaves remaining owner privileges
            assertQuery(
                    alice,
                    "SELECT privilege_type FROM " + SQL_STANDARD_CATALOG + ".information_schema.table_privileges WHERE table_schema = '" + aliceSchema + "' AND table_name = '" + aliceTable + "' AND grantee = 'alice'",
                    "VALUES 'SELECT', 'INSERT', 'UPDATE', 'DELETE'");
            assertUpdate(alice, "REVOKE SELECT ON " + SQL_STANDARD_CATALOG + "." + aliceSchema + "." + aliceTable + " FROM USER alice");
            assertQuery(
                    alice,
                    "SELECT privilege_type FROM " + SQL_STANDARD_CATALOG + ".information_schema.table_privileges WHERE table_schema = '" + aliceSchema + "' AND table_name = '" + aliceTable + "' AND grantee = 'alice'",
                    "VALUES 'INSERT', 'UPDATE', 'DELETE'");
            assertUpdate(alice, "GRANT SELECT ON " + SQL_STANDARD_CATALOG + "." + aliceSchema + "." + aliceTable + " TO USER alice");

            // SET AUTHORIZATION on table and view via real HMS (verify ownership transfer before restoring)
            assertQueryFails(bob, "ALTER TABLE " + SQL_STANDARD_CATALOG + "." + aliceSchema + "." + aliceTable + " SET AUTHORIZATION USER bob", "Access Denied:.*");
            assertUpdate(adminRoleAdmin, "ALTER TABLE " + SQL_STANDARD_CATALOG + "." + aliceSchema + "." + aliceTable + " SET AUTHORIZATION USER bob");
            assertUpdate(adminRoleAdmin, "ALTER VIEW " + SQL_STANDARD_CATALOG + "." + aliceSchema + "." + aliceView + " SET AUTHORIZATION USER bob");

            assertUpdate(bob, "ALTER TABLE " + SQL_STANDARD_CATALOG + "." + aliceSchema + "." + aliceTable + " ADD COLUMN bob_col integer");
            assertUpdate(bob, "ALTER TABLE " + SQL_STANDARD_CATALOG + "." + aliceSchema + "." + aliceTable + " DROP COLUMN bob_col");
            assertQueryFails(alice, "ALTER TABLE " + SQL_STANDARD_CATALOG + "." + aliceSchema + "." + aliceTable + " ADD COLUMN alice_col integer", "Access Denied:.*");
            assertQueryFails(alice, "DROP VIEW " + SQL_STANDARD_CATALOG + "." + aliceSchema + "." + aliceView, "Access Denied:.*");

            assertUpdate(adminRoleAdmin, "ALTER TABLE " + SQL_STANDARD_CATALOG + "." + aliceSchema + "." + aliceTable + " SET AUTHORIZATION USER alice");
            assertUpdate(adminRoleAdmin, "ALTER VIEW " + SQL_STANDARD_CATALOG + "." + aliceSchema + "." + aliceView + " SET AUTHORIZATION USER alice");
            assertQueryFails(bob, "ALTER TABLE " + SQL_STANDARD_CATALOG + "." + aliceSchema + "." + aliceTable + " ADD COLUMN bob_col2 integer", "Access Denied:.*");

            // Admin DDL sequence: ADD COLUMN, RENAME COLUMN, RENAME TABLE, DROP TABLE, DROP SCHEMA require SET ROLE admin
            assertQueryFails(adminRoleNone, "ALTER TABLE " + SQL_STANDARD_CATALOG + "." + aliceSchema + "." + aliceTable + " ADD COLUMN b integer", "Access Denied:.*");
            assertQueryFails(adminRoleAll, "ALTER TABLE " + SQL_STANDARD_CATALOG + "." + aliceSchema + "." + aliceTable + " ADD COLUMN b integer", "Access Denied:.*");
            assertUpdate(adminRoleAdmin, "ALTER TABLE " + SQL_STANDARD_CATALOG + "." + aliceSchema + "." + aliceTable + " ADD COLUMN b integer");

            assertQueryFails(adminRoleNone, "ALTER TABLE " + SQL_STANDARD_CATALOG + "." + aliceSchema + "." + aliceTable + " RENAME COLUMN b TO c", "Access Denied:.*");
            assertQueryFails(adminRoleAll, "ALTER TABLE " + SQL_STANDARD_CATALOG + "." + aliceSchema + "." + aliceTable + " RENAME COLUMN b TO c", "Access Denied:.*");
            assertUpdate(adminRoleAdmin, "ALTER TABLE " + SQL_STANDARD_CATALOG + "." + aliceSchema + "." + aliceTable + " RENAME COLUMN b TO c");

            assertQueryFails(adminRoleNone, "ALTER TABLE " + SQL_STANDARD_CATALOG + "." + aliceSchema + "." + aliceTable + " RENAME TO " + SQL_STANDARD_CATALOG + "." + aliceSchema + "." + renamedTable, "Access Denied:.*");
            assertQueryFails(adminRoleAll, "ALTER TABLE " + SQL_STANDARD_CATALOG + "." + aliceSchema + "." + aliceTable + " RENAME TO " + SQL_STANDARD_CATALOG + "." + aliceSchema + "." + renamedTable, "Access Denied:.*");
            assertUpdate(adminRoleAdmin, "ALTER TABLE " + SQL_STANDARD_CATALOG + "." + aliceSchema + "." + aliceTable + " RENAME TO " + SQL_STANDARD_CATALOG + "." + aliceSchema + "." + renamedTable);

            assertUpdate(adminRoleAdmin, "DROP VIEW " + SQL_STANDARD_CATALOG + "." + aliceSchema + "." + aliceView);
            assertQueryFails(adminRoleNone, "DROP TABLE " + SQL_STANDARD_CATALOG + "." + aliceSchema + "." + renamedTable, "Access Denied:.*");
            assertQueryFails(adminRoleAll, "DROP TABLE " + SQL_STANDARD_CATALOG + "." + aliceSchema + "." + renamedTable, "Access Denied:.*");
            assertUpdate(adminRoleAdmin, "DROP TABLE " + SQL_STANDARD_CATALOG + "." + aliceSchema + "." + renamedTable);

            // DROP SCHEMA on another user's schema requires SET ROLE admin
            assertQueryFails(adminRoleNone, "DROP SCHEMA " + SQL_STANDARD_CATALOG + "." + aliceSchema, "Access Denied:.*");
            assertQueryFails(adminRoleAll, "DROP SCHEMA " + SQL_STANDARD_CATALOG + "." + aliceSchema, "Access Denied:.*");
            assertUpdate(adminRoleAdmin, "DROP SCHEMA " + SQL_STANDARD_CATALOG + "." + aliceSchema);
            assertUpdate(adminRoleAdmin, "DROP SCHEMA " + SQL_STANDARD_CATALOG + "." + adminSchema);
        }
        finally {
            assertUpdate(adminRoleAdmin, "DROP VIEW IF EXISTS " + SQL_STANDARD_CATALOG + "." + aliceSchema + "." + aliceView);
            assertUpdate(adminRoleAdmin, "DROP TABLE IF EXISTS " + SQL_STANDARD_CATALOG + "." + aliceSchema + "." + aliceTable);
            assertUpdate(adminRoleAdmin, "DROP TABLE IF EXISTS " + SQL_STANDARD_CATALOG + "." + aliceSchema + "." + renamedTable);
            assertUpdate(adminRoleAdmin, "DROP SCHEMA IF EXISTS " + SQL_STANDARD_CATALOG + "." + aliceSchema);
            assertUpdate(adminRoleAdmin, "DROP SCHEMA IF EXISTS " + SQL_STANDARD_CATALOG + "." + adminSchema);
        }
    }

    @Test
    void testFlushMetadataCacheWithImpersonation()
            throws Exception
    {
        try (QueryRunner impersonationQueryRunner = S3HiveQueryRunner.builder(hiveFlociDataLake)
                .setMetastoreImpersonationEnabled(true)
                .setHiveProperties(ImmutableMap.<String, String>builder()
                        .put("hive.security", "allow-all")
                        .put("hive.metastore-cache-ttl", "1d")
                        .put("hive.user-metastore-cache-ttl", "1d")
                        .buildOrThrow())
                .build()) {
            Session defaultSession = impersonationQueryRunner.getDefaultSession();
            Session alice = Session.builder(defaultSession).setIdentity(Identity.ofUser("alice")).build();
            String tableName = "test_partition_" + randomNameSuffix();
            impersonationQueryRunner.execute(defaultSession, "CREATE TABLE " + tableName + " (id int, part int) WITH (partitioned_by = ARRAY['part'])");
            try {
                impersonationQueryRunner.execute(defaultSession, "INSERT INTO " + tableName + " VALUES (1, 10)");
                assertThat(impersonationQueryRunner.execute(alice, "SELECT count(1) FROM \"" + tableName + "$partitions\"").getOnlyValue())
                        .isEqualTo(1L);

                impersonationQueryRunner.execute(defaultSession, "INSERT INTO " + tableName + " VALUES (2, 20)");
                assertThat(impersonationQueryRunner.execute(alice, "SELECT count(1) FROM \"" + tableName + "$partitions\"").getOnlyValue())
                        .isEqualTo(1L);

                impersonationQueryRunner.execute(alice, "CALL system.flush_metadata_cache(schema_name => CURRENT_SCHEMA, table_name => '" + tableName + "')");
                assertThat(impersonationQueryRunner.execute(alice, "SELECT count(1) FROM \"" + tableName + "$partitions\"").getOnlyValue())
                        .isEqualTo(2L);
            }
            finally {
                impersonationQueryRunner.execute(defaultSession, "DROP TABLE IF EXISTS " + tableName);
            }
        }
    }

    @Test
    void testAnalyzeCorruptColumnStatisticsOnEmptyTable()
    {
        String tableName = "test_analyze_corrupt_column_statistics_" + randomNameSuffix();
        String fullTableName = getFullyQualifiedTestTableName(tableName);

        // Concurrent ANALYZE statements generate duplicated rows in Thrift metastore's TAB_COL_STATS table when column statistics is empty
        prepareBrokenColumnStatisticsTable(tableName, fullTableName);

        try {
            // SHOW STATS should succeed even when the column statistics is broken
            assertQuerySucceeds("SHOW STATS FOR " + fullTableName);

            // ANALYZE and drop_stats are unsupported for tables having broken column statistics
            assertThat(query("ANALYZE " + fullTableName))
                    .failure()
                    .hasMessage("Unexpected 2 statistics for 1 columns")
                    .hasStackTraceContaining("ThriftHiveMetastore.setTableColumnStatistics");

            assertThat(query("CALL hive.system.drop_stats('" + HIVE_TEST_SCHEMA + "', '" + tableName + "')"))
                    .failure().hasMessageContaining("The query returned more than one instance BUT either unique is set to true or only aggregates are to be returned, so should have returned one result maximum");
        }
        finally {
            assertUpdate("DROP TABLE IF EXISTS " + fullTableName);
        }
    }

    private void prepareBrokenColumnStatisticsTable(String tableName, String fullTableName)
    {
        assertUpdate("CREATE TABLE " + fullTableName + " AS SELECT 1 col", 1);

        // Insert duplicated row to simulate broken column statistics status https://github.com/trinodb/trino/issues/13787
        assertThat(onMetastore("SELECT COUNT(1) FROM TAB_COL_STATS WHERE db_name = '" + HIVE_TEST_SCHEMA + "' AND table_name = '" + tableName + "'")).isEqualTo("1");
        onMetastore(
                """
                INSERT INTO TAB_COL_STATS
                SELECT
                  -cs_id - 1,
                  cat_name,
                  db_name,
                  table_name,
                  column_name,
                  column_type,
                  tbl_id,
                  long_low_value,
                  long_high_value,
                  double_high_value,
                  double_low_value,
                  big_decimal_low_value,
                  big_decimal_high_value,
                  num_nulls,
                  num_distincts,
                  bit_vector,
                  avg_col_len,
                  max_col_len,
                  num_trues,
                  num_falses,
                  last_analyzed
                FROM TAB_COL_STATS
                WHERE db_name = '%s' AND table_name = '%s'
                """.formatted(HIVE_TEST_SCHEMA, tableName));
        assertThat(onMetastore("SELECT COUNT(1) FROM TAB_COL_STATS WHERE db_name = '" + HIVE_TEST_SCHEMA + "' AND table_name = '" + tableName + "'")).isEqualTo("2");
        assertUpdate("CALL hive.system.flush_metadata_cache(schema_name => '" + HIVE_TEST_SCHEMA + "', table_name => '" + tableName + "')");
    }

    @Test
    void testAnalyzeCorruptPartitionStatisticsOnEmptyTable()
    {
        String tableName = "test_analyze_corrupt_partition_statistics_" + randomNameSuffix();
        String fullTableName = getFullyQualifiedTestTableName(tableName);

        // Concurrent ANALYZE statements generate duplicated rows in Thrift metastore's PART_COL_STATS table when partition statistics is empty
        prepareBrokenPartitionStatisticsTable(tableName, fullTableName);

        try {
            // SHOW STATS should succeed even when the partition statistics is broken
            assertQuerySucceeds("SHOW STATS FOR " + fullTableName);

            // ANALYZE succeeds for a partitioned table with corrupt stats unlike a non-partitioned table with corrupt stats
            assertUpdate("ANALYZE " + fullTableName, 1);
            assertThat(query("CALL hive.system.drop_stats('" + HIVE_TEST_SCHEMA + "', '" + tableName + "')"))
                    .failure().hasMessageContaining("The query returned more than one instance BUT either unique is set to true or only aggregates are to be returned, so should have returned one result maximum");
        }
        finally {
            assertUpdate("DROP TABLE IF EXISTS " + fullTableName);
        }
    }

    private void prepareBrokenPartitionStatisticsTable(String tableName, String fullTableName)
    {
        assertUpdate("CREATE TABLE " + fullTableName + " WITH(partitioned_by = ARRAY['part']) AS SELECT 1 col, 'test_partition' part", 1);

        // Insert duplicated row to simulate broken partition statistics status https://github.com/trinodb/trino/issues/13787
        assertThat(onMetastore("SELECT COUNT(1) FROM PART_COL_STATS WHERE db_name = '" + HIVE_TEST_SCHEMA + "' AND table_name = '" + tableName + "'")).isEqualTo("1");
        onMetastore(
                """
                INSERT INTO PART_COL_STATS
                SELECT
                  -cs_id - 1,
                  cat_name,
                  db_name,
                  table_name,
                  partition_name,
                  column_name,
                  column_type,
                  part_id,
                  long_low_value,
                  long_high_value,
                  double_high_value,
                  double_low_value,
                  big_decimal_low_value,
                  big_decimal_high_value,
                  num_nulls,
                  num_distincts,
                  bit_vector,
                  avg_col_len,
                  max_col_len,
                  num_trues,
                  num_falses,
                  last_analyzed
                FROM PART_COL_STATS
                WHERE db_name = '%s' AND table_name = '%s'
                """.formatted(HIVE_TEST_SCHEMA, tableName));
        assertThat(onMetastore("SELECT COUNT(1) FROM PART_COL_STATS WHERE db_name = '" + HIVE_TEST_SCHEMA + "' AND table_name = '" + tableName + "'")).isEqualTo("2");
        assertUpdate("CALL hive.system.flush_metadata_cache(schema_name => '" + HIVE_TEST_SCHEMA + "', table_name => '" + tableName + "')");
    }

    private String onMetastore(@Language("SQL") String sql)
    {
        return hiveFlociDataLake.getHiveHadoop().runOnMetastore(sql);
    }

    private Session sqlStandardSession(String user, SelectedRole role)
    {
        return Session.builder(getQueryRunner().getDefaultSession())
                .setIdentity(Identity.forUser(user)
                        .withConnectorRoles(Map.of(SQL_STANDARD_CATALOG, role))
                        .build())
                .build();
    }
}
