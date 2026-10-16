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
package io.trino.tests.product.iceberg;

import com.google.common.collect.ImmutableList;
import io.airlift.concurrent.MoreFutures;
import io.trino.testing.containers.Floci;
import io.trino.testing.containers.HdfsClient;
import io.trino.testing.containers.environment.ProductTest;
import io.trino.testing.containers.environment.RequiresEnvironment;
import io.trino.testing.containers.environment.Row;
import io.trino.testing.services.junit.Flaky;
import io.trino.tests.product.TestGroup;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.MethodSource;
import software.amazon.awssdk.auth.credentials.AwsBasicCredentials;
import software.amazon.awssdk.auth.credentials.StaticCredentialsProvider;
import software.amazon.awssdk.regions.Region;
import software.amazon.awssdk.services.kms.KmsClient;

import java.math.BigDecimal;
import java.net.URI;
import java.sql.Date;
import java.sql.SQLException;
import java.sql.Timestamp;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.Callable;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.stream.Stream;

import static com.google.common.collect.ImmutableList.toImmutableList;
import static io.trino.testing.TestingNames.randomNameSuffix;
import static io.trino.testing.containers.environment.QueryResultAssert.assertThat;
import static io.trino.testing.containers.environment.Row.row;
import static io.trino.tests.product.iceberg.SparkIcebergRestEnvironment.REST_CATALOG_SELF_SUPPRESSION_ISSUE;
import static io.trino.tests.product.iceberg.SparkIcebergRestEnvironment.REST_CATALOG_SELF_SUPPRESSION_MATCH;
import static java.lang.String.format;
import static java.util.Locale.ENGLISH;
import static java.util.concurrent.TimeUnit.SECONDS;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.junit.jupiter.params.provider.Arguments.arguments;

@ProductTest
@RequiresEnvironment(SparkIcebergEnvironment.class)
@TestGroup.Iceberg
class TestIcebergSparkCompatibility
{
    private static final String SPARK_CATALOG = "iceberg_test";
    private static final String TRINO_CATALOG = "iceberg";
    private static final String TEST_SCHEMA_NAME = "default";

    @TestGroup.IcebergRest
    @TestGroup.IcebergJdbc
    @TestGroup.IcebergNessie
    @ParameterizedTest
    @EnumSource(value = StorageFormat.class, names = {"PARQUET", "ORC", "AVRO"})
    @Flaky(issue = REST_CATALOG_SELF_SUPPRESSION_ISSUE, match = REST_CATALOG_SELF_SUPPRESSION_MATCH)
    void testTrinoReadingSparkData(StorageFormat storageFormat, SparkIcebergEnvironment env)
    {
        String baseTableName = toLowerCase("test_trino_reading_primitive_types_" + storageFormat + "_" + randomNameSuffix());
        String trinoTableName = trinoTableName(baseTableName);
        String sparkTableName = sparkTableName(baseTableName);

        env.executeSparkUpdate(format(
                "CREATE TABLE %s (" +
                        "  _string STRING" +
                        ", _bigint BIGINT" +
                        ", _integer INTEGER" +
                        ", _real REAL" +
                        ", _double DOUBLE" +
                        ", _short_decimal decimal(8,2)" +
                        ", _long_decimal decimal(38,19)" +
                        ", _boolean BOOLEAN" +
                        ", _timestamp TIMESTAMP" +
                        ", _date DATE" +
                        ", _binary BINARY" +
                        ") USING ICEBERG " +
                        "TBLPROPERTIES ('write.format.default'='%s', 'format-version' = 2)",
                sparkTableName,
                storageFormat));

        try {
            assertThat(env.executeTrino(format("SELECT * FROM %s", trinoTableName))).hasNoRows();

            env.executeSparkUpdate(format(
                    "INSERT INTO %s VALUES (" +
                            "'a_string'" +
                            ", 1000000000000000" +
                            ", 1000000000" +
                            ", 10000000.123" +
                            ", 100000000000.123" +
                            ", CAST('123456.78' AS decimal(8,2))" +
                            ", CAST('1234567890123456789.0123456789012345678' AS decimal(38,19))" +
                            ", true" +
                            ", TIMESTAMP '2020-06-28 14:16:00.456'" +
                            ", DATE '1950-06-28'" +
                            ", X'000102f0feff'" +
                            ")",
                    sparkTableName));

            Row expectedRow = row(
                    "a_string",
                    1000000000000000L,
                    1000000000,
                    10000000.123f,
                    100000000000.123,
                    new BigDecimal("123456.78"),
                    new BigDecimal("1234567890123456789.0123456789012345678"),
                    true,
                    Timestamp.valueOf("2020-06-28 14:16:00.456"),
                    Date.valueOf("1950-06-28"),
                    new byte[] {00, 01, 02, -16, -2, -1});

            assertThat(env.executeSpark(
                    "SELECT _string, _bigint, _integer, _real, _double, _short_decimal, _long_decimal, _boolean, _timestamp, _date, _binary FROM " + sparkTableName))
                    .containsOnly(expectedRow);
            assertThat(env.executeTrino(
                    "SELECT _string, _bigint, _integer, _real, _double, _short_decimal, _long_decimal, _boolean, CAST(_timestamp AS TIMESTAMP), _date, _binary FROM " + trinoTableName))
                    .containsOnly(expectedRow);
        }
        finally {
            env.executeSparkUpdate("DROP TABLE IF EXISTS " + sparkTableName);
        }
    }

    @TestGroup.IcebergRest
    @TestGroup.IcebergJdbc
    @TestGroup.IcebergNessie
    @ParameterizedTest
    @EnumSource(value = StorageFormat.class, names = {"PARQUET", "ORC", "AVRO"})
    @Flaky(issue = REST_CATALOG_SELF_SUPPRESSION_ISSUE, match = REST_CATALOG_SELF_SUPPRESSION_MATCH)
    void testSparkReadingTrinoData(StorageFormat storageFormat, SparkIcebergEnvironment env)
    {
        String baseTableName = toLowerCase("test_spark_reading_primitive_types_" + storageFormat + "_" + randomNameSuffix());
        String trinoTableName = trinoTableName(baseTableName);
        String sparkTableName = sparkTableName(baseTableName);

        try {
            env.executeTrinoUpdate(
                    """
                    CREATE TABLE %s (
                      _string VARCHAR
                    , _bigint BIGINT
                    , _integer INTEGER
                    , _real REAL
                    , _double DOUBLE
                    , _short_decimal decimal(8,2)
                    , _long_decimal decimal(38,19)
                    , _boolean BOOLEAN
                    , _timestamp TIMESTAMP
                    , _timestamptz timestamp(6) with time zone
                    , _date DATE
                    , _binary VARBINARY
                    , _uuid UUID
                    ) WITH (format = '%s')""".formatted(trinoTableName, storageFormat));

            env.executeTrinoUpdate(
                    """
                    INSERT INTO %s SELECT
                      VARCHAR 'a_string'
                    , 1000000000000000
                    , 1000000000
                    , REAL '10000000.123'
                    , DOUBLE '100000000000.123'
                    , DECIMAL '123456.78'
                    , DECIMAL '1234567890123456789.0123456789012345678'
                    , true
                    , TIMESTAMP '2020-06-28 14:16:00.123456'
                    , TIMESTAMP '2021-08-03 08:32:21.123456 Europe/Warsaw'
                    , DATE '1950-06-28'
                    , X'000102f0feff'
                    , UUID '406caec7-68b9-4778-81b2-a12ece70c8b1'
                    """.formatted(trinoTableName));

            Row expectedRow = row(
                    "a_string",
                    1000000000000000L,
                    1000000000,
                    10000000.123f,
                    100000000000.123,
                    new BigDecimal("123456.78"),
                    new BigDecimal("1234567890123456789.0123456789012345678"),
                    true,
                    "2020-06-28 14:16:00.123456",
                    "2021-08-03 06:32:21.123456 UTC",
                    "1950-06-28",
                    new byte[] {0, 1, 2, -16, -2, -1},
                    "406caec7-68b9-4778-81b2-a12ece70c8b1");

            assertThat(env.executeTrino(
                    "SELECT _string, _bigint, _integer, _real, _double, _short_decimal, _long_decimal, _boolean, CAST(_timestamp AS varchar), CAST(_timestamptz AS varchar), CAST(_date AS varchar), _binary, _uuid FROM " + trinoTableName))
                    .containsOnly(expectedRow);
            assertThat(env.executeSpark(
                    "SELECT _string, _bigint, _integer, _real, _double, _short_decimal, _long_decimal, _boolean, CAST(_timestamp AS string), CAST(_timestamptz AS string) || ' UTC', CAST(_date AS string), _binary, _uuid FROM " + sparkTableName))
                    .containsOnly(expectedRow);
        }
        finally {
            env.executeTrinoUpdate("DROP TABLE IF EXISTS " + trinoTableName);
        }
    }

    @ParameterizedTest
    @EnumSource(StorageFormat.class)
    void testSparkReadsTrinoUnknownType(StorageFormat storageFormat, SparkIcebergEnvironment env)
    {
        String tableName = toLowerCase("test_spark_reads_trino_unknown_type_%s_%s".formatted(storageFormat.name(), randomNameSuffix()));
        String sparkTableName = sparkTableName(tableName);
        String trinoTableName = trinoTableName(tableName);

        try {
            env.executeTrinoUpdate("CREATE TABLE " + trinoTableName + "(x INT, y UNKNOWN, z ROW(a INT, b UNKNOWN)) WITH (format_version = 3, format = '" + storageFormat.name() + "')");
            env.executeTrinoUpdate("INSERT INTO " + trinoTableName + " VALUES (1, NULL, ROW(10, NULL)), (2, NULL, NULL)");

            // Hive JDBC does not support Spark's NULL result type, so project null checks instead.
            assertThat(env.executeSpark("SELECT x, y IS NULL, z.a, z.b IS NULL, z IS NULL FROM " + sparkTableName))
                    .containsOnly(row(1, true, 10, true, false), row(2, true, null, true, true));
            assertThat(env.executeSpark("SELECT x FROM " + sparkTableName + " WHERE y IS NULL"))
                    .containsOnly(row(1), row(2));
        }
        finally {
            env.executeTrinoUpdate("DROP TABLE IF EXISTS " + trinoTableName);
        }
    }

    @TestGroup.IcebergRest
    @TestGroup.IcebergJdbc
    @TestGroup.IcebergNessie
    @Test
    @Flaky(issue = REST_CATALOG_SELF_SUPPRESSION_ISSUE, match = REST_CATALOG_SELF_SUPPRESSION_MATCH)
    void testTrinoWritingDataAfterSpark(SparkIcebergEnvironment env)
    {
        String baseTableName = "test_trino_write_after_spark_" + randomNameSuffix();
        String sparkTableName = sparkTableName(baseTableName);
        String trinoTableName = trinoTableName(baseTableName);

        env.executeSparkUpdate("CREATE TABLE " + sparkTableName + " (a INT) USING ICEBERG");
        try {
            env.executeSparkUpdate("INSERT INTO " + sparkTableName + " VALUES 1");
            env.executeTrinoUpdate("INSERT INTO " + trinoTableName + " VALUES 2");

            List<Row> expected = ImmutableList.of(row(1), row(2));
            assertThat(env.executeTrino("SELECT * FROM " + trinoTableName)).containsOnly(expected);
            assertThat(env.executeSpark("SELECT * FROM " + sparkTableName)).containsOnly(expected);
        }
        finally {
            env.executeSparkUpdate("DROP TABLE IF EXISTS " + sparkTableName);
        }
    }

    @TestGroup.IcebergRest
    @TestGroup.IcebergJdbc
    @TestGroup.IcebergNessie
    @Test
    @Flaky(issue = REST_CATALOG_SELF_SUPPRESSION_ISSUE, match = REST_CATALOG_SELF_SUPPRESSION_MATCH)
    void testSparkCreatesTrinoDrops(SparkIcebergEnvironment env)
    {
        String baseTableName = "test_spark_creates_trino_drops_" + randomNameSuffix();
        env.executeSparkUpdate(format("CREATE TABLE %s (_string STRING, _bigint BIGINT) USING ICEBERG TBLPROPERTIES('format-version' = 2)", sparkTableName(baseTableName)));
        env.executeTrinoUpdate("DROP TABLE " + trinoTableName(baseTableName));
    }

    @TestGroup.IcebergRest
    @TestGroup.IcebergJdbc
    @TestGroup.IcebergNessie
    @Test
    @Flaky(issue = REST_CATALOG_SELF_SUPPRESSION_ISSUE, match = REST_CATALOG_SELF_SUPPRESSION_MATCH)
    void testTrinoCreatesSparkDrops(SparkIcebergEnvironment env)
    {
        String baseTableName = "test_trino_creates_spark_drops_" + randomNameSuffix();
        env.executeTrinoUpdate(format("CREATE TABLE %s (_string VARCHAR, _bigint BIGINT)", trinoTableName(baseTableName)));
        env.executeSparkUpdate("DROP TABLE " + sparkTableName(baseTableName));
    }

    @Test
    void testSparkReadsTrinoPartitionedTable(SparkIcebergEnvironment env)
    {
        String baseTableName = "test_spark_reads_trino_partitioned_table_" + randomNameSuffix();
        String trinoTableName = trinoTableName(baseTableName);
        String sparkTableName = sparkTableName(baseTableName);

        env.executeTrinoUpdate(format("CREATE TABLE %s (_string VARCHAR, _varbinary VARBINARY, _bigint BIGINT) WITH (partitioning = ARRAY['_string', '_varbinary'], format = 'PARQUET')", trinoTableName));
        try {
            env.executeTrinoUpdate(format("INSERT INTO %s VALUES ('a', X'0ff102f0feff', 1001), ('b', X'0ff102f0fefe', 1002), ('c', X'0ff102fdfeff', 1003), ('with space/and:colon', X'0ff102fdfefd', 1004)", trinoTableName));

            Row row1 = row("b", new byte[] {15, -15, 2, -16, -2, -2}, 1002);
            assertThat(env.executeTrino(format("SELECT * FROM %s WHERE _string = 'b'", trinoTableName))).containsOnly(row1);
            assertThat(env.executeSpark(format("SELECT * FROM %s WHERE _string = 'b'", sparkTableName))).containsOnly(row1);

            Row row2 = row("a", new byte[] {15, -15, 2, -16, -2, -1}, 1001);
            assertThat(env.executeTrino(format("SELECT * FROM %s WHERE _varbinary = X'0ff102f0feff'", trinoTableName))).containsOnly(row2);
            assertThat(env.executeSpark(format("SELECT * FROM %s WHERE _varbinary = X'0ff102f0feff'", sparkTableName))).containsOnly(row2);

            Row specialCharRow = row("with space/and:colon", new byte[] {15, -15, 2, -3, -2, -3}, 1004);
            assertThat(env.executeTrino(format("SELECT * FROM %s WHERE _string = 'with space/and:colon'", trinoTableName))).containsOnly(specialCharRow);
            assertThat(env.executeSpark(format("SELECT * FROM %s WHERE _string = 'with space/and:colon'", sparkTableName))).containsOnly(specialCharRow);
        }
        finally {
            env.executeTrinoUpdate("DROP TABLE IF EXISTS " + trinoTableName);
        }
    }

    @Test
    void testTrinoReadsSparkPartitionedTable(SparkIcebergEnvironment env)
    {
        String baseTableName = "test_trino_reads_spark_partitioned_table_" + randomNameSuffix();
        String trinoTableName = trinoTableName(baseTableName);
        String sparkTableName = sparkTableName(baseTableName);

        env.executeSparkUpdate(format(
                "CREATE TABLE %s (_string STRING, _varbinary BINARY, _bigint BIGINT) USING ICEBERG PARTITIONED BY (_string, _varbinary) TBLPROPERTIES ('write.format.default'='PARQUET', 'format-version' = 2)",
                sparkTableName));
        try {
            env.executeSparkUpdate(format(
                    "INSERT INTO %s VALUES ('a', X'0ff102f0feff', 1001), ('b', X'0ff102f0fefe', 1002), ('c', X'0ff102fdfeff', 1003), ('with space/and:colon', X'0ff102fdfefd', 1004)",
                    sparkTableName));

            Row row1 = row("a", new byte[] {15, -15, 2, -16, -2, -1}, 1001);
            assertThat(env.executeSpark(format("SELECT * FROM %s WHERE _string = 'a'", sparkTableName))).containsOnly(row1);
            assertThat(env.executeTrino(format("SELECT * FROM %s WHERE _string = 'a'", trinoTableName))).containsOnly(row1);

            Row row2 = row("c", new byte[] {15, -15, 2, -3, -2, -1}, 1003);
            assertThat(env.executeTrino(format("SELECT * FROM %s WHERE _varbinary = X'0ff102fdfeff'", trinoTableName))).containsOnly(row2);
            assertThat(env.executeSpark(format("SELECT * FROM %s WHERE _varbinary = X'0ff102fdfeff'", sparkTableName))).containsOnly(row2);

            Row specialCharRow = row("with space/and:colon", new byte[] {15, -15, 2, -3, -2, -3}, 1004);
            assertThat(env.executeTrino(format("SELECT * FROM %s WHERE _string = 'with space/and:colon'", trinoTableName))).containsOnly(specialCharRow);
            assertThat(env.executeSpark(format("SELECT * FROM %s WHERE _string = 'with space/and:colon'", sparkTableName))).containsOnly(specialCharRow);
        }
        finally {
            env.executeSparkUpdate("DROP TABLE IF EXISTS " + sparkTableName);
        }
    }

    @ParameterizedTest
    @EnumSource(value = StorageFormat.class, names = {"PARQUET", "ORC", "AVRO"})
    void testTrinoReadsSparkRowLevelDeletes(StorageFormat storageFormat, SparkIcebergEnvironment env)
    {
        String tableName = toLowerCase(format("test_trino_reads_spark_row_level_deletes_%s_%s", storageFormat, randomNameSuffix()));
        String sparkTableName = sparkTableName(tableName);
        String trinoTableName = trinoTableName(tableName);

        env.executeSparkUpdate("CREATE TABLE " + sparkTableName + "(a INT, b INT) " +
                "USING ICEBERG PARTITIONED BY (b) " +
                "TBLPROPERTIES ('format-version'='2', 'write.delete.mode'='merge-on-read', 'write.format.default'='" + storageFormat + "', 'write.delete.format.default'='" + storageFormat + "')");
        try {
            env.executeSparkUpdate("INSERT INTO " + sparkTableName + " VALUES (1, 2), (2, 2), (3, 2), (11, 12), (12, 12), (13, 12)");
            env.executeSparkUpdate("CALL " + SPARK_CATALOG + ".system.rewrite_data_files(table=>'" + TEST_SCHEMA_NAME + "." + tableName + "', options => map('min-input-files','1'))");
            env.executeSparkUpdate("DELETE FROM " + sparkTableName + " WHERE a = 13");
            env.executeSparkUpdate("DELETE FROM " + sparkTableName + " WHERE b = 2");

            List<Row> expected = ImmutableList.of(row(11, 12), row(12, 12));
            assertThat(env.executeTrino("SELECT * FROM " + trinoTableName)).containsOnly(expected);
            assertThat(env.executeSpark("SELECT * FROM " + sparkTableName)).containsOnly(expected);

            env.executeSparkUpdate("DELETE FROM " + sparkTableName + " WHERE a = 12");
            assertThat(env.executeTrino("SELECT * FROM " + trinoTableName)).containsOnly(row(11, 12));
        }
        finally {
            env.executeSparkUpdate("DROP TABLE IF EXISTS " + sparkTableName);
        }
    }

    @TestGroup.IcebergRest
    @TestGroup.IcebergJdbc
    @TestGroup.IcebergNessie
    @ParameterizedTest
    @EnumSource(value = StorageFormat.class, names = {"PARQUET", "ORC", "AVRO"})
    @Flaky(issue = REST_CATALOG_SELF_SUPPRESSION_ISSUE, match = REST_CATALOG_SELF_SUPPRESSION_MATCH)
    void testSparkReadsTrinoRowLevelDeletes(StorageFormat storageFormat, SparkIcebergEnvironment env)
    {
        String tableName = toLowerCase(format("test_spark_reads_trino_row_level_deletes_%s_%s", storageFormat, randomNameSuffix()));
        String sparkTableName = sparkTableName(tableName);
        String trinoTableName = trinoTableName(tableName);

        env.executeTrinoUpdate(format("CREATE TABLE %s(a INT, b INT) WITH (partitioning = ARRAY['b'], format_version = 2, format = '%s')", trinoTableName, storageFormat));
        try {
            env.executeTrinoUpdate("INSERT INTO " + trinoTableName + " VALUES (1, 2), (2, 2), (3, 2), (11, 12), (12, 12), (13, 12)");
            env.executeTrinoUpdate("DELETE FROM " + trinoTableName + " WHERE a = 13");
            env.executeTrinoUpdate("DELETE FROM " + trinoTableName + " WHERE b = 2");

            List<Row> expected = ImmutableList.of(row(11, 12), row(12, 12));
            assertThat(env.executeTrino("SELECT * FROM " + trinoTableName)).containsOnly(expected);
            assertThat(env.executeSpark("SELECT * FROM " + sparkTableName)).containsOnly(expected);

            env.executeTrinoUpdate("DELETE FROM " + trinoTableName + " WHERE a = 12");
            assertThat(env.executeSpark("SELECT * FROM " + sparkTableName)).containsOnly(row(11, 12));
        }
        finally {
            env.executeSparkUpdate("DROP TABLE IF EXISTS " + sparkTableName);
        }
    }

    @Test
    void testSparkReadsTrinoDeletesAfterPartitionEvolution(SparkIcebergEnvironment env)
    {
        String tableName = "test_spark_reads_trino_deletes_partition_evolution_" + randomNameSuffix();
        String sparkTableName = sparkTableName(tableName);
        String trinoTableName = trinoTableName(tableName);

        env.executeTrinoUpdate("CREATE TABLE " + trinoTableName + " (a INT, b INT) WITH (partitioning = ARRAY['b'], format_version = 2, format = 'PARQUET')");
        try {
            env.executeTrinoUpdate("INSERT INTO " + trinoTableName + " VALUES (1, 10), (2, 10), (3, 20)");
            env.executeTrinoUpdate("ALTER TABLE " + trinoTableName + " SET PROPERTIES partitioning = ARRAY['a']");
            env.executeTrinoUpdate("INSERT INTO " + trinoTableName + " VALUES (4, 30), (5, 30)");
            env.executeTrinoUpdate("DELETE FROM " + trinoTableName + " WHERE a IN (1, 4)");

            List<Row> expected = ImmutableList.of(row(2, 10), row(3, 20), row(5, 30));
            assertThat(env.executeTrino("SELECT * FROM " + trinoTableName)).containsOnly(expected);
            assertThat(env.executeSpark("SELECT * FROM " + sparkTableName)).containsOnly(expected);
        }
        finally {
            env.executeTrinoUpdate("DROP TABLE IF EXISTS " + trinoTableName);
        }
    }

    @Test
    void testSparkReadsTrinoNestedFieldPartitions(SparkIcebergEnvironment env)
    {
        String tableName = "test_spark_reads_trino_nested_partitions_" + randomNameSuffix();
        String sparkTableName = sparkTableName(tableName);
        String trinoTableName = trinoTableName(tableName);

        env.executeTrinoUpdate(format(
                "CREATE TABLE %s (_string VARCHAR, _bigint BIGINT, _struct ROW(_field INT, _another_field VARCHAR))" +
                        " WITH (partitioning = ARRAY['\"_struct._field\"'], format = 'PARQUET')",
                trinoTableName));
        try {
            env.executeTrinoUpdate(format(
                    "INSERT INTO %s VALUES ('update', 1001, ROW(1, 'x')), ('b', 1002, ROW(2, 'y')), ('c', 1003, ROW(3, 'z'))",
                    trinoTableName));
            env.executeTrinoUpdate("UPDATE " + trinoTableName + " SET _string = 'a' WHERE _struct._field = 1");
            env.executeTrinoUpdate("DELETE FROM " + trinoTableName + " WHERE _struct._another_field = 'y'");
            // Also verify Trino reads Spark-written rows in the nested-field partitioned table
            env.executeSparkUpdate(format("INSERT INTO %s VALUES ('spark', 1004, named_struct('_field', 4, '_another_field', 'w'))", sparkTableName));

            List<Row> expectedRows = ImmutableList.of(
                    row("a", 1001L, 1, "x"),
                    row("c", 1003L, 3, "z"),
                    row("spark", 1004L, 4, "w"));
            String select = "SELECT _string, _bigint, _struct._field, _struct._another_field FROM %s";
            assertThat(env.executeTrino(format(select, trinoTableName))).containsOnly(expectedRows);
            assertThat(env.executeSpark(format(select, sparkTableName))).containsOnly(expectedRows);
        }
        finally {
            env.executeTrinoUpdate("DROP TABLE IF EXISTS " + trinoTableName);
        }
    }

    @Test
    void testSparkReadsTrinoNanPartitions(SparkIcebergEnvironment env)
    {
        String realTable = "test_trino_partitioned_by_real_nan_" + randomNameSuffix();
        String doubleTable = "test_trino_partitioned_by_double_nan_" + randomNameSuffix();
        try {
            env.executeTrinoUpdate("CREATE TABLE " + trinoTableName(realTable) + " WITH (format = 'PARQUET', partitioning = ARRAY['col']) AS SELECT REAL 'NaN' AS col");
            env.executeSparkUpdate("INSERT INTO " + sparkTableName(realTable) + " VALUES (CAST('NaN' AS FLOAT))");
            assertThat(env.executeTrino("SELECT * FROM " + trinoTableName(realTable))).containsOnly(row(Float.NaN), row(Float.NaN));
            assertThat(env.executeSpark("SELECT * FROM " + sparkTableName(realTable))).containsOnly(row(Float.NaN), row(Float.NaN));

            env.executeTrinoUpdate("CREATE TABLE " + trinoTableName(doubleTable) + " WITH (format = 'PARQUET', partitioning = ARRAY['col']) AS SELECT DOUBLE 'NaN' AS col");
            env.executeSparkUpdate("INSERT INTO " + sparkTableName(doubleTable) + " VALUES (CAST('NaN' AS DOUBLE))");
            assertThat(env.executeTrino("SELECT * FROM " + trinoTableName(doubleTable))).containsOnly(row(Double.NaN), row(Double.NaN));
            assertThat(env.executeSpark("SELECT * FROM " + sparkTableName(doubleTable))).containsOnly(row(Double.NaN), row(Double.NaN));
        }
        finally {
            env.executeTrinoUpdate("DROP TABLE IF EXISTS " + trinoTableName(realTable));
            env.executeTrinoUpdate("DROP TABLE IF EXISTS " + trinoTableName(doubleTable));
        }
    }

    @Test
    void testSparkReadsTrinoV3DeletionVectors(SparkIcebergEnvironment env)
    {
        String tableName = "test_spark_reads_trino_v3_dv_" + randomNameSuffix();
        String sparkTableName = sparkTableName(tableName);
        String trinoTableName = trinoTableName(tableName);

        env.executeTrinoUpdate("CREATE TABLE " + trinoTableName + "(a INT, b INT) WITH (partitioning = ARRAY['b'], format_version = 3, format = 'PARQUET')");
        try {
            env.executeTrinoUpdate("INSERT INTO " + trinoTableName + " VALUES (1, 2), (2, 2), (3, 2), (11, 12), (12, 12), (13, 12)");
            env.executeTrinoUpdate("DELETE FROM " + trinoTableName + " WHERE a IN (3, 13)");
            env.executeTrinoUpdate("DELETE FROM " + trinoTableName + " WHERE b = 2");
            env.executeTrinoUpdate("DELETE FROM " + trinoTableName + " WHERE a = 12");

            assertThat(env.executeTrino("SELECT * FROM " + trinoTableName)).containsOnly(row(11, 12));
            assertThat(env.executeSpark("SELECT * FROM " + sparkTableName)).containsOnly(row(11, 12));
        }
        finally {
            env.executeSparkUpdate("DROP TABLE IF EXISTS " + sparkTableName);
        }
    }

    @Test
    void testTrinoReadsSparkV3DeletionVectors(SparkIcebergEnvironment env)
    {
        String tableName = "test_trino_reads_spark_v3_dv_" + randomNameSuffix();
        String sparkTableName = sparkTableName(tableName);
        String trinoTableName = trinoTableName(tableName);

        env.executeSparkUpdate("CREATE TABLE " + sparkTableName + "(a INT, b INT) " +
                "USING ICEBERG PARTITIONED BY (b) " +
                "TBLPROPERTIES ('format-version'='3', 'write.delete.mode'='merge-on-read', 'write.format.default'='PARQUET')");
        try {
            env.executeSparkUpdate("INSERT INTO " + sparkTableName + " VALUES (1, 2), (2, 2), (3, 2), (11, 12), (12, 12), (13, 12)");
            env.executeSparkUpdate("DELETE FROM " + sparkTableName + " WHERE a = 13");
            env.executeSparkUpdate("DELETE FROM " + sparkTableName + " WHERE b = 2");
            env.executeSparkUpdate("DELETE FROM " + sparkTableName + " WHERE a = 12");

            assertThat(env.executeTrino("SELECT * FROM " + trinoTableName)).containsOnly(row(11, 12));
            assertThat(env.executeSpark("SELECT * FROM " + sparkTableName)).containsOnly(row(11, 12));
        }
        finally {
            env.executeSparkUpdate("DROP TABLE IF EXISTS " + sparkTableName);
        }
    }

    @TestGroup.IcebergRest
    @TestGroup.IcebergJdbc
    @Test
    @Timeout(value = 60, unit = TimeUnit.SECONDS)
    @Flaky(issue = REST_CATALOG_SELF_SUPPRESSION_ISSUE, match = REST_CATALOG_SELF_SUPPRESSION_MATCH)
    void testTrinoSparkConcurrentInsert(SparkIcebergEnvironment env)
            throws Exception
    {
        int insertsPerEngine = 5;

        String baseTableName = "trino_spark_insert_concurrent_" + randomNameSuffix();
        String trinoTableName = trinoTableName(baseTableName);
        String sparkTableName = sparkTableName(baseTableName);
        env.executeTrinoUpdate("CREATE TABLE " + trinoTableName + "(e varchar, a bigint)");

        ExecutorService executor = Executors.newFixedThreadPool(2);
        try {
            CyclicBarrier barrier = new CyclicBarrier(2);
            List<Row> allInserted = executor.invokeAll(
                            Stream.of(Engine.TRINO, Engine.SPARK)
                                    .map(engine -> (Callable<List<Row>>) () -> {
                                        List<Row> inserted = new ArrayList<>();
                                        for (int i = 0; i < insertsPerEngine; i++) {
                                            barrier.await(20, SECONDS);
                                            String engineName = engine.name().toLowerCase(ENGLISH);
                                            long value = i;
                                            switch (engine) {
                                                case TRINO -> {
                                                    int maxAttempts = 5;
                                                    for (int attempt = 1; ; attempt++) {
                                                        try {
                                                            env.executeTrinoUpdate(format("INSERT INTO %s VALUES ('%s', %d)", trinoTableName, engineName, value));
                                                            break;
                                                        }
                                                        catch (RuntimeException e) {
                                                            if (isTransactionConflict(e) && attempt < maxAttempts) {
                                                                continue;
                                                            }
                                                            throw e;
                                                        }
                                                    }
                                                }
                                                case SPARK -> env.executeSparkUpdate(format("INSERT INTO %s VALUES ('%s', %d)", sparkTableName, engineName, value));
                                            }

                                            inserted.add(row(engineName, value));
                                        }
                                        return inserted;
                                    })
                                    .collect(toImmutableList())).stream()
                    .map(MoreFutures::getDone)
                    .flatMap(List::stream)
                    .collect(toImmutableList());

            assertThat(allInserted).hasSize(insertsPerEngine * 2);
            assertThat(env.executeTrino("SELECT count(*) FROM " + trinoTableName + " WHERE e = 'spark'"))
                    .containsOnly(row(insertsPerEngine));
            assertThat(env.executeTrino("SELECT count(*) FROM " + trinoTableName + " WHERE e = 'trino'"))
                    .containsOnly(row(insertsPerEngine));
            assertThat(env.executeTrino("SELECT * FROM " + trinoTableName))
                    .containsOnly(allInserted);
        }
        finally {
            executor.shutdownNow();
            env.executeTrinoUpdate("DROP TABLE IF EXISTS " + trinoTableName);
        }
    }

    @ParameterizedTest
    @MethodSource("compressionCodecs")
    void testCompressionCodecInteroperability(StorageFormat storageFormat, String compressionCodec, SparkIcebergEnvironment env)
    {
        String baseTableName = toLowerCase(format("test_compression_%s_%s_%s", storageFormat, compressionCodec, randomNameSuffix()));
        String trinoTableName = trinoTableName(baseTableName);
        String sparkTableName = sparkTableName(baseTableName);

        env.executeTrinoUpdate(format(
                "CREATE TABLE %s (a VARCHAR, b BIGINT) WITH (format = '%s', compression_codec = '%s')",
                trinoTableName,
                storageFormat.name(),
                compressionCodec));
        try {
            env.executeTrinoUpdate(format("INSERT INTO %s VALUES ('trino1', 1), ('trino2', 2)", trinoTableName));
            assertThat(env.executeTrino("SELECT * FROM " + trinoTableName))
                    .containsOnly(row("trino1", 1L), row("trino2", 2L));
            assertThat(env.executeSpark("SELECT * FROM " + sparkTableName))
                    .containsOnly(row("trino1", 1L), row("trino2", 2L));

            env.executeSparkUpdate(format("INSERT INTO %s VALUES ('spark1', 3), ('spark2', 4)", sparkTableName));
            assertThat(env.executeTrino("SELECT * FROM " + trinoTableName))
                    .containsOnly(row("trino1", 1L), row("trino2", 2L), row("spark1", 3L), row("spark2", 4L));
        }
        finally {
            env.executeTrinoUpdate("DROP TABLE IF EXISTS " + trinoTableName);
        }
    }

    private static Stream<Arguments> compressionCodecs()
    {
        return Stream.of(
                arguments(StorageFormat.PARQUET, "SNAPPY"),
                arguments(StorageFormat.PARQUET, "GZIP"),
                arguments(StorageFormat.PARQUET, "ZSTD"),
                arguments(StorageFormat.ORC, "LZ4"),
                arguments(StorageFormat.ORC, "SNAPPY"),
                arguments(StorageFormat.ORC, "ZSTD"),
                arguments(StorageFormat.AVRO, "SNAPPY"),
                arguments(StorageFormat.AVRO, "ZSTD"));
    }

    @TestGroup.IcebergRest
    @TestGroup.IcebergJdbc
    @TestGroup.IcebergNessie
    @Test
    @Flaky(issue = REST_CATALOG_SELF_SUPPRESSION_ISSUE, match = REST_CATALOG_SELF_SUPPRESSION_MATCH)
    void testTrinoSparkParquetDeltaLengthByteArrayCompatibility(SparkIcebergEnvironment env)
    {
        String baseTableName = "test_trino_spark_iceberg_delta_length_compat_" + randomNameSuffix();
        String trinoTableName = trinoTableName(baseTableName);
        String sparkTableName = sparkTableName(baseTableName);

        env.executeTrinoUpdate(format(
                "CREATE TABLE %s (id INTEGER, str VARCHAR, bin VARBINARY) WITH (format = 'PARQUET')",
                trinoTableName));
        try {
            StringBuilder values = new StringBuilder();
            for (int i = 0; i < 5000; i++) {
                String uuid = UUID.randomUUID().toString();
                if (i > 0) {
                    values.append(", ");
                }
                values.append(format("(%d, '%s', X'%s')", i, uuid, uuid.replace("-", "")));
            }
            env.executeTrinoUpdate(format("INSERT INTO %s VALUES %s", trinoTableName, values));

            assertThat(env.executeSpark(format("SELECT count(DISTINCT str) FROM %s", sparkTableName)))
                    .containsOnly(row(5000));
        }
        finally {
            env.executeTrinoUpdate("DROP TABLE IF EXISTS " + trinoTableName);
        }
    }

    @Test
    void testTrinoReadingSparkEncryptedData(SparkIcebergEnvironment env)
    {
        String baseTableName = "test_trino_reading_spark_encrypted_" + randomNameSuffix();
        String trinoTableName = trinoTableName(baseTableName);
        String sparkTableName = sparkTableName(baseTableName);

        String keyId;
        try (KmsClient kmsClient = createFlociKmsClient(env.getFlociEndpoint())) {
            keyId = kmsClient.createKey(builder -> builder.description("trino-iceberg-pt-" + randomNameSuffix())).keyMetadata().keyId();
        }

        env.executeSparkUpdate(format(
                "CREATE TABLE %s (id INT, name STRING) USING ICEBERG " +
                        "TBLPROPERTIES ('write.format.default'='PARQUET', 'format-version'='3', 'encryption.key-id'='%s')",
                sparkTableName,
                keyId));
        try {
            env.executeSparkUpdate(format("INSERT INTO %s VALUES (1, 'alice'), (2, 'bob'), (3, 'charlie')", sparkTableName));

            assertThat(env.executeTrino("SELECT * FROM " + trinoTableName))
                    .containsOnly(row(1, "alice"), row(2, "bob"), row(3, "charlie"));
            assertThat(env.executeSpark("SELECT * FROM " + sparkTableName))
                    .containsOnly(row(1, "alice"), row(2, "bob"), row(3, "charlie"));
            assertThat(env.executeTrino("SELECT count(*) FROM " + trinoTableName("\"" + baseTableName + "$files\"") + " WHERE key_metadata IS NULL"))
                    .containsOnly(row(0L));
            assertThatThrownBy(() -> env.executeTrinoUpdate("INSERT INTO " + trinoTableName + " VALUES (4, 'dave')"))
                    .hasMessageContaining("Writing to encrypted Iceberg tables is not supported");
        }
        finally {
            env.executeSparkUpdate("DROP TABLE IF EXISTS " + sparkTableName);
        }
    }

    @Test
    void testNestedTypesAndFormatV1Interoperability(SparkIcebergEnvironment env)
    {
        String baseTableName = "test_nested_v1_interop_" + randomNameSuffix();
        String trinoTableName = trinoTableName(baseTableName);
        String sparkTableName = sparkTableName(baseTableName);

        env.executeSparkUpdate(format(
                "CREATE TABLE %s (id INT, arr ARRAY<INT>, mp MAP<STRING, INT>, st STRUCT<a: INT, b: STRING>) " +
                        "USING ICEBERG TBLPROPERTIES ('write.format.default'='PARQUET', 'format-version'='1')",
                sparkTableName));
        try {
            env.executeSparkUpdate(format(
                    "INSERT INTO %s VALUES (1, array(10, 20), map('k1', 100), named_struct('a', 7, 'b', 'spark'))",
                    sparkTableName));
            env.executeTrinoUpdate(format(
                    "INSERT INTO %s VALUES (2, ARRAY[30, 40], MAP(ARRAY['k2'], ARRAY[200]), CAST(ROW(8, 'trino') AS ROW(a INT, b VARCHAR)))",
                    trinoTableName));

            List<Row> expected = ImmutableList.of(
                    row(1, 10, 100, 7, "spark"),
                    row(2, 30, 200, 8, "trino"));
            assertThat(env.executeTrino(format("SELECT id, arr[1], mp['k' || CAST(id AS VARCHAR)], st.a, st.b FROM %s", trinoTableName)))
                    .containsOnly(expected);
            assertThat(env.executeSpark(format("SELECT id, arr[0], mp[concat('k', CAST(id AS STRING))], st.a, st.b FROM %s", sparkTableName)))
                    .containsOnly(expected);
        }
        finally {
            env.executeSparkUpdate("DROP TABLE IF EXISTS " + sparkTableName);
        }
    }

    @Test
    void testIdBasedFieldMapping(SparkIcebergEnvironment env)
    {
        String baseTableName = "test_id_based_field_mapping_" + randomNameSuffix();
        String trinoTableName = trinoTableName(baseTableName);
        String sparkTableName = sparkTableName(baseTableName);

        env.executeSparkUpdate(format(
                "CREATE TABLE %s (" +
                        "remove_col BIGINT, " +
                        "rename_col BIGINT, " +
                        "keep_col BIGINT, " +
                        "drop_and_add_col BIGINT, " +
                        "CaseSensitiveCol BIGINT, " +
                        "a_struct STRUCT<removed: BIGINT, rename: BIGINT, keep: BIGINT, drop_and_add: BIGINT, CaseSensitive: BIGINT>, " +
                        "a_partition BIGINT) " +
                        "USING ICEBERG PARTITIONED BY (a_partition) " +
                        "TBLPROPERTIES ('write.format.default' = 'PARQUET', 'format-version' = 2)",
                sparkTableName));
        try {
            env.executeSparkUpdate(format(
                    "INSERT INTO TABLE %s SELECT 1, 2, 3, 4, 5, " +
                            "named_struct('removed', 10, 'rename', 11, 'keep', 12, 'drop_and_add', 13, 'CaseSensitive', 14), 1001",
                    sparkTableName));

            env.executeSparkUpdate(format("ALTER TABLE %s DROP COLUMN remove_col", sparkTableName));
            env.executeSparkUpdate(format("ALTER TABLE %s RENAME COLUMN rename_col TO quite_renamed_col", sparkTableName));
            env.executeSparkUpdate(format("ALTER TABLE %s DROP COLUMN drop_and_add_col", sparkTableName));
            env.executeSparkUpdate(format("ALTER TABLE %s ADD COLUMN drop_and_add_col BIGINT", sparkTableName));
            env.executeSparkUpdate(format("ALTER TABLE %s ADD COLUMN add_col BIGINT", sparkTableName));

            env.executeSparkUpdate(format("ALTER TABLE %s DROP COLUMN a_struct.removed", sparkTableName));
            env.executeSparkUpdate(format("ALTER TABLE %s RENAME COLUMN a_struct.rename TO renamed", sparkTableName));
            env.executeSparkUpdate(format("ALTER TABLE %s DROP COLUMN a_struct.drop_and_add", sparkTableName));
            env.executeSparkUpdate(format("ALTER TABLE %s ADD COLUMN a_struct.drop_and_add BIGINT", sparkTableName));
            env.executeSparkUpdate(format("ALTER TABLE %s ADD COLUMN a_struct.added BIGINT", sparkTableName));

            assertThat(env.executeTrino(format(
                    "SELECT quite_renamed_col, keep_col, drop_and_add_col, add_col, casesensitivecol, " +
                            "a_struct.renamed, a_struct.keep, a_struct.casesensitive, a_struct.drop_and_add, a_struct.added, a_partition " +
                            "FROM %s",
                    trinoTableName)))
                    .containsOnly(row(2L, 3L, null, null, 5L, 11L, 12L, 14L, null, null, 1001L));

            assertThat(env.executeTrino(format("SELECT keep_col FROM %s WHERE drop_and_add_col IS NULL AND a_struct.renamed = 11 AND a_struct.drop_and_add IS NULL", trinoTableName)))
                    .containsOnly(row(3L));

            env.executeSparkUpdate(format(
                    "INSERT INTO TABLE %s SELECT 12, 13, 15, " +
                            "named_struct('renamed', 111, 'keep', 112, 'CaseSensitive', 113, 'drop_and_add', 114, 'added', 115), " +
                            "1001, 14, 15",
                    sparkTableName));

            assertThat(env.executeTrino("SELECT a_struct.renamed, a_struct.added, a_struct.keep FROM " + trinoTableName))
                    .containsOnly(row(11L, null, 12L), row(111L, 115L, 112L));
        }
        finally {
            env.executeSparkUpdate("DROP TABLE IF EXISTS " + sparkTableName);
        }
    }

    @TestGroup.IcebergRest
    @TestGroup.IcebergJdbc
    @Test
    @Flaky(issue = REST_CATALOG_SELF_SUPPRESSION_ISSUE, match = REST_CATALOG_SELF_SUPPRESSION_MATCH)
    void testPartitioningWithMixedCaseColumnInTrino(SparkIcebergEnvironment env)
    {
        String baseTableName = "test_partitioning_mixed_case_" + randomNameSuffix();
        String trinoTableName = trinoTableName(baseTableName);
        String sparkTableName = sparkTableName(baseTableName);

        env.executeSparkUpdate(format("CREATE TABLE %s (id INTEGER, `mIxEd_COL` STRING) USING ICEBERG", sparkTableName));
        try {
            assertThatThrownBy(() -> env.executeTrinoUpdate("ALTER TABLE " + trinoTableName + " SET PROPERTIES partitioning = ARRAY['mIxEd_COL']"))
                    .hasStackTraceContaining("Unable to parse partitioning value");
            env.executeTrinoUpdate("ALTER TABLE " + trinoTableName + " SET PROPERTIES partitioning = ARRAY['\"mIxEd_COL\"']");

            env.executeTrinoUpdate("INSERT INTO " + trinoTableName + " VALUES (1, 'trino')");
            env.executeSparkUpdate("INSERT INTO " + sparkTableName + " VALUES (2, 'spark')");

            List<Row> expected = ImmutableList.of(row(1, "trino"), row(2, "spark"));
            assertThat(env.executeTrino("SELECT * FROM " + trinoTableName)).containsOnly(expected);
            assertThat(env.executeSpark("SELECT * FROM " + sparkTableName)).containsOnly(expected);
            assertThat((String) env.executeTrino("SHOW CREATE TABLE " + trinoTableName).getOnlyValue())
                    .contains("partitioning = ARRAY['\"mIxEd_COL\"']");
            assertThat((String) env.executeSpark("SHOW CREATE TABLE " + sparkTableName).getOnlyValue())
                    .contains("PARTITIONED BY (mIxEd_COL)");

            env.executeTrinoUpdate("UPDATE " + trinoTableName + " SET mIxEd_COL = 'updated' WHERE id = 1");
            assertThat(env.executeSpark("SELECT * FROM " + sparkTableName))
                    .containsOnly(ImmutableList.of(row(1, "updated"), row(2, "spark")));
            env.executeTrinoUpdate("DELETE FROM " + trinoTableName + " WHERE id = 2");
            env.executeTrinoUpdate("MERGE INTO " + trinoTableName + " t USING (VALUES (1, 'merged'), (3, 'inserted')) s(id, col) ON t.id = s.id " +
                    "WHEN MATCHED THEN UPDATE SET mIxEd_COL = s.col " +
                    "WHEN NOT MATCHED THEN INSERT VALUES (s.id, s.col)");
            List<Row> afterDml = ImmutableList.of(row(1, "merged"), row(3, "inserted"));
            assertThat(env.executeTrino("SELECT * FROM " + trinoTableName)).containsOnly(afterDml);
            assertThat(env.executeSpark("SELECT * FROM " + sparkTableName)).containsOnly(afterDml);
        }
        finally {
            env.executeTrinoUpdate("DROP TABLE IF EXISTS " + trinoTableName);
        }
    }

    @Test
    void testReadAfterPartitionEvolution(SparkIcebergEnvironment env)
    {
        String baseTableName = "test_read_after_partition_evolution_" + randomNameSuffix();
        String trinoTableName = trinoTableName(baseTableName);
        String sparkTableName = sparkTableName(baseTableName);

        env.executeSparkUpdate(format(
                "CREATE TABLE %s (int_col BIGINT, struct_col STRUCT<field_one: INT, field_two: INT>, timestamp_col TIMESTAMP) " +
                        "USING ICEBERG TBLPROPERTIES ('write.format.default' = 'PARQUET', 'format-version' = 2)",
                sparkTableName));
        try {
            env.executeSparkUpdate("INSERT INTO " + sparkTableName + " VALUES (1, named_struct('field_one', 1, 'field_two', 1), TIMESTAMP '2021-06-28 14:16:00.456')");
            env.executeSparkUpdate("ALTER TABLE " + sparkTableName + " ADD PARTITION FIELD bucket(3, int_col)");
            env.executeSparkUpdate("INSERT INTO " + sparkTableName + " VALUES (2, named_struct('field_one', 2, 'field_two', 2), TIMESTAMP '2022-06-28 14:16:00.456')");
            env.executeSparkUpdate("ALTER TABLE " + sparkTableName + " ADD PARTITION FIELD struct_col.field_one");
            env.executeSparkUpdate("INSERT INTO " + sparkTableName + " VALUES (3, named_struct('field_one', 3, 'field_two', 3), TIMESTAMP '2023-06-28 14:16:00.456')");
            env.executeSparkUpdate("ALTER TABLE " + sparkTableName + " DROP PARTITION FIELD bucket(3, int_col)");
            env.executeSparkUpdate("ALTER TABLE " + sparkTableName + " ADD PARTITION FIELD days(timestamp_col)");
            env.executeSparkUpdate("INSERT INTO " + sparkTableName + " VALUES (4, named_struct('field_one', 4, 'field_two', 4), TIMESTAMP '2024-06-28 14:16:00.456')");

            assertThat(env.executeTrino("SELECT struct_col.field_two FROM " + trinoTableName))
                    .containsOnly(row(1), row(2), row(3), row(4));
            assertThat(env.executeTrino("SELECT CAST(timestamp_col AS TIMESTAMP) FROM " + trinoTableName + " WHERE struct_col.field_two = 2"))
                    .containsOnly(row(Timestamp.valueOf("2022-06-28 14:16:00.456")));
            assertThat(env.executeTrino("SELECT count(*) FROM " + trinoTableName + " WHERE int_col % 2 = 0"))
                    .containsOnly(row(2L));
            assertThat(env.executeTrino("SELECT count(*) FROM " + trinoTableName + " WHERE year(timestamp_col) = 2024"))
                    .containsOnly(row(1L));
        }
        finally {
            env.executeSparkUpdate("DROP TABLE IF EXISTS " + sparkTableName);
        }
    }

    @Test
    void testMetadataCompressionCodecGzip(SparkIcebergEnvironment env)
    {
        String baseTableName = "test_metadata_compression_codec_gzip_" + randomNameSuffix();
        String trinoTableName = trinoTableName(baseTableName);
        String sparkTableName = sparkTableName(baseTableName);

        env.executeSparkUpdate("CREATE TABLE " + sparkTableName + "(col int) USING iceberg TBLPROPERTIES ('write.metadata.compression-codec'='gzip')");
        try {
            env.executeSparkUpdate("INSERT INTO " + sparkTableName + " VALUES (1)");
            env.executeTrinoUpdate("INSERT INTO " + trinoTableName + " VALUES (2)");
            assertThat(env.executeTrino("SELECT * FROM " + trinoTableName)).containsOnly(row(1), row(2));

            HdfsClient hdfsClient = env.createHdfsClient();
            String tableLocation = URI.create(env.getTableLocation(trinoTableName)).getPath();
            List<String> metadataFiles = Arrays.stream(hdfsClient.listDirectory(tableLocation + "/metadata"))
                    .filter(file -> file.endsWith("metadata.json"))
                    .collect(toImmutableList());
            assertThat(metadataFiles)
                    .isNotEmpty()
                    .filteredOn(file -> file.endsWith("gz.metadata.json"))
                    .isEqualTo(metadataFiles);

            env.executeSparkUpdate("ALTER TABLE " + sparkTableName + " SET TBLPROPERTIES ('write.metadata.compression-codec'='none')");
            assertThat(env.executeTrino("SELECT * FROM " + trinoTableName)).containsOnly(row(1), row(2));
            env.executeTrinoUpdate("INSERT INTO " + trinoTableName + " VALUES (3)");
            assertThat(env.executeTrino("SELECT * FROM " + trinoTableName)).containsOnly(row(1), row(2), row(3));
        }
        finally {
            env.executeSparkUpdate("DROP TABLE IF EXISTS " + sparkTableName);
        }
    }

    @Test
    void testSparkSortOrderRespectedByTrino(SparkIcebergEnvironment env)
    {
        String baseTableName = "test_spark_sort_order_" + randomNameSuffix();
        String trinoTableName = trinoTableName(baseTableName);
        String sparkTableName = sparkTableName(baseTableName);

        env.executeSparkUpdate("CREATE TABLE " + sparkTableName + " (a INT, b INT, c INT) USING iceberg");
        try {
            env.executeSparkUpdate("ALTER TABLE " + sparkTableName + " WRITE ORDERED BY truncate(b, 3), a NULLS LAST");
            assertThat((String) env.executeTrino("SHOW CREATE TABLE " + trinoTableName).getOnlyValue())
                    .contains("sorted_by = ARRAY['truncate(b, 3) ASC NULLS FIRST','a ASC NULLS LAST']");

            env.executeTrinoUpdate("INSERT INTO " + trinoTableName + " VALUES (3, 2333, 1), (NULL, NULL, NULL), (1, 2222, 3)");
            assertThat(env.executeSpark("SELECT _pos, a, b, c FROM " + sparkTableName))
                    .containsOnly(
                            row(0L, null, null, null),
                            row(1L, 1, 2222, 3),
                            row(2L, 3, 2333, 1));
        }
        finally {
            env.executeSparkUpdate("DROP TABLE IF EXISTS " + sparkTableName);
        }
    }

    @Test
    void testCrossEngineTypeWidening(SparkIcebergEnvironment env)
    {
        String sparkWidenedBase = "test_spark_type_widening_" + randomNameSuffix();
        String sparkWidenedTrino = trinoTableName(sparkWidenedBase);
        String sparkWidenedSpark = sparkTableName(sparkWidenedBase);

        String trinoWidenedBase = "test_trino_type_widening_" + randomNameSuffix();
        String trinoWidenedTrino = trinoTableName(trinoWidenedBase);
        String trinoWidenedSpark = sparkTableName(trinoWidenedBase);

        try {
            // Spark creates, inserts, and widens primitive + struct fields; Trino reads both old and new files
            env.executeSparkUpdate(
                    "CREATE TABLE " + sparkWidenedSpark + " (i INT, f FLOAT, d DECIMAL(5,3), s STRUCT<a: INT, b: FLOAT>) USING ICEBERG " +
                            "TBLPROPERTIES ('format-version'='2', 'write.format.default'='PARQUET')");
            env.executeSparkUpdate("INSERT INTO " + sparkWidenedSpark + " VALUES (1, CAST(1.5 AS FLOAT), CAST('12.345' AS DECIMAL(5, 3)), named_struct('a', 10, 'b', CAST(2.5 AS FLOAT)))");
            env.executeSparkUpdate("ALTER TABLE " + sparkWidenedSpark + " ALTER COLUMN i TYPE BIGINT");
            env.executeSparkUpdate("ALTER TABLE " + sparkWidenedSpark + " ALTER COLUMN f TYPE DOUBLE");
            env.executeSparkUpdate("ALTER TABLE " + sparkWidenedSpark + " ALTER COLUMN d TYPE DECIMAL(10,3)");
            env.executeSparkUpdate("ALTER TABLE " + sparkWidenedSpark + " ALTER COLUMN s.a TYPE BIGINT");
            env.executeSparkUpdate("ALTER TABLE " + sparkWidenedSpark + " ALTER COLUMN s.b TYPE DOUBLE");
            env.executeSparkUpdate("INSERT INTO " + sparkWidenedSpark + " VALUES (3000000000, 3.25, CAST('1234567.890' AS DECIMAL(10, 3)), named_struct('a', 4000000000, 'b', 4.75))");

            assertThat(env.executeTrino("SELECT i, f, d, s.a, s.b FROM " + sparkWidenedTrino))
                    .containsOnly(
                            row(1L, 1.5, new BigDecimal("12.345"), 10L, 2.5),
                            row(3000000000L, 3.25, new BigDecimal("1234567.890"), 4000000000L, 4.75));

            // Trino creates, inserts, and widens primitive + struct fields; Spark reads both old and new files
            env.executeTrinoUpdate("CREATE TABLE " + trinoWidenedTrino + " (i INTEGER, f REAL, d DECIMAL(5,3), s ROW(a INTEGER, b REAL)) WITH (format = 'PARQUET', format_version = 2)");
            env.executeTrinoUpdate("INSERT INTO " + trinoWidenedTrino + " VALUES (1, REAL '1.5', DECIMAL '12.345', ROW(10, REAL '2.5'))");
            env.executeTrinoUpdate("ALTER TABLE " + trinoWidenedTrino + " ALTER COLUMN i SET DATA TYPE BIGINT");
            env.executeTrinoUpdate("ALTER TABLE " + trinoWidenedTrino + " ALTER COLUMN f SET DATA TYPE DOUBLE");
            env.executeTrinoUpdate("ALTER TABLE " + trinoWidenedTrino + " ALTER COLUMN d SET DATA TYPE DECIMAL(10,3)");
            env.executeTrinoUpdate("ALTER TABLE " + trinoWidenedTrino + " ALTER COLUMN s.a SET DATA TYPE BIGINT");
            env.executeTrinoUpdate("ALTER TABLE " + trinoWidenedTrino + " ALTER COLUMN s.b SET DATA TYPE DOUBLE");
            env.executeTrinoUpdate("INSERT INTO " + trinoWidenedTrino + " VALUES (3000000000, DOUBLE '3.25', DECIMAL '1234567.890', ROW(4000000000, DOUBLE '4.75'))");

            assertThat(env.executeSpark("SELECT i, f, d, s.a, s.b FROM " + trinoWidenedSpark))
                    .containsOnly(
                            row(1L, 1.5, new BigDecimal("12.345"), 10L, 2.5),
                            row(3000000000L, 3.25, new BigDecimal("1234567.890"), 4000000000L, 4.75));
        }
        finally {
            env.executeSparkUpdate("DROP TABLE IF EXISTS " + sparkWidenedSpark);
            env.executeSparkUpdate("DROP TABLE IF EXISTS " + trinoWidenedSpark);
        }
    }

    // StandardErrorCode.TRANSACTION_CONFLICT.toErrorCode().getCode()
    private static final int TRANSACTION_CONFLICT_ERROR_CODE = 17;

    private static boolean isTransactionConflict(Throwable throwable)
    {
        for (Throwable cause = throwable; cause != null; cause = cause.getCause()) {
            if (cause instanceof SQLException sqlException && sqlException.getErrorCode() == TRANSACTION_CONFLICT_ERROR_CODE) {
                return true;
            }
        }
        return false;
    }

    private static KmsClient createFlociKmsClient(URI endpoint)
    {
        return KmsClient.builder()
                .endpointOverride(endpoint)
                .credentialsProvider(StaticCredentialsProvider.create(AwsBasicCredentials.create(Floci.FLOCI_ACCESS_KEY, Floci.FLOCI_SECRET_KEY)))
                .region(Region.of(Floci.FLOCI_REGION))
                .build();
    }

    private static String sparkTableName(String tableName)
    {
        return format("%s.%s.%s", SPARK_CATALOG, TEST_SCHEMA_NAME, tableName);
    }

    private static String trinoTableName(String tableName)
    {
        return format("%s.%s.%s", TRINO_CATALOG, TEST_SCHEMA_NAME, tableName);
    }

    private static String toLowerCase(String string)
    {
        return string.toLowerCase(ENGLISH);
    }

    enum StorageFormat
    {
        PARQUET,
        ORC,
        AVRO,
    }

    enum Engine
    {
        TRINO,
        SPARK,
    }
}
