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
import java.sql.Timestamp;
import java.util.ArrayList;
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

        env.executeSparkUpdate("DROP TABLE IF EXISTS " + sparkTableName);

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
    @EnumSource(value = StorageFormat.class, names = {"PARQUET", "ORC"})
    @Flaky(issue = REST_CATALOG_SELF_SUPPRESSION_ISSUE, match = REST_CATALOG_SELF_SUPPRESSION_MATCH)
    void testSparkReadingTrinoData(StorageFormat storageFormat, SparkIcebergEnvironment env)
    {
        String baseTableName = toLowerCase("test_spark_reading_primitive_types_" + storageFormat + "_" + randomNameSuffix());
        String trinoTableName = trinoTableName(baseTableName);
        String sparkTableName = sparkTableName(baseTableName);

        env.executeTrinoUpdate("DROP TABLE IF EXISTS " + trinoTableName);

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

    @Test
    void testSparkReadsTrinoPartitionedTable(SparkIcebergEnvironment env)
    {
        String baseTableName = "test_spark_reads_trino_partitioned_table_" + randomNameSuffix();
        String trinoTableName = trinoTableName(baseTableName);
        String sparkTableName = sparkTableName(baseTableName);

        env.executeTrinoUpdate(format("CREATE TABLE %s (_string VARCHAR, _varbinary VARBINARY, _bigint BIGINT) WITH (partitioning = ARRAY['_string', '_varbinary'], format = 'PARQUET')", trinoTableName));
        try {
            env.executeTrinoUpdate(format("INSERT INTO %s VALUES ('a', X'0ff102f0feff', 1001), ('b', X'0ff102f0fefe', 1002), ('c', X'0ff102fdfeff', 1003)", trinoTableName));

            Row row1 = row("b", new byte[] {15, -15, 2, -16, -2, -2}, 1002);
            assertThat(env.executeTrino(format("SELECT * FROM %s WHERE _string = 'b'", trinoTableName))).containsOnly(row1);
            assertThat(env.executeSpark(format("SELECT * FROM %s WHERE _string = 'b'", sparkTableName))).containsOnly(row1);

            Row row2 = row("a", new byte[] {15, -15, 2, -16, -2, -1}, 1001);
            assertThat(env.executeTrino(format("SELECT * FROM %s WHERE _varbinary = X'0ff102f0feff'", trinoTableName))).containsOnly(row2);
            assertThat(env.executeSpark(format("SELECT * FROM %s WHERE _varbinary = X'0ff102f0feff'", sparkTableName))).containsOnly(row2);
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
            env.executeSparkUpdate(format("INSERT INTO %s VALUES ('a', X'0ff102f0feff', 1001), ('b', X'0ff102f0fefe', 1002), ('c', X'0ff102fdfeff', 1003)", sparkTableName));

            Row row1 = row("a", new byte[] {15, -15, 2, -16, -2, -1}, 1001);
            assertThat(env.executeSpark(format("SELECT * FROM %s WHERE _string = 'a'", sparkTableName))).containsOnly(row1);
            assertThat(env.executeTrino(format("SELECT * FROM %s WHERE _string = 'a'", trinoTableName))).containsOnly(row1);

            Row row2 = row("c", new byte[] {15, -15, 2, -3, -2, -1}, 1003);
            assertThat(env.executeTrino(format("SELECT * FROM %s WHERE _varbinary = X'0ff102fdfeff'", trinoTableName))).containsOnly(row2);
            assertThat(env.executeSpark(format("SELECT * FROM %s WHERE _varbinary = X'0ff102fdfeff'", sparkTableName))).containsOnly(row2);
        }
        finally {
            env.executeSparkUpdate("DROP TABLE IF EXISTS " + sparkTableName);
        }
    }

    @Test
    void testTrinoReadsSparkRowLevelDeletes(SparkIcebergEnvironment env)
    {
        String tableName = "test_trino_reads_spark_row_level_deletes_" + randomNameSuffix();
        String sparkTableName = sparkTableName(tableName);
        String trinoTableName = trinoTableName(tableName);

        env.executeSparkUpdate("CREATE TABLE " + sparkTableName + "(a INT, b INT) " +
                "USING ICEBERG PARTITIONED BY (b) " +
                "TBLPROPERTIES ('format-version'='2', 'write.delete.mode'='merge-on-read', 'write.format.default'='PARQUET', 'write.delete.format.default'='PARQUET')");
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

    @Test
    void testSparkReadsTrinoRowLevelDeletes(SparkIcebergEnvironment env)
    {
        String tableName = "test_spark_reads_trino_row_level_deletes_" + randomNameSuffix();
        String sparkTableName = sparkTableName(tableName);
        String trinoTableName = trinoTableName(tableName);

        env.executeTrinoUpdate("CREATE TABLE " + trinoTableName + "(a INT, b INT) WITH (partitioning = ARRAY['b'], format_version = 2, format = 'PARQUET')");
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

    @Test
    @Timeout(value = 60, unit = TimeUnit.SECONDS)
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
                                                    boolean committed = false;
                                                    for (int attempt = 0; attempt < 3; attempt++) {
                                                        try {
                                                            env.executeTrinoUpdate(format("INSERT INTO %s VALUES ('%s', %d)", trinoTableName, engineName, value));
                                                            committed = true;
                                                            break;
                                                        }
                                                        catch (RuntimeException e) {
                                                            String message = e.getMessage() == null ? "" : e.getMessage();
                                                            if (message.contains("Failed to commit") || message.contains("CommitFailedException") || message.contains("Cannot commit")) {
                                                                continue;
                                                            }
                                                            throw e;
                                                        }
                                                    }
                                                    if (!committed) {
                                                        continue;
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

            assertThat(allInserted).hasSizeBetween(insertsPerEngine + 1, insertsPerEngine * 2);
            assertThat(env.executeTrino("SELECT count(*) FROM " + trinoTableName + " WHERE e = 'spark'"))
                    .containsOnly(row(insertsPerEngine));
            assertThat((Long) env.executeTrino("SELECT count(*) FROM " + trinoTableName + " WHERE e = 'trino'").getOnlyValue())
                    .isGreaterThanOrEqualTo(1L);
            assertThat(env.executeTrino("SELECT * FROM " + trinoTableName))
                    .containsOnly(allInserted);
        }
        finally {
            env.executeTrinoUpdate("DROP TABLE IF EXISTS " + trinoTableName);
            executor.shutdownNow();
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

    @Test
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
