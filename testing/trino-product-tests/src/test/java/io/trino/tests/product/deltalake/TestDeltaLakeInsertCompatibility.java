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
package io.trino.tests.product.deltalake;

import com.google.common.collect.ImmutableList;
import io.trino.testing.containers.environment.ProductTest;
import io.trino.testing.containers.environment.RequiresEnvironment;
import io.trino.testing.containers.environment.Row;
import io.trino.tests.product.TestGroup;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.sql.Connection;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.List;
import java.util.UUID;

import static io.trino.testing.TestingNames.randomNameSuffix;
import static io.trino.testing.containers.environment.QueryResultAssert.assertThat;
import static io.trino.testing.containers.environment.Row.row;
import static java.lang.String.format;
import static java.util.Locale.ENGLISH;
import static org.assertj.core.api.Assertions.assertThat;

@ProductTest
@RequiresEnvironment(DeltaLakeOssEnvironment.class)
@TestGroup.DeltaLakeOss
class TestDeltaLakeInsertCompatibility
{
    @Test
    void testPartitionedInsertCompatibility(DeltaLakeOssEnvironment env)
    {
        String tableName = "test_dl_partitioned_insert_" + randomNameSuffix();

        env.executeSparkUpdate("" +
                "CREATE TABLE default." + tableName +
                "         (a_number INT, a_string STRING)" +
                "         USING delta " +
                "         PARTITIONED BY (a_string)" +
                "         LOCATION 's3://" + env.getBucketName() + "/databricks-compatibility-test-" + tableName + "'");

        try {
            env.executeSparkUpdate("INSERT INTO default." + tableName + " VALUES (1, 'ala'), (2, 'a/b=c%20d'), (3, null)");
            env.executeTrinoUpdate("INSERT INTO delta.default." + tableName + " VALUES (4, 'ala'), (5, 'x/y=z%25w'), (6, null)");

            List<Row> expectedRows = ImmutableList.of(
                    row(1, "ala"),
                    row(2, "a/b=c%20d"),
                    row(3, null),
                    row(4, "ala"),
                    row(5, "x/y=z%25w"),
                    row(6, null));

            assertThat(env.executeSpark("SELECT * FROM default." + tableName))
                    .containsOnly(expectedRows);
            assertThat(env.executeTrino("SELECT * FROM delta.default." + tableName))
                    .containsOnly(expectedRows);

            assertThat(env.executeTrino("SELECT \"$path\" FROM delta.default." + tableName + " WHERE a_string IS NULL").column(1))
                    .hasSize(2)
                    .allMatch(path -> ((String) path).contains("/a_string=__HIVE_DEFAULT_PARTITION__/"));
        }
        finally {
            env.executeSparkUpdate("DROP TABLE IF EXISTS default." + tableName);
        }
    }

    @Test
    void testSpecialCharactersInPartitioningColumnWithCheckpointAndUpdate(DeltaLakeOssEnvironment env)
    {
        String tableName = "test_dl_special_char_part_cp_" + randomNameSuffix();
        String tableDirectory = "delta-compatibility-test-" + tableName;

        env.executeTrinoUpdate(format(
                "CREATE TABLE delta.default.%s (id, col_name) " +
                        "WITH (location = 's3://%s/%s', partitioned_by = ARRAY['col_name'], checkpoint_interval = 1) " +
                        "AS VALUES " +
                        "(1, 'with:colon'), " +
                        "(2, 'with/slash'), " +
                        "(3, 'with\\\\backslash'), " +
                        "(4, 'with=equal'), " +
                        "(5, 'with?question'), " +
                        "(6, 'with%%percent'), " +
                        "(7, 'with space')",
                tableName,
                env.getBucketName(),
                tableDirectory));
        try {
            List<Row> initialExpected = ImmutableList.of(
                    row(1, "with:colon"),
                    row(2, "with/slash"),
                    row(3, "with\\\\backslash"),
                    row(4, "with=equal"),
                    row(5, "with?question"),
                    row(6, "with%percent"),
                    row(7, "with space"));
            assertThat(env.executeSpark("SELECT * FROM default." + tableName)).containsOnly(initialExpected);
            assertThat(env.executeTrino("SELECT * FROM delta.default." + tableName)).containsOnly(initialExpected);

            env.executeTrinoUpdate("UPDATE delta.default." + tableName + " SET id = 20 WHERE col_name = 'with/slash'");
            assertThat(env.listObjects(tableDirectory + "/_delta_log"))
                    .anyMatch(path -> path.endsWith(".checkpoint.parquet"));
            List<Row> updatedExpected = ImmutableList.of(
                    row(1, "with:colon"),
                    row(20, "with/slash"),
                    row(3, "with\\\\backslash"),
                    row(4, "with=equal"),
                    row(5, "with?question"),
                    row(6, "with%percent"),
                    row(7, "with space"));
            assertThat(env.executeSpark("SELECT * FROM default." + tableName)).containsOnly(updatedExpected);
            assertThat(env.executeTrino("SELECT * FROM delta.default." + tableName)).containsOnly(updatedExpected);
        }
        finally {
            env.executeSparkUpdate("DROP TABLE IF EXISTS default." + tableName);
        }
    }

    @Test
    void testTimestampWithTimeZonePartitionedInsertCompatibility(DeltaLakeOssEnvironment env)
    {
        String tableName = "test_dl_timestamp_tz_partitioned_insert_" + randomNameSuffix();

        env.executeTrinoUpdate("" +
                "CREATE TABLE delta.default." + tableName +
                "(id INT, part TIMESTAMP WITH TIME ZONE)" +
                "WITH (partitioned_by = ARRAY['part'], location = 's3://" + env.getBucketName() + "/databricks-compatibility-test-" + tableName + "')");
        try {
            env.executeSparkUpdate("INSERT INTO default." + tableName + " VALUES" +
                    "(1, TIMESTAMP '0001-01-01 00:00:00.000 UTC')," +
                    "(2, TIMESTAMP '2023-01-02 01:02:03.999999 +01:00')");
            env.executeTrinoUpdate("INSERT INTO delta.default." + tableName + " VALUES" +
                    "(3, TIMESTAMP '2023-03-04 01:02:03.999999 -01:00')," +
                    "(4, TIMESTAMP '9999-12-31 23:59:59.999999 UTC')");

            List<Row> expectedRows = ImmutableList.<Row>builder()
                    .add(row(1, "0001-01-01 00:00:00.000000"))
                    .add(row(2, "2023-01-02 00:02:03.999999"))
                    .add(row(3, "2023-03-04 02:02:03.999999"))
                    .add(row(4, "9999-12-31 23:59:59.999999"))
                    .build();

            assertThat(env.executeSpark("SELECT id, date_format(part, \"yyyy-MM-dd HH:mm:ss.SSSSSS\") FROM default." + tableName))
                    .containsOnly(expectedRows);
            // date_format rounds to millisecond precision, so render through a microsecond-exact varchar cast
            assertThat(env.executeTrino("SELECT id, replace(CAST(part AS varchar), ' UTC') FROM delta.default." + tableName))
                    .containsOnly(expectedRows);

            assertThat((String) env.executeTrino("SELECT \"$path\" FROM delta.default." + tableName + " WHERE id = 1").getOnlyValue())
                    .contains("/part=0001-01-01 00%3A00%3A00/");
            assertThat((String) env.executeTrino("SELECT \"$path\" FROM delta.default." + tableName + " WHERE id = 2").getOnlyValue())
                    .contains("/part=2023-01-02 00%3A02%3A03.999999/");
            assertThat((String) env.executeTrino("SELECT \"$path\" FROM delta.default." + tableName + " WHERE id = 3").getOnlyValue())
                    .contains("/part=2023-03-04 02%3A02%3A03.999999/");
            assertThat((String) env.executeTrino("SELECT \"$path\" FROM delta.default." + tableName + " WHERE id = 4").getOnlyValue())
                    .contains("/part=9999-12-31 23%3A59%3A59.999999/");
        }
        finally {
            env.executeTrinoUpdate("DROP TABLE delta.default." + tableName);
        }
    }

    @Test
    void testTimestampNtzExtremeValuesAndCreateOrReplaceCompatibility(DeltaLakeOssEnvironment env)
    {
        String tableName = "test_dl_timestamp_ntz_replace_" + randomNameSuffix();
        String location = "s3://" + env.getBucketName() + "/databricks-compatibility-test-" + tableName;

        env.executeTrinoUpdate(format(
                "CREATE TABLE delta.default.%s (id INT, ts TIMESTAMP(6)) WITH (location = '%s')",
                tableName,
                location));
        try {
            env.executeSparkUpdate("INSERT INTO default." + tableName + " VALUES " +
                    "(1, TIMESTAMP '0001-01-01 00:00:00.000'), " +
                    "(2, TIMESTAMP '2023-01-02 01:02:03.999')");
            env.executeTrinoUpdate("INSERT INTO delta.default." + tableName + " VALUES " +
                    "(3, TIMESTAMP '2023-03-04 01:02:03.999'), " +
                    "(4, TIMESTAMP '9999-12-31 23:59:59.999')");

            List<Row> expected = ImmutableList.of(
                    row(1, "0001-01-01 00:00:00.000"),
                    row(2, "2023-01-02 01:02:03.999"),
                    row(3, "2023-03-04 01:02:03.999"),
                    row(4, "9999-12-31 23:59:59.999"));
            assertThat(env.executeSpark("SELECT id, date_format(ts, 'yyyy-MM-dd HH:mm:ss.SSS') FROM default." + tableName))
                    .containsOnly(expected);
            assertThat(env.executeTrino("SELECT id, format_datetime(ts, 'yyyy-MM-dd HH:mm:ss.SSS') FROM delta.default." + tableName))
                    .containsOnly(expected);

            env.executeTrinoUpdate(format(
                    "CREATE OR REPLACE TABLE delta.default.%s WITH (location = '%s') AS SELECT id, CAST(ts AS varchar) AS ts_str FROM delta.default.%s WHERE id IN (1, 4)",
                    tableName,
                    location,
                    tableName));
            List<Row> replacedExpected = ImmutableList.of(
                    row(1, "0001-01-01 00:00:00.000000"),
                    row(4, "9999-12-31 23:59:59.999000"));
            assertThat(env.executeSpark("SELECT id, ts_str FROM default." + tableName)).containsOnly(replacedExpected);
            assertThat(env.executeTrino("SELECT id, ts_str FROM delta.default." + tableName)).containsOnly(replacedExpected);
        }
        finally {
            env.executeSparkUpdate("DROP TABLE IF EXISTS default." + tableName);
        }
    }

    @Test
    void testTrinoCreatedTableWithDeltaLengthByteArrayCompatibility(DeltaLakeOssEnvironment env)
    {
        String tableName = "test_dl_delta_length_byte_array_compat_" + randomNameSuffix();
        String trinoTableName = "delta.default." + tableName;
        String location = "s3://" + env.getBucketName() + "/databricks-compatibility-test-" + tableName;

        env.executeTrinoUpdate(format(
                "CREATE TABLE %s (id INTEGER, str VARCHAR, bin VARBINARY) WITH (location = '%s')",
                trinoTableName,
                location));

        try {
            // Force the DELTA_LENGTH_BYTE_ARRAY fallback with high-cardinality UUID-derived values.
            StringBuilder values = new StringBuilder();
            for (int i = 0; i < 5000; i++) {
                String uuid = UUID.randomUUID().toString();
                if (i > 0) {
                    values.append(", ");
                }
                values.append(format("(%d, '%s', X'%s')", i, uuid, uuid.replace("-", "")));
            }
            env.executeTrinoUpdate(format("INSERT INTO %s VALUES %s", trinoTableName, values));

            assertThat(env.executeSpark("SELECT count(*), count(DISTINCT str), count(DISTINCT bin) FROM default." + tableName))
                    .containsOnly(row(5000L, 5000L, 5000L));
        }
        finally {
            env.executeSparkUpdate("DROP TABLE IF EXISTS default." + tableName);
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {"SNAPPY", "ZSTD", "GZIP"})
    void testCompressionCodecInteroperability(String codec, DeltaLakeOssEnvironment env)
            throws SQLException
    {
        String tableName = "test_dl_codec_" + codec.toLowerCase(ENGLISH) + "_" + randomNameSuffix();
        String trinoTableName = "delta.default." + tableName;
        String location = "s3://" + env.getBucketName() + "/databricks-compatibility-test-" + tableName;

        try {
            try (Connection connection = env.createTrinoConnection();
                    Statement statement = connection.createStatement()) {
                statement.execute("SET SESSION delta.compression_codec = '" + codec + "'");
                statement.execute(format(
                        "CREATE TABLE %s (id INTEGER, str VARCHAR) WITH (location = '%s')",
                        trinoTableName,
                        location));
                statement.execute(format("INSERT INTO %s VALUES (1, 'alpha'), (2, 'beta')", trinoTableName));
            }

            // Also verify Spark-written files with the same codec are readable by Trino
            try (Connection sparkConnection = env.createSparkConnection();
                    Statement sparkStatement = sparkConnection.createStatement()) {
                sparkStatement.execute("SET spark.sql.parquet.compression.codec = " + codec.toLowerCase(ENGLISH));
                sparkStatement.execute("INSERT INTO default." + tableName + " VALUES (3, 'gamma')");
            }

            List<Row> expectedRows = ImmutableList.of(row(1, "alpha"), row(2, "beta"), row(3, "gamma"));
            assertThat(env.executeTrino("SELECT * FROM " + trinoTableName)).containsOnly(expectedRows);
            assertThat(env.executeSpark("SELECT * FROM default." + tableName)).containsOnly(expectedRows);
        }
        finally {
            env.executeSparkUpdate("DROP TABLE IF EXISTS default." + tableName);
        }
    }

    @Test
    void testVariantCompatibility(DeltaLakeOssEnvironment env)
    {
        String tableName = "test_dl_variant_" + randomNameSuffix();
        String sparkTableName = "default." + tableName;
        String trinoTableName = "delta.default." + tableName;

        env.executeTrinoUpdate(format(
                "CREATE TABLE %s (id INTEGER, v VARIANT) WITH (location = 's3://%s/databricks-compatibility-test-%s')",
                trinoTableName,
                env.getBucketName(),
                tableName));
        try {
            env.executeTrinoUpdate("INSERT INTO " + trinoTableName + " VALUES (1, CAST(JSON '{\"a\":1}' AS VARIANT)), (2, CAST(JSON 'null' AS VARIANT)), (3, NULL)");
            env.executeSparkUpdate("INSERT INTO " + sparkTableName + " VALUES (4, parse_json('{\"a\":4}')), (5, parse_json('null')), (6, NULL)");

            // The property asks Spark to shred the variants it writes. Trino never shreds them
            env.executeSparkUpdate("ALTER TABLE " + sparkTableName + " SET TBLPROPERTIES ('delta.enableVariantShredding' = 'true')");
            env.executeSparkUpdate("INSERT INTO " + sparkTableName + " VALUES (7, parse_json('{\"a\":7}')), (8, parse_json('{\"a\":8}'))");
            env.executeTrinoUpdate("INSERT INTO " + trinoTableName + " VALUES (9, CAST(JSON '{\"a\":9}' AS VARIANT))");
            // Row 7 stays, so Trino has to keep a variant that Spark wrote
            env.executeTrinoUpdate("DELETE FROM " + trinoTableName + " WHERE id = 8");

            List<Row> expectedRows = ImmutableList.of(
                    row(1, "{\"a\":1}", false),
                    row(2, "null", false),
                    row(3, null, true),
                    row(4, "{\"a\":4}", false),
                    row(5, "null", false),
                    row(6, null, true),
                    row(7, "{\"a\":7}", false),
                    row(9, "{\"a\":9}", false));
            assertThat(env.executeSpark("SELECT id, to_json(v), v IS NULL FROM " + sparkTableName)).containsOnly(expectedRows);
            assertThat(env.executeTrino("SELECT id, json_format(CAST(v AS JSON)), v IS NULL FROM " + trinoTableName)).containsOnly(expectedRows);
        }
        finally {
            env.executeSparkUpdate("DROP TABLE IF EXISTS " + sparkTableName);
        }
    }
}
