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

            List<Row> expectedRows = ImmutableList.of(row(1, "alpha"), row(2, "beta"));
            assertThat(env.executeTrino("SELECT * FROM " + trinoTableName)).containsOnly(expectedRows);
            assertThat(env.executeSpark("SELECT * FROM default." + tableName)).containsOnly(expectedRows);
        }
        finally {
            env.executeSparkUpdate("DROP TABLE IF EXISTS default." + tableName);
        }
    }
}
