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
package io.trino.tests.product.hive;

import io.trino.testing.containers.environment.ProductTest;
import io.trino.testing.containers.environment.RequiresEnvironment;
import io.trino.testing.services.junit.Flaky;
import io.trino.tests.product.TestGroup;
import org.junit.jupiter.api.Test;

import static io.trino.testing.containers.environment.QueryResultAssert.assertThat;
import static io.trino.testing.containers.environment.Row.row;
import static io.trino.tests.product.utils.HadoopTestUtils.RETRYABLE_FAILURES_ISSUES;
import static io.trino.tests.product.utils.HadoopTestUtils.RETRYABLE_FAILURES_MATCH;
import static java.lang.String.format;

/**
 * Smoke test for Hive OpenCSVSerde table interoperability.
 */
@ProductTest
@RequiresEnvironment(HiveStorageFormatsEnvironment.class)
@TestGroup.StorageFormats
class TestCsv
{
    @Test
    @Flaky(issue = RETRYABLE_FAILURES_ISSUES, match = RETRYABLE_FAILURES_MATCH)
    void testReadAndWriteCsvTableWithOpenCsvSerde(HiveStorageFormatsEnvironment env)
    {
        String tableName = "storage_formats_test_csv_open_csv_serde";
        env.executeHiveUpdate(format("DROP TABLE IF EXISTS %s", tableName));
        try {
            env.executeHiveUpdate(format(
                    "CREATE TABLE %s(" +
                            "   a string," +
                            "   b string," +
                            "   c string" +
                            ") ROW FORMAT SERDE 'org.apache.hadoop.hive.serde2.OpenCSVSerde' " +
                            "WITH SERDEPROPERTIES ('escapeChar'='ee','separatorChar'='ss','quoteChar'='qq') " +
                            "STORED AS " +
                            "INPUTFORMAT 'org.apache.hadoop.mapred.TextInputFormat' " +
                            "OUTPUTFORMAT 'org.apache.hadoop.hive.ql.io.HiveIgnoreKeyTextOutputFormat'",
                    tableName));

            env.executeHiveUpdate(format("INSERT INTO %s(a, b, c) VALUES ('1', 'a', 'A')", tableName));
            env.executeTrinoUpdate(format("INSERT INTO hive.default.%s(a, b, c) VALUES ('2', 'b', 'B')", tableName));

            assertThat(env.executeTrino(format("SELECT * FROM hive.default.%s", tableName)))
                    .containsOnly(
                            row("1", "a", "A"),
                            row("2", "b", "B"));
            assertThat(env.executeHive(format("SELECT * FROM %s", tableName)))
                    .containsOnly(
                            row("1", "a", "A"),
                            row("2", "b", "B"));
        }
        finally {
            env.executeHiveUpdate(format("DROP TABLE IF EXISTS %s", tableName));
        }
    }
}
