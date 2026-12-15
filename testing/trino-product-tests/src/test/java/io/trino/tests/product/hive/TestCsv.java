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

import static io.trino.testing.TestingNames.randomNameSuffix;
import static io.trino.testing.containers.environment.QueryResultAssert.assertThat;
import static io.trino.testing.containers.environment.Row.row;
import static io.trino.tests.product.utils.HadoopTestUtils.RETRYABLE_FAILURES_ISSUES;
import static io.trino.tests.product.utils.HadoopTestUtils.RETRYABLE_FAILURES_MATCH;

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
    void testOpenCsvSerdeRoundTrip(HiveStorageFormatsEnvironment env)
    {
        String tableName = "storage_formats_test_csv_open_csv_serde_" + randomNameSuffix();
        try {
            env.executeHiveUpdate(
                    """
                    CREATE TABLE %s (
                        a string,
                        b string,
                        c string
                    )
                    ROW FORMAT SERDE 'org.apache.hadoop.hive.serde2.OpenCSVSerde'
                    WITH SERDEPROPERTIES ('escapeChar'='ee', 'separatorChar'='ss', 'quoteChar'='qq')
                    STORED AS
                    INPUTFORMAT 'org.apache.hadoop.mapred.TextInputFormat'
                    OUTPUTFORMAT 'org.apache.hadoop.hive.ql.io.HiveIgnoreKeyTextOutputFormat'
                    """.formatted(tableName));

            env.executeHiveUpdate("INSERT INTO %s(a, b, c) VALUES ('1', 'a', 'A')".formatted(tableName));
            env.executeTrinoUpdate("INSERT INTO hive.default.%s(a, b, c) VALUES ('2', 'b', 'B')".formatted(tableName));

            assertThat(env.executeTrino("SELECT * FROM hive.default." + tableName))
                    .containsOnly(
                            row("1", "a", "A"),
                            row("2", "b", "B"));
            assertThat(env.executeHive("SELECT * FROM " + tableName))
                    .containsOnly(
                            row("1", "a", "A"),
                            row("2", "b", "B"));
        }
        finally {
            env.executeHiveUpdate("DROP TABLE IF EXISTS " + tableName);
        }
    }
}
