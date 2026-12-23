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

import com.google.common.collect.ImmutableList;
import io.trino.testing.containers.environment.ProductTest;
import io.trino.testing.containers.environment.RequiresEnvironment;
import io.trino.testing.containers.environment.Row;
import io.trino.tests.product.TestGroup;
import org.junit.jupiter.api.Test;

import java.util.List;

import static io.trino.testing.containers.environment.QueryResultAssert.assertThat;
import static io.trino.testing.containers.environment.Row.row;
import static java.lang.String.format;

/**
 * Smoke test for Hive partition values containing special characters.
 */
@ProductTest
@RequiresEnvironment(HiveBasicEnvironment.class)
@TestGroup.HdfsNoImpersonation
class TestTablePartitioningWithSpecialChars
{
    private static final String INSERTED_PARTITION_VALUES =
            """
            (1, 'with-hyphen'),
            (2, 'with.dot'),
            (3, 'with:colon'),
            (4, 'with/slash'),
            (5, 'with\\\\backslashes'),
            (6, 'with\\backslash'),
            (7, 'with=equal'),
            (8, 'with?question'),
            (9, 'with!exclamation'),
            (10, 'with%%percent'),
            (11, 'with%%%%percents'),
            (12, 'with space')
            """;

    private static final List<Row> EXPECTED_PARTITION_VALUES = ImmutableList.of(
            row(1L, "with-hyphen"),
            row(2L, "with.dot"),
            row(3L, "with:colon"),
            row(4L, "with/slash"),
            row(5L, "with\\\\backslashes"),
            row(6L, "with\\backslash"),
            row(7L, "with=equal"),
            row(8L, "with?question"),
            row(9L, "with!exclamation"),
            row(10L, "with%percent"),
            row(11L, "with%%percents"),
            row(12L, "with space"));

    @Test
    void testStringPartitioningWithSpecialCharacters(HiveBasicEnvironment env)
    {
        String trinoTable = "test_string_partitioning_special_chars_trino";
        String hiveTable = "test_string_partitioning_special_chars_hive";

        env.executeTrinoUpdate("DROP TABLE IF EXISTS hive.default." + trinoTable);
        env.executeHiveUpdate("DROP TABLE IF EXISTS " + hiveTable);
        try {
            // Trino writes special-char partitions -> Hive & Trino read
            env.executeTrinoUpdate(format(
                    "CREATE TABLE hive.default.%s (id, part_col) " +
                            "WITH (partitioned_by = ARRAY['part_col']) " +
                            "AS VALUES " + INSERTED_PARTITION_VALUES,
                    trinoTable));

            assertThat(env.executeHive("SELECT * FROM " + trinoTable)).containsOnly(EXPECTED_PARTITION_VALUES);
            assertThat(env.executeTrino("SELECT * FROM hive.default." + trinoTable)).containsOnly(EXPECTED_PARTITION_VALUES);

            // Hive writes special-char partitions -> Trino & Hive read
            env.executeHiveUpdate(format("CREATE TABLE %s (id BIGINT) PARTITIONED BY (part_col STRING)", hiveTable));
            // needed for dynamic partitioning with no static partitions in insert statement
            env.executeHiveUpdate("SET hive.exec.dynamic.partition.mode=nonstrict");
            env.executeHiveUpdate(format("INSERT INTO %s PARTITION(part_col) SELECT id, part_col FROM %s", hiveTable, trinoTable));

            assertThat(env.executeHive("SELECT * FROM " + hiveTable)).containsOnly(EXPECTED_PARTITION_VALUES);
            assertThat(env.executeTrino("SELECT * FROM hive.default." + hiveTable)).containsOnly(EXPECTED_PARTITION_VALUES);
        }
        finally {
            env.executeTrinoUpdate("DROP TABLE IF EXISTS hive.default." + trinoTable);
            env.executeHiveUpdate("DROP TABLE IF EXISTS " + hiveTable);
        }
    }
}
