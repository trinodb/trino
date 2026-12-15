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
import io.trino.testing.containers.environment.QueryResult;
import io.trino.testing.containers.environment.RequiresEnvironment;
import io.trino.tests.product.TestGroup;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.util.stream.Collectors;
import java.util.stream.IntStream;

import static io.trino.testing.TestingNames.randomNameSuffix;
import static io.trino.testing.containers.environment.QueryResultAssert.assertThat;
import static io.trino.testing.containers.environment.Row.row;
import static java.lang.String.format;
import static java.util.concurrent.TimeUnit.MILLISECONDS;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

@ProductTest
@RequiresEnvironment(HiveTransactionalEnvironment.class)
@TestGroup.HiveTransactional
class TestHiveMerge
{
    private static final int TEST_TIMEOUT = 15 * 60 * 1000;

    @Test
    @Timeout(value = TEST_TIMEOUT, unit = MILLISECONDS)
    void testMergeMultipleOperationsPartitioned(HiveTransactionalEnvironment env)
    {
        String targetTable = "test_merge_multiple_part_" + randomNameSuffix();
        int targetCustomerCount = 16;
        try {
            env.executeTrinoUpdate(format("CREATE TABLE %s (purchases INT, zipcode INT, spouse VARCHAR, address VARCHAR, customer VARCHAR) WITH (transactional = true, partitioned_by = ARRAY['address', 'customer'])", targetTable));

            String originalInsertFirstHalf = IntStream.rangeClosed(1, targetCustomerCount / 2)
                    .mapToObj(i -> format("('joe_%s', %s, %s, 'jan_%s', '%s Poe Ct')", i, 1000, 91000, i, i))
                    .collect(Collectors.joining(", "));
            String originalInsertSecondHalf = IntStream.rangeClosed(targetCustomerCount / 2 + 1, targetCustomerCount)
                    .mapToObj(i -> format("('joe_%s', %s, %s, 'jan_%s', '%s Poe Ct')", i, 2000, 92000, i, i))
                    .collect(Collectors.joining(", "));

            env.executeTrinoUpdate(format("INSERT INTO %s (customer, purchases, zipcode, spouse, address) VALUES %s, %s", targetTable, originalInsertFirstHalf, originalInsertSecondHalf));

            String mergeSource = IntStream.rangeClosed(1, targetCustomerCount * 3 / 2)
                    .mapToObj(i -> format("('joe_%s', %s, %s, 'jen_%s', '%s Poe Ct')", i, 5000, 85000, i, i))
                    .collect(Collectors.joining(", "));

            env.executeTrinoUpdate(format("MERGE INTO %s t USING (SELECT * FROM (VALUES %s)) AS s(customer, purchases, zipcode, spouse, address)", targetTable, mergeSource) +
                    "    ON t.customer = s.customer" +
                    "    WHEN MATCHED AND t.zipcode = 91000 THEN DELETE" +
                    "    WHEN MATCHED AND s.zipcode = 85000 THEN UPDATE SET zipcode = 60000" +
                    "    WHEN NOT MATCHED THEN INSERT (customer, purchases, zipcode, spouse, address) VALUES(s.customer, s.purchases, s.zipcode, s.spouse, s.address)");

            String updatedExisting = IntStream.rangeClosed(targetCustomerCount / 2 + 1, targetCustomerCount)
                    .mapToObj(i -> format("('joe_%s', %s, %s, 'jan_%s', '%s Poe Ct')", i, 2000, 60000, i, i))
                    .collect(Collectors.joining(", "));
            String insertedNew = IntStream.rangeClosed(targetCustomerCount + 1, targetCustomerCount * 3 / 2)
                    .mapToObj(i -> format("('joe_%s', %s, %s, 'jen_%s', '%s Poe Ct')", i, 5000, 85000, i, i))
                    .collect(Collectors.joining(", "));

            QueryResult expectedResult = env.executeTrino(format("SELECT * FROM (VALUES %s, %s) AS v(customer, purchases, zipcode, spouse, address)", updatedExisting, insertedNew));
            String verifySql = "SELECT customer, purchases, zipcode, spouse, address FROM " + targetTable;
            assertThat(env.executeTrino(verifySql)).hasSameRowsAs(expectedResult);
            assertThat(env.executeHive(verifySql)).hasSameRowsAs(expectedResult);
        }
        finally {
            env.executeHiveUpdate("DROP TABLE IF EXISTS " + targetTable);
        }
    }

    @Test
    @Timeout(value = TEST_TIMEOUT, unit = MILLISECONDS)
    void testMergeBucketedTarget(HiveTransactionalEnvironment env)
    {
        String targetTable = "test_merge_bucketed_" + randomNameSuffix();
        try {
            env.executeTrinoUpdate(
                    "CREATE TABLE %s (id INT, val VARCHAR, bucket_key INT) WITH (transactional = true, bucketed_by = ARRAY['bucket_key'], bucket_count = 4)"
                            .formatted(targetTable));
            env.executeTrinoUpdate("INSERT INTO %s VALUES (1, 'a', 1), (2, 'b', 2), (3, 'c', 3)".formatted(targetTable));

            // Delete row 1, update row 2 into a different bucket, and insert row 4
            env.executeTrinoUpdate(
                    """
                    MERGE INTO %s t
                    USING (VALUES (1, 'del', 1), (2, 'b_updated', 5), (4, 'd', 4)) AS s(id, val, bucket_key)
                    ON t.id = s.id
                    WHEN MATCHED AND s.val = 'del' THEN DELETE
                    WHEN MATCHED THEN UPDATE SET val = s.val, bucket_key = s.bucket_key
                    WHEN NOT MATCHED THEN INSERT (id, val, bucket_key) VALUES (s.id, s.val, s.bucket_key)
                    """.formatted(targetTable));

            String verifySql = "SELECT id, val, bucket_key FROM " + targetTable;
            assertThat(env.executeTrino(verifySql)).containsOnly(
                    row(2, "b_updated", 5),
                    row(3, "c", 3),
                    row(4, "d", 4));
            assertThat(env.executeHive(verifySql)).containsOnly(
                    row(2, "b_updated", 5),
                    row(3, "c", 3),
                    row(4, "d", 4));
        }
        finally {
            env.executeHiveUpdate("DROP TABLE IF EXISTS " + targetTable);
        }
    }

    @Test
    @Timeout(value = TEST_TIMEOUT, unit = MILLISECONDS)
    void testMergeOriginalFilesTarget(HiveTransactionalEnvironment env)
    {
        String targetTable = "test_merge_original_files_" + randomNameSuffix();
        try {
            env.executeTrinoUpdate(format("CREATE TABLE %s WITH (transactional=true) AS TABLE tpch.tiny.region", targetTable));

            assertThatThrownBy(() -> env.executeTrinoUpdate(format("MERGE INTO %s r USING tpch.tiny.nation n", targetTable) +
                    "    ON r.regionkey = n.regionkey" +
                    "    WHEN MATCHED" +
                    "        THEN UPDATE SET comment = n.comment"))
                    .hasMessageMatching(".*One MERGE target table row matched more than one source row.*");

            env.executeTrinoUpdate(format("MERGE INTO %s r USING tpch.tiny.nation n", targetTable) +
                    "    ON r.regionkey = n.regionkey AND n.name = 'FRANCE'" +
                    "    WHEN MATCHED" +
                    "        THEN UPDATE SET name = 'EUROPEAN'");

            String verifySql = "SELECT name FROM %s WHERE name LIKE('EU%%')".formatted(targetTable);
            assertThat(env.executeTrino(verifySql)).containsOnly(row("EUROPEAN"));
            assertThat(env.executeHive(verifySql)).containsOnly(row("EUROPEAN"));
        }
        finally {
            env.executeHiveUpdate("DROP TABLE IF EXISTS " + targetTable);
        }
    }
}
