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
import io.trino.testing.containers.environment.Row;
import io.trino.tests.product.TestGroup;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.util.List;
import java.util.stream.Collectors;
import java.util.stream.IntStream;

import static com.google.common.collect.ImmutableList.toImmutableList;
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

            String originalInsertFirstHalf = IntStream.range(1, targetCustomerCount / 2)
                    .mapToObj(i -> format("('joe_%s', %s, %s, 'jan_%s', '%s Poe Ct')", i, 1000, 91000, i, i))
                    .collect(Collectors.joining(", "));
            String originalInsertSecondHalf = IntStream.range(targetCustomerCount / 2, targetCustomerCount)
                    .mapToObj(i -> format("('joe_%s', %s, %s, 'jan_%s', '%s Poe Ct')", i, 2000, 92000, i, i))
                    .collect(Collectors.joining(", "));

            env.executeTrinoUpdate(format("INSERT INTO %s (customer, purchases, zipcode, spouse, address) VALUES %s, %s", targetTable, originalInsertFirstHalf, originalInsertSecondHalf));

            String mergeSource = IntStream.range(1, targetCustomerCount * 3 / 2)
                    .mapToObj(i -> format("('joe_%s', %s, %s, 'jen_%s', '%s Poe Ct')", i, 5000, 85000, i, i))
                    .collect(Collectors.joining(", "));

            env.executeTrinoUpdate(format("MERGE INTO %s t USING (SELECT * FROM (VALUES %s)) AS s(customer, purchases, zipcode, spouse, address)", targetTable, mergeSource) +
                    "    ON t.customer = s.customer" +
                    "    WHEN MATCHED AND t.zipcode = 91000 THEN DELETE" +
                    "    WHEN MATCHED AND s.zipcode = 85000 THEN UPDATE SET zipcode = 60000" +
                    "    WHEN NOT MATCHED THEN INSERT (customer, purchases, zipcode, spouse, address) VALUES(s.customer, s.purchases, s.zipcode, s.spouse, s.address)");

            String updatedExisting = IntStream.range(targetCustomerCount / 2, targetCustomerCount)
                    .mapToObj(i -> format("('joe_%s', %s, %s, 'jan_%s', '%s Poe Ct')", i, 2000, 60000, i, i))
                    .collect(Collectors.joining(", "));
            String insertedNew = IntStream.range(targetCustomerCount, targetCustomerCount * 3 / 2)
                    .mapToObj(i -> format("('joe_%s', %s, %s, 'jen_%s', '%s Poe Ct')", i, 5000, 85000, i, i))
                    .collect(Collectors.joining(", "));

            QueryResult expectedResult = env.executeTrino(format("SELECT * FROM (VALUES %s, %s) AS v(customer, purchases, zipcode, spouse, address)", updatedExisting, insertedNew));
            List<Row> expectedRows = expectedResult.rows().stream().map(Row::fromList).collect(toImmutableList());
            String verifySql = "SELECT customer, purchases, zipcode, spouse, address FROM " + targetTable;
            assertThat(env.executeTrino(verifySql)).containsOnly(expectedRows);
            assertThat(env.executeHive(verifySql)).containsOnly(expectedRows);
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
