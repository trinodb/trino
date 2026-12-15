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

import io.trino.testing.QueryRunner;
import org.junit.jupiter.api.Test;

import static io.trino.testing.TestingNames.randomNameSuffix;

public class TestHiveConnectorTest
        extends BaseHiveConnectorTest
{
    @Override
    protected QueryRunner createQueryRunner()
            throws Exception
    {
        return createHiveQueryRunner(HiveQueryRunner.builder());
    }

    @Test
    public void testPredicatePushdownWithLambdaExpression()
    {
        String table = "test_predicate_pushdown_" + randomNameSuffix();

        assertUpdate(
                """
                CREATE TABLE %s (v, k)
                WITH (partitioned_by = ARRAY['k'])
                AS (VALUES ('value', 'key'))
                """.formatted(table),
                1);

        try {
            assertQuery(
                    """
                    SELECT *
                    FROM %s
                    WHERE k = 'key' AND regexp_replace(v, '(.*)', x -> x[1]) IS NOT NULL
                    """.formatted(table),
                    "VALUES ('value', 'key')");
        }
        finally {
            assertUpdate("DROP TABLE " + table);
        }
    }

    @Test
    public void testRegisterAndUnregisterPartitionValidation()
    {
        String schema = getSession().getSchema().orElseThrow();
        String location = "local:///non_existing_partition_" + randomNameSuffix();
        String tableName = "test_register_validation_" + randomNameSuffix();
        String unpartitionedTable = "test_unpartitioned_for_register_" + randomNameSuffix();
        String viewName = "test_view_for_register_" + randomNameSuffix();
        try {
            assertUpdate("CREATE TABLE %s (val int, part varchar) WITH (partitioned_by = ARRAY['part'])".formatted(tableName));
            assertUpdate("INSERT INTO %s VALUES (1, 'first')".formatted(tableName), 1);

            assertQueryFails(
                    "CALL system.unregister_partition('%s', 'missing_table_%s', ARRAY['part'], ARRAY['first'])".formatted(schema, randomNameSuffix()),
                    "Table '.*' not found");
            assertQueryFails(
                    "CALL system.register_partition('%s', 'missing_table_%s', ARRAY['part'], ARRAY['first'], '%s')".formatted(schema, randomNameSuffix(), location),
                    "Table '.*' not found");
            assertQueryFails(
                    "CALL system.unregister_partition('%s', '%s', ARRAY['wrong_col'], ARRAY['first'])".formatted(schema, tableName),
                    "Provided partition column names do not match actual partition column names: \\[part\\]");
            assertQueryFails(
                    "CALL system.register_partition('%s', '%s', ARRAY['wrong_col'], ARRAY['first'], '%s')".formatted(schema, tableName, location),
                    "Provided partition column names do not match actual partition column names: \\[part\\]");
            assertQueryFails(
                    "CALL system.register_partition('%s', '%s', ARRAY['part'], ARRAY['first'], '%s')".formatted(schema, tableName, location),
                    "Partition \\[part=first\\] is already registered with location .*");
            assertQueryFails(
                    "CALL system.register_partition('%s', '%s', ARRAY['part'], ARRAY['missing'], '%s')".formatted(schema, tableName, location),
                    "Partition location does not exist: .*");

            assertUpdate("CREATE TABLE " + unpartitionedTable + " (val int)");
            assertUpdate("CREATE VIEW " + viewName + " AS SELECT val, part FROM " + tableName);

            assertQueryFails(
                    "CALL system.unregister_partition('%s', '%s', ARRAY['part'], ARRAY['first'])".formatted(schema, unpartitionedTable),
                    "Table is not partitioned: .*");
            assertQueryFails(
                    "CALL system.register_partition('%s', '%s', ARRAY['part'], ARRAY['first'], '%s')".formatted(schema, unpartitionedTable, location),
                    "Table is not partitioned: .*");
            assertQueryFails(
                    "CALL system.unregister_partition('%s', '%s', ARRAY['part'], ARRAY['first'])".formatted(schema, viewName),
                    "Table is a view: .*");
            assertQueryFails(
                    "CALL system.register_partition('%s', '%s', ARRAY['part'], ARRAY['first'], '%s')".formatted(schema, viewName, location),
                    "Table is a view: .*");
        }
        finally {
            assertUpdate("DROP VIEW IF EXISTS " + viewName);
            assertUpdate("DROP TABLE IF EXISTS " + unpartitionedTable);
            assertUpdate("DROP TABLE IF EXISTS " + tableName);
        }
    }
}
