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

import io.trino.filesystem.Location;
import io.trino.filesystem.TrinoFileSystem;
import io.trino.filesystem.TrinoFileSystemFactory;
import io.trino.spi.security.ConnectorIdentity;
import io.trino.testing.QueryRunner;
import org.junit.jupiter.api.Test;

import java.util.UUID;

import static io.trino.plugin.hive.TestingHiveUtils.getConnectorService;
import static io.trino.testing.TestingNames.randomNameSuffix;
import static java.lang.String.format;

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
            throws Exception
    {
        TrinoFileSystem fileSystem = getConnectorService(getQueryRunner(), TrinoFileSystemFactory.class)
                .create(ConnectorIdentity.ofUser("test"));
        String schema = getSession().getSchema().orElseThrow();
        Location tempDir = Location.of("local:///temp_register_validation_" + UUID.randomUUID());
        Location tableDir = tempDir.appendPath("table");
        Location firstPartition = tableDir.appendPath("part=first");
        fileSystem.createDirectory(firstPartition);

        String tableName = "test_register_validation_" + randomNameSuffix();
        String unpartitionedTable = "test_unpartitioned_for_register_" + randomNameSuffix();
        String viewName = "test_view_for_register_" + randomNameSuffix();
        try {
            assertUpdate(format(
                    "CREATE TABLE %s (dummy_col int, part varchar) WITH (partitioned_by = ARRAY['part'])",
                    tableName));
            assertUpdate(format("INSERT INTO %s VALUES (1, 'first')", tableName), 1);

            assertQueryFails(
                    format("CALL system.unregister_partition('%s', 'missing_table_%s', ARRAY['part'], ARRAY['first'])", schema, randomNameSuffix()),
                    "Table '.*' not found");
            assertQueryFails(
                    format("CALL system.register_partition('%s', 'missing_table_%s', ARRAY['part'], ARRAY['first'], '%s')", schema, randomNameSuffix(), firstPartition),
                    "Table '.*' not found");
            assertQueryFails(
                    format("CALL system.unregister_partition('%s', '%s', ARRAY['wrong_col'], ARRAY['first'])", schema, tableName),
                    "Provided partition column names do not match actual partition column names: \\[part\\]");
            assertQueryFails(
                    format("CALL system.register_partition('%s', '%s', ARRAY['wrong_col'], ARRAY['first'], '%s')", schema, tableName, firstPartition),
                    "Provided partition column names do not match actual partition column names: \\[part\\]");
            assertQueryFails(
                    format("CALL system.register_partition('%s', '%s', ARRAY['part'], ARRAY['first'], '%s')", schema, tableName, firstPartition),
                    "Partition \\[part=first\\] is already registered with location .*");
            assertQueryFails(
                    format("CALL system.register_partition('%s', '%s', ARRAY['part'], ARRAY['missing'], '%s/non_existing')", schema, tableName, firstPartition),
                    "Partition location does not exist: .*");

            assertUpdate("CREATE TABLE " + unpartitionedTable + " (val int)");
            assertUpdate("CREATE VIEW " + viewName + " AS SELECT dummy_col, part FROM " + tableName);

            assertQueryFails(
                    format("CALL system.unregister_partition('%s', '%s', ARRAY['part'], ARRAY['first'])", schema, unpartitionedTable),
                    "Table is not partitioned: .*");
            assertQueryFails(
                    format("CALL system.register_partition('%s', '%s', ARRAY['part'], ARRAY['first'], '%s')", schema, unpartitionedTable, firstPartition),
                    "Table is not partitioned: .*");
            assertQueryFails(
                    format("CALL system.unregister_partition('%s', '%s', ARRAY['part'], ARRAY['first'])", schema, viewName),
                    "Table is a view: .*");
            assertQueryFails(
                    format("CALL system.register_partition('%s', '%s', ARRAY['part'], ARRAY['first'], '%s')", schema, viewName, firstPartition),
                    "Table is a view: .*");
        }
        finally {
            assertUpdate("DROP VIEW IF EXISTS " + viewName);
            assertUpdate("DROP TABLE IF EXISTS " + unpartitionedTable);
            assertUpdate("DROP TABLE IF EXISTS " + tableName);
            fileSystem.deleteDirectory(tempDir);
        }
    }
}
