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

import io.trino.testing.containers.HdfsClient;
import io.trino.testing.containers.environment.ProductTest;
import io.trino.testing.containers.environment.RequiresEnvironment;
import io.trino.tests.product.TestGroup;
import org.junit.jupiter.api.Test;

import static io.trino.testing.TestingNames.randomNameSuffix;
import static io.trino.testing.containers.environment.QueryResultAssert.assertThat;
import static io.trino.testing.containers.environment.Row.row;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Smoke tests for external Hive tables in the Hive connector.
 */
@ProductTest
@RequiresEnvironment(HiveBasicEnvironment.class)
@TestGroup.HdfsNoImpersonation
class TestExternalHiveTable
{
    @Test
    void testExternalPartitionedTableStatsAndDelete(HiveBasicEnvironment env)
    {
        String sourceTable = "nation_partitioned_source_" + randomNameSuffix();
        String externalTable = "external_partitioned_target_" + randomNameSuffix();
        String location = "/tmp/" + externalTable;
        HdfsClient hdfsClient = env.createHdfsClient();

        try {
            env.executeTrinoUpdate(
                    """
                    CREATE TABLE hive.default.%s (
                        p_nationkey BIGINT,
                        p_name VARCHAR(25),
                        p_comment VARCHAR(152),
                        p_regionkey BIGINT
                    ) WITH (partitioned_by = ARRAY['p_regionkey'])
                    """.formatted(sourceTable));
            env.executeTrinoUpdate(
                    "INSERT INTO hive.default.%s SELECT nationkey, name, comment, regionkey FROM tpch.tiny.nation WHERE regionkey IN (1, 2)".formatted(sourceTable));

            env.executeHiveUpdate("CREATE EXTERNAL TABLE %s LIKE %s LOCATION '%s'".formatted(externalTable, sourceTable, location));
            env.executeHiveUpdate("INSERT INTO TABLE %s PARTITION (p_regionkey=1) SELECT p_nationkey, p_name, p_comment FROM %s WHERE p_regionkey=1".formatted(externalTable, sourceTable));
            env.executeHiveUpdate("INSERT INTO TABLE %s PARTITION (p_regionkey=2) SELECT p_nationkey, p_name, p_comment FROM %s WHERE p_regionkey=2".formatted(externalTable, sourceTable));

            env.executeHiveUpdate("ANALYZE TABLE %s PARTITION (p_regionkey) COMPUTE STATISTICS".formatted(externalTable));
            env.executeHiveUpdate("ANALYZE TABLE %s PARTITION (p_regionkey) COMPUTE STATISTICS FOR COLUMNS".formatted(externalTable));
            env.executeTrinoUpdate("CALL system.flush_metadata_cache()");
            assertThat(env.executeTrino("SHOW STATS FOR " + externalTable)).containsOnly(
                    row("p_nationkey", null, 5.0, 0.0, null, "1", "24"),
                    row("p_name", 69.0, 5.0, 0.0, null, null, null),
                    row("p_comment", 852.0, 5.0, 0.0, null, null, null),
                    row("p_regionkey", null, 2.0, 0.0, null, "1", "2"),
                    row(null, null, null, null, 10.0, null, null));

            // Drop stats before running Trino ANALYZE so SHOW STATS verifies Trino recomputed them
            env.executeTrinoUpdate("CALL system.drop_stats('default', '%s')".formatted(externalTable));
            assertThat(env.executeTrino("SHOW STATS FOR " + externalTable)).containsOnly(
                    row("p_nationkey", null, null, null, null, null, null),
                    row("p_name", null, null, null, null, null, null),
                    row("p_comment", null, null, null, null, null, null),
                    row("p_regionkey", null, 2.0, 0.0, null, "1", "2"),
                    row(null, null, null, null, null, null, null));

            assertThat(env.executeTrino("ANALYZE hive.default." + externalTable)).containsExactlyInOrder(row(10L));
            assertThat(env.executeTrino("SHOW STATS FOR " + externalTable)).containsOnly(
                    row("p_nationkey", null, 5.0, 0.0, null, "1", "24"),
                    row("p_name", 69.0, 5.0, 0.0, null, null, null),
                    row("p_comment", 852.0, 5.0, 0.0, null, null, null),
                    row("p_regionkey", null, 2.0, 0.0, null, "1", "2"),
                    row(null, null, null, null, 10.0, null, null));

            assertThatThrownBy(() -> env.executeTrinoUpdate("INSERT INTO hive.default.%s SELECT * FROM hive.default.%s".formatted(externalTable, sourceTable)))
                    .hasMessageContaining("Cannot write to non-managed Hive table");
            assertThatThrownBy(() -> env.executeTrinoUpdate("DELETE FROM hive.default.%s WHERE p_name IS NOT NULL".formatted(externalTable)))
                    .hasMessageContaining("Modifying Hive table rows is only supported for transactional tables");

            env.executeTrinoUpdate("DELETE FROM hive.default.%s WHERE p_regionkey = 1".formatted(externalTable));
            assertThat(env.executeTrino("SELECT count(*) FROM " + externalTable + " WHERE p_regionkey = 1"))
                    .containsExactlyInOrder(row(0L));
            assertThat(env.executeTrino("SELECT count(*) FROM " + externalTable + " WHERE p_regionkey = 2"))
                    .containsExactlyInOrder(row(5L));
        }
        finally {
            env.executeHiveUpdate("DROP TABLE IF EXISTS " + externalTable);
            env.executeTrinoUpdate("DROP TABLE IF EXISTS hive.default." + sourceTable);
            hdfsClient.delete(location);
        }
    }
}
