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
package io.trino.plugin.iceberg;

import io.trino.Session;
import io.trino.testing.AbstractTestQueryFramework;
import io.trino.testing.QueryRunner;
import org.junit.jupiter.api.Test;

import static io.trino.SystemSessionProperties.ENABLE_DYNAMIC_FILTERING;
import static io.trino.plugin.iceberg.IcebergQueryRunner.ICEBERG_CATALOG;
import static io.trino.testing.TestingNames.randomNameSuffix;
import static org.assertj.core.api.Assertions.assertThat;

/// Iceberg compares strings by code point and does not declare `COLLATED_PREDICATES`, so a filter
/// under a collation stays in Trino: only the engine prunes with it, by evaluating it on identity
/// partition values, and it returns every string equal under the collation, while a filter on the
/// strings themselves still prunes.
public class TestIcebergCollatedPredicates
        extends AbstractTestQueryFramework
{
    @Override
    protected QueryRunner createQueryRunner()
            throws Exception
    {
        return IcebergQueryRunner.builder().build();
    }

    @Test
    public void testIdentityPartitioning()
    {
        // the engine evaluates the filter on identity partition values, under the collation
        testPartitioning("'name'", true, 2);
    }

    @Test
    public void testBucketPartitioning()
    {
        testPartitioning("'bucket(name, 4)'", false, 3);
    }

    @Test
    public void testTruncatePartitioning()
    {
        testPartitioning("'truncate(name, 1)'", true, 3);
    }

    @Test
    public void testMixedKeyJoinPrunesByOrdinaryKey()
    {
        // a dynamic filter on the ordinary key prunes partitions, while the collated key keeps
        // every string equal under the collation, with dynamic filtering on and off
        String fact = "test_collated_join_fact_" + randomNameSuffix();
        String dimension = "test_collated_join_dimension_" + randomNameSuffix();
        assertUpdate("CREATE TABLE %s (name varchar, id bigint) WITH (partitioning = ARRAY['id'])".formatted(fact));
        assertUpdate("CREATE TABLE %s (name varchar, id bigint)".formatted(dimension));
        try {
            assertUpdate("INSERT INTO %s VALUES ('Alice', 1), ('ALICE', 1), ('Bob', 2), ('Carol', 3)".formatted(fact), 4);
            assertUpdate("INSERT INTO %s VALUES ('alice', 1)".formatted(dimension), 1);
            String query = "SELECT f.name FROM %s f JOIN %s d ON f.name COLLATE unicode_ci = d.name AND f.id = d.id".formatted(fact, dimension);
            long[] positions = new long[2];
            for (boolean dynamicFiltering : new boolean[] {true, false}) {
                Session session = Session.builder(getSession())
                        .setSystemProperty(ENABLE_DYNAMIC_FILTERING, String.valueOf(dynamicFiltering))
                        .setCatalogSessionProperty(ICEBERG_CATALOG, "dynamic_filtering_wait_timeout", "1m")
                        .build();
                int run = dynamicFiltering ? 0 : 1;
                assertQueryStats(
                        session,
                        query,
                        stats -> positions[run] = stats.getPhysicalInputPositions(),
                        result -> assertThat(result.getOnlyColumnAsSet()).containsExactlyInAnyOrder("Alice", "ALICE"));
            }
            assertThat(positions[0]).isLessThan(positions[1]);
        }
        finally {
            assertUpdate("DROP TABLE " + fact);
            assertUpdate("DROP TABLE " + dimension);
        }
    }

    private void testPartitioning(String partitioning, boolean prunesByValue, long collatedPositions)
    {
        String table = "test_collated_pruning_" + randomNameSuffix();
        assertUpdate("CREATE TABLE %s (name varchar, id bigint) WITH (partitioning = ARRAY[%s])".formatted(table, partitioning));
        try {
            // one file for each row
            assertUpdate("INSERT INTO %s VALUES ('Alice', 1)".formatted(table), 1);
            assertUpdate("INSERT INTO %s VALUES ('ALICE', 2)".formatted(table), 1);
            assertUpdate("INSERT INTO %s VALUES ('Bob', 3)".formatted(table), 1);

            assertQueryStats(
                    getSession(),
                    "SELECT id FROM %s WHERE name COLLATE unicode_ci = 'alice'".formatted(table),
                    stats -> assertThat(stats.getPhysicalInputPositions()).isEqualTo(collatedPositions),
                    result -> assertThat(result.getOnlyColumnAsSet()).containsExactlyInAnyOrder(1L, 2L));
            assertQueryStats(
                    getSession(),
                    "SELECT id FROM %s WHERE name COLLATE unicode_ci IN ('ALICE', 'bob')".formatted(table),
                    stats -> assertThat(stats.getPhysicalInputPositions()).isEqualTo(3),
                    result -> assertThat(result.getOnlyColumnAsSet()).containsExactlyInAnyOrder(1L, 2L, 3L));
            assertQueryStats(
                    getSession(),
                    "SELECT id FROM %s WHERE name = 'Alice'".formatted(table),
                    stats -> {
                        if (prunesByValue) {
                            assertThat(stats.getPhysicalInputPositions()).isLessThan(3);
                        }
                    },
                    result -> assertThat(result.getOnlyColumnAsSet()).containsExactly(1L));
        }
        finally {
            assertUpdate("DROP TABLE " + table);
        }
    }
}
