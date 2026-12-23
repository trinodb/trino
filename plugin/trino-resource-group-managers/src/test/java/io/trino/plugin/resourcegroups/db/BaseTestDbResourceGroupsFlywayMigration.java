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
package io.trino.plugin.resourcegroups.db;

import org.jdbi.v3.core.Jdbi;
import org.junit.jupiter.api.Test;

import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

public abstract class BaseTestDbResourceGroupsFlywayMigration
{
    private final TestingResourceGroupsDatabase database;
    private final Jdbi jdbi;

    protected BaseTestDbResourceGroupsFlywayMigration(TestingResourceGroupsDatabase.DatabaseType databaseType)
    {
        database = TestingResourceGroupsDatabase.create(databaseType);
        jdbi = database.createJdbi();
    }

    @Test
    public void testMigrationWithEmptyDatabase()
    {
        database.migrate();
        verifyResourceGroupsSchema(0);
    }

    @Test
    public void testMigrationWithNonEmptyDatabase()
    {
        jdbi.useHandle(handle -> {
            handle.execute("CREATE TABLE t1 (id INT)");
            handle.execute("CREATE TABLE t2 (id INT)");
        });
        database.migrate();
        verifyResourceGroupsSchema(0);
    }

    @Test
    public void testMigrationForConstraints()
    {
        database.migrate();
        jdbi.useHandle(handle -> {
            handle.execute("INSERT INTO resource_groups_global_properties VALUES ('cpu_quota_period', '1h')");
            handle.execute("INSERT INTO resource_groups_global_properties VALUES ('physical_data_scan_quota_period', '1h')");
        });
        verifyResourceGroupsSchema(2);
    }

    private void verifyResourceGroupsSchema(int expectedPropertiesCount)
    {
        verifyResultSetCount("SELECT name FROM resource_groups_global_properties", expectedPropertiesCount);
        verifyResultSetCount("SELECT name FROM resource_groups", 0);
        verifyResultSetCount("SELECT user_regex FROM selectors", 0);
        verifyResultSetCount("SELECT environment FROM exact_match_source_selectors", 0);
    }

    private void verifyResultSetCount(String sql, int expectedCount)
    {
        List<String> results = jdbi.withHandle(handle ->
                handle.createQuery(sql).mapTo(String.class).list());
        assertThat(results).hasSize(expectedCount);
    }
}
