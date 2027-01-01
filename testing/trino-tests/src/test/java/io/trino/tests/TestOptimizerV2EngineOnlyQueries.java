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
package io.trino.tests;

import com.google.common.collect.ImmutableMap;
import io.trino.connector.MockConnectorFactory;
import io.trino.connector.MockConnectorPlugin;
import io.trino.plugin.memory.MemoryQueryRunner;
import io.trino.testing.AbstractDistributedEngineOnlyQueries;
import io.trino.testing.QueryRunner;
import org.intellij.lang.annotations.Language;

import static io.airlift.testing.Closeables.closeAllSuppress;
import static io.trino.execution.v2.V2SessionProperties.V2_EXECUTION_ENABLED;

/**
 * Runs queries that cover the whole SQL language with the V2 optimizer.
 */
final class TestOptimizerV2EngineOnlyQueries
        extends AbstractDistributedEngineOnlyQueries
{
    @Override
    protected QueryRunner createQueryRunner()
            throws Exception
    {
        QueryRunner queryRunner = MemoryQueryRunner.builder()
                .setInitialTables(REQUIRED_TPCH_TABLES)
                .setExtraProperties(ImmutableMap.of(
                        "experimental.v2-execution-enabled", "true",
                        "v2-optimizer.enabled", "true"))
                .amendSession(session -> session.setSystemProperty(V2_EXECUTION_ENABLED, "false"))
                .build();
        try {
            queryRunner.getCoordinator().getSessionPropertyManager().addSystemSessionProperties(TEST_SYSTEM_PROPERTIES);
            queryRunner.installPlugin(new MockConnectorPlugin(MockConnectorFactory.builder()
                    .withSessionProperties(TEST_CATALOG_PROPERTIES)
                    .build()));
            queryRunner.createCatalog(TESTING_CATALOG, "mock");
        }
        catch (RuntimeException e) {
            throw closeAllSuppress(e, queryRunner);
        }
        return queryRunner;
    }

    @Override
    protected void assertUnsupportedCorrelatedSubquery(@Language("SQL") String sql)
    {
        switch (sql) {
            case "SELECT name FROM nation n WHERE 'AFRICA' = (SELECT n.name FROM region WHERE regionkey > n.regionkey)" -> assertQueryFails(sql, "Scalar sub-query has returned multiple rows");
            // The plan compares all pairs of rows
            case "SELECT * FROM lineitem l1 JOIN lineitem l2 ON l1.orderkey IN (SELECT l2.orderkey)" -> assertQuery(sql.replace("lineitem", "(SELECT * FROM lineitem WHERE orderkey < 100)"));
            // H2 cannot run these
            case "SELECT * FROM region r, LATERAL (SELECT r.* WHERE false)" -> assertQuery(sql, "SELECT *, * FROM region WHERE false");
            case "SELECT * FROM region r, LATERAL (SELECT r.* WHERE r.name = 'ASIA')" -> assertQuery(sql, "SELECT *, * FROM region WHERE name = 'ASIA'");
            case "SELECT * FROM lineitem l WHERE (SELECT * FROM (SELECT 1 IN (SELECT 2 * l.orderkey)))" -> assertQuery(sql, "SELECT * FROM lineitem WHERE 1 = 2 * orderkey");
            case "SELECT (SELECT l3.* FROM lineitem l2 CROSS JOIN (SELECT l1.orderkey) l3 LIMIT 1) FROM lineitem l1" -> assertQuery(sql, "SELECT orderkey FROM lineitem");
            case "SELECT count(*) FROM nation n WHERE (SELECT avg(a) FROM (SELECT count(*) FROM region r WHERE n.regionkey = r.regionkey) t(a)) > 1" -> assertQuery(sql, "SELECT 0");
            default -> assertQuery(sql);
        }
    }
}
