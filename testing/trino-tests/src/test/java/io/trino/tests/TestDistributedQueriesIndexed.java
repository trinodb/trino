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

import io.trino.Session.SessionBuilder;
import io.trino.testing.AbstractTestIndexedQueries;
import io.trino.testing.DistributedQueryRunner;
import io.trino.testing.QueryRunner;
import io.trino.testing.tpch.IndexedTpchPlugin;

import static io.trino.execution.v2.V2SessionProperties.V2_EXECUTION_ENABLED;
import static io.trino.plugin.tpch.TpchMetadata.TINY_SCHEMA_NAME;
import static io.trino.sql.planner.v2.V2OptimizerSessionProperties.V2_OPTIMIZER_ENABLED;
import static io.trino.testing.TestingSession.testSessionBuilder;

public class TestDistributedQueriesIndexed
        extends AbstractTestIndexedQueries
{
    @Override
    protected QueryRunner createQueryRunner()
            throws Exception
    {
        return createQueryRunner(false);
    }

    protected static QueryRunner createQueryRunner(boolean v2Optimizer)
            throws Exception
    {
        SessionBuilder session = testSessionBuilder()
                .setCatalog("tpch_indexed")
                .setSchema(TINY_SCHEMA_NAME);

        if (v2Optimizer) {
            session.setSystemProperty(V2_EXECUTION_ENABLED, "false");
            session.setSystemProperty(V2_OPTIMIZER_ENABLED, "true");
        }
        QueryRunner queryRunner = DistributedQueryRunner.builder(session.build())
                .addExtraProperty("experimental.v2-execution-enabled", String.valueOf(v2Optimizer))
                .build();

        queryRunner.installPlugin(new IndexedTpchPlugin(INDEX_SPEC));
        queryRunner.createCatalog("tpch_indexed", "tpch_indexed");
        return queryRunner;
    }
}
