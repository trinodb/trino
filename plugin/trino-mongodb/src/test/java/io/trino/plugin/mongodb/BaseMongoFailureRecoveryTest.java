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
package io.trino.plugin.mongodb;

import com.google.inject.Module;
import io.trino.operator.RetryPolicy;
import io.trino.testing.BaseFailureRecoveryTest;
import io.trino.testing.QueryRunner;
import io.trino.testing.sql.TestTable;
import io.trino.tpch.TpchTable;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Map;

import static io.trino.spi.connector.ConnectorMetadata.MODIFYING_ROWS_MESSAGE;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.junit.jupiter.api.Assumptions.abort;

public abstract class BaseMongoFailureRecoveryTest
        extends BaseFailureRecoveryTest
{
    public BaseMongoFailureRecoveryTest(RetryPolicy retryPolicy)
    {
        super(retryPolicy);
    }

    @Override
    protected QueryRunner createQueryRunner(
            List<TpchTable<?>> requiredTpchTables,
            Map<String, String> configProperties,
            Map<String, String> coordinatorProperties,
            Module failureInjectionModule)
            throws Exception
    {
        return MongoQueryRunner.builder(closeAfterClass(new MongoServer()))
                .setExtraProperties(configProperties)
                .setCoordinatorProperties(coordinatorProperties)
                .withExchange("filesystem")
                .setAdditionalModule(failureInjectionModule)
                .setInitialTables(requiredTpchTables)
                .build();
    }

    @Test
    @Override
    protected void testAnalyzeTable()
    {
        try (TestTable table = newTrinoTable("test_analyze", "AS SELECT 1 AS id")) {
            assertThatThrownBy(() -> getQueryRunner().execute("ANALYZE " + table.getName()))
                    .hasMessageMatching("This connector does not support analyze");
        }
        abort("skipped");
    }

    @Test
    @Override
    protected void testDelete()
    {
        try (TestTable table = newTrinoTable("test_delete", "AS SELECT 1 AS id")) {
            // Predicate must not be pushed down, otherwise MongoDB handles the DELETE directly
            assertThatThrownBy(() -> getQueryRunner().execute("DELETE FROM " + table.getName() + " WHERE id % 2 = 0"))
                    .hasMessageContaining(MODIFYING_ROWS_MESSAGE);
        }
        abort("skipped");
    }

    @Test
    @Override
    protected void testDeleteWithSubquery()
    {
        try (TestTable table = newTrinoTable("test_delete_subquery", "AS SELECT 1 AS id")) {
            assertThatThrownBy(() -> getQueryRunner().execute("DELETE FROM " + table.getName() + " WHERE id IN (SELECT id FROM " + table.getName() + ")"))
                    .hasMessageContaining(MODIFYING_ROWS_MESSAGE);
        }
        abort("skipped");
    }

    @Test
    @Override
    protected void testMerge()
    {
        try (TestTable table = newTrinoTable("test_merge", "AS SELECT 1 AS id")) {
            assertThatThrownBy(() -> getQueryRunner().execute("MERGE INTO " + table.getName() + " t USING " + table.getName() + " s ON (t.id = s.id) WHEN MATCHED THEN DELETE"))
                    .hasMessageContaining(MODIFYING_ROWS_MESSAGE);
        }
        abort("skipped");
    }

    @Test
    @Override
    protected void testRefreshMaterializedView()
    {
        assertThatThrownBy(super::testRefreshMaterializedView)
                .hasMessageContaining("This connector does not support creating materialized views");
        abort("skipped");
    }

    @Test
    @Override
    protected void testUpdate()
    {
        try (TestTable table = newTrinoTable("test_update", "AS SELECT 1 AS id")) {
            assertThatThrownBy(() -> getQueryRunner().execute("UPDATE " + table.getName() + " SET id = 2 WHERE id = 1"))
                    .hasMessageContaining(MODIFYING_ROWS_MESSAGE);
        }
        abort("skipped");
    }

    @Test
    @Override
    protected void testUpdateWithSubquery()
    {
        try (TestTable table = newTrinoTable("test_update_subquery", "AS SELECT 1 AS id")) {
            assertThatThrownBy(() -> getQueryRunner().execute("UPDATE " + table.getName() + " SET id = 2 WHERE id IN (SELECT id FROM " + table.getName() + ")"))
                    .hasMessageContaining(MODIFYING_ROWS_MESSAGE);
        }
        abort("skipped");
    }

    @Override
    protected boolean areWriteRetriesSupported()
    {
        return true;
    }
}
