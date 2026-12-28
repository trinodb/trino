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
package io.trino.plugin.jdbc;

import io.trino.spi.TrinoException;
import io.trino.spi.connector.ConnectorSession;
import io.trino.testing.AbstractTestQueryFramework;
import io.trino.testing.DistributedQueryRunner;
import io.trino.testing.QueryRunner;
import io.trino.testing.services.junit.SequentialMethods;
import org.junit.jupiter.api.Test;

import java.util.Set;
import java.util.concurrent.atomic.AtomicInteger;

import static io.trino.plugin.jdbc.H2QueryRunner.createSession;
import static io.trino.plugin.jdbc.JdbcErrorCode.JDBC_ERROR;
import static org.assertj.core.api.Assertions.assertThat;

@SequentialMethods // the failure injection state is shared by all tests
public final class TestJdbcFinishRetry
        extends AbstractTestQueryFramework
{
    private final AtomicInteger finishInsertCalls = new AtomicInteger();
    private final AtomicInteger failedDrops = new AtomicInteger();

    @Override
    protected QueryRunner createQueryRunner()
            throws Exception
    {
        TestingH2JdbcModule module = new TestingH2JdbcModule((config, connectionFactory, queryBuilder, identifierMapping) -> new TestingH2JdbcClient(config, connectionFactory, queryBuilder, identifierMapping)
        {
            @Override
            public boolean supportsRetries()
            {
                return true;
            }

            @Override
            public void finishInsertTable(ConnectorSession session, JdbcOutputTableHandle handle, Set<Long> pageSinkIds)
            {
                finishInsertCalls.incrementAndGet();
                super.finishInsertTable(session, handle, pageSinkIds);
            }

            @Override
            protected void dropTable(ConnectorSession session, RemoteTableName remoteTableName, boolean temporaryTable)
            {
                if (temporaryTable && finishInsertCalls.get() == 1) {
                    failedDrops.incrementAndGet();
                    throw new TrinoException(JDBC_ERROR, "Failed to drop temporary table");
                }
                super.dropTable(session, remoteTableName, temporaryTable);
            }
        });

        return DistributedQueryRunner.builder(createSession())
                .setWorkerCount(0)
                .addExtraProperty("retry-policy", "TASK")
                .addExtraProperty("retry-initial-delay", "0s")
                .withExchange("filesystem")
                .setAdditionalSetup(queryRunner -> {
                    queryRunner.installPlugin(new JdbcPlugin("base_jdbc", () -> module));
                    queryRunner.createCatalog("jdbc", "base_jdbc", TestingH2JdbcModule.createProperties());
                    queryRunner.execute("CREATE SCHEMA jdbc.tpch");
                })
                .build();
    }

    @Test
    public void testInsertCommittedOnceWhenTemporaryTableDropFails()
    {
        assertUpdate("CREATE TABLE test_insert (x integer)");
        assertUpdate("INSERT INTO test_insert VALUES 1, 2, 3", 3);
        assertThat(query("SELECT x FROM test_insert")).matches("VALUES 1, 2, 3");
        assertThat(failedDrops.get()).isPositive();
        assertThat(finishInsertCalls.get()).isEqualTo(1);
    }
}
