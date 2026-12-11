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

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import io.trino.spi.connector.ConnectorSession;
import io.trino.spi.session.PropertyMetadata;
import io.trino.testing.AbstractTestQueryFramework;
import io.trino.testing.QueryRunner;
import io.trino.tpch.TpchTable;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.parallel.Execution;

import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;

import static io.trino.plugin.jdbc.H2QueryRunner.createH2QueryRunner;
import static io.trino.plugin.jdbc.JdbcModule.bindColumnPropertiesProvider;
import static io.trino.spi.session.PropertyMetadata.stringProperty;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.fail;
import static org.junit.jupiter.api.parallel.ExecutionMode.SAME_THREAD;

@Execution(SAME_THREAD)
final class TestJdbcColumnProperties
        extends AbstractTestQueryFramework
{
    private Runnable onGetColumnProperties = () -> {};

    @Override
    protected QueryRunner createQueryRunner()
            throws Exception
    {
        TestingH2JdbcModule module = new TestingH2JdbcModule((config, connectionFactory, queryBuilder, identifierMapping) -> new TestingH2JdbcClient(config, connectionFactory, queryBuilder, identifierMapping)
        {
            @Override
            public Map<String, Map<String, Object>> getColumnProperties(ConnectorSession session, JdbcTableHandle tableHandle, List<JdbcColumnHandle> columns)
            {
                onGetColumnProperties.run();
                return ImmutableMap.of("name", ImmutableMap.of("remote_type", "VARCHAR(25)"));
            }
        });
        return createH2QueryRunner(
                ImmutableList.of(TpchTable.NATION),
                TestingH2JdbcModule.createProperties(),
                binder -> {
                    binder.install(module);
                    bindColumnPropertiesProvider(binder, TestingColumnProperties.class);
                });
    }

    @Test
    void testGetColumnPropertiesIsNotCalledForSelect()
    {
        onGetColumnProperties = () -> fail("Unexpected call of: getColumnProperties");
        assertQuerySucceeds("SELECT * FROM nation");
        assertQuerySucceeds("SELECT name FROM nation");
    }

    @Test
    void testShowCreateTable()
    {
        AtomicInteger counter = new AtomicInteger();
        onGetColumnProperties = counter::incrementAndGet;
        assertThat((String) computeScalar("SHOW CREATE TABLE nation"))
                .contains("name varchar(25) WITH (remote_type = 'VARCHAR(25)')")
                .contains("regionkey bigint,");
        assertThat(counter.get()).isOne();
    }

    private static class TestingColumnProperties
            implements ColumnPropertiesProvider
    {
        @Override
        public List<PropertyMetadata<?>> getColumnProperties()
        {
            return ImmutableList.of(stringProperty("remote_type", "Remote column type", null, false));
        }
    }
}
