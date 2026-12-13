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
package io.trino.tests.product;

import io.trino.testing.containers.environment.ProductTest;
import io.trino.testing.containers.environment.RequiresEnvironment;
import io.trino.tests.product.suite.SuiteTag;
import org.junit.jupiter.api.Test;

import java.util.List;

import static io.trino.testing.TestingNames.randomNameSuffix;
import static io.trino.testing.containers.environment.QueryResultAssert.assertThat;
import static io.trino.testing.containers.environment.Row.row;
import static io.trino.tests.product.ConfiguredFeatures.assertConnectors;
import static java.sql.Types.VARCHAR;
import static org.assertj.core.api.Assertions.assertThat;

@ProductTest
@RequiresEnvironment(AllConnectorsSmokeEnvironment.class)
@TestGroup.ConfiguredFeatures
@SuiteTag.AllConnectorsSmoke
class TestConfiguredFeatures
{
    @Test
    void selectConfiguredConnectors(AllConnectorsSmokeEnvironment env)
    {
        assertThat(env.getConfiguredConnectors()).isNotEmpty();
        assertConnectors(env, env.getConfiguredConnectors());
    }

    @Test
    void testBlackHoleConnector(AllConnectorsSmokeEnvironment env)
    {
        String tableName = "blackhole.default.nation_" + randomNameSuffix();
        assertThat(env.executeTrinoUpdate("CREATE TABLE " + tableName + " AS SELECT * FROM tpch.tiny.nation"))
                .isEqualTo(25);
        try {
            assertThat(env.executeTrinoUpdate("INSERT INTO " + tableName + " SELECT * FROM tpch.tiny.nation"))
                    .isEqualTo(25);
            assertThat(env.executeTrino("SELECT * FROM " + tableName))
                    .hasNoRows();
        }
        finally {
            env.executeTrinoUpdate("DROP TABLE " + tableName);
        }
    }

    @Test
    void testTeradataFunctions(AllConnectorsSmokeEnvironment env)
    {
        assertThat(env.executeTrino("SELECT index('high', 'ig'), to_char(TIMESTAMP '1988-04-08 14:15:16 +02:09', 'yyyy/mm/dd;hh24:mi:ss')"))
                .containsOnly(row(2, "1988/04/08;14:15:16"));
    }

    @Test
    void testJmxConnector(AllConnectorsSmokeEnvironment env)
    {
        assertThat(env.executeTrino("SELECT node, vmname, vmversion FROM jmx.current.\"java.lang:type=runtime\""))
                .hasColumns(List.of(VARCHAR, VARCHAR, VARCHAR))
                .hasAnyRows();
    }

    @Test
    void testTpcdsConnector(AllConnectorsSmokeEnvironment env)
    {
        assertThat(env.executeTrino("SELECT count(*) FROM tpcds.tiny.call_center"))
                .containsOnly(row(2L));
    }
}
