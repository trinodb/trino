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
package io.trino.plugin.druid;

import io.trino.testing.QueryRunner;

public class TestDruidJdbcDriverTypeMapping
        extends TestDruidTypeMapping
{
    @Override
    protected QueryRunner createQueryRunner()
            throws Exception
    {
        // Druid 32.0.0 to 38.x end SQL responses with HTTP trailers, which the JDK HTTP client used by the driver rejects since JDK 25.0.5
        druidServer = new TestingDruidServer("apache/druid:39.0.0");
        return DruidQueryRunner.builder(druidServer)
                .addConnectorProperty("connection-url", druidServer.getDruidJdbcDriverUrl())
                .build();
    }
}
