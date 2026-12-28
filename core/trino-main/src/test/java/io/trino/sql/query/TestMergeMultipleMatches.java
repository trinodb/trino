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
package io.trino.sql.query;

import com.google.common.collect.ImmutableMap;
import io.trino.connector.MockConnectorFactory;
import io.trino.connector.MockConnectorPlugin;
import io.trino.connector.MockConnectorTableHandle;
import io.trino.spi.connector.SchemaTableName;
import io.trino.testing.QueryRunner;
import io.trino.testing.StandaloneQueryRunner;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;

import static io.trino.SessionTestUtils.TEST_SESSION;
import static io.trino.connector.MockConnectorEntities.TPCH_NATION_DATA;
import static io.trino.connector.MockConnectorEntities.TPCH_NATION_SCHEMA;
import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.TestInstance.Lifecycle.PER_CLASS;

@TestInstance(PER_CLASS)
final class TestMergeMultipleMatches
{
    private final QueryAssertions assertions;

    public TestMergeMultipleMatches()
    {
        QueryRunner runner = new StandaloneQueryRunner(TEST_SESSION);

        runner.installPlugin(new MockConnectorPlugin(MockConnectorFactory.builder()
                .withGetTableHandle((_, schemaTableName) -> new MockConnectorTableHandle(schemaTableName))
                .withGetColumns(schemaTableName -> {
                    if (schemaTableName.equals(new SchemaTableName("tiny", "nation"))) {
                        return TPCH_NATION_SCHEMA;
                    }
                    throw new UnsupportedOperationException();
                })
                .withData(schemaTableName -> {
                    if (schemaTableName.equals(new SchemaTableName("tiny", "nation"))) {
                        return TPCH_NATION_DATA;
                    }
                    throw new UnsupportedOperationException();
                })
                .build()));
        runner.createCatalog("mock", "mock", ImmutableMap.of());

        assertions = new QueryAssertions(runner);
    }

    @AfterAll
    void teardown()
    {
        assertions.close();
    }

    @Test
    void testSourceRowsMatchingOneTargetRow()
    {
        // the two source rows change the target row through different merge cases
        assertThat(assertions.query(
                """
                MERGE INTO mock.tiny.nation USING (VALUES (1, 'a'), (1, 'b')) t(key, value) ON nationkey = key
                WHEN MATCHED AND value = 'a' THEN UPDATE SET name = value
                WHEN MATCHED THEN UPDATE SET comment = value
                """))
                .failure().hasMessage("One MERGE target table row matched more than one source row");

        assertThat(assertions.query(
                """
                MERGE INTO mock.tiny.nation USING (VALUES (1, 'a'), (1, 'b')) t(key, value) ON nationkey = key
                WHEN MATCHED AND value = 'a' THEN UPDATE SET name = value
                WHEN MATCHED THEN DELETE
                """))
                .failure().hasMessage("One MERGE target table row matched more than one source row");

        // source rows that match no merge case do not change the target row
        assertThat(assertions.query(
                """
                MERGE INTO mock.tiny.nation USING (VALUES (1, 'a'), (1, 'b'), (1, 'c')) t(key, value) ON nationkey = key
                WHEN MATCHED AND value = 'a' THEN UPDATE SET name = value
                """))
                .matches("SELECT BIGINT '1'");
    }
}
