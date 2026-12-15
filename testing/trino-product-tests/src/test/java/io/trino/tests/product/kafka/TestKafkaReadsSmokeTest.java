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
package io.trino.tests.product.kafka;

import io.trino.testing.containers.environment.ProductTest;
import io.trino.testing.containers.environment.RequiresEnvironment;
import io.trino.tests.product.TestGroup;
import org.junit.jupiter.api.Test;

import java.nio.charset.StandardCharsets;
import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

@ProductTest
@RequiresEnvironment(KafkaBasicEnvironment.class)
@TestGroup.Kafka
@TestGroup.ProfileSpecificTests
class TestKafkaReadsSmokeTest
{
    private static final String KAFKA_CATALOG = "kafka";
    private static final String SCHEMA_NAME = "product_tests";

    @Test
    void testSelectSimpleKeyAndValue(KafkaEnvironment env)
            throws Exception
    {
        String topicName = "read_simple_key_and_value";
        env.createTopic(topicName);

        env.sendMessages(
                topicName,
                "jasio,1".getBytes(StandardCharsets.UTF_8),
                "ania,2".getBytes(StandardCharsets.UTF_8));
        env.sendMessages(
                topicName,
                "piotr,3".getBytes(StandardCharsets.UTF_8),
                "kasia,4".getBytes(StandardCharsets.UTF_8));

        Thread.sleep(1000);

        try (Connection conn = env.createTrinoConnection();
                Statement stmt = conn.createStatement();
                ResultSet rs = stmt.executeQuery(
                        "SELECT varchar_key, bigint_key, varchar_value, bigint_value " +
                                "FROM " + KAFKA_CATALOG + "." + SCHEMA_NAME + "." + topicName)) {
            List<List<Object>> rows = collectRows(rs);
            assertThat(rows).containsExactlyInAnyOrder(
                    List.of("jasio", 1L, "ania", 2L),
                    List.of("piotr", 3L, "kasia", 4L));
        }
    }

    private static List<List<Object>> collectRows(ResultSet rs)
            throws Exception
    {
        List<List<Object>> rows = new ArrayList<>();
        int columnCount = rs.getMetaData().getColumnCount();
        while (rs.next()) {
            List<Object> row = new ArrayList<>();
            for (int i = 1; i <= columnCount; i++) {
                row.add(rs.getObject(i));
            }
            rows.add(row);
        }
        return rows;
    }
}
