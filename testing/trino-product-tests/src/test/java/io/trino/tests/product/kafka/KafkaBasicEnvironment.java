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

import io.trino.testing.containers.TrinoProductTestContainer;
import io.trino.testing.kafka.TestingKafka;
import org.testcontainers.images.builder.Transferable;
import org.testcontainers.trino.TrinoContainer;

import java.io.IOException;
import java.io.InputStream;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.sql.Connection;
import java.sql.SQLException;
import java.util.HashMap;
import java.util.Map;

/**
 * Basic Kafka product test environment with the "kafka" catalog using table definition files.
 * <p>
 * This environment provides:
 * <ul>
 *   <li>Kafka container (and Schema Registry in subclasses)</li>
 *   <li>Trino container with "kafka" catalog configured with simple key/value table definitions</li>
 * </ul>
 */
public class KafkaBasicEnvironment
        extends KafkaEnvironment
{
    protected static final String KAFKA_TABLE_DIR = "/etc/trino/kafka-tables";

    // Table definition files to copy (JSON files define the tables)
    private static final String[] TABLE_DEFINITION_FILES = {
            "read_simple_key_and_value.json",
            "write_simple_key_and_value.json",
            "read_basic_datatypes_protobuf.json",
    };

    private static final String[] SCHEMA_FILES = {
            "basic_datatypes.proto",
    };

    protected TestingKafka kafka;
    protected TrinoContainer trino;

    @Override
    public void start()
    {
        if (trino != null && trino.isRunning()) {
            return;
        }

        kafka = createKafka();
        kafka.start();

        TrinoProductTestContainer.Builder builder = TrinoProductTestContainer.builder()
                .withNetwork(kafka.getNetwork())
                .withNetworkAlias("trino")
                .withCatalog("kafka", getKafkaCatalogProperties());
        customizeTrinoBuilder(builder);
        trino = builder.build();

        copyTableDefinitions(trino);
        customizeTrinoContainer(trino);

        TrinoProductTestContainer.startAndWait(trino);
    }

    private String buildTableNames()
    {
        StringBuilder names = new StringBuilder();
        for (String file : TABLE_DEFINITION_FILES) {
            if (names.length() > 0) {
                names.append(",");
            }
            // Table name is product_tests.<filename without .json>
            String tableName = file.replace(".json", "");
            names.append("product_tests.").append(tableName);
        }
        return names.toString();
    }

    private void copyTableDefinitions(TrinoContainer container)
    {
        for (String file : TABLE_DEFINITION_FILES) {
            String content = loadResource("kafka-tables/" + file);
            container.withCopyToContainer(
                    Transferable.of(content),
                    KAFKA_TABLE_DIR + "/" + file);
        }
        for (String file : SCHEMA_FILES) {
            String content = loadResource("kafka-tables/" + file);
            container.withCopyToContainer(
                    Transferable.of(content),
                    KAFKA_TABLE_DIR + "/" + file);
        }
    }

    private String loadResource(String path)
    {
        try (InputStream is = getClass().getClassLoader().getResourceAsStream(path)) {
            if (is == null) {
                throw new IllegalArgumentException("Resource not found: " + path);
            }
            return new String(is.readAllBytes(), StandardCharsets.UTF_8);
        }
        catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    @Override
    public String getCatalogName()
    {
        return "kafka";
    }

    @Override
    public TestingKafka getKafka()
    {
        return kafka;
    }

    @Override
    public Connection createTrinoConnection()
            throws SQLException
    {
        return TrinoProductTestContainer.createConnection(trino);
    }

    @Override
    public Connection createTrinoConnection(String user)
            throws SQLException
    {
        return TrinoProductTestContainer.createConnection(trino, user);
    }

    @Override
    public String getTrinoJdbcUrl()
    {
        return trino != null ? trino.getJdbcUrl() : null;
    }

    @Override
    public boolean isRunning()
    {
        return trino != null && trino.isRunning();
    }

    @Override
    protected void doClose()
    {
        if (trino != null) {
            trino.close();
            trino = null;
        }
        if (kafka != null) {
            try {
                kafka.close();
            }
            catch (IOException e) {
                throw new UncheckedIOException(e);
            }
            kafka = null;
        }
    }

    protected TestingKafka createKafka()
    {
        return TestingKafka.createWithSchemaRegistry();
    }

    protected Map<String, String> getKafkaCatalogProperties()
    {
        Map<String, String> properties = new HashMap<>();
        properties.put("connector.name", "kafka");
        properties.put("kafka.nodes", "kafka:9093");
        properties.put("kafka.table-names", buildTableNames());
        properties.put("kafka.table-description-dir", KAFKA_TABLE_DIR);
        return properties;
    }

    protected void customizeTrinoBuilder(TrinoProductTestContainer.Builder builder) {}

    protected void customizeTrinoContainer(TrinoContainer container) {}
}
