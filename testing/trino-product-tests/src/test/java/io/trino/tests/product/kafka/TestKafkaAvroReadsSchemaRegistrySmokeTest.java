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

import com.google.common.primitives.Ints;
import io.confluent.kafka.schemaregistry.avro.AvroSchema;
import io.confluent.kafka.schemaregistry.client.SchemaRegistryClient;
import io.confluent.kafka.schemaregistry.client.rest.exceptions.RestClientException;
import io.trino.testing.containers.environment.ProductTest;
import io.trino.testing.containers.environment.RequiresEnvironment;
import io.trino.tests.product.TestGroup;
import org.apache.avro.Schema;
import org.apache.avro.generic.GenericData;
import org.apache.avro.generic.GenericDatumWriter;
import org.apache.avro.generic.GenericRecord;
import org.apache.avro.io.BinaryEncoder;
import org.apache.avro.io.EncoderFactory;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.junit.jupiter.api.Test;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.Statement;
import java.util.Map;
import java.util.stream.Stream;

import static org.apache.kafka.clients.producer.ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG;
import static org.apache.kafka.clients.producer.ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG;
import static org.assertj.core.api.Assertions.assertThat;

/**
 * Avro Schema Registry smoke test.
 */
@ProductTest
@RequiresEnvironment(KafkaSchemaRegistryEnvironment.class)
@TestGroup.KafkaSchemaRegistry
@TestGroup.Kafka
@TestGroup.ProfileSpecificTests
class TestKafkaAvroReadsSchemaRegistrySmokeTest
{
    private static final String KAFKA_CATALOG = "kafka_schema_registry";
    private static final String KAFKA_SCHEMA = "product_tests";

    @Test
    void testSelectPrimitiveDataType(KafkaSchemaRegistryEnvironment env)
            throws Exception
    {
        String topicName = "read_all_datatypes_avro_schema_registry";
        env.createTopic(topicName);

        Schema schema = loadAvroSchema("kafka-tables/all_datatypes_avro_schema.avsc");
        GenericRecord record = new GenericData.Record(schema);
        record.put("a_varchar", "foobar");
        record.put("a_bigint", 127L);
        record.put("a_double", 234.567);
        record.put("a_boolean", true);

        byte[] avroData = serializeAvroSchemaRegistry(env, topicName, schema, record);
        sendMessage(env, topicName, avroData);

        Thread.sleep(2000);

        try (Connection conn = env.createTrinoConnection();
                Statement stmt = conn.createStatement();
                ResultSet rs = stmt.executeQuery(
                        "SELECT * FROM " + KAFKA_CATALOG + "." + KAFKA_SCHEMA + ".\"" + topicName + "\"")) {
            assertThat(rs.getMetaData().getColumnCount()).isEqualTo(4);
            assertThat(rs.next()).isTrue();
            assertThat(rs.getString(1)).isEqualTo("foobar");
            assertThat(rs.getLong(2)).isEqualTo(127);
            assertThat(rs.getDouble(3)).isEqualTo(234.567);
            assertThat(rs.getBoolean(4)).isTrue();
            assertThat(rs.next()).isFalse();
        }
    }

    private Schema loadAvroSchema(String resourcePath)
            throws IOException
    {
        try (InputStream is = getClass().getClassLoader().getResourceAsStream(resourcePath)) {
            if (is == null) {
                throw new IllegalArgumentException("Resource not found: " + resourcePath);
            }
            String schemaJson = new String(is.readAllBytes(), StandardCharsets.UTF_8);
            return new Schema.Parser().parse(schemaJson);
        }
    }

    private byte[] serializeAvroSchemaRegistry(KafkaSchemaRegistryEnvironment env, String topic, Schema schema, GenericRecord record)
            throws IOException
    {
        try (ByteArrayOutputStream out = new ByteArrayOutputStream()) {
            out.write((byte) 0);

            SchemaRegistryClient client = env.getSchemaRegistryClient();
            int schemaId = client.register(topic + "-value", new AvroSchema(schema));
            out.write(Ints.toByteArray(schemaId));

            BinaryEncoder encoder = EncoderFactory.get().directBinaryEncoder(out, null);
            GenericDatumWriter<GenericRecord> writer = new GenericDatumWriter<>(schema);
            writer.write(record, encoder);
            encoder.flush();

            return out.toByteArray();
        }
        catch (RestClientException e) {
            throw new RuntimeException("Failed to register schema", e);
        }
    }

    private void sendMessage(KafkaEnvironment env, String topic, byte[] value)
    {
        env.getKafka().sendMessages(
                Stream.of(new ProducerRecord<>(topic, null, value)),
                Map.of(
                        KEY_SERIALIZER_CLASS_CONFIG, ByteArraySerializer.class.getName(),
                        VALUE_SERIALIZER_CLASS_CONFIG, ByteArraySerializer.class.getName()));
    }
}
