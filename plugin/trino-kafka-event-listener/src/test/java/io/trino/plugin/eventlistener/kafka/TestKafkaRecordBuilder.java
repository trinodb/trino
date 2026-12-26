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

package io.trino.plugin.eventlistener.kafka;

import com.google.common.collect.ImmutableSet;
import com.google.common.collect.Sets;
import io.trino.plugin.eventlistener.kafka.metadata.EnvMetadataProvider;
import io.trino.plugin.eventlistener.kafka.metadata.MetadataProvider;
import io.trino.spi.eventlistener.QueryCompletedEvent;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.junit.jupiter.api.Test;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;

import java.util.Map;
import java.util.Set;

import static java.util.Map.entry;
import static org.assertj.core.api.Assertions.assertThat;

final class TestKafkaRecordBuilder
{
    private static final JsonMapper MAPPER = new JsonMapper();
    private static final Set<String> EXCLUDED_FIELDS = ImmutableSet.of(
            "ioMetadata",
            "payload",
            "groups",
            "cpuTimeDistribution",
            "operatorSummaries",
            "planNodeStatsAndCosts",
            "stageGcStatistics");
    private static final MetadataProvider TEST_PROVIDER = new TestMetadataProvider("TRINO_INSIGHTS");

    @Test
    void testBuildKafkaRecord()
    {
        KafkaRecordBuilder builder = new KafkaRecordBuilder("TestQueryStartedEvent", "TestQueryCompletedEvent", EXCLUDED_FIELDS, TEST_PROVIDER, KafkaRecordKey.NONE);
        QueryCompletedEvent queryCompletedEvent = TestUtils.queryCompletedEvent;

        ProducerRecord<String, String> record = builder.buildCompletedRecord(queryCompletedEvent);

        assertThat(record.topic()).isEqualTo("TestQueryCompletedEvent");
        assertThat(record.key()).isNull();

        JsonNode jsonNode = MAPPER.readTree(record.value()).get("eventPayload");
        checkFieldsExcluded(jsonNode);
    }

    @Test
    void testBuildKafkaRecordWithExclusions()
    {
        Set<String> exclude = Sets.union(EXCLUDED_FIELDS, Set.of("query", "principal", "analysisTime", "writtenBytes"));
        KafkaRecordBuilder builder = new KafkaRecordBuilder("TestQueryStartedEvent", "TestQueryCompletedEvent", exclude, TEST_PROVIDER, KafkaRecordKey.NONE);
        QueryCompletedEvent queryCompletedEvent = TestUtils.queryCompletedEvent;

        ProducerRecord<String, String> record = builder.buildCompletedRecord(queryCompletedEvent);

        assertThat(record.topic()).isEqualTo("TestQueryCompletedEvent");
        assertThat(record.key()).isNull();

        JsonNode jsonNode = MAPPER.readTree(record.value()).get("eventPayload");
        checkFieldsExcluded(jsonNode);
        assertThat(jsonNode.get("metadata").get("query")).isNull();
        assertThat(jsonNode.get("context").get("principal")).isNull();
        assertThat(jsonNode.get("statistics").get("analysisTime")).isNull();
        assertThat(jsonNode.get("statistics").get("writtenBytes")).isNull();
    }

    @Test
    void testBuildKafkaRecordWithMetadata()
    {
        Set<String> exclude = Sets.union(EXCLUDED_FIELDS, Set.of("context", "payload", "analysisTime"));
        KafkaRecordBuilder builder = new KafkaRecordBuilder("TestQueryStartedEvent", "TestQueryCompletedEvent", exclude, TEST_PROVIDER, KafkaRecordKey.NONE);
        QueryCompletedEvent queryCompletedEvent = TestUtils.queryCompletedEvent;

        ProducerRecord<String, String> record = builder.buildCompletedRecord(queryCompletedEvent);

        assertThat(record.topic()).isEqualTo("TestQueryCompletedEvent");
        assertThat(record.key()).isNull();
        Map<String, String> metadata = MAPPER.readValue(MAPPER.readTree(record.value()).get("eventMetadata").toString(), Map.class);

        assertThat(metadata).containsExactly(entry("baz", "yoo"));
    }

    @Test
    void testRecordKey()
    {
        assertRecordKey(KafkaRecordKey.NONE, null);
        assertRecordKey(KafkaRecordKey.QUERY_ID, "queryId");
        assertRecordKey(KafkaRecordKey.USER, "user");
        assertRecordKey(KafkaRecordKey.SOURCE, "source");
        assertRecordKey(KafkaRecordKey.CATALOG, "catalog");
        assertRecordKey(KafkaRecordKey.ENVIRONMENT, "environment");
    }

    private static void assertRecordKey(KafkaRecordKey recordKey, String expectedKey)
    {
        KafkaRecordBuilder builder = new KafkaRecordBuilder("TestQueryStartedEvent", "TestQueryCompletedEvent", EXCLUDED_FIELDS, TEST_PROVIDER, recordKey);

        ProducerRecord<String, String> startedRecord = builder.buildStartedRecord(TestUtils.queryCreatedEvent);
        assertThat(startedRecord.topic()).isEqualTo("TestQueryStartedEvent");
        assertThat(startedRecord.key()).isEqualTo(expectedKey);

        ProducerRecord<String, String> completedRecord = builder.buildCompletedRecord(TestUtils.queryCompletedEvent);
        assertThat(completedRecord.topic()).isEqualTo("TestQueryCompletedEvent");
        assertThat(completedRecord.key()).isEqualTo(expectedKey);
    }

    static class TestMetadataProvider
            extends EnvMetadataProvider
    {
        public TestMetadataProvider(String prefix)
        {
            super(prefix);
        }

        @Override
        public Map<String, String> getMetadata()
        {
            return filter(Map.of("foo", "bar", prefix + "baz", "yoo"));
        }
    }

    private static void checkFieldsExcluded(JsonNode jsonNode)
    {
        assertThat(jsonNode.get("ioMetadata")).isNull();
        assertThat(jsonNode.get("context").isNull()).isFalse();
        assertThat(jsonNode.get("context").get("user").isNull()).isFalse();
        assertThat(jsonNode.get("context").get("groups")).isNull();
        assertThat(jsonNode.get("metadata").isNull()).isFalse();
        assertThat(jsonNode.get("metadata").get("queryId").isNull()).isFalse();
        assertThat(jsonNode.get("metadata").get("payload")).isNull();
        assertThat(jsonNode.get("statistics").isNull()).isFalse();
        assertThat(jsonNode.get("statistics").get("stageGcStatistics")).isNull();
        assertThat(jsonNode.get("statistics").get("planNodeStatsAndCosts")).isNull();
        assertThat(jsonNode.get("statistics").get("operatorSummaries")).isNull();
        assertThat(jsonNode.get("statistics").get("cpuTimeDistribution")).isNull();
    }
}
