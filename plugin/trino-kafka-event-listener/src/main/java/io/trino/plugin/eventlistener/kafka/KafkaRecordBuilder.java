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

import com.fasterxml.jackson.annotation.JsonFilter;
import io.airlift.json.JsonMapperProvider;
import io.trino.plugin.eventlistener.kafka.metadata.MetadataProvider;
import io.trino.plugin.eventlistener.kafka.model.QueryCompletedEventWrapper;
import io.trino.plugin.eventlistener.kafka.model.QueryCreatedEventWrapper;
import io.trino.spi.eventlistener.QueryCompletedEvent;
import io.trino.spi.eventlistener.QueryCreatedEvent;
import org.apache.kafka.clients.producer.ProducerRecord;
import tools.jackson.databind.ObjectWriter;
import tools.jackson.databind.ser.FilterProvider;
import tools.jackson.databind.ser.std.SimpleFilterProvider;

import java.util.Set;

import static java.util.Objects.requireNonNull;
import static tools.jackson.databind.ser.std.SimpleBeanPropertyFilter.serializeAllExcept;

public class KafkaRecordBuilder
{
    private final ObjectWriter writer;
    private final String startedTopic;
    private final String completedTopic;
    private final MetadataProvider metadataProvider;
    private final KafkaRecordKey recordKey;

    @JsonFilter("property-name-filter")
    static class PropertyFilterMixIn {}

    public KafkaRecordBuilder(String startedTopic, String completedTopic, Set<String> excludedFields, MetadataProvider metadataProvider, KafkaRecordKey recordKey)
    {
        this.startedTopic = startedTopic;
        this.completedTopic = completedTopic;
        this.recordKey = requireNonNull(recordKey, "recordKey is null");
        FilterProvider filter = new SimpleFilterProvider().addFilter("property-name-filter", serializeAllExcept(excludedFields));
        this.writer = new JsonMapperProvider()
                .get()
                .rebuild()
                .addMixIn(Object.class, PropertyFilterMixIn.class)
                .build()
                .writer(filter);
        this.metadataProvider = metadataProvider;
    }

    public ProducerRecord<String, String> buildStartedRecord(QueryCreatedEvent event)
    {
        QueryCreatedEventWrapper queryCreatedEvent = new QueryCreatedEventWrapper(event, metadataProvider.getMetadata());
        String key = recordKey.extract(event.getMetadata(), event.getContext());
        return new ProducerRecord<>(startedTopic, key, writeJson(queryCreatedEvent));
    }

    public ProducerRecord<String, String> buildCompletedRecord(QueryCompletedEvent event)
    {
        QueryCompletedEventWrapper queryCompletedEvent = new QueryCompletedEventWrapper(event, metadataProvider.getMetadata());
        String key = recordKey.extract(event.getMetadata(), event.getContext());
        return new ProducerRecord<>(completedTopic, key, writeJson(queryCompletedEvent));
    }

    private String writeJson(Object payload)
    {
        return writer.writeValueAsString(payload);
    }
}
