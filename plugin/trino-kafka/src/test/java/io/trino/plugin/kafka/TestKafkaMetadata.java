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
package io.trino.plugin.kafka;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ImmutableSet;
import io.trino.plugin.kafka.schema.TableDescriptionSupplier;
import io.trino.spi.connector.ColumnHandle;
import io.trino.spi.connector.ColumnMetadata;
import io.trino.spi.connector.ConnectorSession;
import io.trino.spi.connector.ConnectorTableMetadata;
import io.trino.spi.connector.RelationColumnsMetadata;
import io.trino.spi.connector.SchemaTableName;
import io.trino.testing.TestingConnectorSession;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.UnaryOperator;

import static com.google.common.collect.ImmutableList.toImmutableList;
import static com.google.common.collect.ImmutableMap.toImmutableMap;
import static io.trino.spi.StandardErrorCode.DUPLICATE_COLUMN_NAME;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.VarcharType.VARCHAR;
import static io.trino.testing.assertions.TrinoExceptionAssert.assertTrinoExceptionThrownBy;
import static io.trino.type.InternalTypeManager.TESTING_TYPE_MANAGER;
import static java.util.Objects.requireNonNull;
import static java.util.function.Function.identity;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

public class TestKafkaMetadata
{
    private static final ConnectorSession SESSION = TestingConnectorSession.SESSION;
    private static final String SCHEMA = "default";

    @Test
    public void testGetTableHandleAndColumnHandlesDeduplicateTopicLookup()
    {
        for (boolean hideInternalColumns : List.of(false, true)) {
            SchemaTableName tableName = new SchemaTableName(SCHEMA, "events");
            KafkaTopicFieldDescription keyField = new KafkaTopicFieldDescription("event_key", BIGINT, "key", "Key comment", "json", null, false);
            KafkaTopicFieldDescription payloadField = new KafkaTopicFieldDescription("payload", VARCHAR, "payload", "Payload comment", "json", null, false);
            KafkaTopicFieldDescription hiddenField = new KafkaTopicFieldDescription("internal_payload", VARCHAR, "internal_payload", null, "json", null, true);

            KafkaTopicDescription topicDescription = new KafkaTopicDescription(
                    tableName.getTableName(),
                    Optional.of(SCHEMA),
                    "events-topic",
                    Optional.of(new KafkaTopicFieldGroup("json", Optional.of("key.schema"), Optional.of("events-key"), ImmutableList.of(keyField))),
                    Optional.of(new KafkaTopicFieldGroup("json", Optional.of("value.schema"), Optional.of("events-value"), ImmutableList.of(payloadField, hiddenField))));

            CountingTableDescriptionSupplier supplier = new CountingTableDescriptionSupplier(ImmutableMap.of(tableName, topicDescription));
            KafkaConfig kafkaConfig = new KafkaConfig().setHideInternalColumns(hideInternalColumns);
            KafkaInternalFieldManager internalFieldManager = new KafkaInternalFieldManager(TESTING_TYPE_MANAGER, kafkaConfig);
            KafkaMetadata metadata = new KafkaMetadata(kafkaConfig, supplier, internalFieldManager);

            KafkaTableHandle tableHandle = metadata.getTableHandle(SESSION, tableName, Optional.empty(), Optional.empty());
            assertThat(tableHandle).isNotNull();
            assertThat(tableHandle.schemaTableName()).isEqualTo(tableName);
            assertThat(tableHandle.topicName()).isEqualTo("events-topic");
            assertThat(tableHandle.keyDataFormat()).isEqualTo("json");
            assertThat(tableHandle.messageDataFormat()).isEqualTo("json");
            assertThat(tableHandle.keyDataSchemaLocation()).contains("key.schema");
            assertThat(tableHandle.messageDataSchemaLocation()).contains("value.schema");
            assertThat(tableHandle.keySubject()).contains("events-key");
            assertThat(tableHandle.messageSubject()).contains("events-value");
            assertThat(supplier.topicDescriptionCallCount()).isEqualTo(1);

            Map<String, ColumnHandle> columnHandles = metadata.getColumnHandles(SESSION, tableHandle);
            assertThat(supplier.topicDescriptionCallCount()).isEqualTo(1);

            List<KafkaColumnHandle> expectedColumns = ImmutableList.<KafkaColumnHandle>builder()
                    .add(keyField.columnHandle(true))
                    .add(payloadField.columnHandle(false))
                    .add(hiddenField.columnHandle(false))
                    .addAll(internalFieldManager.getInternalFields().stream()
                            .map(field -> field.getColumnHandle(hideInternalColumns))
                            .collect(toImmutableList()))
                    .build();

            assertThat(tableHandle.columns()).containsExactlyElementsOf(expectedColumns);
            assertThat(columnHandles.values())
                    .map(KafkaColumnHandle.class::cast)
                    .containsExactlyElementsOf(expectedColumns);
            assertThat(columnHandles).containsExactlyInAnyOrderEntriesOf(
                    expectedColumns.stream().collect(toImmutableMap(KafkaColumnHandle::getName, identity())));
            assertThat(columnHandles.get("event_key"))
                    .isInstanceOfSatisfying(KafkaColumnHandle.class, handle -> {
                        assertThat(handle.isKeyCodec()).isTrue();
                        assertThat(handle.isInternal()).isFalse();
                        assertThat(handle.isHidden()).isFalse();
                    });
            assertThat(columnHandles.get("payload"))
                    .isInstanceOfSatisfying(KafkaColumnHandle.class, handle -> {
                        assertThat(handle.isKeyCodec()).isFalse();
                        assertThat(handle.isInternal()).isFalse();
                        assertThat(handle.isHidden()).isFalse();
                    });
            assertThat(columnHandles.get("internal_payload"))
                    .isInstanceOfSatisfying(KafkaColumnHandle.class, handle -> {
                        assertThat(handle.isKeyCodec()).isFalse();
                        assertThat(handle.isInternal()).isFalse();
                        assertThat(handle.isHidden()).isTrue();
                    });
            assertThat(columnHandles.get("_partition_id"))
                    .isInstanceOfSatisfying(KafkaColumnHandle.class, handle -> {
                        assertThat(handle.isInternal()).isTrue();
                        assertThat(handle.isHidden()).isEqualTo(hideInternalColumns);
                    });
        }
    }

    @Test
    public void testGetTableMetadataPreservesColumnComments()
    {
        SchemaTableName tableName = new SchemaTableName(SCHEMA, "commented_events");
        KafkaTopicFieldDescription keyField = new KafkaTopicFieldDescription("event_key", BIGINT, "key", "Key identifier", "json", null, false);
        KafkaTopicFieldDescription messageField = new KafkaTopicFieldDescription("payload", VARCHAR, "payload", "Event payload", "json", null, false);
        KafkaTopicFieldDescription uncommentedField = new KafkaTopicFieldDescription("raw_data", VARCHAR, "raw_data", null, "json", null, false);

        KafkaTopicDescription topicDescription = new KafkaTopicDescription(
                tableName.getTableName(),
                Optional.of(SCHEMA),
                "commented-topic",
                Optional.of(new KafkaTopicFieldGroup("json", Optional.empty(), Optional.empty(), ImmutableList.of(keyField))),
                Optional.of(new KafkaTopicFieldGroup("json", Optional.empty(), Optional.empty(), ImmutableList.of(messageField, uncommentedField))));

        CountingTableDescriptionSupplier supplier = new CountingTableDescriptionSupplier(ImmutableMap.of(tableName, topicDescription));
        KafkaConfig kafkaConfig = new KafkaConfig();
        KafkaMetadata metadata = new KafkaMetadata(kafkaConfig, supplier, new KafkaInternalFieldManager(TESTING_TYPE_MANAGER, kafkaConfig));

        KafkaTableHandle tableHandle = metadata.getTableHandle(SESSION, tableName, Optional.empty(), Optional.empty());
        ConnectorTableMetadata tableMetadata = metadata.getTableMetadata(SESSION, tableHandle);

        Map<String, ColumnMetadata> columnsByName = tableMetadata.getColumns().stream()
                .collect(toImmutableMap(ColumnMetadata::getName, identity()));

        assertThat(columnsByName.get("event_key").getComment()).contains("Key identifier");
        assertThat(columnsByName.get("payload").getComment()).contains("Event payload");
        assertThat(columnsByName.get("raw_data").getComment()).isEmpty();
        assertThat(columnsByName.get("_partition_id").getComment()).contains("Partition Id");
        assertThat(columnsByName.get("_partition_offset").getComment()).contains("Offset for the message within the partition");
    }

    @Test
    public void testGetTableHandleReturnsNullForMissingTable()
    {
        CountingTableDescriptionSupplier supplier = new CountingTableDescriptionSupplier(ImmutableMap.of());
        KafkaConfig kafkaConfig = new KafkaConfig();
        KafkaMetadata metadata = new KafkaMetadata(kafkaConfig, supplier, new KafkaInternalFieldManager(TESTING_TYPE_MANAGER, kafkaConfig));

        assertThat(metadata.getTableHandle(SESSION, new SchemaTableName(SCHEMA, "missing"), Optional.empty(), Optional.empty())).isNull();
        assertThat(supplier.topicDescriptionCallCount()).isEqualTo(1);
    }

    @Test
    public void testGetTableHandleRejectsConflictingInternalColumnNames()
    {
        SchemaTableName tableName = new SchemaTableName(SCHEMA, "conflicting");
        KafkaTopicFieldDescription conflictingField = new KafkaTopicFieldDescription("_partition_id", BIGINT, "p", null, "json", null, false);
        KafkaTopicDescription topicDescription = new KafkaTopicDescription(
                tableName.getTableName(),
                Optional.of(SCHEMA),
                "conflicting-topic",
                Optional.empty(),
                Optional.of(new KafkaTopicFieldGroup("json", Optional.empty(), Optional.empty(), ImmutableList.of(conflictingField))));

        CountingTableDescriptionSupplier supplier = new CountingTableDescriptionSupplier(ImmutableMap.of(tableName, topicDescription));
        KafkaConfig kafkaConfig = new KafkaConfig();
        KafkaMetadata metadata = new KafkaMetadata(kafkaConfig, supplier, new KafkaInternalFieldManager(TESTING_TYPE_MANAGER, kafkaConfig));

        assertTrinoExceptionThrownBy(() -> metadata.getTableHandle(SESSION, tableName, Optional.empty(), Optional.empty()))
                .hasErrorCode(DUPLICATE_COLUMN_NAME)
                .hasMessageContaining("_partition_id");
        assertThat(supplier.topicDescriptionCallCount()).isEqualTo(1);
    }

    @Test
    public void testGetTableHandleRejectsDuplicateKeyAndMessageColumnNames()
    {
        SchemaTableName tableName = new SchemaTableName(SCHEMA, "duplicate_key_message");
        KafkaTopicFieldDescription keyField = new KafkaTopicFieldDescription("id", BIGINT, "id", null, "json", null, false);
        KafkaTopicFieldDescription messageField = new KafkaTopicFieldDescription("id", VARCHAR, "id", null, "json", null, false);
        KafkaTopicDescription topicDescription = new KafkaTopicDescription(
                tableName.getTableName(),
                Optional.of(SCHEMA),
                "duplicate-topic",
                Optional.of(new KafkaTopicFieldGroup("json", Optional.empty(), Optional.empty(), ImmutableList.of(keyField))),
                Optional.of(new KafkaTopicFieldGroup("json", Optional.empty(), Optional.empty(), ImmutableList.of(messageField))));

        CountingTableDescriptionSupplier supplier = new CountingTableDescriptionSupplier(ImmutableMap.of(tableName, topicDescription));
        KafkaConfig kafkaConfig = new KafkaConfig();
        KafkaMetadata metadata = new KafkaMetadata(kafkaConfig, supplier, new KafkaInternalFieldManager(TESTING_TYPE_MANAGER, kafkaConfig));

        assertThatThrownBy(() -> metadata.getTableHandle(SESSION, tableName, Optional.empty(), Optional.empty()))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("Multiple entries with same key: id");
        assertThat(supplier.topicDescriptionCallCount()).isEqualTo(1);
    }

    @Test
    public void testStreamRelationColumnsAppliesRelationFilterBeforeLookup()
    {
        ImmutableMap.Builder<SchemaTableName, KafkaTopicDescription> topics = ImmutableMap.builder();
        for (int i = 0; i < 20; i++) {
            SchemaTableName tableName = new SchemaTableName(SCHEMA, "topic_" + i);
            topics.put(tableName, simpleTopicDescription(tableName));
        }

        CountingTableDescriptionSupplier supplier = new CountingTableDescriptionSupplier(topics.buildOrThrow());
        KafkaConfig kafkaConfig = new KafkaConfig();
        KafkaMetadata metadata = new KafkaMetadata(kafkaConfig, supplier, new KafkaInternalFieldManager(TESTING_TYPE_MANAGER, kafkaConfig));

        SchemaTableName selectedTable = new SchemaTableName(SCHEMA, "topic_7");
        AtomicReference<Set<SchemaTableName>> filterInput = new AtomicReference<>();

        List<RelationColumnsMetadata> results = ImmutableList.copyOf(metadata.streamRelationColumns(
                SESSION,
                Optional.of(SCHEMA),
                tables -> {
                    filterInput.set(tables);
                    return ImmutableSet.of(selectedTable);
                }));

        assertThat(filterInput.get()).hasSize(20);
        assertThat(supplier.topicDescriptionCallCount()).isEqualTo(1);
        assertThat(supplier.requestedTables()).containsExactly(selectedTable);
        assertThat(results)
                .singleElement()
                .satisfies(relation -> {
                    assertThat(relation.name()).isEqualTo(selectedTable);
                    assertThat(relation.tableColumns()).isPresent();
                    assertThat(relation.tableColumns().orElseThrow())
                            .extracting(ColumnMetadata::getName)
                            .contains("value_col", "_partition_id");
                });
    }

    @Test
    public void testStreamRelationColumnsEmptyFilterPerformsNoTopicLookups()
    {
        ImmutableMap.Builder<SchemaTableName, KafkaTopicDescription> topics = ImmutableMap.builder();
        for (int i = 0; i < 20; i++) {
            SchemaTableName tableName = new SchemaTableName(SCHEMA, "topic_" + i);
            topics.put(tableName, simpleTopicDescription(tableName));
        }

        CountingTableDescriptionSupplier supplier = new CountingTableDescriptionSupplier(topics.buildOrThrow());
        KafkaConfig kafkaConfig = new KafkaConfig();
        KafkaMetadata metadata = new KafkaMetadata(kafkaConfig, supplier, new KafkaInternalFieldManager(TESTING_TYPE_MANAGER, kafkaConfig));

        AtomicBoolean filterInvoked = new AtomicBoolean(false);
        List<RelationColumnsMetadata> results = ImmutableList.copyOf(metadata.streamRelationColumns(
                SESSION,
                Optional.of(SCHEMA),
                tables -> {
                    filterInvoked.set(true);
                    assertThat(tables).hasSize(20);
                    return ImmutableSet.of();
                }));

        assertThat(filterInvoked).isTrue();
        assertThat(results).isEmpty();
        assertThat(supplier.topicDescriptionCallCount()).isEqualTo(0);
    }

    @Test
    public void testStreamRelationColumnsSkipsDisappearedTopics()
    {
        SchemaTableName existingFirst = new SchemaTableName(SCHEMA, "topic_1");
        SchemaTableName disappeared = new SchemaTableName(SCHEMA, "topic_vanished");
        SchemaTableName existingSecond = new SchemaTableName(SCHEMA, "topic_2");

        CountingTableDescriptionSupplier supplier = new CountingTableDescriptionSupplier(
                ImmutableSet.of(existingFirst, disappeared, existingSecond),
                ImmutableMap.of(
                        existingFirst, simpleTopicDescription(existingFirst),
                        existingSecond, simpleTopicDescription(existingSecond)));
        KafkaConfig kafkaConfig = new KafkaConfig();
        KafkaMetadata metadata = new KafkaMetadata(kafkaConfig, supplier, new KafkaInternalFieldManager(TESTING_TYPE_MANAGER, kafkaConfig));

        List<RelationColumnsMetadata> results = ImmutableList.copyOf(metadata.streamRelationColumns(
                SESSION,
                Optional.of(SCHEMA),
                UnaryOperator.identity()));

        assertThat(results)
                .extracting(RelationColumnsMetadata::name)
                .containsExactly(existingFirst, existingSecond);
        assertThat(supplier.topicDescriptionCallCount()).isEqualTo(3);
    }

    private static KafkaTopicDescription simpleTopicDescription(SchemaTableName tableName)
    {
        return new KafkaTopicDescription(
                tableName.getTableName(),
                Optional.of(tableName.getSchemaName()),
                tableName.getTableName(),
                Optional.empty(),
                Optional.of(new KafkaTopicFieldGroup(
                        "json",
                        Optional.empty(),
                        Optional.empty(),
                        ImmutableList.of(new KafkaTopicFieldDescription("value_col", VARCHAR, "value_col", "Value comment", "json", null, false)))));
    }

    private static final class CountingTableDescriptionSupplier
            implements TableDescriptionSupplier
    {
        private final Set<SchemaTableName> tables;
        private final Map<SchemaTableName, KafkaTopicDescription> descriptions;
        private final List<SchemaTableName> requestedTables = new ArrayList<>();

        private CountingTableDescriptionSupplier(Map<SchemaTableName, KafkaTopicDescription> descriptions)
        {
            this(descriptions.keySet(), descriptions);
        }

        private CountingTableDescriptionSupplier(
                Set<SchemaTableName> tables,
                Map<SchemaTableName, KafkaTopicDescription> descriptions)
        {
            this.tables = ImmutableSet.copyOf(requireNonNull(tables, "tables is null"));
            this.descriptions = ImmutableMap.copyOf(requireNonNull(descriptions, "descriptions is null"));
        }

        @Override
        public Set<SchemaTableName> listTables()
        {
            return tables;
        }

        @Override
        public Optional<KafkaTopicDescription> getTopicDescription(ConnectorSession session, SchemaTableName schemaTableName)
        {
            requestedTables.add(schemaTableName);
            return Optional.ofNullable(descriptions.get(schemaTableName));
        }

        int topicDescriptionCallCount()
        {
            return requestedTables.size();
        }

        List<SchemaTableName> requestedTables()
        {
            return ImmutableList.copyOf(requestedTables);
        }
    }
}
