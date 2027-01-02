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
import io.trino.plugin.kafka.TestKafkaFilterManager.RecordingKafkaAdminFactory;
import io.trino.plugin.kafka.TestKafkaFilterManager.RecordingMockConsumer;
import io.trino.plugin.kafka.schema.ContentSchemaProvider;
import io.trino.spi.connector.ColumnHandle;
import io.trino.spi.connector.ConnectorSession;
import io.trino.spi.connector.ConnectorSplitSource;
import io.trino.spi.connector.Constraint;
import io.trino.spi.connector.DynamicFilterSnapshot;
import io.trino.spi.predicate.Domain;
import io.trino.spi.predicate.Range;
import io.trino.spi.predicate.SortedRangeSet;
import io.trino.spi.predicate.TupleDomain;
import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.OffsetAndTimestamp;
import org.apache.kafka.common.PartitionInfo;
import org.apache.kafka.common.TopicPartition;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Optional;
import java.util.Properties;
import java.util.function.Supplier;

import static com.google.common.collect.ImmutableList.toImmutableList;
import static io.airlift.slice.Slices.utf8Slice;
import static io.trino.plugin.kafka.KafkaInternalFieldManager.InternalFieldId.KEY_FIELD;
import static io.trino.plugin.kafka.KafkaInternalFieldManager.InternalFieldId.OFFSET_TIMESTAMP_FIELD;
import static io.trino.plugin.kafka.KafkaInternalFieldManager.InternalFieldId.PARTITION_ID_FIELD;
import static io.trino.plugin.kafka.TestKafkaFilterManager.TOPIC;
import static io.trino.plugin.kafka.TestKafkaFilterManager.createConsumer;
import static io.trino.plugin.kafka.TestKafkaFilterManager.createFilterManager;
import static io.trino.plugin.kafka.TestKafkaFilterManager.createPartitions;
import static io.trino.plugin.kafka.TestKafkaFilterManager.createSession;
import static io.trino.plugin.kafka.TestKafkaFilterManager.createTableHandle;
import static io.trino.plugin.kafka.TestKafkaFilterManager.createTopicConfig;
import static io.trino.spi.predicate.Domain.multipleValues;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.TimestampType.TIMESTAMP_MILLIS;
import static io.trino.spi.type.Timestamps.MICROSECONDS_PER_MILLISECOND;
import static io.trino.spi.type.VarbinaryType.VARBINARY;
import static io.trino.type.InternalTypeManager.TESTING_TYPE_MANAGER;
import static java.util.Objects.requireNonNull;
import static org.assertj.core.api.Assertions.assertThat;

public class TestKafkaSplitManager
{
    private static final KafkaInternalFieldManager INTERNAL_FIELD_MANAGER = new KafkaInternalFieldManager(TESTING_TYPE_MANAGER, new KafkaConfig());
    private static final KafkaColumnHandle PARTITION_ID_COLUMN = INTERNAL_FIELD_MANAGER.getFieldById(PARTITION_ID_FIELD).getColumnHandle(true);
    private static final KafkaColumnHandle KEY_COLUMN = INTERNAL_FIELD_MANAGER.getFieldById(KEY_FIELD).getColumnHandle(true);
    private static final KafkaColumnHandle TIMESTAMP_COLUMN = INTERNAL_FIELD_MANAGER.getFieldById(OFFSET_TIMESTAMP_FIELD).getColumnHandle(true);
    private static final ContentSchemaProvider EMPTY_SCHEMA_PROVIDER = new ContentSchemaProvider()
    {
        @Override
        public Optional<String> getKey(KafkaTableHandle tableHandle)
        {
            return Optional.empty();
        }

        @Override
        public Optional<String> getMessage(KafkaTableHandle tableHandle)
        {
            return Optional.empty();
        }
    };

    @Test
    public void testCombinedPartitionIdAndKeyPushdownPrunesPartitionsBeforeOffsets()
            throws Exception
    {
        List<PartitionInfo> partitions = createPartitions(10);
        RecordingMockConsumer consumer = createConsumer(partitions, 0, 100, (_, _) -> null);
        CountingKafkaConsumerFactory consumerFactory = new CountingKafkaConsumerFactory(() -> consumer);
        RecordingKafkaAdminFactory adminFactory = new RecordingKafkaAdminFactory(createTopicConfig("CreateTime"));
        KafkaSplitManager splitManager = createSplitManager(consumerFactory, adminFactory);

        TupleDomain<ColumnHandle> constraint = TupleDomain.withColumnDomains(ImmutableMap.of(
                PARTITION_ID_COLUMN, multipleValues(BIGINT, ImmutableList.of(2L, 8L)),
                KEY_COLUMN, Domain.singleValue(VARBINARY, utf8Slice("first"))));

        ConnectorSplitSource splitSource = splitManager.getSplits(
                KafkaTransactionHandle.INSTANCE,
                createSession(false),
                createTableHandle(constraint),
                ImmutableSet.of(),
                Constraint.alwaysTrue());

        List<KafkaSplit> splits = readAllSplits(splitSource);
        TopicPartition partition8 = new TopicPartition(TOPIC, 8);
        assertThat(splits)
                .singleElement()
                .satisfies(split -> {
                    assertThat(split.getPartitionId()).isEqualTo(8);
                    assertThat(split.getMessagesRange()).isEqualTo(new io.trino.plugin.kafka.Range(0, 100));
                });
        assertThat(consumerFactory.createCount()).isEqualTo(1);
        assertThat(consumer.closed()).isTrue();
        assertThat(consumer.beginningOffsetsCalls()).containsExactly(ImmutableSet.of(partition8));
        assertThat(consumer.endOffsetsCalls()).containsExactly(ImmutableSet.of(partition8));
        assertThat(consumer.offsetsForTimesCalls()).isEmpty();
        assertThat(adminFactory.createCount()).isEqualTo(0);
    }

    @Test
    public void testEmptyPrunedPartitionsSkipsAllOffsetAndAdminRpcs()
            throws Exception
    {
        List<PartitionInfo> partitions = createPartitions(10);
        RecordingMockConsumer consumer = createConsumer(partitions, 0, 100, (_, _) -> new OffsetAndTimestamp(10L, 1_000L));
        CountingKafkaConsumerFactory consumerFactory = new CountingKafkaConsumerFactory(() -> consumer);
        RecordingKafkaAdminFactory adminFactory = new RecordingKafkaAdminFactory(createTopicConfig("LogAppendTime"));
        KafkaSplitManager splitManager = createSplitManager(consumerFactory, adminFactory);

        TupleDomain<ColumnHandle> constraint = TupleDomain.withColumnDomains(ImmutableMap.of(
                PARTITION_ID_COLUMN, Domain.singleValue(BIGINT, 42L),
                TIMESTAMP_COLUMN, Domain.create(
                        SortedRangeSet.copyOf(TIMESTAMP_MILLIS, ImmutableList.of(
                                Range.range(TIMESTAMP_MILLIS, 1_000L * MICROSECONDS_PER_MILLISECOND, true, 5_000L * MICROSECONDS_PER_MILLISECOND, true))),
                        false)));

        ConnectorSplitSource splitSource = splitManager.getSplits(
                KafkaTransactionHandle.INSTANCE,
                createSession(false),
                createTableHandle(constraint),
                ImmutableSet.of(),
                Constraint.alwaysTrue());

        assertThat(readAllSplits(splitSource)).isEmpty();
        assertThat(consumerFactory.createCount()).isEqualTo(1);
        assertThat(consumer.closed()).isTrue();
        assertThat(consumer.beginningOffsetsCalls()).isEmpty();
        assertThat(consumer.endOffsetsCalls()).isEmpty();
        assertThat(consumer.offsetsForTimesCalls()).isEmpty();
        assertThat(adminFactory.createCount()).isEqualTo(0);
        assertThat(adminFactory.describeConfigsCount()).isEqualTo(0);
    }

    @Test
    public void testLowerBoundTimestampCreatesSingleConsumerAndZeroAdminClients()
            throws Exception
    {
        List<PartitionInfo> partitions = createPartitions(10);
        long lowerTimestampMillis = 2_000L;
        RecordingMockConsumer consumer = createConsumer(
                partitions,
                0,
                100,
                (_, timestampMillis) -> new OffsetAndTimestamp(30L, timestampMillis));
        CountingKafkaConsumerFactory consumerFactory = new CountingKafkaConsumerFactory(() -> consumer);
        RecordingKafkaAdminFactory adminFactory = new RecordingKafkaAdminFactory(createTopicConfig("CreateTime"));
        KafkaSplitManager splitManager = createSplitManager(consumerFactory, adminFactory);

        TupleDomain<ColumnHandle> constraint = TupleDomain.withColumnDomains(ImmutableMap.of(
                PARTITION_ID_COLUMN, Domain.singleValue(BIGINT, 3L),
                TIMESTAMP_COLUMN, Domain.create(
                        SortedRangeSet.copyOf(TIMESTAMP_MILLIS, ImmutableList.of(
                                Range.greaterThanOrEqual(TIMESTAMP_MILLIS, lowerTimestampMillis * MICROSECONDS_PER_MILLISECOND))),
                        false)));

        ConnectorSplitSource splitSource = splitManager.getSplits(
                KafkaTransactionHandle.INSTANCE,
                createSession(false),
                createTableHandle(constraint),
                ImmutableSet.of(),
                Constraint.alwaysTrue());

        List<KafkaSplit> splits = readAllSplits(splitSource);
        TopicPartition partition3 = new TopicPartition(TOPIC, 3);
        assertThat(splits)
                .singleElement()
                .satisfies(split -> {
                    assertThat(split.getPartitionId()).isEqualTo(3);
                    assertThat(split.getMessagesRange()).isEqualTo(new io.trino.plugin.kafka.Range(30, 100));
                });
        assertThat(consumerFactory.createCount()).isEqualTo(1);
        assertThat(consumer.closed()).isTrue();
        assertThat(consumer.beginningOffsetsCalls()).containsExactly(ImmutableSet.of(partition3));
        assertThat(consumer.endOffsetsCalls()).containsExactly(ImmutableSet.of(partition3));
        assertThat(consumer.offsetsForTimesCalls()).containsExactly(ImmutableMap.of(partition3, lowerTimestampMillis));
        assertThat(adminFactory.createCount()).isEqualTo(0);
        assertThat(adminFactory.describeConfigsCount()).isEqualTo(0);
    }

    @Test
    public void testUpperBoundTimestampWithSessionPropertySkipsAdminClient()
            throws Exception
    {
        List<PartitionInfo> partitions = createPartitions(10);
        long upperTimestampMillis = 5_000L;
        RecordingMockConsumer consumer = createConsumer(
                partitions,
                0,
                100,
                (_, timestampMillis) -> new OffsetAndTimestamp(45L, timestampMillis));
        CountingKafkaConsumerFactory consumerFactory = new CountingKafkaConsumerFactory(() -> consumer);
        RecordingKafkaAdminFactory adminFactory = new RecordingKafkaAdminFactory(createTopicConfig("CreateTime"));
        KafkaSplitManager splitManager = createSplitManager(consumerFactory, adminFactory);

        TupleDomain<ColumnHandle> constraint = TupleDomain.withColumnDomains(ImmutableMap.of(
                PARTITION_ID_COLUMN, Domain.singleValue(BIGINT, 3L),
                TIMESTAMP_COLUMN, Domain.create(
                        SortedRangeSet.copyOf(TIMESTAMP_MILLIS, ImmutableList.of(
                                Range.lessThanOrEqual(TIMESTAMP_MILLIS, upperTimestampMillis * MICROSECONDS_PER_MILLISECOND))),
                        false)));

        ConnectorSplitSource splitSource = splitManager.getSplits(
                KafkaTransactionHandle.INSTANCE,
                createSession(true),
                createTableHandle(constraint),
                ImmutableSet.of(),
                Constraint.alwaysTrue());

        List<KafkaSplit> splits = readAllSplits(splitSource);
        TopicPartition partition3 = new TopicPartition(TOPIC, 3);
        assertThat(splits)
                .singleElement()
                .satisfies(split -> {
                    assertThat(split.getPartitionId()).isEqualTo(3);
                    assertThat(split.getMessagesRange()).isEqualTo(new io.trino.plugin.kafka.Range(0, 45));
                });
        assertThat(consumerFactory.createCount()).isEqualTo(1);
        assertThat(consumer.closed()).isTrue();
        assertThat(consumer.offsetsForTimesCalls()).containsExactly(ImmutableMap.of(partition3, upperTimestampMillis));
        assertThat(adminFactory.createCount()).isEqualTo(0);
        assertThat(adminFactory.describeConfigsCount()).isEqualTo(0);
    }

    @Test
    public void testUpperBoundTimestampRespectsTopicTimestampType()
            throws Exception
    {
        List<PartitionInfo> partitions = createPartitions(10);
        long upperTimestampMillis = 5_000L;
        TupleDomain<ColumnHandle> constraint = TupleDomain.withColumnDomains(ImmutableMap.of(
                PARTITION_ID_COLUMN, Domain.singleValue(BIGINT, 3L),
                TIMESTAMP_COLUMN, Domain.create(
                        SortedRangeSet.copyOf(TIMESTAMP_MILLIS, ImmutableList.of(
                                Range.lessThanOrEqual(TIMESTAMP_MILLIS, upperTimestampMillis * MICROSECONDS_PER_MILLISECOND))),
                        false)));
        TopicPartition partition3 = new TopicPartition(TOPIC, 3);

        // LogAppendTime
        RecordingMockConsumer logAppendConsumer = createConsumer(
                partitions,
                0,
                100,
                (_, timestampMillis) -> new OffsetAndTimestamp(45L, timestampMillis));
        CountingKafkaConsumerFactory logAppendConsumerFactory = new CountingKafkaConsumerFactory(() -> logAppendConsumer);
        RecordingKafkaAdminFactory logAppendAdminFactory = new RecordingKafkaAdminFactory(createTopicConfig("LogAppendTime"));
        List<KafkaSplit> logAppendSplits = readAllSplits(createSplitManager(logAppendConsumerFactory, logAppendAdminFactory).getSplits(
                KafkaTransactionHandle.INSTANCE,
                createSession(false),
                createTableHandle(constraint),
                ImmutableSet.of(),
                Constraint.alwaysTrue()));

        assertThat(logAppendSplits)
                .singleElement()
                .satisfies(split -> assertThat(split.getMessagesRange()).isEqualTo(new io.trino.plugin.kafka.Range(0, 45)));
        assertThat(logAppendConsumerFactory.createCount()).isEqualTo(1);
        assertThat(logAppendConsumer.closed()).isTrue();
        assertThat(logAppendConsumer.offsetsForTimesCalls()).containsExactly(ImmutableMap.of(partition3, upperTimestampMillis));
        assertThat(logAppendAdminFactory.createCount()).isEqualTo(1);
        assertThat(logAppendAdminFactory.describeConfigsCount()).isEqualTo(1);
        assertThat(logAppendAdminFactory.closeCount()).isEqualTo(1);

        // CreateTime
        RecordingMockConsumer createTimeConsumer = createConsumer(
                partitions,
                0,
                100,
                (_, timestampMillis) -> new OffsetAndTimestamp(45L, timestampMillis));
        CountingKafkaConsumerFactory createTimeConsumerFactory = new CountingKafkaConsumerFactory(() -> createTimeConsumer);
        RecordingKafkaAdminFactory createTimeAdminFactory = new RecordingKafkaAdminFactory(createTopicConfig("CreateTime"));
        List<KafkaSplit> createTimeSplits = readAllSplits(createSplitManager(createTimeConsumerFactory, createTimeAdminFactory).getSplits(
                KafkaTransactionHandle.INSTANCE,
                createSession(false),
                createTableHandle(constraint),
                ImmutableSet.of(),
                Constraint.alwaysTrue()));

        assertThat(createTimeSplits)
                .singleElement()
                .satisfies(split -> assertThat(split.getMessagesRange()).isEqualTo(new io.trino.plugin.kafka.Range(0, 100)));
        assertThat(createTimeConsumerFactory.createCount()).isEqualTo(1);
        assertThat(createTimeConsumer.closed()).isTrue();
        assertThat(createTimeConsumer.offsetsForTimesCalls()).isEmpty();
        assertThat(createTimeAdminFactory.createCount()).isEqualTo(1);
        assertThat(createTimeAdminFactory.describeConfigsCount()).isEqualTo(1);
        assertThat(createTimeAdminFactory.closeCount()).isEqualTo(1);
    }

    private static KafkaSplitManager createSplitManager(KafkaConsumerFactory consumerFactory, KafkaAdminFactory adminFactory)
    {
        return new KafkaSplitManager(
                consumerFactory,
                new KafkaConfig().setMessagesPerSplit(1000),
                createFilterManager(adminFactory),
                EMPTY_SCHEMA_PROVIDER);
    }

    private static List<KafkaSplit> readAllSplits(ConnectorSplitSource splitSource)
            throws Exception
    {
        ImmutableList.Builder<KafkaSplit> splits = ImmutableList.builder();
        while (!splitSource.isFinished()) {
            splits.addAll(splitSource.getNextBatch(100, DynamicFilterSnapshot.EMPTY).get().stream()
                    .map(KafkaSplit.class::cast)
                    .collect(toImmutableList()));
        }
        return splits.build();
    }

    private static final class CountingKafkaConsumerFactory
            implements KafkaConsumerFactory
    {
        private final Supplier<Consumer<byte[], byte[]>> consumerSupplier;
        private int createCount;

        private CountingKafkaConsumerFactory(Supplier<Consumer<byte[], byte[]>> consumerSupplier)
        {
            this.consumerSupplier = requireNonNull(consumerSupplier, "consumerSupplier is null");
        }

        @Override
        public Consumer<byte[], byte[]> create(ConnectorSession session)
        {
            createCount++;
            return consumerSupplier.get();
        }

        @Override
        public Properties configure(ConnectorSession session)
        {
            return new Properties();
        }

        int createCount()
        {
            return createCount;
        }
    }
}
