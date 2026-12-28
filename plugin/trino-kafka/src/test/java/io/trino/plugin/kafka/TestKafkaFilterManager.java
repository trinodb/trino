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

import com.google.common.base.VerifyException;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ImmutableSet;
import io.airlift.slice.Slice;
import io.trino.spi.connector.ColumnHandle;
import io.trino.spi.connector.ConnectorSession;
import io.trino.spi.predicate.Domain;
import io.trino.spi.predicate.Range;
import io.trino.spi.predicate.SortedRangeSet;
import io.trino.spi.predicate.TupleDomain;
import io.trino.testing.TestingConnectorSession;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.Config;
import org.apache.kafka.clients.admin.ConfigEntry;
import org.apache.kafka.clients.admin.DescribeConfigsResult;
import org.apache.kafka.clients.consumer.MockConsumer;
import org.apache.kafka.clients.consumer.OffsetAndTimestamp;
import org.apache.kafka.common.KafkaFuture;
import org.apache.kafka.common.Node;
import org.apache.kafka.common.PartitionInfo;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.config.ConfigResource;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Properties;
import java.util.Set;
import java.util.function.BiFunction;
import java.util.stream.IntStream;

import static com.google.common.collect.ImmutableList.toImmutableList;
import static com.google.common.collect.ImmutableMap.toImmutableMap;
import static com.google.common.reflect.Reflection.newProxy;
import static io.airlift.slice.Slices.utf8Slice;
import static io.trino.plugin.kafka.KafkaInternalFieldManager.InternalFieldId.KEY_FIELD;
import static io.trino.plugin.kafka.KafkaInternalFieldManager.InternalFieldId.OFFSET_TIMESTAMP_FIELD;
import static io.trino.plugin.kafka.KafkaInternalFieldManager.InternalFieldId.PARTITION_ID_FIELD;
import static io.trino.plugin.kafka.KafkaInternalFieldManager.InternalFieldId.PARTITION_OFFSET_FIELD;
import static io.trino.spi.predicate.Domain.multipleValues;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.TimestampType.TIMESTAMP_MILLIS;
import static io.trino.spi.type.Timestamps.MICROSECONDS_PER_MILLISECOND;
import static io.trino.spi.type.VarbinaryType.VARBINARY;
import static io.trino.type.InternalTypeManager.TESTING_TYPE_MANAGER;
import static java.util.Objects.requireNonNull;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

public class TestKafkaFilterManager
{
    static final String TOPIC = "test_topic";
    private static final Node LEADER = new Node(0, "broker", 9092);
    private static final KafkaInternalFieldManager INTERNAL_FIELD_MANAGER = new KafkaInternalFieldManager(TESTING_TYPE_MANAGER, new KafkaConfig());
    private static final KafkaColumnHandle PARTITION_ID_COLUMN = INTERNAL_FIELD_MANAGER.getFieldById(PARTITION_ID_FIELD).getColumnHandle(true);
    private static final KafkaColumnHandle PARTITION_OFFSET_COLUMN = INTERNAL_FIELD_MANAGER.getFieldById(PARTITION_OFFSET_FIELD).getColumnHandle(true);
    private static final KafkaColumnHandle KEY_COLUMN = INTERNAL_FIELD_MANAGER.getFieldById(KEY_FIELD).getColumnHandle(true);
    private static final KafkaColumnHandle TIMESTAMP_COLUMN = INTERNAL_FIELD_MANAGER.getFieldById(OFFSET_TIMESTAMP_FIELD).getColumnHandle(true);

    @Test
    public void testFilterValuesByDomain()
    {
        Set<Long> source = Set.of(1L, 2L, 3L, 4L, 5L, 6L);

        Domain testDomain = Domain.singleValue(BIGINT, 1L);
        assertThat(KafkaFilterManager.filterValuesByDomain(testDomain, source)).isEqualTo(Set.of(1L));

        testDomain = multipleValues(BIGINT, ImmutableList.of(3L, 8L));
        assertThat(KafkaFilterManager.filterValuesByDomain(testDomain, source)).isEqualTo(Set.of(3L));

        testDomain = Domain.create(SortedRangeSet.copyOf(BIGINT,
                        ImmutableList.of(
                                Range.range(BIGINT, 2L, true, 4L, true))),
                false);

        assertThat(KafkaFilterManager.filterValuesByDomain(testDomain, source)).isEqualTo(Set.of(2L, 3L, 4L));
    }

    @Test
    public void testGetKeyPartitions()
    {
        Slice firstKey = utf8Slice("first");
        Slice secondKey = utf8Slice("second");

        assertThat(KafkaFilterManager.getKeyPartitions(Domain.singleValue(VARBINARY, firstKey), 10))
                .contains(ImmutableSet.of(8));
        assertThat(KafkaFilterManager.getKeyPartitions(multipleValues(VARBINARY, ImmutableList.of(firstKey, secondKey)), 10))
                .contains(ImmutableSet.of(2, 8));

        Domain range = Domain.create(
                SortedRangeSet.copyOf(VARBINARY, ImmutableList.of(Range.greaterThan(VARBINARY, firstKey))),
                false);
        assertThat(KafkaFilterManager.getKeyPartitions(range, 10)).isEmpty();

        Domain singleValueAndRange = Domain.create(
                SortedRangeSet.copyOf(VARBINARY, ImmutableList.of(Range.equal(VARBINARY, firstKey), Range.greaterThan(VARBINARY, secondKey))),
                false);
        assertThat(KafkaFilterManager.getKeyPartitions(singleValueAndRange, 10)).isEmpty();

        Domain nullableSingleValue = Domain.create(
                SortedRangeSet.copyOf(VARBINARY, ImmutableList.of(Range.equal(VARBINARY, firstKey))),
                true);
        assertThat(KafkaFilterManager.getKeyPartitions(nullableSingleValue, 10)).isEmpty();

        assertThat(KafkaFilterManager.getKeyPartitions(Domain.singleValue(VARBINARY, utf8Slice("")), 10)).isEmpty();
        assertThat(KafkaFilterManager.getKeyPartitions(Domain.singleValue(VARBINARY, firstKey), 0)).isEmpty();
    }

    @Test
    public void testFilterRangeByDomain()
    {
        Domain testDomain = Domain.singleValue(BIGINT, 1L);
        assertThat(KafkaFilterManager.filterRangeByDomain(testDomain)).isPresent();
        assertThat(KafkaFilterManager.filterRangeByDomain(testDomain).get().begin()).isEqualTo(1L);
        assertThat(KafkaFilterManager.filterRangeByDomain(testDomain).get().end()).isEqualTo(2L);

        testDomain = multipleValues(BIGINT, ImmutableList.of(3L, 8L));
        assertThat(KafkaFilterManager.filterRangeByDomain(testDomain)).isPresent();
        assertThat(KafkaFilterManager.filterRangeByDomain(testDomain).get().begin()).isEqualTo(3L);
        assertThat(KafkaFilterManager.filterRangeByDomain(testDomain).get().end()).isEqualTo(9L);

        testDomain = Domain.create(SortedRangeSet.copyOf(BIGINT,
                        ImmutableList.of(
                                Range.range(BIGINT, 2L, true, 4L, true))),
                false);

        assertThat(KafkaFilterManager.filterRangeByDomain(testDomain)).isPresent();
        assertThat(KafkaFilterManager.filterRangeByDomain(testDomain).get().begin()).isEqualTo(2L);
        assertThat(KafkaFilterManager.filterRangeByDomain(testDomain).get().end()).isEqualTo(5L);
    }

    @Test
    public void testConstraintNoneRejectedWithoutKafkaCalls()
    {
        List<PartitionInfo> partitions = createPartitions(4);
        RecordingMockConsumer consumer = createConsumer(partitions, 0, 100, (_, _) -> null);
        RecordingKafkaAdminFactory adminFactory = new RecordingKafkaAdminFactory(createTopicConfig("CreateTime"));
        KafkaFilterManager filterManager = createFilterManager(adminFactory);

        assertThatThrownBy(() -> filterManager.getKafkaFilterResult(
                createSession(false),
                consumer,
                createTableHandle(TupleDomain.none()),
                partitions))
                .isInstanceOf(VerifyException.class)
                .hasMessage("constraint is none");

        assertThat(consumer.beginningOffsetsCalls()).isEmpty();
        assertThat(consumer.endOffsetsCalls()).isEmpty();
        assertThat(consumer.offsetsForTimesCalls()).isEmpty();
        assertThat(consumer.closed()).isFalse();
        assertThat(adminFactory.createCount()).isEqualTo(0);
        assertThat(adminFactory.describeConfigsCount()).isEqualTo(0);
    }

    @Test
    public void testCombinedPartitionIdAndKeyPushdownUsesUnfilteredCountAndPrunesOffsets()
    {
        List<PartitionInfo> partitions = createPartitions(10);
        RecordingMockConsumer consumer = createConsumer(partitions, 0, 100, (_, _) -> null);
        RecordingKafkaAdminFactory adminFactory = new RecordingKafkaAdminFactory(createTopicConfig("CreateTime"));
        KafkaFilterManager filterManager = createFilterManager(adminFactory);

        // "first" hashes via murmur2 % 10 to partition 8. Restricting _partition_id to {2, 8}
        // would hash to 0 or 1 if the filtered partition count (2) were mistakenly passed.
        TupleDomain<ColumnHandle> constraint = TupleDomain.withColumnDomains(ImmutableMap.of(
                PARTITION_ID_COLUMN, multipleValues(BIGINT, ImmutableList.of(2L, 8L)),
                KEY_COLUMN, Domain.singleValue(VARBINARY, utf8Slice("first"))));

        KafkaFilteringResult result = filterManager.getKafkaFilterResult(
                createSession(false),
                consumer,
                createTableHandle(constraint),
                partitions);

        TopicPartition expectedPartition = new TopicPartition(TOPIC, 8);
        assertThat(result.partitionInfos()).extracting(PartitionInfo::partition).containsExactly(8);
        assertThat(result.partitionBeginOffsets()).containsExactly(Map.entry(expectedPartition, 0L));
        assertThat(result.partitionEndOffsets()).containsExactly(Map.entry(expectedPartition, 100L));
        assertThat(consumer.beginningOffsetsCalls()).containsExactly(ImmutableSet.of(expectedPartition));
        assertThat(consumer.endOffsetsCalls()).containsExactly(ImmutableSet.of(expectedPartition));
        assertThat(consumer.offsetsForTimesCalls()).isEmpty();
        assertThat(consumer.closed()).isFalse();
        assertThat(adminFactory.createCount()).isEqualTo(0);
    }

    @Test
    public void testNonContiguousPartitionOrderPreserved()
    {
        List<PartitionInfo> partitions = ImmutableList.of(
                partitionInfo(8),
                partitionInfo(2),
                partitionInfo(5),
                partitionInfo(0));
        RecordingMockConsumer consumer = createConsumer(partitions, 10, 50, (_, _) -> null);
        RecordingKafkaAdminFactory adminFactory = new RecordingKafkaAdminFactory(createTopicConfig("CreateTime"));
        KafkaFilterManager filterManager = createFilterManager(adminFactory);

        TupleDomain<ColumnHandle> constraint = TupleDomain.withColumnDomains(ImmutableMap.of(
                PARTITION_ID_COLUMN, multipleValues(BIGINT, ImmutableList.of(0L, 8L))));

        KafkaFilteringResult result = filterManager.getKafkaFilterResult(
                createSession(false),
                consumer,
                createTableHandle(constraint),
                partitions);

        assertThat(result.partitionInfos()).extracting(PartitionInfo::partition).containsExactly(8, 0);
        assertThat(consumer.beginningOffsetsCalls()).containsExactly(ImmutableSet.of(new TopicPartition(TOPIC, 8), new TopicPartition(TOPIC, 0)));
        assertThat(consumer.endOffsetsCalls()).containsExactly(ImmutableSet.of(new TopicPartition(TOPIC, 8), new TopicPartition(TOPIC, 0)));
        assertThat(consumer.closed()).isFalse();
    }

    @Test
    public void testEmptyPrunedPartitionsSkipsAllRpcs()
    {
        List<PartitionInfo> partitions = createPartitions(10);
        RecordingMockConsumer consumer = createConsumer(partitions, 0, 100, (_, _) -> new OffsetAndTimestamp(10L, 1_000L));
        RecordingKafkaAdminFactory adminFactory = new RecordingKafkaAdminFactory(createTopicConfig("LogAppendTime"));
        KafkaFilterManager filterManager = createFilterManager(adminFactory);

        TupleDomain<ColumnHandle> constraint = TupleDomain.withColumnDomains(ImmutableMap.of(
                PARTITION_ID_COLUMN, Domain.singleValue(BIGINT, 99L),
                TIMESTAMP_COLUMN, Domain.create(
                        SortedRangeSet.copyOf(TIMESTAMP_MILLIS, ImmutableList.of(
                                Range.range(TIMESTAMP_MILLIS, 1_000L * MICROSECONDS_PER_MILLISECOND, true, 5_000L * MICROSECONDS_PER_MILLISECOND, true))),
                        false)));

        KafkaFilteringResult result = filterManager.getKafkaFilterResult(
                createSession(false),
                consumer,
                createTableHandle(constraint),
                partitions);

        assertThat(result.partitionInfos()).isEmpty();
        assertThat(result.partitionBeginOffsets()).isEmpty();
        assertThat(result.partitionEndOffsets()).isEmpty();
        assertThat(consumer.beginningOffsetsCalls()).isEmpty();
        assertThat(consumer.endOffsetsCalls()).isEmpty();
        assertThat(consumer.offsetsForTimesCalls()).isEmpty();
        assertThat(consumer.closed()).isFalse();
        assertThat(adminFactory.createCount()).isEqualTo(0);
        assertThat(adminFactory.describeConfigsCount()).isEqualTo(0);
    }

    @Test
    public void testEmptyOffsetRangeSkipsTimestampAndDescribeConfigsRpcs()
    {
        List<PartitionInfo> partitions = createPartitions(4);
        RecordingMockConsumer consumer = createConsumer(partitions, 0, 20, (_, _) -> new OffsetAndTimestamp(10L, 1_000L));
        RecordingKafkaAdminFactory adminFactory = new RecordingKafkaAdminFactory(createTopicConfig("LogAppendTime"));
        KafkaFilterManager filterManager = createFilterManager(adminFactory);

        // Partition offset range [50, 60] does not overlap available offsets [0, 20)
        TupleDomain<ColumnHandle> constraint = TupleDomain.withColumnDomains(ImmutableMap.of(
                PARTITION_ID_COLUMN, Domain.singleValue(BIGINT, 1L),
                PARTITION_OFFSET_COLUMN, Domain.create(
                        SortedRangeSet.copyOf(BIGINT, ImmutableList.of(Range.range(BIGINT, 50L, true, 60L, true))),
                        false),
                TIMESTAMP_COLUMN, Domain.create(
                        SortedRangeSet.copyOf(TIMESTAMP_MILLIS, ImmutableList.of(
                                Range.range(TIMESTAMP_MILLIS, 1_000L * MICROSECONDS_PER_MILLISECOND, true, 5_000L * MICROSECONDS_PER_MILLISECOND, true))),
                        false)));

        KafkaFilteringResult result = filterManager.getKafkaFilterResult(
                createSession(false),
                consumer,
                createTableHandle(constraint),
                partitions);

        TopicPartition partition1 = new TopicPartition(TOPIC, 1);
        assertThat(result.partitionBeginOffsets()).containsExactly(Map.entry(partition1, 50L));
        assertThat(result.partitionEndOffsets()).containsExactly(Map.entry(partition1, 20L));
        assertThat(consumer.beginningOffsetsCalls()).containsExactly(ImmutableSet.of(partition1));
        assertThat(consumer.endOffsetsCalls()).containsExactly(ImmutableSet.of(partition1));
        assertThat(consumer.offsetsForTimesCalls()).isEmpty();
        assertThat(consumer.closed()).isFalse();
        assertThat(adminFactory.createCount()).isEqualTo(0);
        assertThat(adminFactory.describeConfigsCount()).isEqualTo(0);
    }

    @Test
    public void testTimestampLowerBoundOnlyReusesConsumerAndSkipsDescribeConfigs()
    {
        List<PartitionInfo> partitions = createPartitions(10);
        long lowerTimestampMillis = 2_000L;
        RecordingMockConsumer consumer = createConsumer(
                partitions,
                0,
                100,
                (_, timestampMillis) -> new OffsetAndTimestamp(timestampMillis == lowerTimestampMillis ? 25L : 80L, timestampMillis));
        RecordingKafkaAdminFactory adminFactory = new RecordingKafkaAdminFactory(createTopicConfig("CreateTime"));
        KafkaFilterManager filterManager = createFilterManager(adminFactory);

        TupleDomain<ColumnHandle> constraint = TupleDomain.withColumnDomains(ImmutableMap.of(
                PARTITION_ID_COLUMN, Domain.singleValue(BIGINT, 3L),
                TIMESTAMP_COLUMN, Domain.create(
                        SortedRangeSet.copyOf(TIMESTAMP_MILLIS, ImmutableList.of(
                                Range.greaterThanOrEqual(TIMESTAMP_MILLIS, lowerTimestampMillis * MICROSECONDS_PER_MILLISECOND))),
                        false)));

        KafkaFilteringResult result = filterManager.getKafkaFilterResult(
                createSession(false),
                consumer,
                createTableHandle(constraint),
                partitions);

        TopicPartition partition3 = new TopicPartition(TOPIC, 3);
        assertThat(result.partitionInfos()).extracting(PartitionInfo::partition).containsExactly(3);
        assertThat(result.partitionBeginOffsets()).containsExactly(Map.entry(partition3, 25L));
        assertThat(result.partitionEndOffsets()).containsExactly(Map.entry(partition3, 100L));
        assertThat(consumer.beginningOffsetsCalls()).containsExactly(ImmutableSet.of(partition3));
        assertThat(consumer.endOffsetsCalls()).containsExactly(ImmutableSet.of(partition3));
        assertThat(consumer.offsetsForTimesCalls()).containsExactly(ImmutableMap.of(partition3, lowerTimestampMillis));
        assertThat(consumer.closed()).isFalse();
        assertThat(adminFactory.createCount()).isEqualTo(0);
        assertThat(adminFactory.describeConfigsCount()).isEqualTo(0);
    }

    @Test
    public void testTimestampUpperBoundWithForcePushdownSessionPropertySkipsDescribeConfigs()
    {
        List<PartitionInfo> partitions = createPartitions(10);
        long upperTimestampMillis = 5_000L;
        RecordingMockConsumer consumer = createConsumer(
                partitions,
                0,
                100,
                (_, timestampMillis) -> new OffsetAndTimestamp(60L, timestampMillis));
        RecordingKafkaAdminFactory adminFactory = new RecordingKafkaAdminFactory(createTopicConfig("CreateTime"));
        KafkaFilterManager filterManager = createFilterManager(adminFactory);

        TupleDomain<ColumnHandle> constraint = TupleDomain.withColumnDomains(ImmutableMap.of(
                PARTITION_ID_COLUMN, Domain.singleValue(BIGINT, 4L),
                TIMESTAMP_COLUMN, Domain.create(
                        SortedRangeSet.copyOf(TIMESTAMP_MILLIS, ImmutableList.of(
                                Range.lessThanOrEqual(TIMESTAMP_MILLIS, upperTimestampMillis * MICROSECONDS_PER_MILLISECOND))),
                        false)));

        KafkaFilteringResult result = filterManager.getKafkaFilterResult(
                createSession(true),
                consumer,
                createTableHandle(constraint),
                partitions);

        TopicPartition partition4 = new TopicPartition(TOPIC, 4);
        assertThat(result.partitionBeginOffsets()).containsExactly(Map.entry(partition4, 0L));
        assertThat(result.partitionEndOffsets()).containsExactly(Map.entry(partition4, 60L));
        assertThat(consumer.offsetsForTimesCalls()).containsExactly(ImmutableMap.of(partition4, upperTimestampMillis));
        assertThat(consumer.closed()).isFalse();
        assertThat(adminFactory.createCount()).isEqualTo(0);
        assertThat(adminFactory.describeConfigsCount()).isEqualTo(0);
    }

    @Test
    public void testTimestampUpperBoundUsesTopicConfigWhenForcePushdownDisabled()
    {
        List<PartitionInfo> partitions = createPartitions(10);
        long upperTimestampMillis = 5_000L;
        TupleDomain<ColumnHandle> constraint = TupleDomain.withColumnDomains(ImmutableMap.of(
                PARTITION_ID_COLUMN, Domain.singleValue(BIGINT, 4L),
                TIMESTAMP_COLUMN, Domain.create(
                        SortedRangeSet.copyOf(TIMESTAMP_MILLIS, ImmutableList.of(
                                Range.lessThanOrEqual(TIMESTAMP_MILLIS, upperTimestampMillis * MICROSECONDS_PER_MILLISECOND))),
                        false)));
        TopicPartition partition4 = new TopicPartition(TOPIC, 4);

        // LogAppendTime enables upper-bound pushdown
        RecordingMockConsumer logAppendConsumer = createConsumer(
                partitions,
                0,
                100,
                (_, timestampMillis) -> new OffsetAndTimestamp(60L, timestampMillis));
        RecordingKafkaAdminFactory logAppendAdminFactory = new RecordingKafkaAdminFactory(createTopicConfig("LogAppendTime"));
        KafkaFilteringResult logAppendResult = createFilterManager(logAppendAdminFactory).getKafkaFilterResult(
                createSession(false),
                logAppendConsumer,
                createTableHandle(constraint),
                partitions);

        assertThat(logAppendResult.partitionEndOffsets()).containsExactly(Map.entry(partition4, 60L));
        assertThat(logAppendConsumer.offsetsForTimesCalls()).containsExactly(ImmutableMap.of(partition4, upperTimestampMillis));
        assertThat(logAppendConsumer.closed()).isFalse();
        assertThat(logAppendAdminFactory.createCount()).isEqualTo(1);
        assertThat(logAppendAdminFactory.describeConfigsCount()).isEqualTo(1);
        assertThat(logAppendAdminFactory.closeCount()).isEqualTo(1);

        // CreateTime disables upper-bound pushdown
        RecordingMockConsumer createTimeConsumer = createConsumer(
                partitions,
                0,
                100,
                (_, timestampMillis) -> new OffsetAndTimestamp(60L, timestampMillis));
        RecordingKafkaAdminFactory createTimeAdminFactory = new RecordingKafkaAdminFactory(createTopicConfig("CreateTime"));
        KafkaFilteringResult createTimeResult = createFilterManager(createTimeAdminFactory).getKafkaFilterResult(
                createSession(false),
                createTimeConsumer,
                createTableHandle(constraint),
                partitions);

        assertThat(createTimeResult.partitionEndOffsets()).containsExactly(Map.entry(partition4, 100L));
        assertThat(createTimeConsumer.offsetsForTimesCalls()).isEmpty();
        assertThat(createTimeConsumer.closed()).isFalse();
        assertThat(createTimeAdminFactory.createCount()).isEqualTo(1);
        assertThat(createTimeAdminFactory.describeConfigsCount()).isEqualTo(1);
        assertThat(createTimeAdminFactory.closeCount()).isEqualTo(1);

        // Missing message.timestamp.type config entry is handled without NPE and disables upper-bound pushdown
        RecordingMockConsumer missingEntryConsumer = createConsumer(
                partitions,
                0,
                100,
                (_, timestampMillis) -> new OffsetAndTimestamp(60L, timestampMillis));
        RecordingKafkaAdminFactory missingEntryAdminFactory = new RecordingKafkaAdminFactory(new Config(ImmutableList.of()));
        KafkaFilteringResult missingEntryResult = createFilterManager(missingEntryAdminFactory).getKafkaFilterResult(
                createSession(false),
                missingEntryConsumer,
                createTableHandle(constraint),
                partitions);

        assertThat(missingEntryResult.partitionEndOffsets()).containsExactly(Map.entry(partition4, 100L));
        assertThat(missingEntryConsumer.offsetsForTimesCalls()).isEmpty();
        assertThat(missingEntryConsumer.closed()).isFalse();
        assertThat(missingEntryAdminFactory.createCount()).isEqualTo(1);
        assertThat(missingEntryAdminFactory.describeConfigsCount()).isEqualTo(1);
        assertThat(missingEntryAdminFactory.closeCount()).isEqualTo(1);
    }

    static KafkaFilterManager createFilterManager(KafkaAdminFactory adminFactory)
    {
        return new KafkaFilterManager(adminFactory, INTERNAL_FIELD_MANAGER, new KafkaConfig());
    }

    static ConnectorSession createSession(boolean forceTimestampUpperBoundPushdown)
    {
        return TestingConnectorSession.builder()
                .setPropertyMetadata(new KafkaSessionProperties(new KafkaConfig()).getSessionProperties())
                .setPropertyValues(ImmutableMap.of("timestamp_upper_bound_force_push_down_enabled", forceTimestampUpperBoundPushdown))
                .build();
    }

    static KafkaTableHandle createTableHandle(TupleDomain<ColumnHandle> constraint)
    {
        return new KafkaTableHandle(
                "default",
                "test_table",
                TOPIC,
                "raw",
                "raw",
                Optional.empty(),
                Optional.empty(),
                Optional.empty(),
                Optional.empty(),
                ImmutableList.of(),
                constraint);
    }

    static List<PartitionInfo> createPartitions(int count)
    {
        return IntStream.range(0, count)
                .mapToObj(TestKafkaFilterManager::partitionInfo)
                .collect(toImmutableList());
    }

    static PartitionInfo partitionInfo(int partitionId)
    {
        return new PartitionInfo(TOPIC, partitionId, LEADER, new Node[0], new Node[0]);
    }

    static RecordingMockConsumer createConsumer(
            List<PartitionInfo> partitions,
            long beginOffset,
            long endOffset,
            BiFunction<TopicPartition, Long, OffsetAndTimestamp> timestampLookup)
    {
        RecordingMockConsumer consumer = new RecordingMockConsumer(timestampLookup);
        consumer.updatePartitions(TOPIC, partitions);
        consumer.updateBeginningOffsets(partitions.stream()
                .collect(toImmutableMap(
                        partition -> new TopicPartition(partition.topic(), partition.partition()),
                        _ -> beginOffset)));
        consumer.updateEndOffsets(partitions.stream()
                .collect(toImmutableMap(
                        partition -> new TopicPartition(partition.topic(), partition.partition()),
                        _ -> endOffset)));
        return consumer;
    }

    static Config createTopicConfig(String timestampType)
    {
        return new Config(ImmutableList.of(new ConfigEntry("message.timestamp.type", timestampType)));
    }

    static final class RecordingMockConsumer
            extends MockConsumer<byte[], byte[]>
    {
        private final List<Set<TopicPartition>> beginningOffsetsCalls = new ArrayList<>();
        private final List<Set<TopicPartition>> endOffsetsCalls = new ArrayList<>();
        private final List<Map<TopicPartition, Long>> offsetsForTimesCalls = new ArrayList<>();
        private final BiFunction<TopicPartition, Long, OffsetAndTimestamp> timestampLookup;

        RecordingMockConsumer(BiFunction<TopicPartition, Long, OffsetAndTimestamp> timestampLookup)
        {
            super("earliest");
            this.timestampLookup = requireNonNull(timestampLookup, "timestampLookup is null");
        }

        @Override
        public synchronized Map<TopicPartition, Long> beginningOffsets(Collection<TopicPartition> partitions)
        {
            beginningOffsetsCalls.add(ImmutableSet.copyOf(partitions));
            return super.beginningOffsets(partitions);
        }

        @Override
        public synchronized Map<TopicPartition, Long> endOffsets(Collection<TopicPartition> partitions)
        {
            endOffsetsCalls.add(ImmutableSet.copyOf(partitions));
            return super.endOffsets(partitions);
        }

        @Override
        public synchronized Map<TopicPartition, OffsetAndTimestamp> offsetsForTimes(Map<TopicPartition, Long> timestampsToSearch)
        {
            offsetsForTimesCalls.add(ImmutableMap.copyOf(timestampsToSearch));
            Map<TopicPartition, OffsetAndTimestamp> result = new HashMap<>();
            timestampsToSearch.forEach((partition, timestamp) -> result.put(partition, timestampLookup.apply(partition, timestamp)));
            return result;
        }

        public List<Set<TopicPartition>> beginningOffsetsCalls()
        {
            return ImmutableList.copyOf(beginningOffsetsCalls);
        }

        public List<Set<TopicPartition>> endOffsetsCalls()
        {
            return ImmutableList.copyOf(endOffsetsCalls);
        }

        public List<Map<TopicPartition, Long>> offsetsForTimesCalls()
        {
            return ImmutableList.copyOf(offsetsForTimesCalls);
        }
    }

    static final class RecordingKafkaAdminFactory
            implements KafkaAdminFactory
    {
        private final Config topicConfig;
        private int createCount;
        private int describeConfigsCount;
        private int closeCount;

        RecordingKafkaAdminFactory(Config topicConfig)
        {
            this.topicConfig = requireNonNull(topicConfig, "topicConfig is null");
        }

        @Override
        public Admin create(ConnectorSession session)
        {
            createCount++;
            return newProxy(Admin.class, (_, method, args) -> switch (method.getName()) {
                case "describeConfigs" -> {
                    describeConfigsCount++;
                    @SuppressWarnings("unchecked")
                    Collection<ConfigResource> resources = (Collection<ConfigResource>) args[0];
                    ImmutableMap.Builder<ConfigResource, KafkaFuture<Config>> values = ImmutableMap.builder();
                    for (ConfigResource resource : resources) {
                        values.put(resource, KafkaFuture.completedFuture(topicConfig));
                    }
                    yield new DescribeConfigsResult(values.buildOrThrow()) {};
                }
                case "close" -> {
                    closeCount++;
                    yield null;
                }
                default -> throw new UnsupportedOperationException("Unexpected Admin method: " + method.getName());
            });
        }

        @Override
        public Properties configure(ConnectorSession session)
        {
            return new Properties();
        }

        public int createCount()
        {
            return createCount;
        }

        public int describeConfigsCount()
        {
            return describeConfigsCount;
        }

        public int closeCount()
        {
            return closeCount;
        }
    }
}
