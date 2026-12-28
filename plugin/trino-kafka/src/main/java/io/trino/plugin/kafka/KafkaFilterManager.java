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

import com.google.common.annotations.VisibleForTesting;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ImmutableSet;
import com.google.inject.Inject;
import io.airlift.slice.Slice;
import io.trino.plugin.kafka.KafkaInternalFieldManager.InternalFieldId;
import io.trino.spi.TrinoException;
import io.trino.spi.connector.ColumnHandle;
import io.trino.spi.connector.ConnectorSession;
import io.trino.spi.predicate.Domain;
import io.trino.spi.predicate.Ranges;
import io.trino.spi.predicate.SortedRangeSet;
import io.trino.spi.predicate.TupleDomain;
import io.trino.spi.predicate.ValueSet;
import io.trino.spi.type.TimestampType;
import io.trino.spi.type.Type;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.Config;
import org.apache.kafka.clients.admin.ConfigEntry;
import org.apache.kafka.clients.admin.DescribeConfigsResult;
import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.OffsetAndTimestamp;
import org.apache.kafka.common.PartitionInfo;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.config.ConfigResource;
import org.apache.kafka.common.utils.Utils;

import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.function.Function;

import static com.google.common.base.Verify.verify;
import static com.google.common.collect.ImmutableList.toImmutableList;
import static com.google.common.collect.ImmutableMap.toImmutableMap;
import static com.google.common.collect.ImmutableSet.toImmutableSet;
import static io.trino.plugin.kafka.KafkaErrorCode.KAFKA_SPLIT_ERROR;
import static io.trino.plugin.kafka.KafkaInternalFieldManager.InternalFieldId.KEY_FIELD;
import static io.trino.plugin.kafka.KafkaInternalFieldManager.InternalFieldId.OFFSET_TIMESTAMP_FIELD;
import static io.trino.plugin.kafka.KafkaInternalFieldManager.InternalFieldId.PARTITION_ID_FIELD;
import static io.trino.plugin.kafka.KafkaInternalFieldManager.InternalFieldId.PARTITION_OFFSET_FIELD;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.Timestamps.MICROSECONDS_PER_MILLISECOND;
import static java.lang.Math.floorDiv;
import static java.lang.Math.toIntExact;
import static java.lang.String.format;
import static java.util.Objects.requireNonNull;

public class KafkaFilterManager
{
    private static final long INVALID_KAFKA_RANGE_INDEX = -1;
    private static final String TOPIC_CONFIG_TIMESTAMP_KEY = "message.timestamp.type";
    private static final String TOPIC_CONFIG_TIMESTAMP_VALUE_LOG_APPEND_TIME = "LogAppendTime";

    private final KafkaAdminFactory adminFactory;
    private final KafkaInternalFieldManager kafkaInternalFieldManager;
    private final boolean keyPartitionPushdownEnabled;

    @Inject
    public KafkaFilterManager(KafkaAdminFactory adminFactory, KafkaInternalFieldManager kafkaInternalFieldManager, KafkaConfig kafkaConfig)
    {
        this.adminFactory = requireNonNull(adminFactory, "adminFactory is null");
        this.kafkaInternalFieldManager = requireNonNull(kafkaInternalFieldManager, "kafkaInternalFieldManager is null");
        this.keyPartitionPushdownEnabled = requireNonNull(kafkaConfig, "kafkaConfig is null").isKeyPartitionPushdownEnabled();
    }

    public KafkaFilteringResult getKafkaFilterResult(
            ConnectorSession session,
            Consumer<byte[], byte[]> kafkaConsumer,
            KafkaTableHandle kafkaTableHandle,
            List<PartitionInfo> partitionInfos)
    {
        requireNonNull(session, "session is null");
        requireNonNull(kafkaConsumer, "kafkaConsumer is null");
        requireNonNull(kafkaTableHandle, "kafkaTableHandle is null");
        requireNonNull(partitionInfos, "partitionInfos is null");

        TupleDomain<ColumnHandle> constraint = kafkaTableHandle.constraint();
        verify(!constraint.isNone(), "constraint is none");

        if (constraint.isAll()) {
            if (partitionInfos.isEmpty()) {
                return new KafkaFilteringResult(ImmutableList.of(), ImmutableMap.of(), ImmutableMap.of());
            }
            List<TopicPartition> topicPartitions = partitionInfos.stream()
                    .map(KafkaFilterManager::toTopicPartition)
                    .collect(toImmutableList());
            Map<TopicPartition, Long> partitionBeginOffsets = kafkaConsumer.beginningOffsets(topicPartitions);
            Map<TopicPartition, Long> partitionEndOffsets = kafkaConsumer.endOffsets(topicPartitions);
            return new KafkaFilteringResult(partitionInfos, partitionBeginOffsets, partitionEndOffsets);
        }

        Map<String, Domain> domains = constraint.getDomains().orElseThrow()
                .entrySet().stream()
                .collect(toImmutableMap(
                        entry -> ((KafkaColumnHandle) entry.getKey()).getName(),
                        Map.Entry::getValue));

        Set<Long> partitionIds = partitionInfos.stream()
                .map(partitionInfo -> (long) partitionInfo.partition())
                .collect(toImmutableSet());
        Set<Long> partitionIdsFiltered = getDomain(PARTITION_ID_FIELD, domains)
                .map(domain -> filterValuesByDomain(domain, partitionIds))
                .orElse(partitionIds);

        // Push down key using the unfiltered total partition count so murmur2 hashing matches Kafka's partitioner
        if (keyPartitionPushdownEnabled) {
            Optional<Set<Integer>> keyPartitions = getDomain(KEY_FIELD, domains)
                    .flatMap(domain -> getKeyPartitions(domain, partitionInfos.size()));
            if (keyPartitions.isPresent()) {
                Set<Integer> allowedKeyPartitions = keyPartitions.get();
                partitionIdsFiltered = partitionIdsFiltered.stream()
                        .filter(partitionId -> allowedKeyPartitions.contains(toIntExact(partitionId)))
                        .collect(toImmutableSet());
            }
        }

        Set<Long> finalPartitionIdsFiltered = partitionIdsFiltered;
        List<PartitionInfo> filteredPartitionInfos = partitionInfos.stream()
                .filter(partitionInfo -> finalPartitionIdsFiltered.contains((long) partitionInfo.partition()))
                .collect(toImmutableList());

        if (filteredPartitionInfos.isEmpty()) {
            return new KafkaFilteringResult(ImmutableList.of(), ImmutableMap.of(), ImmutableMap.of());
        }

        List<TopicPartition> filteredTopicPartitions = filteredPartitionInfos.stream()
                .map(KafkaFilterManager::toTopicPartition)
                .collect(toImmutableList());
        Map<TopicPartition, Long> partitionBeginOffsets = kafkaConsumer.beginningOffsets(filteredTopicPartitions);
        Map<TopicPartition, Long> partitionEndOffsets = kafkaConsumer.endOffsets(filteredTopicPartitions);

        Optional<Range> offsetRanged = getDomain(PARTITION_OFFSET_FIELD, domains)
                .flatMap(KafkaFilterManager::filterRangeByDomain);
        Optional<Range> offsetTimestampRanged = getDomain(OFFSET_TIMESTAMP_FIELD, domains)
                .flatMap(KafkaFilterManager::filterRangeByDomain);

        // Push down offset
        if (offsetRanged.isPresent()) {
            Range range = offsetRanged.get();
            partitionBeginOffsets = overridePartitionBeginOffsets(
                    partitionBeginOffsets,
                    _ -> (range.begin() != INVALID_KAFKA_RANGE_INDEX) ? Optional.of(range.begin()) : Optional.empty());
            partitionEndOffsets = overridePartitionEndOffsets(
                    partitionEndOffsets,
                    _ -> (range.end() != INVALID_KAFKA_RANGE_INDEX) ? Optional.of(range.end()) : Optional.empty());
        }

        // Push down timestamp if possible
        if (offsetTimestampRanged.isPresent()) {
            Range timestampRange = offsetTimestampRanged.get();
            // Filter negative value to avoid java.lang.IllegalArgumentException when using Consumer.offsetsForTimes
            if (timestampRange.begin() > INVALID_KAFKA_RANGE_INDEX) {
                long partitionBeginTimestamp = floorDiv(timestampRange.begin(), MICROSECONDS_PER_MILLISECOND);
                Map<TopicPartition, Long> partitionBeginTimestamps = nonEmptyPartitionTimestamps(
                        partitionBeginOffsets,
                        partitionEndOffsets,
                        partitionBeginTimestamp);
                if (!partitionBeginTimestamps.isEmpty()) {
                    Map<TopicPartition, Optional<Long>> beginOffsets = findOffsetsForTimestampGreaterOrEqual(kafkaConsumer, partitionBeginTimestamps);
                    partitionBeginOffsets = overridePartitionBeginOffsets(
                            partitionBeginOffsets,
                            partition -> beginOffsets.getOrDefault(partition, Optional.empty()));
                }
            }
            if (timestampRange.end() > INVALID_KAFKA_RANGE_INDEX) {
                long partitionEndTimestamp = floorDiv(timestampRange.end(), MICROSECONDS_PER_MILLISECOND);
                Map<TopicPartition, Long> partitionEndTimestamps = nonEmptyPartitionTimestamps(
                        partitionBeginOffsets,
                        partitionEndOffsets,
                        partitionEndTimestamp);
                if (!partitionEndTimestamps.isEmpty() && isTimestampUpperBoundPushdownEnabled(session, kafkaTableHandle.topicName())) {
                    Map<TopicPartition, Optional<Long>> endOffsets = findOffsetsForTimestampGreaterOrEqual(kafkaConsumer, partitionEndTimestamps);
                    partitionEndOffsets = overridePartitionEndOffsets(
                            partitionEndOffsets,
                            partition -> endOffsets.getOrDefault(partition, Optional.empty()));
                }
            }
        }

        return new KafkaFilteringResult(filteredPartitionInfos, partitionBeginOffsets, partitionEndOffsets);
    }

    @VisibleForTesting
    static Optional<Set<Integer>> getKeyPartitions(Domain keyDomain, int numPartitions)
    {
        if (numPartitions == 0 || !keyDomain.isNullableDiscreteSet() || keyDomain.isNullAllowed()) {
            return Optional.empty();
        }
        ImmutableSet.Builder<Integer> partitions = ImmutableSet.builder();
        for (Object value : keyDomain.getNullableDiscreteSet().getNonNullValues()) {
            if (!(value instanceof Slice slice) || slice.length() == 0) {
                // A null key is returned as an empty key and can be stored in any partition
                return Optional.empty();
            }
            partitions.add(Utils.toPositive(Utils.murmur2(slice.getBytes())) % numPartitions);
        }
        return Optional.of(partitions.build());
    }

    private Optional<Domain> getDomain(InternalFieldId internalFieldId, Map<String, Domain> columnNameToDomain)
    {
        String columnName = kafkaInternalFieldManager.getFieldById(internalFieldId).getColumnName();
        return Optional.ofNullable(columnNameToDomain.get(columnName));
    }

    private boolean isTimestampUpperBoundPushdownEnabled(ConnectorSession session, String topic)
    {
        if (KafkaSessionProperties.isTimestampUpperBoundPushdownEnabled(session)) {
            return true;
        }
        try (Admin adminClient = adminFactory.create(session)) {
            ConfigResource topicResource = new ConfigResource(ConfigResource.Type.TOPIC, topic);

            DescribeConfigsResult describeResult = adminClient.describeConfigs(ImmutableSet.of(topicResource));
            Map<ConfigResource, Config> configMap = describeResult.all().get();

            if (configMap != null) {
                Config config = configMap.get(topicResource);
                if (config != null) {
                    ConfigEntry entry = config.get(TOPIC_CONFIG_TIMESTAMP_KEY);
                    if (entry != null && TOPIC_CONFIG_TIMESTAMP_VALUE_LOG_APPEND_TIME.equals(entry.value())) {
                        return true;
                    }
                }
            }
        }
        catch (Exception e) {
            throw new TrinoException(KAFKA_SPLIT_ERROR, format("Failed to get configuration for topic '%s'", topic), e);
        }
        return false;
    }

    private static TopicPartition toTopicPartition(PartitionInfo partitionInfo)
    {
        return new TopicPartition(partitionInfo.topic(), partitionInfo.partition());
    }

    private static Map<TopicPartition, Long> nonEmptyPartitionTimestamps(
            Map<TopicPartition, Long> partitionBeginOffsets,
            Map<TopicPartition, Long> partitionEndOffsets,
            long timestamp)
    {
        ImmutableMap.Builder<TopicPartition, Long> timestamps = ImmutableMap.builder();
        partitionBeginOffsets.forEach((partition, beginOffset) -> {
            Long endOffset = partitionEndOffsets.get(partition);
            if (endOffset == null || beginOffset < endOffset) {
                timestamps.put(partition, timestamp);
            }
        });
        return timestamps.buildOrThrow();
    }

    private static Map<TopicPartition, Optional<Long>> findOffsetsForTimestampGreaterOrEqual(Consumer<byte[], byte[]> kafkaConsumer, Map<TopicPartition, Long> timestamps)
    {
        Map<TopicPartition, OffsetAndTimestamp> topicPartitionOffsetAndTimestamps = kafkaConsumer.offsetsForTimes(timestamps);
        return topicPartitionOffsetAndTimestamps.entrySet().stream()
                .collect(toImmutableMap(Map.Entry::getKey, entry -> Optional.ofNullable(entry.getValue()).map(OffsetAndTimestamp::offset)));
    }

    private static Map<TopicPartition, Long> overridePartitionBeginOffsets(
            Map<TopicPartition, Long> partitionBeginOffsets,
            Function<TopicPartition, Optional<Long>> overrideFunction)
    {
        ImmutableMap.Builder<TopicPartition, Long> partitionFilteredBeginOffsetsBuilder = ImmutableMap.builder();
        partitionBeginOffsets.forEach((partition, partitionIndex) -> {
            Optional<Long> newOffset = overrideFunction.apply(partition);
            partitionFilteredBeginOffsetsBuilder.put(partition, newOffset.map(index -> Long.max(partitionIndex, index)).orElse(partitionIndex));
        });
        return partitionFilteredBeginOffsetsBuilder.buildOrThrow();
    }

    private static Map<TopicPartition, Long> overridePartitionEndOffsets(
            Map<TopicPartition, Long> partitionEndOffsets,
            Function<TopicPartition, Optional<Long>> overrideFunction)
    {
        ImmutableMap.Builder<TopicPartition, Long> partitionFilteredEndOffsetsBuilder = ImmutableMap.builder();
        partitionEndOffsets.forEach((partition, partitionIndex) -> {
            Optional<Long> newOffset = overrideFunction.apply(partition);
            partitionFilteredEndOffsetsBuilder.put(partition, newOffset.map(index -> Long.min(partitionIndex, index)).orElse(partitionIndex));
        });
        return partitionFilteredEndOffsetsBuilder.buildOrThrow();
    }

    @VisibleForTesting
    public static Optional<Range> filterRangeByDomain(Domain domain)
    {
        Long low = INVALID_KAFKA_RANGE_INDEX;
        Long high = INVALID_KAFKA_RANGE_INDEX;
        if (domain.isSingleValue()) {
            // still return range for single value case like (_partition_offset=XXX or _timestamp=XXX)
            low = (long) domain.getSingleValue();
            high = (long) domain.getSingleValue();
        }
        else {
            ValueSet valueSet = domain.getValues();
            if (valueSet instanceof SortedRangeSet sortedRangeSet) {
                // still return range for single value case like (_partition_offset in (XXX1,XXX2) or _timestamp in XXX1, XXX2)
                Ranges ranges = sortedRangeSet.getRanges();
                List<io.trino.spi.predicate.Range> rangeList = ranges.getOrderedRanges();
                if (rangeList.stream().allMatch(io.trino.spi.predicate.Range::isSingleValue)) {
                    List<Long> values = rangeList.stream()
                            .map(range -> (Long) range.getSingleValue())
                            .collect(toImmutableList());
                    low = Collections.min(values);
                    high = Collections.max(values);
                }
                else {
                    io.trino.spi.predicate.Range span = ranges.getSpan();
                    low = getLowIncludedValue(span).orElse(low);
                    high = getHighIncludedValue(span).orElse(high);
                }
            }
        }
        if (high != INVALID_KAFKA_RANGE_INDEX) {
            high = high + 1;
        }
        return Optional.of(new Range(low, high));
    }

    @VisibleForTesting
    public static Set<Long> filterValuesByDomain(Domain domain, Set<Long> sourceValues)
    {
        requireNonNull(sourceValues, "sourceValues is none");
        if (domain.isSingleValue()) {
            long singleValue = (long) domain.getSingleValue();
            return sourceValues.stream().filter(sourceValue -> sourceValue == singleValue).collect(toImmutableSet());
        }
        ValueSet valueSet = domain.getValues();
        if (valueSet instanceof SortedRangeSet sortedRangeSet) {
            Ranges ranges = sortedRangeSet.getRanges();
            List<io.trino.spi.predicate.Range> rangeList = ranges.getOrderedRanges();
            if (rangeList.stream().allMatch(io.trino.spi.predicate.Range::isSingleValue)) {
                return rangeList.stream()
                        .map(range -> (Long) range.getSingleValue())
                        .filter(sourceValues::contains)
                        .collect(toImmutableSet());
            }
            // still return values for range case like (_partition_id > 1)
            io.trino.spi.predicate.Range span = ranges.getSpan();
            long low = getLowIncludedValue(span).orElse(0L);
            long high = getHighIncludedValue(span).orElse(Long.MAX_VALUE);
            return sourceValues.stream()
                    .filter(item -> item >= low && item <= high)
                    .collect(toImmutableSet());
        }
        return sourceValues;
    }

    private static Optional<Long> getLowIncludedValue(io.trino.spi.predicate.Range range)
    {
        long step = nativeRepresentationGranularity(range.getType());
        return range.getLowValue()
                .map(Long.class::cast)
                .map(value -> range.isLowInclusive() ? value : value + step);
    }

    private static Optional<Long> getHighIncludedValue(io.trino.spi.predicate.Range range)
    {
        long step = nativeRepresentationGranularity(range.getType());
        return range.getHighValue()
                .map(Long.class::cast)
                .map(value -> range.isHighInclusive() ? value : value - step);
    }

    private static long nativeRepresentationGranularity(Type type)
    {
        if (type == BIGINT) {
            return 1;
        }
        if (type instanceof TimestampType timestampType && timestampType.getPrecision() == 3) {
            // native representation is in microseconds
            return 1000;
        }
        throw new IllegalArgumentException("Unsupported type: " + type);
    }
}
