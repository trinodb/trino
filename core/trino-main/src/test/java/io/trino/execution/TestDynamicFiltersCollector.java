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
package io.trino.execution;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import io.airlift.json.JsonCodec;
import io.airlift.json.JsonCodecFactory;
import io.airlift.json.JsonMapperProvider;
import io.trino.block.BlockJsonSerde;
import io.trino.execution.DynamicFiltersCollector.VersionedDynamicFilterDomains;
import io.trino.operator.TaskContext;
import io.trino.spi.block.Block;
import io.trino.spi.block.RowBlockBuilder;
import io.trino.spi.predicate.Domain;
import io.trino.spi.predicate.ValueSet;
import io.trino.spi.type.RowType;
import io.trino.sql.planner.plan.DynamicFilterId;
import org.junit.jupiter.api.Test;

import java.util.Map;
import java.util.concurrent.ScheduledExecutorService;
import java.util.stream.IntStream;
import java.util.stream.LongStream;

import static com.google.common.collect.ImmutableList.toImmutableList;
import static com.google.common.collect.ImmutableMap.toImmutableMap;
import static io.airlift.slice.Slices.utf8Slice;
import static io.trino.SessionTestUtils.TEST_SESSION;
import static io.trino.execution.DynamicFiltersCollector.INITIAL_DYNAMIC_FILTERS_VERSION;
import static io.trino.execution.DynamicFiltersCollector.MAX_TASK_RESPONSE_SIZE;
import static io.trino.execution.DynamicFiltersCollector.estimateSerializedSize;
import static io.trino.metadata.InternalBlockEncodingSerde.TESTING_BLOCK_ENCODING_SERDE;
import static io.trino.spi.predicate.Domain.multipleValues;
import static io.trino.spi.predicate.Domain.singleValue;
import static io.trino.spi.predicate.Range.range;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.BooleanType.BOOLEAN;
import static io.trino.spi.type.VarcharType.VARCHAR;
import static io.trino.testing.TestingTaskContext.createTaskContext;
import static java.util.Collections.nCopies;
import static java.util.concurrent.Executors.newSingleThreadScheduledExecutor;
import static org.assertj.core.api.Assertions.assertThat;

public class TestDynamicFiltersCollector
{
    private static final JsonCodec<VersionedDynamicFilterDomains> CODEC = new JsonCodecFactory(new JsonMapperProvider()
            .withJsonSerializers(ImmutableMap.of(Block.class, new BlockJsonSerde.Serializer(TESTING_BLOCK_ENCODING_SERDE)))
            .get())
            .jsonCodec(VersionedDynamicFilterDomains.class);

    @Test
    public void testDynamicFiltersCollector()
    {
        DynamicFilterId filter = new DynamicFilterId("filter");
        DynamicFiltersCollector collector = new DynamicFiltersCollector(() -> {});

        VersionedDynamicFilterDomains domains = collector.acknowledgeAndGetNewDomains(INITIAL_DYNAMIC_FILTERS_VERSION);

        // there should be no domains initially
        assertThat(domains.getVersion()).isEqualTo(INITIAL_DYNAMIC_FILTERS_VERSION);
        assertThat(domains.getDynamicFilterDomains()).isEqualTo(ImmutableMap.of());

        Domain initialDomain = multipleValues(BIGINT, ImmutableList.of(1L, 2L, 3L));
        collector.updateDomains(ImmutableMap.of(filter, initialDomain));

        domains = collector.acknowledgeAndGetNewDomains(INITIAL_DYNAMIC_FILTERS_VERSION);
        assertThat(domains.getVersion()).isEqualTo(1L);
        assertThat(domains.getDynamicFilterDomains()).isEqualTo(ImmutableMap.of(filter, initialDomain));

        // make sure domains are still available when requested again with old version
        domains = collector.acknowledgeAndGetNewDomains(INITIAL_DYNAMIC_FILTERS_VERSION);
        assertThat(domains.getVersion()).isEqualTo(1L);
        assertThat(domains.getDynamicFilterDomains()).isEqualTo(ImmutableMap.of(filter, initialDomain));

        // make sure domains are intersected
        collector.updateDomains(ImmutableMap.of(filter, multipleValues(BIGINT, ImmutableList.of(2L))));
        collector.updateDomains(ImmutableMap.of(filter, multipleValues(BIGINT, ImmutableList.of(3L, 4L))));

        domains = collector.acknowledgeAndGetNewDomains(1L);
        assertThat(domains.getVersion()).isEqualTo(3L);
        assertThat(domains.getDynamicFilterDomains()).isEqualTo(ImmutableMap.of(filter, Domain.none(BIGINT)));

        // make sure old domains are removed
        DynamicFilterId filter2 = new DynamicFilterId("filter2");
        collector.updateDomains(ImmutableMap.of(filter2, singleValue(BIGINT, 1L)));
        domains = collector.acknowledgeAndGetNewDomains(3L);
        assertThat(domains.getVersion()).isEqualTo(4L);
        assertThat(domains.getDynamicFilterDomains()).isEqualTo(ImmutableMap.of(filter2, singleValue(BIGINT, 1L)));
    }

    @Test
    public void testLargestDomainsReducedWhenTheyDoNotFit()
    {
        DynamicFilterId text = new DynamicFilterId("text");
        DynamicFilterId small = new DynamicFilterId("small");
        DynamicFilterId large = new DynamicFilterId("large");
        Domain textDomain = multipleValues(VARCHAR, ImmutableList.of(utf8Slice("a".repeat(100_000)), utf8Slice("b".repeat(100_000)), utf8Slice("c".repeat(100_000)), utf8Slice("d".repeat(100_000))));
        Domain smallDomain = evenNumbers(500);
        Domain largeDomain = evenNumbers(1000);

        DynamicFiltersCollector collector = new DynamicFiltersCollector(() -> {}, estimateSerializedSize(largeDomain));
        collector.updateDomains(ImmutableMap.of(text, textDomain, small, smallDomain));
        collector.updateDomains(ImmutableMap.of(large, largeDomain));

        // the range of the large values is smaller than the list, but does not fit either
        Map<DynamicFilterId, Domain> limitedDomains = ImmutableMap.of(
                text, Domain.all(VARCHAR),
                small, smallDomain,
                large, Domain.create(ValueSet.ofRanges(range(BIGINT, 0L, true, 1998L, true)), false));
        assertThat(collector.acknowledgeAndGetNewDomains(INITIAL_DYNAMIC_FILTERS_VERSION).getDynamicFilterDomains()).isEqualTo(limitedDomains);
        // a task takes its final domains without an acknowledgement
        assertThat(collector.getCurrentDynamicFilterDomains().getDynamicFilterDomains()).isEqualTo(limitedDomains);

        // the list fits once the caller has the other domains
        assertThat(collector.acknowledgeAndGetNewDomains(1).getDynamicFilterDomains()).isEqualTo(ImmutableMap.of(large, largeDomain));
    }

    @Test
    public void testTaskDomainsFitResponse()
    {
        // lists of 8-byte values, which the response has with two 4-byte ids for each value
        Domain numbers = evenNumbers(900_000);
        assertThat(serializedSize(sharedDomain(4, numbers))).isGreaterThan(MAX_TASK_RESPONSE_SIZE.toBytes());
        Map<DynamicFilterId, Domain> taskDomains = taskDomains(sharedDomain(4, numbers));
        assertThat(serializedSize(taskDomains)).isLessThan(MAX_TASK_RESPONSE_SIZE.toBytes());
        assertThat(taskDomains.values()).containsOnlyOnce(numbers);

        // rows of 19 bits, which take 14 bytes each in the response
        Domain flags = booleanRows(19);
        assertThat(serializedSize(sharedDomain(10, flags))).isGreaterThan(MAX_TASK_RESPONSE_SIZE.toBytes());
        assertThat(serializedSize(taskDomains(sharedDomain(10, flags)))).isLessThan(MAX_TASK_RESPONSE_SIZE.toBytes());

        // strings that fit together
        Map<DynamicFilterId, Domain> texts = sharedDomain(4, strings(32_000));
        assertThat(taskDomains(texts)).isEqualTo(texts);
    }

    @Test
    public void testEstimatedSerializedSize()
    {
        assertEstimatedSerializedSize(evenNumbers(100_000), 1.2);
        assertEstimatedSerializedSize(strings(32_000), 1.2);
        // a null flag counts as a byte, and a boolean and its null flag as two, but they are written as bits
        assertEstimatedSerializedSize(booleanRows(19), 5);
    }

    private static void assertEstimatedSerializedSize(Domain domain, double maxRatio)
    {
        long serializedSize = serializedSize(sharedDomain(1, domain));
        assertThat(estimateSerializedSize(domain)).isBetween(serializedSize, (long) (serializedSize * maxRatio));
    }

    private static Map<DynamicFilterId, Domain> taskDomains(Map<DynamicFilterId, Domain> domains)
    {
        try (ScheduledExecutorService executor = newSingleThreadScheduledExecutor()) {
            TaskContext taskContext = createTaskContext(executor, executor, TEST_SESSION);
            taskContext.updateDomains(domains);
            return taskContext.acknowledgeAndGetNewDynamicFilterDomains(INITIAL_DYNAMIC_FILTERS_VERSION).getDynamicFilterDomains();
        }
    }

    private static long serializedSize(Map<DynamicFilterId, Domain> domains)
    {
        return CODEC.toJsonBytes(new VersionedDynamicFilterDomains(1, domains)).length;
    }

    private static Map<DynamicFilterId, Domain> sharedDomain(int filterCount, Domain domain)
    {
        return IntStream.range(0, filterCount).boxed()
                .collect(toImmutableMap(filter -> new DynamicFilterId("df_" + filter), _ -> domain));
    }

    private static Domain strings(int count)
    {
        return multipleValues(VARCHAR, IntStream.range(0, count).mapToObj(value -> utf8Slice("%080d".formatted(value))).collect(toImmutableList()));
    }

    /// All rows of the given number of booleans.
    private static Domain booleanRows(int fieldCount)
    {
        RowType type = RowType.anonymous(nCopies(fieldCount, BOOLEAN));
        int rowCount = 1 << fieldCount;
        RowBlockBuilder builder = type.createBlockBuilder(null, rowCount);
        for (int row = 0; row < rowCount; row++) {
            int bits = row;
            builder.buildEntry(fields -> {
                for (int field = 0; field < fieldCount; field++) {
                    BOOLEAN.writeBoolean(fields.get(field), ((bits >> field) & 1) == 1);
                }
            });
        }
        return Domain.create(ValueSet.copyOf(type, builder.build()), false);
    }

    private static Domain evenNumbers(int count)
    {
        return multipleValues(BIGINT, LongStream.range(0, count).map(value -> value * 2).boxed().collect(toImmutableList()));
    }
}
