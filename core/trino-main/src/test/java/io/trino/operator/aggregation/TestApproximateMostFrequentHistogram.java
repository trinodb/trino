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
package io.trino.operator.aggregation;

import com.google.common.collect.ImmutableMap;
import io.airlift.slice.Slice;
import io.airlift.slice.Slices;
import io.trino.metadata.TestingFunctionResolution;
import io.trino.spi.block.Block;
import io.trino.sql.analyzer.TypeDescriptorProvider;
import io.trino.sql.query.QueryAssertions;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;
import org.junit.jupiter.api.parallel.Execution;

import java.util.List;
import java.util.Map;

import static io.trino.block.BlockAssertions.createLongsBlock;
import static io.trino.block.BlockAssertions.createRepeatedValuesBlock;
import static io.trino.block.BlockAssertions.createStringsBlock;
import static io.trino.operator.aggregation.AggregationTestUtils.assertAggregation;
import static io.trino.operator.aggregation.AggregationTestUtils.assertAggregationFails;
import static io.trino.spi.StandardErrorCode.INVALID_FUNCTION_ARGUMENT;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.VarcharType.VARCHAR;
import static io.trino.sql.analyzer.TypeDescriptorProvider.fromTypes;
import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.TestInstance.Lifecycle.PER_CLASS;
import static org.junit.jupiter.api.parallel.ExecutionMode.CONCURRENT;

@TestInstance(PER_CLASS)
@Execution(CONCURRENT)
public class TestApproximateMostFrequentHistogram
{
    private static final TestingFunctionResolution FUNCTION_RESOLUTION = new TestingFunctionResolution();
    private static final List<TypeDescriptorProvider> BIGINT_PARAMETERS = fromTypes(BIGINT, BIGINT, BIGINT);
    private static final List<TypeDescriptorProvider> VARCHAR_PARAMETERS = fromTypes(BIGINT, VARCHAR, BIGINT);
    private static final long VALID_WHEN_TRUNCATED_TO_INTEGER = (1L << Integer.SIZE) + 3;

    private QueryAssertions assertions;

    @BeforeAll
    public void init()
    {
        assertions = new QueryAssertions();
    }

    @AfterAll
    public void teardown()
    {
        assertions.close();
        assertions = null;
    }

    @Test
    public void testLongHistogram()
    {
        ApproximateMostFrequentHistogram<Long> histogram = new ApproximateMostFrequentHistogram<Long>(3, 15, LongApproximateMostFrequentStateSerializer::serializeBucket, LongApproximateMostFrequentStateSerializer::deserializeBucket, LongApproximateMostFrequentStateSerializer::estimatedKeySize);

        histogram.add(1L);
        histogram.add(1L);
        histogram.add(2L);
        histogram.add(3L);
        histogram.add(4L);

        Map<Long, Long> buckets = histogram.getBuckets();

        assertThat(buckets).hasSize(3);
        assertThat(buckets).isEqualTo(ImmutableMap.of(1L, 2L, 2L, 1L, 3L, 1L));
    }

    @Test
    public void testLongRoundtrip()
    {
        ApproximateMostFrequentHistogram<Long> original = new ApproximateMostFrequentHistogram<Long>(3, 15, LongApproximateMostFrequentStateSerializer::serializeBucket, LongApproximateMostFrequentStateSerializer::deserializeBucket, LongApproximateMostFrequentStateSerializer::estimatedKeySize);

        original.add(1L);
        original.add(1L);
        original.add(2L);
        original.add(3L);
        original.add(4L);

        Slice serialized = original.serialize();

        ApproximateMostFrequentHistogram<Long> deserialized = new ApproximateMostFrequentHistogram<Long>(serialized, LongApproximateMostFrequentStateSerializer::serializeBucket, LongApproximateMostFrequentStateSerializer::deserializeBucket, LongApproximateMostFrequentStateSerializer::estimatedKeySize);

        assertThat(deserialized.getBuckets()).isEqualTo(original.getBuckets());
    }

    @Test
    public void testMerge()
    {
        ApproximateMostFrequentHistogram<Long> histogram1 = new ApproximateMostFrequentHistogram<Long>(3, 15, LongApproximateMostFrequentStateSerializer::serializeBucket, LongApproximateMostFrequentStateSerializer::deserializeBucket, LongApproximateMostFrequentStateSerializer::estimatedKeySize);

        histogram1.add(1L);
        histogram1.add(1L);
        histogram1.add(2L);

        ApproximateMostFrequentHistogram<Long> histogram2 = new ApproximateMostFrequentHistogram<Long>(3, 15, LongApproximateMostFrequentStateSerializer::serializeBucket, LongApproximateMostFrequentStateSerializer::deserializeBucket, LongApproximateMostFrequentStateSerializer::estimatedKeySize);
        histogram2.add(3L);
        histogram2.add(4L);

        histogram1.merge(histogram2);
        Map<Long, Long> buckets = histogram1.getBuckets();

        assertThat(buckets).hasSize(3);
        assertThat(buckets).isEqualTo(ImmutableMap.of(1L, 2L, 2L, 1L, 3L, 1L));
    }

    @Test
    public void testLongMergeOverMaxbuckets()
    {
        ApproximateMostFrequentHistogram<Long> histogram1 = new ApproximateMostFrequentHistogram<Long>(3, 15, LongApproximateMostFrequentStateSerializer::serializeBucket, LongApproximateMostFrequentStateSerializer::deserializeBucket, LongApproximateMostFrequentStateSerializer::estimatedKeySize);

        histogram1.add(1L);
        histogram1.add(1L);
        histogram1.add(2L);
        histogram1.add(2L);
        histogram1.add(3L);
        histogram1.add(3L);
        histogram1.add(3L);
        histogram1.add(4L);

        ApproximateMostFrequentHistogram<Long> histogram2 = new ApproximateMostFrequentHistogram<Long>(3, 15, LongApproximateMostFrequentStateSerializer::serializeBucket, LongApproximateMostFrequentStateSerializer::deserializeBucket, LongApproximateMostFrequentStateSerializer::estimatedKeySize);
        histogram2.add(1L);
        histogram2.add(1L);
        histogram2.add(2L);
        histogram2.add(2L);
        histogram2.add(3L);
        histogram2.add(4L);
        histogram2.add(4L);

        histogram1.merge(histogram2);
        Map<Long, Long> buckets = histogram1.getBuckets();

        assertThat(buckets).hasSize(3);
        assertThat(buckets).isEqualTo(ImmutableMap.of(1L, 4L, 2L, 4L, 3L, 4L));
    }

    @Test
    public void testStringHistogram()
    {
        ApproximateMostFrequentHistogram<Slice> histogram = new ApproximateMostFrequentHistogram<Slice>(3, 15, StringApproximateMostFrequentStateSerializer::serializeBucket, StringApproximateMostFrequentStateSerializer::deserializeBucket, StringApproximateMostFrequentStateSerializer::estimatedKeySize);

        histogram.add(Slices.utf8Slice("A"));
        histogram.add(Slices.utf8Slice("A"));
        histogram.add(Slices.utf8Slice("B"));
        histogram.add(Slices.utf8Slice("C"));
        histogram.add(Slices.utf8Slice("D"));

        Map<Slice, Long> buckets = histogram.getBuckets();

        assertThat(buckets).hasSize(3);
        assertThat(buckets).isEqualTo(ImmutableMap.of(Slices.utf8Slice("A"), 2L, Slices.utf8Slice("B"), 1L, Slices.utf8Slice("C"), 1L));
    }

    @Test
    public void testStringRoundtrip()
    {
        ApproximateMostFrequentHistogram<Slice> original = new ApproximateMostFrequentHistogram<Slice>(3, 15, StringApproximateMostFrequentStateSerializer::serializeBucket, StringApproximateMostFrequentStateSerializer::deserializeBucket, StringApproximateMostFrequentStateSerializer::estimatedKeySize);

        original.add(Slices.utf8Slice("A"));
        original.add(Slices.utf8Slice("A"));
        original.add(Slices.utf8Slice("B"));
        original.add(Slices.utf8Slice("C"));
        original.add(Slices.utf8Slice("D"));

        Slice serialized = original.serialize();

        ApproximateMostFrequentHistogram<Slice> deserialized = new ApproximateMostFrequentHistogram<Slice>(serialized, StringApproximateMostFrequentStateSerializer::serializeBucket, StringApproximateMostFrequentStateSerializer::deserializeBucket, StringApproximateMostFrequentStateSerializer::estimatedKeySize);

        assertThat(deserialized.getBuckets()).isEqualTo(original.getBuckets());
    }

    @Test
    public void testStringEvictionReleasesKeyMemory()
    {
        ApproximateMostFrequentHistogram<Slice> histogram = new ApproximateMostFrequentHistogram<Slice>(1, 1, StringApproximateMostFrequentStateSerializer::serializeBucket, StringApproximateMostFrequentStateSerializer::deserializeBucket, StringApproximateMostFrequentStateSerializer::estimatedKeySize);
        histogram.add(Slices.utf8Slice("evicted key"));
        histogram.add(Slices.utf8Slice("A"));

        ApproximateMostFrequentHistogram<Slice> expected = new ApproximateMostFrequentHistogram<Slice>(1, 1, StringApproximateMostFrequentStateSerializer::serializeBucket, StringApproximateMostFrequentStateSerializer::deserializeBucket, StringApproximateMostFrequentStateSerializer::estimatedKeySize);
        expected.add(Slices.utf8Slice("A"));

        assertThat(histogram.getBuckets()).isEqualTo(ImmutableMap.of(Slices.utf8Slice("A"), 2L));
        assertThat(histogram.estimatedInMemorySize()).isEqualTo(expected.estimatedInMemorySize());
    }

    @Test
    public void testStringMergeOverMaxbuckets()
    {
        ApproximateMostFrequentHistogram<Slice> histogram1 = new ApproximateMostFrequentHistogram<Slice>(3, 15, StringApproximateMostFrequentStateSerializer::serializeBucket, StringApproximateMostFrequentStateSerializer::deserializeBucket, StringApproximateMostFrequentStateSerializer::estimatedKeySize);

        histogram1.add(Slices.utf8Slice("A"));
        histogram1.add(Slices.utf8Slice("A"));
        histogram1.add(Slices.utf8Slice("B"));
        histogram1.add(Slices.utf8Slice("B"));
        histogram1.add(Slices.utf8Slice("C"));
        histogram1.add(Slices.utf8Slice("C"));
        histogram1.add(Slices.utf8Slice("C"));
        histogram1.add(Slices.utf8Slice("D"));

        ApproximateMostFrequentHistogram<Slice> histogram2 = new ApproximateMostFrequentHistogram<Slice>(3, 15, StringApproximateMostFrequentStateSerializer::serializeBucket, StringApproximateMostFrequentStateSerializer::deserializeBucket, StringApproximateMostFrequentStateSerializer::estimatedKeySize);
        histogram2.add(Slices.utf8Slice("A"));
        histogram2.add(Slices.utf8Slice("A"));
        histogram2.add(Slices.utf8Slice("B"));
        histogram2.add(Slices.utf8Slice("B"));
        histogram2.add(Slices.utf8Slice("C"));
        histogram2.add(Slices.utf8Slice("D"));
        histogram2.add(Slices.utf8Slice("D"));

        histogram1.merge(histogram2);
        Map<Slice, Long> buckets = histogram1.getBuckets();

        assertThat(buckets).hasSize(3);
        assertThat(buckets).isEqualTo(ImmutableMap.of(Slices.utf8Slice("A"), 4L, Slices.utf8Slice("B"), 4L, Slices.utf8Slice("C"), 4L));
    }

    @Test
    public void testTooLargeBuckets()
    {
        for (long buckets : new long[] {Integer.MAX_VALUE + 1L, VALID_WHEN_TRUNCATED_TO_INTEGER, Long.MAX_VALUE}) {
            assertInvalidArguments(buckets, 10, "approx_most_frequent bucket count must be less than or equal to 2147483647; found " + buckets);
        }
    }

    @Test
    public void testTooSmallCapacity()
    {
        for (long capacity : new long[] {0, -1, Long.MIN_VALUE}) {
            assertInvalidArguments(3, capacity, "approx_most_frequent capacity must be greater than zero");
        }
    }

    @Test
    public void testTooLargeCapacity()
    {
        for (long capacity : new long[] {Integer.MAX_VALUE + 1L, VALID_WHEN_TRUNCATED_TO_INTEGER, Long.MAX_VALUE}) {
            assertInvalidArguments(3, capacity, "approx_most_frequent capacity must be less than or equal to 2147483647; found " + capacity);
        }
    }

    @Test
    public void testSmallestCapacity()
    {
        assertAggregation(FUNCTION_RESOLUTION, "approx_most_frequent", BIGINT_PARAMETERS, ImmutableMap.of(7L, 2L), createRepeatedValuesBlock(3, 2), createLongsBlock(7, 7), createRepeatedValuesBlock(1, 2));
        assertAggregation(FUNCTION_RESOLUTION, "approx_most_frequent", VARCHAR_PARAMETERS, ImmutableMap.of("g", 2L), createRepeatedValuesBlock(3, 2), createStringsBlock("g", "g"), createRepeatedValuesBlock(1, 2));
    }

    @Test
    public void testLargestBuckets()
    {
        assertMostFrequent(Integer.MAX_VALUE, 10, ImmutableMap.of(1L, 3L, 2L, 2L, 3L, 1L), ImmutableMap.of("a", 3L, "b", 2L, "c", 1L));
    }

    @Test
    public void testLargestCapacity()
    {
        assertMostFrequent(2, Integer.MAX_VALUE, ImmutableMap.of(1L, 3L, 2L, 2L), ImmutableMap.of("a", 3L, "b", 2L));
    }

    @Test
    public void testExtremeArgumentsInQuery()
    {
        assertThat(assertions.query("SELECT approx_most_frequent(2147483647, x, 2147483647) FROM (VALUES BIGINT '1', 1, 2) t(x)"))
                .matches("SELECT MAP(ARRAY[BIGINT '1', 2], ARRAY[BIGINT '2', 1])");
        assertThat(assertions.query("SELECT approx_most_frequent(3, x, 2147483648) FROM (VALUES BIGINT '1', 1, 2) t(x)"))
                .failure()
                .hasErrorCode(INVALID_FUNCTION_ARGUMENT)
                .hasMessage("approx_most_frequent capacity must be less than or equal to 2147483647; found 2147483648");
    }

    private static void assertInvalidArguments(long buckets, long capacity, String expectedMessage)
    {
        assertAggregationFails(FUNCTION_RESOLUTION, "approx_most_frequent", BIGINT_PARAMETERS, createLongsBlock(buckets), createLongsBlock(1), createLongsBlock(capacity))
                .hasErrorCode(INVALID_FUNCTION_ARGUMENT)
                .hasMessage(expectedMessage);
        assertAggregationFails(FUNCTION_RESOLUTION, "approx_most_frequent", VARCHAR_PARAMETERS, createLongsBlock(buckets), createStringsBlock("a"), createLongsBlock(capacity))
                .hasErrorCode(INVALID_FUNCTION_ARGUMENT)
                .hasMessage(expectedMessage);
    }

    private static void assertMostFrequent(long buckets, long capacity, Map<Long, Long> expectedBigint, Map<String, Long> expectedVarchar)
    {
        Block bucketsBlock = createRepeatedValuesBlock(buckets, 6);
        Block capacityBlock = createRepeatedValuesBlock(capacity, 6);
        assertAggregation(FUNCTION_RESOLUTION, "approx_most_frequent", BIGINT_PARAMETERS, expectedBigint, bucketsBlock, createLongsBlock(1, 1, 1, 2, 2, 3), capacityBlock);
        assertAggregation(FUNCTION_RESOLUTION, "approx_most_frequent", VARCHAR_PARAMETERS, expectedVarchar, bucketsBlock, createStringsBlock("a", "a", "a", "b", "b", "c"), capacityBlock);
    }
}
