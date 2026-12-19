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
import org.junit.jupiter.api.Test;

import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

public class TestApproximateMostFrequentHistogram
{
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
}
