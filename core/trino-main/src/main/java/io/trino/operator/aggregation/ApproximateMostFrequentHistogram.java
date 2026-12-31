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

import com.clearspring.analytics.stream.Counter;
import com.clearspring.analytics.stream.StreamSummary;
import com.clearspring.analytics.util.ListNode2;
import com.clearspring.analytics.util.Pair;
import com.google.common.annotations.VisibleForTesting;
import com.google.common.collect.ImmutableMap;
import io.airlift.slice.DynamicSliceOutput;
import io.airlift.slice.Slice;
import io.airlift.slice.SliceInput;

import java.util.List;
import java.util.Map;
import java.util.function.ToLongFunction;

import static com.google.common.base.Preconditions.checkArgument;
import static io.airlift.slice.SizeOf.instanceSize;
import static io.trino.spi.StandardErrorCode.INVALID_FUNCTION_ARGUMENT;
import static io.trino.util.Failures.checkCondition;
import static java.lang.Math.min;
import static java.lang.Math.toIntExact;
import static java.util.Objects.requireNonNull;

/**
 * Calculate the histogram approximately for topk elements based on the
 * <i>Space-Saving</i> algorithm and the <i>Stream-Summary</i> data structure
 * as described in:
 * <i>Efficient Computation of Frequent and Top-k Elements in Data Streams</i>
 * by Metwally, Agrawal, and Abbadi
 */
public class ApproximateMostFrequentHistogram<K>
{
    private static final byte FORMAT_TAG = 0;
    private static final int INSTANCE_SIZE = instanceSize(ApproximateMostFrequentHistogram.class);
    private static final int STREAM_SUMMARY_SIZE = instanceSize(StreamSummary.class);
    private static final int LIST_NODE2_SIZE = instanceSize(ListNode2.class);
    private static final int COUNTER_SIZE = instanceSize(Counter.class);
    // HashMap.Node: 12-byte header, int hash, and key, value, and next references
    private static final int HASH_MAP_NODE_SIZE = 32;
    // the HashMap table stays sized above the entry count, at about two references per entry
    private static final int HASH_MAP_TABLE_SLOT_SIZE = 8;

    private final StreamSummary<K> streamSummary;
    private final int maxBuckets;
    private final int capacity;
    private final ApproximateMostFrequentBucketSerializer<K> serializer;
    private final ApproximateMostFrequentBucketDeserializer<K> deserializer;
    private final ToLongFunction<K> keySize;
    private long keysSize;

    static void checkArguments(long buckets, long capacity)
    {
        checkCondition(buckets >= 2, INVALID_FUNCTION_ARGUMENT, "approx_most_frequent bucket count must be greater than one");
        checkCondition(buckets <= Integer.MAX_VALUE, INVALID_FUNCTION_ARGUMENT, "approx_most_frequent bucket count must be less than or equal to %s; found %s", Integer.MAX_VALUE, buckets);
        checkCondition(capacity >= 1, INVALID_FUNCTION_ARGUMENT, "approx_most_frequent capacity must be greater than zero");
        checkCondition(capacity <= Integer.MAX_VALUE, INVALID_FUNCTION_ARGUMENT, "approx_most_frequent capacity must be less than or equal to %s; found %s", Integer.MAX_VALUE, capacity);
    }

    /**
     * @param maxBuckets The maximum number of elements stored in the bucket.
     * @param capacity The maximum capacity of the stream summary data structure.
     * @param serializer It serializes a bucket into varbinary slice.
     * @param deserializer It appends a bucket into the histogram.
     * @param keySize It estimates the in-memory size of a stored key.
     */
    public ApproximateMostFrequentHistogram(
            int maxBuckets,
            int capacity,
            ApproximateMostFrequentBucketSerializer<K> serializer,
            ApproximateMostFrequentBucketDeserializer<K> deserializer,
            ToLongFunction<K> keySize)
    {
        requireNonNull(serializer, "serializer is null");
        requireNonNull(deserializer, "deserializer is null");
        requireNonNull(keySize, "keySize is null");
        streamSummary = new StreamSummary<>(capacity);
        this.maxBuckets = maxBuckets;
        this.capacity = capacity;
        this.serializer = serializer;
        this.deserializer = deserializer;
        this.keySize = keySize;
    }

    public ApproximateMostFrequentHistogram(
            Slice serialized,
            ApproximateMostFrequentBucketSerializer<K> serializer,
            ApproximateMostFrequentBucketDeserializer<K> deserializer,
            ToLongFunction<K> keySize)
    {
        SliceInput input = serialized.getInput();

        checkArgument(input.readByte() == FORMAT_TAG, "Unsupported format tag");

        this.maxBuckets = input.readInt();
        this.capacity = input.readInt();
        int bucketSize = input.readInt();
        this.streamSummary = new StreamSummary<>(capacity);
        this.serializer = serializer;
        this.deserializer = deserializer;
        this.keySize = requireNonNull(keySize, "keySize is null");

        for (int i = 0; i < bucketSize; i++) {
            this.deserializer.deserialize(input, this);
        }
    }

    public void add(K value)
    {
        add(value, 1);
    }

    public void add(K value, long incrementCount)
    {
        Pair<Boolean, K> result = streamSummary.offerReturnAll(value, toIntExact(incrementCount));
        if (result.left) {
            keysSize += keySize.applyAsLong(value);
        }
        if (result.right != null) {
            keysSize -= keySize.applyAsLong(result.right);
        }
    }

    public Slice serialize()
    {
        List<Counter<K>> counters = topK(maxBuckets);
        int estimatedSliceSize = Byte.BYTES + // FORMAT_TAG
                Integer.BYTES + // maxBuckets
                Integer.BYTES + // capacity
                Integer.BYTES + // Counters size
                counters.size() * Long.BYTES * 2; // Bytes allocated for item and count. Although the estimation is not correct for variable length slices, it should work.
        DynamicSliceOutput output = new DynamicSliceOutput(estimatedSliceSize);
        output.appendByte(FORMAT_TAG);
        output.appendInt(maxBuckets);
        output.appendInt(capacity);
        output.appendInt(counters.size());
        // Serialize key and counts.
        for (Counter<K> counter : counters) {
            serializer.serialize(counter.getItem(), counter.getCount(), output);
        }

        return output.slice();
    }

    public void merge(ApproximateMostFrequentHistogram<K> other)
    {
        List<Counter<K>> counters = other.topK(capacity);
        for (Counter<K> counter : counters) {
            add(counter.getItem(), counter.getCount());
        }
    }

    public void forEachBucket(BucketConsumer<K> consumer)
    {
        List<Counter<K>> counters = topK(maxBuckets);
        for (Counter<K> counter : counters) {
            consumer.process(counter.getItem(), counter.getCount());
        }
    }

    private List<Counter<K>> topK(int limit)
    {
        // StreamSummary.topK allocates a list with capacity for the requested number of elements, even when the summary holds fewer
        return streamSummary.topK(min(limit, streamSummary.size()));
    }

    @VisibleForTesting
    public Map<K, Long> getBuckets()
    {
        ImmutableMap.Builder<K, Long> buckets = ImmutableMap.builder();
        forEachBucket(buckets::put);

        return buckets.buildOrThrow();
    }

    public long estimatedInMemorySize()
    {
        // imperfect estimate of the size of the underlying StreamSummary. TODO: reimplement StreamSummary with flat structures and proper size accounting
        return INSTANCE_SIZE +
                STREAM_SUMMARY_SIZE +
                (long) streamSummary.size() * (LIST_NODE2_SIZE + COUNTER_SIZE + HASH_MAP_NODE_SIZE + HASH_MAP_TABLE_SLOT_SIZE) +
                keysSize;
    }
}
