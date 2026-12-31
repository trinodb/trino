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
package io.trino.sql.planner.runtimeconstraint;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import io.airlift.json.JsonCodec;
import io.airlift.json.JsonCodecFactory;
import io.airlift.json.JsonMapperProvider;
import io.airlift.slice.DynamicSliceOutput;
import io.airlift.slice.Slice;
import io.trino.spi.type.Type;
import io.trino.sql.planner.runtimeconstraint.PartitionedBloomPayload.Partition;
import io.trino.type.TypeDeserializer;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Optional;
import java.util.stream.LongStream;

import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.VarcharType.VARCHAR;
import static io.trino.sql.planner.runtimeconstraint.RuntimeConstraintProtocol.CURRENT_FORMAT_VERSION;
import static io.trino.type.InternalTypeManager.TESTING_TYPE_MANAGER;
import static java.nio.charset.StandardCharsets.UTF_8;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

final class TestPartitionedBloomPayload
{
    private static final List<Type> KEY_TYPES = ImmutableList.of(BIGINT, VARCHAR);

    @Test
    void testUnionMergesDisjointPartitions()
    {
        long[] first = LongStream.range(0, 100).toArray();
        long[] second = LongStream.range(100, 200).toArray();
        RuntimeConstraintPayload union = build(4096, 0, 3, first).union(build(4096, 1, 3, second));
        assertThat(union).isInstanceOfSatisfying(PartitionedBloomPayload.class, payload -> {
            assertThat(payload.partitions()).extracting(Partition::partition).containsExactly(0, 1);
            assertThat(LongStream.of(first).allMatch(hash -> payload.mightContain(0, hash))).isTrue();
            assertThat(LongStream.of(second).allMatch(hash -> payload.mightContain(1, hash))).isTrue();
            // a partition that has not contributed passes every key
            assertThat(payload.isPassAll(2)).isTrue();
        });

        // a replica contributes the same filter again, and a different filter for the same partition conflicts
        assertThat(union.union(build(4096, 1, 3, second))).isEqualTo(union);
        assertThatThrownBy(() -> union.union(build(4096, 1, 3, first)))
                .hasMessage("conflicting Bloom filters for partition 1");
        assertThatThrownBy(() -> union.union(build(4096, 2, 4, first)))
                .hasMessage("Bloom contributions have different partition counts: 3 and 4");
    }

    @Test
    void testBoundFitsTheBudget()
    {
        long[] dense = LongStream.range(0, 8000).toArray();
        long[] sparse = LongStream.range(8000, 8100).toArray();
        // a 4 kB slab holding 8,000 keys at 4 bits per key, and a 128 B slab holding 100 keys at about 10
        PartitionedBloomPayload payload = (PartitionedBloomPayload) build(4096, 0, 2, dense).union(build(4096, 1, 2, sparse));
        assertThat(slabSizes(payload)).containsExactly(4096, 128);

        // halving the dense slab would leave it under 4 bits per key, so it passes every key; the sparse slab still folds
        long budget = payload.getRetainedSizeInBytes() - 4096 - 64;
        PartitionedBloomPayload bounded = payload.bound(budget);
        assertThat(bounded.getRetainedSizeInBytes()).isLessThanOrEqualTo(budget);
        assertThat(bounded.isPassAll(0)).isTrue();
        assertThat(slabSizes(bounded)).containsExactly(0, 64);
        assertThat(LongStream.of(sparse).allMatch(hash -> bounded.mightContain(1, hash))).isTrue();

        // a budget below any slab leaves every partition passing every key
        PartitionedBloomPayload tiny = payload.bound(1);
        assertThat(tiny.partitions()).allMatch(Partition::isPassAll);
        assertThat(tiny.isUnrestricted()).isTrue();
    }

    @Test
    void testUnrestrictedOnlyWhenEveryPartitionPassesAll()
    {
        RuntimeConstraintPayload first = passAllPartition(0);
        // the coordinator disables an unrestricted union, so one partition passing every key must not read as unrestricted
        assertThat(first.isUnrestricted()).isFalse();
        RuntimeConstraintPayload two = first.union(passAllPartition(1));
        assertThat(two.isUnrestricted()).isFalse();
        assertThat(two.union(build(4096, 2, 3, new long[] {1})).isUnrestricted()).isFalse();
        assertThat(two.union(passAllPartition(2)).isUnrestricted()).isTrue();

        // a contribution that cannot be delivered passes every key of its partitions, and still combines with the others
        PartitionedBloomPayload filtered = build(4096, 2, 3, new long[] {1});
        assertThat(filtered.toUnrestricted()).isEqualTo(passAllPartition(2));
        assertThat(two.union(filtered.toUnrestricted()).isUnrestricted()).isTrue();
    }

    @Test
    void testRoundTrip()
    {
        JsonCodec<RuntimeConstraintPayload> codec = new JsonCodecFactory(new JsonMapperProvider()
                .withJsonDeserializers(ImmutableMap.of(Type.class, new TypeDeserializer(TESTING_TYPE_MANAGER)))
                .get())
                .jsonCodec(RuntimeConstraintPayload.class);
        PartitionedBloomPayload payload = (PartitionedBloomPayload) build(4096, 0, 2, LongStream.range(0, 1000).toArray())
                .union(passAllPartition(2, 1));

        String json = codec.toJson(payload);
        assertThat(json)
                .contains("\"type\":\"partitioned_bloom\"")
                .doesNotContain("retainedSizeInBytes");
        assertThat(codec.fromJson(json)).isEqualTo(payload);
        assertThatThrownBy(() -> codec.fromJson("{\"type\":\"partitioned_bloom\",\"partitionCount\":%s,\"keyTypes\":[\"bigint\"],\"partitions\":[]}".formatted(Integer.MAX_VALUE)))
                .hasRootCauseMessage("invalid partitionCount: 2147483647");
        assertThat(payload.getEstimatedEncodedSizeInBytes()).isGreaterThanOrEqualTo(json.length());

        // the binary form the coordinator sends to the probe side's producers
        Slice encoded = payload.encode();
        assertThat(PartitionedBloomPayload.decode(encoded, TESTING_TYPE_MANAGER)).isEqualTo(payload);
        assertThatThrownBy(() -> PartitionedBloomPayload.decode(encoded.slice(0, encoded.length() - Long.BYTES), TESTING_TYPE_MANAGER))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> PartitionedBloomPayload.decode(encoded.slice(0, 6), TESTING_TYPE_MANAGER))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("Bloom payload is truncated");
        // one partition of one bigint key whose slab length is negative
        DynamicSliceOutput negativeSlab = new DynamicSliceOutput(64);
        negativeSlab.writeInt(CURRENT_FORMAT_VERSION);
        negativeSlab.writeInt(1);
        negativeSlab.writeInt(1);
        negativeSlab.writeInt(6);
        negativeSlab.writeBytes("bigint".getBytes(UTF_8));
        negativeSlab.writeInt(1);
        negativeSlab.writeInt(0);
        negativeSlab.writeLong(1);
        negativeSlab.writeInt(-Long.BYTES);
        assertThatThrownBy(() -> PartitionedBloomPayload.decode(negativeSlab.slice(), TESTING_TYPE_MANAGER))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("invalid slab size: -8");
        // a partition count no stage has, which the decoder refuses before allocating anything for it
        DynamicSliceOutput hugePartitionCount = new DynamicSliceOutput(16);
        hugePartitionCount.writeInt(CURRENT_FORMAT_VERSION);
        hugePartitionCount.writeInt(Integer.MAX_VALUE);
        hugePartitionCount.writeInt(0);
        hugePartitionCount.writeInt(0);
        assertThatThrownBy(() -> PartitionedBloomPayload.decode(hugePartitionCount.slice(), TESTING_TYPE_MANAGER))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("invalid partitionCount: 2147483647");
    }

    private static PartitionedBloomPayload build(int slabCapacityBytes, int partition, int partitionCount, long[] rawHashes)
    {
        SplitBlockBloomFilterBuilder builder = new SplitBlockBloomFilterBuilder(slabCapacityBytes);
        builder.insert(rawHashes, rawHashes.length);
        return PartitionedBloomPayload.ofPartition(partitionCount, KEY_TYPES, partition, builder.build());
    }

    private static PartitionedBloomPayload passAllPartition(int partition)
    {
        return passAllPartition(3, partition);
    }

    private static PartitionedBloomPayload passAllPartition(int partitionCount, int partition)
    {
        return PartitionedBloomPayload.ofPartition(partitionCount, KEY_TYPES, partition, Optional.empty());
    }

    private static List<Integer> slabSizes(PartitionedBloomPayload payload)
    {
        return payload.partitions().stream()
                .map(partition -> partition.filter().map(SplitBlockBloomFilter::slabSizeInBytes).orElse(0))
                .toList();
    }
}
