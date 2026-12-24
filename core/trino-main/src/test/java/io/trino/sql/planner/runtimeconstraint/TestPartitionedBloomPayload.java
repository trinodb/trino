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
import io.trino.operator.InterpretedHashGenerator;
import io.trino.operator.NullSafeHashCompiler;
import io.trino.spi.Page;
import io.trino.spi.type.Type;
import io.trino.spi.type.TypeOperators;
import io.trino.sql.planner.runtimeconstraint.PartitionedBloomPayload.Partition;
import io.trino.type.TypeDeserializer;
import org.junit.jupiter.api.Test;

import java.util.Arrays;
import java.util.List;
import java.util.stream.LongStream;

import static io.trino.block.BlockAssertions.createRandomLongsBlock;
import static io.trino.block.BlockAssertions.createRandomStringBlock;
import static io.trino.operator.InterpretedHashGenerator.createPagePrefixHashGenerator;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.IntegerType.INTEGER;
import static io.trino.spi.type.VarcharType.VARCHAR;
import static io.trino.sql.ir.ComparisonOperator.EQUAL;
import static io.trino.sql.ir.ComparisonOperator.LESS_THAN;
import static io.trino.type.InternalTypeManager.TESTING_TYPE_MANAGER;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

final class TestPartitionedBloomPayload
{
    private static final List<Type> KEY_TYPES = ImmutableList.of(BIGINT, VARCHAR);
    private static final NullSafeHashCompiler HASH_COMPILER = new NullSafeHashCompiler(new TypeOperators());

    @Test
    void testEveryInsertedKeyIsFound()
    {
        for (List<Type> keyTypes : ImmutableList.<List<Type>>of(ImmutableList.of(BIGINT), KEY_TYPES)) {
            long[] hashes = rawHashes(keyTypes, 20_000);
            long[] inserted = Arrays.copyOf(hashes, 10_000);
            PartitionedBloomPayload payload = build(65_536, 0, 1, keyTypes, inserted);
            assertThat(LongStream.of(inserted).allMatch(hash -> payload.mightContain(0, hash))).isTrue();
            // at 10 or more bits per key, about one other key in a hundred is a false positive
            assertThat(Arrays.stream(hashes, 10_000, 20_000).filter(hash -> payload.mightContain(0, hash)).count()).isLessThan(500);
        }
    }

    @Test
    void testFoldedFilterEqualsNarrowerBuild()
    {
        long[] hashes = LongStream.range(0, 2000).toArray();
        // 2,000 keys at 10 bits per key size the slab to 4 kB, so a larger capacity folds to it in the build
        PartitionedBloomPayload wide = build(65_536, 0, 1, KEY_TYPES, hashes);
        assertThat(wide).isEqualTo(build(4096, 0, 1, KEY_TYPES, hashes));
        PartitionedBloomPayload narrow = build(2048, 0, 1, KEY_TYPES, hashes);
        assertThat(wide.bound(narrow.getRetainedSizeInBytes())).isEqualTo(narrow);
    }

    @Test
    void testUnionMergesDisjointPartitions()
    {
        long[] first = LongStream.range(0, 100).toArray();
        long[] second = LongStream.range(100, 200).toArray();
        RuntimeConstraintPayload union = build(4096, 0, 3, KEY_TYPES, first).union(build(4096, 1, 3, KEY_TYPES, second));
        assertThat(union).isInstanceOfSatisfying(PartitionedBloomPayload.class, payload -> {
            assertThat(payload.partitions()).extracting(Partition::partition).containsExactly(0, 1);
            assertThat(LongStream.of(first).allMatch(hash -> payload.mightContain(0, hash))).isTrue();
            assertThat(LongStream.of(second).allMatch(hash -> payload.mightContain(1, hash))).isTrue();
            // a partition that has not contributed passes every key
            assertThat(payload.isPassAll(2)).isTrue();
        });

        // a replica contributes the same filter again, and a different filter for the same partition conflicts
        assertThat(union.union(build(4096, 1, 3, KEY_TYPES, second))).isEqualTo(union);
        assertThatThrownBy(() -> union.union(build(4096, 1, 3, KEY_TYPES, first)))
                .hasMessage("conflicting Bloom filters for partition 1");
        assertThatThrownBy(() -> union.union(build(4096, 2, 4, KEY_TYPES, first)))
                .hasMessage("Bloom contributions have different partition counts: 3 and 4");
    }

    @Test
    void testBoundFitsTheBudget()
    {
        long[] dense = LongStream.range(0, 8000).toArray();
        long[] sparse = LongStream.range(8000, 8100).toArray();
        // a 4 kB slab holding 8,000 keys at 4 bits per key, and a 128 B slab holding 100 keys at about 10
        PartitionedBloomPayload payload = (PartitionedBloomPayload) build(4096, 0, 2, KEY_TYPES, dense).union(build(4096, 1, 2, KEY_TYPES, sparse));
        assertThat(payload.partitions()).extracting(Partition::slabSizeInBytes).containsExactly(4096L, 128L);

        // halving the dense slab would leave it under 4 bits per key, so it passes every key; the sparse slab still folds
        long budget = payload.getRetainedSizeInBytes() - 4096 - 64;
        PartitionedBloomPayload bounded = payload.bound(budget);
        assertThat(bounded.getRetainedSizeInBytes()).isLessThanOrEqualTo(budget);
        assertThat(bounded.isPassAll(0)).isTrue();
        assertThat(bounded.partitions()).extracting(Partition::slabSizeInBytes).containsExactly(0L, 64L);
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
        // the hub disables an unrestricted union, so one partition passing every key must not read as unrestricted
        assertThat(first.isUnrestricted()).isFalse();
        RuntimeConstraintPayload two = first.union(passAllPartition(1));
        assertThat(two.isUnrestricted()).isFalse();
        assertThat(two.union(build(4096, 2, 3, KEY_TYPES, new long[] {1})).isUnrestricted()).isFalse();
        assertThat(two.union(passAllPartition(2)).isUnrestricted()).isTrue();
        assertThat(PartitionedBloomPayload.passAll(3, KEY_TYPES).isUnrestricted()).isTrue();
    }

    @Test
    void testTransformsKeepTheFilterOrPassAll()
    {
        PartitionedBloomPayload payload = build(4096, 0, 2, ImmutableList.of(BIGINT), new long[] {1, 2, 3});
        assertThat(RuntimeConstraintTransform.comparison(EQUAL, false).apply(payload, null)).isSameAs(payload);
        assertThat(RuntimeConstraintTransform.comparison(EQUAL, true).apply(payload, null)).isSameAs(payload);
        assertThat(RuntimeConstraintTransform.cast(BIGINT).apply(payload, null)).isSameAs(payload);
        // never the membership projection, which would admit every value but lose the kind
        assertThat(RuntimeConstraintTransform.comparison(LESS_THAN, false).apply(payload, null))
                .isEqualTo(PartitionedBloomPayload.passAll(2, ImmutableList.of(BIGINT)));
        assertThat(RuntimeConstraintTransform.cast(INTEGER).apply(payload, null))
                .isEqualTo(PartitionedBloomPayload.passAll(2, ImmutableList.of(BIGINT)));

        assertThat(payload.derive(new RuntimeConstraintDerivation(new RuntimeConstraintId("bloom"), RuntimeConstraintKind.MEMBERSHIP, ImmutableList.of(0)))).isSameAs(payload);
        assertThat(payload.membershipProjection().isUnrestricted()).isTrue();
    }

    @Test
    void testJsonRoundTrip()
    {
        JsonCodec<RuntimeConstraintPayload> codec = new JsonCodecFactory(new JsonMapperProvider()
                .withJsonDeserializers(ImmutableMap.of(Type.class, new TypeDeserializer(TESTING_TYPE_MANAGER)))
                .get())
                .jsonCodec(RuntimeConstraintPayload.class);
        PartitionedBloomPayload payload = (PartitionedBloomPayload) build(4096, 0, 2, KEY_TYPES, LongStream.range(0, 1000).toArray())
                .union(new PartitionedBloomPayload(2, KEY_TYPES, ImmutableList.of(Partition.passAll(1))));

        String json = codec.toJson(payload);
        assertThat(json)
                .contains("\"type\":\"partitioned_bloom\"")
                .doesNotContain("retainedSizeInBytes");
        assertThat(codec.fromJson(json)).isEqualTo(payload);
        assertThat(payload.getEstimatedEncodedSizeInBytes()).isGreaterThanOrEqualTo(json.length());

        // the slab is encoded once and reused by every later serialization
        Partition partition = payload.partitions().getFirst();
        assertThat(partition.encodedSlab()).isSameAs(partition.encodedSlab());
        assertThat(codec.toJson(payload)).isEqualTo(json);
    }

    private static PartitionedBloomPayload build(int slabCapacityBytes, int partition, int partitionCount, List<Type> keyTypes, long[] rawHashes)
    {
        SplitBlockBloomFilterBuilder builder = new SplitBlockBloomFilterBuilder(slabCapacityBytes);
        builder.insert(rawHashes, rawHashes.length);
        return builder.build(partition, partitionCount, keyTypes);
    }

    private static PartitionedBloomPayload passAllPartition(int partition)
    {
        return new PartitionedBloomPayload(3, KEY_TYPES, ImmutableList.of(Partition.passAll(partition)));
    }

    private static long[] rawHashes(List<Type> keyTypes, int rows)
    {
        Page page = new Page(createRandomLongsBlock(rows, 0.0f));
        if (keyTypes.size() > 1) {
            page = page.appendColumn(createRandomStringBlock(rows, 0.0f, 16));
        }
        InterpretedHashGenerator generator = createPagePrefixHashGenerator(keyTypes, HASH_COMPILER);
        long[] hashes = new long[rows];
        generator.hash(page, 0, rows, hashes);
        return hashes;
    }
}
