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

import com.fasterxml.jackson.annotation.JsonCreator;
import com.fasterxml.jackson.annotation.JsonIgnore;
import com.fasterxml.jackson.annotation.JsonProperty;
import com.google.common.collect.ImmutableList;
import io.trino.spi.predicate.Domain;
import io.trino.spi.type.Type;
import jakarta.annotation.Nullable;

import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Base64;
import java.util.List;
import java.util.Objects;
import java.util.Optional;

import static com.google.common.base.MoreObjects.toStringHelper;
import static com.google.common.base.Preconditions.checkArgument;
import static com.google.common.collect.ImmutableList.toImmutableList;
import static io.airlift.slice.SizeOf.instanceSize;
import static io.airlift.slice.SizeOf.sizeOf;
import static io.airlift.slice.SizeOf.sizeOfLongArray;
import static io.airlift.slice.SizeOf.sizeOfObjectArray;
import static io.airlift.units.DataSize.succinctBytes;
import static io.trino.sql.ir.ComparisonOperator.EQUAL;
import static io.trino.sql.planner.runtimeconstraint.RuntimeConstraintNullMatchMode.ORDINARY;
import static it.unimi.dsi.fastutil.HashCommon.murmurHash3;
import static java.util.Objects.requireNonNull;

/// Split-block Bloom filters over the build key tuple of a partitioned join, one per partition of the probe side exchange.
///
/// Each join task contributes the filter of its own build keys as one partition, so a probe side producer tests a row only
/// against the filter of the partition it sends the row to. A partition that has not contributed is absent, and one that
/// passes every key holds no filter. A filter is a slab of 256-bit blocks, a power of two of them, in the Parquet
/// split-block layout: a key sets one bit in each of the eight 32-bit words of one block. Keys are the stock raw row
/// hashes of the build and the partitioner, remixed with the murmur3 finalizer. The block index masks the high half of
/// the remixed hash rather than scaling it, so folding a slab in half gives exactly the slab built at half the width.
///
/// The payload belongs to [RuntimeConstraintKind#MEMBERSHIP] constraints. Its membership projection admits every value,
/// so connectors and the coordinator mirror ignore it.
public final class PartitionedBloomPayload
        implements RuntimeConstraintPayload
{
    public static final int BLOCK_BYTES = 32;
    /// A slab with fewer bits per key passes too many keys to be worth testing, so it passes every key instead.
    public static final int MIN_BITS_PER_KEY = 4;

    static final int LONGS_PER_BLOCK = BLOCK_BYTES / Long.BYTES;

    private static final int INSTANCE_SIZE = instanceSize(PartitionedBloomPayload.class);
    // Parquet's split-block salts, one per 32-bit word of a block
    private static final int[] SALT = {
            0x47B6137B, 0x44974D91, 0x8824AD5B, 0xA2B7289D,
            0x705495C7, 0x2DF1424B, 0x9EFC4947, 0x5C6BFB31,
    };
    // an allowance for the JSON around the base64 slabs
    private static final long ENCODED_PAYLOAD_OVERHEAD = 128;
    private static final long ENCODED_KEY_TYPE_OVERHEAD = 64;
    private static final long ENCODED_PARTITION_OVERHEAD = 96;

    private final int partitionCount;
    private final List<Type> keyTypes;
    // indexed by partition; null where the partition has not contributed
    private final Partition[] partitions;
    private final long retainedSizeInBytes;

    @JsonCreator
    public PartitionedBloomPayload(
            @JsonProperty("partitionCount") int partitionCount,
            @JsonProperty("keyTypes") List<Type> keyTypes,
            @JsonProperty("partitions") List<Partition> partitions)
    {
        checkArgument(partitionCount > 0, "partitionCount must be positive");
        this.partitionCount = partitionCount;
        this.keyTypes = ImmutableList.copyOf(requireNonNull(keyTypes, "keyTypes is null"));
        checkArgument(!keyTypes.isEmpty(), "keyTypes is empty");
        this.partitions = new Partition[partitionCount];
        long retainedSizeInBytes = INSTANCE_SIZE + sizeOf(this.partitions);
        for (Partition partition : requireNonNull(partitions, "partitions is null")) {
            checkArgument(partition.partition() < partitionCount, "partition %s is out of range for %s partitions", partition.partition(), partitionCount);
            checkArgument(this.partitions[partition.partition()] == null, "duplicate partition: %s", partition.partition());
            this.partitions[partition.partition()] = partition;
            retainedSizeInBytes += partition.getRetainedSizeInBytes();
        }
        this.retainedSizeInBytes = retainedSizeInBytes;
    }

    /// A payload in which every partition passes every key.
    public static PartitionedBloomPayload passAll(int partitionCount, List<Type> keyTypes)
    {
        ImmutableList.Builder<Partition> partitions = ImmutableList.builderWithExpectedSize(partitionCount);
        for (int partition = 0; partition < partitionCount; partition++) {
            partitions.add(Partition.passAll(partition));
        }
        return new PartitionedBloomPayload(partitionCount, keyTypes, partitions.build());
    }

    /// The bytes that `partitionCount` contributions of one partition each retain beyond their slabs, which is more than
    /// their union retains beyond its slabs. A budget of the slabs plus this overhead holds every partition's slab, whether
    /// the coordinator holds the contributions apart, as it does before their source registers, or merged.
    public static long overheadBytes(int partitionCount)
    {
        checkArgument(partitionCount > 0, "partitionCount must be positive");
        return partitionCount * (INSTANCE_SIZE + sizeOfObjectArray(partitionCount) + Partition.INSTANCE_SIZE + sizeOfLongArray(0));
    }

    @JsonProperty
    public int partitionCount()
    {
        return partitionCount;
    }

    @JsonProperty
    public List<Type> keyTypes()
    {
        return keyTypes;
    }

    /// The partitions that have contributed, in partition order.
    @JsonProperty
    public List<Partition> partitions()
    {
        return Arrays.stream(partitions)
                .filter(Objects::nonNull)
                .collect(toImmutableList());
    }

    /// Whether the partition tests no key, because it has not contributed or passes every key.
    public boolean isPassAll(int partition)
    {
        Partition filter = partitions[partition];
        return filter == null || filter.isPassAll();
    }

    /// Whether the partition may hold a build key with the given stock raw row hash.
    public boolean mightContain(int partition, long rawHash)
    {
        Partition filter = partitions[partition];
        return filter == null || filter.mightContain(rawHash);
    }

    @Override
    public RuntimeMembershipPayload membershipProjection()
    {
        return new RuntimeMembershipPayload(keyTypes.stream().map(Domain::all).toList(), ORDINARY);
    }

    /// Whether every partition has contributed and passes every key. A union of only some partitions restricts the rows of
    /// the others, so it is not unrestricted even when each of its partitions passes every key.
    @JsonIgnore
    @Override
    public boolean isUnrestricted()
    {
        for (Partition partition : partitions) {
            if (partition == null || !partition.isPassAll()) {
                return false;
            }
        }
        return true;
    }

    /// The partitions this payload holds, each passing every key. The partitions still combine with the filters of the
    /// others, where unrestricted membership would turn the whole union into membership.
    @Override
    public PartitionedBloomPayload toUnrestricted()
    {
        return new PartitionedBloomPayload(
                partitionCount,
                keyTypes,
                Arrays.stream(partitions)
                        .filter(Objects::nonNull)
                        .map(partition -> Partition.passAll(partition.partition()))
                        .collect(toImmutableList()));
    }

    /// The retained size excludes the base64 form a partition memoizes once it is serialized, so it does not change
    /// while a holder accounts for it.
    @JsonIgnore
    @Override
    public long getRetainedSizeInBytes()
    {
        return retainedSizeInBytes;
    }

    @JsonIgnore
    @Override
    public long getEstimatedEncodedSizeInBytes()
    {
        long size = ENCODED_PAYLOAD_OVERHEAD + ENCODED_KEY_TYPE_OVERHEAD * keyTypes.size();
        for (Partition partition : partitions) {
            if (partition != null) {
                size += ENCODED_PARTITION_OVERHEAD + base64Length(partition.slabSizeInBytes());
            }
        }
        return size;
    }

    /// Merges the partitions of two contributions. A partition both hold must be identical, as a replica's is.
    @Override
    public RuntimeConstraintPayload union(RuntimeConstraintPayload other)
    {
        if (!(other instanceof PartitionedBloomPayload bloom)) {
            return RuntimeConstraintPayload.super.union(other);
        }
        checkArgument(partitionCount == bloom.partitionCount, "Bloom contributions have different partition counts: %s and %s", partitionCount, bloom.partitionCount);
        checkArgument(keyTypes.equals(bloom.keyTypes), "Bloom contributions have different key types: %s and %s", keyTypes, bloom.keyTypes);
        Partition[] merged = partitions.clone();
        boolean changed = false;
        for (Partition partition : bloom.partitions) {
            if (partition == null) {
                continue;
            }
            Partition existing = merged[partition.partition()];
            if (existing == null) {
                merged[partition.partition()] = partition;
                changed = true;
            }
            else {
                checkArgument(existing.equals(partition), "conflicting Bloom filters for partition %s", partition.partition());
            }
        }
        if (!changed) {
            return this;
        }
        return new PartitionedBloomPayload(partitionCount, keyTypes, present(merged));
    }

    /// The filter covers the whole key tuple, whichever lanes the derivation names.
    @Override
    public PartitionedBloomPayload derive(RuntimeConstraintDerivation derivation)
    {
        return this;
    }

    /// Folds the largest slab in half until the payload fits. A slab that folding would leave under [#MIN_BITS_PER_KEY]
    /// bits per key, or that cannot fold further, passes every key instead.
    @Override
    public PartitionedBloomPayload bound(long maxRetainedBytes)
    {
        if (retainedSizeInBytes <= maxRetainedBytes) {
            return this;
        }
        // the slab length each partition folds to, or -1 where the partition holds no slab
        int[] slabLongs = new int[partitionCount];
        for (int partition = 0; partition < partitionCount; partition++) {
            Partition filter = partitions[partition];
            slabLongs[partition] = (filter == null || filter.isPassAll()) ? -1 : filter.slab.length;
        }
        long size = retainedSizeInBytes;
        while (size > maxRetainedBytes) {
            int largest = -1;
            for (int partition = 0; partition < partitionCount; partition++) {
                if (slabLongs[partition] > 0 && (largest < 0 || slabLongs[partition] > slabLongs[largest])) {
                    largest = partition;
                }
            }
            if (largest < 0) {
                break;
            }
            int longs = slabLongs[largest];
            int halved = longs / 2;
            if (halved < LONGS_PER_BLOCK || (long) halved * Long.SIZE < MIN_BITS_PER_KEY * partitions[largest].keyCount()) {
                slabLongs[largest] = -1;
                size -= sizeOfLongArray(longs);
            }
            else {
                slabLongs[largest] = halved;
                size -= sizeOfLongArray(longs) - sizeOfLongArray(halved);
            }
        }
        Partition[] bounded = new Partition[partitionCount];
        for (int partition = 0; partition < partitionCount; partition++) {
            Partition filter = partitions[partition];
            if (filter == null || filter.isPassAll() || slabLongs[partition] == filter.slab.length) {
                bounded[partition] = filter;
            }
            else if (slabLongs[partition] < 0) {
                bounded[partition] = Partition.passAll(partition);
            }
            else {
                bounded[partition] = new Partition(partition, filter.keyCount(), fold(filter.slab, slabLongs[partition]));
            }
        }
        return new PartitionedBloomPayload(partitionCount, keyTypes, present(bounded));
    }

    /// Equality, under any null handling, and a cast to the key type leave the filter as it is, because the probe side
    /// passes rows with null keys. Any other transformation passes every key, rather than falling back to the projection.
    @Override
    public Optional<RuntimeConstraintPayload> transform(RuntimeConstraintTransform transform, RuntimeConstraintTransform.Context context)
    {
        boolean preserved = switch (transform.kind()) {
            case IDENTITY -> true;
            case COMPARISON -> transform.operator() == EQUAL;
            case CAST -> keyTypes.equals(ImmutableList.of(transform.targetType().orElseThrow()));
        };
        if (preserved) {
            return Optional.of(this);
        }
        return Optional.of(passAll(partitionCount, keyTypes));
    }

    /// The partition count, the size of the filters, and how many partitions pass every key.
    @Override
    public Optional<String> statisticsSummary()
    {
        long passAll = 0;
        long slabBytes = 0;
        for (int partition = 0; partition < partitionCount; partition++) {
            if (isPassAll(partition)) {
                passAll++;
            }
            else {
                slabBytes += partitions[partition].slabSizeInBytes();
            }
        }
        return Optional.of("bloom: %s partitions, %s, %s pass-all".formatted(partitionCount, succinctBytes(slabBytes), passAll));
    }

    @Override
    public boolean equals(Object o)
    {
        if (this == o) {
            return true;
        }
        if (!(o instanceof PartitionedBloomPayload that)) {
            return false;
        }
        return partitionCount == that.partitionCount &&
                keyTypes.equals(that.keyTypes) &&
                Arrays.equals(partitions, that.partitions);
    }

    @Override
    public int hashCode()
    {
        return Objects.hash(partitionCount, keyTypes, Arrays.hashCode(partitions));
    }

    @Override
    public String toString()
    {
        long present = Arrays.stream(partitions).filter(Objects::nonNull).count();
        long passAll = Arrays.stream(partitions).filter(Objects::nonNull).filter(Partition::isPassAll).count();
        long slabBytes = Arrays.stream(partitions).filter(Objects::nonNull).mapToLong(Partition::slabSizeInBytes).sum();
        return toStringHelper(this)
                .add("partitionCount", partitionCount)
                .add("keyTypes", keyTypes)
                .add("present", present)
                .add("passAll", passAll)
                .add("slabBytes", slabBytes)
                .toString();
    }

    private static List<Partition> present(Partition[] partitions)
    {
        List<Partition> present = new ArrayList<>();
        for (Partition partition : partitions) {
            if (partition != null) {
                present.add(partition);
            }
        }
        return present;
    }

    private static long base64Length(long bytes)
    {
        return (bytes + 2) / 3 * 4;
    }

    /// The murmur3 finalizer. The stock raw row hash also picks the exchange partition and the local partition, so the
    /// filter must not use its bits as they are.
    static long remix(long rawHash)
    {
        return murmurHash3(rawHash);
    }

    /// The index of the first long of the block that a remixed hash selects.
    static int blockOffset(long hash, int slabLongs)
    {
        return ((int) (hash >>> 32) & (slabLongs / LONGS_PER_BLOCK - 1)) * LONGS_PER_BLOCK;
    }

    /// The bits a key sets in one long of its block, which holds two of the block's 32-bit words.
    static long bitMask(int key, int longIndex)
    {
        int lowWord = 2 * longIndex;
        return (1L << ((key * SALT[lowWord]) >>> 27)) | (1L << (Integer.SIZE + ((key * SALT[lowWord + 1]) >>> 27)));
    }

    /// ORs the slab onto its first `targetLongs` longs. Because the block index is a mask, the result is the slab built at
    /// that width from the same keys.
    static long[] fold(long[] slab, int targetLongs)
    {
        checkArgument(targetLongs >= LONGS_PER_BLOCK && Integer.bitCount(targetLongs) == 1 && targetLongs <= slab.length, "invalid fold of %s longs to %s", slab.length, targetLongs);
        if (targetLongs == slab.length) {
            return slab;
        }
        long[] folded = Arrays.copyOf(slab, targetLongs);
        for (int offset = targetLongs; offset < slab.length; offset += targetLongs) {
            for (int i = 0; i < targetLongs; i++) {
                folded[i] |= slab[offset + i];
            }
        }
        return folded;
    }

    /// The filter of one partition: a slab, or nothing when the partition passes every key.
    public static final class Partition
    {
        private static final int INSTANCE_SIZE = instanceSize(Partition.class);

        private final int partition;
        private final long keyCount;
        @Nullable
        private final long[] slab;
        // the base64 form of the slab, computed on first serialization, because the coordinator sends one snapshot in many
        // task updates
        @Nullable
        private volatile String encodedSlab;

        public static Partition passAll(int partition)
        {
            return new Partition(partition, 0, null);
        }

        @JsonCreator
        public static Partition fromJson(
                @JsonProperty("partition") int partition,
                @JsonProperty("keyCount") long keyCount,
                @JsonProperty("passAll") boolean passAll,
                @JsonProperty("slab") @Nullable String slab)
        {
            checkArgument(passAll == (slab == null), "a partition holds a slab exactly when it does not pass every key");
            if (passAll) {
                return passAll(partition);
            }
            byte[] bytes = Base64.getDecoder().decode(slab);
            checkArgument(bytes.length % Long.BYTES == 0, "slab is not whole longs");
            long[] longs = new long[bytes.length / Long.BYTES];
            ByteBuffer.wrap(bytes).order(ByteOrder.LITTLE_ENDIAN).asLongBuffer().get(longs);
            return new Partition(partition, keyCount, longs);
        }

        Partition(int partition, long keyCount, @Nullable long[] slab)
        {
            checkArgument(partition >= 0, "partition is negative");
            checkArgument(keyCount >= 0, "keyCount is negative");
            checkArgument(slab == null || (slab.length >= LONGS_PER_BLOCK && Integer.bitCount(slab.length) == 1), "slab must be a power-of-two number of blocks");
            this.partition = partition;
            this.keyCount = keyCount;
            this.slab = slab;
        }

        @JsonProperty
        public int partition()
        {
            return partition;
        }

        /// The number of build rows inserted, an upper bound on the distinct keys in the slab.
        @JsonProperty
        public long keyCount()
        {
            return keyCount;
        }

        @JsonProperty("passAll")
        public boolean isPassAll()
        {
            return slab == null;
        }

        /// The slab as base64 of its little-endian longs, which is Parquet's byte layout.
        @JsonProperty("slab")
        @Nullable
        public String encodedSlab()
        {
            if (slab == null) {
                return null;
            }
            String encoded = encodedSlab;
            if (encoded == null) {
                ByteBuffer buffer = ByteBuffer.allocate(slab.length * Long.BYTES).order(ByteOrder.LITTLE_ENDIAN);
                buffer.asLongBuffer().put(slab);
                encoded = Base64.getEncoder().encodeToString(buffer.array());
                // racing threads compute the same string
                encodedSlab = encoded;
            }
            return encoded;
        }

        public long slabSizeInBytes()
        {
            if (slab == null) {
                return 0;
            }
            return (long) slab.length * Long.BYTES;
        }

        /// Whether the partition may hold a build key with the given stock raw row hash.
        public boolean mightContain(long rawHash)
        {
            if (slab == null) {
                return true;
            }
            long hash = remix(rawHash);
            int offset = blockOffset(hash, slab.length);
            int key = (int) hash;
            for (int i = 0; i < LONGS_PER_BLOCK; i++) {
                long mask = bitMask(key, i);
                if ((slab[offset + i] & mask) != mask) {
                    return false;
                }
            }
            return true;
        }

        @JsonIgnore
        public long getRetainedSizeInBytes()
        {
            return INSTANCE_SIZE + sizeOf(slab);
        }

        @Override
        public boolean equals(Object o)
        {
            if (this == o) {
                return true;
            }
            if (!(o instanceof Partition that)) {
                return false;
            }
            return partition == that.partition &&
                    keyCount == that.keyCount &&
                    Arrays.equals(slab, that.slab);
        }

        @Override
        public int hashCode()
        {
            return Objects.hash(partition, keyCount, Arrays.hashCode(slab));
        }

        @Override
        public String toString()
        {
            return toStringHelper(this)
                    .add("partition", partition)
                    .add("keyCount", keyCount)
                    .add("slabBytes", slabSizeInBytes())
                    .toString();
        }
    }
}
