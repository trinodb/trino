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
import io.airlift.slice.Slice;
import io.airlift.slice.SliceInput;
import io.airlift.slice.SliceOutput;
import io.airlift.slice.Slices;
import io.trino.spi.type.Type;
import io.trino.spi.type.TypeId;
import io.trino.spi.type.TypeManager;
import jakarta.annotation.Nullable;

import java.util.Arrays;
import java.util.List;
import java.util.Objects;
import java.util.Optional;

import static com.google.common.base.MoreObjects.toStringHelper;
import static com.google.common.base.Preconditions.checkArgument;
import static com.google.common.base.Verify.verify;
import static com.google.common.collect.ImmutableList.toImmutableList;
import static io.airlift.slice.SizeOf.instanceSize;
import static io.airlift.slice.SizeOf.sizeOf;
import static io.airlift.slice.SizeOf.sizeOfObjectArray;
import static io.trino.sql.planner.runtimeconstraint.RuntimeConstraintProtocol.CURRENT_FORMAT_VERSION;
import static io.trino.sql.planner.runtimeconstraint.SplitBlockBloomFilter.BLOCK_BYTES;
import static io.trino.sql.planner.runtimeconstraint.SplitBlockBloomFilter.MIN_BITS_PER_KEY;
import static java.lang.Math.toIntExact;
import static java.nio.charset.StandardCharsets.UTF_8;
import static java.util.Objects.requireNonNull;

/// Split-block Bloom filters over the build key tuple of a partitioned join, one per partition of the probe side exchange.
///
/// Each join task contributes the filter of its own build keys as one partition, so a probe side producer tests a row only
/// against the filter of the partition it sends the row to. A partition that has not contributed is absent, and one that
/// passes every key holds no filter.
///
/// The coordinator sends the payload to the probe side's producers in a binary form, which holds only little-endian values.
/// Its header is the format version, the partition count, the number of key types followed by each key type's id as UTF-8
/// after its byte length, and the number of partitions present followed by each one's index, key count, and slab length,
/// which is zero for a partition passing every key. The slabs of the present partitions follow in the same order, each in
/// Parquet's split-block layout.
public final class PartitionedBloomPayload
        implements RuntimeConstraintPayload
{
    private static final int INSTANCE_SIZE = instanceSize(PartitionedBloomPayload.class);
    // an allowance for the JSON around the filters
    private static final long ENCODED_PAYLOAD_OVERHEAD = 128;
    private static final long ENCODED_KEY_TYPE_OVERHEAD = 64;
    private static final long ENCODED_PARTITION_OVERHEAD = 48;
    // the format version, partition count, key type count, and present partition count
    private static final int BINARY_HEADER_BYTES = 4 * Integer.BYTES;
    // the index, key count, and slab length of a present partition
    private static final int BINARY_PARTITION_HEADER_BYTES = Integer.BYTES + Long.BYTES + Integer.BYTES;
    // far above any stage's task count, and low enough that a malformed payload cannot allocate a huge partition array
    public static final int MAX_PARTITION_COUNT = 1 << 16;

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
        checkArgument(partitionCount > 0 && partitionCount <= MAX_PARTITION_COUNT, "invalid partitionCount: %s", partitionCount);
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

    // takes ownership of partitions, which is indexed by partition and checked by the payloads it came from
    private PartitionedBloomPayload(int partitionCount, List<Type> keyTypes, Partition[] partitions)
    {
        this.partitionCount = partitionCount;
        this.keyTypes = keyTypes;
        this.partitions = partitions;
        long retainedSizeInBytes = INSTANCE_SIZE + sizeOf(partitions);
        for (Partition partition : partitions) {
            if (partition != null) {
                retainedSizeInBytes += partition.getRetainedSizeInBytes();
            }
        }
        this.retainedSizeInBytes = retainedSizeInBytes;
    }

    /// The contribution of one partition: its filter, or a partition that passes every key when the filter was abandoned.
    public static PartitionedBloomPayload ofPartition(int partitionCount, List<Type> keyTypes, int partition, Optional<SplitBlockBloomFilter> filter)
    {
        return new PartitionedBloomPayload(partitionCount, keyTypes, ImmutableList.of(new Partition(partition, filter)));
    }

    /// The bytes that `partitionCount` contributions of one partition each retain beyond their filters, which is more than
    /// their union retains beyond its filters. A budget of the filters plus this overhead holds every partition's filter,
    /// whether the coordinator holds the contributions apart, as it does before their source registers, or merged.
    public static long overheadBytes(int partitionCount)
    {
        checkArgument(partitionCount > 0, "partitionCount must be positive");
        return partitionCount * (INSTANCE_SIZE + sizeOfObjectArray(partitionCount) + Partition.INSTANCE_SIZE + SplitBlockBloomFilter.retainedSizeOf(0));
    }

    /// Decodes the binary form [#encode] wrote. Malformed input, including a key type the type manager does not know, is
    /// rejected with an exception.
    public static PartitionedBloomPayload decode(Slice encoded, TypeManager typeManager)
    {
        requireNonNull(typeManager, "typeManager is null");
        SliceInput input = encoded.getInput();
        int formatVersion = readInt(input);
        checkArgument(formatVersion == CURRENT_FORMAT_VERSION, "unsupported Bloom payload format version: %s", formatVersion);
        int partitionCount = readInt(input);
        checkArgument(partitionCount > 0 && partitionCount <= MAX_PARTITION_COUNT, "invalid partitionCount: %s", partitionCount);
        int keyTypeCount = readInt(input);
        checkArgument(keyTypeCount >= 0 && keyTypeCount <= input.available() / Integer.BYTES, "invalid key type count: %s", keyTypeCount);
        ImmutableList.Builder<Type> keyTypes = ImmutableList.builderWithExpectedSize(keyTypeCount);
        for (int index = 0; index < keyTypeCount; index++) {
            int length = readInt(input);
            checkArgument(length >= 0 && length <= input.available(), "invalid key type length: %s", length);
            keyTypes.add(typeManager.getType(TypeId.of(input.readSlice(length).toStringUtf8())));
        }
        int presentCount = readInt(input);
        checkArgument(presentCount >= 0 && presentCount <= input.available() / BINARY_PARTITION_HEADER_BYTES, "invalid partition count: %s", presentCount);
        int[] partitionIndexes = new int[presentCount];
        long[] keyCounts = new long[presentCount];
        int[] slabBytes = new int[presentCount];
        for (int index = 0; index < presentCount; index++) {
            partitionIndexes[index] = input.readInt();
            keyCounts[index] = input.readLong();
            slabBytes[index] = input.readInt();
            checkArgument(slabBytes[index] >= 0, "invalid slab size: %s", slabBytes[index]);
        }
        ImmutableList.Builder<Partition> partitions = ImmutableList.builderWithExpectedSize(presentCount);
        for (int index = 0; index < presentCount; index++) {
            Optional<SplitBlockBloomFilter> filter = Optional.empty();
            if (slabBytes[index] != 0) {
                filter = Optional.of(SplitBlockBloomFilter.readSlab(keyCounts[index], slabBytes[index], input));
            }
            partitions.add(new Partition(partitionIndexes[index], filter));
        }
        checkArgument(input.available() == 0, "Bloom payload has %s trailing bytes", input.available());
        return new PartitionedBloomPayload(partitionCount, keyTypes.build(), partitions.build());
    }

    private static int readInt(SliceInput input)
    {
        checkArgument(input.available() >= Integer.BYTES, "Bloom payload is truncated");
        return input.readInt();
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
        return present(partitions);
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

    /// The slab of the partition's filter, for [SplitBlockBloomFilter#mightContain(long[], long)], or null when the
    /// partition tests no key. The slab is the filter's own and must not be modified.
    @Nullable
    public long[] slab(int partition)
    {
        if (isPassAll(partition)) {
            return null;
        }
        return partitions[partition].filter().orElseThrow().slab();
    }

    /// Whether every partition has contributed and passes every key. A union of only some partitions is not unrestricted
    /// even when each of its partitions passes every key, because the partitions still to come may contribute filters.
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
    /// others, where an unrestricted value of another kind would not.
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

    @JsonIgnore
    @Override
    public long getRetainedSizeInBytes()
    {
        return retainedSizeInBytes;
    }

    /// The payload's binary form, described in the class documentation.
    public Slice encode()
    {
        List<byte[]> keyTypeIds = keyTypes.stream()
                .map(type -> type.getTypeId().getId().getBytes(UTF_8))
                .collect(toImmutableList());
        List<Partition> present = partitions();
        long size = BINARY_HEADER_BYTES + (long) BINARY_PARTITION_HEADER_BYTES * present.size();
        for (byte[] keyTypeId : keyTypeIds) {
            size += Integer.BYTES + keyTypeId.length;
        }
        for (Partition partition : present) {
            size += partition.filter().map(SplitBlockBloomFilter::slabSizeInBytes).orElse(0);
        }

        Slice encoded = Slices.allocate(toIntExact(size));
        SliceOutput output = encoded.getOutput();
        output.writeInt(CURRENT_FORMAT_VERSION);
        output.writeInt(partitionCount);
        output.writeInt(keyTypeIds.size());
        for (byte[] keyTypeId : keyTypeIds) {
            output.writeInt(keyTypeId.length);
            output.writeBytes(keyTypeId);
        }
        output.writeInt(present.size());
        for (Partition partition : present) {
            output.writeInt(partition.partition());
            output.writeLong(partition.filter().map(SplitBlockBloomFilter::keyCount).orElse(0L));
            output.writeInt(partition.filter().map(SplitBlockBloomFilter::slabSizeInBytes).orElse(0));
        }
        for (Partition partition : present) {
            partition.filter().ifPresent(filter -> filter.writeSlab(output));
        }
        verify(output.size() == encoded.length(), "encoded %s of %s bytes", output.size(), encoded.length());
        return encoded;
    }

    @JsonIgnore
    @Override
    public long getEstimatedEncodedSizeInBytes()
    {
        long size = ENCODED_PAYLOAD_OVERHEAD + ENCODED_KEY_TYPE_OVERHEAD * keyTypes.size();
        for (Partition partition : partitions) {
            if (partition != null) {
                size += ENCODED_PARTITION_OVERHEAD + partition.filter().map(SplitBlockBloomFilter::getEstimatedEncodedSizeInBytes).orElse(0L);
            }
        }
        return size;
    }

    /// Merges the partitions of two contributions. A partition both hold must be identical, as a replica's is.
    @Override
    public RuntimeConstraintPayload union(RuntimeConstraintPayload other)
    {
        checkArgument(other instanceof PartitionedBloomPayload, "Bloom contribution cannot combine with %s", other);
        PartitionedBloomPayload bloom = (PartitionedBloomPayload) other;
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
        return new PartitionedBloomPayload(partitionCount, keyTypes, merged);
    }

    /// Folds the largest filter in half until the payload fits. A filter that folding would leave under
    /// [SplitBlockBloomFilter#MIN_BITS_PER_KEY] bits per key, or that cannot fold further, passes every key instead.
    @Override
    public PartitionedBloomPayload bound(long maxRetainedBytes)
    {
        if (retainedSizeInBytes <= maxRetainedBytes) {
            return this;
        }
        // the slab size each partition folds to, or -1 where the partition holds no filter
        int[] slabBytes = new int[partitionCount];
        for (int partition = 0; partition < partitionCount; partition++) {
            slabBytes[partition] = isPassAll(partition) ? -1 : partitions[partition].filter().orElseThrow().slabSizeInBytes();
        }
        long size = retainedSizeInBytes;
        while (size > maxRetainedBytes) {
            int largest = -1;
            for (int partition = 0; partition < partitionCount; partition++) {
                if (slabBytes[partition] > 0 && (largest < 0 || slabBytes[partition] > slabBytes[largest])) {
                    largest = partition;
                }
            }
            if (largest < 0) {
                break;
            }
            int bytes = slabBytes[largest];
            int halved = bytes / 2;
            long keyCount = partitions[largest].filter().orElseThrow().keyCount();
            if (halved < BLOCK_BYTES || (long) halved * Byte.SIZE < MIN_BITS_PER_KEY * keyCount) {
                slabBytes[largest] = -1;
                size -= SplitBlockBloomFilter.retainedSizeOf(bytes);
            }
            else {
                slabBytes[largest] = halved;
                size -= SplitBlockBloomFilter.retainedSizeOf(bytes) - SplitBlockBloomFilter.retainedSizeOf(halved);
            }
        }
        Partition[] bounded = new Partition[partitionCount];
        for (int partition = 0; partition < partitionCount; partition++) {
            Partition current = partitions[partition];
            if (current == null || current.isPassAll() || slabBytes[partition] == current.filter().orElseThrow().slabSizeInBytes()) {
                bounded[partition] = current;
            }
            else if (slabBytes[partition] < 0) {
                bounded[partition] = Partition.passAll(partition);
            }
            else {
                bounded[partition] = new Partition(partition, Optional.of(current.filter().orElseThrow().fold(slabBytes[partition])));
            }
        }
        return new PartitionedBloomPayload(partitionCount, keyTypes, bounded);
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
        long slabBytes = Arrays.stream(partitions)
                .filter(Objects::nonNull)
                .flatMap(partition -> partition.filter().stream())
                .mapToLong(SplitBlockBloomFilter::slabSizeInBytes)
                .sum();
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
        ImmutableList.Builder<Partition> present = ImmutableList.builder();
        for (Partition partition : partitions) {
            if (partition != null) {
                present.add(partition);
            }
        }
        return present.build();
    }

    /// The filter of one partition, or none when the partition passes every key.
    public record Partition(int partition, Optional<SplitBlockBloomFilter> filter)
    {
        private static final int INSTANCE_SIZE = instanceSize(Partition.class);

        public Partition
        {
            checkArgument(partition >= 0, "partition is negative");
            requireNonNull(filter, "filter is null");
        }

        public static Partition passAll(int partition)
        {
            return new Partition(partition, Optional.empty());
        }

        @JsonIgnore
        public boolean isPassAll()
        {
            return filter.isEmpty();
        }

        /// Whether the partition may hold a build key with the given stock raw row hash.
        public boolean mightContain(long rawHash)
        {
            return filter.isEmpty() || filter.get().mightContain(rawHash);
        }

        @JsonIgnore
        public long getRetainedSizeInBytes()
        {
            return INSTANCE_SIZE + filter.map(SplitBlockBloomFilter::getRetainedSizeInBytes).orElse(0L);
        }
    }
}
