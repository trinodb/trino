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
package io.trino.execution.v2;

import com.google.common.collect.ImmutableSet;
import io.airlift.slice.Slice;
import io.airlift.units.DataSize;
import io.trino.Session;
import io.trino.exchange.ExchangeEncryptionKey;
import io.trino.execution.buffer.PagesSerdeFactory;
import io.trino.memory.context.AggregatedMemoryContext;
import io.trino.memory.context.LocalMemoryContext;
import io.trino.operator.output.PartitioningKeySerde;
import io.trino.spi.Page;
import io.trino.spi.block.Block;
import io.trino.spi.block.BlockEncodingSerde;
import io.trino.spi.type.Type;
import io.trino.util.Ciphers;

import javax.crypto.SecretKey;

import java.util.List;
import java.util.Optional;

import static com.google.common.base.Preconditions.checkArgument;
import static com.google.common.collect.ImmutableList.toImmutableList;
import static io.airlift.units.DataSize.Unit.MEGABYTE;
import static io.trino.execution.buffer.PagesSerdeUtil.getSerializedPageUncompressedSizeInBytes;
import static io.trino.execution.buffer.PagesSerdes.createExchangePagesSerdeFactory;
import static java.lang.Math.min;
import static java.util.Objects.requireNonNull;

/// How the joins of a task read and write the salted keys that travel between tasks, and what
/// they charge for them. Joins use it from request threads as well as from their drivers.
final class SaltedKeyExchange
{
    private static final long MAX_INSTALLED_BYTES = DataSize.of(64, MEGABYTE).toBytes();
    private static final int MAX_INSTALLED_PART_OF_QUERY_MEMORY = 16;

    private final long maxInstalledBytes;
    private final AggregatedMemoryContext taskMemory;
    private final BlockEncodingSerde blockEncodingSerde;
    private final PagesSerdeFactory serdeFactory;
    private final Optional<SecretKey> encryptionKey;

    /// @param queryMemoryLimit the most memory the query can use on this node
    SaltedKeyExchange(long queryMemoryLimit, AggregatedMemoryContext taskMemory, BlockEncodingSerde blockEncodingSerde, Session session)
    {
        maxInstalledBytes = min(MAX_INSTALLED_BYTES, queryMemoryLimit / MAX_INSTALLED_PART_OF_QUERY_MEMORY);
        this.taskMemory = requireNonNull(taskMemory, "taskMemory is null");
        this.blockEncodingSerde = requireNonNull(blockEncodingSerde, "blockEncodingSerde is null");
        serdeFactory = createExchangePagesSerdeFactory(blockEncodingSerde, session);
        encryptionKey = ExchangeEncryptionKey.keyForDirectExchange(session).map(Ciphers::deserializeAesEncryptionKey);
    }

    /// The limit for the keys installed in one join. They cannot spill, so they get only a small
    /// part of the query's memory.
    long maxInstalledBytes()
    {
        return maxInstalledBytes;
    }

    /// The caller grows it only with trySetBytes, so a salted key never makes the query exceed
    /// its budget or wait for memory.
    LocalMemoryContext newMemoryContext()
    {
        return taskMemory.newLocalMemoryContext(SaltedKeyExchange.class.getSimpleName());
    }

    /// One row block for each join key, in the order of the join criteria
    Block[] decodeKey(Slice key, List<Integer> keyOrder, List<Type> keyTypes)
    {
        checkArgument(
                keyOrder.size() == keyTypes.size() && ImmutableSet.copyOf(keyOrder).size() == keyTypes.size() && keyOrder.stream().allMatch(criterion -> criterion >= 0 && criterion < keyTypes.size()),
                "Key order %s does not match %s join keys",
                keyOrder,
                keyTypes.size());
        Page arguments = new PartitioningKeySerde(keyOrder.stream().map(keyTypes::get).collect(toImmutableList()), blockEncodingSerde).decode(key);
        Block[] blocks = new Block[keyTypes.size()];
        for (int argument = 0; argument < blocks.length; argument++) {
            blocks[keyOrder.get(argument)] = arguments.getBlock(argument);
        }
        return blocks;
    }

    Slice serialize(Page page)
    {
        return serdeFactory.createSerializer(encryptionKey).serialize(page);
    }

    Page deserialize(Slice page)
    {
        return serdeFactory.createDeserializer(encryptionKey).deserialize(page);
    }

    // Covers the decompressed page and the blocks read from it
    static long deserializedBytes(Slice page)
    {
        return 2L * getSerializedPageUncompressedSizeInBytes(page);
    }
}
