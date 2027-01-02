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
package io.trino.execution.v2.join;

import io.airlift.slice.Slice;
import io.airlift.slice.XxHash64;
import io.trino.operator.FlatHashStrategyCompiler;
import io.trino.operator.FlatJoinKeyStrategy;
import io.trino.spi.block.Block;
import io.trino.spi.block.DictionaryBlock;
import io.trino.spi.block.IntArrayBlock;
import io.trino.spi.block.LongArrayBlock;
import io.trino.spi.block.VariableWidthBlock;
import io.trino.spi.type.AbstractLongType;
import io.trino.spi.type.Type;
import io.trino.spi.type.VarcharType;

import java.util.Arrays;
import java.util.List;

import static com.google.common.base.Preconditions.checkArgument;
import static io.trino.execution.v2.join.JoinRowFormat.bigintValue;
import static io.trino.execution.v2.join.JoinRowFormat.isIntKeyType;
import static io.trino.operator.scalar.CombineHashFunction.getHash;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.IntegerType.INTEGER;
import static io.trino.spi.type.TypeUtils.NULL_HASH_CODE;
import static it.unimi.dsi.fastutil.HashCommon.murmurHash3;
import static java.util.Objects.checkFromIndexSize;
import static java.util.Objects.requireNonNull;

/**
 * Layout-independent key hasher shared by {@link JoinRowFormat} and join partition routing.
 * Depends only on the key types and the compiled {@link FlatJoinKeyStrategy}, so inline,
 * overflow, and wide-pointer tables always hash identical keys to the exact same 64-bit value.
 */
public final class JoinKeyHasher
{
    private final FlatJoinKeyStrategy keyStrategy;
    private final int keyCount;
    private final boolean bigintKey;
    private final boolean intKey;
    private final boolean columnarKeyHash;
    private final boolean[] bigintColumn;

    public JoinKeyHasher(FlatHashStrategyCompiler strategyCompiler, List<Type> keyTypes)
    {
        this(requireNonNull(strategyCompiler, "strategyCompiler is null").getFlatJoinKeyStrategy(keyTypes), keyTypes);
    }

    JoinKeyHasher(FlatJoinKeyStrategy keyStrategy, List<Type> keyTypes)
    {
        requireNonNull(keyTypes, "keyTypes is null");
        checkArgument(!keyTypes.isEmpty(), "keyTypes is empty");
        this.keyStrategy = requireNonNull(keyStrategy, "keyStrategy is null");
        this.keyCount = keyTypes.size();
        this.bigintKey = keyCount == 1 && keyTypes.getFirst().equals(BIGINT);
        this.intKey = keyCount == 1 && isIntKeyType(keyTypes.getFirst());
        boolean columnar = true;
        boolean[] bigintColumns = new boolean[keyCount];
        for (int i = 0; i < keyCount; i++) {
            Type type = keyTypes.get(i);
            if (type.equals(BIGINT)) {
                bigintColumns[i] = true;
            }
            else if (!(type instanceof VarcharType)) {
                columnar = false;
            }
        }
        this.columnarKeyHash = columnar;
        this.bigintColumn = bigintColumns;
    }

    FlatJoinKeyStrategy keyStrategy()
    {
        return keyStrategy;
    }

    /**
     * Hash of the key at {@code position}; the key must not be null.
     */
    public long hash(Block[] keyBlocks, int position)
    {
        if (bigintKey) {
            return murmurHash3(bigintValue(keyBlocks[0], position));
        }
        if (intKey) {
            return murmurHash3((long) INTEGER.getInt(keyBlocks[0], position));
        }
        return murmurHash3(keyStrategy.hash(keyBlocks, position));
    }

    /**
     * Writes the hash of the key at {@code offset + i} into {@code hashes[i]} for {@code i < count}, column by column.
     * Equal to {@link #hash} for every non-null key. For composite keys, null columns hash as
     * {@code NULL_HASH_CODE} so partially-null build keys spread deterministically across partitions;
     * for a single BIGINT, INTEGER or DATE key, null slots get an unspecified value.
     */
    public void hashKeys(Block[] keyBlocks, int offset, int count, long[] hashes)
    {
        for (Block keyBlock : keyBlocks) {
            checkFromIndexSize(offset, count, keyBlock.getPositionCount());
        }
        checkFromIndexSize(0, count, hashes.length);
        if (bigintKey) {
            Block block = keyBlocks[0];
            if (block instanceof LongArrayBlock longArrayBlock) {
                long[] rawValues = longArrayBlock.getRawValues();
                int rawOffset = longArrayBlock.getRawValuesOffset() + offset;
                for (int i = 0; i < count; i++) {
                    hashes[i] = murmurHash3(rawValues[rawOffset + i]);
                }
            }
            else if (block instanceof DictionaryBlock dictionaryBlock && dictionaryBlock.getDictionary() instanceof LongArrayBlock longDictionary) {
                long[] rawValues = longDictionary.getRawValues();
                int rawOffset = longDictionary.getRawValuesOffset();
                int[] rawIds = dictionaryBlock.getRawIds();
                int idsOffset = dictionaryBlock.getRawIdsOffset() + offset;
                for (int i = 0; i < count; i++) {
                    hashes[i] = murmurHash3(rawValues[rawOffset + rawIds[idsOffset + i]]);
                }
            }
            else {
                for (int i = 0; i < count; i++) {
                    hashes[i] = murmurHash3(BIGINT.getLong(block, offset + i));
                }
            }
            return;
        }
        if (intKey) {
            Block block = keyBlocks[0];
            if (block instanceof IntArrayBlock intArrayBlock) {
                int[] rawValues = intArrayBlock.getRawValues();
                int rawOffset = intArrayBlock.getRawValuesOffset() + offset;
                for (int i = 0; i < count; i++) {
                    hashes[i] = murmurHash3((long) rawValues[rawOffset + i]);
                }
            }
            else if (block instanceof DictionaryBlock dictionaryBlock && dictionaryBlock.getDictionary() instanceof IntArrayBlock intDictionary) {
                int[] rawValues = intDictionary.getRawValues();
                int rawOffset = intDictionary.getRawValuesOffset();
                int[] rawIds = dictionaryBlock.getRawIds();
                int idsOffset = dictionaryBlock.getRawIdsOffset() + offset;
                for (int i = 0; i < count; i++) {
                    hashes[i] = murmurHash3((long) rawValues[rawOffset + rawIds[idsOffset + i]]);
                }
            }
            else {
                for (int i = 0; i < count; i++) {
                    hashes[i] = murmurHash3((long) INTEGER.getInt(block, offset + i));
                }
            }
            return;
        }
        if (!columnarKeyHash) {
            for (int i = 0; i < count; i++) {
                hashes[i] = murmurHash3(keyStrategy.hash(keyBlocks, offset + i));
            }
            return;
        }
        Arrays.fill(hashes, 0, count, 0);
        for (int column = 0; column < keyCount; column++) {
            Block block = keyBlocks[column];
            boolean mayHaveNull = block.mayHaveNull();
            if (bigintColumn[column]) {
                for (int i = 0; i < count; i++) {
                    int position = offset + i;
                    long hash = NULL_HASH_CODE;
                    if (!mayHaveNull || !block.isNull(position)) {
                        hash = AbstractLongType.hash(bigintValue(block, position));
                    }
                    hashes[i] = getHash(hashes[i], hash);
                }
            }
            else {
                VariableWidthBlock valueBlock = (VariableWidthBlock) block.getUnderlyingValueBlock();
                Slice rawSlice = valueBlock.getRawSlice();
                for (int i = 0; i < count; i++) {
                    int position = offset + i;
                    long hash = NULL_HASH_CODE;
                    if (!mayHaveNull || !block.isNull(position)) {
                        int valuePosition = block.getUnderlyingValuePosition(position);
                        hash = XxHash64.hash(rawSlice, valueBlock.getRawSliceOffset(valuePosition), valueBlock.getSliceLength(valuePosition));
                    }
                    hashes[i] = getHash(hashes[i], hash);
                }
            }
        }
        for (int i = 0; i < count; i++) {
            hashes[i] = murmurHash3(hashes[i]);
        }
    }
}
