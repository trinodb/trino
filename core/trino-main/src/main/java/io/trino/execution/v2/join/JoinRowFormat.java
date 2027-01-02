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

import com.google.common.annotations.VisibleForTesting;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableSet;
import io.airlift.slice.Slice;
import io.airlift.slice.Slices;
import io.trino.operator.FixedSizeRecords;
import io.trino.operator.FlatHashStrategyCompiler;
import io.trino.operator.FlatJoinKeyStrategy;
import io.trino.operator.FlatRowCodec;
import io.trino.spi.Page;
import io.trino.spi.block.ArrayBlock;
import io.trino.spi.block.Block;
import io.trino.spi.block.BlockBuilder;
import io.trino.spi.block.DictionaryBlock;
import io.trino.spi.block.IntArrayBlock;
import io.trino.spi.block.IntArrayBlockBuilder;
import io.trino.spi.block.LongArrayBlock;
import io.trino.spi.block.LongArrayBlockBuilder;
import io.trino.spi.block.MapBlock;
import io.trino.spi.block.RowBlock;
import io.trino.spi.block.RunLengthEncodedBlock;
import io.trino.spi.block.ValueBlock;
import io.trino.spi.block.VariableWidthBlock;
import io.trino.spi.block.VariableWidthBlockBuilder;
import io.trino.spi.type.AbstractVariableWidthType;
import io.trino.spi.type.ArrayType;
import io.trino.spi.type.FixedWidthType;
import io.trino.spi.type.MapType;
import io.trino.spi.type.RowType;
import io.trino.spi.type.Type;
import io.trino.spi.type.TypeOperators;
import io.trino.spi.type.VarcharType;
import jakarta.annotation.Nullable;

import java.lang.invoke.MethodHandle;
import java.lang.invoke.MethodHandles;
import java.lang.invoke.VarHandle;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashSet;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.stream.IntStream;

import static com.google.common.base.Preconditions.checkArgument;
import static com.google.common.base.Preconditions.checkState;
import static com.google.common.base.Throwables.throwIfUnchecked;
import static com.google.common.base.Verify.verify;
import static io.airlift.slice.SizeOf.instanceSize;
import static io.airlift.slice.SizeOf.sizeOfBooleanArray;
import static io.airlift.slice.SizeOf.sizeOfByteArray;
import static io.airlift.slice.SizeOf.sizeOfIntArray;
import static io.airlift.slice.SizeOf.sizeOfLongArray;
import static io.airlift.slice.SizeOf.sizeOfObjectArray;
import static io.trino.execution.v2.join.JoinVariableWidthData.PACKED_OFFSET_BITS;
import static io.trino.execution.v2.join.JoinVariableWidthData.PACKED_POINTER_SIZE;
import static io.trino.execution.v2.join.JoinVariableWidthData.POINTER_SIZE;
import static io.trino.execution.v2.join.JoinVariableWidthData.getChunkIndex;
import static io.trino.execution.v2.join.JoinVariableWidthData.getChunkOffset;
import static io.trino.execution.v2.join.JoinVariableWidthData.packedChunkIndex;
import static io.trino.execution.v2.join.JoinVariableWidthData.packedOffset;
import static io.trino.execution.v2.join.JoinVariableWidthData.writePointer;
import static io.trino.execution.v2.join.UnchainedJoinTable.MAX_CHUNK_SIZE;
import static io.trino.execution.v2.join.UnchainedJoinTable.NO_POINTER;
import static io.trino.execution.v2.join.UnchainedJoinTable.NO_ROW;
import static io.trino.spi.block.Bitmap.clear;
import static io.trino.spi.block.Bitmap.wordsForBits;
import static io.trino.spi.function.InvocationConvention.InvocationArgumentConvention.BLOCK_POSITION_NOT_NULL;
import static io.trino.spi.function.InvocationConvention.InvocationArgumentConvention.FLAT;
import static io.trino.spi.function.InvocationConvention.InvocationReturnConvention.FAIL_ON_NULL;
import static io.trino.spi.function.InvocationConvention.simpleConvention;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.DateType.DATE;
import static io.trino.spi.type.DoubleType.DOUBLE;
import static io.trino.spi.type.IntegerType.INTEGER;
import static io.trino.spi.type.RealType.REAL;
import static io.trino.spi.type.SmallintType.SMALLINT;
import static io.trino.spi.type.TinyintType.TINYINT;
import static io.trino.spi.type.VarbinaryType.VARBINARY;
import static it.unimi.dsi.fastutil.HashCommon.murmurHash3;
import static java.lang.Math.addExact;
import static java.lang.Math.min;
import static java.lang.Math.multiplyExact;
import static java.nio.ByteOrder.BIG_ENDIAN;
import static java.nio.ByteOrder.LITTLE_ENDIAN;
import static java.util.Objects.checkFromIndexSize;
import static java.util.Objects.requireNonNull;

/**
 * Row-major fixed record format for unchained join tables.
 * <p>
 * Build columns are projected to the union of {@code keyChannels}, {@code filterChannels}, and
 * {@code outputChannels}, ordered into three contiguous regions:
 * <ol>
 *   <li>Keys {@code [0, keyCount)} in join key order (duplicate build key channels are supported;
 *       each key slot holds its flat value so {@link FlatJoinKeyStrategy} compares the key prefix
 *       in place, while projection gathering reads each channel once per requested target).</li>
 *   <li>Inline filter columns {@code [keyCount, inlineColumnCount)}: distinct non-key build
 *       channels referenced by a residual join filter. These always stay inline in the fixed record
 *       next to the key, even when output-only columns overflow, so candidate filtering avoids
 *       chasing the overflow pointer.</li>
 *   <li>Output-only columns {@code [inlineColumnCount, storedColumnCount)}: distinct remaining
 *       build channels referenced by {@code outputChannels}. Stored inline below the width
 *       threshold, or moved into one contiguous variable-width entry per row when overflow is
 *       active.</li>
 * </ol>
 * <p>
 * Unreferenced build channels are not stored. {@code outputChannels} and {@code filterChannels}
 * are ordered projections that may be empty, overlap keys, or repeat channels.
 * <p>
 * When every stored column is a packed scalar ({@code BIGINT}, {@code INTEGER}, {@code DATE},
 * {@code DOUBLE}, {@code VARCHAR}), values are packed into 8-byte then 4-byte groups followed by a
 * compact null bitmap. Otherwise, compiled {@link FlatRowCodec}s from the injected
 * {@link FlatHashStrategyCompiler} handle all Trino types (including non-comparable payloads such
 * as {@code HyperLogLog}).
 * <p>
 * Variable-width records hold either a 4-byte packed pointer ({@code chunkIndex << 19 | offset}) or an
 * 8-byte wide pointer ({@code int chunkIndex, int offset}), selectable per partition at finalize
 * via {@link #withWidePointer(boolean)} without recompiling strategies.
 */
public final class JoinRowFormat
{
    static final VarHandle INT_HANDLE = MethodHandles.byteArrayViewVarHandle(int[].class, LITTLE_ENDIAN);
    static final VarHandle LONG_HANDLE = MethodHandles.byteArrayViewVarHandle(long[].class, LITTLE_ENDIAN);
    private static final VarHandle DOUBLE_HANDLE = MethodHandles.byteArrayViewVarHandle(double[].class, LITTLE_ENDIAN);
    private static final VarHandle INT_BE_HANDLE = MethodHandles.byteArrayViewVarHandle(int[].class, BIG_ENDIAN);

    private static final int MAX_SHORT_FLAT_LENGTH = 3;
    static final int TILE_ROWS = 128;
    private static final int MIN_TILED_OVERFLOW_ROWS = 4;
    // a tile of a VARCHAR column with more bytes is appended value by value
    @VisibleForTesting
    static final int MAX_STAGED_BYTES = 64 * 1024;

    // fixed-width key types whose SQL = is byte equality of the flat form; VARCHAR and VARBINARY are too
    private static final Set<Type> RAW_EQUALITY_KEY_TYPES = ImmutableSet.of(BIGINT, INTEGER, SMALLINT, TINYINT, DATE);

    private enum ColumnKind
    {
        LONG,
        INT,
        DOUBLE,
        // flat VARCHAR: a key column, or any column of a fallback record
        VARCHAR,
        // payload VARCHAR of a packed record: an int length, raw bytes in variable-width data
        PACKED_VARCHAR,
        OTHER,
    }

    private final FlatHashStrategyCompiler strategyCompiler;
    private final List<Type> buildTypes;
    private final List<Integer> keyChannelList;
    private final List<Integer> filterChannelList;
    private final List<Integer> outputChannelList;
    private final int buildChannelCount;
    private final int storedColumnCount;
    private final int keyCount;
    private final int inlineColumnCount;
    private final int[] keyChannels;
    private final int[] columnChannels;
    private final Type[] columnTypes;
    private final ColumnKind[] columnKinds;
    // a column is NULL when (bytes[baseOffset + nullOffsets[column]] & nullBits[column]) != 0
    private final int[] nullOffsets;
    private final byte[] nullBits;
    private final int[] valueOffsets;
    // build channel -> primary stored column index (-1 if unreferenced; first key slot for duplicate keys)
    private final int[] channelColumns;
    private final int[] outputColumns;
    private final int[] filterColumns;
    // for each stored column, target indices in outputChannels (empty, 1, or >1 for repeated projections)
    private final int[][] outputTargetsByColumn;
    // for each inline column, target indices in filterChannels
    private final int[][] filterTargetsByColumn;
    private final int[] keyNullOffsets;
    private final int[] keyVariableWidthColumns;
    private final int[][] precedingVariableWidthColumns;

    private final boolean packed;
    // whether output-only columns [inlineColumnCount, storedColumnCount) live in the variable-width entry
    private final boolean overflow;
    // whether records hold an 8-byte (chunk, offset) pointer instead of a 4-byte packed pointer
    private final boolean widePointer;
    private final boolean outputHasVariableWidth;
    private final boolean filterHasVariableWidth;
    private final boolean filterHasNonFixedWidth;
    // whether keys or inline filter columns [0, inlineColumnCount) hold variable-width bytes
    private final boolean inlineHasVariableWidth;
    // highest stored column holding variable-width bytes, or -1
    private final int lastVariableColumn;
    // false when packed overflow output reads only Region 2 entries and needs no inline slab columns
    private final boolean outputNeedsRecordSlab;
    // bytes of an overflow entry before Region 0/1 variable-width bytes; 0 without overflow
    private final int keyVariableBase;
    // fallback overflow only: codecs over inline [0, inlineColumnCount) and overflow [inlineColumnCount, storedColumnCount)
    @Nullable
    private final FlatRowCodec inlineCodec;
    @Nullable
    private final FlatRowCodec overflowCodec;
    private final int headerSize;
    private final int variableWidthPointerOffset;
    private final FlatRowCodec rowCodec;
    private final FlatJoinKeyStrategy keyStrategy;
    // whether two records hold equal keys exactly when their key bytes are equal
    private final boolean rawKeyEquality;
    private final boolean variableWidth;
    private final int valuesOffset;
    private final int keyFlatLength;
    private final int recordSize;
    private final boolean bigintKey;
    private final int bigintKeyOffset;
    private final boolean intKey;
    private final int intKeyOffset;
    private final JoinKeyHasher keyHasher;

    /**
     * Whether {@link JoinRowFormat} supports the given build layout and join key channels.
     * Every Trino type round-trips through {@link FlatRowCodec}; join keys must be comparable.
     */
    public static boolean supports(List<Type> buildTypes, List<Integer> keyChannels)
    {
        requireNonNull(buildTypes, "buildTypes is null");
        requireNonNull(keyChannels, "keyChannels is null");
        if (keyChannels.isEmpty()) {
            return false;
        }
        for (int keyChannel : keyChannels) {
            if (keyChannel < 0 || keyChannel >= buildTypes.size()) {
                return false;
            }
            if (!buildTypes.get(keyChannel).isComparable()) {
                return false;
            }
        }
        return true;
    }

    public JoinRowFormat(FlatHashStrategyCompiler strategyCompiler, List<Type> buildTypes, List<Integer> keyChannels)
    {
        this(strategyCompiler,
                buildTypes,
                keyChannels,
                ImmutableList.of(),
                IntStream.range(0, buildTypes.size()).boxed().toList(),
                false,
                false);
    }

    public JoinRowFormat(
            FlatHashStrategyCompiler strategyCompiler,
            List<Type> buildTypes,
            List<Integer> keyChannels,
            List<Integer> filterChannels,
            List<Integer> outputChannels,
            boolean overflowPayload)
    {
        this(strategyCompiler, buildTypes, keyChannels, filterChannels, outputChannels, overflowPayload, false);
    }

    public JoinRowFormat(
            FlatHashStrategyCompiler strategyCompiler,
            List<Type> buildTypes,
            List<Integer> keyChannels,
            List<Integer> filterChannels,
            List<Integer> outputChannels,
            boolean overflowPayload,
            boolean widePointer)
    {
        this(strategyCompiler,
                buildTypes,
                keyChannels,
                filterChannels,
                outputChannels,
                overflowPayload,
                widePointer,
                null,
                null,
                null,
                null);
    }

    private JoinRowFormat(
            FlatHashStrategyCompiler strategyCompiler,
            List<Type> buildTypes,
            List<Integer> keyChannels,
            List<Integer> filterChannels,
            List<Integer> outputChannels,
            boolean overflowPayload,
            boolean widePointer,
            @Nullable FlatRowCodec existingRowCodec,
            @Nullable FlatJoinKeyStrategy existingKeyStrategy,
            @Nullable FlatRowCodec existingInlineCodec,
            @Nullable FlatRowCodec existingOverflowCodec)
    {
        this.strategyCompiler = requireNonNull(strategyCompiler, "strategyCompiler is null");
        requireNonNull(buildTypes, "buildTypes is null");
        requireNonNull(keyChannels, "keyChannels is null");
        requireNonNull(filterChannels, "filterChannels is null");
        requireNonNull(outputChannels, "outputChannels is null");
        checkArgument(!keyChannels.isEmpty(), "keyChannels is empty");

        this.buildTypes = ImmutableList.copyOf(buildTypes);
        this.keyChannelList = ImmutableList.copyOf(keyChannels);
        this.filterChannelList = ImmutableList.copyOf(filterChannels);
        this.outputChannelList = ImmutableList.copyOf(outputChannels);
        this.buildChannelCount = buildTypes.size();
        this.keyCount = keyChannels.size();

        Set<Integer> storedBuildChannels = new HashSet<>();
        for (int keyChannel : keyChannels) {
            checkArgument(keyChannel >= 0 && keyChannel < buildChannelCount, "invalid key channel %s for %s build channels", keyChannel, buildChannelCount);
            Type keyType = buildTypes.get(keyChannel);
            checkArgument(keyType.isComparable(), "join key type %s is not comparable", keyType);
            storedBuildChannels.add(keyChannel);
        }
        for (int filterChannel : filterChannels) {
            checkArgument(filterChannel >= 0 && filterChannel < buildChannelCount, "invalid filter channel %s for %s build channels", filterChannel, buildChannelCount);
        }
        for (int outputChannel : outputChannels) {
            checkArgument(outputChannel >= 0 && outputChannel < buildChannelCount, "invalid output channel %s for %s build channels", outputChannel, buildChannelCount);
        }

        this.keyChannels = keyChannels.stream().mapToInt(Integer::intValue).toArray();

        // Region 0: all keys in join key order (duplicates kept for contiguous FlatJoinKeyStrategy prefix)
        List<Integer> orderedChannels = new ArrayList<>(buildChannelCount + keyCount);
        for (int keyChannel : this.keyChannels) {
            orderedChannels.add(keyChannel);
        }
        // Region 1: distinct non-key filter channels (always inline)
        for (int filterChannel : this.filterChannelList) {
            if (storedBuildChannels.add(filterChannel)) {
                orderedChannels.add(filterChannel);
            }
        }
        this.inlineColumnCount = orderedChannels.size();
        // Region 2: distinct output-only channels (overflowable)
        for (int outputChannel : this.outputChannelList) {
            if (storedBuildChannels.add(outputChannel)) {
                orderedChannels.add(outputChannel);
            }
        }
        this.storedColumnCount = orderedChannels.size();
        this.columnChannels = orderedChannels.stream().mapToInt(Integer::intValue).toArray();

        this.columnTypes = new Type[storedColumnCount];
        this.columnKinds = new ColumnKind[storedColumnCount];
        for (int i = 0; i < storedColumnCount; i++) {
            Type type = buildTypes.get(columnChannels[i]);
            columnTypes[i] = type;
            columnKinds[i] = columnKind(type);
        }
        this.packed = Arrays.stream(columnKinds).noneMatch(kind -> kind == ColumnKind.OTHER);
        if (packed) {
            for (int i = keyCount; i < storedColumnCount; i++) {
                if (columnKinds[i] == ColumnKind.VARCHAR) {
                    columnKinds[i] = ColumnKind.PACKED_VARCHAR;
                }
            }
        }

        List<Type> columnTypeList = ImmutableList.copyOf(columnTypes);
        this.rowCodec = existingRowCodec != null ? existingRowCodec : strategyCompiler.getFlatRowCodec(columnTypeList);
        this.keyStrategy = existingKeyStrategy != null ? existingKeyStrategy : strategyCompiler.getFlatJoinKeyStrategy(columnTypeList.subList(0, keyCount));
        this.rawKeyEquality = columnTypeList.subList(0, keyCount).stream()
                .allMatch(type -> RAW_EQUALITY_KEY_TYPES.contains(type) || type instanceof VarcharType || type.equals(VARBINARY));
        this.overflow = overflowPayload && storedColumnCount > inlineColumnCount;
        this.variableWidth = rowCodec.isAnyVariableWidth() || overflow;
        this.widePointer = variableWidth && widePointer;
        if (overflow && !packed) {
            this.inlineCodec = existingInlineCodec != null ? existingInlineCodec : strategyCompiler.getFlatRowCodec(columnTypeList.subList(0, inlineColumnCount));
            this.overflowCodec = existingOverflowCodec != null ? existingOverflowCodec : strategyCompiler.getFlatRowCodec(columnTypeList.subList(inlineColumnCount, storedColumnCount));
        }
        else {
            this.inlineCodec = null;
            this.overflowCodec = null;
        }

        this.bigintKey = keyCount == 1 && columnTypes[0].equals(BIGINT);
        this.headerSize = bigintKey ? Byte.BYTES : Integer.BYTES;
        this.variableWidthPointerOffset = headerSize;
        int pointerSize = !variableWidth ? 0 : (this.widePointer ? POINTER_SIZE : PACKED_POINTER_SIZE);
        this.valuesOffset = headerSize + pointerSize;

        // FlatHashStrategyCompiler layout: per column a 1-byte null flag followed by flat fixed bytes
        this.nullOffsets = new int[storedColumnCount];
        this.nullBits = new byte[storedColumnCount];
        this.valueOffsets = new int[storedColumnCount];
        this.channelColumns = new int[buildChannelCount];
        Arrays.fill(channelColumns, -1);

        int fixedOffset = 0;
        int keyFlatLength = 0;
        int inlineFlatLength = 0;
        for (int i = 0; i < storedColumnCount; i++) {
            nullOffsets[i] = valuesOffset + fixedOffset;
            nullBits[i] = 1;
            valueOffsets[i] = nullOffsets[i] + 1;
            if (channelColumns[columnChannels[i]] == -1) {
                channelColumns[columnChannels[i]] = i;
            }
            fixedOffset += 1 + columnTypes[i].getFlatFixedSize();
            if (i == keyCount - 1) {
                keyFlatLength = fixedOffset;
            }
            if (i == inlineColumnCount - 1) {
                inlineFlatLength = fixedOffset;
            }
        }
        verify(fixedOffset == rowCodec.getTotalFlatFixedLength(), "unexpected flat layout");
        verify(keyFlatLength == keyStrategy.getTotalFlatFixedLength(), "unexpected key flat layout");
        this.keyFlatLength = keyFlatLength;

        this.outputColumns = new int[this.outputChannelList.size()];
        for (int i = 0; i < outputColumns.length; i++) {
            outputColumns[i] = channelColumns[this.outputChannelList.get(i)];
        }
        this.filterColumns = new int[this.filterChannelList.size()];
        for (int i = 0; i < filterColumns.length; i++) {
            filterColumns[i] = channelColumns[this.filterChannelList.get(i)];
        }
        this.outputTargetsByColumn = buildTargetsByColumn(storedColumnCount, outputColumns);
        this.filterTargetsByColumn = buildTargetsByColumn(inlineColumnCount, filterColumns);
        this.outputHasVariableWidth = anyVariableWidth(outputColumns, columnKinds);
        this.filterHasVariableWidth = anyVariableWidth(filterColumns, columnKinds);
        boolean filterHasNonFixedWidth = false;
        for (int column : filterColumns) {
            if (!(columnTypes[column] instanceof FixedWidthType)) {
                filterHasNonFixedWidth = true;
                break;
            }
        }
        this.filterHasNonFixedWidth = filterHasNonFixedWidth;
        boolean outputReadsInline = false;
        for (int column : outputColumns) {
            if (column < inlineColumnCount) {
                outputReadsInline = true;
                break;
            }
        }
        int lastVariableColumn = -1;
        for (int column = 0; column < storedColumnCount; column++) {
            if (columnKinds[column] == ColumnKind.VARCHAR || columnKinds[column] == ColumnKind.PACKED_VARCHAR) {
                lastVariableColumn = column;
            }
        }
        this.lastVariableColumn = lastVariableColumn;
        boolean inlineHasVariableWidth = false;
        for (int column = 0; column < inlineColumnCount; column++) {
            if (columnKinds[column] == ColumnKind.VARCHAR || columnKinds[column] == ColumnKind.PACKED_VARCHAR) {
                inlineHasVariableWidth = true;
                break;
            }
        }
        this.inlineHasVariableWidth = inlineHasVariableWidth;
        this.outputNeedsRecordSlab = !overflow || outputReadsInline || (outputHasVariableWidth && inlineHasVariableWidth);

        int keyVariableBase = 0;
        if (overflow && !packed) {
            verify(inlineFlatLength == inlineCodec.getTotalFlatFixedLength(), "unexpected inline flat layout");
            int payloadFixedOffset = Integer.BYTES;
            for (int i = inlineColumnCount; i < storedColumnCount; i++) {
                nullOffsets[i] = payloadFixedOffset;
                valueOffsets[i] = payloadFixedOffset + 1;
                payloadFixedOffset += 1 + columnTypes[i].getFlatFixedSize();
            }
            verify(payloadFixedOffset == Integer.BYTES + overflowCodec.getTotalFlatFixedLength(), "unexpected overflow flat layout");
            keyVariableBase = payloadFixedOffset;
            this.recordSize = valuesOffset + inlineFlatLength;
        }
        else if (packed && overflow) {
            // Region 1 inline filter columns stay packed in the fixed record right after keys
            int inlineOffset = valuesOffset + keyFlatLength;
            inlineOffset = layoutPackedRange(keyCount, inlineColumnCount, inlineOffset);
            this.recordSize = inlineOffset;

            // Region 2 output-only columns live packed at the start of the variable-width entry
            keyVariableBase = layoutPackedRange(inlineColumnCount, storedColumnCount, 0);
        }
        else if (packed) {
            int offset = valuesOffset + keyFlatLength;
            this.recordSize = layoutPackedRange(keyCount, storedColumnCount, offset);
        }
        else {
            this.recordSize = valuesOffset + fixedOffset;
        }
        this.keyVariableBase = keyVariableBase;
        this.keyNullOffsets = Arrays.copyOf(nullOffsets, keyCount);

        Type[] types = columnTypes;
        this.keyVariableWidthColumns = IntStream.range(0, keyCount)
                .filter(i -> types[i].isFlatVariableWidth())
                .toArray();
        this.precedingVariableWidthColumns = new int[storedColumnCount][];
        for (int i = 0; i < storedColumnCount; i++) {
            precedingVariableWidthColumns[i] = IntStream.range(0, i)
                    .filter(previous -> types[previous].isFlatVariableWidth())
                    .toArray();
        }

        this.bigintKeyOffset = valueOffsets[0];
        this.intKey = keyCount == 1 && isIntKeyType(columnTypes[0]);
        this.intKeyOffset = valueOffsets[0];
        this.keyHasher = new JoinKeyHasher(this.keyStrategy, columnTypeList.subList(0, keyCount));
    }

    private static boolean anyVariableWidth(int[] columns, ColumnKind[] kinds)
    {
        for (int column : columns) {
            if (kinds[column] == ColumnKind.VARCHAR || kinds[column] == ColumnKind.PACKED_VARCHAR) {
                return true;
            }
        }
        return false;
    }

    private static int[][] buildTargetsByColumn(int columnCount, int[] projectedColumns)
    {
        int[] counts = new int[columnCount];
        for (int column : projectedColumns) {
            counts[column]++;
        }
        int[][] targetsByColumn = new int[columnCount][];
        for (int column = 0; column < columnCount; column++) {
            targetsByColumn[column] = new int[counts[column]];
        }
        Arrays.fill(counts, 0);
        for (int targetIndex = 0; targetIndex < projectedColumns.length; targetIndex++) {
            int column = projectedColumns[targetIndex];
            targetsByColumn[column][counts[column]++] = targetIndex;
        }
        return targetsByColumn;
    }

    private int layoutPackedRange(int fromColumn, int toColumn, int startOffset)
    {
        int count = toColumn - fromColumn;
        if (count == 0) {
            return startOffset;
        }
        int offset = startOffset;
        for (int width : new int[] {Long.BYTES, Integer.BYTES}) {
            for (int i = fromColumn; i < toColumn; i++) {
                if (packedWidth(columnKinds[i]) == width) {
                    valueOffsets[i] = offset;
                    offset += width;
                }
            }
        }
        for (int i = fromColumn; i < toColumn; i++) {
            int bit = i - fromColumn;
            nullOffsets[i] = offset + bit / Byte.SIZE;
            nullBits[i] = (byte) (1 << (bit % Byte.SIZE));
        }
        return offset + (count + Byte.SIZE - 1) / Byte.SIZE;
    }

    private static int packedWidth(ColumnKind kind)
    {
        return switch (kind) {
            case LONG, DOUBLE -> Long.BYTES;
            case INT, PACKED_VARCHAR -> Integer.BYTES;
            case VARCHAR, OTHER -> throw new IllegalArgumentException("not a packed payload kind: " + kind);
        };
    }

    private static ColumnKind columnKind(Type type)
    {
        if (type.equals(BIGINT)) {
            return ColumnKind.LONG;
        }
        if (type.equals(INTEGER) || type.equals(DATE)) {
            return ColumnKind.INT;
        }
        if (type.equals(DOUBLE)) {
            return ColumnKind.DOUBLE;
        }
        if (type instanceof VarcharType) {
            return ColumnKind.VARCHAR;
        }
        return ColumnKind.OTHER;
    }

    /**
     * Returns an equivalent format with the requested pointer width (reusing compiled strategies),
     * or {@code this} if the format has no variable-width data or already has that pointer width.
     */
    public JoinRowFormat withWidePointer(boolean widePointer)
    {
        if (!variableWidth || this.widePointer == widePointer) {
            return this;
        }
        return new JoinRowFormat(
                strategyCompiler,
                buildTypes,
                keyChannelList,
                filterChannelList,
                outputChannelList,
                overflow,
                widePointer,
                rowCodec,
                keyStrategy,
                inlineCodec,
                overflowCodec);
    }

    /**
     * Returns an equivalent format with output-only payload overflow enabled (keeping keys and filter
     * columns inline), or {@code this} if already overflowing or no output-only columns exist.
     */
    public JoinRowFormat withOverflow()
    {
        if (overflow || !hasOverflowableColumns()) {
            return this;
        }
        return new JoinRowFormat(
                strategyCompiler,
                buildTypes,
                keyChannelList,
                filterChannelList,
                outputChannelList,
                true,
                widePointer,
                rowCodec,
                keyStrategy,
                null,
                null);
    }

    public int recordSize()
    {
        return recordSize;
    }

    /**
     * Bytes before the record's values that belong to the table.
     */
    public int headerSize()
    {
        return headerSize;
    }

    public int buildChannelCount()
    {
        return buildChannelCount;
    }

    public int storedColumnCount()
    {
        return storedColumnCount;
    }

    public int keyCount()
    {
        return keyCount;
    }

    public int inlineColumnCount()
    {
        return inlineColumnCount;
    }

    List<Type> buildTypes()
    {
        return buildTypes;
    }

    public List<Integer> keyChannels()
    {
        return keyChannelList;
    }

    public List<Integer> filterChannels()
    {
        return filterChannelList;
    }

    public List<Integer> outputChannels()
    {
        return outputChannelList;
    }

    public int filterChannelCount()
    {
        return filterColumns.length;
    }

    boolean filterHasNonFixedWidth()
    {
        return filterHasNonFixedWidth;
    }

    /**
     * Exact unpacked logical bytes contributed by non-fixed filter columns in {@code columnBlocks},
     * excluding keys (unless referenced by the filter) and output-only payload columns.
     */
    long measureFilterLogicalBytes(Block[] columnBlocks, int positionCount)
    {
        if (!filterHasNonFixedWidth || positionCount == 0) {
            return 0;
        }
        long total = 0;
        for (int column : filterColumns) {
            if (!(columnTypes[column] instanceof FixedWidthType)) {
                total = addExact(total, exactLogicalBlockSizeInBytes(columnBlocks[column]));
            }
        }
        return total;
    }

    private static long exactLogicalBlockSizeInBytes(Block block)
    {
        if (block instanceof RunLengthEncodedBlock rle) {
            return multiplyExact(exactLogicalBlockSizeInBytes(rle.getValue()), rle.getPositionCount());
        }
        if (block instanceof DictionaryBlock dict) {
            Block dictionary = dict.getDictionary();
            int count = dict.getPositionCount();
            long total = 0;
            if (dictionary instanceof ValueBlock && !(dictionary instanceof RowBlock) && !(dictionary instanceof ArrayBlock) && !(dictionary instanceof MapBlock)) {
                for (int i = 0; i < count; i++) {
                    total = addExact(total, dictionary.getRegionSizeInBytes(dict.getId(i), 1));
                }
            }
            else {
                for (int i = 0; i < count; i++) {
                    total = addExact(total, exactLogicalBlockSizeInBytes(dictionary.getRegion(dict.getId(i), 1)));
                }
            }
            return total;
        }
        if (block instanceof RowBlock row) {
            long total = row.getPositionCount();
            for (Block field : row.getFieldBlocks()) {
                total = addExact(total, exactLogicalBlockSizeInBytes(field));
            }
            return total;
        }
        if (block instanceof ArrayBlock array) {
            long base = multiplyExact((long) array.getPositionCount(), Integer.BYTES + Byte.BYTES);
            return addExact(base, exactLogicalBlockSizeInBytes(array.getElementsBlock()));
        }
        if (block instanceof MapBlock map) {
            Block keys = map.getKeyBlock();
            Block values = map.getValueBlock();
            long base = addExact(
                    multiplyExact((long) map.getPositionCount(), Integer.BYTES + Byte.BYTES),
                    multiplyExact((long) keys.getPositionCount(), Integer.BYTES * 2L));
            return addExact(base, addExact(exactLogicalBlockSizeInBytes(keys), exactLogicalBlockSizeInBytes(values)));
        }
        return block.getSizeInBytes();
    }

    /**
     * Sound upper bound on bytes retained by pre-materialized chunked filter pages covering
     * {@code nonNullRowCount} rows, bounded per filter column using {@code filterVariableLogicalBytes}
     * (measured strictly over non-fixed filter columns, excluding output-only payload).
     */
    long filterPagesUpperBoundBytes(int nonNullRowCount, long filterVariableLogicalBytes, int filterPageShift)
    {
        if (filterColumns.length == 0 || nonNullRowCount == 0) {
            return 0;
        }
        int chunkSize = 1 << filterPageShift;
        int chunkMask = chunkSize - 1;
        int chunkCount = (int) ((nonNullRowCount + (long) chunkMask) >>> filterPageShift);
        long bytes = sizeOfObjectArray(chunkCount);
        long perChunkPageHeader = addExact((long) instanceSize(Page.class), sizeOfObjectArray(filterColumns.length));
        bytes = addExact(bytes, multiplyExact((long) chunkCount, perChunkPageHeader));

        for (int filterIndex = 0; filterIndex < filterColumns.length; filterIndex++) {
            Type type = columnTypes[filterColumns[filterIndex]];
            if (type instanceof FixedWidthType fixed) {
                int fixedSize = fixed.getFixedSize();
                for (int chunk = 0; chunk < chunkCount; chunk++) {
                    int chunkRows = min(chunkSize, nonNullRowCount - (chunk << filterPageShift));
                    long blockBytes = addExact(
                            256L,
                            addExact(sizeOfByteArray(multiplyExact(chunkRows, fixedSize)), sizeOfBooleanArray(chunkRows)));
                    bytes = addExact(bytes, blockBytes);
                }
            }
            else {
                bytes = addExact(bytes, multiplyExact((long) chunkCount, perChunkBlockHeaderBytes(type)));
            }
        }
        if (filterHasNonFixedWidth && filterVariableLogicalBytes > 0) {
            bytes = addExact(bytes, filterVariableLogicalBytes);
        }
        return bytes;
    }

    // Upper bound on per-chunk retained overhead above block.getSizeInBytes() after trimming.
    private static long perChunkBlockHeaderBytes(Type type)
    {
        if (type instanceof FixedWidthType) {
            return 256L;
        }
        if (type instanceof RowType row) {
            long bytes = addExact(512L, sizeOfObjectArray(row.getFields().size()));
            for (RowType.Field field : row.getFields()) {
                bytes = addExact(bytes, perChunkBlockHeaderBytes(field.getType()));
            }
            return bytes;
        }
        if (type instanceof ArrayType array) {
            return addExact(512L, perChunkBlockHeaderBytes(array.getElementType()));
        }
        if (type instanceof MapType map) {
            return addExact(768L, addExact(perChunkBlockHeaderBytes(map.getKeyType()), perChunkBlockHeaderBytes(map.getValueType())));
        }
        return 512L;
    }

    /**
     * Creates {@link BlockBuilder}s for {@code filterChannels} over contiguous build rows
     * {@code [firstRow, firstRow + rowCount)}, with the byte size of each packed or non-packed variable-width
     * scalar column as its initial size. A builder still takes 1.5 times its first append when that is larger,
     * so a first tile with over two thirds of the bytes leaves slack for the caller to trim.
     */
    BlockBuilder[] createFilterBlockBuilders(FixedSizeRecords records, int firstRow, int rowCount)
    {
        BlockBuilder[] builders = new BlockBuilder[filterColumns.length];
        for (int filterIndex = 0; filterIndex < filterColumns.length; filterIndex++) {
            int column = filterColumns[filterIndex];
            Type type = columnTypes[column];
            if (type instanceof AbstractVariableWidthType && type.getFlatFixedSize() == Integer.BYTES) {
                long totalBytes = sumVariableWidthBytes(records, firstRow, rowCount, column);
                builders[filterIndex] = new VariableWidthBlockBuilder(null, rowCount, (int) min(totalBytes, Integer.MAX_VALUE));
            }
            else {
                builders[filterIndex] = type.createBlockBuilder(null, rowCount);
            }
        }
        return builders;
    }

    private long sumVariableWidthBytes(FixedSizeRecords records, int firstRow, int rowCount, int column)
    {
        byte[][] slabs = records.slabs();
        int shift = records.shift();
        int mask = records.mask();
        int recordSize = records.recordSize();
        int nullOffset = nullOffsets[column];
        byte nullBit = nullBits[column];
        int valueOffset = valueOffsets[column];
        long total = 0;
        int endRow = firstRow + rowCount;
        if (packed && columnKinds[column] == ColumnKind.PACKED_VARCHAR) {
            for (int row = firstRow; row < endRow; row++) {
                byte[] slab = slabs[row >>> shift];
                int recordOffset = (row & mask) * recordSize;
                if ((slab[recordOffset + nullOffset] & nullBit) == 0) {
                    total += (int) INT_HANDLE.get(slab, recordOffset + valueOffset);
                }
            }
        }
        else {
            for (int row = firstRow; row < endRow; row++) {
                byte[] slab = slabs[row >>> shift];
                int recordOffset = (row & mask) * recordSize;
                if ((slab[recordOffset + nullOffset] & nullBit) == 0) {
                    int length = (int) INT_BE_HANDLE.get(slab, recordOffset + valueOffset);
                    total += length < 0 ? (slab[recordOffset + valueOffset] & 0x7F) : length;
                }
            }
        }
        return total;
    }

    public int outputChannelCount()
    {
        return outputColumns.length;
    }

    public boolean hasOverflowableColumns()
    {
        return storedColumnCount > inlineColumnCount;
    }

    public boolean packed()
    {
        return packed;
    }

    public boolean overflow()
    {
        return overflow;
    }

    public boolean variableWidth()
    {
        return variableWidth;
    }

    public boolean widePointer()
    {
        return widePointer;
    }

    public int variableWidthPointerOffset()
    {
        return variableWidthPointerOffset;
    }

    /**
     * Whether cross-partition output gather reads only Region 2 overflow entries via 4-byte packed
     * pointers, so capturing packed pointers during lookup avoids re-reading build record slabs.
     */
    public boolean canGatherFromCapturedPointer()
    {
        return packed && overflow && !widePointer && !outputNeedsRecordSlab;
    }

    /**
     * Whether {@code other} shares the exact record, pointer, and projection layout so rows from
     * multiple partitions can be gathered together in one tiled pass.
     */
    public boolean sameRecordLayout(JoinRowFormat other)
    {
        return this == other || (packed == other.packed &&
                overflow == other.overflow &&
                widePointer == other.widePointer &&
                recordSize == other.recordSize &&
                keyVariableBase == other.keyVariableBase &&
                variableWidthPointerOffset == other.variableWidthPointerOffset &&
                buildTypes.equals(other.buildTypes) &&
                keyChannelList.equals(other.keyChannelList) &&
                filterChannelList.equals(other.filterChannelList) &&
                outputChannelList.equals(other.outputChannelList));
    }

    public boolean isChannelStored(int buildChannel)
    {
        return buildChannel >= 0 && buildChannel < buildChannelCount && channelColumns[buildChannel] >= 0;
    }

    public boolean isChannelInline(int buildChannel)
    {
        return isChannelStored(buildChannel) && (!overflow || channelColumns[buildChannel] < inlineColumnCount);
    }

    public boolean bigintKey()
    {
        return bigintKey;
    }

    /**
     * Record-relative offset of the raw BIGINT key, valid when {@link #bigintKey()}.
     */
    public int bigintKeyOffset()
    {
        return bigintKeyOffset;
    }

    /**
     * Whether the key is a single INTEGER or DATE column, which compares as a raw {@code int}
     * and hashes as its value widened to {@code long}.
     */
    public boolean intKey()
    {
        return intKey;
    }

    /**
     * Record-relative offset of the raw INTEGER or DATE key, valid when {@link #intKey()}.
     */
    public int intKeyOffset()
    {
        return intKeyOffset;
    }

    /**
     * Average stored row width (fixed record plus stored variable-width bytes) for {@code page},
     * used to decide whether a build should overflow its output-only columns.
     */
    public long estimateRowWidth(Page page)
    {
        int positionCount = page.getPositionCount();
        if (positionCount == 0) {
            return recordSize;
        }
        if (!variableWidth) {
            return recordSize;
        }
        Block[] columnBlocks = columnBlocks(page);
        int[] variableSizes = measureVariableSizes(columnBlocks, positionCount, null);
        long totalVariableBytes = 0;
        for (int i = 0; i < positionCount; i++) {
            totalVariableBytes += variableSizes[i];
        }
        return recordSize + (overflow ? keyVariableBase : 0) + totalVariableBytes / positionCount;
    }

    /**
     * Copies one record of {@code source}, a format that differs from this one at most in pointer width, into
     * this format, adding {@code chunkBase} to the chunk index of its variable-width pointer, so records whose
     * chunks are appended after {@code chunkBase} other chunks keep addressing their values. A packed pointer
     * may widen; a wide pointer cannot narrow. The caller guarantees the rebased index fits the pointer.
     * <p>
     * An empty value is written as chunk 0, offset 0, the same pointer as a value at the start of chunk 0, so
     * it is rebased too and still reads as empty; a caller whose source has no chunks passes {@code chunkBase} 0.
     */
    public void copyRecord(JoinRowFormat source, byte[] sourceSlab, int sourceOffset, byte[] targetSlab, int targetOffset, int chunkBase)
    {
        // TODO: compare the stored types and layout instead of codec identity, so a source whose codecs were compiled
        // again after a cache eviction is accepted. Every format merged today derives from one instance.
        checkArgument(source.rowCodec == rowCodec &&
                        source.keyStrategy == keyStrategy &&
                        source.overflow == overflow &&
                        source.inlineColumnCount == inlineColumnCount &&
                        source.recordSize - source.valuesOffset == recordSize - valuesOffset,
                "source format has a different record layout");
        checkArgument(widePointer || !source.widePointer, "cannot narrow a wide pointer");
        checkArgument(chunkBase >= 0, "chunkBase is negative");
        if (!variableWidth) {
            System.arraycopy(sourceSlab, sourceOffset, targetSlab, targetOffset, recordSize);
            return;
        }
        System.arraycopy(sourceSlab, sourceOffset, targetSlab, targetOffset, headerSize);
        int sourcePointerOffset = sourceOffset + variableWidthPointerOffset;
        int targetPointerOffset = targetOffset + variableWidthPointerOffset;
        if (source.widePointer) {
            writePointer(
                    targetSlab,
                    targetPointerOffset,
                    getChunkIndex(sourceSlab, sourcePointerOffset) + chunkBase,
                    getChunkOffset(sourceSlab, sourcePointerOffset));
        }
        else {
            int packedPointer = (int) INT_HANDLE.get(sourceSlab, sourcePointerOffset);
            if (widePointer) {
                writePointer(
                        targetSlab,
                        targetPointerOffset,
                        packedChunkIndex(packedPointer) + chunkBase,
                        packedOffset(packedPointer));
            }
            else {
                INT_HANDLE.set(targetSlab, targetPointerOffset, packedPointer + (chunkBase << PACKED_OFFSET_BITS));
            }
        }
        int valuesLength = recordSize - valuesOffset;
        if (valuesLength > 0) {
            System.arraycopy(sourceSlab, sourceOffset + source.valuesOffset, targetSlab, targetOffset + valuesOffset, valuesLength);
        }
    }

    public Block[] columnBlocks(Page page)
    {
        Block[] blocks = new Block[storedColumnCount];
        for (int i = 0; i < storedColumnCount; i++) {
            blocks[i] = page.getBlock(columnChannels[i]);
        }
        return blocks;
    }

    public Block[] keyBlocks(Page page)
    {
        Block[] blocks = new Block[keyCount];
        for (int i = 0; i < keyCount; i++) {
            blocks[i] = page.getBlock(keyChannels[i]);
        }
        return blocks;
    }

    public static boolean anyNull(Block[] blocks, int position)
    {
        for (Block block : blocks) {
            if (block.isNull(position)) {
                return true;
            }
        }
        return false;
    }

    public static boolean mayHaveNull(Block[] blocks)
    {
        for (Block block : blocks) {
            if (block.mayHaveNull()) {
                return true;
            }
        }
        return false;
    }

    public boolean isNullKeyRecord(byte[] slab, int recordOffset)
    {
        for (int keyNullOffset : keyNullOffsets) {
            if (slab[recordOffset + keyNullOffset] != 0) {
                return true;
            }
        }
        return false;
    }

    public static long bigintValue(Block block, int position)
    {
        if (block instanceof LongArrayBlock longArrayBlock) {
            return longArrayBlock.getLong(position);
        }
        return BIGINT.getLong(block, position);
    }

    /**
     * Whether the type is INTEGER or DATE, which share a block representation, so {@code INTEGER} reads the values of both.
     */
    static boolean isIntKeyType(Type type)
    {
        return type.equals(INTEGER) || type.equals(DATE);
    }

    public JoinKeyHasher keyHasher()
    {
        return keyHasher;
    }

    /**
     * Hash of the key at {@code position}; the key must not be null.
     */
    public long hash(Block[] keyBlocks, int position)
    {
        return keyHasher.hash(keyBlocks, position);
    }

    /**
     * Writes the hash of the key at {@code offset + i} into {@code hashes[i]} for {@code i < count}, column by column.
     * Equal to {@link #hash} for every non-null key; positions with a NULL key get an unspecified value.
     */
    public void hashKeys(Block[] keyBlocks, int offset, int count, long[] hashes)
    {
        keyHasher.hashKeys(keyBlocks, offset, count, hashes);
    }

    public long hashRecord(byte[] slab, int recordOffset, JoinVariableWidthData variableData)
    {
        if (bigintKey) {
            return murmurHash3((long) LONG_HANDLE.get(slab, recordOffset + bigintKeyOffset));
        }
        if (intKey) {
            return murmurHash3((long) (int) INT_HANDLE.get(slab, recordOffset + intKeyOffset));
        }
        byte[] variableChunk = null;
        int variableOffset = 0;
        if (variableWidth) {
            variableChunk = variableChunk(slab, recordOffset, variableData);
            variableOffset = keyVariableOffset(slab, recordOffset);
        }
        return murmurHash3(keyStrategy.hash(slab, recordOffset + valuesOffset, variableChunk, variableOffset));
    }

    /**
     * Whether the record's key equals the probe key at {@code position}; neither may be null.
     */
    public boolean keyEquals(byte[] slab, int recordOffset, JoinVariableWidthData variableData, Block[] keyBlocks, int position)
    {
        byte[] variableChunk = null;
        int variableOffset = 0;
        if (variableWidth) {
            variableChunk = variableChunk(slab, recordOffset, variableData);
            variableOffset = keyVariableOffset(slab, recordOffset);
        }
        return keyStrategy.valueEqual(slab, recordOffset + valuesOffset, variableChunk, variableOffset, keyBlocks, position);
    }

    /**
     * Whether a non-null key can fail to equal itself under SQL {@code =}, as NaN and a row holding a NULL do.
     */
    boolean mayHaveIndeterminateKeys()
    {
        return !rawKeyEquality;
    }

    /**
     * Whether two records hold equal non-null keys under SQL {@code =}.
     */
    public boolean recordKeysEqual(byte[] leftSlab, int leftOffset, byte[] rightSlab, int rightOffset, JoinVariableWidthData variableData)
    {
        if (!rawKeyEquality) {
            byte[] leftChunk = null;
            int leftChunkOffset = 0;
            byte[] rightChunk = null;
            int rightChunkOffset = 0;
            if (variableWidth) {
                leftChunk = variableChunk(leftSlab, leftOffset, variableData);
                leftChunkOffset = keyVariableOffset(leftSlab, leftOffset);
                rightChunk = variableChunk(rightSlab, rightOffset, variableData);
                rightChunkOffset = keyVariableOffset(rightSlab, rightOffset);
            }
            return keyStrategy.flatValueEqual(
                    leftSlab,
                    leftOffset + valuesOffset,
                    leftChunk,
                    leftChunkOffset,
                    rightSlab,
                    rightOffset + valuesOffset,
                    rightChunk,
                    rightChunkOffset);
        }
        int leftValues = leftOffset + valuesOffset;
        int rightValues = rightOffset + valuesOffset;
        if (!Arrays.equals(leftSlab, leftValues, leftValues + keyFlatLength, rightSlab, rightValues, rightValues + keyFlatLength)) {
            return false;
        }
        int variableLength = 0;
        for (int column : keyVariableWidthColumns) {
            variableLength += columnTypes[column].getFlatVariableWidthLength(leftSlab, leftOffset + valueOffsets[column]);
        }
        if (variableLength == 0) {
            return true;
        }
        byte[] leftChunk = variableChunk(leftSlab, leftOffset, variableData);
        int leftChunkOffset = keyVariableOffset(leftSlab, leftOffset);
        byte[] rightChunk = variableChunk(rightSlab, rightOffset, variableData);
        int rightChunkOffset = keyVariableOffset(rightSlab, rightOffset);
        return Arrays.equals(leftChunk, leftChunkOffset, leftChunkOffset + variableLength, rightChunk, rightChunkOffset, rightChunkOffset + variableLength);
    }

    private byte[] variableChunk(byte[] slab, int recordOffset, JoinVariableWidthData variableData)
    {
        if (widePointer) {
            return variableData.chunk(getChunkIndex(slab, recordOffset + variableWidthPointerOffset));
        }
        return variableData.chunk(packedChunkIndex((int) INT_HANDLE.get(slab, recordOffset + variableWidthPointerOffset)));
    }

    private int variableOffset(byte[] slab, int recordOffset)
    {
        if (widePointer) {
            return getChunkOffset(slab, recordOffset + variableWidthPointerOffset);
        }
        return packedOffset((int) INT_HANDLE.get(slab, recordOffset + variableWidthPointerOffset));
    }

    /**
     * Offset of Region 0/1 variable-width bytes in the chunk {@link #variableChunk} returns.
     */
    private int keyVariableOffset(byte[] slab, int recordOffset)
    {
        return variableOffset(slab, recordOffset) + keyVariableBase;
    }

    /**
     * Bytes column {@code column} of the record holds in the row's variable-width data.
     */
    private int variableWidthLength(int column, byte[] slab, int recordOffset)
    {
        if (columnKinds[column] == ColumnKind.PACKED_VARCHAR) {
            return (int) INT_HANDLE.get(slab, recordOffset + valueOffsets[column]);
        }
        return columnTypes[column].getFlatVariableWidthLength(slab, recordOffset + valueOffsets[column]);
    }

    int variableEntryBaseSize()
    {
        return overflow ? keyVariableBase : 0;
    }

    boolean sameVariableLayout(JoinRowFormat other)
    {
        return this == other || (overflow == other.overflow
                && inlineColumnCount == other.inlineColumnCount
                && Arrays.equals(columnChannels, other.columnChannels)
                && Arrays.equals(columnTypes, other.columnTypes));
    }

    /**
     * Variable-width bytes per row (excluding {@link #keyVariableBase}) needed to store {@code columnBlocks}.
     */
    int[] measureVariableSizes(Block[] columnBlocks, int positionCount, @Nullable StagingScratch scratch)
    {
        int[] sizes = scratch != null ? scratch.ensureEntrySizes(positionCount) : new int[positionCount];
        if (!variableWidth || positionCount == 0) {
            return sizes;
        }
        if (packed) {
            if (scratch != null) {
                Arrays.fill(sizes, 0, positionCount, 0);
            }
            for (int column = 0; column < storedColumnCount; column++) {
                if (columnKinds[column] == ColumnKind.VARCHAR) {
                    addVariableWidthSizes(columnBlocks[column], positionCount, MAX_SHORT_FLAT_LENGTH, sizes);
                }
                else if (columnKinds[column] == ColumnKind.PACKED_VARCHAR) {
                    addVariableWidthSizes(columnBlocks[column], positionCount, 0, sizes);
                }
            }
            return sizes;
        }
        if (overflow) {
            Block[] inlineBlocks = Arrays.copyOfRange(columnBlocks, 0, inlineColumnCount);
            Block[] overflowBlocks = Arrays.copyOfRange(columnBlocks, inlineColumnCount, storedColumnCount);
            for (int position = 0; position < positionCount; position++) {
                sizes[position] = addExact(
                        inlineCodec.getTotalVariableWidth(inlineBlocks, position),
                        overflowCodec.getTotalVariableWidth(overflowBlocks, position));
            }
            return sizes;
        }
        for (int position = 0; position < positionCount; position++) {
            sizes[position] = rowCodec.getTotalVariableWidth(columnBlocks, position);
        }
        return sizes;
    }

    private int allocatePointer(byte[] slab, int pointerOffset, int size, JoinVariableWidthData variableData)
    {
        if (widePointer) {
            variableData.allocate(slab, pointerOffset, size);
            return getChunkOffset(slab, pointerOffset);
        }
        int pointer = variableData.allocatePacked(size);
        INT_HANDLE.set(slab, pointerOffset, pointer);
        return packedOffset(pointer);
    }

    private void writeEntryPointer(byte[] slab, int pointerOffset, int packedBase, int chunkIndex, int chunkOffset)
    {
        if (widePointer) {
            writePointer(slab, pointerOffset, chunkIndex, chunkOffset);
        }
        else {
            INT_HANDLE.set(slab, pointerOffset, packedBase | chunkOffset);
        }
    }

    /**
     * Writes the values of {@code positionCount} rows into the zeroed records starting at {@code firstRow}.
     * Headers are left to the caller.
     */
    public void writeRows(Block[] columnBlocks, int positionCount, FixedSizeRecords records, int firstRow, JoinVariableWidthData variableData)
    {
        writeRows(columnBlocks, positionCount, records, firstRow, variableData, null, -1, null);
    }

    void writeRows(
            Block[] columnBlocks,
            int positionCount,
            FixedSizeRecords records,
            int firstRow,
            JoinVariableWidthData variableData,
            @Nullable int[] precomputedSizes,
            int precomputedFirstChunkSize,
            @Nullable StagingScratch scratch)
    {
        if (variableWidth && positionCount > 0 && variableData.chunkCount() == 0) {
            if (precomputedFirstChunkSize >= 0) {
                variableData.startFirstChunk(precomputedFirstChunkSize);
            }
            else {
                if (precomputedSizes == null) {
                    precomputedSizes = measureVariableSizes(columnBlocks, positionCount, scratch);
                }
                variableData.startFirstChunk(variableData.planAppend(precomputedSizes, variableEntryBaseSize(), positionCount).firstChunkSize());
            }
        }
        if (overflow) {
            writeOverflowRows(columnBlocks, positionCount, records, firstRow, variableData, precomputedSizes, scratch);
            return;
        }
        if (!packed) {
            for (int position = 0; position < positionCount; position++) {
                int row = firstRow + position;
                byte[] slab = records.slab(row);
                int recordOffset = records.offset(row);
                byte[] variableChunk = null;
                int variableOffset = 0;
                if (variableWidth) {
                    int variableSize = precomputedSizes != null ? precomputedSizes[position] : rowCodec.getTotalVariableWidth(columnBlocks, position);
                    variableOffset = allocatePointer(slab, recordOffset + variableWidthPointerOffset, variableSize, variableData);
                    variableChunk = variableChunk(slab, recordOffset, variableData);
                }
                rowCodec.writeFlat(columnBlocks, position, slab, recordOffset + valuesOffset, variableChunk, variableOffset);
            }
            return;
        }

        byte[][] slabs = records.slabs();
        int shift = records.shift();
        int mask = records.mask();
        int rowsPerSlab = records.rowsPerSlab();
        int recordSize = records.recordSize();
        int[] sizes = null;
        int[] variableOffsets = null;
        if (variableWidth) {
            sizes = precomputedSizes != null ? precomputedSizes : measureVariableSizes(columnBlocks, positionCount, scratch);
            variableOffsets = scratch != null ? scratch.ensureVariableOffsets() : new int[TILE_ROWS];
        }
        int segmentStart = 0;
        while (segmentStart < positionCount) {
            int row = firstRow + segmentStart;
            int segmentEnd = min(min(positionCount, segmentStart + TILE_ROWS), segmentStart + rowsPerSlab - (row & mask));
            byte[] slab = slabs[row >>> shift];
            int recordOffset = (row & mask) * recordSize;
            if (variableWidth) {
                int pointerOffset = recordOffset + variableWidthPointerOffset;
                for (int position = segmentStart, i = 0; position < segmentEnd; position++, i++, pointerOffset += recordSize) {
                    variableOffsets[i] = allocatePointer(slab, pointerOffset, sizes[position], variableData);
                }
            }
            for (int column = 0; column < storedColumnCount; column++) {
                writeColumn(column, columnBlocks[column], segmentStart, segmentEnd, slab, recordOffset, recordSize, variableData, null, variableOffsets, segmentStart);
            }
            segmentStart = segmentEnd;
        }
    }

    /**
     * {@link #writeRows} with an overflow payload: one variable-width entry per row holding output-only
     * columns and all variable-width bytes, while keys and filter columns stay inline in the fixed record.
     */
    private void writeOverflowRows(
            Block[] columnBlocks,
            int positionCount,
            FixedSizeRecords records,
            int firstRow,
            JoinVariableWidthData variableData,
            @Nullable int[] precomputedSizes,
            @Nullable StagingScratch scratch)
    {
        if (!packed) {
            Block[] inlineBlocks = Arrays.copyOfRange(columnBlocks, 0, inlineColumnCount);
            Block[] overflowBlocks = Arrays.copyOfRange(columnBlocks, inlineColumnCount, storedColumnCount);
            for (int position = 0; position < positionCount; position++) {
                int row = firstRow + position;
                byte[] slab = records.slab(row);
                int recordOffset = records.offset(row);
                int inlineVariableSize = inlineCodec.getTotalVariableWidth(inlineBlocks, position);
                int entrySize = addExact(addExact(keyVariableBase, inlineVariableSize), overflowCodec.getTotalVariableWidth(overflowBlocks, position));
                int entryOffset = allocatePointer(slab, recordOffset + variableWidthPointerOffset, entrySize, variableData);
                byte[] entryChunk = variableChunk(slab, recordOffset, variableData);
                INT_HANDLE.set(entryChunk, entryOffset, inlineVariableSize);
                inlineCodec.writeFlat(inlineBlocks, position, slab, recordOffset + valuesOffset, entryChunk, entryOffset + keyVariableBase);
                overflowCodec.writeFlat(overflowBlocks, position, entryChunk, entryOffset + Integer.BYTES, entryChunk, entryOffset + keyVariableBase + inlineVariableSize);
            }
            return;
        }

        int[] entrySizes = precomputedSizes != null ? precomputedSizes : measureVariableSizes(columnBlocks, positionCount, scratch);
        if (tryWriteFusedOverflowRows(columnBlocks, positionCount, records, firstRow, variableData, entrySizes)) {
            return;
        }
        int[] entryOffsets = scratch != null ? scratch.ensureEntryOffsets() : new int[TILE_ROWS];
        int[] variableOffsets = scratch != null ? scratch.ensureVariableOffsets() : new int[TILE_ROWS];
        byte[][] slabs = records.slabs();
        int shift = records.shift();
        int mask = records.mask();
        int rowsPerSlab = records.rowsPerSlab();
        int recordSize = records.recordSize();

        int pos = 0;
        while (pos < positionCount) {
            int firstSlabRow = firstRow + pos;
            int slabRowOffset = firstSlabRow & mask;
            byte[] slab = slabs[firstSlabRow >>> shift];
            int tileEnd = min(min(positionCount, pos + TILE_ROWS), pos + rowsPerSlab - slabRowOffset);

            int firstSize = addExact(keyVariableBase, entrySizes[pos]);
            byte[] chunk = variableData.ensureSpace(firstSize, !widePointer);
            int chunkIndex = variableData.chunkCount() - 1;
            int chunkOffset = variableData.openChunkOffset();
            int chunkLimit = chunk.length;
            int packedBase = chunkIndex << PACKED_OFFSET_BITS;

            int runEnd = pos;
            int pointerOffset = slabRowOffset * recordSize + variableWidthPointerOffset;
            if (firstSize > MAX_CHUNK_SIZE) {
                // Keep jumbo entries on a 1-row exact-size chunk off the multi-row span path
                writeEntryPointer(slab, pointerOffset, packedBase, chunkIndex, chunkOffset);
                entryOffsets[0] = chunkOffset;
                variableOffsets[0] = chunkOffset + keyVariableBase;
                chunkOffset += firstSize;
                runEnd = pos + 1;
            }
            else {
                for (; runEnd < tileEnd; runEnd++, pointerOffset += recordSize) {
                    int size = addExact(keyVariableBase, entrySizes[runEnd]);
                    if (size > chunkLimit - chunkOffset) {
                        break;
                    }
                    writeEntryPointer(slab, pointerOffset, packedBase, chunkIndex, chunkOffset);
                    int tileIndex = runEnd - pos;
                    entryOffsets[tileIndex] = chunkOffset;
                    variableOffsets[tileIndex] = chunkOffset + keyVariableBase;
                    chunkOffset += size;
                }
            }
            variableData.advanceOpenChunk(chunkOffset);

            int firstRecordOffset = slabRowOffset * recordSize;
            // Region 0 (keys) and Region 1 (inline filter columns) first so key variable bytes start at keyVariableBase
            for (int column = 0; column < inlineColumnCount; column++) {
                writeColumn(column, columnBlocks[column], pos, runEnd, slab, firstRecordOffset, recordSize, variableData, chunk, variableOffsets, pos);
            }
            // Region 2 (output-only overflow columns) into the single-chunk overflow entries
            for (int column = inlineColumnCount; column < storedColumnCount; column++) {
                // the last variable-width column leaves the offsets unread, so it skips advancing them
                writeEntryColumn(column, columnBlocks[column], pos, runEnd, chunk, entryOffsets, variableOffsets, column < lastVariableColumn);
            }
            pos = runEnd;
        }
    }

    /**
     * {@link #writeOverflowRows} in one forward pass per span of rows sharing a record slab and a
     * variable-width chunk, writing the same bytes without the per-tile offset arrays. Applies when
     * keys and filter columns hold no variable-width bytes, and each of at most three output-only
     * columns is a non-null long, int, or varchar value block read either directly or through
     * dictionaries sharing one ids array, as in {@link Page#getPositions} sub-pages. Returns false,
     * having written nothing, otherwise.
     */
    private boolean tryWriteFusedOverflowRows(
            Block[] columnBlocks,
            int positionCount,
            FixedSizeRecords records,
            int firstRow,
            JoinVariableWidthData variableData,
            int[] entrySizes)
    {
        int overflowCount = storedColumnCount - inlineColumnCount;
        if (inlineHasVariableWidth || overflowCount > 3) {
            return false;
        }
        int firstColumn = inlineColumnCount;
        int[] ids = null;
        int idsOffset = 0;
        if (columnBlocks[firstColumn] instanceof DictionaryBlock dictionary) {
            ids = dictionary.getRawIds();
            idsOffset = dictionary.getRawIdsOffset();
        }
        ValueBlock first = fusedValueBlock(firstColumn, columnBlocks[firstColumn], ids, idsOffset);
        ValueBlock second = overflowCount < 2 ? null : fusedValueBlock(firstColumn + 1, columnBlocks[firstColumn + 1], ids, idsOffset);
        ValueBlock third = overflowCount < 3 ? null : fusedValueBlock(firstColumn + 2, columnBlocks[firstColumn + 2], ids, idsOffset);
        if (first == null || (overflowCount >= 2 && second == null) || (overflowCount == 3 && third == null)) {
            return false;
        }
        // a lone BIGINT key read the same way is written in the same pass; other inline columns go per span
        LongArrayBlock keys = null;
        if (inlineColumnCount == 1 && bigintKey) {
            keys = (LongArrayBlock) fusedValueBlock(0, columnBlocks[0], ids, idsOffset);
        }

        // the TPC-H join shapes get dedicated loops: two varchars, or a long and two varchars
        ColumnKind firstKind = columnKinds[firstColumn];
        boolean twoVarchars = overflowCount == 2 && firstKind == ColumnKind.PACKED_VARCHAR && columnKinds[firstColumn + 1] == ColumnKind.PACKED_VARCHAR;
        boolean longTwoVarchars = overflowCount == 3 && (firstKind == ColumnKind.LONG || firstKind == ColumnKind.DOUBLE) &&
                columnKinds[firstColumn + 1] == ColumnKind.PACKED_VARCHAR && columnKinds[firstColumn + 2] == ColumnKind.PACKED_VARCHAR;
        LongArrayBlock longs = longTwoVarchars ? (LongArrayBlock) first : null;
        int longOffset = valueOffsets[firstColumn];
        VariableWidthBlock leftVarchar = null;
        VariableWidthBlock rightVarchar = null;
        byte[] leftBytes = null;
        byte[] rightBytes = null;
        int leftBase = 0;
        int rightBase = 0;
        int leftLengthOffset = 0;
        int rightLengthOffset = 0;
        if (twoVarchars || longTwoVarchars) {
            int varcharColumn = longTwoVarchars ? firstColumn + 1 : firstColumn;
            leftVarchar = (VariableWidthBlock) (longTwoVarchars ? second : first);
            rightVarchar = (VariableWidthBlock) (longTwoVarchars ? third : second);
            leftBytes = leftVarchar.getRawSlice().byteArray();
            leftBase = leftVarchar.getRawSlice().byteArrayOffset();
            rightBytes = rightVarchar.getRawSlice().byteArray();
            rightBase = rightVarchar.getRawSlice().byteArrayOffset();
            leftLengthOffset = valueOffsets[varcharColumn];
            rightLengthOffset = valueOffsets[varcharColumn + 1];
        }

        byte[][] slabs = records.slabs();
        int shift = records.shift();
        int mask = records.mask();
        int rowsPerSlab = records.rowsPerSlab();
        int recordSize = records.recordSize();
        int pos = 0;
        while (pos < positionCount) {
            int firstSlabRow = firstRow + pos;
            int slabRowOffset = firstSlabRow & mask;
            byte[] slab = slabs[firstSlabRow >>> shift];
            int firstSize = addExact(keyVariableBase, entrySizes[pos]);
            byte[] chunk = variableData.ensureSpace(firstSize, !widePointer);
            int chunkIndex = variableData.chunkCount() - 1;
            int chunkOffset = variableData.openChunkOffset();
            int chunkLimit = chunk.length;
            int packedBase = chunkIndex << PACKED_OFFSET_BITS;
            // Keep jumbo entries on a 1-row exact-size chunk off the multi-row span path
            int spanEnd = firstSize > MAX_CHUNK_SIZE ? pos + 1 : min(positionCount, pos + rowsPerSlab - slabRowOffset);

            int position = pos;
            int recordOffset = slabRowOffset * recordSize;
            if (twoVarchars) {
                for (; position < spanEnd; position++, recordOffset += recordSize) {
                    long entrySize = (long) keyVariableBase + entrySizes[position];
                    if (entrySize > chunkLimit - chunkOffset) {
                        break;
                    }
                    int valuePosition = ids == null ? position : ids[idsOffset + position];
                    writeFusedRecord(slab, recordOffset, packedBase, chunkIndex, chunkOffset, keys, valuePosition);
                    int variableOffset = copyPackedVarchar(leftVarchar, leftBytes, leftBase, valuePosition, chunk, chunkOffset + leftLengthOffset, chunkOffset + keyVariableBase);
                    copyPackedVarchar(rightVarchar, rightBytes, rightBase, valuePosition, chunk, chunkOffset + rightLengthOffset, variableOffset);
                    chunkOffset += (int) entrySize;
                }
            }
            else if (longTwoVarchars) {
                for (; position < spanEnd; position++, recordOffset += recordSize) {
                    long entrySize = (long) keyVariableBase + entrySizes[position];
                    if (entrySize > chunkLimit - chunkOffset) {
                        break;
                    }
                    int valuePosition = ids == null ? position : ids[idsOffset + position];
                    writeFusedRecord(slab, recordOffset, packedBase, chunkIndex, chunkOffset, keys, valuePosition);
                    LONG_HANDLE.set(chunk, chunkOffset + longOffset, longs.getLong(valuePosition));
                    int variableOffset = copyPackedVarchar(leftVarchar, leftBytes, leftBase, valuePosition, chunk, chunkOffset + leftLengthOffset, chunkOffset + keyVariableBase);
                    copyPackedVarchar(rightVarchar, rightBytes, rightBase, valuePosition, chunk, chunkOffset + rightLengthOffset, variableOffset);
                    chunkOffset += (int) entrySize;
                }
            }
            else {
                for (; position < spanEnd; position++, recordOffset += recordSize) {
                    long entrySize = (long) keyVariableBase + entrySizes[position];
                    if (entrySize > chunkLimit - chunkOffset) {
                        break;
                    }
                    int valuePosition = ids == null ? position : ids[idsOffset + position];
                    writeFusedRecord(slab, recordOffset, packedBase, chunkIndex, chunkOffset, keys, valuePosition);
                    int variableOffset = writeFusedValue(firstColumn, first, valuePosition, chunk, chunkOffset, chunkOffset + keyVariableBase);
                    if (second != null) {
                        variableOffset = writeFusedValue(firstColumn + 1, second, valuePosition, chunk, chunkOffset, variableOffset);
                    }
                    if (third != null) {
                        writeFusedValue(firstColumn + 2, third, valuePosition, chunk, chunkOffset, variableOffset);
                    }
                    chunkOffset += (int) entrySize;
                }
            }
            variableData.advanceOpenChunk(chunkOffset);

            if (keys == null) {
                int firstRecordOffset = slabRowOffset * recordSize;
                for (int column = 0; column < inlineColumnCount; column++) {
                    writeColumn(column, columnBlocks[column], pos, position, slab, firstRecordOffset, recordSize, variableData, chunk, null, pos);
                }
            }
            pos = position;
        }
        return true;
    }

    /**
     * The value block {@code block} of column {@code column} reads through, when the block has no nulls, holds the
     * column's packed kind, and is direct when {@code ids} is null or a dictionary over exactly {@code ids} otherwise.
     */
    @Nullable
    private ValueBlock fusedValueBlock(int column, Block block, @Nullable int[] ids, int idsOffset)
    {
        if (block.mayHaveNull()) {
            return null;
        }
        ValueBlock valueBlock;
        if (block instanceof DictionaryBlock dictionary) {
            if (dictionary.getRawIds() != ids || dictionary.getRawIdsOffset() != idsOffset) {
                return null;
            }
            valueBlock = dictionary.getDictionary();
        }
        else if (ids == null && block instanceof ValueBlock direct) {
            valueBlock = direct;
        }
        else {
            return null;
        }
        boolean expected = switch (columnKinds[column]) {
            case LONG, DOUBLE -> valueBlock instanceof LongArrayBlock;
            case INT -> valueBlock instanceof IntArrayBlock;
            case PACKED_VARCHAR -> valueBlock instanceof VariableWidthBlock;
            case VARCHAR, OTHER -> false;
        };
        return expected ? valueBlock : null;
    }

    private void writeFusedRecord(byte[] slab, int recordOffset, int packedBase, int chunkIndex, int chunkOffset, @Nullable LongArrayBlock keys, int valuePosition)
    {
        writeEntryPointer(slab, recordOffset + variableWidthPointerOffset, packedBase, chunkIndex, chunkOffset);
        if (keys != null) {
            LONG_HANDLE.set(slab, recordOffset + bigintKeyOffset, keys.getLong(valuePosition));
        }
    }

    /**
     * Writes one non-null overflow value of the entry at {@code entryOffset}, and returns where the entry's
     * variable-width bytes continue.
     */
    private int writeFusedValue(int column, ValueBlock block, int valuePosition, byte[] chunk, int entryOffset, int variableOffset)
    {
        int valueOffset = entryOffset + valueOffsets[column];
        switch (columnKinds[column]) {
            case LONG, DOUBLE -> LONG_HANDLE.set(chunk, valueOffset, ((LongArrayBlock) block).getLong(valuePosition));
            case INT -> INT_HANDLE.set(chunk, valueOffset, ((IntArrayBlock) block).getInt(valuePosition));
            case PACKED_VARCHAR -> {
                VariableWidthBlock varchar = (VariableWidthBlock) block;
                Slice rawSlice = varchar.getRawSlice();
                return copyPackedVarchar(varchar, rawSlice.byteArray(), rawSlice.byteArrayOffset(), valuePosition, chunk, valueOffset, variableOffset);
            }
            case VARCHAR, OTHER -> throw new IllegalStateException("fused overflow write of " + columnTypes[column]);
        }
        return variableOffset;
    }

    /**
     * Writes the length of a non-null packed varchar at {@code lengthOffset} and its bytes at {@code variableOffset},
     * and returns the offset just past them.
     */
    private static int copyPackedVarchar(VariableWidthBlock block, byte[] rawBytes, int rawBaseOffset, int valuePosition, byte[] chunk, int lengthOffset, int variableOffset)
    {
        int length = block.getSliceLength(valuePosition);
        INT_HANDLE.set(chunk, lengthOffset, length);
        if (length > 0) {
            System.arraycopy(rawBytes, rawBaseOffset + block.getRawSliceOffset(valuePosition), chunk, variableOffset, length);
        }
        return variableOffset + length;
    }

    /**
     * Writes overflow payload column {@code column} of positions {@code [fromPosition, toPosition)}
     * into their entries inside a single {@link JoinVariableWidthData} chunk.
     */
    private void writeEntryColumn(int column, Block block, int fromPosition, int toPosition, byte[] chunk, int[] entryOffsets, int[] variableOffsets, boolean updateVariableOffsets)
    {
        int nullOffset = nullOffsets[column];
        byte nullBit = nullBits[column];
        int valueOffset = valueOffsets[column];
        boolean mayHaveNull = block.mayHaveNull();
        switch (columnKinds[column]) {
            case LONG, DOUBLE -> {
                if (block instanceof LongArrayBlock longArrayBlock) {
                    if (!mayHaveNull) {
                        for (int position = fromPosition, i = 0; position < toPosition; position++, i++) {
                            LONG_HANDLE.set(chunk, entryOffsets[i] + valueOffset, longArrayBlock.getLong(position));
                        }
                        return;
                    }
                    for (int position = fromPosition, i = 0; position < toPosition; position++, i++) {
                        int entryOffset = entryOffsets[i];
                        if (longArrayBlock.isNull(position)) {
                            chunk[entryOffset + nullOffset] |= nullBit;
                        }
                        else {
                            LONG_HANDLE.set(chunk, entryOffset + valueOffset, longArrayBlock.getLong(position));
                        }
                    }
                    return;
                }
                if (!mayHaveNull && block instanceof DictionaryBlock dictionary && dictionary.getDictionary() instanceof LongArrayBlock longArrayBlock) {
                    int[] ids = dictionary.getRawIds();
                    int idsOffset = dictionary.getRawIdsOffset();
                    for (int position = fromPosition, i = 0; position < toPosition; position++, i++) {
                        LONG_HANDLE.set(chunk, entryOffsets[i] + valueOffset, longArrayBlock.getLong(ids[idsOffset + position]));
                    }
                    return;
                }
                boolean isDouble = columnKinds[column] == ColumnKind.DOUBLE;
                for (int position = fromPosition, i = 0; position < toPosition; position++, i++) {
                    int entryOffset = entryOffsets[i];
                    if (mayHaveNull && block.isNull(position)) {
                        chunk[entryOffset + nullOffset] |= nullBit;
                    }
                    else if (isDouble) {
                        DOUBLE_HANDLE.set(chunk, entryOffset + valueOffset, DOUBLE.getDouble(block, position));
                    }
                    else {
                        LONG_HANDLE.set(chunk, entryOffset + valueOffset, bigintValue(block, position));
                    }
                }
            }
            case INT -> {
                if (!mayHaveNull && block instanceof DictionaryBlock dictionary && dictionary.getDictionary() instanceof IntArrayBlock dictionaryValues) {
                    int[] ids = dictionary.getRawIds();
                    int idsOffset = dictionary.getRawIdsOffset();
                    for (int position = fromPosition, i = 0; position < toPosition; position++, i++) {
                        INT_HANDLE.set(chunk, entryOffsets[i] + valueOffset, dictionaryValues.getInt(ids[idsOffset + position]));
                    }
                    return;
                }
                IntArrayBlock intArrayBlock = block instanceof IntArrayBlock direct ? direct : null;
                Type type = columnTypes[column];
                for (int position = fromPosition, i = 0; position < toPosition; position++, i++) {
                    int entryOffset = entryOffsets[i];
                    if (mayHaveNull && block.isNull(position)) {
                        chunk[entryOffset + nullOffset] |= nullBit;
                    }
                    else {
                        int value = intArrayBlock != null ? intArrayBlock.getInt(position) : (int) type.getLong(block, position);
                        INT_HANDLE.set(chunk, entryOffset + valueOffset, value);
                    }
                }
            }
            case PACKED_VARCHAR -> {
                VariableWidthBlock valueBlock = (VariableWidthBlock) block.getUnderlyingValueBlock();
                boolean direct = block == valueBlock;
                Slice rawSlice = valueBlock.getRawSlice();
                byte[] rawBytes = rawSlice.byteArray();
                int rawBaseOffset = rawSlice.byteArrayOffset();
                if (!mayHaveNull && direct) {
                    for (int position = fromPosition, i = 0; position < toPosition; position++, i++) {
                        int variableEnd = copyPackedVarchar(valueBlock, rawBytes, rawBaseOffset, position, chunk, entryOffsets[i] + valueOffset, variableOffsets[i]);
                        if (updateVariableOffsets) {
                            variableOffsets[i] = variableEnd;
                        }
                    }
                    return;
                }
                if (!mayHaveNull && block instanceof DictionaryBlock dictionary) {
                    int[] ids = dictionary.getRawIds();
                    int idsOffset = dictionary.getRawIdsOffset();
                    for (int position = fromPosition, i = 0; position < toPosition; position++, i++) {
                        int variableEnd = copyPackedVarchar(valueBlock, rawBytes, rawBaseOffset, ids[idsOffset + position], chunk, entryOffsets[i] + valueOffset, variableOffsets[i]);
                        if (updateVariableOffsets) {
                            variableOffsets[i] = variableEnd;
                        }
                    }
                    return;
                }
                for (int position = fromPosition, i = 0; position < toPosition; position++, i++) {
                    int entryOffset = entryOffsets[i];
                    if (mayHaveNull && block.isNull(position)) {
                        chunk[entryOffset + nullOffset] |= nullBit;
                        continue;
                    }
                    int valuePosition = direct ? position : block.getUnderlyingValuePosition(position);
                    int length = valueBlock.getSliceLength(valuePosition);
                    INT_HANDLE.set(chunk, entryOffset + valueOffset, length);
                    if (length > 0) {
                        int rawOffset = valueBlock.getRawSliceOffset(valuePosition);
                        int variableOffset = variableOffsets[i];
                        System.arraycopy(rawBytes, rawBaseOffset + rawOffset, chunk, variableOffset, length);
                        if (updateVariableOffsets) {
                            variableOffsets[i] = variableOffset + length;
                        }
                    }
                }
            }
            case VARCHAR, OTHER -> throw new IllegalStateException("overflow write of " + columnTypes[column]);
        }
    }

    /**
     * Adds to {@code sizes} the bytes each value longer than {@code inlineLength} takes in variable-width data.
     */
    private static void addVariableWidthSizes(Block block, int positionCount, int inlineLength, int[] sizes)
    {
        VariableWidthBlock valueBlock = (VariableWidthBlock) block.getUnderlyingValueBlock();
        boolean direct = block == valueBlock;
        boolean mayHaveNull = block.mayHaveNull();
        if (direct && !mayHaveNull && inlineLength == 0) {
            for (int position = 0; position < positionCount; position++) {
                sizes[position] += valueBlock.getSliceLength(position);
            }
            return;
        }
        if (!mayHaveNull && inlineLength == 0 && block instanceof DictionaryBlock dictionary) {
            int[] ids = dictionary.getRawIds();
            int idsOffset = dictionary.getRawIdsOffset();
            for (int position = 0; position < positionCount; position++) {
                sizes[position] += valueBlock.getSliceLength(ids[idsOffset + position]);
            }
            return;
        }
        for (int position = 0; position < positionCount; position++) {
            if (mayHaveNull && block.isNull(position)) {
                continue;
            }
            int length = valueBlock.getSliceLength(direct ? position : block.getUnderlyingValuePosition(position));
            if (length > inlineLength) {
                sizes[position] += length;
            }
        }
    }

    /**
     * Writes column {@code column} of positions {@code [fromPosition, toPosition)} into consecutive records of one
     * slab, the first at {@code firstRecordOffset}.
     */
    private void writeColumn(
            int column,
            Block block,
            int fromPosition,
            int toPosition,
            byte[] slab,
            int firstRecordOffset,
            int recordSize,
            JoinVariableWidthData variableData,
            @Nullable byte[] singleVariableChunk,
            @Nullable int[] variableOffsets,
            int variableOffsetBase)
    {
        int nullOffset = nullOffsets[column];
        byte nullBit = nullBits[column];
        int valueOffset = valueOffsets[column];
        boolean mayHaveNull = block.mayHaveNull();
        int recordOffset = firstRecordOffset;
        switch (columnKinds[column]) {
            case LONG, DOUBLE -> {
                if (block instanceof LongArrayBlock longArrayBlock) {
                    if (!mayHaveNull) {
                        for (int position = fromPosition; position < toPosition; position++, recordOffset += recordSize) {
                            LONG_HANDLE.set(slab, recordOffset + valueOffset, longArrayBlock.getLong(position));
                        }
                        return;
                    }
                    for (int position = fromPosition; position < toPosition; position++, recordOffset += recordSize) {
                        if (longArrayBlock.isNull(position)) {
                            slab[recordOffset + nullOffset] |= nullBit;
                        }
                        else {
                            LONG_HANDLE.set(slab, recordOffset + valueOffset, longArrayBlock.getLong(position));
                        }
                    }
                    return;
                }
                if (!mayHaveNull && block instanceof DictionaryBlock dictionary && dictionary.getDictionary() instanceof LongArrayBlock longArrayBlock) {
                    int[] ids = dictionary.getRawIds();
                    int idsOffset = dictionary.getRawIdsOffset();
                    for (int position = fromPosition; position < toPosition; position++, recordOffset += recordSize) {
                        LONG_HANDLE.set(slab, recordOffset + valueOffset, longArrayBlock.getLong(ids[idsOffset + position]));
                    }
                    return;
                }
                boolean isDouble = columnKinds[column] == ColumnKind.DOUBLE;
                for (int position = fromPosition; position < toPosition; position++, recordOffset += recordSize) {
                    if (mayHaveNull && block.isNull(position)) {
                        slab[recordOffset + nullOffset] |= nullBit;
                    }
                    else if (isDouble) {
                        DOUBLE_HANDLE.set(slab, recordOffset + valueOffset, DOUBLE.getDouble(block, position));
                    }
                    else {
                        LONG_HANDLE.set(slab, recordOffset + valueOffset, bigintValue(block, position));
                    }
                }
            }
            case INT -> {
                if (block instanceof IntArrayBlock intArrayBlock) {
                    for (int position = fromPosition; position < toPosition; position++, recordOffset += recordSize) {
                        if (mayHaveNull && intArrayBlock.isNull(position)) {
                            slab[recordOffset + nullOffset] |= nullBit;
                        }
                        else {
                            INT_HANDLE.set(slab, recordOffset + valueOffset, intArrayBlock.getInt(position));
                        }
                    }
                    return;
                }
                if (!mayHaveNull && block instanceof DictionaryBlock dictionary && dictionary.getDictionary() instanceof IntArrayBlock intArrayBlock) {
                    int[] ids = dictionary.getRawIds();
                    int idsOffset = dictionary.getRawIdsOffset();
                    for (int position = fromPosition; position < toPosition; position++, recordOffset += recordSize) {
                        INT_HANDLE.set(slab, recordOffset + valueOffset, intArrayBlock.getInt(ids[idsOffset + position]));
                    }
                    return;
                }
                Type type = columnTypes[column];
                for (int position = fromPosition; position < toPosition; position++, recordOffset += recordSize) {
                    if (mayHaveNull && block.isNull(position)) {
                        slab[recordOffset + nullOffset] |= nullBit;
                    }
                    else {
                        INT_HANDLE.set(slab, recordOffset + valueOffset, (int) type.getLong(block, position));
                    }
                }
            }
            case VARCHAR, PACKED_VARCHAR -> {
                boolean flat = columnKinds[column] == ColumnKind.VARCHAR;
                VariableWidthBlock valueBlock = (VariableWidthBlock) block.getUnderlyingValueBlock();
                boolean direct = block == valueBlock;
                Slice rawSlice = valueBlock.getRawSlice();
                byte[] rawBytes = rawSlice.byteArray();
                int rawBaseOffset = rawSlice.byteArrayOffset();
                for (int position = fromPosition; position < toPosition; position++, recordOffset += recordSize) {
                    if (mayHaveNull && block.isNull(position)) {
                        slab[recordOffset + nullOffset] |= nullBit;
                        continue;
                    }
                    int valuePosition = direct ? position : block.getUnderlyingValuePosition(position);
                    int rawOffset = valueBlock.getRawSliceOffset(valuePosition);
                    int length = valueBlock.getSliceLength(valuePosition);
                    if (flat && length <= MAX_SHORT_FLAT_LENGTH) {
                        slab[recordOffset + valueOffset] = (byte) (length | 0x80);
                        if (length > 0) {
                            System.arraycopy(rawBytes, rawBaseOffset + rawOffset, slab, recordOffset + valueOffset + 1, length);
                        }
                        continue;
                    }
                    if (flat) {
                        INT_BE_HANDLE.set(slab, recordOffset + valueOffset, length);
                    }
                    else {
                        INT_HANDLE.set(slab, recordOffset + valueOffset, length);
                    }
                    if (length > 0) {
                        byte[] variableChunk = singleVariableChunk != null ? singleVariableChunk : variableChunk(slab, recordOffset, variableData);
                        int varIndex = position - variableOffsetBase;
                        int varOffset = variableOffsets[varIndex];
                        System.arraycopy(rawBytes, rawBaseOffset + rawOffset, variableChunk, varOffset, length);
                        variableOffsets[varIndex] = varOffset + length;
                    }
                }
            }
            case OTHER -> throw new IllegalStateException("columnar write of " + columnTypes[column]);
        }
    }

    /**
     * Appends {@code outputChannels} in order for one build row (high-bit partition tags ignored).
     */
    public void appendOutputRow(FixedSizeRecords records, long row, BlockBuilder[] targets, @Nullable JoinVariableWidthData variableData)
    {
        checkArgument(targets.length == outputColumns.length, "expected %s output targets, got %s", outputColumns.length, targets.length);
        if (outputColumns.length == 0) {
            return;
        }
        int localRow = (int) row;
        byte[] slab = records.slab(localRow);
        int recordOffset = records.offset(localRow);
        if (overflow) {
            if (packed) {
                appendPackedOverflowOutputRow(slab, recordOffset, targets, requireNonNull(variableData, "variableData is null"));
                return;
            }
            CodecProjection projection = prepareOutputCodecProjection(targets);
            readOverflowFallbackRow(slab, recordOffset, projection, requireNonNull(variableData, "variableData is null"));
            return;
        }
        if (packed) {
            for (int outIdx = 0; outIdx < outputColumns.length; outIdx++) {
                appendValue(outputColumns[outIdx], slab, recordOffset, targets[outIdx], variableData);
            }
            return;
        }
        CodecProjection projection = prepareFlatCodecProjection(storedColumnCount, outputTargetsByColumn, targets);
        readInlineFallbackRow(rowCodec, variableWidth, slab, recordOffset, projection, variableData);
    }

    /**
     * Per-driver reusable tile buffers for resolved record and overflow pointers across partitions, and for staged
     * VARCHAR values.
     */
    public static final class GatherScratch
    {
        private static final int INSTANCE_SIZE = instanceSize(GatherScratch.class);

        final byte[][] recordSlabs;
        final int[] recordOffsets;
        final byte[][] entryChunks;
        final int[] entryOffsets;
        final int[] variableOffsets;

        // one VARCHAR column of a tile, its values back to back
        final int[] stagedOffsets;
        final long[] stagedValidity;
        // allocated for the first staged tile
        @Nullable
        private byte[] stagedBytes;

        public GatherScratch()
        {
            recordSlabs = new byte[TILE_ROWS][];
            recordOffsets = new int[TILE_ROWS];
            entryChunks = new byte[TILE_ROWS][];
            entryOffsets = new int[TILE_ROWS];
            variableOffsets = new int[TILE_ROWS];
            stagedOffsets = new int[TILE_ROWS + 1];
            stagedValidity = new long[wordsForBits(TILE_ROWS)];
        }

        /**
         * The most a scratch holds, which includes the staged bytes even before they are allocated.
         */
        public static long retainedSizeInBytes()
        {
            return INSTANCE_SIZE
                    + 2L * sizeOfObjectArray(TILE_ROWS)
                    + 3L * sizeOfIntArray(TILE_ROWS)
                    + sizeOfIntArray(TILE_ROWS + 1)
                    + sizeOfLongArray(wordsForBits(TILE_ROWS))
                    + sizeOfByteArray(MAX_STAGED_BYTES);
        }

        byte[] stagedBytes()
        {
            if (stagedBytes == null) {
                stagedBytes = new byte[MAX_STAGED_BYTES];
            }
            return stagedBytes;
        }

        void clearReferences(int count, boolean clearEntries)
        {
            Arrays.fill(recordSlabs, 0, count, null);
            if (clearEntries) {
                Arrays.fill(entryChunks, 0, count, null);
            }
        }

        void clearEntryReferences(int count)
        {
            Arrays.fill(entryChunks, 0, count, null);
        }
    }

    /**
     * Appends {@code outputChannels} in order for {@code rows[offset .. offset + count)}, resolving
     * tiles of packed rows in {@code scratch}.
     */
    public void appendOutput(
            FixedSizeRecords records,
            long[] rows,
            int offset,
            int count,
            BlockBuilder[] targets,
            @Nullable JoinVariableWidthData variableData,
            GatherScratch scratch)
    {
        checkArgument(targets.length == outputColumns.length, "expected %s output targets, got %s", outputColumns.length, targets.length);
        checkFromIndexSize(offset, count, rows.length);
        if (count == 0 || outputColumns.length == 0) {
            return;
        }
        if (!packed) {
            if (overflow) {
                JoinVariableWidthData varData = requireNonNull(variableData, "variableData is null");
                CodecProjection projection = prepareOutputCodecProjection(targets);
                int end = offset + count;
                for (int i = offset; i < end; i++) {
                    int row = (int) rows[i];
                    readOverflowFallbackRow(records.slab(row), records.offset(row), projection, varData);
                }
                return;
            }
            CodecProjection projection = prepareFlatCodecProjection(storedColumnCount, outputTargetsByColumn, targets);
            int end = offset + count;
            for (int i = offset; i < end; i++) {
                int row = (int) rows[i];
                readInlineFallbackRow(rowCodec, variableWidth, records.slab(row), records.offset(row), projection, variableData);
            }
            return;
        }
        if (count < MIN_TILED_OVERFLOW_ROWS) {
            int end = offset + count;
            if (overflow) {
                JoinVariableWidthData varData = requireNonNull(variableData, "variableData is null");
                for (int i = offset; i < end; i++) {
                    int row = (int) rows[i];
                    appendPackedOverflowOutputRow(records.slab(row), records.offset(row), targets, varData);
                }
                return;
            }
            for (int i = offset; i < end; i++) {
                int row = (int) rows[i];
                byte[] slab = records.slab(row);
                int recordOffset = records.offset(row);
                for (int outIdx = 0; outIdx < outputColumns.length; outIdx++) {
                    appendValue(outputColumns[outIdx], slab, recordOffset, targets[outIdx], variableData);
                }
            }
            return;
        }
        boolean resolveVariable = overflow || outputHasVariableWidth;
        JoinVariableWidthData varData = resolveVariable ? requireNonNull(variableData, "variableData is null") : null;
        try {
            for (int tileStart = 0; tileStart < count; tileStart += TILE_ROWS) {
                int tileCount = min(count - tileStart, TILE_ROWS);
                resolveSingleTableTile(records, varData, rows, offset + tileStart, tileCount, resolveVariable, scratch);
                appendResolvedOutputTile(scratch, tileCount, targets);
            }
        }
        finally {
            scratch.clearReferences(min(count, TILE_ROWS), resolveVariable);
        }
    }

    /**
     * Appends {@code outputChannels} across multiple partitions that share this packed record layout,
     * resolving each tile of rows once into {@code scratch} before running column-major loops.
     * {@link UnchainedJoinTable#NO_ROW} entries append nulls.
     */
    public void appendOutput(
            UnchainedJoinTable[] tables,
            int partitionShift,
            long[] rows,
            int offset,
            int count,
            BlockBuilder[] targets,
            GatherScratch scratch)
    {
        appendOutput(tables, partitionShift, rows, null, offset, count, targets, scratch);
    }

    /**
     * Appends {@code outputChannels} across multiple partitions that share this packed record layout,
     * consuming optional captured 4-byte packed {@code pointers} ({@link UnchainedJoinTable#NO_POINTER}
     * falls back to reading the record slab) so overflow-only output avoids re-reading build slabs.
     */
    public void appendOutput(
            UnchainedJoinTable[] tables,
            int partitionShift,
            long[] rows,
            @Nullable int[] pointers,
            int offset,
            int count,
            BlockBuilder[] targets,
            GatherScratch scratch)
    {
        checkState(packed, "cross-partition gather requires a packed format");
        checkArgument(targets.length == outputColumns.length, "expected %s output targets, got %s", outputColumns.length, targets.length);
        checkFromIndexSize(offset, count, rows.length);
        if (pointers != null) {
            checkFromIndexSize(offset, count, pointers.length);
        }
        if (count == 0 || outputColumns.length == 0) {
            return;
        }
        int maxTile = min(count, TILE_ROWS);
        if (!outputNeedsRecordSlab) {
            try {
                for (int tileStart = 0; tileStart < count; tileStart += TILE_ROWS) {
                    int tileCount = min(count - tileStart, TILE_ROWS);
                    resolveCrossPartitionOverflowTile(tables, partitionShift, rows, pointers, offset + tileStart, tileCount, scratch);
                    appendResolvedOverflowColumns(scratch, tileCount, targets);
                }
            }
            finally {
                scratch.clearEntryReferences(maxTile);
            }
            return;
        }
        boolean resolveVariable = overflow || outputHasVariableWidth;
        try {
            for (int tileStart = 0; tileStart < count; tileStart += TILE_ROWS) {
                int tileCount = min(count - tileStart, TILE_ROWS);
                resolveCrossPartitionTile(tables, partitionShift, rows, offset + tileStart, tileCount, resolveVariable, scratch);
                appendResolvedOutputTile(scratch, tileCount, targets);
            }
        }
        finally {
            scratch.clearReferences(maxTile, resolveVariable);
        }
    }

    /**
     * Appends {@code filterChannels} in order for one build row (high-bit partition tags ignored),
     * reading only Region 0/1 inline columns without touching Region 2 overflow entries.
     */
    public void appendFilterRow(FixedSizeRecords records, long row, BlockBuilder[] targets, @Nullable JoinVariableWidthData variableData)
    {
        checkArgument(targets.length == filterColumns.length, "expected %s filter targets, got %s", filterColumns.length, targets.length);
        if (filterColumns.length == 0) {
            return;
        }
        int localRow = (int) row;
        byte[] slab = records.slab(localRow);
        int recordOffset = records.offset(localRow);
        if (packed) {
            for (int filterIdx = 0; filterIdx < filterColumns.length; filterIdx++) {
                appendValue(filterColumns[filterIdx], slab, recordOffset, targets[filterIdx], variableData);
            }
            return;
        }
        FlatRowCodec codec = overflow ? inlineCodec : rowCodec;
        int codecColumns = overflow ? inlineColumnCount : storedColumnCount;
        CodecProjection projection = prepareFlatCodecProjection(codecColumns, filterTargetsByColumn, targets);
        readInlineFallbackRow(codec, codec.isAnyVariableWidth(), slab, recordOffset, projection, variableData);
    }

    /**
     * Appends {@code filterChannels} in order for {@code rows[offset .. offset + count)}, reading
     * only Region 0/1 inline columns without dereferencing Region 2 overflow entries, and resolving
     * tiles of packed rows in {@code scratch}.
     */
    public void appendFilter(
            FixedSizeRecords records,
            long[] rows,
            int offset,
            int count,
            BlockBuilder[] targets,
            @Nullable JoinVariableWidthData variableData,
            GatherScratch scratch)
    {
        checkArgument(targets.length == filterColumns.length, "expected %s filter targets, got %s", filterColumns.length, targets.length);
        checkFromIndexSize(offset, count, rows.length);
        if (count == 0 || filterColumns.length == 0) {
            return;
        }
        if (packed) {
            if (count < MIN_TILED_OVERFLOW_ROWS) {
                int end = offset + count;
                for (int i = offset; i < end; i++) {
                    int row = (int) rows[i];
                    byte[] slab = records.slab(row);
                    int recordOffset = records.offset(row);
                    for (int filterIdx = 0; filterIdx < filterColumns.length; filterIdx++) {
                        appendValue(filterColumns[filterIdx], slab, recordOffset, targets[filterIdx], variableData);
                    }
                }
                return;
            }
            JoinVariableWidthData varData = filterHasVariableWidth ? requireNonNull(variableData, "variableData is null") : null;
            try {
                for (int tileStart = 0; tileStart < count; tileStart += TILE_ROWS) {
                    int tileCount = min(count - tileStart, TILE_ROWS);
                    resolveSingleTableTile(records, varData, rows, offset + tileStart, tileCount, filterHasVariableWidth, scratch);
                    appendResolvedInlineColumns(inlineColumnCount, filterTargetsByColumn, filterHasVariableWidth, scratch, tileCount, targets);
                }
            }
            finally {
                scratch.clearReferences(min(count, TILE_ROWS), filterHasVariableWidth);
            }
            return;
        }
        FlatRowCodec codec = overflow ? inlineCodec : rowCodec;
        int codecColumns = overflow ? inlineColumnCount : storedColumnCount;
        boolean needsVar = codec.isAnyVariableWidth();
        CodecProjection projection = prepareFlatCodecProjection(codecColumns, filterTargetsByColumn, targets);
        int end = offset + count;
        for (int i = offset; i < end; i++) {
            int row = (int) rows[i];
            readInlineFallbackRow(codec, needsVar, records.slab(row), records.offset(row), projection, variableData);
        }
    }

    /**
     * Appends {@code filterChannels} across multiple partitions that share this packed record layout,
     * reading only Region 0/1 inline columns (without touching variable-width data unless a filter
     * column is variable-width).
     */
    public void appendFilter(
            UnchainedJoinTable[] tables,
            int partitionShift,
            long[] rows,
            int offset,
            int count,
            BlockBuilder[] targets,
            GatherScratch scratch)
    {
        checkState(packed, "cross-partition gather requires a packed format");
        checkArgument(targets.length == filterColumns.length, "expected %s filter targets, got %s", filterColumns.length, targets.length);
        checkFromIndexSize(offset, count, rows.length);
        if (count == 0 || filterColumns.length == 0) {
            return;
        }
        int maxTile = min(count, TILE_ROWS);
        try {
            for (int tileStart = 0; tileStart < count; tileStart += TILE_ROWS) {
                int tileCount = min(count - tileStart, TILE_ROWS);
                resolveCrossPartitionTile(tables, partitionShift, rows, offset + tileStart, tileCount, filterHasVariableWidth, scratch);
                appendResolvedInlineColumns(inlineColumnCount, filterTargetsByColumn, filterHasVariableWidth, scratch, tileCount, targets);
            }
        }
        finally {
            scratch.clearReferences(maxTile, filterHasVariableWidth);
        }
    }

    private void resolveSingleTableTile(
            FixedSizeRecords records,
            @Nullable JoinVariableWidthData variableData,
            long[] rows,
            int rowBase,
            int tileCount,
            boolean resolveVariable,
            GatherScratch scratch)
    {
        byte[][] slabs = records.slabs();
        int shift = records.shift();
        int mask = records.mask();
        int recordSize = records.recordSize();
        byte[][] recordSlabs = scratch.recordSlabs;
        int[] recordOffsets = scratch.recordOffsets;
        if (!resolveVariable) {
            for (int i = 0; i < tileCount; i++) {
                int row = (int) rows[rowBase + i];
                recordSlabs[i] = slabs[row >>> shift];
                recordOffsets[i] = (row & mask) * recordSize;
            }
            return;
        }
        byte[][] entryChunks = scratch.entryChunks;
        int[] entryOffsets = scratch.entryOffsets;
        int[] variableOffsets = scratch.variableOffsets;
        int pointerOff = variableWidthPointerOffset;
        int varBase = keyVariableBase;
        if (widePointer) {
            for (int i = 0; i < tileCount; i++) {
                int row = (int) rows[rowBase + i];
                byte[] slab = slabs[row >>> shift];
                int recordOffset = (row & mask) * recordSize;
                recordSlabs[i] = slab;
                recordOffsets[i] = recordOffset;
                int pOff = recordOffset + pointerOff;
                entryChunks[i] = variableData.chunk(getChunkIndex(slab, pOff));
                int entryOffset = getChunkOffset(slab, pOff);
                entryOffsets[i] = entryOffset;
                variableOffsets[i] = entryOffset + varBase;
            }
            return;
        }
        for (int i = 0; i < tileCount; i++) {
            int row = (int) rows[rowBase + i];
            byte[] slab = slabs[row >>> shift];
            int recordOffset = (row & mask) * recordSize;
            recordSlabs[i] = slab;
            recordOffsets[i] = recordOffset;
            int pointer = (int) INT_HANDLE.get(slab, recordOffset + pointerOff);
            entryChunks[i] = variableData.chunk(packedChunkIndex(pointer));
            int entryOffset = packedOffset(pointer);
            entryOffsets[i] = entryOffset;
            variableOffsets[i] = entryOffset + varBase;
        }
    }

    private void resolveCrossPartitionOverflowTile(
            UnchainedJoinTable[] tables,
            int partitionShift,
            long[] rows,
            @Nullable int[] pointers,
            int rowBase,
            int tileCount,
            GatherScratch scratch)
    {
        byte[][] entryChunks = scratch.entryChunks;
        int[] entryOffsets = scratch.entryOffsets;
        int[] variableOffsets = scratch.variableOffsets;
        int pointerOff = variableWidthPointerOffset;
        int varBase = keyVariableBase;
        if (widePointer) {
            for (int i = 0; i < tileCount; i++) {
                long row = rows[rowBase + i];
                if (row == NO_ROW) {
                    entryChunks[i] = null;
                    continue;
                }
                UnchainedJoinTable table = tables[(int) (row >>> partitionShift)];
                FixedSizeRecords records = table.records();
                int localRow = (int) row;
                byte[] slab = records.slab(localRow);
                int pOff = records.offset(localRow) + pointerOff;
                entryChunks[i] = table.variableData().chunk(getChunkIndex(slab, pOff));
                int entryOffset = getChunkOffset(slab, pOff);
                entryOffsets[i] = entryOffset;
                variableOffsets[i] = entryOffset + varBase;
            }
            return;
        }
        if (pointers != null) {
            for (int i = 0; i < tileCount; i++) {
                long row = rows[rowBase + i];
                if (row == NO_ROW) {
                    entryChunks[i] = null;
                    continue;
                }
                UnchainedJoinTable table = tables[(int) (row >>> partitionShift)];
                int pointer = pointers[rowBase + i];
                // Valid packed pointers can be negative (chunk >= 4,096); NO_POINTER (-1) cannot collide
                // because normal offsets are < MAX_CHUNK_SIZE (2^19 - 64) and jumbo chunks start at offset 0.
                if (pointer == NO_POINTER) {
                    FixedSizeRecords records = table.records();
                    int localRow = (int) row;
                    pointer = (int) INT_HANDLE.get(records.slab(localRow), records.offset(localRow) + pointerOff);
                }
                entryChunks[i] = table.variableData().chunk(packedChunkIndex(pointer));
                int entryOffset = packedOffset(pointer);
                entryOffsets[i] = entryOffset;
                variableOffsets[i] = entryOffset + varBase;
            }
            return;
        }
        // Without captured pointers, load only the 4-byte packed pointers in a tight first pass
        // (no object-array stores or G1 barriers) before resolving variable-width chunks.
        for (int i = 0; i < tileCount; i++) {
            long row = rows[rowBase + i];
            if (row == NO_ROW) {
                continue;
            }
            FixedSizeRecords records = tables[(int) (row >>> partitionShift)].records();
            int localRow = (int) row;
            entryOffsets[i] = (int) INT_HANDLE.get(records.slab(localRow), records.offset(localRow) + pointerOff);
        }
        for (int i = 0; i < tileCount; i++) {
            long row = rows[rowBase + i];
            if (row == NO_ROW) {
                entryChunks[i] = null;
                continue;
            }
            int pointer = entryOffsets[i];
            entryChunks[i] = tables[(int) (row >>> partitionShift)].variableData().chunk(packedChunkIndex(pointer));
            int entryOffset = packedOffset(pointer);
            entryOffsets[i] = entryOffset;
            variableOffsets[i] = entryOffset + varBase;
        }
    }

    private void resolveCrossPartitionTile(
            UnchainedJoinTable[] tables,
            int partitionShift,
            long[] rows,
            int rowBase,
            int tileCount,
            boolean resolveVariable,
            GatherScratch scratch)
    {
        byte[][] recordSlabs = scratch.recordSlabs;
        int[] recordOffsets = scratch.recordOffsets;
        if (!resolveVariable) {
            for (int i = 0; i < tileCount; i++) {
                long row = rows[rowBase + i];
                if (row == NO_ROW) {
                    recordSlabs[i] = null;
                    continue;
                }
                FixedSizeRecords records = tables[(int) (row >>> partitionShift)].records();
                int localRow = (int) row;
                recordSlabs[i] = records.slab(localRow);
                recordOffsets[i] = records.offset(localRow);
            }
            return;
        }
        byte[][] entryChunks = scratch.entryChunks;
        int[] entryOffsets = scratch.entryOffsets;
        int[] variableOffsets = scratch.variableOffsets;
        int pointerOff = variableWidthPointerOffset;
        int varBase = keyVariableBase;
        if (widePointer) {
            for (int i = 0; i < tileCount; i++) {
                long row = rows[rowBase + i];
                if (row == NO_ROW) {
                    recordSlabs[i] = null;
                    entryChunks[i] = null;
                    continue;
                }
                UnchainedJoinTable table = tables[(int) (row >>> partitionShift)];
                FixedSizeRecords records = table.records();
                int localRow = (int) row;
                byte[] slab = records.slab(localRow);
                int recordOffset = records.offset(localRow);
                recordSlabs[i] = slab;
                recordOffsets[i] = recordOffset;
                int pOff = recordOffset + pointerOff;
                entryChunks[i] = table.variableData().chunk(getChunkIndex(slab, pOff));
                int entryOffset = getChunkOffset(slab, pOff);
                entryOffsets[i] = entryOffset;
                variableOffsets[i] = entryOffset + varBase;
            }
            return;
        }
        for (int i = 0; i < tileCount; i++) {
            long row = rows[rowBase + i];
            if (row == NO_ROW) {
                recordSlabs[i] = null;
                entryChunks[i] = null;
                continue;
            }
            UnchainedJoinTable table = tables[(int) (row >>> partitionShift)];
            FixedSizeRecords records = table.records();
            int localRow = (int) row;
            byte[] slab = records.slab(localRow);
            int recordOffset = records.offset(localRow);
            recordSlabs[i] = slab;
            recordOffsets[i] = recordOffset;
            int pointer = (int) INT_HANDLE.get(slab, recordOffset + pointerOff);
            entryChunks[i] = table.variableData().chunk(packedChunkIndex(pointer));
            int entryOffset = packedOffset(pointer);
            entryOffsets[i] = entryOffset;
            variableOffsets[i] = entryOffset + varBase;
        }
    }

    private void appendResolvedOutputTile(GatherScratch scratch, int tileCount, BlockBuilder[] targets)
    {
        if (overflow) {
            appendResolvedInlineColumns(inlineColumnCount, outputTargetsByColumn, outputHasVariableWidth, scratch, tileCount, targets);
            appendResolvedOverflowColumns(scratch, tileCount, targets);
            return;
        }
        appendResolvedInlineColumns(storedColumnCount, outputTargetsByColumn, outputHasVariableWidth, scratch, tileCount, targets);
    }

    private void appendResolvedInlineColumns(
            int columnLimit,
            int[][] targetsByColumn,
            boolean advanceVariableOffsets,
            GatherScratch scratch,
            int tileCount,
            BlockBuilder[] targets)
    {
        byte[][] recordSlabs = scratch.recordSlabs;
        int[] recordOffsets = scratch.recordOffsets;
        byte[][] entryChunks = scratch.entryChunks;
        int[] variableOffsets = scratch.variableOffsets;
        for (int column = 0; column < columnLimit; column++) {
            int[] targetIndices = targetsByColumn[column];
            ColumnKind kind = columnKinds[column];
            int nullOffset = nullOffsets[column];
            byte nullBit = nullBits[column];
            int valueOffset = valueOffsets[column];
            if (targetIndices.length == 0) {
                if (!advanceVariableOffsets) {
                    continue;
                }
                if (kind == ColumnKind.VARCHAR) {
                    for (int i = 0; i < tileCount; i++) {
                        byte[] slab = recordSlabs[i];
                        if (slab != null && (slab[recordOffsets[i] + nullOffset] & nullBit) == 0) {
                            int length = (int) INT_BE_HANDLE.get(slab, recordOffsets[i] + valueOffset);
                            if (length >= 0) {
                                variableOffsets[i] += length;
                            }
                        }
                    }
                }
                else if (kind == ColumnKind.PACKED_VARCHAR) {
                    for (int i = 0; i < tileCount; i++) {
                        byte[] slab = recordSlabs[i];
                        if (slab != null && (slab[recordOffsets[i] + nullOffset] & nullBit) == 0) {
                            variableOffsets[i] += (int) INT_HANDLE.get(slab, recordOffsets[i] + valueOffset);
                        }
                    }
                }
                continue;
            }
            if (kind == ColumnKind.VARCHAR) {
                if (stageVarcharTile(nullOffset, nullBit, valueOffset, scratch, tileCount)) {
                    appendStagedTile(scratch, tileCount, targets, targetIndices);
                    continue;
                }
                VariableWidthBlockBuilder builder = (VariableWidthBlockBuilder) targets[targetIndices[0]];
                int startPosition = builder.getPositionCount();
                for (int i = 0; i < tileCount; i++) {
                    byte[] slab = recordSlabs[i];
                    int recordOffset = recordOffsets[i];
                    if (slab == null || (slab[recordOffset + nullOffset] & nullBit) != 0) {
                        builder.appendNull();
                        continue;
                    }
                    int valOff = recordOffset + valueOffset;
                    int length = (int) INT_BE_HANDLE.get(slab, valOff);
                    if (length < 0) {
                        builder.writeEntry(slab, valOff + 1, slab[valOff] & 0x7F);
                        continue;
                    }
                    builder.writeEntry(entryChunks[i], variableOffsets[i], length);
                    variableOffsets[i] += length;
                }
                if (targetIndices.length > 1) {
                    replicateLastEntries(targets, targetIndices, startPosition, tileCount);
                }
            }
            else {
                appendResolvedPackedColumn(kind, column, targetIndices, recordSlabs, recordOffsets, scratch, tileCount, targets);
            }
        }
    }

    private void appendResolvedOverflowColumns(GatherScratch scratch, int tileCount, BlockBuilder[] targets)
    {
        // Region 2 (output-only overflow columns) from overflow entries
        for (int column = inlineColumnCount; column < storedColumnCount; column++) {
            appendResolvedPackedColumn(columnKinds[column], column, outputTargetsByColumn[column], scratch.entryChunks, scratch.entryOffsets, scratch, tileCount, targets);
        }
    }

    private void appendResolvedPackedColumn(
            ColumnKind kind,
            int column,
            int[] targetIndices,
            byte[][] sources,
            int[] sourceOffsets,
            GatherScratch scratch,
            int tileCount,
            BlockBuilder[] targets)
    {
        int nullOffset = nullOffsets[column];
        byte nullBit = nullBits[column];
        int valueOffset = valueOffsets[column];
        switch (kind) {
            case LONG -> {
                for (int targetIndex : targetIndices) {
                    LongArrayBlockBuilder builder = (LongArrayBlockBuilder) targets[targetIndex];
                    for (int i = 0; i < tileCount; i++) {
                        byte[] src = sources[i];
                        int off = sourceOffsets[i];
                        if (src == null || (src[off + nullOffset] & nullBit) != 0) {
                            builder.appendNull();
                        }
                        else {
                            builder.writeLong((long) LONG_HANDLE.get(src, off + valueOffset));
                        }
                    }
                }
            }
            case INT -> {
                for (int targetIndex : targetIndices) {
                    IntArrayBlockBuilder builder = (IntArrayBlockBuilder) targets[targetIndex];
                    for (int i = 0; i < tileCount; i++) {
                        byte[] src = sources[i];
                        int off = sourceOffsets[i];
                        if (src == null || (src[off + nullOffset] & nullBit) != 0) {
                            builder.appendNull();
                        }
                        else {
                            builder.writeInt((int) INT_HANDLE.get(src, off + valueOffset));
                        }
                    }
                }
            }
            case DOUBLE -> {
                for (int targetIndex : targetIndices) {
                    BlockBuilder blockBuilder = targets[targetIndex];
                    for (int i = 0; i < tileCount; i++) {
                        byte[] src = sources[i];
                        int off = sourceOffsets[i];
                        if (src == null || (src[off + nullOffset] & nullBit) != 0) {
                            blockBuilder.appendNull();
                        }
                        else {
                            DOUBLE.writeDouble(blockBuilder, (double) DOUBLE_HANDLE.get(src, off + valueOffset));
                        }
                    }
                }
            }
            case PACKED_VARCHAR -> {
                if (stagePackedVarcharTile(sources, sourceOffsets, nullOffset, nullBit, valueOffset, scratch, tileCount)) {
                    appendStagedTile(scratch, tileCount, targets, targetIndices);
                    return;
                }
                byte[][] entryChunks = scratch.entryChunks;
                int[] variableOffsets = scratch.variableOffsets;
                VariableWidthBlockBuilder builder = (VariableWidthBlockBuilder) targets[targetIndices[0]];
                int startPosition = builder.getPositionCount();
                for (int i = 0; i < tileCount; i++) {
                    byte[] src = sources[i];
                    int off = sourceOffsets[i];
                    if (src == null || (src[off + nullOffset] & nullBit) != 0) {
                        builder.appendNull();
                        continue;
                    }
                    int length = (int) INT_HANDLE.get(src, off + valueOffset);
                    builder.writeEntry(entryChunks[i], variableOffsets[i], length);
                    variableOffsets[i] += length;
                }
                if (targetIndices.length > 1) {
                    replicateLastEntries(targets, targetIndices, startPosition, tileCount);
                }
            }
            case VARCHAR, OTHER -> throw new IllegalStateException("columnar gather of " + columnTypes[column]);
        }
    }

    /**
     * Copies one tile of a payload VARCHAR column into the staging arrays of {@code scratch}, and advances its
     * {@code variableOffsets} past the values. If the values are more than {@link #MAX_STAGED_BYTES}, returns false with
     * {@code variableOffsets} unchanged.
     * <p>
     * All lengths are read before any value is copied, so a cache miss on one row does not hold up the rows after it,
     * and the builder then checks its space once for the whole tile.
     */
    private static boolean stagePackedVarcharTile(
            byte[][] sources,
            int[] sourceOffsets,
            int nullOffset,
            byte nullBit,
            int valueOffset,
            GatherScratch scratch,
            int tileCount)
    {
        int[] stagedOffsets = scratch.stagedOffsets;
        long[] stagedValidity = scratch.stagedValidity;
        Arrays.fill(stagedValidity, -1L);
        long size = 0;
        for (int i = 0; i < tileCount; i++) {
            byte[] src = sources[i];
            int off = sourceOffsets[i];
            if (src == null || (src[off + nullOffset] & nullBit) != 0) {
                clear(stagedValidity, 0, i);
            }
            else {
                size += (int) INT_HANDLE.get(src, off + valueOffset);
            }
            stagedOffsets[i + 1] = (int) size;
        }
        if (size > MAX_STAGED_BYTES) {
            return false;
        }

        byte[][] entryChunks = scratch.entryChunks;
        int[] variableOffsets = scratch.variableOffsets;
        byte[] stagedBytes = scratch.stagedBytes();
        for (int i = 0; i < tileCount; i++) {
            int length = stagedOffsets[i + 1] - stagedOffsets[i];
            // an unmatched row has no chunk to copy from
            if (length > 0) {
                System.arraycopy(entryChunks[i], variableOffsets[i], stagedBytes, stagedOffsets[i], length);
                variableOffsets[i] += length;
            }
        }
        return true;
    }

    /**
     * {@link #stagePackedVarcharTile} for a flat VARCHAR column, whose short values are in the record.
     */
    private static boolean stageVarcharTile(int nullOffset, byte nullBit, int valueOffset, GatherScratch scratch, int tileCount)
    {
        byte[][] recordSlabs = scratch.recordSlabs;
        int[] recordOffsets = scratch.recordOffsets;
        int[] stagedOffsets = scratch.stagedOffsets;
        long[] stagedValidity = scratch.stagedValidity;
        Arrays.fill(stagedValidity, -1L);
        long size = 0;
        for (int i = 0; i < tileCount; i++) {
            byte[] slab = recordSlabs[i];
            int recordOffset = recordOffsets[i];
            if (slab == null || (slab[recordOffset + nullOffset] & nullBit) != 0) {
                clear(stagedValidity, 0, i);
            }
            else {
                int length = (int) INT_BE_HANDLE.get(slab, recordOffset + valueOffset);
                size += length < 0 ? slab[recordOffset + valueOffset] & 0x7F : length;
            }
            stagedOffsets[i + 1] = (int) size;
        }
        if (size > MAX_STAGED_BYTES) {
            return false;
        }

        byte[][] entryChunks = scratch.entryChunks;
        int[] variableOffsets = scratch.variableOffsets;
        byte[] stagedBytes = scratch.stagedBytes();
        for (int i = 0; i < tileCount; i++) {
            int length = stagedOffsets[i + 1] - stagedOffsets[i];
            if (length == 0) {
                continue;
            }
            byte[] slab = recordSlabs[i];
            int valOff = recordOffsets[i] + valueOffset;
            if (slab[valOff] < 0) {
                System.arraycopy(slab, valOff + 1, stagedBytes, stagedOffsets[i], length);
                continue;
            }
            System.arraycopy(entryChunks[i], variableOffsets[i], stagedBytes, stagedOffsets[i], length);
            variableOffsets[i] += length;
        }
        return true;
    }

    // The builders copy the block, so the next column can reuse the staging arrays
    private static void appendStagedTile(GatherScratch scratch, int tileCount, BlockBuilder[] targets, int[] targetIndices)
    {
        int[] stagedOffsets = scratch.stagedOffsets;
        VariableWidthBlock block = new VariableWidthBlock(
                tileCount,
                Slices.wrappedBuffer(scratch.stagedBytes(), 0, stagedOffsets[tileCount]),
                stagedOffsets,
                Optional.of(scratch.stagedValidity));
        for (int targetIndex : targetIndices) {
            targets[targetIndex].appendRange(block, 0, tileCount);
        }
    }

    private static void replicateLastEntries(BlockBuilder[] targets, int[] targetIndices, int startPosition, int count)
    {
        ValueBlock source = targets[targetIndices[0]].buildValueBlock();
        for (int t = 1; t < targetIndices.length; t++) {
            targets[targetIndices[t]].appendRange(source, startPosition, count);
        }
    }

    private static void appendNullToTargets(BlockBuilder[] targets, int[] targetIndices)
    {
        for (int targetIndex : targetIndices) {
            targets[targetIndex].appendNull();
        }
    }

    private static void writeBytesToTargets(BlockBuilder[] targets, int[] targetIndices, byte[] bytes, int offset, int length)
    {
        for (int targetIndex : targetIndices) {
            ((VariableWidthBlockBuilder) targets[targetIndex]).writeEntry(bytes, offset, length);
        }
    }

    /**
     * Appends one packed overflow row's {@code outputChannels}: inline keys/filter columns from the
     * slab, then output-only columns from the overflow entry.
     */
    private void appendPackedOverflowOutputRow(byte[] slab, int recordOffset, BlockBuilder[] targets, JoinVariableWidthData variableData)
    {
        byte[] entryChunk = variableChunk(slab, recordOffset, variableData);
        int entryOffset = variableOffset(slab, recordOffset);
        int variableOffset = entryOffset + keyVariableBase;
        for (int column = 0; column < inlineColumnCount; column++) {
            int[] targetIndices = outputTargetsByColumn[column];
            ColumnKind kind = columnKinds[column];
            if (kind == ColumnKind.VARCHAR || kind == ColumnKind.PACKED_VARCHAR) {
                if (isNull(column, slab, recordOffset)) {
                    appendNullToTargets(targets, targetIndices);
                    continue;
                }
                int valueOffset = recordOffset + valueOffsets[column];
                int length = kind == ColumnKind.VARCHAR
                        ? (int) INT_BE_HANDLE.get(slab, valueOffset)
                        : (int) INT_HANDLE.get(slab, valueOffset);
                if (kind == ColumnKind.VARCHAR && length < 0) {
                    writeBytesToTargets(targets, targetIndices, slab, valueOffset + 1, slab[valueOffset] & 0x7F);
                    continue;
                }
                writeBytesToTargets(targets, targetIndices, entryChunk, variableOffset, length);
                variableOffset += length;
                continue;
            }
            for (int targetIndex : targetIndices) {
                appendValue(column, slab, recordOffset, targets[targetIndex], variableData);
            }
        }
        for (int column = inlineColumnCount; column < storedColumnCount; column++) {
            int[] targetIndices = outputTargetsByColumn[column];
            if ((entryChunk[entryOffset + nullOffsets[column]] & nullBits[column]) != 0) {
                appendNullToTargets(targets, targetIndices);
                continue;
            }
            int valueOffset = entryOffset + valueOffsets[column];
            switch (columnKinds[column]) {
                case LONG -> {
                    long value = (long) LONG_HANDLE.get(entryChunk, valueOffset);
                    for (int targetIndex : targetIndices) {
                        ((LongArrayBlockBuilder) targets[targetIndex]).writeLong(value);
                    }
                }
                case INT -> {
                    int value = (int) INT_HANDLE.get(entryChunk, valueOffset);
                    for (int targetIndex : targetIndices) {
                        ((IntArrayBlockBuilder) targets[targetIndex]).writeInt(value);
                    }
                }
                case DOUBLE -> {
                    double value = (double) DOUBLE_HANDLE.get(entryChunk, valueOffset);
                    for (int targetIndex : targetIndices) {
                        DOUBLE.writeDouble(targets[targetIndex], value);
                    }
                }
                case PACKED_VARCHAR -> {
                    int length = (int) INT_HANDLE.get(entryChunk, valueOffset);
                    writeBytesToTargets(targets, targetIndices, entryChunk, variableOffset, length);
                    variableOffset += length;
                }
                case VARCHAR, OTHER -> throw new IllegalStateException("overflow gather of " + columnTypes[column]);
            }
        }
    }

    private record CodecSlice(BlockBuilder[] builders, int[] discardColumns, int[] repeatedColumns)
    {
        void finishRow(int columnBase, int[][] targetsByColumn, BlockBuilder[] targets)
        {
            for (int localCol : discardColumns) {
                builders[localCol].resetTo(0);
            }
            for (int localCol : repeatedColumns) {
                BlockBuilder scratch = builders[localCol];
                ValueBlock single = scratch.buildValueBlock();
                for (int targetIndex : targetsByColumn[columnBase + localCol]) {
                    targets[targetIndex].append(single, 0);
                }
                scratch.resetTo(0);
            }
        }
    }

    private record CodecProjection(
            CodecSlice inlineSlice,
            @Nullable CodecSlice overflowSlice,
            int overflowColumnBase,
            int[][] targetsByColumn,
            BlockBuilder[] targets)
    {
        BlockBuilder[] inlineBuilders()
        {
            return inlineSlice.builders();
        }

        BlockBuilder[] overflowBuilders()
        {
            return requireNonNull(overflowSlice, "overflowSlice is null").builders();
        }

        void finishRow()
        {
            inlineSlice.finishRow(0, targetsByColumn, targets);
            if (overflowSlice != null) {
                overflowSlice.finishRow(overflowColumnBase, targetsByColumn, targets);
            }
        }
    }

    private CodecSlice prepareCodecSlice(int fromCol, int toCol, int[][] targetsByColumn, BlockBuilder[] targets)
    {
        int length = toCol - fromCol;
        BlockBuilder[] builders = new BlockBuilder[length];
        int discardCount = 0;
        int repeatedCount = 0;
        for (int localCol = 0; localCol < length; localCol++) {
            int column = fromCol + localCol;
            int[] columnTargets = column < targetsByColumn.length ? targetsByColumn[column] : new int[0];
            if (columnTargets.length == 1) {
                builders[localCol] = targets[columnTargets[0]];
            }
            else {
                builders[localCol] = columnTypes[column].createBlockBuilder(null, 1);
                if (columnTargets.length == 0) {
                    discardCount++;
                }
                else {
                    repeatedCount++;
                }
            }
        }
        int[] discardColumns = new int[discardCount];
        int[] repeatedColumns = new int[repeatedCount];
        int discardIndex = 0;
        int repeatedIndex = 0;
        for (int localCol = 0; localCol < length; localCol++) {
            int column = fromCol + localCol;
            int[] columnTargets = column < targetsByColumn.length ? targetsByColumn[column] : new int[0];
            if (columnTargets.length == 0) {
                discardColumns[discardIndex++] = localCol;
            }
            else if (columnTargets.length > 1) {
                repeatedColumns[repeatedIndex++] = localCol;
            }
        }
        return new CodecSlice(builders, discardColumns, repeatedColumns);
    }

    private CodecProjection prepareFlatCodecProjection(int codecColumnCount, int[][] targetsByColumn, BlockBuilder[] targets)
    {
        return new CodecProjection(
                prepareCodecSlice(0, codecColumnCount, targetsByColumn, targets),
                null,
                codecColumnCount,
                targetsByColumn,
                targets);
    }

    private CodecProjection prepareOutputCodecProjection(BlockBuilder[] targets)
    {
        return new CodecProjection(
                prepareCodecSlice(0, inlineColumnCount, outputTargetsByColumn, targets),
                prepareCodecSlice(inlineColumnCount, storedColumnCount, outputTargetsByColumn, targets),
                inlineColumnCount,
                outputTargetsByColumn,
                targets);
    }

    private void readInlineFallbackRow(FlatRowCodec codec, boolean needsVar, byte[] slab, int recordOffset, CodecProjection projection, @Nullable JoinVariableWidthData variableData)
    {
        byte[] variableChunk = null;
        int variableOffset = 0;
        if (needsVar) {
            variableChunk = variableChunk(slab, recordOffset, requireNonNull(variableData, "variableData is null"));
            variableOffset = keyVariableOffset(slab, recordOffset);
        }
        codec.readFlat(slab, recordOffset + valuesOffset, variableChunk, variableOffset, projection.inlineBuilders());
        projection.finishRow();
    }

    private void readOverflowFallbackRow(byte[] slab, int recordOffset, CodecProjection projection, JoinVariableWidthData variableData)
    {
        byte[] entryChunk = variableChunk(slab, recordOffset, variableData);
        int entryOffset = variableOffset(slab, recordOffset);
        int inlineVariableOffset = entryOffset + keyVariableBase;
        int inlineVariableSize = (int) INT_HANDLE.get(entryChunk, entryOffset);
        inlineCodec.readFlat(slab, recordOffset + valuesOffset, entryChunk, inlineVariableOffset, projection.inlineBuilders());
        overflowCodec.readFlat(entryChunk, entryOffset + Integer.BYTES, entryChunk, inlineVariableOffset + inlineVariableSize, projection.overflowBuilders());
        projection.finishRow();
    }

    private boolean isNull(int column, byte[] slab, int recordOffset)
    {
        return (slab[recordOffset + nullOffsets[column]] & nullBits[column]) != 0;
    }

    private void appendValue(int column, byte[] slab, int recordOffset, BlockBuilder blockBuilder, @Nullable JoinVariableWidthData variableData)
    {
        int valueOffset = recordOffset + valueOffsets[column];
        switch (columnKinds[column]) {
            case LONG -> {
                if (isNull(column, slab, recordOffset)) {
                    blockBuilder.appendNull();
                }
                else {
                    ((LongArrayBlockBuilder) blockBuilder).writeLong((long) LONG_HANDLE.get(slab, valueOffset));
                }
            }
            case INT -> {
                if (isNull(column, slab, recordOffset)) {
                    blockBuilder.appendNull();
                }
                else {
                    ((IntArrayBlockBuilder) blockBuilder).writeInt((int) INT_HANDLE.get(slab, valueOffset));
                }
            }
            case DOUBLE -> {
                if (isNull(column, slab, recordOffset)) {
                    blockBuilder.appendNull();
                }
                else {
                    DOUBLE.writeDouble(blockBuilder, (double) DOUBLE_HANDLE.get(slab, valueOffset));
                }
            }
            case VARCHAR, PACKED_VARCHAR -> appendVarchar(column, slab, recordOffset, blockBuilder, requireNonNull(variableData, "variableData is null"));
            case OTHER -> throw new IllegalStateException("columnar gather of " + columnTypes[column]);
        }
    }

    private void appendVarchar(int column, byte[] slab, int recordOffset, BlockBuilder blockBuilder, JoinVariableWidthData variableData)
    {
        if (isNull(column, slab, recordOffset)) {
            blockBuilder.appendNull();
            return;
        }
        int valueOffset = recordOffset + valueOffsets[column];
        int length;
        if (columnKinds[column] == ColumnKind.PACKED_VARCHAR) {
            length = (int) INT_HANDLE.get(slab, valueOffset);
        }
        else {
            length = (int) INT_BE_HANDLE.get(slab, valueOffset);
            if (length < 0) {
                // short value stored inline after the length byte
                ((VariableWidthBlockBuilder) blockBuilder).writeEntry(slab, valueOffset + 1, slab[valueOffset] & 0x7F);
                return;
            }
        }
        int variableOffset = variableOffset(slab, recordOffset) + keyVariableBase;
        for (int previous : precedingVariableWidthColumns[column]) {
            if (!isNull(previous, slab, recordOffset)) {
                variableOffset += variableWidthLength(previous, slab, recordOffset);
            }
        }
        ((VariableWidthBlockBuilder) blockBuilder).writeEntry(variableChunk(slab, recordOffset, variableData), variableOffset, length);
    }

    /**
     * Whether {@code type} is a scalar orderable type whose SQL inequality comparisons
     * ({@code <}, {@code <=}) never return {@code NULL} on non-null operands, so sorted-link
     * binary search and early stop stay monotonic.
     */
    public static boolean isScalarOrderable(Type type)
    {
        requireNonNull(type, "type is null");
        return type.isOrderable()
                && type.getTypeParameters().isEmpty()
                && !(type instanceof RowType)
                && !(type instanceof ArrayType)
                && !(type instanceof MapType);
    }

    /**
     * Comparator and direct flat-vs-probe bound evaluator for an inline scalar orderable build channel.
     */
    public SortColumn sortColumn(int buildChannel, TypeOperators typeOperators)
    {
        checkArgument(isChannelInline(buildChannel), "sort channel %s must be stored inline", buildChannel);
        requireNonNull(typeOperators, "typeOperators is null");
        int column = channelColumns[buildChannel];
        Type type = columnTypes[column];
        checkArgument(isScalarOrderable(type), "sort channel type %s is not a scalar orderable type", type);
        return new SortColumn(column, type, typeOperators);
    }

    public final class SortColumn
    {
        private final Type type;
        private final ColumnKind kind;
        private final int nullOffset;
        private final byte nullBit;
        private final int valueOffset;
        private final boolean isDouble;
        private final boolean isReal;
        private final boolean flatVariableWidth;
        private final int[] precedingVariableColumns;
        @Nullable
        private final MethodHandle flatCompare;
        @Nullable
        private final MethodHandle lessThanOrEqualFlatFlat;
        @Nullable
        private final MethodHandle lessThanFlatBlock;
        @Nullable
        private final MethodHandle lessThanOrEqualFlatBlock;
        @Nullable
        private final MethodHandle lessThanBlockFlat;
        @Nullable
        private final MethodHandle lessThanOrEqualBlockFlat;

        private SortColumn(int column, Type type, TypeOperators typeOperators)
        {
            this.type = type;
            this.kind = columnKinds[column];
            this.nullOffset = nullOffsets[column];
            this.nullBit = nullBits[column];
            this.valueOffset = valueOffsets[column];
            this.isDouble = type.equals(DOUBLE);
            this.isReal = type.equals(REAL);
            this.flatVariableWidth = type.isFlatVariableWidth();
            this.precedingVariableColumns = precedingVariableWidthColumns[column];
            if (packed) {
                this.flatCompare = null;
                this.lessThanOrEqualFlatFlat = null;
                this.lessThanFlatBlock = null;
                this.lessThanOrEqualFlatBlock = null;
                this.lessThanBlockFlat = null;
                this.lessThanOrEqualBlockFlat = null;
            }
            else {
                this.flatCompare = typeOperators.getComparisonUnorderedLastOperator(type, simpleConvention(FAIL_ON_NULL, FLAT, FLAT));
                boolean hasUnorderedValues = !isDouble && !isReal &&
                        !type.getTypeOperatorDeclaration(typeOperators).getComparisonUnorderedFirstOperators().isEmpty();
                this.lessThanOrEqualFlatFlat = hasUnorderedValues
                        ? typeOperators.getLessThanOrEqualOperator(type, simpleConvention(FAIL_ON_NULL, FLAT, FLAT))
                        : null;
                this.lessThanFlatBlock = typeOperators.getLessThanOperator(type, simpleConvention(FAIL_ON_NULL, FLAT, BLOCK_POSITION_NOT_NULL));
                this.lessThanOrEqualFlatBlock = typeOperators.getLessThanOrEqualOperator(type, simpleConvention(FAIL_ON_NULL, FLAT, BLOCK_POSITION_NOT_NULL));
                this.lessThanBlockFlat = typeOperators.getLessThanOperator(type, simpleConvention(FAIL_ON_NULL, BLOCK_POSITION_NOT_NULL, FLAT));
                this.lessThanOrEqualBlockFlat = typeOperators.getLessThanOrEqualOperator(type, simpleConvention(FAIL_ON_NULL, BLOCK_POSITION_NOT_NULL, FLAT));
            }
        }

        public boolean isNullOrNaN(byte[] slab, int recordOffset, @Nullable JoinVariableWidthData variableData)
        {
            if ((slab[recordOffset + nullOffset] & nullBit) != 0) {
                return true;
            }
            if (isDouble) {
                return Double.isNaN((double) DOUBLE_HANDLE.get(slab, recordOffset + valueOffset));
            }
            if (isReal) {
                return Float.isNaN(Float.intBitsToFloat((int) INT_HANDLE.get(slab, recordOffset + valueOffset)));
            }
            if (lessThanOrEqualFlatFlat != null) {
                byte[] varChunk = null;
                int varOff = 0;
                if (flatVariableWidth && type.getFlatVariableWidthLength(slab, recordOffset + valueOffset) > 0) {
                    varChunk = variableChunk(slab, recordOffset, variableData);
                    varOff = flatVariableOffset(slab, recordOffset);
                }
                try {
                    return !(boolean) lessThanOrEqualFlatFlat.invokeExact(
                            slab,
                            recordOffset + valueOffset,
                            varChunk,
                            varOff,
                            slab,
                            recordOffset + valueOffset,
                            varChunk,
                            varOff);
                }
                catch (Throwable t) {
                    throwIfUnchecked(t);
                    throw new RuntimeException(t);
                }
            }
            return false;
        }

        public int compareNonNull(byte[] leftSlab, int leftOffset, byte[] rightSlab, int rightOffset, @Nullable JoinVariableWidthData variableData)
        {
            if (packed) {
                return switch (kind) {
                    case LONG -> Long.compare(
                            (long) LONG_HANDLE.get(leftSlab, leftOffset + valueOffset),
                            (long) LONG_HANDLE.get(rightSlab, rightOffset + valueOffset));
                    case INT -> Integer.compare(
                            (int) INT_HANDLE.get(leftSlab, leftOffset + valueOffset),
                            (int) INT_HANDLE.get(rightSlab, rightOffset + valueOffset));
                    case DOUBLE -> {
                        double left = (double) DOUBLE_HANDLE.get(leftSlab, leftOffset + valueOffset);
                        double right = (double) DOUBLE_HANDLE.get(rightSlab, rightOffset + valueOffset);
                        yield left == right ? 0 : Double.compare(left, right);
                    }
                    case VARCHAR, PACKED_VARCHAR -> comparePackedVarchar(leftSlab, leftOffset, rightSlab, rightOffset, variableData);
                    case OTHER -> throw new IllegalStateException("packed sort of " + type);
                };
            }
            byte[] leftVar = null;
            int leftVarOff = 0;
            byte[] rightVar = null;
            int rightVarOff = 0;
            if (flatVariableWidth) {
                if (type.getFlatVariableWidthLength(leftSlab, leftOffset + valueOffset) > 0) {
                    leftVar = variableChunk(leftSlab, leftOffset, variableData);
                    leftVarOff = flatVariableOffset(leftSlab, leftOffset);
                }
                if (type.getFlatVariableWidthLength(rightSlab, rightOffset + valueOffset) > 0) {
                    rightVar = variableChunk(rightSlab, rightOffset, variableData);
                    rightVarOff = flatVariableOffset(rightSlab, rightOffset);
                }
            }
            try {
                return Long.signum((long) flatCompare.invokeExact(
                        leftSlab,
                        leftOffset + valueOffset,
                        leftVar,
                        leftVarOff,
                        rightSlab,
                        rightOffset + valueOffset,
                        rightVar,
                        rightVarOff));
            }
            catch (Throwable t) {
                throwIfUnchecked(t);
                throw new RuntimeException(t);
            }
        }

        /**
         * First row in {@code [fromRow, endRow)} (all non-null, non-NaN, sorted ascending) where
         * {@code probe < build} (or {@code probe <= build} when {@code inclusive}), or {@code endRow}.
         * Caller guarantees {@code !probeBlock.isNull(probePosition)}.
         */
        public int lowerBound(
                FixedSizeRecords records,
                @Nullable JoinVariableWidthData variableData,
                int fromRow,
                int endRow,
                Block probeBlock,
                int probePosition,
                boolean inclusive)
        {
            if (fromRow >= endRow) {
                return endRow;
            }
            byte[][] slabs = records.slabs();
            int shift = records.shift();
            int mask = records.mask();
            int recordSize = records.recordSize();
            if (packed) {
                return switch (kind) {
                    case DOUBLE -> {
                        double probe = DOUBLE.getDouble(probeBlock, probePosition);
                        if (Double.isNaN(probe)) {
                            yield endRow;
                        }
                        int low = fromRow;
                        int high = endRow;
                        while (low < high) {
                            int mid = low + ((high - low) >>> 1);
                            double build = (double) DOUBLE_HANDLE.get(slabs[mid >>> shift], (mid & mask) * recordSize + valueOffset);
                            if (inclusive ? probe <= build : probe < build) {
                                high = mid;
                            }
                            else {
                                low = mid + 1;
                            }
                        }
                        yield low;
                    }
                    case LONG -> {
                        long probe = bigintValue(probeBlock, probePosition);
                        int low = fromRow;
                        int high = endRow;
                        while (low < high) {
                            int mid = low + ((high - low) >>> 1);
                            long build = (long) LONG_HANDLE.get(slabs[mid >>> shift], (mid & mask) * recordSize + valueOffset);
                            if (inclusive ? probe <= build : probe < build) {
                                high = mid;
                            }
                            else {
                                low = mid + 1;
                            }
                        }
                        yield low;
                    }
                    case INT -> {
                        int probe = (int) type.getLong(probeBlock, probePosition);
                        int low = fromRow;
                        int high = endRow;
                        while (low < high) {
                            int mid = low + ((high - low) >>> 1);
                            int build = (int) INT_HANDLE.get(slabs[mid >>> shift], (mid & mask) * recordSize + valueOffset);
                            if (inclusive ? probe <= build : probe < build) {
                                high = mid;
                            }
                            else {
                                low = mid + 1;
                            }
                        }
                        yield low;
                    }
                    case VARCHAR, PACKED_VARCHAR -> {
                        VariableWidthBlock valueBlock = (VariableWidthBlock) probeBlock.getUnderlyingValueBlock();
                        int valuePos = probeBlock.getUnderlyingValuePosition(probePosition);
                        Slice slice = valueBlock.getRawSlice();
                        byte[] probeBytes = slice.byteArray();
                        int probeStart = slice.byteArrayOffset() + valueBlock.getRawSliceOffset(valuePos);
                        int probeLength = valueBlock.getSliceLength(valuePos);
                        int low = fromRow;
                        int high = endRow;
                        while (low < high) {
                            int mid = low + ((high - low) >>> 1);
                            int cmp = comparePackedVarcharToBytes(slabs[mid >>> shift], (mid & mask) * recordSize, variableData, probeBytes, probeStart, probeLength);
                            // build >= probe (inclusive) or build > probe (!inclusive)
                            if (inclusive ? cmp >= 0 : cmp > 0) {
                                high = mid;
                            }
                            else {
                                low = mid + 1;
                            }
                        }
                        yield low;
                    }
                    case OTHER -> throw new IllegalStateException("packed lowerBound of " + type);
                };
            }
            int low = fromRow;
            int high = endRow;
            while (low < high) {
                int mid = low + ((high - low) >>> 1);
                if (matchesLowerBound(slabs[mid >>> shift], (mid & mask) * recordSize, variableData, probeBlock, probePosition, inclusive)) {
                    high = mid;
                }
                else {
                    low = mid + 1;
                }
            }
            return low;
        }

        /**
         * Whether non-null non-NaN build row satisfies {@code probe < build} (or {@code <=} when {@code inclusive}).
         * Caller guarantees {@code !probeBlock.isNull(probePosition)}.
         */
        public boolean matchesLowerBound(byte[] slab, int recordOffset, @Nullable JoinVariableWidthData variableData, Block probeBlock, int probePosition, boolean inclusive)
        {
            if (packed) {
                return switch (kind) {
                    case DOUBLE -> {
                        double probe = DOUBLE.getDouble(probeBlock, probePosition);
                        double build = (double) DOUBLE_HANDLE.get(slab, recordOffset + valueOffset);
                        yield inclusive ? probe <= build : probe < build;
                    }
                    case LONG -> {
                        long probe = bigintValue(probeBlock, probePosition);
                        long build = (long) LONG_HANDLE.get(slab, recordOffset + valueOffset);
                        yield inclusive ? probe <= build : probe < build;
                    }
                    case INT -> {
                        int probe = (int) type.getLong(probeBlock, probePosition);
                        int build = (int) INT_HANDLE.get(slab, recordOffset + valueOffset);
                        yield inclusive ? probe <= build : probe < build;
                    }
                    case VARCHAR, PACKED_VARCHAR -> {
                        int cmp = comparePackedVarcharToBlock(slab, recordOffset, variableData, probeBlock, probePosition);
                        yield inclusive ? cmp >= 0 : cmp > 0;
                    }
                    case OTHER -> throw new IllegalStateException("packed matchesLowerBound of " + type);
                };
            }
            byte[] varChunk = null;
            int varOff = 0;
            if (flatVariableWidth && type.getFlatVariableWidthLength(slab, recordOffset + valueOffset) > 0) {
                varChunk = variableChunk(slab, recordOffset, variableData);
                varOff = flatVariableOffset(slab, recordOffset);
            }
            try {
                MethodHandle op = inclusive ? lessThanOrEqualBlockFlat : lessThanBlockFlat;
                return (boolean) op.invokeExact(probeBlock, probePosition, slab, recordOffset + valueOffset, varChunk, varOff);
            }
            catch (Throwable t) {
                throwIfUnchecked(t);
                throw new RuntimeException(t);
            }
        }

        /**
         * Whether non-null non-NaN build row satisfies {@code build < probe} (or {@code <=} when {@code inclusive}).
         * Caller guarantees {@code !probeBlock.isNull(probePosition)}.
         */
        public boolean matchesUpperBound(byte[] slab, int recordOffset, @Nullable JoinVariableWidthData variableData, Block probeBlock, int probePosition, boolean inclusive)
        {
            if (packed) {
                return switch (kind) {
                    case DOUBLE -> {
                        double build = (double) DOUBLE_HANDLE.get(slab, recordOffset + valueOffset);
                        double probe = DOUBLE.getDouble(probeBlock, probePosition);
                        yield inclusive ? build <= probe : build < probe;
                    }
                    case LONG -> {
                        long build = (long) LONG_HANDLE.get(slab, recordOffset + valueOffset);
                        long probe = bigintValue(probeBlock, probePosition);
                        yield inclusive ? build <= probe : build < probe;
                    }
                    case INT -> {
                        int build = (int) INT_HANDLE.get(slab, recordOffset + valueOffset);
                        int probe = (int) type.getLong(probeBlock, probePosition);
                        yield inclusive ? build <= probe : build < probe;
                    }
                    case VARCHAR, PACKED_VARCHAR -> {
                        int cmp = comparePackedVarcharToBlock(slab, recordOffset, variableData, probeBlock, probePosition);
                        yield inclusive ? cmp <= 0 : cmp < 0;
                    }
                    case OTHER -> throw new IllegalStateException("packed matchesUpperBound of " + type);
                };
            }
            byte[] varChunk = null;
            int varOff = 0;
            if (flatVariableWidth && type.getFlatVariableWidthLength(slab, recordOffset + valueOffset) > 0) {
                varChunk = variableChunk(slab, recordOffset, variableData);
                varOff = flatVariableOffset(slab, recordOffset);
            }
            try {
                MethodHandle op = inclusive ? lessThanOrEqualFlatBlock : lessThanFlatBlock;
                return (boolean) op.invokeExact(slab, recordOffset + valueOffset, varChunk, varOff, probeBlock, probePosition);
            }
            catch (Throwable t) {
                throwIfUnchecked(t);
                throw new RuntimeException(t);
            }
        }

        private int comparePackedVarchar(byte[] leftSlab, int leftOffset, byte[] rightSlab, int rightOffset, @Nullable JoinVariableWidthData variableData)
        {
            int leftValOff = leftOffset + valueOffset;
            int rightValOff = rightOffset + valueOffset;
            byte[] leftBytes;
            int leftStart;
            int leftLength;
            if (kind == ColumnKind.VARCHAR) {
                int encoded = (int) INT_BE_HANDLE.get(leftSlab, leftValOff);
                if (encoded < 0) {
                    leftBytes = leftSlab;
                    leftStart = leftValOff + 1;
                    leftLength = leftSlab[leftValOff] & 0x7F;
                }
                else {
                    leftLength = encoded;
                    leftBytes = leftLength == 0 ? leftSlab : variableChunk(leftSlab, leftOffset, variableData);
                    leftStart = leftLength == 0 ? 0 : packedVariableOffset(leftSlab, leftOffset);
                }
            }
            else {
                leftLength = (int) INT_HANDLE.get(leftSlab, leftValOff);
                leftBytes = leftLength == 0 ? leftSlab : variableChunk(leftSlab, leftOffset, variableData);
                leftStart = leftLength == 0 ? 0 : packedVariableOffset(leftSlab, leftOffset);
            }

            byte[] rightBytes;
            int rightStart;
            int rightLength;
            if (kind == ColumnKind.VARCHAR) {
                int encoded = (int) INT_BE_HANDLE.get(rightSlab, rightValOff);
                if (encoded < 0) {
                    rightBytes = rightSlab;
                    rightStart = rightValOff + 1;
                    rightLength = rightSlab[rightValOff] & 0x7F;
                }
                else {
                    rightLength = encoded;
                    rightBytes = rightLength == 0 ? rightSlab : variableChunk(rightSlab, rightOffset, variableData);
                    rightStart = rightLength == 0 ? 0 : packedVariableOffset(rightSlab, rightOffset);
                }
            }
            else {
                rightLength = (int) INT_HANDLE.get(rightSlab, rightValOff);
                rightBytes = rightLength == 0 ? rightSlab : variableChunk(rightSlab, rightOffset, variableData);
                rightStart = rightLength == 0 ? 0 : packedVariableOffset(rightSlab, rightOffset);
            }
            return Arrays.compareUnsigned(leftBytes, leftStart, leftStart + leftLength, rightBytes, rightStart, rightStart + rightLength);
        }

        private int comparePackedVarcharToBlock(byte[] slab, int recordOffset, @Nullable JoinVariableWidthData variableData, Block probeBlock, int probePosition)
        {
            VariableWidthBlock valueBlock = (VariableWidthBlock) probeBlock.getUnderlyingValueBlock();
            int valuePos = probeBlock.getUnderlyingValuePosition(probePosition);
            Slice slice = valueBlock.getRawSlice();
            return comparePackedVarcharToBytes(
                    slab,
                    recordOffset,
                    variableData,
                    slice.byteArray(),
                    slice.byteArrayOffset() + valueBlock.getRawSliceOffset(valuePos),
                    valueBlock.getSliceLength(valuePos));
        }

        private int comparePackedVarcharToBytes(byte[] slab, int recordOffset, @Nullable JoinVariableWidthData variableData, byte[] probeBytes, int probeStart, int probeLength)
        {
            int valOff = recordOffset + valueOffset;
            int length;
            if (kind == ColumnKind.VARCHAR) {
                int encoded = (int) INT_BE_HANDLE.get(slab, valOff);
                if (encoded < 0) {
                    int inlineLength = slab[valOff] & 0x7F;
                    return Arrays.compareUnsigned(slab, valOff + 1, valOff + 1 + inlineLength, probeBytes, probeStart, probeStart + probeLength);
                }
                length = encoded;
            }
            else {
                length = (int) INT_HANDLE.get(slab, valOff);
            }
            if (length == 0) {
                return Integer.compare(0, probeLength);
            }
            int varOffset = packedVariableOffset(slab, recordOffset);
            return Arrays.compareUnsigned(variableChunk(slab, recordOffset, variableData), varOffset, varOffset + length, probeBytes, probeStart, probeStart + probeLength);
        }

        private int packedVariableOffset(byte[] slab, int recordOffset)
        {
            int varOffset = keyVariableOffset(slab, recordOffset);
            for (int previous : precedingVariableColumns) {
                if (!isNull(previous, slab, recordOffset)) {
                    varOffset += variableWidthLength(previous, slab, recordOffset);
                }
            }
            return varOffset;
        }

        private int flatVariableOffset(byte[] slab, int recordOffset)
        {
            int varOffset = keyVariableOffset(slab, recordOffset);
            for (int previous : precedingVariableColumns) {
                if (!isNull(previous, slab, recordOffset)) {
                    varOffset += columnTypes[previous].getFlatVariableWidthLength(slab, recordOffset + valueOffsets[previous]);
                }
            }
            return varOffset;
        }
    }
}
